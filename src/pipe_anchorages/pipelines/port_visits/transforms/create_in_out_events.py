from collections import Counter, namedtuple
from datetime import datetime, timedelta
from itertools import groupby
from typing import Any, Iterable, Iterator, Optional

import apache_beam as beam
from pipe_anchorages import common as cmn
from pipe_anchorages.core.vessel_state import PortLocation, VesselState
from pipe_anchorages.core.visit_event import VisitEvent
from pipe_anchorages.transforms.in_out_events import InOutEventsBase
from pipe_anchorages.core.visit_location_record import VisitLocationRecord

PseudoRcd = namedtuple("PseudoRcd", ["location", "timestamp", "ssvid", "vessel_id", "seg_id"])


class CreateInOutEvents(beam.PTransform, InOutEventsBase):
    """Turns each vessel's port state transitions into port events.

    Input: (vessel_id, records) pairs of VisitLocationRecord.
    Output: (vessel_id, events) pairs of VisitEvent.

    Walks each vessel's records in time order, keeping one record per timestamp (see
    `_one_record_per_instant`), through InOutEventsBase's state machine (AT_SEA, IN_PORT,
    STOPPED), emitting PORT_ENTRY, PORT_EXIT, PORT_STOP_BEGIN and PORT_STOP_END on state
    changes. In port, a gap of at least `min_gap_minutes` before a record that may end a gap
    emits PORT_GAP_END at that record and PORT_GAP_BEGIN at `min_gap_minutes` after the
    previous one. A vessel still in port at the end of the range, with no record for at least
    `min_gap_minutes` before the range's last possible timestamp (just before the exclusive
    `end_time`), gets a PORT_GAP_BEGIN.

    Every event is located at the last anchorage the vessel was in port at.
    """

    def __init__(
        self,
        anchorage_entry_dist: float,
        anchorage_exit_dist: float,
        stopped_begin_speed: float,
        stopped_end_speed: float,
        min_gap_minutes: float,
        end_time: datetime,
    ) -> None:
        super().__init__()
        self.anchorage_entry_dist = anchorage_entry_dist
        self.anchorage_exit_dist = anchorage_exit_dist
        self.stopped_begin_speed = stopped_begin_speed
        self.stopped_end_speed = stopped_end_speed
        self.min_gap = timedelta(minutes=min_gap_minutes)
        self.end_time = end_time
        self.last_possible_timestamp = end_time - timedelta(microseconds=1)
        assert self.min_gap < timedelta(
            days=1
        ), "min gap must be under one day in current implementation"

    def _build_event(self, active_port_rcd, rcd, event_type: str, last_timestamp) -> VisitEvent:
        """Builds an event of `rcd`'s vessel, at the anchorage of `active_port_rcd`."""
        return VisitEvent(
            anchorage_id=active_port_rcd.port_s2id,
            lat=active_port_rcd.port_lat,
            lon=active_port_rcd.port_lon,
            vessel_lat=rcd.location.lat,
            vessel_lon=rcd.location.lon,
            ssvid=rcd.ssvid,
            seg_id=rcd.seg_id,
            vessel_id=rcd.vessel_id,
            timestamp=rcd.timestamp,
            event_type=event_type,
            last_timestamp=last_timestamp,
        )

    def _yield_gap_beg(
        self, gap_end_rcd, last_timestamp, active_port_rcd
    ) -> Iterator[VisitEvent]:
        """Yields the PORT_GAP_BEGIN, min_gap after `last_timestamp`, of a gap ending at
        `gap_end_rcd`."""
        evt_timestamp = last_timestamp + self.min_gap
        assert evt_timestamp <= gap_end_rcd.timestamp
        rcd = PseudoRcd(
            location=cmn.LatLon(None, None),
            timestamp=evt_timestamp,
            ssvid=gap_end_rcd.ssvid,
            vessel_id=gap_end_rcd.vessel_id,
            seg_id=gap_end_rcd.seg_id,
        )
        yield self._build_event(active_port_rcd, rcd, self.EVT_GAP_BEG, last_timestamp)

    @staticmethod
    def _one_record_per_instant(
        records: Iterable[VisitLocationRecord],
    ) -> list[VisitLocationRecord]:
        """Returns `records` in time order, keeping one record per timestamp.

        A vessel can have records of several segments at the same instant, e.g. when a feed
        delivers many messages stamped with the same second and the segmenter opens a
        single-point segment for each of them. Walking all of them through the state machine
        flips the vessel in and out of port at that instant, which yields zero-duration visits
        and duplicate visit_ids. Of the records at one instant, this keeps the one of the
        segment with the most records in the vessel's history, so an established track wins
        over single points; ties break by seg_id (as strings, so "-10" sorts before "-2"),
        which keeps the result independent of the order Beam delivers the records in.

        A segment has at most one record per timestamp, so records without a tie are kept
        as they are, including lone single-point segments.
        """
        records = list(records)
        records_per_segment = Counter(x.seg_id for x in records)
        records = sorted(
            records, key=lambda x: (x.timestamp, -records_per_segment[x.seg_id], x.seg_id)
        )
        return [next(tied) for _, tied in groupby(records, key=lambda x: x.timestamp)]

    def walk(
        self,
        records: Iterable[VisitLocationRecord],
        state: Optional[VesselState] = None,
    ) -> tuple[list[VisitEvent], Optional[VesselState]]:
        """Walks one vessel's records through the state machine.

        Args:
            records:
                The vessel's records. Walking them in several calls, each one with the state
                the previous one returned, gives the same events as walking them all at once,
                as long as no two calls share a timestamp.

            state:
                Where the vessel was left by the previous call. None for its first records.

        Returns:
            The events of `records`, without the PORT_GAP_BEGIN of a vessel that stays in port
            until the end of the range (see `trailing_gap_begin`), and the state after the
            last record (the given one if there are no records).
        """
        records = self._one_record_per_instant(records)
        last_state = None
        active_port_rcd = None
        last_timestamp = None
        if state is not None:
            last_state = state.last_state
            active_port_rcd = state.active_port
            last_timestamp = state.last_timestamp

        events = []
        rcd = None
        for rcd in records:
            is_in_port = self._is_in_port(last_state, rcd.port_dist)
            active_port_rcd = rcd if is_in_port else active_port_rcd
            is_stopped = self._is_stopped(last_state, rcd.speed)
            new_state = self._compute_state(is_in_port, is_stopped)

            if last_timestamp is not None:
                if (
                    last_state in self.in_port_states
                    and rcd.is_possible_gap_end
                    and rcd.timestamp - last_timestamp >= self.min_gap
                ):
                    events.append(
                        self._build_event(active_port_rcd, rcd, self.EVT_GAP_END, last_timestamp)
                    )
                    events.extend(self._yield_gap_beg(rcd, last_timestamp, active_port_rcd))

            for event_type in self.transition_map[(last_state, new_state)]:
                events.append(self._build_event(active_port_rcd, rcd, event_type, last_timestamp))

            last_timestamp = rcd.timestamp
            last_state = new_state

        if rcd is None:
            return events, state

        active_port = None
        if active_port_rcd is not None:
            active_port = PortLocation.of(active_port_rcd)

        return events, VesselState(
            last_state=last_state,
            ssvid=rcd.ssvid,
            vessel_id=rcd.vessel_id,
            last_timestamp=rcd.timestamp,
            last_seg_id=rcd.seg_id,
            active_port=active_port,
        )

    def trailing_gap_begin(self, state: Optional[VesselState]) -> Iterator[VisitEvent]:
        """Yields the PORT_GAP_BEGIN of a vessel still in port at the end of the range.

        It is yielded when the vessel has no record for at least `min_gap_minutes` before the
        range's last possible timestamp. It is not part of the vessel's walk: the next records
        of the vessel (if any) bring the same event again, at the same time, from their
        PORT_GAP_END, so whoever resumes from `state` must drop this one.
        """
        if state is None:
            return
        if (
            # Trigger gap ends for gaps that started but we haven't reached their end
            state.last_state in self.in_port_states
            and self.last_possible_timestamp - state.last_timestamp >= self.min_gap
        ):
            psuedo_rcd = PseudoRcd(
                location=cmn.LatLon(None, None),
                timestamp=self.last_possible_timestamp,
                ssvid=state.ssvid,
                vessel_id=state.vessel_id,
                seg_id=state.last_seg_id,
            )
            yield from self._yield_gap_beg(psuedo_rcd, state.last_timestamp, state.active_port)

    def _create_in_out_events(
        self, records: Iterable[VisitLocationRecord]
    ) -> Iterator[VisitEvent]:
        """Yields the events of one vessel's records (see the class docstring)."""
        events, state = self.walk(records)
        yield from events
        yield from self.trailing_gap_begin(state)

    def create_in_out_events(
        self, grouped_records: tuple[Any, Iterable[VisitLocationRecord]]
    ) -> tuple[Any, list[VisitEvent]]:
        """Returns (vessel_id, events) for a (vessel_id, records) pair."""
        identity, records = grouped_records
        return identity, list(self._create_in_out_events(records))

    def expand(self, grouped_records: beam.PCollection) -> beam.PCollection:
        return grouped_records | beam.Map(self.create_in_out_events)
