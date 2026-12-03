import datetime
from typing import Any, Iterable, Iterator, Optional

import apache_beam as beam

from pipe_anchorages.core.vessel_state import VesselState

from .core import visit_to_msg
from .create_in_out_events import CreateInOutEvents
from .create_port_visits import CreatePortVisits


class ResumeVessel(beam.DoFn):
    """Walks one vessel's new records from the state a previous run left it in.

    Emits the vessel's visits (rows of the port visits table) with the tag `TAG_VISITS`, and
    its new state (a row of the state table) with `TAG_STATE`. The visits are those of a run
    over all the records, whether or not this one starts from a state: the vessel's open
    visits in the state, if any, are continued by the first visits emitted, and emitted again
    as they were if the vessel has no new events.

    The one exception is a vessel with records of several segments at the same instant. Which
    one is kept (see `CreateInOutEvents._one_record_per_instant`) depends on how many records
    each segment has in the records the run walks, so a run over a range of days can keep a
    different one than a run over all of them.

    The state is the vessel's one at the end of the last day of the range, so a vessel with no
    records in it, but a state, gets its state again.
    """

    TAG_VISITS = "visits"
    TAG_STATE = "state"

    def __init__(
        self,
        in_out_events_args: dict[str, Any],
        max_inter_seg_dist_nm: float,
        as_of_date: datetime.date,
    ) -> None:
        super().__init__()
        self.in_out_events_args = in_out_events_args
        self.max_inter_seg_dist_nm = max_inter_seg_dist_nm
        self.as_of_date = as_of_date

    def setup(self) -> None:
        self.in_out_events = CreateInOutEvents(**self.in_out_events_args)
        self.port_visits = CreatePortVisits(self.max_inter_seg_dist_nm, keep_gap_tail=True)

    @staticmethod
    def for_output(visit: dict[str, Any]) -> dict[str, Any]:
        """Returns the visit as the port visits table keeps it.

        The visits the state keeps may have one event more than that (see
        `CreatePortVisits.prune_events`).
        """
        events = visit["events"]
        if len(events) <= CreatePortVisits.MAX_EMITTED_EVENTS:
            return visit

        n = CreatePortVisits.MAX_EMITTED_EVENTS // 2

        return {**visit, "events": events[:n] + events[-n:]}

    @staticmethod
    def open_visits(visits: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Returns the visits of a vessel that its next run has to continue, in order.

        They are its last visit, if it has not ended in a PORT_EXIT. And the one before it,
        if the last is only the PORT_GAP_BEGIN that ends a range (see
        `CreateInOutEvents.trailing_gap_begin`): its place and segment may be far from the
        visit's events, which then split the visit in two, but the vessel's next events
        replace it by one that does not, so the visit before it has to be able to continue.
        """
        if not visits or visits[-1]["events"][-1]["event_type"] == "PORT_EXIT":
            return []

        events = visits[-1]["events"]
        if len(visits) > 1 and len(events) == 1 and events[0]["event_type"] == "PORT_GAP_BEGIN":
            return visits[-2:]

        return visits[-1:]

    def process(
        self, element: tuple[Any, dict[str, Iterable[Any]]]
    ) -> Iterator[beam.pvalue.TaggedOutput]:
        """Processes a vessel, given its key and its records and state rows, as CoGroupByKey does.

        Args:
            element:
                A (key, {"records": ..., "state": ...}) pair. "records" holds the lists of
                records of the vessel (one at most), and "state" its rows of the state table
                (one at most).
        """
        key, grouped = element
        records = [x for xs in grouped["records"] for x in xs]
        state: Optional[VesselState] = None
        carried = []
        state_rows = list(grouped["state"])
        if state_rows:
            state, carried = VesselState.from_row(state_rows[0])

        events, state = self.in_out_events.walk(records, state)
        if state is not None:
            events += list(self.in_out_events.trailing_gap_begin(state))

        visits = [
            visit_to_msg(x) for x in self.port_visits.create_port_visits((key, events), carried)
        ]
        if not visits:
            visits = carried

        for visit in visits:
            yield beam.pvalue.TaggedOutput(self.TAG_VISITS, self.for_output(visit))

        if state is not None:
            yield beam.pvalue.TaggedOutput(
                self.TAG_STATE, state.to_row(self.as_of_date, self.open_visits(visits))
            )
