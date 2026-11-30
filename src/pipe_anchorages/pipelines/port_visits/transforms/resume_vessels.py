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
    over all the records, whether or not this one starts from a state: the vessel's open visit
    in the state, if any, is continued by the first visit emitted, and emitted again as it was
    if the vessel has no new events.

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
        self.port_visits = CreatePortVisits(self.max_inter_seg_dist_nm)

    @staticmethod
    def is_open(visit: dict[str, Any]) -> bool:
        """Returns whether a visit row has not ended in a PORT_EXIT."""
        return visit["events"][-1]["event_type"] != "PORT_EXIT"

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
        carried = None
        state_rows = list(grouped["state"])
        if state_rows:
            state, carried = VesselState.from_row(state_rows[0])

        events, state = self.in_out_events.walk(records, state)
        events += list(self.in_out_events.trailing_gap_begin(state))
        visits = [
            visit_to_msg(x) for x in self.port_visits.create_port_visits((key, events), carried)
        ]
        if not visits and carried is not None:
            visits = [carried]

        for visit in visits:
            yield beam.pvalue.TaggedOutput(self.TAG_VISITS, visit)

        if state is not None:
            open_visit = None
            if visits and self.is_open(visits[-1]):
                open_visit = visits[-1]
            yield beam.pvalue.TaggedOutput(
                self.TAG_STATE, state.to_row(self.as_of_date, open_visit)
            )
