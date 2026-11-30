import dataclasses
import datetime
from dataclasses import dataclass

from gfw.common.query import Query


@dataclass
class PortStateTransitionsQuery(Query):
    """Port state transitions in [start_date, end_date), joined to each segment's
    vessel_id, optionally excluding the segments `bad_segs` (a subquery) returns.

    Its fields are the template's variables (see template_vars).
    """

    source_port_state_transitions: str
    source_segment_info: str
    start_date: datetime.date
    end_date: datetime.date
    bad_segs: str = None

    template_filename = "port_state_transitions.sql.j2"

    @property
    def template_vars(self) -> dict:
        return dataclasses.asdict(self)


@dataclass
class PortVisitsStateQuery(Query):
    """The rows of the state table as of `day`, the day before an incremental run's date range.

    Its fields are the template's variables (see template_vars).
    """

    source_state: str
    day: datetime.date

    template_filename = "port_visits_state.sql.j2"

    @property
    def template_vars(self) -> dict:
        return dataclasses.asdict(self)
