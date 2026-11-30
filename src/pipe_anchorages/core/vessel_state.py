from typing import NamedTuple, Optional

from pipe_anchorages.core.visit_location_record import VisitLocationRecord


class VesselState(NamedTuple):
    """Where CreateInOutEvents left a vessel, to resume its walk from there.

    Attributes:
        last_state:
            IN_PORT, AT_SEA or STOPPED, as of `last_record`.

        last_record:
            The vessel's last record. Its timestamp is the last timestamp.

        active_port_record:
            The last record at which the vessel was in port, which locates its events.
            None if it never was.
    """

    last_state: str
    last_record: VisitLocationRecord
    active_port_record: Optional[VisitLocationRecord]
