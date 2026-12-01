import datetime
from typing import Any, NamedTuple, Optional

from pipe_anchorages.core.namedtuples import _datetime_to_s


def to_seconds(value: Any) -> float:
    """Returns a timestamp read from BigQuery as seconds since the epoch.

    The rows written by a run have them as seconds, and the rows read back, as datetimes.
    """
    if isinstance(value, datetime.datetime):
        return _datetime_to_s(value)
    return value


def visit_from_row(visit: dict[str, Any]) -> dict[str, Any]:
    """Returns an open visit read from the state table, as the pipeline writes visits."""
    visit = dict(visit)
    for name in ("start_timestamp", "end_timestamp"):
        visit[name] = to_seconds(visit[name])
    visit["events"] = [{**x, "timestamp": to_seconds(x["timestamp"])} for x in visit["events"]]
    return visit


class PortLocation(NamedTuple):
    """The anchorage that locates a vessel's events.

    Its fields are named as the ones of a VisitLocationRecord, so that the events can be built
    from either.
    """

    port_s2id: Optional[str]
    port_lat: Optional[float]
    port_lon: Optional[float]

    @classmethod
    def of(cls, record: Any) -> Optional["PortLocation"]:
        """Returns the anchorage of a record, or None if there is no record."""
        if record is None:
            return None
        return cls(record.port_s2id, record.port_lat, record.port_lon)


class VesselState(NamedTuple):
    """Where CreateInOutEvents left a vessel, to resume its walk from there.

    It has only what the walk reads from the records before: the state of the vessel, the
    time and segment of its last record (the end of the range has a gap begin made from them),
    and the last anchorage it was in port at, which locates its events.

    Attributes:
        last_state:
            IN_PORT, AT_SEA or STOPPED, as of the last record.

        ssvid:
            The vessel's ssvid.

        vessel_id:
            The vessel's vessel_id.

        last_timestamp:
            Timestamp of the vessel's last record.

        last_seg_id:
            Segment of the vessel's last record.

        active_port:
            The last anchorage at which the vessel was in port. None if it never was.
    """

    last_state: str
    ssvid: str
    vessel_id: str
    last_timestamp: datetime.datetime
    last_seg_id: str
    active_port: Optional[PortLocation]

    def to_row(
        self,
        as_of_date: datetime.date,
        open_visits: Optional[list[dict[str, Any]]] = None,
    ) -> dict[str, Any]:
        """Returns the row of the state table of the vessel at the end of `as_of_date`.

        Args:
            as_of_date:
                Last day whose records were walked.

            open_visits:
                The vessel's visits that its next run continues, as rows of the port visits
                table (see `ResumeVessel.open_visits`). Empty if there are none.
        """
        port = self.active_port or PortLocation(None, None, None)
        return {
            "ssvid": self.ssvid,
            "vessel_id": self.vessel_id,
            "as_of_date": as_of_date.isoformat(),
            "last_state": self.last_state,
            "last_timestamp": _datetime_to_s(self.last_timestamp),
            "last_seg_id": self.last_seg_id,
            "active_port_s2id": port.port_s2id,
            "active_port_lat": port.port_lat,
            "active_port_lon": port.port_lon,
            "open_visits": open_visits or [],
        }

    @classmethod
    def from_row(cls, row: dict[str, Any]) -> tuple["VesselState", list[dict[str, Any]]]:
        """Returns the state and the open visits of a row of the state table."""
        active_port = None
        if row["active_port_s2id"] is not None:
            active_port = PortLocation(
                row["active_port_s2id"], row["active_port_lat"], row["active_port_lon"]
            )
        state = cls(
            last_state=row["last_state"],
            ssvid=row["ssvid"],
            vessel_id=row["vessel_id"],
            last_timestamp=datetime.datetime.fromtimestamp(
                to_seconds(row["last_timestamp"]), datetime.UTC
            ),
            last_seg_id=row["last_seg_id"],
            active_port=active_port,
        )
        return state, [visit_from_row(x) for x in row["open_visits"]]
