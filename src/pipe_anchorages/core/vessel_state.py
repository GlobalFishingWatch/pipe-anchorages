import datetime
import math
from typing import Any, NamedTuple, Optional

from pipe_anchorages.common import LatLon
from pipe_anchorages.core.namedtuples import _datetime_to_s
from pipe_anchorages.core.visit_location_record import VisitLocationRecord


def to_seconds(value: Any) -> float:
    """Returns a timestamp read from BigQuery as seconds since the epoch.

    The rows written by a run have them as seconds, and the rows read back, as datetimes.
    """
    if isinstance(value, datetime.datetime):
        return _datetime_to_s(value)
    return value


def visit_from_row(visit: Optional[dict[str, Any]]) -> Optional[dict[str, Any]]:
    """Returns an open visit read from the state table, as the pipeline writes visits."""
    if visit is None:
        return None

    visit = dict(visit)
    for name in ("start_timestamp", "end_timestamp"):
        visit[name] = to_seconds(visit[name])
    visit["events"] = [{**x, "timestamp": to_seconds(x["timestamp"])} for x in visit["events"]]
    return visit


def record_to_row(record: Optional[VisitLocationRecord]) -> Optional[dict[str, Any]]:
    """Converts a record into a row of the state table (None stays None).

    An infinite port_dist (no anchorage nearby, see VisitLocationRecord.from_msg) is stored as
    NULL, as BigQuery has no infinity in JSON.
    """
    if record is None:
        return None

    port_dist = record.port_dist
    if port_dist is not None and math.isinf(port_dist):
        port_dist = None

    return {
        "seg_id": record.seg_id,
        "timestamp": _datetime_to_s(record.timestamp),
        "lat": record.location.lat,
        "lon": record.location.lon,
        "speed": record.speed,
        "is_possible_gap_end": record.is_possible_gap_end,
        "port_s2id": record.port_s2id,
        "port_dist": port_dist,
        "port_lon": record.port_lon,
        "port_lat": record.port_lat,
    }


def record_from_row(
    row: Optional[dict[str, Any]], ssvid: str, vessel_id: str
) -> Optional[VisitLocationRecord]:
    """Converts a row of the state table back into a record of the vessel (None stays None)."""
    if row is None:
        return None

    port_dist = row["port_dist"]
    if port_dist is None:
        port_dist = math.inf

    return VisitLocationRecord(
        ssvid=ssvid,
        vessel_id=vessel_id,
        seg_id=row["seg_id"],
        timestamp=datetime.datetime.fromtimestamp(to_seconds(row["timestamp"]), datetime.UTC),
        location=LatLon(row["lat"], row["lon"]),
        speed=row["speed"],
        is_possible_gap_end=row["is_possible_gap_end"],
        port_s2id=row["port_s2id"],
        port_dist=port_dist,
        port_lon=row["port_lon"],
        port_lat=row["port_lat"],
    )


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

    def to_row(
        self,
        as_of_date: datetime.date,
        open_visit: Optional[dict[str, Any]] = None,
    ) -> dict[str, Any]:
        """Returns the row of the state table of the vessel at the end of `as_of_date`.

        Args:
            as_of_date:
                Last day whose records were walked.

            open_visit:
                The vessel's visit that is not over, as a row of the port visits table.
                None if the vessel's last visit has ended, or it has none.
        """
        return {
            "ssvid": self.last_record.ssvid,
            "vessel_id": self.last_record.vessel_id,
            "as_of_date": as_of_date.isoformat(),
            "last_state": self.last_state,
            "last_record": record_to_row(self.last_record),
            "active_port_record": record_to_row(self.active_port_record),
            "open_visit": open_visit,
        }

    @classmethod
    def from_row(cls, row: dict[str, Any]) -> tuple["VesselState", Optional[dict[str, Any]]]:
        """Returns the state and the open visit of a row of the state table."""
        ssvid = row["ssvid"]
        vessel_id = row["vessel_id"]
        state = cls(
            last_state=row["last_state"],
            last_record=record_from_row(row["last_record"], ssvid, vessel_id),
            active_port_record=record_from_row(row["active_port_record"], ssvid, vessel_id),
        )
        return state, visit_from_row(row["open_visit"])
