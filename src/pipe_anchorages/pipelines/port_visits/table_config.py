import textwrap
from dataclasses import dataclass
from datetime import date
from typing import Optional

from pipe_anchorages.assets import schemas

from gfw.common.bigquery.table_config import TableConfig
from gfw.common.bigquery.table_description import TableDescription


def collapse_paragraphs(text: str) -> str:
    """Collapse paragraphs with arbitrary newlines ('\n') into single lines."""
    paragraphs = textwrap.dedent(text).strip().split("\n\n")  # preserve paragraphs.
    cleaned = [" ".join(p.split()) for p in paragraphs]
    return "\n\n".join(cleaned)


SUMMARY = """\
Port visits, one row per visit of a vessel to a port. Each visit groups the port
events (entry, stop begin/end, gap begin/end and exit) found on the vessel's
port state transitions, joined to its vessel_id.
"""

CAVEATS = """\
⬖ To be completed.
"""


@dataclass
class PortVisitsTableDescription(TableDescription):
    repo_name: str = "pipe-anchorages"
    title: str = "PORT VISITS"
    subtitle: str = "Vessel visits to ports, built from port entry/stop/gap/exit events"
    summary: str = collapse_paragraphs(SUMMARY)
    caveats: str = CAVEATS


@dataclass
class PortVisitsTableConfig(TableConfig):
    schema_file: str = "port_visits.json"
    # Same layout as the legacy pipeline's output table.
    partition_type: str = "MONTH"
    partition_field: str = "end_timestamp"
    clustering_fields: tuple[str, ...] = ("end_timestamp",)
    require_partition_filter: bool = True

    @property
    def schema(self) -> list[dict]:
        return schemas.get_schema(self.schema_file)


STATE_SUMMARY = """\
State of the port visits pipeline at the end of a day, one row per vessel: where the vessel
was left by the last record walked (its state, its last record and the last one in port) and
its visits that the next run continues. An incremental run starts from the rows of the day before
its date range, instead of reading all the port state transitions again.
"""

STATE_CAVEATS = """\
⬖ A run writes the rows of all the vessels, the ones with no new records included, so
that the next run only needs the rows of one day.
⬖ A run needs the rows of the day before its date range, so a range can only be rerun while
those rows are still here. Rows older than the window of days that may be rerun can be
deleted; reprocessing anything older takes a full rebuild.
"""


@dataclass
class PortVisitsStateTableDescription(TableDescription):
    repo_name: str = "pipe-anchorages"
    title: str = "PORT VISITS STATE"
    subtitle: str = "State of each vessel at the end of a day, to resume the port visits from"
    summary: str = collapse_paragraphs(STATE_SUMMARY)
    caveats: str = STATE_CAVEATS


@dataclass
class PortVisitsStateTableConfig(TableConfig):
    schema_file: str = "port_visits_state.json"
    partition_type: str = "DAY"
    partition_field: str = "as_of_date"
    clustering_fields: tuple[str, ...] = ("vessel_id",)
    require_partition_filter: bool = True

    @property
    def schema(self) -> list[dict]:
        """The schema in the file, plus the open visit, which has the port visits' one."""
        open_visits = {
            "name": "open_visits",
            "mode": "REPEATED",
            "type": "RECORD",
            "description": "Visits of the vessel that its next run continues, as visits rows.",
            "fields": schemas.get_schema("port_visits.json"),
        }

        return [*schemas.get_schema(self.schema_file), open_visits]

    def delete_query(self, start_date: date, end_date: Optional[date] = None) -> str:
        """Returns the query that deletes the rows of the days in [start_date, end_date).

        A run appends the rows of its last day, so deleting them first makes rerunning it
        idempotent. Without end_date, it deletes everything from start_date on.
        """
        query = f"DELETE FROM `{self.table_id}` WHERE as_of_date >= '{start_date}'"
        if end_date is not None:
            query += f" AND as_of_date < '{end_date}'"

        return query
