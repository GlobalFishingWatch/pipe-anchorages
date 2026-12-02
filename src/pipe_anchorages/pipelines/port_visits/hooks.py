"""Pre-hooks of the port visits pipeline: checks that must pass before it changes anything.

They are plain callables that take the pipeline, with the shape of the hooks of
gfw-common's Pipeline. A check runs once when the pipeline is built, so it is not part of any
transform: a transform should only carry the plain values it needs, never a BigQuery client.
"""

import logging
from datetime import date, timedelta
from typing import Any, Callable, Optional

from google.cloud import bigquery

from gfw.common.bigquery.helper import BigQueryHelper

logger = logging.getLogger(__name__)

# The port visits table requires a filter on its partition field, and no visit ends before this.
FIRST_DAY = date(1970, 1, 1)


def verify_prior_state_hook(
    state_table: str,
    port_visits_table: str,
    day: date,
    *,
    labels: dict[str, str],
    bq_client_factory: Optional[Callable[..., bigquery.Client]] = None,
) -> Callable[[Any], None]:
    """Returns a hook function that checks that the state before the date range can be read.

    Starting from an empty state would start every vessel's walk over: the ones in port would
    enter it again, and their open visits would be split in two. So the run must stop if the
    state table has no rows for the day but there are earlier visits. If there are no visits
    before that day either, this is the first run in the history and an empty state is
    correct.

    Args:
        state_table:
            Table with the state of the vessels at the end of each day.

        port_visits_table:
            Table with the port visits.

        day:
            Day to read the state from. It is the day before the first day to process.

        labels:
            Labels to set on the query jobs.

        bq_client_factory:
            Factory for the BigQuery client. Defaults to a real client. Pass a mocked one
            to run without BigQuery.

    Returns:
        A callable hook that accepts the pipeline and raises :class:`ValueError`
        if the day has no state but there are visits that ended up to it.
    """

    def _hook(p: Any) -> None:
        bq_helper = _bq_helper(p, bq_client_factory)
        count = fetch_scalar(
            bq_helper,
            labels,
            f"SELECT COUNT(*) FROM `{state_table}` WHERE as_of_date = '{day}'",
        )
        if count > 0:
            return

        has_history = fetch_scalar(
            bq_helper,
            labels,
            f"""
            SELECT EXISTS (
              SELECT
                end_timestamp
              FROM `{port_visits_table}`
              WHERE end_timestamp >= TIMESTAMP('{FIRST_DAY}')
                AND DATE(end_timestamp) <= '{day}'
            )
            """,
        )
        if not has_history:
            logger.info(f"No port visits up to {day}: starting from an empty state.")

            return

        raise ValueError(
            f"Table {state_table} has no state on {day}, but {port_visits_table} has visits "
            "that ended up to that day. An incremental run needs the state of the day before "
            "the date range. Run the previous days first, or run without --incremental to "
            "rebuild the visits and the state from the whole history."
        )

    return _hook


def delete_port_visits_hook(
    port_visits_table: str,
    state_table: str,
    start_date: date,
    end_date: date,
    *,
    labels: dict[str, str],
    bq_client_factory: Optional[Callable[..., bigquery.Client]] = None,
) -> Callable[[Any], None]:
    """Returns a hook function that deletes the visits an incremental run writes again.

    They are the visits that end in [start_date, end_date), and the open visits of the state
    of the day before start_date, which the run continues: their rows end before start_date,
    and the run writes them again, ended later. Deleting them also makes rerunning the date
    range idempotent.

    The table requires a filter on end_timestamp, so the query starts at the earliest end of
    an open visit, or at start_date if there are none. That bound only limits the partitions
    that are scanned: the visits that end before start_date are kept, except the open ones.

    Args:
        port_visits_table:
            Table with the port visits.

        state_table:
            Table with the state of the vessels at the end of each day.

        start_date:
            First day of the date range, included.

        end_date:
            Last day of the date range, excluded.

        labels:
            Labels to set on the query job.

        bq_client_factory:
            Factory for the BigQuery client. Defaults to a real client. Pass a mocked one
            to run without BigQuery.

    Returns:
        A callable hook that accepts the pipeline and deletes the visits.
    """
    day = start_date - timedelta(days=1)
    query = f"""
    DECLARE first_end TIMESTAMP DEFAULT (
      SELECT
        MIN(open_visit.end_timestamp)
      FROM `{state_table}`, UNNEST(open_visits) AS open_visit
      WHERE as_of_date = '{day}'
    );

    DELETE FROM `{port_visits_table}`
    WHERE
      end_timestamp >= LEAST(
        IFNULL(first_end, TIMESTAMP('{start_date}')), TIMESTAMP('{start_date}')
      )
      AND (
        (
          end_timestamp >= TIMESTAMP('{start_date}')
          AND end_timestamp < TIMESTAMP('{end_date}')
        )
        OR visit_id IN (
          SELECT
            open_visit.visit_id
          FROM `{state_table}`, UNNEST(open_visits) AS open_visit
          WHERE as_of_date = '{day}'
        )
      )
    """

    def _hook(p: Any) -> None:
        logger.info(f"Deleting visits from '{port_visits_table}' from '{start_date}'...")
        bq_helper = _bq_helper(p, bq_client_factory)
        bq_helper.run_query(query, labels=labels)
        logger.info("Done.")

    return _hook


def _bq_helper(
    p: Any,
    bq_client_factory: Optional[Callable[..., bigquery.Client]],
) -> BigQueryHelper:
    """Builds the helper that a hook uses, in the project the pipeline runs in."""
    if bq_client_factory is None:
        bq_client_factory = bigquery.Client

    return BigQueryHelper(client_factory=bq_client_factory, project=p.cloud_options.project)


def fetch_scalar(bq_helper: BigQueryHelper, labels: dict[str, str], query: str) -> Any:
    """Runs a query that returns a single row with a single column, and returns its value."""
    return next(iter(bq_helper.run_query(query, labels=labels)))[0]
