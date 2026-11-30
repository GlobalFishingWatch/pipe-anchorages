"""Runs the pipeline over two date ranges, the second one incremental, as the DAG does daily."""

import datetime
from types import SimpleNamespace

import apache_beam as beam
import pytest
from apache_beam.testing.util import assert_that, equal_to

from gfw.common.beam.transforms.bigquery import FakeReadFromBigQuery

from pipe_anchorages.pipelines.port_visits import hooks
from pipe_anchorages.pipelines.port_visits.main import run

from .test_main import RUNNER
from .transforms.factories import at, record
from .transforms.test_resume_port_visits import create_events, one_range, rows_of

AT_SEA = dict(port_dist=10.0, speed=10.0)
IN_PORT = dict(port_dist=1.0, speed=5.0)
STOPPED = dict(port_dist=1.0, speed=0.0)

DAY = 24 * 60
VISITS = "project.dataset.port_visits"
STATE = "project.dataset.port_visits_state"
# The pipeline's default minimum gap, in minutes.
GAP = 240
LABELS = {"environment": "development", "stage": "anchorages"}


def day_one():
    """A arrives and stops late at night, with its visit open at the end of the day."""
    return [record(0, **AT_SEA), record(22 * 60, **IN_PORT), record(22 * 60 + 10, **STOPPED)]


def day_two():
    """A is silent in port for a long gap, and then it leaves."""
    return [
        record(DAY + 3 * 60, **STOPPED, is_possible_gap_end=True),
        record(DAY + 6 * 60, **IN_PORT),
        record(DAY + 7 * 60, **AT_SEA),
    ]


def vessel_c():
    """C is at sea on the first day, and has no records on the second."""
    return [
        record(0, **AT_SEA, seg_id="seg-c")._replace(ssvid="333", vessel_id="vessel-c"),
        record(60, **AT_SEA, seg_id="seg-c")._replace(ssvid="333", vessel_id="vessel-c"),
    ]


def query_rows(records):
    """Rows shaped like the transitions query's output."""
    return [
        dict(
            ssvid=r.ssvid,
            vessel_id=r.vessel_id,
            seg_id=r.seg_id,
            lat=r.location.lat,
            lon=r.location.lon,
            speed=r.speed,
            is_possible_gap_end=r.is_possible_gap_end,
            port_dist=r.port_dist,
            timestamp=r.timestamp.timestamp(),
            port_s2id=r.port_s2id,
            port_lat=r.port_lat,
            port_lon=r.port_lon,
        )
        for r in records
    ]


def state_row(records, end_minutes, as_of, state=None):
    """The state row of a vessel after walking `records`, and its open visit."""
    creator = create_events(end_minutes, GAP)
    events, state = creator.walk(records, state)
    events += list(creator.trailing_gap_begin(state))
    visits = rows_of(events)
    open_visit = None
    if visits and visits[-1]["events"][-1]["event_type"] != "PORT_EXIT":
        open_visit = visits[-1]
    return state.to_row(as_of, open_visit)


class CheckWritten(beam.PTransform):
    """Stands in for WriteToBigQuery: checks the rows to be written, inside the pipeline."""

    def __init__(self, expected, **kwargs):
        super().__init__()
        self.expected = expected

    def expand(self, pcoll):
        assert_that(pcoll, equal_to(self.expected))
        return pcoll


def run_range(
    transitions,
    expected_visits,
    expected_state,
    state_rows=(),
    bq_client_factory=None,
    writes=None,
    **overrides,
):
    """Runs the pipeline over a date range, and checks the visits and the state it writes."""

    def read_factory(**kwargs):
        rows = transitions
        if "port_visits_state" in kwargs["query"]:
            rows = list(state_rows)
        return FakeReadFromBigQuery(elements=rows, **kwargs)

    def write_factory(**kwargs):
        if writes is not None:
            writes.append(kwargs)
        expected = {VISITS: expected_visits, STATE: expected_state}[kwargs["table"]]
        return CheckWritten(expected, **kwargs)

    config = dict(
        bq_in_port_state_transitions="project.dataset.port_state_transitions",
        bq_in_segment_info="project.dataset.segment_info",
        bq_out_port_visits=VISITS,
        bq_out_port_visits_state=STATE,
        labels=LABELS,
        mock_bq_clients=True,
        unknown_unparsed_args=[],
        unknown_parsed_args={"project": "test-project"},
    )
    config.update(overrides)
    run(
        SimpleNamespace(**config),
        read_from_bigquery_factory=read_factory,
        write_to_bigquery_factory=write_factory,
        bq_client_factory=bq_client_factory,
        runner=RUNNER,
    )


def queries_sent(bq_clients):
    return [str(call.args[0]) for client in bq_clients for call in client.query.call_args_list]


def test_an_incremental_run_continues_the_open_visit_of_the_previous_one(
    bq_clients, bq_client_factory, monkeypatch
):
    # The first run, as the very first of the history: it starts over, and writes the state.
    first_writes = []
    first_visits = one_range(day_one(), DAY, GAP)
    first_state = [
        state_row(day_one(), DAY, datetime.date(2024, 1, 2)),
        state_row(vessel_c(), DAY, datetime.date(2024, 1, 2)),
    ]
    run_range(
        query_rows(day_one() + vessel_c()),
        first_visits,
        first_state,
        bq_client_factory=bq_client_factory,
        writes=first_writes,
        start_date="2024-01-02",
        end_date="2024-01-03",
    )

    visits_write = [w for w in first_writes if w["table"] == VISITS][0]
    assert visits_write["write_disposition"] == beam.io.BigQueryDisposition.WRITE_TRUNCATE
    assert first_state[0]["open_visit"] == first_visits[0]
    assert first_state[1]["open_visit"] is None

    # The second one starts from that state: A's visit gets its events, C is carried over.
    monkeypatch.setattr(hooks, "fetch_scalar", lambda *args: 1)
    second_writes = []
    all_a = day_one() + day_two()
    run_range(
        query_rows(day_two()),
        one_range(all_a, 2 * DAY, GAP),
        [
            state_row(all_a, 2 * DAY, datetime.date(2024, 1, 3)),
            state_row(vessel_c(), DAY, datetime.date(2024, 1, 3)),
        ],
        state_rows=first_state,
        bq_client_factory=bq_client_factory,
        writes=second_writes,
        start_date="2024-01-03",
        end_date="2024-01-04",
        incremental=True,
    )

    visits_write = [w for w in second_writes if w["table"] == VISITS][0]
    assert visits_write["write_disposition"] == beam.io.BigQueryDisposition.WRITE_APPEND
    sent = queries_sent(bq_clients)
    assert any(f"DELETE FROM `{VISITS}`" in q for q in sent)
    assert any(f"DELETE FROM `{STATE}` WHERE as_of_date >= '2024-01-03'" in q for q in sent)


def test_an_incremental_run_needs_the_state_table():
    with pytest.raises(ValueError, match="--incremental needs --bq-out-port-visits-state"):
        run(
            SimpleNamespace(
                bq_in_port_state_transitions="project.dataset.port_state_transitions",
                bq_in_segment_info="project.dataset.segment_info",
                bq_out_port_visits=VISITS,
                start_date="2024-01-03",
                end_date="2024-01-04",
                incremental=True,
                labels=LABELS,
                mock_bq_clients=True,
                unknown_unparsed_args=[],
                unknown_parsed_args={"project": "test-project"},
            ),
        )


def test_at_helper_matches_the_factories():
    assert at(DAY) == datetime.datetime(2024, 1, 3, tzinfo=datetime.UTC)
