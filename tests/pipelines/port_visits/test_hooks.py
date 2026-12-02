import datetime

import pytest

from pipe_anchorages.pipelines.port_visits import hooks

DAY = datetime.date(2024, 1, 1)


def verify(monkeypatch, *answers):
    """Runs the hook with the given scalars as the answers of its queries, in order."""
    queries = []
    answers = list(answers)

    def fetch_scalar(bq_helper, labels, query):
        queries.append(query)

        return answers.pop(0)

    monkeypatch.setattr(hooks, "fetch_scalar", fetch_scalar)
    monkeypatch.setattr(hooks, "_bq_helper", lambda p, factory: None)
    hook = hooks.verify_prior_state_hook("state", "visits", DAY, labels={})
    hook(None)

    return queries


def test_a_day_with_state_passes_without_looking_for_visits(monkeypatch):
    queries = verify(monkeypatch, 5)

    assert len(queries) == 1
    assert "as_of_date = '2024-01-01'" in queries[0]


def test_a_day_with_no_state_passes_if_there_are_no_earlier_visits(monkeypatch):
    queries = verify(monkeypatch, 0, False)

    assert len(queries) == 2
    assert "DATE(end_timestamp) <= '2024-01-01'" in queries[1]


def test_a_day_with_no_state_stops_the_run_if_there_are_earlier_visits(monkeypatch):
    with pytest.raises(ValueError, match="no state on 2024-01-01"):
        verify(monkeypatch, 0, True)


def test_the_delete_keeps_the_visits_that_end_before_the_range_unless_they_are_open(monkeypatch):
    queries = []

    class Helper:
        def run_query(self, query, labels):
            queries.append(query)

    monkeypatch.setattr(hooks, "_bq_helper", lambda p, factory: Helper())
    hook = hooks.delete_port_visits_hook(
        "visits", "state", datetime.date(2024, 1, 3), datetime.date(2024, 1, 4), labels={}
    )

    hook(None)

    (query,) = queries
    assert "end_timestamp >= TIMESTAMP('2024-01-03')" in query
    assert "AND end_timestamp < TIMESTAMP('2024-01-04')" in query
    assert "OR visit_id IN (" in query
