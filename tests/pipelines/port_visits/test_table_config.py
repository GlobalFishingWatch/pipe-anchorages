import datetime

from pipe_anchorages.pipelines.port_visits.table_config import PortVisitsStateTableConfig

TABLE = "project.dataset.state"


def config():
    return PortVisitsStateTableConfig(table_id=TABLE)


def test_the_state_schema_ends_with_the_open_visits_of_the_port_visits_schema():
    *fields, open_visits = config().schema

    assert [x["name"] for x in fields] == [
        "ssvid", "vessel_id", "as_of_date", "last_state", "last_timestamp", "last_seg_id",
        "active_port_s2id", "active_port_lat", "active_port_lon",
    ]
    assert open_visits["name"] == "open_visits"
    assert open_visits["mode"] == "REPEATED"
    assert "visit_id" in [x["name"] for x in open_visits["fields"]]


def test_the_state_is_partitioned_by_day_on_the_date_it_is_as_of():
    params = config().to_bigquery_params(include_description=False)

    assert config().partition_field == "as_of_date"
    assert config().partition_type == "DAY"
    assert params["require_partition_filter"] is True


def test_deleting_a_date_range_deletes_the_rows_as_of_its_days():
    start, end = datetime.date(2024, 1, 2), datetime.date(2024, 1, 4)

    assert config().delete_query(start, end) == (
        f"DELETE FROM `{TABLE}` WHERE as_of_date >= '2024-01-02' AND as_of_date < '2024-01-04'"
    )
    assert config().delete_query(start) == (
        f"DELETE FROM `{TABLE}` WHERE as_of_date >= '2024-01-02'"
    )
