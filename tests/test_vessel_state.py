import datetime
import math

from pipe_anchorages.core.vessel_state import VesselState

from .pipelines.port_visits.transforms.factories import at, record

DAY = datetime.date(2024, 1, 2)


def state_of(last, active):
    return VesselState(last_state="IN_PORT", last_record=last, active_port_record=active)


def test_a_state_survives_the_row_it_is_stored_in():
    last = record(10, port_dist=1.0, speed=5.0, is_possible_gap_end=True, seg_id="seg-2")
    active = record(5, port_dist=0.5, speed=0.1, port="a2")
    state = state_of(last, active)

    assert VesselState.from_row(state.to_row(DAY)) == (state, [])


def test_a_record_with_no_anchorage_nearby_is_stored_without_distance():
    last = record(10, port_dist=math.inf, speed=5.0)
    row = state_of(last, None).to_row(DAY)

    assert row["last_record"]["port_dist"] is None
    assert VesselState.from_row(row)[0].last_record.port_dist == math.inf


def test_a_vessel_that_was_never_in_port_has_no_active_port_record():
    row = state_of(record(10, port_dist=10.0, speed=5.0), None).to_row(DAY)

    assert row["active_port_record"] is None
    assert VesselState.from_row(row)[0].active_port_record is None


def open_visit_row():
    return {
        "visit_id": "abc",
        "start_timestamp": 1.0,
        "end_timestamp": 3.0,
        "events": [{"timestamp": 1.0}, {"timestamp": 3.0}],
    }


def test_the_row_has_the_vessel_the_day_and_the_open_visits():
    open_visits = [open_visit_row()]
    row = state_of(record(10, port_dist=1.0, speed=5.0), None).to_row(DAY, open_visits)

    assert (row["ssvid"], row["vessel_id"]) == ("111", "vessel-1")
    assert row["as_of_date"] == "2024-01-02"
    assert VesselState.from_row(row)[1] == open_visits


def test_the_timestamp_of_a_record_keeps_its_microseconds():
    last = record(10, port_dist=1.0, speed=5.0)._replace(
        timestamp=at(10) + datetime.timedelta(microseconds=123456)
    )

    assert VesselState.from_row(state_of(last, None).to_row(DAY))[0].last_record == last


def test_timestamps_read_back_from_bigquery_as_datetimes_become_seconds_again():
    utc = datetime.UTC
    row = state_of(record(10, port_dist=1.0, speed=5.0), None).to_row(DAY, [open_visit_row()])
    row["last_record"]["timestamp"] = datetime.datetime.fromtimestamp(
        row["last_record"]["timestamp"], utc
    )
    row["open_visits"] = [
        {
            **row["open_visits"][0],
            "start_timestamp": datetime.datetime.fromtimestamp(1.0, utc),
            "end_timestamp": datetime.datetime.fromtimestamp(3.0, utc),
            "events": [
                {"timestamp": datetime.datetime.fromtimestamp(1.0, utc)},
                {"timestamp": 3.0},
            ],
        }
    ]

    state, open_visits = VesselState.from_row(row)

    assert state.last_record.timestamp == at(10)
    assert open_visits == [open_visit_row()]
