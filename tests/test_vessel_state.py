import datetime

from pipe_anchorages.core.vessel_state import PortLocation, VesselState

from .pipelines.port_visits.transforms.factories import at

DAY = datetime.date(2024, 1, 2)
PORT = PortLocation("a1", -34.6, -58.4)


def state_of(last_state="IN_PORT", active_port=PORT, last_timestamp=None):
    return VesselState(
        last_state=last_state,
        ssvid="111",
        vessel_id="vessel-1",
        last_timestamp=last_timestamp or at(10),
        last_seg_id="seg-2",
        active_port=active_port,
    )


def open_visit_row():
    return {
        "visit_id": "abc",
        "start_timestamp": 1.0,
        "end_timestamp": 3.0,
        "events": [{"timestamp": 1.0}, {"timestamp": 3.0}],
    }


def test_a_state_survives_the_row_it_is_stored_in():
    state = state_of()

    assert VesselState.from_row(state.to_row(DAY)) == (state, [])


def test_a_vessel_that_was_never_in_port_has_no_active_port():
    row = state_of("AT_SEA", active_port=None).to_row(DAY)

    assert row["active_port"] is None
    assert VesselState.from_row(row)[0].active_port is None


def test_the_active_port_is_stored_as_a_record():
    row = state_of().to_row(DAY)

    assert row["active_port"] == {"s2id": "a1", "lat": -34.6, "lon": -58.4}


def test_the_row_has_the_vessel_the_day_and_the_open_visits():
    open_visits = [open_visit_row()]
    row = state_of().to_row(DAY, open_visits)

    assert (row["ssvid"], row["vessel_id"]) == ("111", "vessel-1")
    assert row["as_of_date"] == "2024-01-02"
    assert row["last_seg_id"] == "seg-2"
    assert VesselState.from_row(row)[1] == open_visits


def test_the_row_has_only_what_the_walk_needs_of_the_last_record_and_the_port():
    row = state_of().to_row(DAY)

    assert set(row) == {
        "ssvid", "vessel_id", "as_of_date", "last_state", "last_timestamp", "last_seg_id",
        "active_port", "open_visits",
    }


def test_the_timestamp_of_the_last_record_keeps_its_microseconds():
    last = at(10) + datetime.timedelta(microseconds=123456)

    assert VesselState.from_row(state_of(last_timestamp=last).to_row(DAY))[0] == state_of(
        last_timestamp=last
    )


def test_timestamps_read_back_from_bigquery_as_datetimes_become_seconds_again():
    utc = datetime.UTC
    row = state_of().to_row(DAY, [open_visit_row()])
    row["last_timestamp"] = datetime.datetime.fromtimestamp(row["last_timestamp"], utc)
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

    assert state.last_timestamp == at(10)
    assert open_visits == [open_visit_row()]


def test_the_port_of_a_record_is_its_anchorage():
    class Record:
        port_s2id, port_lat, port_lon = "a1", -34.6, -58.4

    assert PortLocation.of(Record()) == PORT
