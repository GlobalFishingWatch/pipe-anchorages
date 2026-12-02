"""Visits built in two ranges, the second one resuming from the first, equal those of one range."""

import pytest

from pipe_anchorages.pipelines.port_visits.transforms.core import visit_to_msg
from pipe_anchorages.pipelines.port_visits.transforms.create_in_out_events import (
    CreateInOutEvents,
)
from pipe_anchorages.pipelines.port_visits.transforms.create_port_visits import CreatePortVisits
from pipe_anchorages.pipelines.port_visits.transforms.resume_vessels import ResumeVessel

from .factories import at, record

AT_SEA = dict(port_dist=10.0, speed=10.0)
IN_PORT = dict(port_dist=1.0, speed=5.0)
STOPPED = dict(port_dist=1.0, speed=0.0)

END_OF_DAY = 24 * 60
END_OF_LONG_VISIT = 4000
VESSEL = ("111", "vessel-1")


def several_visits():
    """Three visits, the last one still open at the end, with a gap in port in the second."""
    return [
        record(0, **AT_SEA),
        record(10, **IN_PORT),
        record(20, **STOPPED),
        record(30, **IN_PORT),
        record(40, **AT_SEA),
        record(100, **IN_PORT),
        record(110, **STOPPED),
        record(300, **STOPPED, is_possible_gap_end=True),
        record(310, **IN_PORT),
        record(400, **AT_SEA),
        record(500, **IN_PORT),
        record(510, **STOPPED),
        record(520, **IN_PORT),
    ]


def one_long_visit():
    """A visit of more events than a row keeps, with its stops at each other record."""
    records = [record(0, **AT_SEA), record(10, **IN_PORT)]
    for i in range(130):
        records.append(record(20 + 20 * i, **STOPPED))
        records.append(record(30 + 20 * i, **IN_PORT))

    return records


def one_drifting_visit():
    """A visit of more events than a row keeps, whose anchorage moves along it.

    Each record is on its own segment and 3 nm from the previous one, so the visit is never
    split, but its first and last events are over 300 nm apart.
    """
    records = [record(0, **AT_SEA), record(10, **IN_PORT)]
    for i in range(130):
        lat = record(0, **IN_PORT).port_lat + 0.05 * i
        records.append(record(20 + 20 * i, **STOPPED, seg_id=f"seg-{i}")._replace(port_lat=lat))
        records.append(record(30 + 20 * i, **IN_PORT, seg_id=f"seg-{i}")._replace(port_lat=lat))

    return records


def create_events(end_minutes, min_gap_minutes=60):
    return CreateInOutEvents(
        anchorage_entry_dist=3.0,
        anchorage_exit_dist=4.0,
        stopped_begin_speed=0.2,
        stopped_end_speed=0.5,
        min_gap_minutes=min_gap_minutes,
        end_time=at(end_minutes),
    )


def rows_of(events, carried=None):
    """The output table rows of a vessel's events, given the rows that they continue."""
    visits = CreatePortVisits(60.0, keep_gap_tail=True).create_port_visits(
        (VESSEL, events), carried
    )

    return [visit_to_msg(x) for x in visits]


def one_range(records, end_minutes, min_gap_minutes=60):
    creator = create_events(end_minutes, min_gap_minutes)
    events, state = creator.walk(records)

    return rows_of(events + list(creator.trailing_gap_begin(state)))


def two_ranges(records, split, end_minutes):
    """The rows of `records` walked as two ranges, the first one ending at records[split]."""
    first, second = records[:split], records[split:]
    first_end_minutes = end_minutes
    if second:
        first_end_minutes = (second[0].timestamp - at(0)).total_seconds() / 60

    creator = create_events(first_end_minutes)
    events, state = creator.walk(first)
    if state is not None:
        events += list(creator.trailing_gap_begin(state))

    table = rows_of(events)

    carried = ResumeVessel.open_visits(table)
    table = table[: len(table) - len(carried)]

    creator = create_events(end_minutes)
    events, state = creator.walk(second, state)
    events += list(creator.trailing_gap_begin(state))
    if events:
        return table + rows_of(events, carried)

    return table + carried


def by_visit_id(rows):
    return sorted(rows, key=lambda x: x["visit_id"])


@pytest.mark.parametrize("split", range(len(several_visits()) + 1))
def test_visits_of_two_ranges_equal_those_of_one_range(split):
    records = several_visits()

    assert by_visit_id(two_ranges(records, split, END_OF_DAY)) == by_visit_id(
        one_range(records, END_OF_DAY)
    )


@pytest.mark.parametrize("split", [1, 2, 3, 50, 99, 100, 150, 200, 250, 261])
def test_a_visit_of_more_events_than_a_row_keeps_is_resumed_as_when_built_at_once(split):
    records = one_long_visit()
    rows = one_range(records, END_OF_LONG_VISIT)

    assert len(rows) == 1
    assert len(ResumeVessel.for_output(rows[0])["events"]) == CreatePortVisits.MAX_EMITTED_EVENTS
    assert by_visit_id(two_ranges(records, split, END_OF_LONG_VISIT)) == rows


def test_a_resumed_visit_keeps_its_visit_id():
    records = several_visits()
    row = by_visit_id(one_range(records, END_OF_DAY))[-1]
    resumed = two_ranges(records, len(records) - 1, END_OF_DAY)

    assert row["visit_id"] in [x["visit_id"] for x in resumed]


def far_visit_records():
    """A visit at port a1, whose vessel is last seen in the first range at a far port.

    The end of the first range then has a PORT_GAP_BEGIN at the far port, which alone splits
    the visit; the vessel's next record is at a1 again, which a range over both does not split.
    """
    far = dict(port_lat=record(0, **IN_PORT).port_lat + 10.0)

    return [
        record(0, **AT_SEA),
        record(10, **IN_PORT, seg_id="seg-1"),
        record(20, **IN_PORT, seg_id="seg-2")._replace(**far),
        record(700, **IN_PORT, seg_id="seg-3", is_possible_gap_end=True),
    ]


def test_a_visit_split_by_the_end_of_a_range_is_joined_again_by_the_next_one():
    records = far_visit_records()
    full = one_range(records, END_OF_DAY)
    resumed = two_ranges(records, 3, END_OF_DAY)

    assert len(full) == 1
    assert by_visit_id(resumed) == full


def test_the_end_of_a_range_that_splits_a_visit_keeps_the_visit_before_as_open():
    records = far_visit_records()
    creator = create_events(600)
    events, state = creator.walk(records[:3])
    visits = rows_of(events + list(creator.trailing_gap_begin(state)))

    assert [[e["event_type"] for e in v["events"]] for v in visits] == [
        ["PORT_ENTRY"],
        ["PORT_GAP_BEGIN"],
    ]
    assert ResumeVessel.open_visits(visits) == visits


def test_a_long_visit_split_from_the_vessel_next_records_is_resumed_as_when_built_at_once():
    # The first range ends in the long visit, with the PORT_GAP_BEGIN that ends a range. The
    # vessel's next record is at a far port, so the visit stays as it was, without that event.
    far = dict(port_lat=record(0, **IN_PORT).port_lat + 10.0)
    records = one_long_visit() + [
        record(3000, **IN_PORT, seg_id="seg-2", is_possible_gap_end=True)._replace(**far)
    ]
    full = by_visit_id(one_range(records, END_OF_LONG_VISIT))

    assert len(ResumeVessel.for_output(full[0])["events"]) == CreatePortVisits.MAX_EMITTED_EVENTS
    assert by_visit_id(two_ranges(records, len(records) - 1, END_OF_LONG_VISIT)) == full


def test_the_visits_written_have_the_events_that_a_run_without_state_gives():
    # The state keeps one more event of a long visit that ends a range in a PORT_GAP_BEGIN, but
    # the table of visits keeps the same events as ever.
    records = one_long_visit()
    creator = create_events(END_OF_LONG_VISIT)
    events, state = creator.walk(records)
    events += list(creator.trailing_gap_begin(state))
    (state_row,) = rows_of(events)
    visits = CreatePortVisits(60.0).create_port_visits((VESSEL, events))
    (table_row,) = [visit_to_msg(x) for x in visits]

    assert len(state_row["events"]) == CreatePortVisits.MAX_EMITTED_EVENTS + 1
    assert ResumeVessel.for_output(state_row) == table_row


@pytest.mark.parametrize("split", [210, 250, 261])
def test_a_visit_pruned_in_the_row_is_not_split_where_the_pruning_joined_its_events(split):
    # The row keeps the first and last 100 events, which are far apart on different segments:
    # the events between them are what kept every step of the visit short.
    records = one_drifting_visit()
    rows = one_range(records, END_OF_LONG_VISIT)

    assert len(rows) == 1
    assert by_visit_id(two_ranges(records, split, END_OF_LONG_VISIT)) == rows
