import datetime as dt
import random
from zoneinfo import ZoneInfo

import pytest

import hgraph as hg
from hgraph.test import eval_node


def test_temporal_values_are_immutable_hashable_native_scalars():
    civil = hg.CivilDateTime(dt.date(2026, 7, 23), dt.time(12, 34, 56, 789))
    period = hg.Period(years=1, months=2, days=-3)
    zone = hg.ZoneId("America/New_York")

    assert (civil.year, civil.month, civil.day) == (2026, 7, 23)
    assert (civil.hour, civil.minute, civil.second, civil.microsecond) == (
        12,
        34,
        56,
        789,
    )
    assert civil.weekday() == 3
    assert civil.isoweekday() == 4
    assert (period.total_months, period.years, period.months, period.days) == (
        14,
        1,
        2,
        -3,
    )
    assert str(zone) == "America/New_York"
    assert zone == hg.ZoneId("America/New_York")
    assert len({civil, civil}) == 1
    assert len({period, period}) == 1
    assert len({zone, hg.ZoneId("America/New_York")}) == 1

    with pytest.raises(AttributeError):
        civil.year = 2025

    @hg.compute_node
    def identity(value: hg.TS[hg.CivilDateTime]) -> hg.TS[hg.CivilDateTime]:
        return value.value

    assert eval_node(identity, [civil]) == [civil]


def test_timezone_bearing_time_is_rejected_at_graph_ingress():
    @hg.graph
    def combine(
        day: hg.TS[dt.date],
        wall_time: hg.TS[dt.time],
    ) -> hg.TS[hg.CivilDateTime]:
        return day + wall_time

    source = dt.time(12, 30, tzinfo=ZoneInfo("Africa/Johannesburg"))
    with pytest.raises(TypeError, match="timezone-aware time"):
        eval_node(combine, [dt.date(2026, 8, 5)], [source])


def test_temporal_value_arithmetic_matches_graph_operators_inside_compute_nodes():
    civil = hg.CivilDateTime(dt.date(2026, 7, 23), 12, 30)
    delta = dt.timedelta(hours=2, minutes=15)
    period = hg.Period(months=1)

    assert civil + delta == hg.temporal.checked_add(civil, delta)
    assert civil - delta == hg.temporal.checked_subtract(civil, delta)
    assert (civil + delta) - civil == delta
    assert period + period == hg.Period(months=2)
    assert -period == hg.Period(months=-1)
    assert 3 * period == hg.Period(months=3)
    assert dt.date(2025, 1, 15) + period == dt.date(2025, 2, 15)
    with pytest.raises(TypeError):
        dt.datetime(2025, 1, 15, 12) + period
    with pytest.raises(TypeError):
        hg.temporal.checked_add(
            dt.datetime(2025, 1, 15, 12),
            period,
        )
    assert hg.temporal.apply_period(
        dt.date(2025, 1, 31),
        period,
        month_end_policy=hg.MonthEndPolicy.CLAMP,
    ) == dt.date(2025, 2, 28)

    @hg.compute_node
    def add_values(
        value: hg.TS[hg.CivilDateTime],
        amount: hg.TS[dt.timedelta],
    ) -> hg.TS[hg.CivilDateTime]:
        return value.value + amount.value

    expected = eval_node(hg.add_, [civil], [delta])
    assert eval_node(add_values, [civil], [delta]) == expected

    @hg.compute_node
    def round_values(
        value: hg.TS[dt.timedelta],
        quantum: hg.TS[dt.timedelta],
    ) -> hg.TS[dt.timedelta]:
        return hg.temporal.round(value.value, quantum.value)

    value = dt.timedelta(microseconds=1_500_000)
    quantum = dt.timedelta(seconds=1)
    expected = eval_node(hg.temporal_round, [value], [quantum])
    assert eval_node(round_values, [value], [quantum]) == expected


def test_range_normalization_algebra_and_python_sequence_contract():
    t0 = dt.datetime(2026, 1, 1)
    t1 = t0 + dt.timedelta(hours=1)
    t2 = t1 + dt.timedelta(hours=1)
    left = hg.InstantRange(t0, t1)
    right = hg.InstantRange(t1, t2)

    assert left.contains(t0)
    assert not left.contains(t1)
    assert hg.InstantRange(t0, t2).contains(left)
    assert left.adjacent(right)
    assert left.mergeable(right)
    assert left.merge(right) == hg.InstantRange(t0, t2)
    assert left.intersection(right).is_empty

    pieces = hg.InstantRange(t0, t2).difference(
        hg.InstantRange(
            t0 + dt.timedelta(minutes=15),
            t1 + dt.timedelta(minutes=45),
        )
    )
    assert len(pieces) == 2
    assert list(pieces) == [
        hg.InstantRange(t0, t0 + dt.timedelta(minutes=15)),
        hg.InstantRange(t1 + dt.timedelta(minutes=45), t2),
    ]
    assert pieces == hg.InstantRangeSet(list(reversed(list(pieces))))
    assert hash(pieces) == hash(hg.InstantRangeSet(list(pieces)))


def test_temporal_range_value_functions_match_graph_operators():
    start = dt.datetime(2026, 1, 1)
    range_ = hg.InstantRange(start, start + dt.timedelta(hours=2))
    delta = dt.timedelta(minutes=30)

    assert hg.temporal.range_contains(range_, start)
    assert hg.temporal.range_shift(range_, delta) == hg.InstantRange(
        start + delta,
        start + dt.timedelta(hours=2, minutes=30),
    )
    assert hg.temporal.range_extent(range_) == dt.timedelta(hours=2)
    assert hg.temporal.bucket(
        start + dt.timedelta(minutes=75),
        dt.timedelta(hours=1),
    ) == hg.InstantRange(
        start + dt.timedelta(hours=1),
        start + dt.timedelta(hours=2),
    )

    assert eval_node(hg.range_shift, [range_], [delta]) == [
        hg.temporal.range_shift(range_, delta)
    ]
    assert eval_node(hg.range_extent, [range_]) == [
        hg.temporal.range_extent(range_)
    ]


def test_checked_graph_arithmetic_uses_static_policy_selection():
    jan_31 = dt.date(2025, 1, 31)
    one_month = hg.Period(months=1)

    assert eval_node(
        hg.add_,
        [jan_31],
        [one_month],
        month_end_policy=hg.MonthEndPolicy.CLAMP,
    ) == [dt.date(2025, 2, 28)]
    with pytest.raises(Exception, match="month|day"):
        eval_node(hg.add_, [jan_31], [one_month])

    half_seconds = [
        dt.timedelta(microseconds=500_000),
        dt.timedelta(microseconds=1_500_000),
        dt.timedelta(microseconds=-500_000),
        dt.timedelta(microseconds=-1_500_000),
    ]
    assert eval_node(
        hg.temporal_round,
        half_seconds,
        [dt.timedelta(seconds=1)] * len(half_seconds),
    ) == [
        dt.timedelta(0),
        dt.timedelta(seconds=2),
        dt.timedelta(0),
        dt.timedelta(seconds=-2),
    ]


def test_zone_resolution_uses_the_global_state_provider():
    zone = hg.ZoneId("America/New_York")
    instant = dt.datetime(2025, 1, 15, 12)

    with hg.GlobalContext(hg.GlobalState()):
        hg.set_time_zone_provider()
        zoned = eval_node(hg.at_zone, [instant], [zone])[0]
        assert zoned.instant == instant
        assert zoned.zone == zone
        assert zoned.offset_seconds == -5 * 60 * 60
        assert zoned.civil == hg.CivilDateTime(dt.date(2025, 1, 15), 7)
        assert not zoned == None  # noqa: E711 - the operator is the subject
        assert zoned in [None, zoned]
        with pytest.raises(TypeError):
            hg.ZonedDateTime(instant, zone, zoned.offset_seconds)

        fold = hg.CivilDateTime(dt.date(2025, 11, 2), 1, 30)
        earliest = eval_node(
            hg.resolve_civil,
            [fold],
            [zone],
            ambiguous=hg.AmbiguousTimePolicy.EARLIEST,
            nonexistent=hg.NonexistentTimePolicy.REJECT,
        )[0]
        latest = eval_node(
            hg.resolve_civil,
            [fold],
            [zone],
            ambiguous=hg.AmbiguousTimePolicy.LATEST,
            nonexistent=hg.NonexistentTimePolicy.REJECT,
        )[0]
        assert latest.instant - earliest.instant == dt.timedelta(hours=1)


@pytest.mark.parametrize("year", [2038, 2050, 2100])
@pytest.mark.parametrize(
    ["name", "january", "july", "fold", "gap"],
    [
        ["Europe/London", 0, 1, [10, -1, 1], [3, -1, 1]],
        ["America/New_York", -5, -4, [11, 1, 1], [3, 2, 2]],
        ["Australia/Sydney", 11, 10, [4, 1, 2], [10, 1, 2]],
        ["Asia/Tokyo", 9, 9, None, None],
    ],
)
def test_zone_rules_continue_after_the_last_listed_change(year, name, january, july, fold, gap):
    # hgraph#2541, the vectors of tests/cpp/test_temporal.cpp. The expected
    # Sundays come from the calendar, not from a second time-zone database.
    # fold and gap are [month, nth Sunday (-1: the last), hour].
    zone = hg.ZoneId(name)

    def sunday(month, nth):
        days = [dt.date(year, month, day) for day in range(1, 31 + (month in (3, 10)))]
        sundays = [day for day in days if day.weekday() == 6]
        return sundays[nth if nth < 0 else nth - 1]

    def resolve(day, hour, ambiguous="REJECT", nonexistent="REJECT"):
        return hg.temporal.resolve_civil(
            hg.CivilDateTime(day, hour, 30),
            zone,
            ambiguous=hg.AmbiguousTimePolicy[ambiguous],
            nonexistent=hg.NonexistentTimePolicy[nonexistent],
        )

    with hg.GlobalContext(hg.GlobalState()):
        hg.set_time_zone_provider()
        for month, hours in ((1, january), (7, july)):
            zoned = resolve(dt.date(year, month, 1), 9)
            assert zoned.offset_seconds == hours * 3600
            assert zoned.instant == dt.datetime(year, month, 1, 9, 30) - dt.timedelta(hours=hours)
            assert hg.temporal.at_zone(zoned.instant, zone) == zoned

        if fold is None:
            assert resolve(dt.date(year, 3, 28), 1).offset_seconds == january * 3600
            assert resolve(dt.date(year, 10, 31), 1).offset_seconds == january * 3600
            return

        summer, winter = max(january, july) * 3600, min(january, july) * 3600
        month, nth, hour = fold
        day = sunday(month, nth)
        with pytest.raises(ValueError, match="ambiguous"):
            resolve(day, hour)
        earliest = resolve(day, hour, ambiguous="EARLIEST")
        latest = resolve(day, hour, ambiguous="LATEST")
        assert (earliest.offset_seconds, latest.offset_seconds) == (summer, winter)
        assert latest.instant - earliest.instant == dt.timedelta(hours=1)
        assert hg.temporal.checked_add(earliest, dt.timedelta(hours=1)) == latest

        month, nth, hour = gap
        day = sunday(month, nth)
        with pytest.raises(ValueError, match="nonexistent"):
            resolve(day, hour)
        before = resolve(day, hour, nonexistent="PREVIOUS_VALID")
        after = resolve(day, hour, nonexistent="NEXT_VALID")
        assert before.civil == hg.CivilDateTime(day, hour - 1, 59, 59, 999999)
        assert after.civil == hg.CivilDateTime(day, hour + 1)
        assert (before.offset_seconds, after.offset_seconds) == (winter, summer)


def test_provider_backed_value_operations_match_graph_operators_inside_compute_nodes():
    zone = hg.ZoneId("America/New_York")
    other_zone = hg.ZoneId("Europe/London")
    instant = dt.datetime(2025, 1, 15, 12)
    delta = dt.timedelta(days=180)

    @hg.compute_node
    def at_zone_value(
        value: hg.TS[dt.datetime],
        zone_value: hg.TS[hg.ZoneId],
        global_state: hg.GlobalState = None,
    ) -> hg.TS[hg.ZonedDateTime]:
        return hg.temporal.at_zone(
            value.value, zone_value.value, global_state=global_state
        )

    @hg.compute_node
    def add_zoned_value(
        value: hg.TS[hg.ZonedDateTime],
        amount: hg.TS[dt.timedelta],
        global_state: hg.GlobalState = None,
    ) -> hg.TS[hg.ZonedDateTime]:
        return hg.temporal.checked_add(
            value.value, amount.value, global_state=global_state
        )

    with hg.GlobalContext(hg.GlobalState()):
        hg.set_time_zone_provider()
        direct = hg.temporal.at_zone(instant, zone)
        assert eval_node(at_zone_value, [instant], [zone]) == [direct]
        assert eval_node(hg.at_zone, [instant], [zone]) == [direct]

        converted = hg.temporal.convert_zone(direct, other_zone)
        assert converted.instant == direct.instant
        assert converted.zone == other_zone
        assert hg.temporal.to_instant(converted) == instant
        assert hg.temporal.to_civil(converted) == converted.civil

        expected = eval_node(hg.add_, [direct], [delta])
        assert eval_node(add_zoned_value, [direct], [delta]) == expected
        assert hg.temporal.checked_add(direct, delta) == expected[0]


def test_temporal_schema_identity_is_available_to_python_wiring():
    assert hg.TS[hg.CivilDateTime] != hg.TS[dt.datetime]
    assert hg.TS[hg.Period] != hg.TS[dt.timedelta]
    assert hg.TS[hg.InstantRange] != hg.TS[hg.CivilDateRange]
    assert hg.TSD[hg.ZoneId, hg.TS[hg.ZonedDateTime]]


def test_zoned_time_native_wrapper_and_owning_publications():
    first = hg.ZonedTime(dt.time(9, 30, 0, 123456), hg.ZoneId("US/Eastern"))
    alias = hg.ZonedTime(first.time, hg.ZoneId("America/New_York"))
    assert first.time == dt.time(9, 30, 0, 123456)
    assert first.zone.name == "US/Eastern"
    assert first != alias
    assert first != hg.ZonedTime(dt.time(9, 30, 0, 123457), first.zone)
    assert len({first, first, alias}) == 2
    assert "09:30:00.123456[US/Eastern]" in repr(first)
    with pytest.raises(AttributeError):
        first.time = dt.time(10)
    with pytest.raises(TypeError, match="timezone-aware time"):
        hg.ZonedTime(dt.time(9, tzinfo=ZoneInfo("UTC")), first.zone)

    @hg.compute_node
    def identity(value: hg.TS[hg.ZonedTime]) -> hg.TS[hg.ZonedTime]:
        return value.value

    retained = eval_node(identity, [first, first, None, alias])
    assert retained == [first, first, None, alias]
    assert eval_node(identity, [alias]) == [alias]
    assert retained == [first, first, None, alias]


def test_tenor_forms_keep_full_counts_through_native_wiring():
    minimum, maximum = -(1 << 63), (1 << 63) - 1
    calendar = hg.Tenor.months_days(months=minimum, days=maximum)
    business = hg.Tenor.business_days(count=minimum)
    assert (calendar.is_business, calendar.months, calendar.days, calendar.business) == (False, minimum, maximum, 0)
    assert (business.is_business, business.months, business.days, business.business) == (True, 0, 0, minimum)
    assert len({calendar, hg.Tenor.months_days(minimum, maximum), business}) == 2
    assert hg.Tenor.months_days(0, 0) != hg.Tenor.business_days(0)
    assert hg.Tenor.months_days(1, 0) != hg.Tenor.months_days(0, 30)
    assert repr(business) == f"Tenor.business_days({minimum})"
    with pytest.raises(AttributeError):
        calendar.days = 0
    with pytest.raises((OverflowError, TypeError)):
        hg.Tenor.business_days(maximum + 1)

    @hg.compute_node
    def identity(value: hg.TS[hg.Tenor]) -> hg.TS[hg.Tenor]:
        return value.value

    values = [calendar, calendar, None, business, hg.Tenor.business_days(0)]
    assert eval_node(identity, values) == values


_DAY = dt.date(2026, 1, 2)
_CIVIL = hg.CivilDateTime(_DAY, 3)
_DAYS = hg.CivilDateRange(_DAY, dt.date(2026, 1, 5))
_INSTANTS = hg.InstantRange(dt.datetime(2026, 1, 1), dt.datetime(2026, 1, 2))


@pytest.mark.parametrize(
    "value",
    [
        _CIVIL,
        hg.Period(months=1),
        hg.ZoneId("UTC"),
        hg.ZonedTime(dt.time(3), hg.ZoneId("UTC")),
        _INSTANTS,
        _DAYS,
        hg.InstantRangeSet([_INSTANTS]),
        hg.CivilDateRangeSet([_DAYS]),
    ],
    ids=lambda value: type(value).__name__,
)
def test_temporal_values_are_unequal_to_other_types(value):
    for other in (None, object(), "UTC", 1):
        assert not value == other
        assert not other == value
        assert value != other
    assert value in [None, value]
    assert value not in [None]


def test_civil_datetime_ordering_refuses_other_types():
    with pytest.raises(TypeError):
        _CIVIL < None
    with pytest.raises(TypeError):
        _CIVIL <= _DAY


@pytest.mark.parametrize("civil", [_DAY, _CIVIL], ids=["date", "CivilDateTime"])
def test_period_addition_takes_its_operands_in_either_order(civil):
    period = hg.Period(months=1)
    assert period + civil == civil + period
    assert type(period + civil) is type(civil)


@pytest.mark.parametrize("other", [dt.datetime(2026, 1, 2), dt.time(3), 1, None], ids=repr)
def test_period_arithmetic_refuses_other_operands(other):
    period = hg.Period(months=1)
    with pytest.raises(TypeError):
        period + other
    with pytest.raises(TypeError):
        other + period
    with pytest.raises(TypeError):
        other - period


def test_zoned_text_keeps_the_seconds_of_a_local_mean_time_offset():
    """hgraph#2542: London was 75 seconds behind before 1847, and the text dropped the 15."""
    zone = hg.ZoneId("Europe/London")
    instant = dt.datetime(1836, 4, 23, 12)

    @hg.graph
    def write(instant: hg.TS[dt.datetime], zone: hg.TS[hg.ZoneId]) -> hg.TS[str]:
        return hg.to_json(hg.at_zone(instant, zone))

    @hg.graph
    def read(text: hg.TS[str]) -> hg.TS[hg.ZonedDateTime]:
        return hg.from_json[hg.TS[hg.ZonedDateTime]](text)

    with hg.GlobalContext(hg.GlobalState()):
        hg.set_time_zone_provider()
        [zoned] = eval_node(hg.at_zone, [instant], [zone])
        [text] = eval_node(write, [instant], [zone])
        assert "1836-04-23T11:58:45-00:01:15" in text
        assert eval_node(read, [text]) == [zoned]


def test_scaling_a_timedelta_by_a_float_is_pythons():
    # Python rounds the exact result once, half to even (hgraph#2289).
    counts = [1266427604390202, -2497164705525, 9007199254740993, 2**53 + 1, 3, 5, -7, 1]
    factors = [1.359, 0.7, 1.0, 0.1, 0.5, 0.5, 0.5, 2.5]
    choose = random.Random(2289)
    for _ in range(4000):
        counts.append(choose.randint(-(10 ** choose.randint(1, 16)), 10 ** choose.randint(1, 16)))
        factors.append(choose.choice([-1, 1]) * choose.choice([
            choose.uniform(0.01, 10.0),
            round(choose.uniform(0.01, 10.0), choose.randint(1, 4)) or 1.0,
            choose.randint(1, 64) / 2 ** choose.randint(0, 6),
            2.0 ** choose.randint(-5, 5),
        ]))
    deltas = [dt.timedelta(microseconds=count) for count in counts]

    @hg.graph
    def scale(value: hg.TS[dt.timedelta], factor: hg.TS[float]) -> hg.TSL[hg.TS[dt.timedelta], hg.Size[2]]:
        return hg.TSL.from_ts(value * factor, value / factor)

    out = eval_node(scale, deltas, factors)
    for delta, factor, row in zip(deltas, factors, out, strict=True):
        assert (row[0], row[1]) == (delta * factor, delta / factor), (delta, factor)

    longest = dt.timedelta(microseconds=2**63 - 1)
    assert eval_node(hg.mul_, [longest], [1.0]) == [longest]
