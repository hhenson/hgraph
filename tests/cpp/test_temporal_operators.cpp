#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/std/value_util.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/runtime/global_state.h>
#include <hgraph/types/temporal.h>

#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <chrono>

namespace
{
    using namespace hgraph;
    using namespace hgraph::testing;
    using namespace std::chrono;

    [[nodiscard]] CivilDate date(int year_value, unsigned month_value,
                                 unsigned day_value)
    {
        return CivilDate{
            year{year_value}, month{month_value}, day{day_value}};
    }

    struct TimeInRangeGraph
    {
        static Port<TS<hgraph::stdlib::CmpResult>> compose(Wiring &w, Port<TS<Time>> open, Port<TS<Time>> close)
        {
            return wire<hgraph::stdlib::evaluation_time_in_range>(w, open, close).as<TS<hgraph::stdlib::CmpResult>>();
        }
    };

    using IntWindow = TSB<"WindowResult[int]", Field<"buffer", TS<HomogeneousTuple<Int>>>,
                          Field<"index", TS<HomogeneousTuple<DateTime>>>>;

    template <typename PeriodType>
    struct WindowBufferGraph
    {
        static Port<TS<HomogeneousTuple<Int>>> compose(Wiring &w, Port<TS<Int>> ts, Scalar<"period", PeriodType> period)
        {
            auto window = wire<hgraph::stdlib::window>(w, ts, period.value());
            return wire<hgraph::stdlib::getattr_>(w, window, Str{"buffer"}).template as<TS<HomogeneousTuple<Int>>>();
        }
    };

    struct BatchGraph
    {
        static Port<TS<HomogeneousTuple<Int>>> compose(Wiring &w, Port<TS<Bool>> condition, Port<TS<Int>> ts,
                                                       Scalar<"buffer_length", Int> length)
        {
            return wire<hgraph::stdlib::batch, TS<HomogeneousTuple<Int>>>(w, condition, ts, MIN_TD, length.value());
        }
    };

    struct NegativeWindowGraph
    {
        static Port<IntWindow> compose(Wiring &w, Port<TS<Int>> ts)
        {
            return wire<hgraph::stdlib::window, IntWindow>(w, ts, Int{-1});
        }
    };
}  // namespace

TEST_CASE("evaluation_time_in_range includes both ends of a daily window that crosses midnight")
{
    using hgraph::stdlib::CmpResult;
    hgraph::stdlib::register_standard_operators();

    // The state of the window [open, close] when a run starts ``at`` past
    // midnight, and one microsecond later if it changes then.
    const auto states = [](Time open, Time close, TimeDelta at) {
        const DateTime start = DateTime{} + days{1} + at;
        return eval_node_with_options<TimeInRangeGraph>(
            EvalNodeRunOptions{.start_time = start, .end_time = start + 2 * MIN_TD}, values<Time>(open),
            values<Time>(close));
    };
    const TimeDelta two    = hours{2};
    const Time      ten_pm = time_of_day(22, 0);
    const Time      two_am = time_of_day(2, 0);

    CHECK_OUTPUT(states(ten_pm, two_am, two - 2 * MIN_TD), values<CmpResult>(CmpResult::EQ));
    CHECK_OUTPUT(states(ten_pm, two_am, two - MIN_TD), values<CmpResult>(CmpResult::EQ));
    // At the exact end, then out of the window one tick later.
    CHECK_OUTPUT(states(ten_pm, two_am, two), values<CmpResult>(CmpResult::EQ, CmpResult::LT));
    CHECK_OUTPUT(states(ten_pm, two_am, two + MIN_TD), values<CmpResult>(CmpResult::LT));
    CHECK_OUTPUT(states(ten_pm, two_am, hours{22} - MIN_TD),
                 values<CmpResult>(CmpResult::LT, CmpResult::EQ));
    // A window within one day already included its end.
    CHECK_OUTPUT(states(time_of_day(1, 0), two_am, two), values<CmpResult>(CmpResult::EQ, CmpResult::LT));
}

TEST_CASE("window refuses a negative period while wiring and keeps a zero one")
{
    using Catch::Matchers::ContainsSubstring;
    hgraph::stdlib::register_standard_operators();
    const auto buffer = [](std::initializer_list<Int> items) { return hgraph::stdlib::make_list<Int>(items); };

    CHECK_THROWS_WITH(eval_node<WindowBufferGraph<Int>>(values<Int>(1, 2), Int{-1}),
                      ContainsSubstring("window: period must not be negative"));
    CHECK_THROWS_WITH(eval_node<WindowBufferGraph<TimeDelta>>(values<Int>(1, 2), -MIN_TD),
                      ContainsSubstring("window: period must not be negative"));
    CHECK_THROWS_WITH(eval_node<NegativeWindowGraph>(values<Int>(1, 2)),
                      ContainsSubstring("window: period must not be negative"));

    CHECK_OUTPUT(eval_node<WindowBufferGraph<Int>>(values<Int>(1, 2), Int{0}), values<Value>(buffer({}), buffer({})));
    CHECK_OUTPUT(eval_node<WindowBufferGraph<TimeDelta>>(values<Int>(1, 2), TimeDelta{0}),
                 values<Value>(buffer({1}), buffer({2})));
}

TEST_CASE("batch treats a negative buffer length as no room")
{
    hgraph::stdlib::register_standard_operators();
    // As in 0.5.41, the first buffered tick overflows. It does not mean unlimited.
    for (const Int length : {Int{0}, Int{-1}})
    {
        CHECK_THROWS_WITH(eval_node<BatchGraph>(values<Bool>(false), values<Int>(1), length),
                          Catch::Matchers::ContainsSubstring("batch buffer length exceeded"));
    }
}

TEST_CASE("temporal graph operators use checked arithmetic and wiring-time policies")
{
    hgraph::stdlib::register_standard_operators();
    CHECK_OUTPUT(
        eval_node<hgraph::stdlib::add_>(
            values<CivilDate>(date(2025, 1, 31)),
            values<Period>(Period{0, 1}),
            arg<"month_end_policy">(MonthEndPolicy::Clamp)),
        values<CivilDate>(date(2025, 2, 28)));

    CHECK_OUTPUT(
        eval_node<hgraph::stdlib::temporal_round>(
            values<Duration>(
                Duration{500'000}, Duration{1'500'000},
                Duration{-500'000}, Duration{-1'500'000}),
            values<Duration>(
                Duration{1'000'000}, Duration{1'000'000},
                Duration{1'000'000}, Duration{1'000'000})),
        values<Duration>(
            Duration{0}, Duration{2'000'000}, Duration{0},
            Duration{-2'000'000}));

    CHECK_OUTPUT(
        eval_node<hgraph::stdlib::add_>(
            values<CivilDate>(date(2025, 1, 31)),
            values<CivilTime>(time_of_day(9, 30))),
        values<CivilDateTime>(
            CivilDateTime{date(2025, 1, 31), 9, 30}));

    CHECK_OUTPUT(
        eval_node<hgraph::stdlib::temporal_floor>(
            values<Instant>(Instant{Duration{15}}),
            values<Duration>(Duration{10}),
            arg<"origin">(Instant{Duration{5}})),
        values<Instant>(Instant{Duration{15}}));

    CHECK_THROWS_AS(
        eval_node<hgraph::stdlib::add_>(
            values<Instant>(Instant::max()),
            values<Duration>(Duration{1})),
        std::exception);
}

TEST_CASE("datepart truncates datetime values to midnight")
{
    hgraph::stdlib::register_standard_operators();
    const DateTime before_epoch =
        DateTime{sys_days{date(1969, 12, 31)}} + hours{23};
    const DateTime after_epoch =
        DateTime{sys_days{date(2024, 11, 1)}} + hours{15} +
        minutes{42} + microseconds{123456};

    CHECK_OUTPUT(
        eval_node<hgraph::stdlib::datepart>(
            values<DateTime>(before_epoch, after_epoch)),
        values<DateTime>(DateTime{sys_days{date(1969, 12, 31)}},
                         DateTime{sys_days{date(2024, 11, 1)}}));
}

TEST_CASE("timedelta floor division uses Python quotient semantics")
{
    hgraph::stdlib::register_standard_operators();

    CHECK_OUTPUT(
        eval_node<hgraph::stdlib::floordiv_>(
            values<TimeDelta>(seconds{7}, seconds{-7}, seconds{7}),
            values<TimeDelta>(seconds{3}, seconds{3}, seconds{-3})),
        values<Int>(2, -3, -3));

    CHECK_THROWS(
        eval_node<hgraph::stdlib::floordiv_>(
            values<TimeDelta>(seconds{7}),
            values<TimeDelta>(seconds{0})));
}

TEST_CASE("timedelta multiplication accepts a numeric left operand")
{
    hgraph::stdlib::register_standard_operators();

    CHECK_OUTPUT(
        eval_node<hgraph::stdlib::mul_>(
            values<Int>(4),
            values<TimeDelta>(seconds{3})),
        values<TimeDelta>(seconds{12}));
    CHECK_OUTPUT(
        eval_node<hgraph::stdlib::mul_>(
            values<Float>(1.5),
            values<TimeDelta>(seconds{2})),
        values<TimeDelta>(seconds{3}));
}

TEST_CASE("datetime getattr exposes native date and time values")
{
    hgraph::stdlib::register_standard_operators();
    const DateTime before_epoch =
        DateTime{sys_days{date(1969, 12, 31)}} + hours{23} +
        minutes{59} + seconds{58} + microseconds{654321};
    const DateTime after_epoch =
        DateTime{sys_days{date(2024, 11, 1)}} + hours{15} +
        minutes{42} + seconds{17} + microseconds{123456};

    CHECK_OUTPUT(
        eval_node<hgraph::stdlib::getattr_>(
            values<DateTime>(before_epoch, after_epoch),
            arg<"attr">(Str{"date"})),
        values<Date>(date(1969, 12, 31), date(2024, 11, 1)));
    CHECK_OUTPUT(
        eval_node<hgraph::stdlib::getattr_>(
            values<DateTime>(before_epoch, after_epoch),
            arg<"attr">(Str{"time"})),
        values<Time>(time_of_day(23, 59, 58, 654321),
                     time_of_day(15, 42, 17, 123456)));
}

TEST_CASE("temporal zone graph operators resolve through GlobalState")
{
    hgraph::stdlib::register_standard_operators();
    GlobalState state;
    const auto provider = make_time_zone_provider();
    set_time_zone_provider(state.view(), provider);
    GlobalContext context{state};

    const ZoneId zone{"America/New_York"};
    const Instant instant{
        sys_days{date(2025, 1, 15)}.time_since_epoch() + hours{12}};
    const ZonedDateTime expected =
        hgraph::at_zone(instant, zone, *provider);
    CHECK_OUTPUT(
        eval_node<hgraph::stdlib::at_zone>(
            values<Instant>(instant), values<ZoneId>(zone)),
        values<ZonedDateTime>(expected));
    CHECK_OUTPUT(
        eval_node<hgraph::stdlib::add_>(
            values<ZonedDateTime>(expected),
            values<Duration>(hours{24})),
        values<ZonedDateTime>(
            hgraph::checked_add(
                expected, hours{24}, *provider)));

    const CivilDateTime fold{date(2025, 11, 2), 1, 30};
    const auto latest = hgraph::resolve(
        fold, zone, *provider, AmbiguousTimePolicy::Latest);
    CHECK_OUTPUT(
        eval_node<hgraph::stdlib::resolve_civil>(
            values<CivilDateTime>(fold), values<ZoneId>(zone),
            arg<"ambiguous">(AmbiguousTimePolicy::Latest),
            arg<"nonexistent">(NonexistentTimePolicy::Reject)),
        values<ZonedDateTime>(latest));
}

TEST_CASE("temporal range graph operators preserve concrete schemas")
{
    hgraph::stdlib::register_standard_operators();
    const InstantRange whole =
        InstantRange::bounded(Instant{Duration{0}},
                              Instant{Duration{10}});
    const InstantRange middle =
        InstantRange::bounded(Instant{Duration{2}},
                              Instant{Duration{8}});

    CHECK_OUTPUT(
        eval_node<hgraph::stdlib::range_contains>(
            values<InstantRange>(whole),
            values<InstantRange>(middle)),
        values<Bool>(true));
    CHECK_OUTPUT(
        eval_node<hgraph::stdlib::range_difference>(
            values<InstantRange>(whole),
            values<InstantRange>(middle)),
        values<InstantRangeSet>(
            InstantRangeSet{
                InstantRange::bounded(
                    Instant{Duration{0}}, Instant{Duration{2}}),
                InstantRange::bounded(
                    Instant{Duration{8}}, Instant{Duration{10}})}));
    CHECK_OUTPUT(
        eval_node<hgraph::stdlib::range_overlaps>(
            values<InstantRange>(whole),
            values<InstantRange>(middle)),
        values<Bool>(true));
    CHECK_OUTPUT(
        eval_node<hgraph::stdlib::range_hull>(
            values<InstantRange>(
                InstantRange::bounded(
                    Instant{Duration{0}}, Instant{Duration{2}})),
            values<InstantRange>(
                InstantRange::bounded(
                    Instant{Duration{8}}, Instant{Duration{10}}))),
        values<InstantRange>(whole));
    CHECK_OUTPUT(
        eval_node<hgraph::stdlib::range_shift>(
            values<InstantRange>(whole),
            values<Duration>(Duration{5})),
        values<InstantRange>(
            InstantRange::bounded(
                Instant{Duration{5}}, Instant{Duration{15}})));
    CHECK_OUTPUT(
        eval_node<hgraph::stdlib::range_extent>(
            values<InstantRange>(whole)),
        values<Duration>(Duration{10}));
}

namespace
{
    template <typename T> struct TemporalIdentity
    {
        static void eval(In<"value", TS<T>> value, Out<TS<T>> out)
        {
            out.set(value.value());
        }
    };
}

TEST_CASE("native zoned time wiring retains independent equal publications", "[temporal][zoned-time]")
{
    const ZonedTime first{time_of_day(9, 30, 0, 123456), ZoneId{"US/Eastern"}};
    const ZonedTime other{first.time(), ZoneId{"America/New_York"}};
    const auto retained = eval_node<TemporalIdentity<ZonedTime>>(values<ZonedTime>(first, first, std::nullopt, other));
    CHECK_OUTPUT(retained, values<ZonedTime>(first, first, std::nullopt, other));
    const auto second = eval_node<TemporalIdentity<ZonedTime>>(values<ZonedTime>(other));
    CHECK_OUTPUT(second, values<ZonedTime>(other));
    CHECK_OUTPUT(retained, values<ZonedTime>(first, first, std::nullopt, other));
}

TEST_CASE("native tenor wiring publishes both zero forms separately", "[temporal][tenor]")
{
    const auto civil = Tenor::months_days(0, 0);
    const auto business = Tenor::business_days(0);
    const auto expected = values<Tenor>(civil, civil, std::nullopt, business, Tenor::months_days(-12, 7));
    CHECK_OUTPUT(eval_node<TemporalIdentity<Tenor>>(expected), expected);
}
