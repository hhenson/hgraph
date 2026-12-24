#include "../../src/hgraph/types/time_zone_closing_rule.h"
#include "../../src/hgraph/types/time_zone_data_version.h"

#include <hgraph/lib/std/standard_types.h>
#include <hgraph/types/temporal.h>

#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <fstream>
#include <limits>
#include <sstream>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

namespace
{
    using namespace hgraph;
    using namespace std::chrono;

    [[nodiscard]] CivilDate date(int year_value, unsigned month_value,
                                 unsigned day_value)
    {
        return CivilDate{year{year_value}, month{month_value}, day{day_value}};
    }

    [[nodiscard]] Instant instant(CivilDate value, CivilTime time = {})
    {
        return Instant{
            sys_days{value}.time_since_epoch() +
            microseconds{time.microseconds}};
    }

    class FakeTimeZoneProvider final : public TimeZoneProvider
    {
      public:
        [[nodiscard]] std::string_view version() const noexcept override
        {
            return "test-2026a";
        }

        [[nodiscard]] bool contains(ZoneId zone) const noexcept override
        {
            return zone.valid() && zone.name() == "Test/Zone";
        }

        [[nodiscard]] OffsetInfo at(Instant value,
                                    ZoneId zone) const override
        {
            if (!contains(zone))
            {
                throw std::invalid_argument("unknown test zone");
            }
            ++at_calls;
            return OffsetInfo{3600, value, checked_add(value, Duration{1})};
        }

        [[nodiscard]] LocalResolution resolve(
            CivilDateTime local, ZoneId zone) const override
        {
            if (!contains(zone))
            {
                throw std::invalid_argument("unknown test zone");
            }
            ++resolve_calls;
            if (local.hour() == 1)
            {
                return LocalResolution{
                    LocalResolutionKind::Ambiguous,
                    {Instant{Duration{100}}, 3600},
                    {Instant{Duration{200}}, 0}};
            }
            if (local.hour() == 2)
            {
                return LocalResolution{
                    LocalResolutionKind::Nonexistent,
                    {Instant{Duration{299}}, 3600},
                    {Instant{Duration{300}}, 7200}};
            }
            return LocalResolution{
                LocalResolutionKind::Unique,
                {Instant{Duration{local.epoch_microseconds()}}, 3600}, {}};
        }

        mutable std::size_t at_calls{0};
        mutable std::size_t resolve_calls{0};
    };
}  // namespace

static_assert(std::is_standard_layout_v<hgraph::CivilDateTime>);
static_assert(std::is_trivially_copyable_v<hgraph::CivilDateTime>);
static_assert(std::is_standard_layout_v<hgraph::Period>);
static_assert(std::is_trivially_copyable_v<hgraph::Period>);
static_assert(std::is_standard_layout_v<hgraph::ZoneId>);
static_assert(std::is_trivially_copyable_v<hgraph::ZoneId>);
static_assert(std::is_standard_layout_v<hgraph::ZonedDateTime>);
static_assert(std::is_trivially_copyable_v<hgraph::ZonedDateTime>);
static_assert(std::is_standard_layout_v<hgraph::InstantRange>);
static_assert(std::is_trivially_copyable_v<hgraph::InstantRange>);
static_assert(std::is_standard_layout_v<hgraph::InstantRangeSet>);
static_assert(std::is_trivially_copyable_v<hgraph::InstantRangeSet>);

TEST_CASE("temporal checked arithmetic rejects overflow and rounds ties to even")
{
    CHECK(checked_add(Instant{Duration{10}}, Duration{2}) ==
          Instant{Duration{12}});
    CHECK(checked_subtract(Instant{Duration{10}}, Instant{Duration{3}}) ==
          Duration{7});
    CHECK_THROWS_AS(
        checked_add(Instant::max(), Duration{1}), std::overflow_error);
    CHECK_THROWS_AS(
        checked_negate(Duration{std::numeric_limits<std::int64_t>::min()}),
        std::overflow_error);

    CHECK(checked_multiply(Duration{1}, 0.5) == Duration{0});
    CHECK(checked_multiply(Duration{3}, 0.5) == Duration{2});
    CHECK(checked_multiply(Duration{-3}, 0.5) == Duration{-2});
    CHECK(checked_divide(Duration{1}, std::int64_t{2}) == Duration{0});
    CHECK(checked_divide(Duration{3}, std::int64_t{2}) == Duration{2});
    CHECK(checked_divide(Duration{-3}, std::int64_t{2}) == Duration{-2});

    CHECK(round(Duration{500'000}, Duration{1'000'000}) == Duration{0});
    CHECK(round(Duration{-500'000}, Duration{1'000'000}) == Duration{0});
    CHECK(round(Duration{1'500'000}, Duration{1'000'000}) ==
          Duration{2'000'000});
    CHECK(round(Duration{-1'500'000}, Duration{1'000'000}) ==
          Duration{-2'000'000});
    CHECK(floor(Duration{-1}, Duration{1'000'000}) ==
          Duration{-1'000'000});
    CHECK(ceil(Duration{-1}, Duration{1'000'000}) == Duration{0});
    CHECK(ceil(Duration::min(), Duration::max()) ==
          Duration{-std::numeric_limits<std::int64_t>::max()});
    CHECK_THROWS_AS(floor(Duration::min(), Duration::max()),
                    std::overflow_error);

    CHECK(ceil(Instant::min(), Duration::max(), Instant::max()) ==
          Instant{Duration{-std::numeric_limits<std::int64_t>::max()}});
    CHECK(round(Instant::min(), Duration::max(), Instant::max()) ==
          Instant{Duration{-std::numeric_limits<std::int64_t>::max()}});
    CHECK_THROWS_AS(
        floor(Instant::min(), Duration::max(), Instant::max()),
        std::overflow_error);
    CHECK(floor(Instant::max(), Duration::max(), Instant::min()) ==
          Instant{Duration{
              std::numeric_limits<std::int64_t>::max() - 1}});
    CHECK_THROWS_AS(
        ceil(Instant::max(), Duration::max(), Instant::min()),
        std::overflow_error);
}

TEST_CASE("civil datetime validates fields and supplies Python-compatible accessors")
{
    const CivilDateTime value{date(2026, 7, 23), 21, 5, 6, 7};
    CHECK(value.date() == date(2026, 7, 23));
    CHECK(value.time() == time_of_day(21, 5, 6, 7));
    CHECK(value.year() == 2026);
    CHECK(value.month() == 7);
    CHECK(value.day() == 23);
    CHECK(value.hour() == 21);
    CHECK(value.minute() == 5);
    CHECK(value.second() == 6);
    CHECK(value.microsecond() == 7);
    CHECK(value.weekday() == 3);  // Python-compatible Monday == 0.
    CHECK(value.isoweekday() == 4);
    CHECK(value.day_of_year() == 204);
    CHECK(format_civil_datetime(value) == "2026-07-23T21:05:06.000007");

    CHECK_THROWS_AS(
        (CivilDateTime{date(2026, 2, 29), CivilTime{}}),
        std::invalid_argument);
    CHECK_THROWS_AS(
        (CivilDateTime{date(2026, 1, 1), 24}), std::invalid_argument);
}

TEST_CASE("civil dates reject a far out-of-range day instead of wrapping the year")
{
    const CivilDate start = date(2026, 1, 1);
    // 23'936'532 days is 65'536 years: a 16-bit year wraps back to the start.
    for (const std::int64_t days : {3'000'000, 23'936'532, 24'000'000})
    {
        INFO(days);
        CHECK_THROWS_AS(checked_add_days(start, days), std::overflow_error);
        CHECK_THROWS_AS(checked_add_days(start, -days), std::overflow_error);
        CHECK_THROWS_AS(apply_period(start, Period{0, 0, days}, MonthEndPolicy::Reject),
                        std::overflow_error);
        CHECK_THROWS_AS(apply_period(start, Period{0, 0, -days}, MonthEndPolicy::Reject),
                        std::overflow_error);
    }

    CHECK(checked_add_days(date(9999, 12, 30), 1) == date(9999, 12, 31));
    CHECK_THROWS_AS(checked_add_days(date(9999, 12, 31), 1), std::overflow_error);
    CHECK(checked_add_days(date(1, 1, 2), -1) == date(1, 1, 1));
    CHECK_THROWS_AS(checked_add_days(date(1, 1, 1), -1), std::overflow_error);

    CHECK(format_instant(Instant{Duration{253'402'300'799'999'999}}) ==
          "9999-12-31T23:59:59.999999Z");
    CHECK_THROWS_AS(format_instant(Instant{Duration{253'402'300'800'000'000}}),
                    std::overflow_error);
    CHECK_THROWS_AS(format_instant(Instant{Duration{2'069'883'590'400'000'000}}),
                    std::overflow_error);
}

TEST_CASE("periods normalize months and apply explicit month-end policies")
{
    CHECK(Period{1} == Period{0, 12});
    CHECK(checked_add(Period{0, 10, 2}, Period{0, 3, -1}) ==
          Period{1, 1, 1});

    const CivilDate january_end = date(2025, 1, 31);
    CHECK_THROWS_AS(
        apply_period(january_end, Period{0, 1},
                     MonthEndPolicy::Reject),
        std::invalid_argument);
    CHECK(apply_period(january_end, Period{0, 1},
                       MonthEndPolicy::Clamp) ==
          date(2025, 2, 28));
    CHECK(apply_period(date(2024, 2, 29), Period{1},
                       MonthEndPolicy::PreserveEndOfMonth) ==
          date(2025, 2, 28));
    CHECK(apply_period(date(2024, 3, 31), Period{0, -1},
                       MonthEndPolicy::Clamp) ==
          date(2024, 2, 29));
    CHECK(apply_period(date(2025, 1, 30), Period{0, 1, 1},
                       MonthEndPolicy::Clamp) ==
          date(2025, 3, 1));
}

TEST_CASE("zone identifiers are compact interned exact-name values")
{
    const ZoneId utc{"UTC"};
    const ZoneId utc_again{"UTC"};
    const ZoneId new_york{"America/New_York"};
    CHECK(utc.valid());
    CHECK(utc == utc_again);
    CHECK(utc != new_york);
    CHECK(utc.name() == "UTC");
    CHECK(ZoneId::valid_syntax("Etc/GMT+4"));
    CHECK_FALSE(ZoneId::valid_syntax("../UTC"));
    CHECK_FALSE(ZoneId::valid_syntax("America//New_York"));
    CHECK_FALSE(ZoneId::valid_syntax("America\\New_York"));
    CHECK_FALSE(ZoneId::from_payload({utc.slot(), 0, utc.name_tag()}).valid());
    CHECK_FALSE(ZoneId::from_payload(
                    {utc.slot(), utc.generation(),
                     static_cast<std::uint16_t>(utc.name_tag() + 1)})
                    .valid());

    std::unordered_set<ZoneId> values{utc, utc_again, new_york};
    CHECK(values.size() == 2);

    clear_zone_name_registry();
    CHECK_FALSE(utc.valid());
    CHECK_THROWS_AS(utc.name(), std::invalid_argument);
    const ZoneId reloaded{"UTC"};
    CHECK(reloaded.slot() == utc.slot());
    CHECK(reloaded.generation() ==
          static_cast<std::uint16_t>(utc.generation() + 1));
    CHECK(reloaded.name() == "UTC");
}

TEST_CASE("native zone bindings are withdrawn before zone generations reset")
{
    const auto provider = make_time_zone_provider();
    const ZoneId original{"UTC"};
    const Instant sample{Duration{0}};
    CHECK(at_zone(sample, original, *provider).offset_seconds() == 0);
    CHECK(at_zone(sample, original, *provider).offset_seconds() == 0);

    clear_time_zone_provider_cache();
    clear_zone_name_registry();
    CHECK_FALSE(original.valid());

    const ZoneId reloaded{"UTC"};
    CHECK(reloaded.slot() == original.slot());
    CHECK(reloaded.generation() ==
          static_cast<std::uint16_t>(original.generation() + 1));
    CHECK(at_zone(sample, reloaded, *provider).offset_seconds() == 0);
}

TEST_CASE("range algebra preserves endpoint topology and fixed capacity")
{
    using R = InstantRange;
    const Instant t0{Duration{0}};
    const Instant t1{Duration{1}};
    const Instant t2{Duration{2}};
    const Instant t3{Duration{3}};

    const R left = R::bounded(t0, t1);
    const R right = R::bounded(t1, t2);
    CHECK(left.adjacent(right));
    CHECK(left.mergeable(right));
    CHECK(left.merge(right) == R::bounded(t0, t2));
    CHECK_FALSE(R::bounded(t0, t1, Boundary::Open, Boundary::Open)
                    .adjacent(R::bounded(t1, t2, Boundary::Open,
                                         Boundary::Open)));

    const auto split =
        R::bounded(t0, t3).difference(R::bounded(t1, t2));
    REQUIRE(split.size() == 2);
    CHECK(split[0] == R::bounded(t0, t1));
    CHECK(split[1] == R::bounded(t2, t3));

    const auto separated = left.set_union(R::bounded(t2, t3));
    REQUIRE(separated.size() == 2);
    CHECK(separated[0] == left);
    CHECK(separated[1] == R::bounded(t2, t3));
    CHECK(R::make_empty().contains(R::make_empty()));
    CHECK(R::all().contains(left));
}

TEST_CASE("range algebra is exhaustive over a small endpoint domain")
{
    using R = TimeRange<int>;
    std::vector<R> ranges{R::make_empty(), R::all()};
    const auto add_unique = [&](R value) {
        if (std::find(ranges.begin(), ranges.end(), value) == ranges.end())
        {
            ranges.push_back(value);
        }
    };
    for (int endpoint = 0; endpoint <= 2; ++endpoint)
    {
        add_unique(R::from(endpoint, Boundary::Open));
        add_unique(R::from(endpoint, Boundary::Closed));
        add_unique(R::until(endpoint, Boundary::Open));
        add_unique(R::until(endpoint, Boundary::Closed));
    }
    for (int lower = 0; lower <= 2; ++lower)
    {
        for (int upper = lower; upper <= 2; ++upper)
        {
            for (const Boundary lower_boundary :
                 {Boundary::Open, Boundary::Closed})
            {
                for (const Boundary upper_boundary :
                     {Boundary::Open, Boundary::Closed})
                {
                    add_unique(R::bounded(lower, upper, lower_boundary,
                                          upper_boundary));
                }
            }
        }
    }

    for (const R &left : ranges)
    {
        CHECK(left.intersection(left) == left);
        for (const R &right : ranges)
        {
            const R intersection = left.intersection(right);
            CHECK(intersection == right.intersection(left));
            CHECK(left.contains(right) ==
                  (intersection == right));

            const auto difference = left.difference(right);
            const auto union_result = left.set_union(right);
            CHECK(difference.size() <= 2);
            CHECK(union_result.size() <= 2);
            for (int point = -1; point <= 3; ++point)
            {
                const bool in_difference = std::any_of(
                    difference.begin(), difference.end(),
                    [&](const R &part) { return part.contains(point); });
                const bool in_union = std::any_of(
                    union_result.begin(), union_result.end(),
                    [&](const R &part) { return part.contains(point); });
                CHECK(intersection.contains(point) ==
                      (left.contains(point) && right.contains(point)));
                CHECK(in_difference ==
                      (left.contains(point) && !right.contains(point)));
                CHECK(in_union ==
                      (left.contains(point) || right.contains(point)));
            }
        }
    }
}

TEST_CASE("iteration, partitioning, shifting, and bucketing are allocation-free surfaces")
{
    const InstantRange range =
        InstantRange::bounded(Instant{Duration{0}}, Instant{Duration{5}});
    std::vector<std::int64_t> coordinates;
    iterate(range, Duration{2}, [&](Instant value) {
        coordinates.push_back(value.time_since_epoch().count());
    });
    CHECK(coordinates == std::vector<std::int64_t>{0, 2, 4});

    std::vector<InstantRange> pieces;
    partition(range, Duration{2},
              [&](InstantRange value) { pieces.push_back(value); });
    REQUIRE(pieces.size() == 3);
    CHECK(pieces.back() ==
          InstantRange::bounded(Instant{Duration{4}}, Instant{Duration{5}}));

    CHECK(bucket(Instant{Duration{-1}}, Duration{10}) ==
          InstantRange::bounded(Instant{Duration{-10}},
                                Instant{Duration{0}}));
    CHECK(extent(shift(range, Duration{10})) == Duration{5});

    std::vector<Instant> upper_edge;
    iterate(InstantRange::bounded(Instant::max(), Instant::max(),
                                  Boundary::Closed, Boundary::Closed),
            Duration{1},
            [&](Instant value) { upper_edge.push_back(value); });
    CHECK(upper_edge == std::vector<Instant>{Instant::max()});

    std::vector<InstantRange> clipped_at_upper_edge;
    partition(
        InstantRange::bounded(
            checked_subtract(Instant::max(), Duration{5}), Instant::max()),
        Duration{10},
        [&](InstantRange value) { clipped_at_upper_edge.push_back(value); });
    REQUIRE(clipped_at_upper_edge.size() == 1);
    CHECK(clipped_at_upper_edge.front() ==
          InstantRange::bounded(
              checked_subtract(Instant::max(), Duration{5}), Instant::max()));
}

TEST_CASE("duration canonical form has exactly one representation")
{
    CHECK(format_duration(Duration{0}) == "0us");
    CHECK(format_duration(Duration{-86'400'000'000}) ==
          "-86400000000us");
    CHECK(parse_duration("1us") == Duration{1});
    CHECK(parse_duration("-9223372036854775808us") ==
          Duration{std::numeric_limits<std::int64_t>::min()});
    CHECK_THROWS_AS(parse_duration("+1us"), std::invalid_argument);
    CHECK_THROWS_AS(parse_duration("01us"), std::invalid_argument);
    CHECK_THROWS_AS(parse_duration("-0us"), std::invalid_argument);
    CHECK_THROWS_AS(parse_duration("1"), std::invalid_argument);
    CHECK_THROWS_AS(parse_duration("9223372036854775808us"),
                    std::invalid_argument);
    CHECK_THROWS_AS(parse_duration("PT1S"), std::invalid_argument);
}

TEST_CASE("date tz provider resolves timeline, folds, and gaps deterministically")
{
    const auto provider = make_time_zone_provider();
    REQUIRE(provider);
    CHECK_FALSE(provider->version().empty());
    const ZoneId new_york{"America/New_York"};
    REQUIRE(provider->contains(new_york));

    const Instant winter = instant(date(2025, 1, 15), time_of_day(12, 0));
    const ZonedDateTime zoned = at_zone(winter, new_york, *provider);
    CHECK(zoned.offset_seconds() == -5 * 3600);
    CHECK(zoned.civil() == CivilDateTime{date(2025, 1, 15), 7});

    const CivilDateTime fold{date(2025, 11, 2), 1, 30};
    CHECK_THROWS_AS(resolve(fold, new_york, *provider),
                    std::invalid_argument);
    const auto early =
        resolve(fold, new_york, *provider, AmbiguousTimePolicy::Earliest);
    const auto late =
        resolve(fold, new_york, *provider, AmbiguousTimePolicy::Latest);
    CHECK(checked_subtract(late.instant(), early.instant()) ==
          std::chrono::hours{1});
    CHECK(early.offset_seconds() == -4 * 3600);
    CHECK(late.offset_seconds() == -5 * 3600);

    const CivilDateTime gap{date(2025, 3, 9), 2, 30};
    CHECK_THROWS_AS(resolve(gap, new_york, *provider),
                    std::invalid_argument);
    const auto before = resolve(
        gap, new_york, *provider, AmbiguousTimePolicy::Reject,
        NonexistentTimePolicy::PreviousValid);
    const auto after = resolve(
        gap, new_york, *provider, AmbiguousTimePolicy::Reject,
        NonexistentTimePolicy::NextValid);
    CHECK(before.civil() ==
          CivilDateTime{date(2025, 3, 9), 1, 59, 59, 999999});
    CHECK(after.civil() == CivilDateTime{date(2025, 3, 9), 3});
    CHECK(checked_subtract(after.instant(), before.instant()) == Duration{1});
}

TEST_CASE("date tz provider covers non-hour transitions, skipped days, history, and links")
{
    const auto provider = make_time_zone_provider();
    REQUIRE(provider);

    const ZoneId lord_howe{"Australia/Lord_Howe"};
    REQUIRE(provider->contains(lord_howe));
    const CivilDateTime half_hour_fold{
        date(2025, 4, 6), 1, 45};
    const auto half_hour_early =
        resolve(half_hour_fold, lord_howe, *provider,
                AmbiguousTimePolicy::Earliest);
    const auto half_hour_late =
        resolve(half_hour_fold, lord_howe, *provider,
                AmbiguousTimePolicy::Latest);
    CHECK(checked_subtract(half_hour_late.instant(),
                           half_hour_early.instant()) ==
          std::chrono::minutes{30});
    CHECK(half_hour_early.offset_seconds() == 11 * 3600);
    CHECK(half_hour_late.offset_seconds() == 10 * 3600 + 30 * 60);

    const ZoneId apia{"Pacific/Apia"};
    REQUIRE(provider->contains(apia));
    const CivilDateTime skipped_day{date(2011, 12, 30), 12};
    CHECK_THROWS_AS(resolve(skipped_day, apia, *provider),
                    std::invalid_argument);
    const auto skipped_before = resolve(
        skipped_day, apia, *provider, AmbiguousTimePolicy::Reject,
        NonexistentTimePolicy::PreviousValid);
    const auto skipped_after = resolve(
        skipped_day, apia, *provider, AmbiguousTimePolicy::Reject,
        NonexistentTimePolicy::NextValid);
    CHECK(skipped_before.civil() ==
          CivilDateTime{date(2011, 12, 29), 23, 59, 59, 999999});
    CHECK(skipped_after.civil() ==
          CivilDateTime{date(2011, 12, 31), 0});
    CHECK(checked_subtract(skipped_after.instant(),
                           skipped_before.instant()) == Duration{1});

    const ZoneId paris{"Europe/Paris"};
    REQUIRE(provider->contains(paris));
    CHECK(at_zone(instant(date(1900, 1, 1)), paris, *provider)
              .offset_seconds() == 561);

    const ZoneId link{"US/Eastern"};
    const ZoneId canonical{"America/New_York"};
    REQUIRE(provider->contains(link));
    REQUIRE(provider->contains(ZoneId{"UTC"}));
    REQUIRE(provider->contains(ZoneId{"Etc/UTC"}));
    for (const auto name : {"utc", "america/new_york", "Etc/Unknown", "Missing/Zone"}) {
        CHECK_FALSE(provider->contains(ZoneId{name}));
        CHECK_THROWS(at_zone(instant(date(2026, 1, 15)), ZoneId{name}, *provider));
    }
    const Instant sample =
        instant(date(2025, 7, 1), time_of_day(12, 0));
    const auto linked = at_zone(sample, link, *provider);
    const auto canonical_value =
        at_zone(sample, canonical, *provider);
    CHECK(linked.zone() != canonical_value.zone());
    CHECK(linked.same_instant(canonical_value));
    CHECK(linked.offset_seconds() ==
          canonical_value.offset_seconds());
}

TEST_CASE("the text of a zoned datetime has the seconds of its offset where there are some (hgraph#2542)")
{
    const auto provider = make_time_zone_provider();
    const auto text = [&](const char *zone, Instant when) {
        return format_zoned_datetime(at_zone(when, ZoneId{zone}, *provider));
    };
    // London kept its own mean time, 75 seconds behind, until 1847.
    CHECK(text("Europe/London", instant(date(1836, 4, 24))) == "1836-04-23T23:58:45-00:01:15[Europe/London]");
    CHECK(text("Europe/Paris", instant(date(1900, 1, 1))) == "1900-01-01T00:09:21+00:09:21[Europe/Paris]");
    CHECK(text("America/New_York", instant(date(2025, 1, 15))) == "2025-01-14T19:00:00-05:00[America/New_York]");
}

TEST_CASE("provider applies a zone's closing rule after its last listed change")
{
    // hgraph#2541: compiled zone files list changes up to 2037 and end with
    // the rule that continues.  python/tests/test_temporal_types.py holds the
    // same vectors, which every platform's wheel runs.
    const auto provider = make_time_zone_provider();
    REQUIRE(provider);

    struct Vector
    {
        const char   *zone;
        int           year;
        CivilDate     fold_day;
        int           fold_hour;
        CivilDate     gap_day;
        int           gap_hour;
        std::int32_t  january;
        std::int32_t  july;
    };
    const std::vector<Vector> vectors{
        {"Europe/London", 2038, date(2038, 10, 31), 1, date(2038, 3, 28), 1, 0, 3600},
        {"Europe/London", 2050, date(2050, 10, 30), 1, date(2050, 3, 27), 1, 0, 3600},
        {"Europe/London", 2100, date(2100, 10, 31), 1, date(2100, 3, 28), 1, 0, 3600},
        {"America/New_York", 2038, date(2038, 11, 7), 1, date(2038, 3, 14), 2, -18000, -14400},
        {"America/New_York", 2050, date(2050, 11, 6), 1, date(2050, 3, 13), 2, -18000, -14400},
        {"America/New_York", 2100, date(2100, 11, 7), 1, date(2100, 3, 14), 2, -18000, -14400},
        {"Australia/Sydney", 2038, date(2038, 4, 4), 2, date(2038, 10, 3), 2, 39600, 36000},
        {"Australia/Sydney", 2050, date(2050, 4, 3), 2, date(2050, 10, 2), 2, 39600, 36000},
        {"Australia/Sydney", 2100, date(2100, 4, 4), 2, date(2100, 10, 3), 2, 39600, 36000},
    };
    for (const auto &vector : vectors)
    {
        CAPTURE(vector.zone, vector.year);
        const ZoneId zone{vector.zone};
        const auto   summer = std::max(vector.january, vector.july);
        const auto   winter = std::min(vector.january, vector.july);

        for (const auto &[month_value, offset] :
             {std::pair{1U, vector.january}, std::pair{7U, vector.july}})
        {
            const CivilDateTime local{date(vector.year, month_value, 1), 9, 30};
            const auto          resolved = resolve(local, zone, *provider);
            CHECK(resolved.offset_seconds() == offset);
            CHECK(at_zone(resolved.instant(), zone, *provider) == resolved);
        }

        const CivilDateTime fold{vector.fold_day, vector.fold_hour, 30};
        CHECK_THROWS_AS(resolve(fold, zone, *provider), std::invalid_argument);
        const auto early = resolve(fold, zone, *provider, AmbiguousTimePolicy::Earliest);
        const auto late  = resolve(fold, zone, *provider, AmbiguousTimePolicy::Latest);
        CHECK(early.offset_seconds() == summer);
        CHECK(late.offset_seconds() == winter);
        CHECK(checked_subtract(late.instant(), early.instant()) == std::chrono::hours{1});
        CHECK(convert_zone(late, zone, *provider) == late);
        CHECK(checked_add(early, std::chrono::hours{1}, *provider) == late);

        const CivilDateTime gap{vector.gap_day, vector.gap_hour, 30};
        CHECK_THROWS_AS(resolve(gap, zone, *provider), std::invalid_argument);
        const auto before = resolve(gap, zone, *provider, AmbiguousTimePolicy::Reject,
                                    NonexistentTimePolicy::PreviousValid);
        const auto after  = resolve(gap, zone, *provider, AmbiguousTimePolicy::Reject,
                                    NonexistentTimePolicy::NextValid);
        CHECK(before.civil() == CivilDateTime{vector.gap_day, vector.gap_hour - 1, 59, 59, 999999});
        CHECK(after.civil() == CivilDateTime{vector.gap_day, vector.gap_hour + 1});
        CHECK(before.offset_seconds() == winter);
        CHECK(after.offset_seconds() == summer);
        CHECK(checked_subtract(after.instant(), before.instant()) == Duration{1});

        // The stretches the provider reports meet at the change.
        const auto summer_start = provider->at(after.instant(), zone);
        CHECK(summer_start.begin == after.instant());
        CHECK(provider->at(before.instant(), zone).end == after.instant());
    }

    const ZoneId tokyo{"Asia/Tokyo"};
    for (const int year_value : {2038, 2050, 2100, 9999})
    {
        CAPTURE(year_value);
        for (const unsigned month_value : {1U, 7U})
        {
            const CivilDateTime local{date(year_value, month_value, 1), 9, 30};
            CHECK(resolve(local, tokyo, *provider).offset_seconds() == 9 * 3600);
        }
        // The hours London repeats and skips are ordinary ones here.
        CHECK(resolve(CivilDateTime{date(year_value, 10, 31), 1, 30}, tokyo, *provider).offset_seconds() == 9 * 3600);
        CHECK(resolve(CivilDateTime{date(year_value, 3, 28), 1, 30}, tokyo, *provider).offset_seconds() == 9 * 3600);
    }

    const ZoneId london{"Europe/London"};
    CHECK(resolve(CivilDateTime{date(9999, 7, 1), 9, 30}, london, *provider).offset_seconds() == 3600);
    CHECK(resolve(CivilDateTime{date(9999, 12, 31), 23, 59}, london, *provider).offset_seconds() == 0);
}

TEST_CASE("closing rules cover the forms zone files use")
{
    using hgraph::detail::ZoneClosingRule;
    using hgraph::detail::ZoneOffsetPeriod;
    const auto seconds_at = [](CivilDate day, int hour = 0, int minute = 0, int second = 0) {
        return std::chrono::duration_cast<std::chrono::seconds>(
                   instant(day, time_of_day(hour, minute, second)).time_since_epoch())
            .count();
    };

    CHECK(ZoneClosingRule::parse("JST-9").at(0) == ZoneOffsetPeriod{9 * 3600});
    CHECK(ZoneClosingRule::parse("<+0545>-5:45").at(0).offset_seconds == 20700);
    CHECK(ZoneClosingRule::parse("LMT0:01:15").at(0).offset_seconds == -75);

    // A change more than a day after the day it is counted from (Gaza).
    const auto gaza = ZoneClosingRule::parse("EET-2EEST,M3.4.4/50,M10.4.4/50").at(seconds_at(date(2050, 7, 1)));
    CHECK(gaza == ZoneOffsetPeriod{10800, seconds_at(date(2050, 3, 26)), seconds_at(date(2050, 10, 28), 23)});
    // A change before the day it is counted from (Nuuk).
    const auto nuuk = ZoneClosingRule::parse("<-02>2<-01>,M3.5.0/-1,M10.5.0/0").at(seconds_at(date(2050, 7, 1)));
    CHECK(nuuk == ZoneOffsetPeriod{-3600, seconds_at(date(2050, 3, 27), 1), seconds_at(date(2050, 10, 30), 1)});
    // Winter time as the exception, an hour behind the standard (Dublin).
    const auto dublin = ZoneClosingRule::parse("IST-1GMT0,M10.5.0,M3.5.0/1");
    CHECK(dublin.at(seconds_at(date(2050, 7, 1))).offset_seconds == 3600);
    CHECK(dublin.at(seconds_at(date(2050, 1, 1))) ==
          ZoneOffsetPeriod{0, seconds_at(date(2049, 10, 31), 1), seconds_at(date(2050, 3, 27), 1)});

    // Day-of-year forms: J60 is always 1 March, 59 only in a common year.
    const auto fixed_day = ZoneClosingRule::parse("AAA0BBB,J60/0,J300/0");
    CHECK(fixed_day.at(seconds_at(date(2048, 7, 1))).begin == seconds_at(date(2048, 3, 1)));
    CHECK(fixed_day.at(seconds_at(date(2050, 7, 1))).begin == seconds_at(date(2050, 3, 1)));
    const auto counted_day = ZoneClosingRule::parse("AAA0BBB,59/0,299/0");
    CHECK(counted_day.at(seconds_at(date(2048, 7, 1))).begin == seconds_at(date(2048, 2, 29)));
    CHECK(counted_day.at(seconds_at(date(2050, 7, 1))).begin == seconds_at(date(2050, 3, 1)));

    // Summer time that ends as the next one begins never lapses.
    const auto permanent = ZoneClosingRule::parse("XXX3EDT4,0/0,J365/23");
    for (const auto day : {date(2049, 12, 31), date(2050, 1, 1), date(2050, 7, 1)})
    {
        CHECK(permanent.at(seconds_at(day, 4)) == ZoneOffsetPeriod{-4 * 3600});
    }

    for (const auto text : {"", "AB1", "GMT", "GMT0BST", "GMT0BST,M3.5.0/1", "GMT0BST,M13.5.0,M10.5.0",
                            "GMT0BST,M3.6.0,M10.5.0", "GMT0BST,M3.5.7,M10.5.0", "GMT0BST,J0,J300", "GMT25",
                            "GMT0BST,M3.5.0/168,M10.5.0", "GMT0BST,M3.5.0,M10.5.0x", "<+000"})
    {
        CAPTURE(text);
        CHECK_THROWS_AS(ZoneClosingRule::parse(text), std::runtime_error);
    }
}

TEST_CASE("compiled zone files yield their closing rule and where it starts")
{
    using hgraph::detail::read_zone_file_closing;
    const auto number = [](std::uint64_t value, int bytes) {
        std::string result;
        for (int shift = (bytes - 1) * 8; shift >= 0; shift -= 8)
        {
            result.push_back(static_cast<char>(value >> static_cast<unsigned>(shift) & 0xffU));
        }
        return result;
    };
    const auto header = [&](char version, unsigned changes) {
        std::string result{"TZif"};
        result.push_back(version);
        result.append(15, '\0');
        for (const unsigned count : {0U, 0U, 0U, changes, 1U, 4U}) { result += number(count, 4); }
        return result;
    };
    const std::string type  = number(0, 4) + std::string(2, '\0') + std::string{"GMT\0", 4};
    const std::string first = header('2', 0) + type;
    const auto        read  = [](const std::string &bytes) {
        std::istringstream input{bytes};
        return read_zone_file_closing(input);
    };

    const std::string listed =
        first + header('2', 2) + number(100, 8) + number(200, 8) + std::string(2, '\0') + type;
    const auto closing = read(listed + "\nGMT0BST,M3.5.0/1,M10.5.0\n");
    REQUIRE(closing);
    CHECK(closing->from == 200);
    CHECK(closing->rule.at(2'540'000'000).offset_seconds == 3600);

    // With no listed change the rule covers all time.
    const auto unlisted = read(first + header('2', 0) + type + "\nJST-9\n");
    REQUIRE(unlisted);
    CHECK(unlisted->from == std::numeric_limits<std::int64_t>::min());

    CHECK_FALSE(read(listed + "\n\n"));
    CHECK_FALSE(read(header('\0', 0) + type));
    CHECK_THROWS_AS(read("not a zone file, but long enough"), std::runtime_error);
    CHECK_THROWS_AS(read(listed), std::runtime_error);
    CHECK_THROWS_AS(read(listed + "\nJST-9"), std::runtime_error);
}

TEST_CASE("tzdata.zi yields the release its first line states")
{
    const auto read = [](const std::string &text) {
        std::istringstream input{text};
        return hgraph::detail::read_tzdata_zi_version(input);
    };
    CHECK(read("# version 2026f\n# This zic input file is in the public domain.\n") == "2026f");
    CHECK(read("# version 2026f-dirty\n") == "2026f-dirty");

    // Without that line there is no release to report.
    CHECK_FALSE(read("# This zic input file is in the public domain.\n# version 2026f\n"));
    CHECK_FALSE(read("R d 1916 o - Jun 14 23s 1 S\n"));
    CHECK_FALSE(read("# version\n"));
    CHECK_FALSE(read("# version unknown\n"));
    CHECK_FALSE(read(""));
}

TEST_CASE("a localtime link names the directory of its zone data")
{
    using hgraph::detail::zone_directory_of;
    CHECK(zone_directory_of("/var/db/timezone/zoneinfo/Asia/Dubai") == "/var/db/timezone/zoneinfo");
    CHECK(zone_directory_of("/usr/share/zoneinfo.default/UTC") == "/usr/share/zoneinfo.default");
    CHECK_FALSE(zone_directory_of("/etc/zone"));
    CHECK_FALSE(zone_directory_of("/usr/share/zoneinfo"));
    CHECK_FALSE(zone_directory_of(""));
}

TEST_CASE("provider reports the release where the host's tzdata.zi states one")
{
    std::ifstream input{"/usr/share/zoneinfo/tzdata.zi"};
    if (!hgraph::detail::read_tzdata_zi_version(input)) { SKIP("this host's zone data states no release"); }
    CHECK(make_time_zone_provider()->version() != "unknown");
}

TEST_CASE("provider boundary handles unique, ambiguous, nonexistent, and unknown zones")
{
    const FakeTimeZoneProvider provider;
    const ZoneId zone{"Test/Zone"};
    const ZoneId unknown{"Test/Unknown"};
    const CivilDate test_day = date(2026, 1, 1);

    const auto projected =
        at_zone(Instant{Duration{10}}, zone, provider);
    CHECK(projected.offset_seconds() == 3600);
    CHECK(provider.at_calls == 1);

    const auto unique =
        resolve(CivilDateTime{test_day, 0}, zone, provider);
    CHECK(unique.offset_seconds() == 3600);
    CHECK(provider.resolve_calls == 1);

    CHECK_THROWS_AS(
        resolve(CivilDateTime{test_day, 1}, zone, provider),
        std::invalid_argument);
    CHECK(resolve(CivilDateTime{test_day, 1}, zone, provider,
                  AmbiguousTimePolicy::Earliest)
              .instant() == Instant{Duration{100}});
    CHECK(resolve(CivilDateTime{test_day, 1}, zone, provider,
                  AmbiguousTimePolicy::Latest)
              .instant() == Instant{Duration{200}});

    CHECK_THROWS_AS(
        resolve(CivilDateTime{test_day, 2}, zone, provider),
        std::invalid_argument);
    CHECK(resolve(CivilDateTime{test_day, 2}, zone, provider,
                  AmbiguousTimePolicy::Reject,
                  NonexistentTimePolicy::PreviousValid)
              .instant() == Instant{Duration{299}});
    CHECK(resolve(CivilDateTime{test_day, 2}, zone, provider,
                  AmbiguousTimePolicy::Reject,
                  NonexistentTimePolicy::NextValid)
              .instant() == Instant{Duration{300}});

    CHECK_THROWS_AS(
        at_zone(Instant{}, unknown, provider), std::invalid_argument);
    CHECK_THROWS_AS(
        resolve(CivilDateTime{test_day, 0}, unknown, provider),
        std::invalid_argument);
}

TEST_CASE("temporal schemas participate in standard registration")
{
    const auto types = hgraph::stdlib::register_standard_types();
    CHECK(types.period_type != nullptr);
    CHECK(types.ts_period != nullptr);
    CHECK(types.zone_id_type != nullptr);
    CHECK(types.ts_zoned_datetime != nullptr);
    CHECK(types.instant_range_set_type != nullptr);
}

TEST_CASE("zoned time is an exact wall-clock and zone scalar", "[temporal][zoned-time]")
{
    static_assert(std::is_standard_layout_v<ZonedTime>);
    static_assert(std::is_trivially_copyable_v<ZonedTime>);
    static_assert(sizeof(ZonedTime) <= 16);
    const ZonedTime first{time_of_day(9, 30, 0, 123456), ZoneId{"US/Eastern"}};
    const ZonedTime alias{first.time(), ZoneId{"America/New_York"}};
    CHECK(first.time() == time_of_day(9, 30, 0, 123456));
    CHECK(first.zone().name() == "US/Eastern");
    CHECK(first != alias);
    CHECK(first != ZonedTime{time_of_day(9, 30, 0, 123457), first.zone()});
    CHECK(std::unordered_set<ZonedTime>{first, first, alias}.size() == 2);
    CHECK(format_zoned_time(first) == "09:30:00.123456[US/Eastern]");
    CHECK_THROWS_AS((ZonedTime{CivilTime{-1}, first.zone()}), std::invalid_argument);
    CHECK_THROWS_AS((ZonedTime{CivilTime{86'400'000'000}, first.zone()}), std::invalid_argument);
    CHECK_THROWS_AS((ZonedTime{CivilTime{}, ZoneId{}}), std::invalid_argument);
    CHECK(ZonedTime{CivilTime{86'399'999'999}, first.zone()}.time().microseconds == 86'399'999'999);
    const auto types = stdlib::register_standard_types();
    CHECK(types.zoned_time_type == scalar_descriptor<ZonedTime>::value_meta());
    CHECK(types.ts_zoned_time == schema_descriptor<TS<ZonedTime>>::ts_meta());
}

TEST_CASE("tenor distinguishes signed calendar counts from business days", "[temporal][tenor]")
{
    constexpr auto months = std::numeric_limits<std::int64_t>::min();
    constexpr auto days = std::numeric_limits<std::int64_t>::max();
    constexpr auto civil = Tenor::months_days(months, days);
    constexpr auto business = Tenor::business_days(months);
    STATIC_CHECK_FALSE(civil.is_business());
    STATIC_CHECK(civil.months() == months);
    STATIC_CHECK(civil.days() == days);
    STATIC_CHECK(civil.business() == 0);
    STATIC_CHECK(business.is_business());
    STATIC_CHECK(business.business() == months);
    STATIC_CHECK(business.months() == 0);
    STATIC_CHECK(business.days() == 0);
    STATIC_CHECK(Tenor{} == Tenor::months_days(0, 0));
    CHECK(Tenor{} != Tenor::business_days(0));
    CHECK(Tenor::months_days(1, 0) != Tenor::months_days(0, 30));
    CHECK(std::unordered_set<Tenor>{civil, civil, business}.size() == 2);
    auto &registry = TypeRegistry::instance();
    CHECK(registry.value_type("tenor") == scalar_descriptor<Tenor>::value_meta());
    CHECK(registry.time_series_type("TS[tenor]") == schema_descriptor<TS<Tenor>>::ts_meta());
    CHECK(registry.time_series_type("TSS[tenor]") == schema_descriptor<TSS<Tenor>>::ts_meta());
}

TEST_CASE("scaling a duration by a double rounds the exact result once")
{
    constexpr std::int64_t largest  = std::numeric_limits<std::int64_t>::max();
    constexpr std::int64_t smallest = std::numeric_limits<std::int64_t>::min();
    const auto times = [](std::int64_t count, double factor) { return checked_multiply(Duration{count}, factor).count(); };
    const auto over  = [](std::int64_t count, double divisor) { return checked_divide(Duration{count}, divisor).count(); };

    // The expected values are Python's: timedelta(microseconds=count) * factor.
    CHECK(times(1266427604390202, 1.359) == 1721075114366285);
    CHECK(times(-2497164705525, 0.7) == -1748015293867);
    CHECK(times(9007199254740993, 1.0) == 9007199254740993);
    CHECK(over(9007199254740993, 1.0) == 9007199254740993);

    // The ends of the range, and one step past them.
    CHECK(times(largest, 1.0) == largest);
    CHECK(times(largest, -1.0) == -largest);
    CHECK(times(smallest, 1.0) == smallest);
    CHECK(over(largest, 1.0) == largest);
    CHECK(over(smallest, 1.0) == smallest);
    CHECK(times(std::int64_t{1} << 62, -2.0) == smallest);
    CHECK_THROWS_AS(times(std::int64_t{1} << 62, 2.0), std::overflow_error);
    CHECK_THROWS_AS(times(smallest, -1.0), std::overflow_error);
    CHECK_THROWS_AS(over(smallest, -1.0), std::overflow_error);
    CHECK_THROWS_AS(times(largest, std::nextafter(1.0, 2.0)), std::overflow_error);
    CHECK_THROWS_AS(times(largest, 2.0), std::overflow_error);
    CHECK_THROWS_AS(times(largest, 2.0000000000000004), std::overflow_error);
    CHECK_THROWS_AS(times(1, 0x1p63), std::overflow_error);
    CHECK_THROWS_AS(times(1, std::numeric_limits<double>::max()), std::overflow_error);
    CHECK_THROWS_AS(over(1, std::numeric_limits<double>::denorm_min()), std::overflow_error);
    CHECK(times(-1, 0x1p63) == smallest);

    // Ties go to even, and a result just off a tie does not.
    CHECK(times(5, 0.5) == 2);
    CHECK(times(7, 0.5) == 4);
    CHECK(times(-5, 0.5) == -2);
    CHECK(over(5, 2.0) == 2);
    CHECK(over(7, -2.0) == -4);
    CHECK(times(1, std::nextafter(0.5, 1.0)) == 1);
    CHECK(times(1, std::nextafter(0.5, 0.0)) == 0);
    CHECK(times(std::int64_t{1} << 62, 0x1p-63) == 0);
    CHECK(times((std::int64_t{1} << 62) + 1, 0x1p-63) == 1);
    CHECK(times(std::int64_t{3} << 61, 0x1p-62) == 2);
    CHECK(times(largest, 0x1p-64) == 0);
    CHECK(times(smallest, 0x1p-64) == 0);
    CHECK(over(largest, 0x1p64) == 0);
    CHECK(over(smallest, 0x1p64) == 0);
    CHECK(over(smallest, 0x1.fffffffffffffp63) == -1);

    CHECK(times(largest, std::numeric_limits<double>::denorm_min()) == 0);
    CHECK(over(largest, std::numeric_limits<double>::max()) == 0);
    CHECK(over(largest, std::numeric_limits<double>::infinity()) == 0);
    CHECK(times(0, 1e300) == 0);
    CHECK(times(largest, 0.0) == 0);
    CHECK(over(0, 1e-300) == 0);
    CHECK_THROWS_AS(times(0, std::numeric_limits<double>::infinity()), std::invalid_argument);
    CHECK_THROWS_AS(over(1, 0.0), std::invalid_argument);
    CHECK_THROWS_AS(over(1, std::numeric_limits<double>::quiet_NaN()), std::invalid_argument);
}
