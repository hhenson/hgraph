#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/std/operators/impl/json_impl.h>
#include <hgraph/lib/std/value_util.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/utils/counted_mutex.h>
#include <hgraph/types/value/json_codec.h>
#include <hgraph/types/value/value_builder.h>
#include <hgraph/types/temporal.h>

#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <chrono>
#include <cmath>
#include <limits>
#include <string>
#include <string_view>

// JSON serialization — step 1 of the record/replay/table design record: the
// interned per-schema JsonConverter (serializer-ops pattern) plus the
// to_json/from_json operators. The wire format mirrors the Python
// implementation (release/0.5:hgraph/_impl/_operators/_to_json.py).

namespace
{
    using namespace hgraph;
    using namespace hgraph::testing;

    template <typename T>
    std::string round_trip(const T &input)
    {
        Value       value{input};
        std::string text = to_json_string(value.view());
        Value       back = from_json_string(value.view().schema(), text);
        CHECK(back.view().template checked_as<T>() == input);
        return text;
    }

    template <typename T>
    T parse_json_value(std::string_view text)
    {
        return from_json_string(
                   scalar_descriptor<T>::value_meta(), text)
            .view().template checked_as<T>();
    }

    DateTime utc_instant(
        int year, unsigned month, unsigned day, int hour = 0,
        int minute = 0, int second = 0, int microsecond = 0)
    {
        using namespace std::chrono;
        const Date date{
            std::chrono::year{year}, std::chrono::month{month},
            std::chrono::day{day}};
        return DateTime{
            duration_cast<microseconds>(sys_days{date}.time_since_epoch()) +
            hours{hour} + minutes{minute} + seconds{second} +
            microseconds{microsecond}};
    }
}  // namespace

TEST_CASE("json: atomic values round-trip in the Python wire format")
{
    CHECK(round_trip(Int{42}) == "42");
    CHECK(round_trip(Int{-7}) == "-7");
    CHECK(round_trip(Bool{true}) == "true");
    CHECK(round_trip(Float{2.5}) == "2.5");
    CHECK(round_trip(Str{"plain"}) == "\"plain\"");
    CHECK(round_trip(Str{"quote \" slash \\ tab \t"}) == "\"quote \\\" slash \\\\ tab \\t\"");

    using namespace std::chrono;
    CHECK(round_trip(Date{year{2020}, month{1}, day{31}}) == "\"2020-01-31\"");
    CHECK(round_trip(DateTime{sys_days{Date{year{2021}, month{6}, day{2}}}.time_since_epoch() +
                              microseconds{3'723'000'014}}) ==
          "\"2021-06-02T01:02:03.000014Z\"");
    CHECK(round_trip(TimeDelta{microseconds{2 * 86'400'000'000 + 3'723'500'000}}) ==
          "\"176523500000us\"");
    CHECK(round_trip(time_of_day(9, 30, 5, 250)) == "\"09:30:05.000250\"");
    CHECK(round_trip(time_of_day(9, 30, 5)) == "\"09:30:05\"");
}

TEST_CASE("json: control characters escape as RFC 8259 requires")
{
    // Every character below 0x20 MUST be escaped: \b and \f have short
    // forms, anything else falls back to \u00XX. Escaping walks runs, so a
    // clean span either side of an escape must survive the bulk copy.
    CHECK(round_trip(Str{"back\bspace"}) == "\"back\\bspace\"");
    CHECK(round_trip(Str{"form\ffeed"}) == "\"form\\ffeed\"");
    CHECK(round_trip(Str{"unit\x1f" "sep"}) == "\"unit\\u001fsep\"");
    CHECK(round_trip(Str{std::string("nul\0byte", 8)}) == "\"nul\\u0000byte\"");
    CHECK(round_trip(Str{"lead\ttrail"}) == "\"lead\\ttrail\"");
    CHECK(round_trip(Str{"\x01" "\x02"}) == "\"\\u0001\\u0002\"");
}

TEST_CASE("json: temporal version 2 scalar and range forms round-trip")
{
    using namespace std::chrono;
    const CivilDate day{year{2025}, month{11}, std::chrono::day{2}};
    const CivilDateTime local{day, 1, 30, 0, 123};
    CHECK(round_trip(local) == "\"2025-11-02T01:30:00.000123\"");
    CHECK(round_trip(Tenor::months_days(-10, 3)) == "{\"months\": -10, \"days\": 3}");
    CHECK(round_trip(Tenor::business_days(0)) == "{\"business_days\": 0}");
    const auto *tenor = scalar_descriptor<Tenor>::value_meta();
    CHECK(from_json_string(tenor, R"({"days":2,"months":1})").view().checked_as<Tenor>() == Tenor::months_days(1, 2));
    for (std::string_view text : {R"({"months":0})", R"({"months":0,"months":1})", R"({"business_days":0,"days":0})",
                                  R"({"business_days":9223372036854775808})"})
    {
        CHECK_THROWS(from_json_string(tenor, text));
    }
    CHECK(round_trip(Period{1, -2, 3}) ==
          "{\"months\": 10, \"days\": 3}");
    CHECK(round_trip(ZoneId{"America/New_York"}) ==
          "\"America/New_York\"");
    CHECK(round_trip(ZonedTime{time_of_day(9, 30, 0, 123456), ZoneId{"US/Eastern"}}) ==
          "\"09:30:00.123456[US/Eastern]\"");
    for (const std::string text : {"09:30:00[utc]", "09:30:00[Missing/Zone]", "24:00:00[UTC]",
                                   "23:59:60[UTC]", "09:30:00+01:00[UTC]"})
    {
        CHECK_THROWS(from_json_string(scalar_descriptor<ZonedTime>::value_meta(), "\"" + text + "\""));
    }
    const auto provider = make_time_zone_provider();
    const ZonedDateTime zoned = resolve(
        CivilDateTime{day, 1, 30}, ZoneId{"America/New_York"},
        *provider, AmbiguousTimePolicy::Latest);
    CHECK(round_trip(zoned) ==
          "\"2025-11-02T01:30:00-05:00[America/New_York]\"");
    CHECK_THROWS_AS(
        from_json_string(
            scalar_descriptor<ZonedDateTime>::value_meta(),
            "\"2025-11-02T01:30:00-03:00[America/New_York]\""),
        std::invalid_argument);

    // An offset from before a zone took up standard time has seconds.
    const ZonedDateTime historical = at_zone(
        Instant{sys_days{CivilDate{year{1836}, month{4}, std::chrono::day{24}}}}, ZoneId{"Europe/London"}, *provider);
    CHECK(round_trip(historical) == "\"1836-04-23T23:58:45-00:01:15[Europe/London]\"");
    for (const std::string offset : {"-00:01", "-00:01:14", "-00:01:1", "-00:01:155", "-00:01.15", "-00:0115",
                                     "-00:01:1x", "-0:01:15", ""})
    {
        CAPTURE(offset);
        CHECK_THROWS_AS(from_json_string(scalar_descriptor<ZonedDateTime>::value_meta(),
                                         "\"1836-04-23T23:58:45" + offset + "[Europe/London]\""),
                        std::invalid_argument);
    }

    const InstantRange range = InstantRange::bounded(
        Instant{microseconds{0}}, Instant{microseconds{10}},
        Boundary::Closed, Boundary::Open);
    CHECK(round_trip(range) ==
          "{\"start\": \"1970-01-01T00:00:00Z\", \"end\": "
          "\"1970-01-01T00:00:00.000010Z\", \"lower\": \"closed\", "
          "\"upper\": \"open\"}");
    CHECK(round_trip(InstantRange::all()) ==
          "{\"start\": null, \"end\": null, \"lower\": \"open\", "
          "\"upper\": \"open\"}");
    CHECK(round_trip(InstantRange::make_empty()) ==
          "{\"empty\": true}");

    const InstantRangeSet ranges{
        range,
        InstantRange::bounded(Instant{microseconds{20}},
                              Instant{microseconds{30}})};
    CHECK(round_trip(ranges) ==
          "[{\"start\": \"1970-01-01T00:00:00Z\", \"end\": "
          "\"1970-01-01T00:00:00.000010Z\", \"lower\": \"closed\", "
          "\"upper\": \"open\"}, {\"start\": "
          "\"1970-01-01T00:00:00.000020Z\", \"end\": "
          "\"1970-01-01T00:00:00.000030Z\", \"lower\": \"closed\", "
          "\"upper\": \"open\"}]");
}

TEST_CASE("json: civil dates in datetimes and ranges reject fields out of range")
{
    // Year 67562 and month or day 257 fit ``std::chrono`` types only by wrapping.
    for (const std::string text : {"67562-01-01", "10000-01-01", "0000-12-31", "2026-257-01",
                                   "2026-01-257", "2026-02-30", "99999999999999999999-01-01"})
    {
        INFO(text);
        CHECK_THROWS_AS(from_json_string(scalar_descriptor<CivilDateTime>::value_meta(),
                                         "\"" + text + "T00:00:00\""),
                        std::invalid_argument);
        CHECK_THROWS_AS(from_json_string(scalar_descriptor<CivilDateRange>::value_meta(),
                                         "{\"start\": \"" + text + "\", \"end\": null, "
                                         "\"lower\": \"closed\", \"upper\": \"open\"}"),
                        std::invalid_argument);
        CHECK_THROWS_AS(from_json_string(scalar_descriptor<InstantRange>::value_meta(),
                                         "{\"start\": \"" + text + "T00:00:00Z\", \"end\": null, "
                                         "\"lower\": \"closed\", \"upper\": \"open\"}"),
                        std::invalid_argument);
    }
    for (const std::string text : {"0001-01-01", "2024-02-29", "9999-12-31"})
    {
        INFO(text);
        CHECK(to_json_string(from_json_string(scalar_descriptor<CivilDateTime>::value_meta(),
                                              "\"" + text + "T00:00:00\"").view()) ==
              "\"" + text + "T00:00:00\"");
    }
}

TEST_CASE("json: schema-directed temporal reads accept legacy version 1 text")
{
    using namespace std::chrono;
    const DateTime expected_instant{
        sys_days{Date{year{2024}, month{6}, day{13}}}.time_since_epoch() +
        hours{10} + minutes{15} + seconds{30} + microseconds{42}};
    const Value instant = from_json_string(
        scalar_descriptor<DateTime>::value_meta(),
        "\"2024-06-13 10:15:30.000042\"");
    CHECK(instant.view().checked_as<DateTime>() == expected_instant);
    CHECK(to_json_string(instant.view()) ==
          "\"2024-06-13T10:15:30.000042Z\"");
    CHECK_THROWS_AS(to_json_string(Value{Instant{Duration{2'069'883'590'400'000'000}}}.view()),
                    std::overflow_error);
    CHECK(from_json_string(scalar_descriptor<Date>::value_meta(), "\"0001-01-01\"")
              .view().checked_as<Date>() == Date{year{1}, month{1}, day{1}});
    CHECK_THROWS_AS(from_json_string(scalar_descriptor<Date>::value_meta(), "\"0000-12-31\""),
                    std::overflow_error);

    const Value positive_duration = from_json_string(
        scalar_descriptor<TimeDelta>::value_meta(),
        "\"10:0:0:15.000042\"");
    CHECK(positive_duration.view().checked_as<TimeDelta>() ==
          TimeDelta{10 * 86'400'000'000LL + 15'000'042});
    CHECK(to_json_string(positive_duration.view()) ==
          "\"864015000042us\"");

    const Value negative_duration = from_json_string(
        scalar_descriptor<TimeDelta>::value_meta(),
        "\"-1:23:59:59.999999\"");
    CHECK(negative_duration.view().checked_as<TimeDelta>() ==
          TimeDelta{-1});
    CHECK(to_json_string(negative_duration.view()) == "\"-1us\"");

    const Value early_native_negative = from_json_string(
        scalar_descriptor<TimeDelta>::value_meta(),
        "\"0:0:0:0.-00001\"");
    CHECK(early_native_negative.view().checked_as<TimeDelta>() ==
          TimeDelta{-1});
}

TEST_CASE("json: temporal reads accept ISO, compact, fallback, and registered formats")
{
    CHECK(parse_json_value<DateTime>("\"2024-06-13T10:15\"") ==
          utc_instant(2024, 6, 13, 10, 15));
    CHECK(parse_json_value<DateTime>("\"2024-06-13\"") ==
          utc_instant(2024, 6, 13));
    CHECK(parse_json_value<DateTime>("\"2024-06-13T10:15:30.5\"") ==
          utc_instant(2024, 6, 13, 10, 15, 30, 500'000));
    CHECK(parse_json_value<DateTime>("\"20240613T101530\"") ==
          utc_instant(2024, 6, 13, 10, 15, 30));
    CHECK(parse_json_value<DateTime>("\"20240613101530\"") ==
          utc_instant(2024, 6, 13, 10, 15, 30));
    CHECK(parse_json_value<DateTime>("\"20240613101530123456\"") ==
          utc_instant(2024, 6, 13, 10, 15, 30, 123'456));
    CHECK(parse_json_value<DateTime>("\"2024-06-13T11:15:30+01:00\"") ==
          utc_instant(2024, 6, 13, 10, 15, 30));
    CHECK(parse_json_value<DateTime>("\"2024-06-13T05:15:30-05:00\"") ==
          utc_instant(2024, 6, 13, 10, 15, 30));
    CHECK(parse_json_value<DateTime>("\"2024/06/13 10:15:30\"") ==
          utc_instant(2024, 6, 13, 10, 15, 30));
    CHECK(parse_json_value<DateTime>("\"13-Jun-2024 10:15:30\"") ==
          utc_instant(2024, 6, 13, 10, 15, 30));
    CHECK(parse_json_value<DateTime>("\"13 Jun 2024\"") ==
          utc_instant(2024, 6, 13));

    CHECK(parse_json_value<Time>("\"10:15\"") == time_of_day(10, 15));
    CHECK(parse_json_value<Time>("\"101530\"") ==
          time_of_day(10, 15, 30));
    CHECK(parse_json_value<Time>("\"101530123456\"") ==
          time_of_day(10, 15, 30, 123'456));
    CHECK(parse_json_value<Date>("\"20240613\"") ==
          Date{std::chrono::year{2024}, std::chrono::June,
               std::chrono::day{13}});
    CHECK(parse_json_value<Date>("\"2024/06/13\"") ==
          Date{std::chrono::year{2024}, std::chrono::June,
               std::chrono::day{13}});
    CHECK(parse_json_value<Date>("\"13-Jun-2024\"") ==
          Date{std::chrono::year{2024}, std::chrono::June,
               std::chrono::day{13}});
    CHECK(parse_json_value<Date>("\"2024-06-13T10:15:30\"") ==
          Date{std::chrono::year{2024}, std::chrono::June,
               std::chrono::day{13}});

    register_json_datetime_format("%d/%m/%Y %H:%M:%S");
    CHECK(parse_json_value<DateTime>("\"13/06/2024 10:15:30\"") ==
          utc_instant(2024, 6, 13, 10, 15, 30));
    register_json_datetime_format("%Y-%m-%d %H:%M:%S,%f");
    CHECK(parse_json_value<DateTime>(
              "\"2024-06-13 10:15:30,123456\"") ==
          utc_instant(2024, 6, 13, 10, 15, 30, 123'456));
    register_json_datetime_format("%I.%M.%S %p", true);
    CHECK(parse_json_value<Time>("\"10.15.30 PM\"") ==
          time_of_day(22, 15, 30));
    CHECK(parse_json_value<Time>("\"12.00.00 AM\"") ==
          time_of_day(0, 0, 0));
    CHECK(parse_json_value<Time>("\"12.00.00 PM\"") ==
          time_of_day(12, 0, 0));
    CHECK(parse_json_value<Time>("\"10.15.30 pm\"") ==
          time_of_day(22, 15, 30));
    // A time of day is wall time: the duration overload reports a parsed
    // offset without applying it, so the meridiem reads the hour as written.
    register_json_datetime_format("%I:%M:%S %p %z", true);
    CHECK(parse_json_value<Time>("\"07:15:30 PM +0500\"") ==
          time_of_day(19, 15, 30));
    // %%p is a literal per cent, not a meridiem directive.
    register_json_datetime_format("%H:%M:%S %%p", true);
    CHECK(parse_json_value<Time>("\"10:15:30 %p\"") ==
          time_of_day(10, 15, 30));
    register_json_datetime_format("%H:%M:%S,%f", true);
    CHECK(parse_json_value<Time>("\"10:15:30,000042\"") ==
          time_of_day(10, 15, 30, 42));

    // A meridiem is resolved before the parser sees the text, because
    // std::time_get cannot read %p on its own and libstdc++ silently scores
    // every designator as AM. The answer must not depend on the standard
    // library or the named-zone backend.
    register_json_datetime_format("%Y-%m-%d %I:%M:%S %p");
    CHECK(parse_json_value<DateTime>("\"2024-06-13 10:15:30 PM\"") ==
          utc_instant(2024, 6, 13, 22, 15, 30));
    CHECK(parse_json_value<DateTime>("\"2024-06-13 12:15:30 AM\"") ==
          utc_instant(2024, 6, 13, 0, 15, 30));
    CHECK(parse_json_value<DateTime>("\"2024-06-13 12:15:30 PM\"") ==
          utc_instant(2024, 6, 13, 12, 15, 30));

    // The meridiem applies to the wall clock, ahead of the UTC offset.
    register_json_datetime_format("%Y-%m-%d %I:%M:%S %p %z");
    CHECK(parse_json_value<DateTime>(
              "\"2024-06-13 10:15:30 PM -0800\"") ==
          utc_instant(2024, 6, 14, 6, 15, 30));

    // %I is a 12-hour reading; rewriting it to %H must not widen its range.
    try
    {
        static_cast<void>(
            parse_json_value<DateTime>("\"2024-06-13 13:15:30 PM\""));
        FAIL("a 13 o'clock meridiem reading should be rejected");
    }
    catch (const std::invalid_argument &)
    {
    }

    try
    {
        static_cast<void>(
            parse_json_value<DateTime>("\"not a datetime\""));
        FAIL("invalid datetime text should be rejected");
    }
    catch (const std::invalid_argument &error)
    {
        CHECK(std::string{error.what()}.find("not a datetime") !=
              std::string::npos);
    }
}

TEST_CASE("json: containers round-trip (list, set, map with string and int keys)")
{
    const Value list = stdlib::make_list<Int>({1, 2, 3});
    CHECK(to_json_string(list.view()) == "[1, 2, 3]");
    const Value list_back = from_json_string(list.view().schema(), "[1, 2, 3]");
    CHECK(list_back.view().as_list().size() == 3);
    CHECK(list_back.view().as_list().at(1).checked_as<Int>() == Int{2});

    const Value set = stdlib::make_set<Int>({5});
    CHECK(to_json_string(set.view()) == "[5]");
    const Value set_back = from_json_string(set.view().schema(), "[5, 6]");
    CHECK(set_back.view().as_set().size() == 2);

    const Value map = stdlib::make_map<Str, Int>({{Str{"a"}, Int{1}}});
    CHECK(to_json_string(map.view()) == "{\"a\": 1}");
    const Value map_back = from_json_string(map.view().schema(), "{\"a\": 1, \"b\": 2}");
    CHECK(map_back.view().as_map().size() == 2);

    // Non-string keys render their token quoted (the Python rule).
    const Value int_map = stdlib::make_map<Int, Str>({{Int{42}, Str{"x"}}});
    CHECK(to_json_string(int_map.view()) == "{\"42\": \"x\"}");
    const Value int_map_back = from_json_string(int_map.view().schema(), "{\"42\": \"x\"}");
    CHECK(int_map_back.view().as_map().size() == 1);

    // Structured temporal keys are encoded as escaped JSON object text and
    // decoded as JSON again, rather than being treated as plain strings.
    const Value period_map =
        stdlib::make_map<Period, Str>({{Period{0, 1, 2}, Str{"month"}}});
    CHECK(to_json_string(period_map.view()) ==
          "{\"{\\\"months\\\": 1, \\\"days\\\": 2}\": \"month\"}");
    const Value period_map_back = from_json_string(
        period_map.view().schema(),
        "{\"{\\\"months\\\": 1, \\\"days\\\": 2}\": \"month\"}");
    REQUIRE(period_map_back.view().as_map().size() == 1);
    const auto [period_key, period_value] =
        *period_map_back.view().as_map().begin();
    CHECK(period_key.checked_as<Period>() == Period{0, 1, 2});
    CHECK(period_value.checked_as<Str>() == Str{"month"});
}

TEST_CASE("json: bundles serialize as objects; unknown fields are skipped on read")
{
    auto &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<Int>("int");
    const auto *str_meta = registry.register_scalar<Str>("str");
    const auto *bundle_meta = registry.un_named_bundle({{"count", int_meta}, {"label", str_meta}});

    const auto binding = ValuePlanFactory::instance().type_for(bundle_meta);
    BundleBuilder builder{binding};
    builder.set("count", Value{Int{3}});
    builder.set("label", Value{Str{"here"}});
    const Value bundle = builder.build();

    const std::string text = to_json_string(bundle.view());
    CHECK(text == "{\"count\": 3, \"label\": \"here\"}");

    // Field order and unknown fields are tolerated on read.
    const Value back = from_json_string(
        bundle_meta, "{\"label\": \"here\", \"ignored\": [1, {\"x\": 2}], \"count\": 3}");
    CHECK(back.view().as_bundle().at(0).checked_as<Int>() == Int{3});
    CHECK(back.view().as_bundle().at(1).checked_as<Str>() == Str{"here"});
}

TEST_CASE("json: a bound structural converter decodes without type-system locks")
{
    auto &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<Int>("int");
    const auto *str_meta = registry.register_scalar<Str>("str");
    const auto *datetime_meta =
        registry.register_scalar<DateTime>("datetime");
    const auto *items_meta = registry.list(int_meta);
    const auto *tags_meta = registry.set(int_meta);
    const auto *counts_meta = registry.map(str_meta, int_meta);
    const auto *bundle_meta = registry.un_named_bundle(
        {{"count", int_meta},
         {"label", str_meta},
         {"as_of", datetime_meta},
         {"items", items_meta},
         {"tags", tags_meta},
         {"counts", counts_meta}});
    const auto converter = bind_json_converter(bundle_meta);

    const auto before = type_system_lock_count();
    for (int i = 0; i < 64; ++i)
    {
        const Value decoded = from_json_string(
            converter,
            R"({"count": 5, "label": "ready", "as_of": "2024-06-13T10:15:30.123456+00:00", "items": [1, 2, 3], "tags": [2, 4], "counts": {"left": 7}})");
        const auto bundle = decoded.view().as_bundle();
        CHECK(bundle.at("count").checked_as<Int>() == Int{5});
        CHECK(bundle.at("label").checked_as<Str>() == Str{"ready"});
        CHECK(bundle.at("as_of").checked_as<DateTime>() ==
              utc_instant(2024, 6, 13, 10, 15, 30, 123'456));
        const auto items = bundle.at("items").as_list();
        REQUIRE(items.size() == 3);
        CHECK(items.at(2).checked_as<Int>() == Int{3});
        CHECK(bundle.at("tags").as_set().size() == 2);
        CHECK(bundle.at("counts").as_map().size() == 1);
    }
    CHECK(type_system_lock_count() == before);
}

TEST_CASE("json: a run-bound polymorphic converter owns its complete plan")
{
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<Int>("int");
    const auto *base = registry.bundle(
        "tests.bound_json", "Base", {{"id", integer}}, {}, true);
    const auto *child = registry.bundle(
        "tests.bound_json", "Child",
        {{"id", integer}, {"quantity", integer}}, {base});
    const auto realization = TypeRealizationSnapshot::capture(registry);

    BoundJsonConverter converter;
    {
        TypeRealizationScope scope{realization.get()};
        converter = bind_json_converter(base);
    }
    const ValueTypeRef expected_binding = realization->type_for(base);

    const auto before = type_system_lock_count();
    for (int i = 0; i < 64; ++i)
    {
        const Value decoded = from_json_string(
            converter,
            R"({"__type__": "tests.bound_json::Child", "id": 1, "quantity": 2})");
        REQUIRE(decoded.binding() == expected_binding);
        REQUIRE(decoded.view().concrete().schema() == child);

        std::string encoded;
        converter.write(decoded.view(), encoded);
        CHECK(encoded.find(
                  R"("__type__": "tests.bound_json::Child")") !=
              std::string::npos);
    }
    CHECK(type_system_lock_count() == before);
}

TEST_CASE("json: ad-hoc binding captures polymorphism outside a graph scope")
{
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<Int>("int");
    const auto *base = registry.bundle(
        "tests.adhoc_bound_json", "Base", {{"id", integer}}, {}, true);
    const auto *child = registry.bundle(
        "tests.adhoc_bound_json", "Child",
        {{"id", integer}, {"quantity", integer}}, {base});
    const auto realization = TypeRealizationSnapshot::capture(registry);

    Value escaped;
    {
        TypeRealizationScope scope{realization.get()};
        const auto graph_converter = bind_json_converter(base);
        escaped = from_json_string(
            graph_converter,
            R"({"__type__": "tests.adhoc_bound_json::Child", "id": 1, "quantity": 2})");
    }
    REQUIRE(active_type_realization() == nullptr);
    REQUIRE(escaped.view().concrete().schema() == child);

    const auto ad_hoc_converter = bind_json_converter(base);
    const auto before = type_system_lock_count();
    std::string encoded;
    ad_hoc_converter.write(escaped.view(), encoded);
    CHECK(encoded.find(
              R"("__type__": "tests.adhoc_bound_json::Child")") !=
          std::string::npos);
    CHECK(encoded.find(R"("quantity": 2)") != std::string::npos);

    const Value decoded = from_json_string(ad_hoc_converter, encoded);
    CHECK(decoded.view().concrete().schema() == child);
    CHECK(type_system_lock_count() == before);
}

TEST_CASE("json: a nullable tuple keeps its unset element (hgraph#2314)")
{
    auto       &registry = TypeRegistry::instance();
    const auto  element  = registry.scalar_type<Int>();
    const auto *nullable = registry.nullable_tuple(element.schema());
    ListBuilder builder{element, *nullable};
    builder.push_back(Int{1});
    builder.push_back_unset();
    const Value value = builder.build();

    CHECK(to_json_string(value.view()) == "[1, null]");
    const Value back = from_json_string(nullable, "[1, null]");
    CHECK(back.view().as_list().at(0).checked_as<Int>() == Int{1});
    CHECK_FALSE(back.view().as_list().at(1).has_value());
    CHECK(back.equals(value));
    CHECK(to_json_string(from_json_string(nullable, "[null, 2, null]").view()) == "[null, 2, null]");
    CHECK_THROWS(from_json_string(nullable, "[1, null"));
    CHECK_THROWS(from_json_string(nullable, "[1, nullx]"));

    // An Optional element reads its own null: the element is set, and holds nothing.
    const auto *optionals = registry.nullable_tuple(registry.optional(element.schema()));
    const Value held      = from_json_string(optionals, "[1, null]");
    CHECK(held.view().as_list().at(1).has_value());
    CHECK(to_json_string(held.view()) == "[1, null]");

    // A list that is not nullable still refuses null.
    CHECK_THROWS(from_json_string(registry.list(element.schema()), "[1, null]"));
}

TEST_CASE("json: unset bundle fields are omitted on write and null on read")
{
    auto &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<Int>("int");
    const auto *str_meta = registry.register_scalar<Str>("str");
    const auto *bundle_meta = registry.un_named_bundle({{"count", int_meta}, {"label", str_meta}});

    const auto binding = ValuePlanFactory::instance().type_for(bundle_meta);
    BundleBuilder builder{binding};
    builder.set("count", Value{Int{4}});
    const Value partial = builder.build();

    CHECK(to_json_string(partial.view()) == "{\"count\": 4}");

    const Value back = from_json_string(bundle_meta, "{\"count\": 5, \"label\": null}");
    auto        bundle = back.view().as_bundle();
    CHECK(bundle.at("count").checked_as<Int>() == Int{5});
    CHECK_FALSE(bundle.at("label").has_value());
}

TEST_CASE("json: every key type reads back the object key it writes")
{
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<Int>("int");
    const auto *text = registry.register_scalar<Str>("str");
    const auto *side = registry.enum_type("tests.json_key.Side", {{"BUY", 1}, {"SELL", 2}});
    const auto *pair = registry.tuple({integer, text});
    const auto *bundle = registry.un_named_bundle({{"n", integer}, {"s", text}});

    const auto check = [&](const ValueTypeMetaData *key, std::string_view json) {
        CAPTURE(json);
        const auto *meta = registry.map(key, integer);
        CHECK(to_json_string(from_json_string(meta, json).view()) == json);
        const auto bound = bind_json_converter(meta);
        std::string out;
        bound.write(from_json_string(bound, json).view(), out);
        CHECK(out == json);
    };
    check(text, R"({"a\"b\\c": 1})");
    check(integer, R"({"42": 1})");
    check(scalar_descriptor<Bool>::value_meta(), R"({"true": 1})");
    check(scalar_descriptor<Float>::value_meta(), R"({"1.5": 1})");
    check(scalar_descriptor<Date>::value_meta(), R"({"2024-06-13": 1})");
    check(scalar_descriptor<DateTime>::value_meta(), R"({"2024-06-13T10:15:30.000042Z": 1})");
    check(scalar_descriptor<Time>::value_meta(), R"({"10:15:30": 1})");
    check(scalar_descriptor<TimeDelta>::value_meta(), R"({"15000042us": 1})");
    check(side, R"({"SELL": 1})");
    check(pair, R"({"[1, \"a\\\"b\"]": 1})");
    check(bundle, R"({"{\"n\": 1, \"s\": \"a\\\\b\"}": 1})");

    CHECK_THROWS_AS(from_json_string(registry.map(integer, integer), R"({"1x": 1})"), std::invalid_argument);
}

TEST_CASE("json: a surrogate pair is one character and half a pair is an error")
{
    const Str face{"\xF0\x9F\x98\x80"};  // U+1F600
    CHECK(parse_json_value<Str>(R"("\ud83d\ude00")") == face);
    CHECK(parse_json_value<Str>(R"("\uD83D\uDE00")") == face);
    CHECK(parse_json_value<Str>("\"" + face + "\"") == face);
    CHECK(parse_json_value<Str>(R"("\ud800\udc00\udbff\udfff")") == Str{"\xF0\x90\x80\x80\xF4\x8F\xBF\xBF"});
    // Below U+10000 nothing changes, on either side of the surrogates.
    CHECK(parse_json_value<Str>(R"("\u0041\u00e9\ud7ff\ue000\uffff")") ==
          Str{"A\xC3\xA9\xED\x9F\xBF\xEE\x80\x80\xEF\xBF\xBF"});

    for (const std::string_view text :
         {R"("\ud83d")", R"("\ude00")", R"("\ude00\ud83d")", R"("\ud83d\ud83d")", R"("\ud83dx")", R"("\ud83d\n")",
          R"("\ud83d\u0041")", R"("\ud83d\ude0")", R"("\ud83d\u)"})
    {
        CAPTURE(text);
        CHECK_THROWS_AS(parse_json_value<Str>(text), std::invalid_argument);
    }

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<Int>("int");
    const auto *string = registry.register_scalar<Str>("str");
    const Value map = from_json_string(registry.map(string, integer), R"({"\ud83d\ude00": 1})");
    CHECK((*map.view().as_map().begin()).first.checked_as<Str>() == face);
    const auto *bundle = registry.un_named_bundle({{"s", string}});
    const Value read = from_json_string(bundle, R"({"zzz": "\ud83d\ude00", "s": "\ud83d\ude00"})");
    CHECK(read.view().as_bundle().at("s").checked_as<Str>() == face);
    CHECK_THROWS_AS(from_json_string(bundle, R"({"zzz": "\ud83d", "s": "a"})"), std::invalid_argument);
}

TEST_CASE("json: NaN and the infinities are the three words Python's json uses")
{
    constexpr double nan = std::numeric_limits<double>::quiet_NaN();
    constexpr double inf = std::numeric_limits<double>::infinity();
    CHECK(round_trip(Float{inf}) == "Infinity");
    CHECK(round_trip(Float{-inf}) == "-Infinity");
    CHECK(to_json_string(Value{Float{nan}}.view()) == "NaN");
    CHECK(to_json_string(Value{Float{std::copysign(nan, -1.0)}}.view()) == "NaN");
    CHECK(std::isnan(parse_json_value<Float>(" NaN ")));

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<Int>("int");
    const auto *number = registry.register_scalar<Float>("float");
    const auto same = [](const ValueTypeMetaData *meta, std::string_view text) {
        CAPTURE(text);
        CHECK(to_json_string(from_json_string(meta, text).view()) == text);
        const auto  bound = bind_json_converter(meta);
        std::string out;
        bound.write(from_json_string(bound, text).view(), out);
        CHECK(out == text);
    };
    same(registry.list(number), "[NaN, 1.5, -Infinity, Infinity]");
    same(registry.un_named_bundle({{"a", number}, {"b", number}}), R"({"a": NaN, "b": -Infinity})");
    for (const std::string_view key : {R"({"NaN": 1})", R"({"Infinity": 1})", R"({"-Infinity": 1})"})
    {
        same(registry.map(number, integer), key);
    }

    // In a field the schema does not have.
    const auto *plain = registry.un_named_bundle({{"a", integer}});
    CHECK(from_json_string(plain, R"({"z": [NaN, {"y": -Infinity}], "x": Infinity, "a": 1})")
              .view().as_bundle().at("a").checked_as<Int>() == Int{1});

    for (const std::string_view text : {"nan", "inf", "-inf", "infinity", "INFINITY", "NAN", "-NaN", "+Infinity",
                                        "--Infinity", "- Infinity", "NaNx", "Infinity1", "1NaN", "Inf", "N"})
    {
        CAPTURE(text);
        CHECK_THROWS_AS(parse_json_value<Float>(text), std::invalid_argument);
        CHECK_THROWS_AS(from_json_string(plain, "{\"a\": 1, \"z\": " + std::string{text} + "}"), std::invalid_argument);
    }
    CHECK_THROWS_AS(parse_json_value<Int>("NaN"), std::invalid_argument);
    CHECK_THROWS_AS(parse_json_value<Int>("Infinity"), std::invalid_argument);
}

TEST_CASE("json: the depth limit can be lowered, and a bad value keeps the last good one")
{
    struct Restore
    {
        ~Restore() { set_json_depth_limit(json_depth_ceiling); }
    } restore;
    auto       &registry = TypeRegistry::instance();
    const auto *plain    = registry.un_named_bundle({{"a", registry.register_scalar<Int>("int")}});
    const auto  bound    = bind_json_converter(plain);

    CHECK(json_depth_limit() == 512);
    CHECK_NOTHROW(from_json_string(bound, R"({"a": 1, "z": [[]]})"));
    set_json_depth_limit(2);
    CHECK_NOTHROW(from_json_string(bound, R"({"a": 1, "z": []})"));
    CHECK_THROWS_WITH(from_json_string(bound, R"({"a": 1, "z": [[]]})"),
                      Catch::Matchers::ContainsSubstring("nesting depth limit of 2 exceeded"));
    for (const std::size_t bad : {std::size_t{0}, std::size_t{513}})
    {
        CHECK_THROWS_WITH(set_json_depth_limit(bad), Catch::Matchers::ContainsSubstring("it stays 2"));
        CHECK(json_depth_limit() == 2);
    }
}

TEST_CASE("json: an unset optional key and the text null are two keys")
{
    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<Int>("int");
    const auto  round_trip = [&](const ValueTypeMetaData *key, std::string_view text) {
        const auto *map = registry.map(registry.optional(key), integer);
        CHECK(to_json_string(from_json_string(map, text).view()) == text);
        CHECK(to_json_string(from_json_string(bind_json_converter(map), text).view()) == text);
        return from_json_string(map, text).view().as_map().size();
    };
    const auto *str = registry.register_scalar<Str>("str");
    CHECK(round_trip(str, R"({"null": 1})") == 1);
    CHECK(round_trip(str, R"({"\"null\"": 1})") == 1);
    CHECK(round_trip(str, R"({"\"\\\"quoted\"": 1})") == 1);
    CHECK(round_trip(str, R"({"plain": 1})") == 1);
    CHECK(round_trip(registry.register_scalar<Date>("date"), R"({"null": 1})") == 1);
    CHECK(round_trip(registry.register_scalar<Date>("date"), R"({"2026-12-22": 1})") == 1);
    CHECK(round_trip(integer, R"({"null": 1})") == 1);
    CHECK(round_trip(integer, R"({"7": 1})") == 1);

    // Together they are two entries, and the order does not matter.
    const auto *map  = registry.map(registry.optional(str), integer);
    const auto  both = from_json_string(map, R"({"null": 1, "\"null\"": 2, "x": 3})");
    CHECK(both.view().as_map().size() == 3);
    CHECK(from_json_string(map, to_json_string(both.view())).view().equals(both.view()));
}

TEST_CASE("json: text nested past the limit is a parse error, not a stack overflow")
{
    constexpr std::size_t limit = json_depth_ceiling;
    const auto repeat = [](std::string_view part, std::size_t count) {
        std::string out;
        out.reserve(part.size() * count);
        for (std::size_t i = 0; i < count; ++i) { out += part; }
        return out;
    };
    const auto brackets = [&](std::size_t depth) { return repeat("[", depth) + repeat("]", depth); };
    const auto braces = [&](std::size_t depth) { return repeat("{\"a\":", depth) + "1" + repeat("}", depth); };
    const auto refuses = [](const ValueTypeMetaData *meta, const std::string &text) {
        CHECK_THROWS_WITH(from_json_string(meta, text),
                          Catch::Matchers::ContainsSubstring("nesting depth limit of 512 exceeded"));
        CHECK_THROWS_WITH(from_json_string(bind_json_converter(meta), text),
                          Catch::Matchers::ContainsSubstring("nesting depth limit of 512 exceeded"));
    };

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<Int>("int");

    // An unknown field. The object that holds it is one level.
    const auto *plain = registry.un_named_bundle({{"a", integer}});
    const auto unknown = [](const std::string &value) { return "{\"a\": 1, \"zzz\": " + value + "}"; };
    CHECK_NOTHROW(from_json_string(plain, unknown(brackets(limit - 1))));
    CHECK_NOTHROW(from_json_string(plain, unknown(braces(limit - 1))));
    refuses(plain, unknown(brackets(limit)));
    refuses(plain, unknown(braces(limit)));
    refuses(plain, unknown(brackets(1'000'000)));
    refuses(plain, unknown(braces(1'000'000)));

    // The scan for a polymorphic type name.
    const auto *base = registry.bundle("tests.json_depth", "Base", {{"id", integer}}, {}, true);
    static_cast<void>(registry.bundle("tests.json_depth", "Child", {{"id", integer}, {"n", integer}}, {base}));
    const auto poly = [](const std::string &value) {
        return "{\"zzz\": " + value + ", \"__type__\": \"tests.json_depth::Child\", \"id\": 1, \"n\": 2}";
    };
    const auto bound = bind_json_converter(base);
    CHECK_NOTHROW(from_json_string(bound, poly(brackets(limit - 1))));
    for (const auto &value : {brackets(limit), braces(limit), brackets(1'000'000), braces(1'000'000)})
    {
        CHECK_THROWS_WITH(from_json_string(bound, poly(value)),
                          Catch::Matchers::ContainsSubstring("nesting depth limit of 512 exceeded"));
    }

    // Values of a recursive bundle nest as deep as the text does.
    const auto *chain = registry.recursive_bundle("tests.json_depth", "Chain", {{"v", integer}, {"next", nullptr}});
    const auto linked = [&](std::size_t depth) {
        return repeat("{\"v\": 1, \"next\": ", depth - 1) + "{\"v\": 1}" + repeat("}", depth - 1);
    };
    CHECK(from_json_string(chain, linked(limit)).view().as_bundle().at("v").checked_as<Int>() == Int{1});
    refuses(chain, linked(limit + 1));
    refuses(chain, linked(1'000'000));
}

TEST_CASE("json: open-Bundle scalar layout writes type tags only for polymorphic classes (hgraph#2665)")
{
    auto &registry     = TypeRegistry::instance();
    auto &factory      = ValuePlanFactory::instance();
    const auto *integer = registry.register_scalar<Int>("int");

    // Monomorphic named Bundle in scalar_type_for (OpenBundle): no __type__ tag.
    const auto *plain = registry.bundle("tests.json_open", "PlainRate", {{"n", integer}});
    BundleBuilder plain_exact{factory.exact_scalar_type_for(plain)};
    plain_exact.set("n", Value{Int{7}});
    const Value plain_built = plain_exact.build();
    const auto  open_plain  = factory.scalar_type_for(plain);
    Value       plain_open{open_plain};
    open_plain.ops_ref().copy_assign_from(
        open_plain, const_cast<void *>(plain_open.view().data()),
        plain_built.binding(), plain_built.view().data());
    CHECK(to_json_string(plain_open.view()) == R"({"n": 7})");
    CHECK(to_json_string(plain_open.view()) == to_json_string(plain_built.view()));

    // Polymorphic hierarchy: __type__ tag on Base and Sub, no __type__ on monomorphic Holder.
    const auto *base = registry.bundle("tests.json_open", "PolyBase", {{"n", integer}});
    const auto *sub  = registry.bundle("tests.json_open", "PolySub", {{"n", integer}, {"m", integer}}, {base});
    const auto *holder = registry.bundle("tests.json_open", "PolyHolder", {{"item", base}});

    BundleBuilder base_exact{factory.exact_scalar_type_for(base)};
    base_exact.set("n", Value{Int{3}});
    const Value base_built = base_exact.build();
    const auto  open_base  = factory.scalar_type_for(base);
    Value       base_open{open_base};
    open_base.ops_ref().copy_assign_from(
        open_base, const_cast<void *>(base_open.view().data()),
        base_built.binding(), base_built.view().data());
    CHECK(to_json_string(base_open.view()) == R"({"__type__": "tests.json_open::PolyBase", "n": 3})");

    BundleBuilder sub_exact{factory.exact_scalar_type_for(sub)};
    sub_exact.set("n", Value{Int{3}});
    sub_exact.set("m", Value{Int{4}});
    const Value sub_built = sub_exact.build();
    Value       sub_open{open_base};
    open_base.ops_ref().copy_assign_from(
        open_base, const_cast<void *>(sub_open.view().data()),
        sub_built.binding(), sub_built.view().data());
    CHECK(to_json_string(sub_open.view()) == R"({"__type__": "tests.json_open::PolySub", "n": 3, "m": 4})");

    BundleBuilder holder_exact{factory.exact_scalar_type_for(holder)};
    holder_exact.set("item", sub_open.view());
    const Value holder_built = holder_exact.build();
    const auto  open_holder  = factory.scalar_type_for(holder);
    Value       holder_open{open_holder};
    open_holder.ops_ref().copy_assign_from(
        open_holder, const_cast<void *>(holder_open.view().data()),
        holder_built.binding(), holder_built.view().data());
    CHECK(to_json_string(holder_open.view()) ==
          R"({"item": {"__type__": "tests.json_open::PolySub", "n": 3, "m": 4}})");

    // Concrete base with only an abstract child still counts as polymorphic
    // (matching TypeRealizationSnapshot::is_polymorphic, hgraph#2665).
    const auto *abs_parent = registry.bundle("tests.json_open", "AbsParent", {{"n", integer}});
    (void)registry.abstract_bundle("tests.json_open", "AbsChild", {{"n", integer}, {"k", integer}}, {abs_parent});
    BundleBuilder abs_parent_exact{factory.exact_scalar_type_for(abs_parent)};
    abs_parent_exact.set("n", Value{Int{9}});
    const Value abs_parent_built = abs_parent_exact.build();
    const auto  open_abs_parent  = factory.scalar_type_for(abs_parent);
    Value       abs_parent_open{open_abs_parent};
    open_abs_parent.ops_ref().copy_assign_from(
        open_abs_parent, const_cast<void *>(abs_parent_open.view().data()),
        abs_parent_built.binding(), abs_parent_built.view().data());
    CHECK(to_json_string(abs_parent_open.view()) ==
          R"({"__type__": "tests.json_open::AbsParent", "n": 9})");
}
