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
#include <hgraph/types/time_series/visitor.h>

#include <catch2/catch_template_test_macros.hpp>
#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <fmt/ranges.h>

#include <algorithm>
#include <chrono>
#include <limits>
#include <string>
#include <string_view>
#include <vector>

// JSON serialization — step 1 of the record/replay/table design record: the
// interned per-schema JsonConverter (serializer-ops pattern) plus the
// to_json/from_json operators. The wire format mirrors the Python
// implementation (release/0.5:hgraph/_impl/_operators/_to_json.py).

namespace
{
    using namespace hgraph;
    using namespace hgraph::testing;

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

    struct FromJsonGraph
    {
        [[maybe_unused]] static constexpr auto name = "from_json_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Str>> ts)
        {
            return wire<stdlib::from_json, TS<Int>>(w, ts).as<TS<Int>>();
        }
    };

    using RecordedWindow = TSWDuration<Int, 2, 0>;

    struct ReadWindowJson
    {
        static Port<RecordedWindow> compose(Wiring &w, Port<TS<Str>> events)
        {
            return wire<stdlib::from_json, RecordedWindow>(w, events).as<RecordedWindow>();
        }
    };

    using WindowPositions = TSL<RecordedWindow, 2>;

    struct ReadWindowPositions
    {
        static Port<WindowPositions> compose(Wiring &w, Port<TS<Str>> records)
        {
            return wire<stdlib::from_json, WindowPositions>(w, records).as<WindowPositions>();
        }
    };

    using WindowBundle = TSB<"WindowJsonBundle", Field<"$hgraph.window", TS<Int>>, Field<"prices", RecordedWindow>>;

    struct WindowBundleJsonRoundTrip
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Str>> records)
        {
            auto bundle = wire<stdlib::from_json, WindowBundle>(w, records).as<WindowBundle>();
            return wire<stdlib::to_json>(w, bundle, true).as<TS<Str>>();
        }
    };

    struct WindowJsonRoundTrip
    {
        static Port<RecordedWindow> compose(Wiring &w, Port<TS<Int>> samples, Port<SIGNAL> reset)
        {
            auto live = wire<stdlib::to_window>(w, samples, 2 * MIN_TD, TimeDelta{}, reset).as<RecordedWindow>();
            auto record = wire<stdlib::to_json>(w, live, true).as<TS<Str>>();
            return ReadWindowJson::compose(w, record);
        }
    };

    using JsonFields = TSB<"JsonDeltaFields", Field<"d", TSD<Str, TS<Int>>>, Field<"s", TSS<Int>>,
                           Field<"l", TSL<TS<Int>, 2>>, Field<"n", TS<Int>>>;
    using JsonOuter  = TSB<"JsonDeltaOuter", Field<"inner", JsonFields>, Field<"n", TS<Int>>>;

    /** Text -> ``S`` -> text: the tick's delta, or the whole value. */
    template <typename S, bool Delta>
    struct RereadJson
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Str>> ts)
        {
            auto read = wire<stdlib::from_json, S>(w, ts).template as<S>();
            return wire<stdlib::to_json>(w, read, Delta).template as<TS<Str>>();
        }
    };

    struct FromJsonDateTimeGraph
    {
        [[maybe_unused]] static constexpr auto name =
            "from_json_datetime_graph";

        static Port<TS<DateTime>> compose(Wiring &w, Port<TS<Str>> ts)
        {
            return wire<stdlib::from_json, TS<DateTime>>(w, ts)
                .as<TS<DateTime>>();
        }
    };

    struct FromJsonFixedListGraph
    {
        [[maybe_unused]] static constexpr auto name =
            "from_json_fixed_list_graph";

        static Port<TSL<TS<Int>, 2>> compose(Wiring &w,
                                              Port<TS<Str>> ts)
        {
            return wire<stdlib::from_json, TSL<TS<Int>, 2>>(w, ts)
                .as<TSL<TS<Int>, 2>>();
        }
    };

    struct FromJsonDynamicListGraph
    {
        [[maybe_unused]] static constexpr auto name =
            "from_json_dynamic_list_graph";

        static Port<TSL<TS<Int>>> compose(Wiring &w, Port<TS<Str>> ts)
        {
            return wire<stdlib::from_json, TSL<TS<Int>>>(w, ts).as<TSL<TS<Int>>>();
        }
    };

    struct DynamicListJsonRoundTripGraph
    {
        [[maybe_unused]] static constexpr auto name =
            "dynamic_list_json_round_trip_graph";

        static Port<TSL<TS<Int>>> compose(Wiring &w, Port<TSL<TS<Int>>> ts)
        {
            auto text = wire<stdlib::to_json>(w, ts, true).as<TS<Str>>();
            return wire<stdlib::from_json, TSL<TS<Int>>>(w, text).as<TSL<TS<Int>>>();
        }
    };

    /// Text to a dictionary and back to text, in either ``to_json`` mode.
    template <typename Key, bool Delta>
    struct DictJsonRoundTripGraph
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Str>> text)
        {
            using Dict = TSD<Key, TS<Int>>;
            auto dict = wire<stdlib::from_json, Dict>(w, text).template as<Dict>();
            return wire<stdlib::to_json>(w, dict, Delta).template as<TS<Str>>();
        }
    };

    struct FromJsonSetGraph
    {
        [[maybe_unused]] static constexpr auto name = "from_json_set_graph";

        static Port<TSS<Int>> compose(Wiring &w, Port<TS<Str>> ts)
        {
            return wire<stdlib::from_json, TSS<Int>>(w, ts).as<TSS<Int>>();
        }
    };

    struct JsonRoundTripGraph
    {
        [[maybe_unused]] static constexpr auto name = "json_round_trip_graph";

        static Port<TS<Float>> compose(Wiring &w, Port<TS<Float>> ts)
        {
            auto text = wire<stdlib::to_json>(w, ts);
            return wire<stdlib::from_json, TS<Float>>(w, text).as<TS<Float>>();
        }
    };

    struct JsonDynamicLeafGraph
    {
        [[maybe_unused]] static constexpr auto name = "json_dynamic_leaf_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Str>> ts)
        {
            auto decoded = wire<stdlib::json_decode>(w, ts);
            auto nested  = wire<stdlib::getitem_>(w, decoded, Str{"nested"});
            auto values  = wire<stdlib::getitem_>(w, nested, Str{"values"});
            auto last    = wire<stdlib::getitem_>(w, values, Int{-1});
            return wire<stdlib::json_as_int>(w, last).as<TS<Int>>();
        }
    };

    struct JsonDynamicEncodeGraph
    {
        [[maybe_unused]] static constexpr auto name = "json_dynamic_encode_graph";

        static Port<TS<Str>> compose(Wiring &w, Port<TS<Str>> ts)
        {
            auto decoded = wire<stdlib::json_decode>(w, ts);
            return wire<stdlib::json_encode, TS<Str>>(w, decoded).as<TS<Str>>();
        }
    };

    struct JsonDynamicEqualityGraph
    {
        [[maybe_unused]] static constexpr auto name = "json_dynamic_equality_graph";

        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Str>> lhs, Port<TS<Str>> rhs)
        {
            auto decoded_lhs = wire<stdlib::json_decode>(w, lhs);
            auto decoded_rhs = wire<stdlib::json_decode>(w, rhs);
            return wire<stdlib::eq_>(w, decoded_lhs, decoded_rhs).as<TS<Bool>>();
        }
    };

    using JsonQuote  = UnNamedTSB<Field<"bid", TS<Int>>>;
    using JsonQuotes = TSD<Str, JsonQuote>;

    struct CountValidQuotes
    {
        [[maybe_unused]] static constexpr auto name = "count_valid_quotes";

        static void eval(In<"quotes", JsonQuotes> quotes, Out<TS<Int>> out)
        {
            Int count = 0;
            auto dict  = quotes.base().as_dict();
            for (auto &&[key, quote] : dict.items())
            {
                static_cast<void>(key);
                if (quote.valid()) { ++count; }
            }
            out.set(count);
        }
    };

    struct JsonValidQuotesGraph
    {
        [[maybe_unused]] static constexpr auto name = "json_valid_quotes_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Str>> ts)
        {
            return wire<CountValidQuotes>(w, wire<stdlib::from_json, JsonQuotes>(w, ts)).as<TS<Int>>();
        }
    };

    template <typename Key>
    struct JsonItemGraph
    {
        [[maybe_unused]] static constexpr auto name = "json_item_graph";

        static Port<TS<Str>> compose(Wiring &w, Port<TS<Str>> ts, Scalar<"key", Key> key)
        {
            auto item = wire<stdlib::getitem_>(w, wire<stdlib::json_decode>(w, ts), key.value());
            return wire<stdlib::json_encode, TS<Str>>(w, item).template as<TS<Str>>();
        }
    };

    [[nodiscard]] Value eager_reference_json()
    {
        const auto &str_binding = ValuePlanFactory::instance().type_for(scalar_descriptor<Str>::value_meta());

        MapBuilder target_entries{str_binding, stdlib::json_tree::json_value_binding()};
        Value      answer_key{Str{"answer"}};
        Value      answer_node = stdlib::json_tree::box(Value{Int{41}});
        target_entries.set_item_copy(answer_key.view().data(), answer_node.view().data());

        MapBuilder root_entries{str_binding, stdlib::json_tree::json_value_binding()};
        Value      target_key{Str{"target"}};
        Value      target_node = stdlib::json_tree::box(target_entries.build());
        root_entries.set_item_copy(target_key.view().data(), target_node.view().data());
        return stdlib::json_tree::box(root_entries.build());
    }

    [[nodiscard]] Value materialized_json(const Value &node)
    {
        const auto inner = stdlib::json_tree::unbox(node.view());
        const auto *lazy = stdlib::json_tree::try_lazy(inner);
        REQUIRE(lazy != nullptr);
        return lazy->materialize();
    }

    struct EagerJsonReferenceNode
    {
        static constexpr auto name = "eager_json_reference_node";

        static void resolve_default_types(ResolutionMap &resolution)
        {
            if (resolution.find_ts("O") != nullptr) { return; }
            resolution.bind_ts("O", TypeRegistry::instance().ts(stdlib::json_tree::json_meta()));
        }

        static void eval(In<"trigger", TS<Str>> trigger, Out<TsVar<"O">> out)
        {
            static_cast<void>(trigger);
            stdlib::json_tree::publish(static_cast<const TSOutputView &>(out), eager_reference_json());
        }
    };

    struct JsonDynamicLazyEagerEqualityGraph
    {
        [[maybe_unused]] static constexpr auto name = "json_dynamic_lazy_eager_equality_graph";

        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Str>> raw)
        {
            auto decoded = wire<stdlib::json_decode>(w, raw);
            auto eager   = wire<EagerJsonReferenceNode>(w, raw);
            return wire<stdlib::eq_>(w, decoded, eager).as<TS<Bool>>();
        }
    };

    struct JsonDynamicLazyEagerInequalityGraph
    {
        [[maybe_unused]] static constexpr auto name = "json_dynamic_lazy_eager_inequality_graph";

        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Str>> raw)
        {
            auto decoded = wire<stdlib::json_decode>(w, raw);
            auto eager   = wire<EagerJsonReferenceNode>(w, raw);
            return wire<stdlib::ne_>(w, decoded, eager).as<TS<Bool>>();
        }
    };

    struct JsonDynamicLazyEagerCompareGraph
    {
        [[maybe_unused]] static constexpr auto name = "json_dynamic_lazy_eager_compare_graph";

        static Port<TS<stdlib::CmpResult>> compose(Wiring &w, Port<TS<Str>> raw)
        {
            auto decoded = wire<stdlib::json_decode>(w, raw);
            auto eager   = wire<EagerJsonReferenceNode>(w, raw);
            return wire<stdlib::cmp_>(w, decoded, eager).as<TS<stdlib::CmpResult>>();
        }
    };

    // if_then_else publishes a REFERENCE, and combine_json packs its keyword
    // arguments into a structural bundle it then serializes. Wired natively,
    // so the deref rule is exercised through C++ dispatch rather than only
    // through the Python bridge.
    struct CombineJsonReferenceGraph
    {
        [[maybe_unused]] static constexpr auto name = "combine_json_reference_graph";

        static Port<TS<Str>> compose(Wiring &w, Port<TS<Bool>> choose_lhs, Port<TS<Int>> lhs,
                                     Port<TS<Int>> rhs)
        {
            auto selected = wire<stdlib::if_then_else>(w, choose_lhs, lhs, rhs);
            auto combined = wire<stdlib::combine_json>(w, arg<"v">(selected));
            return wire<stdlib::json_encode, TS<Str>>(w, combined).as<TS<Str>>();
        }
    };

    struct CombineJsonArrayGraph
    {
        [[maybe_unused]] static constexpr auto name = "combine_json_array_graph";

        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> number,
                                     Port<TS<Str>> text)
        {
            auto combined = wire<stdlib::combine_json>(w, number, text);
            return wire<stdlib::json_encode, TS<Str>>(w, combined).as<TS<Str>>();
        }
    };

    struct JsonArrayAddGraph
    {
        [[maybe_unused]] static constexpr auto name = "json_array_add_graph";

        static Port<TS<Str>> compose(Wiring &w, Port<TS<Str>> encoded,
                                     Port<TS<Int>> item)
        {
            auto lhs = wire<stdlib::json_decode>(w, encoded);
            auto rhs = wire<stdlib::combine_json>(w, item);
            auto sum = wire<stdlib::add_>(w, lhs, rhs);
            return wire<stdlib::json_encode, TS<Str>>(w, sum).as<TS<Str>>();
        }
    };

    struct InvalidJsonArrayAddGraph
    {
        [[maybe_unused]] static constexpr auto name = "invalid_json_array_add_graph";

        static Port<TS<Str>> compose(Wiring &w, Port<TS<Str>> lhs_text,
                                     Port<TS<Str>> rhs_text)
        {
            auto lhs = wire<stdlib::json_decode>(w, lhs_text);
            auto rhs = wire<stdlib::json_decode>(w, rhs_text);
            auto sum = wire<stdlib::add_>(w, lhs, rhs);
            return wire<stdlib::json_encode, TS<Str>>(w, sum).as<TS<Str>>();
        }
    };
}  // namespace

TEST_CASE("json operators: to_json serializes per tick")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<stdlib::to_json>(values<Int>(42, none, -1)),
                 values<Str>(Str{"42"}, none, Str{"-1"}));
    CHECK_OUTPUT(eval_node<stdlib::to_json>(values<Str>(Str{"a\"b"})), values<Str>(Str{"\"a\\\"b\""}));
    // The delta of a TS<scalar> IS its value: delta mode matches value mode.
    CHECK_OUTPUT(eval_node<stdlib::to_json>(values<Int>(7), true), values<Str>(Str{"7"}));
}

// A NaN key is unequal to itself, so it cannot identify a child (hgraph#2115).
TEST_CASE("json operators: to_json writes a NaN dictionary key")
{
    stdlib::register_standard_operators();
    const Float nan = std::numeric_limits<Float>::quiet_NaN();
    CHECK_OUTPUT((eval_node<stdlib::to_json, TSD<Float, TS<Int>>>(
                     values<Value>(dict_delta<Float, TS<Int>>({{nan, 1}})))),
                 values<Str>(Str{"{\"NaN\": 1}"}));
    // The delta form reads each modified child through the input.
    CHECK_OUTPUT((eval_node<stdlib::to_json, TSD<Float, TS<Int>>>(
                     values<Value>(dict_delta<Float, TS<Int>>({{nan, 1}})), true)),
                 values<Str>(Str{"{\"NaN\": 1}"}));
}

namespace
{
    template <typename Element>
    struct DeltaOfElement
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TSD<Int, Element>> d)
        {
            auto element = wire<stdlib::getitem_>(w, d, Int{0}).template as<Element>();
            return wire<stdlib::to_json>(w, element, true).template as<TS<Str>>();
        }
    };

    // Key 0 goes, and comes back with other contents.
    template <typename Element>
    auto element_gap(Value first, Value second)
    {
        return values<Value>(dict_delta<Int, Element>({{0, std::move(first)}}), none, dict_delta<Int, Element>({}, {0}),
                             none, dict_delta<Int, Element>({{0, std::move(second)}}));
    }
}  // namespace

TEST_CASE("json operators: a delta removes the members of a source that goes away")
{
    using Dict = TSD<Int, TS<Int>>;
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<DeltaOfElement<TSS<Int>>>(
                     element_gap<TSS<Int>>(set_delta<Int>({1, 2}, {}), set_delta<Int>({2, 3}, {}))),
                 values<Str>(Str{R"({"added": [1, 2]})"}, none, Str{R"({"removed": [1, 2]})"}, none,
                             Str{R"({"added": [2, 3]})"}));
    CHECK_OUTPUT(eval_node<DeltaOfElement<Dict>>(element_gap<Dict>(dict_delta<Int, TS<Int>>({{1, 1}, {2, 2}}),
                                                                   dict_delta<Int, TS<Int>>({{2, 2}, {3, 3}}))),
                 values<Str>(Str{R"({"1": 1, "2": 2})"}, none, Str{R"({"1": null, "2": null})"}, none,
                             Str{R"({"2": 2, "3": 3})"}));
    // An empty set, and a scalar, have no member to remove.
    CHECK_OUTPUT(eval_node<DeltaOfElement<TSS<Int>>>(
                     element_gap<TSS<Int>>(set_delta<Int>({}, {}), set_delta<Int>({3}, {}))),
                 values<Str>(Str{"{}"}, none, none, none, Str{R"({"added": [3]})"}));
    CHECK_OUTPUT(eval_node<DeltaOfElement<TS<Int>>>(
                     values<Value>(dict_delta<Int, TS<Int>>({{0, 1}}), none, dict_delta<Int, TS<Int>>({}, {0}), none,
                                   dict_delta<Int, TS<Int>>({{0, 2}}))),
                 values<Str>(Str{"1"}, none, none, none, Str{"2"}));
}

TEST_CASE("json operators: from_json parses into the resolved output type")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<FromJsonGraph>(values<Str>(Str{"3"}, none, Str{"-9"})),
                 values<Int>(3, none, -9));
}

TEST_CASE("json operators: from_json converts compact JSON arrays into fixed TSL storage")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(
        eval_node<FromJsonFixedListGraph>(
            values<Str>(Str{"[1, 2]"})),
        values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 2}})));
}

TEST_CASE("json operators: a bare TSS array adds without removing")
{
    // release/0.5 parity: from_json applies the payload as a DELTA, so a bare
    // array ADDS its members and leaves absent members alone. Applying it as a
    // whole-set replace silently dropped membership between ticks - 1 and 2
    // were removed on the second tick.
    stdlib::register_standard_operators();
    CHECK_OUTPUT(
        eval_node<FromJsonSetGraph>(values<Str>(Str{"[1, 2]"}, Str{"[3]"})),
        values<Value>(set_delta<Int>({1, 2}, {}), set_delta<Int>({3}, {})));
    // Removal stays available through the explicit delta form.
    CHECK_OUTPUT(
        eval_node<FromJsonSetGraph>(
            values<Str>(Str{"[1, 2]"}, Str{"{\"removed\": [2]}"})),
        values<Value>(set_delta<Int>({1, 2}, {}), set_delta<Int>({}, {2})));
}

TEST_CASE("json operators: a null TSL element does not tick")
{
    // release/0.5 parity: null means "this element has no value this tick".
    // Parsing the array as one value rejected null against a typed element, so
    // the whole call failed rather than ticking element 1 alone.
    stdlib::register_standard_operators();
    CHECK_OUTPUT(
        eval_node<FromJsonFixedListGraph>(
            values<Str>(Str{"[1, 2]"}, Str{"[null, 9]"})),
        values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 2}}),
                      list_delta<TS<Int>>({{1, 9}})));
}

TEST_CASE("json operators: a TSB field is read as a delta of its own shape (hgraph#2360)")
{
    stdlib::register_standard_operators();
    using Delta = RereadJson<JsonFields, true>;
    using State = RereadJson<JsonFields, false>;
    // An absent key stays, and null removes that key only.
    CHECK_OUTPUT(eval_node<Delta>(values<Str>(R"({"d": {"a": 1}})", R"({"d": {"b": 2}})")),
                 values<Str>(R"({"d": {"a": 1}})", R"({"d": {"b": 2}})"));
    CHECK_OUTPUT(eval_node<State>(values<Str>(R"({"d": {"a": 1, "b": 2}})", R"({"d": {"a": null}})")),
                 values<Str>(R"({"d": {"a": 1, "b": 2}})", R"({"d": {"b": 2}})"));
    // A bare array adds. The object form adds and removes.
    CHECK_OUTPUT(eval_node<Delta>(values<Str>(R"({"s": [1]})", R"({"s": [3]})",
                                              R"({"s": {"added": [4], "removed": [1]}})")),
                 values<Str>(R"({"s": {"added": [1]}})", R"({"s": {"added": [3]}})",
                             R"({"s": {"added": [4], "removed": [1]}})"));
    // A list position, and a null element that does not tick.
    CHECK_OUTPUT(eval_node<State>(values<Str>(R"({"l": [1, 2]})", R"({"l": {"0": 5}})", R"({"l": [null, 9]})")),
                 values<Str>(R"({"l": [1, 2]})", R"({"l": [5, 2]})", R"({"l": [5, 9]})"));
    // A null field and an unknown field change nothing.
    CHECK_OUTPUT(eval_node<Delta>(values<Str>(R"({"d": {"a": 1}, "n": 1})", R"({"d": null, "zz": [{"q": 1}], "n": 2})")),
                 values<Str>(R"({"d": {"a": 1}, "n": 1})", R"({"n": 2})"));
    // An empty collection is a first tick, and nothing after that.
    CHECK_OUTPUT(eval_node<Delta>(values<Str>(R"({"d": {}, "s": {}})", R"({"d": {}, "s": []})")),
                 values<Str>(R"({"d": {}, "s": {}})", none));
}

TEST_CASE("json operators: a TSB below another shape is read as a delta (hgraph#2360)")
{
    stdlib::register_standard_operators();
    using Dict   = RereadJson<TSD<Str, JsonFields>, false>;
    using List   = RereadJson<TSL<JsonFields, 2>, false>;
    using Bundle = RereadJson<JsonOuter, false>;
    CHECK_OUTPUT(eval_node<Dict>(
                     values<Str>(R"({"k": {"d": {"a": 1}}})", R"({"k": {"d": {"b": 2}}})")),
                 values<Str>(R"({"k": {"d": {"a": 1}}})", R"({"k": {"d": {"a": 1, "b": 2}}})"));
    CHECK_OUTPUT(eval_node<List>(
                     values<Str>(R"([{"n": 1, "s": [1]}, {"n": 2}])", R"([{"s": [2]}, null])")),
                 values<Str>(R"([{"s": [1], "n": 1}, {"n": 2}])", R"([{"s": [1, 2], "n": 1}, {"n": 2}])"));
    CHECK_OUTPUT(eval_node<Bundle>(
                     values<Str>(R"({"inner": {"d": {"a": 1}}, "n": 1})", R"({"inner": {"d": {"b": 2}}})")),
                 values<Str>(R"({"inner": {"d": {"a": 1}}, "n": 1})", R"({"inner": {"d": {"a": 1, "b": 2}}, "n": 1})"));
}

TEST_CASE("json operators: an element that has not ticked is written as null (hgraph#2314)")
{
    stdlib::register_standard_operators();
    using List    = RereadJson<TSL<TS<Int>, 2>, false>;
    using InDict  = RereadJson<TSD<Str, TSL<TS<Int>, 2>>, false>;
    using InField = RereadJson<JsonFields, false>;
    // The text read back is the text written, and its null does not tick.
    CHECK_OUTPUT(eval_node<List>(values<Str>("[1, null]", "[null, 2]", "[3, null]")),
                 values<Str>("[1, null]", "[1, 2]", "[3, 2]"));
    CHECK_OUTPUT(eval_node<InDict>(values<Str>(R"({"k": [1, null]})", R"({"k": [null, 2]})")),
                 values<Str>(R"({"k": [1, null]})", R"({"k": [1, 2]})"));
    CHECK_OUTPUT(eval_node<InField>(values<Str>(R"({"l": [1, null]})", R"({"l": [null, 2]})")),
                 values<Str>(R"({"l": [1, null]})", R"({"l": [1, 2]})"));
}

TEST_CASE("json operators: a dynamic TSL array sets the list length")
{
    // RFC 0031: the array IS the list, so a shorter array truncates it and the
    // removed indices show up in the delta.
    stdlib::register_standard_operators();
    CHECK_OUTPUT(
        eval_node<FromJsonDynamicListGraph>(
            values<Str>(Str{"[1, 2, 3]"}, Str{"[null, 9]"}, Str{"[]"})),
        values<Value>(dynamic_list_delta<TS<Int>>({{0, 1}, {1, 2}, {2, 3}}, {}, 3),
                      dynamic_list_delta<TS<Int>>({{1, 9}}, {2}, 2),
                      dynamic_list_delta<TS<Int>>({}, {0, 1}, 0)));
}

TEST_CASE("json operators: a dynamic TSL delta round-trips its removals")
{
    // The object form is the canonical {"removed", "modified"} delta, so
    // to_json -> from_json reproduces a truncation (RFC 0031).
    stdlib::register_standard_operators();
    CHECK_OUTPUT(
        eval_node<DynamicListJsonRoundTripGraph>(
            values<Value>(dynamic_list_delta<TS<Int>>({{0, 1}, {1, 2}}, {}, 2),
                          dynamic_list_delta<TS<Int>>({{0, 7}}, {1}, 1))),
        values<Value>(dynamic_list_delta<TS<Int>>({{0, 1}, {1, 2}}, {}, 2),
                      dynamic_list_delta<TS<Int>>({{0, 7}}, {1}, 1)));
}

namespace
{
    // The parser's own output after each message: a message that raises must
    // leave it as it was, so the next one starts from the last good value.
    template <typename Out>
    struct GuardedFromJsonGraph
    {
        [[maybe_unused]] static constexpr auto name = "guarded_from_json_graph";

        static Port<Out> compose(Wiring &w, Port<TS<Str>> text)
        {
            auto parsed = wire<stdlib::from_json, Out>(w, text).template as<Out>();
            w.activate_error_capture(parsed.erased().peered_node(), node_error_ts_meta(), {});
            return parsed;
        }
    };

    struct FromJsonKeyedGraph
    {
        [[maybe_unused]] static constexpr auto name = "from_json_keyed_graph";

        static Port<TS<Str>> compose(Wiring &w, Port<TS<Str>> text)
        {
            return wire<stdlib::to_json>(w, wire<stdlib::from_json, TSD<Optional<Str>, TS<Int>>>(w, text), true)
                .as<TS<Str>>();
        }
    };
}  // namespace

TEST_CASE("json operators: a message that raises changes nothing")
{
    stdlib::register_standard_operators();
    using Pair = TSL<TS<Int>, 2>;
    using List = TSL<TS<Int>>;
    using Dict = TSD<Str, Pair>;
    CHECK_OUTPUT(
        eval_node<GuardedFromJsonGraph<Pair>>(
            values<Str>(Str{R"([7, "bad"])"}, Str{"[null, 2]"}, Str{"[3, 4, 5]"}, Str{"[8, null]"})),
        values<Value>(none, list_delta<TS<Int>>({{1, 2}}), none, list_delta<TS<Int>>({{0, 8}})));
    CHECK_OUTPUT(
        eval_node<GuardedFromJsonGraph<List>>(
            values<Str>(Str{"[1, 2, 3]"}, Str{R"([9, "bad"])"}, Str{R"({"removed": [0], "modified": {"1": "bad"}})"},
                        Str{"[null, 5]"})),
        values<Value>(dynamic_list_delta<TS<Int>>({{0, 1}, {1, 2}, {2, 3}}, {}, 3), none, none,
                      dynamic_list_delta<TS<Int>>({{1, 5}}, {2}, 2)));
    CHECK_OUTPUT(
        eval_node<GuardedFromJsonGraph<TSS<Int>>>(
            values<Str>(Str{"[1]"}, Str{R"([2, "bad"])"}, Str{R"({"added": [3], "removed": ["bad"]})"}, Str{"[4]"})),
        values<Value>(set_delta<Int>({1}, {}), none, none, set_delta<Int>({4}, {})));
    // The first entry is good and the failure is inside the second.
    const auto recorded = eval_node<GuardedFromJsonGraph<Dict>>(
        values<Str>(Str{R"({"a": [1, 2]})"}, Str{R"({"a": null, "b": [1, "bad"]})"}, Str{R"({"a": [null, 3]})"}));
    CHECK_OUTPUT(recorded,
                 values<Value>(dict_delta<Str, Pair>({{Str{"a"}, list_delta<TS<Int>>({{0, 1}, {1, 2}})}}),
                               none,
                               dict_delta<Str, Pair>({{Str{"a"}, list_delta<TS<Int>>({{1, 3}})}})));
}

TEST_CASE("json operators: a bundle message that raises changes no field")
{
    stdlib::register_standard_operators();
    using Pair   = TSB<"tests.JsonGuardedPair", Field<"a", TS<Int>>, Field<"b", TS<Int>>>;
    using Nested = TSB<"tests.JsonGuardedNested", Field<"s", TSS<Int>>, Field<"p", Pair>>;
    const auto pair = [](std::optional<Int> a, std::optional<Int> b) {
        std::string text = "{";
        if (a) { text += "\"a\": " + std::to_string(*a); }
        if (b) { text += std::string{a ? ", " : ""} + "\"b\": " + std::to_string(*b); }
        return text + "}";
    };
    const auto deltas = [](const auto &recorded) {
        std::vector<std::string> out;
        for (const auto &tick : recorded) { out.push_back(tick.has_value() ? to_json_string(tick->view()) : ""); }
        return out;
    };
    CHECK(deltas(eval_node<GuardedFromJsonGraph<Pair>>(
              values<Str>(Str{R"({"a": 1, "b": 2})"}, Str{R"({"a": 9, "b": "bad"})"}, Str{R"({"b": 3})"}))) ==
          std::vector<std::string>{pair(1, 2), "", pair(std::nullopt, 3)});
    const auto nested = deltas(eval_node<GuardedFromJsonGraph<Nested>>(
        values<Str>(Str{R"({"s": [1]})"}, Str{R"({"s": [2], "p": {"a": 1, "b": "bad"}})"}, Str{R"({"s": [3]})"})));
    CHECK(nested[1].empty());
    CHECK(nested[2].find('3') != std::string::npos);
    CHECK(nested[2].find('2') == std::string::npos);
}

TEST_CASE("json operators: text after the value is refused and publishes nothing")
{
    stdlib::register_standard_operators();
    for (const char *text : {"NaNx", "Infinity1", "-Infinity.", "NaN NaN", "1 2", "1junk", "1,"})
    {
        CAPTURE(text);
        CHECK_OUTPUT(eval_node<GuardedFromJsonGraph<TS<Float>>>(values<Str>(Str{text}, Str{" 2.5 \n"})),
                     values<Float>(none, 2.5));
    }
    using Pair = TSL<TS<Int>, 2>;
    CHECK_OUTPUT(eval_node<GuardedFromJsonGraph<Pair>>(values<Str>(Str{"[1, 2] ]"}, Str{"[3, null]"})),
                 values<Value>(none, list_delta<TS<Int>>({{0, 3}})));
}

TEST_CASE("json operators: the depth limit counts the levels the operator reads itself")
{
    stdlib::register_standard_operators();
    using Counted = TSB<"tests.JsonDepthCounted", Field<"n", TS<Int>>>;
    using Outer   = TSD<Str, Counted>;
    const auto nested = [](std::size_t depth) {
        return R"({"n": 1, "extra": )" + std::string(depth, '[') + std::string(depth, ']') + "}";
    };
    const auto ticks = [](const auto &recorded) {
        return std::ranges::count_if(recorded, [](const auto &tick) { return tick.has_value(); });
    };
    // The bundle's own brace is one level, and the dictionary's another.
    CHECK(ticks(eval_node<GuardedFromJsonGraph<Counted>>(values<Str>(Str{nested(511)}))) == 1);
    CHECK(ticks(eval_node<GuardedFromJsonGraph<Counted>>(values<Str>(Str{nested(512)}))) == 0);
    CHECK(ticks(eval_node<GuardedFromJsonGraph<Outer>>(values<Str>(Str{"{\"k\": " + nested(510) + "}"}))) == 1);
    CHECK(ticks(eval_node<GuardedFromJsonGraph<Outer>>(values<Str>(Str{"{\"k\": " + nested(511) + "}"}))) == 0);
    // Closed levels are not counted.
    CHECK(ticks(eval_node<GuardedFromJsonGraph<Outer>>(
              values<Str>(Str{"{\"k\": " + nested(510) + ", \"l\": " + nested(510) + "}"}))) == 1);
}

TEST_CASE("json operators: an unset optional key and the text null round-trip as two keys")
{
    stdlib::register_standard_operators();
    const auto recorded = eval_node<FromJsonKeyedGraph>(
        values<Str>(Str{R"({"null": 1, "\"null\"": 2, "x": 3})"}, Str{R"({"null": null})"}));
    REQUIRE(recorded.size() == 2);
    CHECK(*recorded[0] == R"({"null": 1, "\"null\"": 2, "x": 3})");
    CHECK(*recorded[1] == R"({"null": null})");
}

namespace
{
    std::string held_text(const TSInputView &ts)
    {
        const auto listed = [](const char *brackets, const std::vector<std::string> &parts) {
            return fmt::format("{}{}{}", brackets[0], fmt::join(parts, ", "), brackets[1]);
        };
        std::vector<std::string> parts;
        return visit(
            ts,
            [&](TSWInputView window) {
                for (const ValueView value : window.values()) { parts.push_back(to_json_string(value)); }
                return listed("[]", parts);
            },
            [&](TSLInputView list) {
                for (std::size_t index = 0; index < list.size(); ++index) { parts.push_back(held_text(list.at(index))); }
                return listed("[]", parts);
            },
            [&](TSDInputView dict) {
                for (auto &&[key, child] : dict.items()) { parts.push_back(to_json_string(key) + ": " + held_text(child)); }
                std::ranges::sort(parts);
                return listed("{}", parts);
            },
            [&](TSBInputView bundle) {
                for (auto &&[key, child] : bundle.items()) { parts.push_back(std::string{key} + ": " + held_text(child)); }
                return listed("{}", parts);
            },
            [&](TSInputView) -> std::string { return ts.valid() ? to_json_string(ts.value()) : "-"; });
    }

    struct HeldTextNode
    {
        [[maybe_unused]] static constexpr auto name = "held_text_node";

        static void eval(In<"ts", TsVar<"S">> ts, Out<TS<Str>> out) { out.set(held_text(ts.base())); }
    };

    // The whole held value after each message that ticks, so a write that was
    // left behind without a tick shows in the next one.
    template <typename Out>
    struct GuardedHeldGraph
    {
        [[maybe_unused]] static constexpr auto name = "guarded_held_graph";

        static Port<TS<Str>> compose(Wiring &w, Port<TS<Str>> text)
        {
            return wire<HeldTextNode>(w, wire<GuardedFromJsonGraph<Out>>(w, text)).template as<TS<Str>>();
        }
    };
}  // namespace

TEST_CASE("json operators: a message a window refuses changes nothing")
{
    stdlib::register_standard_operators();
    using Window  = TSW<Int, 2, 1>;
    using Windows = TSL<Window, 2>;
    using ByKey   = TSD<Str, Window>;
    // The first window has room, the second does not.
    CHECK_OUTPUT(
        eval_node<GuardedHeldGraph<Windows>>(
            values<Str>(Str{"[[7], [1, 2, 3]]"}, Str{"[null, [2]]"}, Str{"[[1, 2, 3], [4]]"}, Str{"[[7], null]"})),
        values<Str>(none, Str{"[[], [2]]"}, none, Str{"[[7], [2]]"}));
    CHECK_OUTPUT(
        eval_node<GuardedHeldGraph<ByKey>>(
            values<Str>(Str{R"({"a": [1]})"}, Str{R"({"a": [5], "b": [1, 2, 3]})"}, Str{R"({"b": [9]})"})),
        values<Str>(Str{R"({"a": [1]})"}, none, Str{R"({"a": [1], "b": [9]})"}));

    using Fields = TSB<"tests.JsonGuardedWindows", Field<"n", TS<Int>>, Field<"w", Window>>;
    CHECK_OUTPUT(
        eval_node<GuardedHeldGraph<Fields>>(
            values<Str>(Str{R"({"n": 7, "w": [1, 2, 3]})"}, Str{R"({"w": [2]})"}, Str{R"({"n": 7, "w": [1, 2, 3]})"},
                        Str{R"({"w": 3})"})),
        values<Str>(none, Str{"{n: -, w: [2]}"}, none, Str{"{n: -, w: [2, 3]}"}));
    // The same below a dictionary, where the parent does not hold the field yet.
    using Keyed = TSD<Str, Fields>;
    CHECK_OUTPUT(
        eval_node<GuardedHeldGraph<Keyed>>(
            values<Str>(Str{R"({"a": {"n": 7}, "b": {"w": [1, 2, 3]}})"}, Str{R"({"b": {"n": 8}})"})),
        values<Str>(none, Str{R"({"b": {n: 8, w: []}})"}));

    // A recorded event names the samples it drops: this one drops one, and
    // only a window that holds one takes it. The good entry comes first.
    const auto event = [](const char *removed) {
        return fmt::format(R"({{"$hgraph.window": 1, "event": {{"removed": [], "modified": {{"a": )"
                           R"({{"cleared": false, "added": [5], "removed": [], "replacement": null}}, "b": )"
                           R"({{"cleared": false, "added": [6], "removed": [{}], "replacement": null}}}}}}}})",
                           removed);
    };
    const char *sample = R"({"value": 1, "time": "1970-01-01 00:00:00.000001"})";
    CHECK_OUTPUT(eval_node<GuardedHeldGraph<ByKey>>(
                     values<Str>(Str{event(sample)}, Str{R"({"b": [1]})"}, Str{event(sample)}, Str{event("")},
                                 Str{event("")})),
                 values<Str>(none, Str{R"({"b": [1]})"}, Str{R"({"a": [5], "b": [6]})"},
                             Str{R"({"a": [5, 5], "b": [6, 6]})"}, none));
}

TEST_CASE("json operators: a set or dictionary delta with a missing field changes nothing")
{
    stdlib::register_standard_operators();
    // An object for a list holds canonical deltas, which need every field.
    const auto refused = [](auto graph, const std::string &bad, const char *good, const char *held) {
        CAPTURE(bad);
        CHECK_OUTPUT(eval_node<typename decltype(graph)::type>(values<Str>(Str{bad}, Str{good})),
                     values<Str>(none, Str{held}));
    };
    const std::vector<std::string> sets{R"({"added": [8]})",   R"({"added": [8], "removed": null})",
                                        R"({"removed": [8]})", R"({"added": null, "removed": [8]})",
                                        R"({})",               R"({"added": null, "removed": null})"};
    const std::vector<std::string> dicts{R"({"modified": {"a": 8}})",  R"({"modified": {"a": 8}, "removed": null})",
                                         R"({"removed": ["a"]})",      R"({"modified": null, "removed": ["a"]})",
                                         R"({})",                      R"({"modified": null, "removed": null})"};
    const std::vector<std::string> lists{R"({{"0": {}}})", R"({{"modified": {{"0": {}}}}})"};

    using Sets        = TSL<TSL<TSS<Int>, 1>, 2>;
    using Dicts       = TSL<TSL<TSD<Str, TS<Int>>, 1>, 2>;
    using SetField    = TSB<"tests.JsonGuardedSets", Field<"n", TS<Int>>, Field<"xs", TSL<TSS<Int>, 1>>>;
    using DictField   = TSB<"tests.JsonGuardedDicts", Field<"n", TS<Int>>, Field<"xs", TSL<TSD<Str, TS<Int>>, 1>>>;
    using SetsByKey   = TSL<TSL<TSD<Str, TSS<Int>>, 1>, 2>;
    using Dynamic     = TSL<TSL<TSS<Int>>, 2>;
    for (const auto &list : lists)
    {
        for (const auto &set : sets)
        {
            const auto xs = fmt::format(fmt::runtime(list), set);
            refused(std::type_identity<GuardedHeldGraph<Sets>>{}, "[[[7]], " + xs + "]", "[null, [[9]]]", "[[-], [[9]]]");
            refused(std::type_identity<GuardedHeldGraph<SetField>>{}, R"({"n": 7, "xs": )" + xs + "}",
                    R"({"xs": [[9]]})", "{n: -, xs: [[9]]}");
            refused(std::type_identity<GuardedHeldGraph<Dynamic>>{}, "[[[7]], " + xs + "]", "[null, [[9]]]", "[[], [[9]]]");
            const auto keyed = fmt::format(fmt::runtime(list), R"({"modified": {"k": )" + set + R"(}, "removed": []})");
            refused(std::type_identity<GuardedHeldGraph<SetsByKey>>{}, R"([[{"a": [7]}], )" + keyed + "]",
                    R"([null, [{"b": [9]}]])", R"([[{}], [{"b": [9]}]])");
        }
        for (const auto &dict : dicts)
        {
            const auto xs = fmt::format(fmt::runtime(list), dict);
            refused(std::type_identity<GuardedHeldGraph<Dicts>>{}, R"([[{"a": 7}], )" + xs + "]",
                    R"([null, [{"b": 9}]])", R"([[{}], [{"b": 9}]])");
            refused(std::type_identity<GuardedHeldGraph<DictField>>{}, R"({"n": 7, "xs": )" + xs + "}",
                    R"({"xs": [{"b": 9}]})", R"({n: -, xs: [{"b": 9}]})");
        }
    }

    // What the output held before stays, and a complete delta is still taken.
    CHECK_OUTPUT(
        eval_node<GuardedHeldGraph<SetField>>(values<Str>(
            Str{R"({"n": 1})"}, Str{R"({"n": 7, "xs": {"modified": {"0": {"added": [9]}}}})"}, Str{R"({"xs": [[10]]})"},
            Str{R"({"n": 2, "xs": {"modified": {"0": {"added": [11], "removed": [10]}}}})"},
            Str{R"({"xs": [{"removed": [11]}]})"}, Str{R"({"xs": [{"added": [12]}]})"})),
        values<Str>(Str{"{n: 1, xs: [-]}"}, none, Str{"{n: 1, xs: [[10]]}"}, Str{"{n: 2, xs: [[11]]}"},
                    Str{"{n: 2, xs: [[]]}"}, Str{"{n: 2, xs: [[12]]}"}));
    CHECK_OUTPUT(
        eval_node<GuardedHeldGraph<DictField>>(values<Str>(
            Str{R"({"n": 1, "xs": [{"a": 1}]})"}, Str{R"({"n": 7, "xs": {"0": {"modified": {"a": 8}}}})"},
            Str{R"({"n": 2, "xs": {"0": {"modified": {"b": 3}, "removed": ["a"]}}})"})),
        values<Str>(Str{R"({n: 1, xs: [{"a": 1}]})"}, none, Str{R"({n: 2, xs: [{"b": 3}]})"}));
}

TEST_CASE("json operators: write a list length or clear one position")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<FromJsonDynamicListGraph>(
        values<Str>(R"([10, 20, 30])", R"({"removed": [1]})", R"({"size_modified": 1})", R"({"size_modified": 3})")),
        values<Value>(list_delta<TS<Int>>({{0,10},{1,20},{2,30}}, {}, 3),
                      list_delta<TS<Int>>({}, {1}), list_delta<TS<Int>>({}, {1,2}, 1), list_delta<TS<Int>>({}, {}, 3)));
    CHECK_OUTPUT(eval_node<FromJsonFixedListGraph>(values<Str>(R"({"1": 20})")),
                 values<Value>(list_delta<TS<Int>>({{1,20}})));
}

TEST_CASE("json operators: a short message cannot grow a list without a limit")
{
    stdlib::register_standard_operators();
    // Each of these is a few characters, and would have taken all the memory.
    using Fields = TSB<"tests.JsonGrownList", Field<"n", TS<Int>>, Field<"xs", TSL<TS<Int>>>>;
    for (const char *bad : {R"({"n": 7, "xs": {"size_modified": 4000000000000000000}})",
                            R"({"n": 7, "xs": {"modified": {"4000000000000000000": 1}}})",
                            R"({"n": 7, "xs": {"4000000000000000000": 1}})"})
    {
        CAPTURE(bad);
        CHECK_OUTPUT(eval_node<GuardedHeldGraph<Fields>>(values<Str>(Str{bad}, Str{R"({"xs": [1]})"})),
                     values<Str>(none, Str{"{n: -, xs: [1]}"}));
    }
}

TEST_CASE("json operators: the list size limit is for growth by a length or a position, at every depth")
{
    stdlib::register_standard_operators();
    struct Restore
    {
        ~Restore() { set_json_list_size_limit(json_list_size_default); }
    } restore;
    CHECK(json_list_size_limit() == 1'000'000);
    set_json_list_size_limit(3);

    using List   = TSL<TS<Int>>;
    using Fields = TSB<"tests.JsonLimitedList", Field<"n", TS<Int>>, Field<"xs", List>>;
    using ByKey  = TSD<Str, Fields>;
    const auto refused = [](auto graph, const char *bad, const char *good, const char *held) {
        CAPTURE(bad);
        CHECK_OUTPUT(eval_node<typename decltype(graph)::type>(values<Str>(Str{bad}, Str{good})),
                     values<Str>(none, Str{held}));
    };

    // Up to the limit is accepted, one more is not. What the list has already
    // is no growth, and an array is as long as its text.
    CHECK_OUTPUT(eval_node<GuardedHeldGraph<List>>(values<Str>(
                     Str{"[7]"}, Str{R"({"size_modified": 3})"}, Str{R"({"size_modified": 4})"}, Str{R"({"modified": {"2": 1}})"},
                     Str{R"({"modified": {"3": 1}})"}, Str{R"({"3": 1})"}, Str{"[1, 2, 3, 4, 5]"}, Str{R"({"4": 6})"},
                     Str{R"({"5": 7})"}, Str{R"({"size_modified": 6})"}, Str{R"({"size_modified": 4})"})),
                 values<Str>(Str{"[7]"}, Str{"[7, -, -]"}, none, Str{"[7, -, 1]"}, none, none, Str{"[1, 2, 3, 4, 5]"},
                             Str{"[1, 2, 3, 4, 6]"}, none, none, Str{"[1, 2, 3, 4]"}));

    // Below each kind of collection, in both of a list's forms.
    for (const char *xs : {R"({"size_modified": 4})", R"({"modified": {"3": 1}})", R"({"3": 1})"})
    {
        const std::string canonical = std::string_view{xs} == R"({"3": 1})" ? R"({"modified": {"3": 1}})" : xs;
        const auto        bundle    = fmt::format(R"({{"n": 7, "xs": {}}})", xs);
        refused(std::type_identity<GuardedHeldGraph<Fields>>{}, bundle.c_str(), R"({"xs": [1]})", "{n: -, xs: [1]}");
        refused(std::type_identity<GuardedHeldGraph<ByKey>>{}, fmt::format(R"({{"a": {{"n": 1}}, "b": {}}})", bundle).c_str(),
                R"({"c": {"n": 2}})", R"({"c": {n: 2, xs: []}})");
        refused(std::type_identity<GuardedHeldGraph<TSL<List>>>{}, fmt::format("[[1], {}]", xs).c_str(), "[[2]]", "[[2]]");
        refused(std::type_identity<GuardedHeldGraph<TSL<List>>>{}, fmt::format(R"({{"0": {}}})", canonical).c_str(), "[[2]]",
                "[[2]]");
        refused(std::type_identity<GuardedHeldGraph<TSL<ByKey, 1>>>{},
                fmt::format(R"({{"0": {{"removed": [], "modified": {{"a": {{"xs": {}}}}}}}}})", canonical).c_str(),
                R"([{"c": {"n": 2}}])", R"([{"c": {n: 2, xs: []}}])");
    }
    using Windows = TSL<TSW<Int, 2, 1>>;
    refused(std::type_identity<GuardedHeldGraph<Windows>>{}, R"({"3": 1})", "[[2]]", "[[2]]");
    refused(std::type_identity<GuardedHeldGraph<Windows>>{}, R"({"$hgraph.window": 1, "event": {"size_modified": 4}})",
            "[[2]]", "[[2]]");

    // A held list is looked up below each kind too. Once the same message has
    // changed it, its length no longer allows for more.
    CHECK_OUTPUT(eval_node<GuardedHeldGraph<ByKey>>(values<Str>(
                     Str{R"({"a": {"xs": [1, 2, 3, 4]}})"}, Str{R"({"a": {"xs": {"3": 5}}})"},
                     Str{R"({"a": null, "a": {"xs": {"3": 6}}})"}, Str{R"({"a": {"xs": [], "xs": {"3": 6}}})"},
                     Str{R"({"b": {"xs": {"3": 6}}})"}, Str{R"({"a": {"n": 1}})"})),
                 values<Str>(Str{R"({"a": {n: -, xs: [1, 2, 3, 4]}})"}, Str{R"({"a": {n: -, xs: [1, 2, 3, 5]}})"}, none,
                             none, none, Str{R"({"a": {n: 1, xs: [1, 2, 3, 5]}})"}));
    CHECK_OUTPUT(eval_node<GuardedHeldGraph<TSL<List>>>(values<Str>(
                     Str{"[[1, 2, 3, 4]]"}, Str{R"({"0": {"modified": {"3": 5}}})"}, Str{R"([{"3": 6}])"},
                     Str{R"([{"4": 6}])"})),
                 values<Str>(Str{"[[1, 2, 3, 4]]"}, Str{"[[1, 2, 3, 5]]"}, Str{"[[1, 2, 3, 6]]"}, none));

    // 0 removes the limit, and a delta made in a graph never had one.
    set_json_list_size_limit(0);
    CHECK_OUTPUT(eval_node<GuardedHeldGraph<List>>(values<Str>(Str{R"({"4": 1})"})), values<Str>(Str{"[-, -, -, -, 1]"}));
}

TEST_CASE("json operators: temporal parsing uses the shared native format registry")
{
    stdlib::register_standard_operators();
    register_json_datetime_format("%d/%m/%Y %H:%M:%S");
    CHECK_OUTPUT(
        eval_node<FromJsonDateTimeGraph>(values<Str>(
            Str{"\"2024-06-13T11:15:30+01:00\""},
            Str{"\"13/06/2024 10:15:30\""})),
        values<DateTime>(
            utc_instant(2024, 6, 13, 10, 15, 30),
            utc_instant(2024, 6, 13, 10, 15, 30)));
}

TEST_CASE("json operators: to_json -> from_json round-trips through a graph")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<JsonRoundTripGraph>(values<Float>(1.5, none, -0.25)),
                 values<Float>(1.5, none, -0.25));
}

TEST_CASE("dynamic json operators: decoded values support lazy path extraction")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<JsonDynamicLeafGraph>(
                     values<Str>(Str{"{\"nested\":{\"values\":[1,2,3,4]}}"},
                                 Str{"{\"nested\":{\"values\":[5,6]}}"})),
                 values<Int>(4, 6));
}

TEST_CASE("dynamic json operators: decoded values encode canonically")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<JsonDynamicEncodeGraph>(
                     values<Str>(Str{"{\"a\":1,\"b\":[true,null,\"x\"]}"})),
                 values<Str>(Str{"{\"a\": 1, \"b\": [true, null, \"x\"]}"}));
}

TEST_CASE("dynamic json operators: re-encoding escapes control characters")
{
    stdlib::register_standard_operators();
    // Regression: the dynamic encoder kept its own escaper which handled only
    // " \\ \n \t \r and emitted every other sub-0x20 byte RAW — invalid JSON
    // per RFC 8259, and unparseable on the way back. Both encoders now share
    // json_detail::append_escaped. Values AND keys go through it.
    CHECK_OUTPUT(eval_node<JsonDynamicEncodeGraph>(
                     values<Str>(Str{"{\"a\":\"x\\u0008y\"}"})),
                 values<Str>(Str{"{\"a\": \"x\\by\"}"}));
    CHECK_OUTPUT(eval_node<JsonDynamicEncodeGraph>(
                     values<Str>(Str{"{\"a\":\"x\\u000cy\"}"})),
                 values<Str>(Str{"{\"a\": \"x\\fy\"}"}));
    CHECK_OUTPUT(eval_node<JsonDynamicEncodeGraph>(
                     values<Str>(Str{"{\"a\":\"x\\u001fy\"}"})),
                 values<Str>(Str{"{\"a\": \"x\\u001fy\"}"}));
    CHECK_OUTPUT(eval_node<JsonDynamicEncodeGraph>(
                     values<Str>(Str{"{\"k\\u0009k\":1}"})),
                 values<Str>(Str{"{\"k\\tk\": 1}"}));
}

TEST_CASE("dynamic json operators: equality is semantic not raw string equality")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<JsonDynamicEqualityGraph>(
                     values<Str>(Str{"{\"a\":1,\"b\":[2,3]}"}),
                     values<Str>(Str{"{ \"b\" : [2, 3], \"a\" : 1 }"})),
                 values<Bool>(true));
}

TEST_CASE("dynamic json operators: combine serializes the value behind a reference")
{
    stdlib::register_standard_operators();
    // Without the deref rule the ref token reaches the encoder: natively that
    // raises "JSON tree: unsupported node content", while the same graph
    // through the Python bridge silently serialized "<ref>" (see
    // python/tests/ported/_operators/test_json.py). Same defect, and only one
    // of the two ends up looking like data - which is why both are covered.
    CHECK_OUTPUT(eval_node<CombineJsonReferenceGraph>(values<Bool>(true), values<Int>(8), values<Int>(-6)),
                 values<Str>(Str{"{\"v\": 8}"}));
    CHECK_OUTPUT(eval_node<CombineJsonReferenceGraph>(values<Bool>(false), values<Int>(8), values<Int>(-6)),
                 values<Str>(Str{"{\"v\": -6}"}));
}

TEST_CASE("dynamic json operators: positional combine builds an array")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(
        eval_node<CombineJsonArrayGraph>(values<Int>(1), values<Str>(Str{"text"})),
        values<Str>(Str{"[1, \"text\"]"}));
}

TEST_CASE("dynamic json operators: add concatenates lazy and eager arrays")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(
        eval_node<JsonArrayAddGraph>(
            values<Str>(Str{"[1, {\"a\": 2}]"}), values<Int>(3)),
        values<Str>(Str{"[1, {\"a\": 2}, 3]"}));
}

TEST_CASE("dynamic json operators: add rejects non-array operands")
{
    stdlib::register_standard_operators();

    SECTION("left operand")
    {
        REQUIRE_THROWS_WITH(
            eval_node<InvalidJsonArrayAddGraph>(
                values<Str>(Str{"{\"a\": 1}"}), values<Str>(Str{"[]"})),
            Catch::Matchers::ContainsSubstring(
                "JSON array concatenation requires array operands; left operand"));
    }

    SECTION("right operand")
    {
        REQUIRE_THROWS_WITH(
            eval_node<InvalidJsonArrayAddGraph>(
                values<Str>(Str{"[]"}), values<Str>(Str{"{\"a\": 1}"})),
            Catch::Matchers::ContainsSubstring(
                "JSON array concatenation requires array operands; right operand"));
    }
}

TEST_CASE("dynamic json operators: equality is independent of lazy or eager storage")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<JsonDynamicLazyEagerEqualityGraph>(
                     values<Str>(Str{"{\"target\":{\"answer\":41}}"},
                                 Str{"{\"target\":{\"answer\":42}}"})),
                 values<Bool>(true, false));
    CHECK_OUTPUT(eval_node<JsonDynamicLazyEagerInequalityGraph>(
                     values<Str>(Str{"{\"target\":{\"answer\":41}}"},
                                 Str{"{\"target\":{\"answer\":42}}"})),
                 values<Bool>(false, true));
    CHECK_OUTPUT(eval_node<JsonDynamicLazyEagerCompareGraph>(
                     values<Str>(Str{"{\"target\":{\"answer\":41}}"})),
                 values<stdlib::CmpResult>(stdlib::CmpResult::EQ));
}


TEST_CASE("recorded window JSON round-trips mixed, empty-clear and quiet departure ticks")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<WindowJsonRoundTrip>(values<Int>(7, none, none, 8),
                                                values<Bool>(none, none, none, none, none, none, none, true)),
                 values<Value>(window_delta<Int>(7), none, none, window_delta<Int>(8, {{7, MIN_ST}}),
                               none, none, window_delta<Int>(std::nullopt, {{8, MIN_ST + 3 * MIN_TD}}),
                               window_delta<Int>(std::nullopt, {}, true)));
}

TEST_CASE("legacy scalar window JSON only publishes at recorded times")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<ReadWindowJson>(values<Str>("7", none, none, none, none, "8")),
                 values<Value>(window_delta<Int>(7), none, none, none, none, window_delta<Int>(8, {{7, MIN_ST}})));
}

TEST_CASE("window JSON checks the recording version before decoding the event")
{
    stdlib::register_standard_operators();
    REQUIRE_THROWS_WITH(eval_node<ReadWindowJson>(values<Str>(
                            R"({"event":"future encoding","$hgraph.window":2})")),
                        Catch::Matchers::ContainsSubstring("unsupported window recording version"));
}

TEST_CASE("window JSON preserves a user bundle field with the recording marker name")
{
    stdlib::register_standard_operators();
    // The historical writer emitted a held array for this child. The numeric
    // sibling was a user field and survives conversion to a versioned record.
    const auto rows = eval_node<WindowBundleJsonRoundTrip>(
        values<Str>(R"({"$hgraph.window":9,"prices":[4,4]})"));
    REQUIRE(rows.size() == 1);
    REQUIRE(rows[0].has_value());
    CHECK(rows[0]->find(R"("$hgraph.window$": 1)") != Str::npos);
    CHECK(rows[0]->find(R"("$hgraph.window": 9)") != Str::npos);
    CHECK(rows[0]->find(R"("replacement": [{"value": 4)") != Str::npos);
}

TEST_CASE("historical fixed-list JSON replays indexed scalar window arrivals")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<ReadWindowPositions>(values<Str>(
                     R"({"removed":[],"modified":{"0":7,"1":7}})", none, none, none,
                     R"({"0":8})")),
                 values<Value>(list_delta<RecordedWindow>({{0, window_delta<Int>(7)}, {1, window_delta<Int>(7)}}),
                               none, none, none,
                               list_delta<RecordedWindow>({{0, window_delta<Int>(8, {{7, MIN_ST}})}})));
}

TEMPLATE_TEST_CASE_SIG("json operators: a dictionary reads the object keys it writes", "", ((bool Delta), Delta), false, true)
{
    stdlib::register_standard_operators();
    const auto check = [](auto key, std::string_view json) {
        CAPTURE(json);
        using Graph = DictJsonRoundTripGraph<decltype(key), Delta>;
        CHECK_OUTPUT(eval_node<Graph>(values<Str>(Str{json})), values<Str>(Str{json}));
    };
    check(Str{}, R"({"a\"b\\c": 5})");
    check(Int{}, R"({"42": 5})");
    check(Date{}, R"({"2024-06-13": 5})");
    check(DateTime{}, R"({"2024-06-13T10:15:30.000042Z": 5})");
    check(Time{}, R"({"10:15:30": 5})");
    check(TimeDelta{}, R"({"15000042us": 5})");
    // A key whose own form is an object holds quotes, which must be escaped.
    check(Period{}, R"({"{\"months\": 1, \"days\": 2}": 5})");
}

TEST_CASE("json operators: json_decode reads the NaN and infinity words json_encode writes")
{
    stdlib::register_standard_operators();
    const auto same = [](std::string_view text) {
        CAPTURE(text);
        CHECK_OUTPUT(eval_node<JsonDynamicEncodeGraph>(values<Str>(Str{text})), values<Str>(Str{text}));
    };
    same("NaN");
    same("Infinity");
    same("-Infinity");
    // A null keeps its own meaning beside a word, on either side of it.
    same(R"([null, NaN, null, [Infinity, null], {"a": null, "b": -Infinity, "c": null}, 1, true])");
    // The words inside strings and keys are text.
    same(R"({"NaN": "NaN", "a\\\"": "\"Infinity, null", "null": NaN})");
    same(R"(["NaN", "-Infinity", null])");

    for (const std::string_view text : {"nan", "[inf]", "[-inf]", "[-NaN]", "[+Infinity]", "[--Infinity]", "[NaNx]",
                                        "[NaN1]", "[1NaN]", "[NaNnull]", "[NaN NaN]", "{NaN: 1}", "NaN NaN", "[NaN",
                                        "[NaN, \"open", "[NaN, \"open\\"})
    {
        CAPTURE(text);
        CHECK_THROWS(eval_node<JsonDynamicEncodeGraph>(values<Str>(Str{text})));
    }
}

TEST_CASE("json operators: an item is a member by name and an element by position (hgraph#2365)")
{
    stdlib::register_standard_operators();
    const auto by_name = [](const char *text, const char *key) {
        return eval_node<JsonItemGraph<Str>>(values<Str>(Str{text}), Str{key});
    };
    const auto by_index = [](const char *text, Int index) {
        return eval_node<JsonItemGraph<Int>>(values<Str>(Str{text}), index);
    };
    const auto nothing = values<Str>(none);
    CHECK_OUTPUT(by_name(R"({"0": 5})", "0"), values<Str>(Str{"5"}));
    CHECK_OUTPUT(by_index("[7]", 0), values<Str>(Str{"7"}));
    CHECK_OUTPUT(by_index(R"({"0": 5})", 0), nothing);
    CHECK_OUTPUT(by_index(R"({"0": 5})", -1), nothing);
    CHECK_OUTPUT(by_name("[7]", "0"), nothing);
    CHECK_OUTPUT(by_name("7", "0"), nothing);
    CHECK_OUTPUT(by_index("7", 0), nothing);
    // A key keeps the characters that a JSON Pointer reserves.
    CHECK_OUTPUT(by_name(R"({"a/b~c": 1})", "a/b~c"), values<Str>(Str{"1"}));
}

TEST_CASE("dynamic json operators: objects are equal whatever the order of their keys (hgraph#2365)")
{
    stdlib::register_standard_operators();
    const auto equal = [](const char *lhs, const char *rhs) {
        const auto out = eval_node<JsonDynamicEqualityGraph>(values<Str>(Str{lhs}), values<Str>(Str{rhs}));
        REQUIRE(out.size() == 1);
        REQUIRE(out[0].has_value());
        return *out[0];
    };
    CHECK(equal(R"({"a": 1, "b": {"c": 2, "d": 3}, "e": 4})", R"({"e": 4, "b": {"d": 3, "c": 2}, "a": 1})"));
    CHECK(equal(R"({"a": 1, "b": 2, "c": 3})", R"({"a": 1, "c": 3, "b": 2})"));
    CHECK_FALSE(equal(R"({"a": 1, "b": 2, "c": 3})", R"({"a": 1, "c": 3, "b": 4})"));
    CHECK_FALSE(equal(R"({"a": 1, "b": 2})", R"({"a": 1, "c": 2})"));
    CHECK_FALSE(equal(R"({"a": 1, "b": 2})", R"({"a": 1})"));
    // Members after the last one of the other object, on either side (hgraph#2626).
    CHECK_FALSE(equal(R"({"a": 1})", R"({"a": 1, "b": 2})"));
    CHECK_FALSE(equal(R"({})", R"({"a": 1})"));
    CHECK_FALSE(equal(R"({"a": 1})", R"({})"));
    CHECK_FALSE(equal(R"({"a": {"b": 1}})", R"({"a": {"b": 1, "c": 2}})"));
    CHECK_FALSE(equal(R"([{}])", R"([{"a": 1}])"));
    CHECK(equal(R"({})", R"({})"));
    CHECK_FALSE(equal(R"({"a": 1, "b": {"c": 2, "d": 3}})", R"({"b": {"d": 3, "c": 9}, "a": 1})"));
    // The last of two equal keys counts, as it does in the object's tree.
    CHECK(equal(R"({"a": 1, "a": 2})", R"({"a": 1, "a": 2})"));
    CHECK(equal(R"({"a": 1, "b": 3, "a": 2})", R"({"b": 3, "a": 7, "a": 2})"));
    CHECK(equal(R"({"a": 2})", R"({"a": 2, "a": 2})"));
    CHECK(equal(R"({"a": 2, "a": 2})", R"({"a": 2})"));
    CHECK_FALSE(equal(R"({"a": 2})", R"({"a": 2, "a": 3})"));
    CHECK_FALSE(equal(R"({"a": 1, "a": 1})", R"({"b": 1, "a": 1})"));
    CHECK_FALSE(equal(R"({"b": 1, "a": 1})", R"({"a": 1, "a": 1})"));
}

TEST_CASE("dynamic json operators: arrays of different lengths differ in both orders (hgraph#2626)")
{
    stdlib::register_standard_operators();
    const auto differ = [](const char *shorter, const char *longer) {
        // The lazy documents, then the trees they materialise to, then one of each.
        const auto a = stdlib::json_tree::JsonValue::decode(shorter);
        const auto b = stdlib::json_tree::JsonValue::decode(longer);
        INFO(shorter << " and " << longer);
        const auto unequal = values<Bool>(false);
        CHECK_OUTPUT(eval_node<JsonDynamicEqualityGraph>(values<Str>(Str{shorter}), values<Str>(Str{longer})), unequal);
        CHECK_OUTPUT(eval_node<JsonDynamicEqualityGraph>(values<Str>(Str{longer}), values<Str>(Str{shorter})), unequal);
        CHECK_OUTPUT(eval_node<JsonDynamicEqualityGraph>(values<Str>(Str{longer}), values<Str>(Str{longer})),
                     values<Bool>(true));
        const Value a_tree = materialized_json(a), b_tree = materialized_json(b);
        CHECK_FALSE(stdlib::json_tree::equals(a_tree.view(), b_tree.view()));
        CHECK_FALSE(stdlib::json_tree::equals(b_tree.view(), a_tree.view()));
        CHECK_FALSE(stdlib::json_tree::equals(a.view(), b_tree.view()));
        CHECK_FALSE(stdlib::json_tree::equals(b_tree.view(), a.view()));
        CHECK_FALSE(stdlib::json_tree::equals(b.view(), a_tree.view()));
        CHECK_FALSE(stdlib::json_tree::equals(a_tree.view(), b.view()));
        CHECK(stdlib::json_tree::equals(b.view(), b_tree.view()));
    };
    differ("[1]", "[1, 2]");
    differ("[]", "[1]");
    differ("[]", "[null]");
    differ("[[1]]", "[[1, 2]]");
    differ(R"({"a": [1]})", R"({"a": [1, 2]})");
    differ(R"({"a": 1})", R"({"a": 1, "b": 2})");
    differ("{}", R"({"a": 1})");
}

TEST_CASE("dynamic json operators: an unset part of a value is the null node (hgraph#2365)")
{
    using Pair = Tuple<Int, Str>;
    BundleBuilder pair{ValuePlanFactory::instance().type_for(scalar_descriptor<Pair>::value_meta())};
    pair.set(0, Value{Int{1}});
    const Value half = pair.build();
    REQUIRE_FALSE(half.as_tuple().element_valid(1));
    std::string text;
    stdlib::json_tree::encode(stdlib::json_tree::to_node(half.view()).view(), text);
    CHECK(text == "[1, null]");
}

TEST_CASE("json operators: an empty message makes a bundle valid once (hgraph#2501)")
{
    stdlib::register_standard_operators();
    using Quote = TSB<"tests.JsonEmptyQuote", Field<"bid", TS<Int>>>;
    const auto ticks = [](const auto &recorded) {
        std::vector<bool> out;
        for (const auto &tick : recorded) { out.push_back(tick.has_value()); }
        return out;
    };
    const auto messages = values<Str>(Str{R"({"a": {}})"}, Str{R"({"a": {}})"}, Str{R"({"a": {"bid": 1}})"},
                                      Str{R"({"a": {}})"}, Str{R"({"b": {"other": 1}})"});
    CHECK_OUTPUT(eval_node<JsonValidQuotesGraph>(messages), values<Int>(1, none, 1, none, 2));
    CHECK(ticks(eval_node<GuardedFromJsonGraph<Quote>>(values<Str>(Str{"{}"}, Str{"{}"}, Str{R"({"bid": 1})"}))) ==
          std::vector<bool>{true, false, true});
}
