// Phase 3: real lib/std operator families. One name
// collects several per-type implementations; the most specific is selected at wiring.
//
// These exercise the "operator signature is a suggestion" principle: the operators
// declare independent type variables for lhs / rhs / result, so a single name covers
// homogeneous (int + int), mixed (int + float -> float), heterogeneous
// (datetime + timedelta -> datetime), and result-differs cases (div int / int -> float;
// datetime - datetime -> timedelta).
//
// Operators are evaluated through the type-erased ``eval_node<Op>`` harness: the output
// schema is the one operator dispatch resolves at wiring time, so results come back as
// per-cycle ``Value`` deltas. The expected sequence is written with the same
// ``values<T>(...)`` helper used for the inputs; ``CHECK_OUTPUT`` boxes it and compares
// with ``Value`` equality.

#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/std/operators/impl/arithmetic_impl.h>
#include <hgraph/lib/std/operators/impl/collection_impl.h>
#include <hgraph/lib/std/operators/impl/conversion_impl.h>
#include <hgraph/lib/std/operators/impl/stream_impl.h>
#include <hgraph/lib/std/operators/impl/string_impl.h>
#include <hgraph/lib/std/standard_types.h>
#include <hgraph/lib/std/value_util.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/lib/testing/record_replay.h>
#include <hgraph/runtime/runtime.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/operator_dispatch.h>
#include <hgraph/types/static_node.h>
#include <hgraph/types/subgraph_wiring.h>
#include <hgraph/types/value/value_builder.h>
#include <hgraph/util/date_time.h>

#include <arrow/api.h>

#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <array>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <limits>
#include <numbers>
#include <optional>
#include <stdexcept>
#include <fmt/format.h>
#include <fmt/ranges.h>

#include <string>
#include <vector>

namespace polymorphic_emit_repro
{
    struct Event
    {};
}

namespace polymorphic_tsb_conversion_repro
{
    struct Explain
    {};
    struct ExplainLeaf
    {};
    using Price = hgraph::Bundle<
        "PolymorphicTsbConversionPrice",
        hgraph::Field<"value", hgraph::Float>,
        hgraph::Field<"explain", Explain>>;
}

namespace hgraph
{
    template <>
    struct scalar_descriptor<polymorphic_emit_repro::Event>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept { return true; }
        [[nodiscard]] static const ValueTypeMetaData *value_meta()
        {
            auto &registry = TypeRegistry::instance();
            return registry.bundle(
                "tests.emit", "Event", {{"event_id", registry.value_type("str")}}, {}, true);
        }
    };

    template <>
    struct scalar_descriptor<polymorphic_tsb_conversion_repro::Explain>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept { return true; }
        [[nodiscard]] static const ValueTypeMetaData *value_meta()
        {
            auto &registry = TypeRegistry::instance();
            return registry.bundle(
                "tests.tsb_conversion", "Explain",
                {{"symbol", registry.value_type("str")}}, {}, true);
        }
    };

    template <>
    struct scalar_descriptor<polymorphic_tsb_conversion_repro::ExplainLeaf>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept { return true; }
        [[nodiscard]] static const ValueTypeMetaData *value_meta()
        {
            auto &registry = TypeRegistry::instance();
            return registry.bundle(
                "tests.tsb_conversion", "ExplainLeaf",
                {{"symbol", registry.value_type("str")},
                 {"detail", registry.value_type("str")}},
                {scalar_descriptor<polymorphic_tsb_conversion_repro::Explain>::value_meta()});
        }
    };
}

namespace unset_polymorphic_emit_repro
{
    // A second hierarchy whose Event carries a POLYMORPHIC field. The
    // emit_repro Event above has only scalar fields, so its realization
    // survives a mislabelled round trip; a polymorphic field does not.
    struct Event
    {};
}

namespace hgraph
{
    template <>
    struct scalar_descriptor<unset_polymorphic_emit_repro::Event>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept { return true; }
        [[nodiscard]] static const ValueTypeMetaData *value_meta()
        {
            auto &registry = TypeRegistry::instance();
            // Detail is an EMPTY abstract base; FilledDetail is what makes it
            // polymorphic at all.
            const auto *detail = registry.bundle("tests.emit_unset", "Detail", {}, {}, true);
            registry.bundle(
                "tests.emit_unset", "FilledDetail",
                {{"amount", registry.value_type("int")}}, {detail});
            return registry.bundle(
                "tests.emit_unset", "Event",
                {{"value", registry.value_type("int")}, {"detail", detail}}, {}, true);
        }
    };
}

namespace hgraph::testing
{
    template <>
    struct ts_harness<TS<Set<Int>>> : bundle_ts_harness<TS<Set<Int>>>
    {
    };

    template <>
    struct ts_harness<TS<polymorphic_emit_repro::Event>>
        : bundle_ts_harness<TS<polymorphic_emit_repro::Event>>
    {
    };

    template <>
    struct ts_harness<TS<polymorphic_tsb_conversion_repro::ExplainLeaf>>
        : bundle_ts_harness<TS<polymorphic_tsb_conversion_repro::ExplainLeaf>>
    {
    };

    template <>
    struct ts_harness<TS<Map<Int, Int>>> : bundle_ts_harness<TS<Map<Int, Int>>>
    {};

    template <>
    struct ts_harness<TS<Map<Str, polymorphic_emit_repro::Event>>>
        : bundle_ts_harness<TS<Map<Str, polymorphic_emit_repro::Event>>>
    {
    };

    template <>
    struct ts_harness<TS<Set<polymorphic_emit_repro::Event>>>
        : bundle_ts_harness<TS<Set<polymorphic_emit_repro::Event>>>
    {
    };

    template <>
    struct ts_harness<TS<unset_polymorphic_emit_repro::Event>>
        : bundle_ts_harness<TS<unset_polymorphic_emit_repro::Event>>
    {
    };

    template <>
    struct ts_harness<TS<Map<Str, unset_polymorphic_emit_repro::Event>>>
        : bundle_ts_harness<TS<Map<Str, unset_polymorphic_emit_repro::Event>>>
    {
    };

    template <>
    struct ts_harness<TS<Set<unset_polymorphic_emit_repro::Event>>>
        : bundle_ts_harness<TS<Set<unset_polymorphic_emit_repro::Event>>>
    {
    };
}

// A set member that counts how often it is read: every lookup hashes it, and
// every key kept for later is a copy.
struct CountedMember
{
    static inline std::size_t reads{0};

    std::int64_t value{0};

    CountedMember() = default;
    explicit CountedMember(std::int64_t v) noexcept : value(v) {}
    CountedMember(const CountedMember &other) noexcept : value(other.value) { ++reads; }
    CountedMember(CountedMember &&) noexcept            = default;
    CountedMember &operator=(CountedMember &&) noexcept = default;
    CountedMember &operator=(const CountedMember &other) noexcept
    {
        value = other.value;
        ++reads;
        return *this;
    }

    bool operator==(const CountedMember &) const = default;
    auto operator<=>(const CountedMember &) const = default;
};

template <>
struct std::hash<CountedMember>
{
    std::size_t operator()(const CountedMember &member) const noexcept
    {
        ++CountedMember::reads;
        return std::hash<std::int64_t>{}(member.value);
    }
};

namespace hgraph::static_schema_detail
{
    template <>
    struct scalar_name<CountedMember>
    {
        static constexpr std::string_view value{"tests.CountedMember"};
    };
}  // namespace hgraph::static_schema_detail

namespace
{
    using namespace hgraph;
    using namespace hgraph::testing;
    using namespace std::chrono;

    [[nodiscard]] DateTime dt(std::int64_t micros) { return DateTime{microseconds{micros}}; }
    [[nodiscard]] Date ymd(int y, unsigned m, unsigned d)
    {
        return Date{year{y} / month{m} / day{d}};
    }

    [[nodiscard]] Value int_tuple(std::initializer_list<Int> values)
    {
        const auto *meta = scalar_descriptor<HomogeneousTuple<Int>>::value_meta();
        const auto binding = ValuePlanFactory::instance().type_for(scalar_descriptor<Int>::value_meta());
        ListBuilder builder{binding};
        for (Int value : values) { builder.push_back(value); }
        ListStorage storage = builder.build_storage();
        return Value{compact_list_type(binding, *meta), &storage};
    }

    using RenderPair =
        Bundle<"tests.render::RenderPair", Field<"a", Int>, Field<"b", Str>>;
    using RenderPairTSB = TSBFromScalar<RenderPair>;

    [[nodiscard]] Value render_pair_value(Int a, Str b)
    {
        BundleBuilder builder{
            ValuePlanFactory::instance().type_for(
                scalar_descriptor<RenderPair>::value_meta())};
        builder.set("a", Value{a});
        builder.set("b", Value{std::move(b)});
        return builder.build();
    }

    [[nodiscard]] Value nullable_int_tuple(const std::vector<std::optional<Int>> &values)
    {
        const auto *meta = scalar_descriptor<HomogeneousTuple<Int>>::value_meta();
        const auto binding = ValuePlanFactory::instance().type_for(scalar_descriptor<Int>::value_meta());
        ListBuilder builder{binding};
        for (const auto value : values)
        {
            if (value.has_value()) { builder.push_back(*value); }
            else { builder.push_back_unset(); }
        }
        ListStorage storage = builder.build_storage();
        return Value{compact_list_type(binding, *meta), &storage};
    }

    [[nodiscard]] Value int_set(std::initializer_list<Int> values)
    {
        const auto binding =
            ValuePlanFactory::instance().type_for(scalar_descriptor<Int>::value_meta());
        SetBuilder builder{binding};
        for (Int value : values) { builder.insert(value); }
        return builder.build();
    }

    [[nodiscard]] Value int_map(std::initializer_list<std::pair<Int, Int>> values)
    {
        const auto binding =
            ValuePlanFactory::instance().type_for(scalar_descriptor<Int>::value_meta());
        MapBuilder builder{binding, binding};
        for (const auto &[key, value] : values) { builder.set_item(key, value); }
        return builder.build();
    }

    [[nodiscard]] Series int_series(std::initializer_list<std::optional<Int>> values)
    {
        arrow::Int64Builder builder;
        for (const auto value : values)
        {
            const arrow::Status status = value.has_value() ? builder.Append(*value) : builder.AppendNull();
            if (!status.ok()) { throw std::runtime_error(status.ToString()); }
        }
        std::shared_ptr<arrow::Array> array;
        const auto status = builder.Finish(&array);
        if (!status.ok()) { throw std::runtime_error(status.ToString()); }
        return Series{std::move(array)};
    }

    [[nodiscard]] Series float_series(std::initializer_list<std::optional<Float>> values)
    {
        arrow::DoubleBuilder builder;
        for (const auto value : values)
        {
            const arrow::Status status = value.has_value() ? builder.Append(*value) : builder.AppendNull();
            if (!status.ok()) { throw std::runtime_error(status.ToString()); }
        }
        std::shared_ptr<arrow::Array> array;
        const auto status = builder.Finish(&array);
        if (!status.ok()) { throw std::runtime_error(status.ToString()); }
        return Series{std::move(array)};
    }

    [[nodiscard]] Series datetime_series(std::initializer_list<std::optional<DateTime>> values)
    {
        arrow::TimestampBuilder builder{
            arrow::timestamp(arrow::TimeUnit::MICRO), arrow::default_memory_pool()};
        for (const auto value : values)
        {
            const arrow::Status status = value.has_value()
                                             ? builder.Append(value->time_since_epoch().count())
                                             : builder.AppendNull();
            if (!status.ok()) { throw std::runtime_error(status.ToString()); }
        }
        std::shared_ptr<arrow::Array> array;
        const auto status = builder.Finish(&array);
        if (!status.ok()) { throw std::runtime_error(status.ToString()); }
        return Series{std::move(array)};
    }

    void check_series_output(const std::vector<std::optional<Series>> &actual,
                             const std::vector<std::optional<Series>> &expected)
    {
        REQUIRE(actual.size() == expected.size());
        for (std::size_t index = 0; index < actual.size(); ++index)
        {
            INFO("series output index " << index);
            REQUIRE(actual[index].has_value() == expected[index].has_value());
            if (actual[index].has_value())
            {
                REQUIRE(actual[index]->array != nullptr);
                REQUIRE(expected[index]->array != nullptr);
                CHECK(actual[index]->array->Equals(expected[index]->array));
            }
        }
    }

    [[nodiscard]] WiringArg scalar_arg(Value value)
    {
        WiringArg arg;
        arg.kind         = WiringArg::Kind::Scalar;
        arg.scalar_value = std::move(value);
        arg.scalar_meta  = arg.scalar_value.schema();
        return arg;
    }

    template <typename GraphT, typename Out>
    [[nodiscard]] std::vector<std::optional<Out>>
    eval_runtime_schema_graph(const TSValueTypeMetaData *input_schema,
                              const std::vector<std::optional<Value>> &input)
    {
        Wiring w;
        std::array<WiringArg, 1> replay_args{scalar_arg(Value{Str{"eval_node::in"}})};
        OperatorWireResult replay =
            wire_operator(w, "replay", std::span<const WiringArg>{replay_args}, true, input_schema);
        if (!replay.has_output) { throw std::logic_error("runtime-schema replay did not produce an output"); }

        Port<TS<Out>> out = GraphT::compose(w, replay.output);
        wire<stdlib::dense_record_impl>(w, out, std::string{"eval_node::out"});

        GraphBuilder gb = std::move(w).finish();
        set_replay_deltas(gb.global_state(), "eval_node::in", input);

        GraphExecutorBuilder eb;
        eb.graph_builder(std::move(gb)).start_time(MIN_ST).end_time(MAX_ET);
        GraphExecutorValue executor = eb.make_executor();
        auto               view     = executor.view();
        view.run();

        auto recorded = get_recorded_values<Out>(view.graph().global_state(), "eval_node::out");
        if (recorded.size() < input.size()) { recorded.resize(input.size()); }
        return recorded;
    }

    struct SeriesToTupleGraph
    {
        static constexpr auto name = "series_to_tuple_graph";

        static Port<TS<HomogeneousTuple<Int>>> compose(Wiring &w, Port<TS<SeriesOf<Int>>> ts)
        {
            return wire<stdlib::convert, TS<HomogeneousTuple<Int>>>(w, ts);
        }
    };

    struct FixedToVariadicTupleGraph
    {
        static constexpr auto name = "fixed_to_variadic_tuple_graph";

        static Port<TS<HomogeneousTuple<Int>>> compose(
            Wiring &w, Port<TS<Tuple<Int, Int>>> ts)
        {
            return wire<stdlib::convert, TS<HomogeneousTuple<Int>>>(w, ts);
        }
    };

    struct TupleToFixedEmptyTslGraph
    {
        static constexpr auto name = "tuple_to_fixed_empty_tsl_graph";

        static Port<TSL<TS<Int>, 0>> compose(Wiring &w, Port<TS<HomogeneousTuple<Int>>> ts)
        {
            return wire<stdlib::convert, TSL<TS<Int>, 0>>(w, ts);
        }
    };

    struct SetToVariadicTupleGraph
    {
        static constexpr auto name = "set_to_variadic_tuple_graph";

        static Port<TS<HomogeneousTuple<Int>>> compose(Wiring &w, Port<TS<Set<Int>>> ts)
        {
            return wire<stdlib::convert, TS<HomogeneousTuple<Int>>>(w, ts);
        }
    };

    using PolymorphicEvent = polymorphic_emit_repro::Event;

    using PolymorphicExplain = polymorphic_tsb_conversion_repro::Explain;
    using PolymorphicExplainLeaf = polymorphic_tsb_conversion_repro::ExplainLeaf;
    using PolymorphicPrice = polymorphic_tsb_conversion_repro::Price;
    using PolymorphicPriceTsb =
        NominalTSB<PolymorphicPrice,
                   Field<"value", TS<Float>>,
                   Field<"explain", TS<PolymorphicExplain>>>;

    struct PolymorphicTsbToCompoundScalarGraph
    {
        static Port<TS<PolymorphicPrice>> compose(
            Wiring &w, Port<TS<Float>> value,
            Port<TS<PolymorphicExplainLeaf>> explain)
        {
            auto price = stdlib::to_tsb<PolymorphicPriceTsb>(w, value, explain);
            return wire<stdlib::convert, TS<PolymorphicPrice>>(w, price);
        }
    };

    using PolymorphicEventDict = TSD<Str, TS<PolymorphicEvent>>;
    using PolymorphicEventKeyValue =
        UnNamedTSB<Field<"key", TS<Str>>, Field<"value", TS<PolymorphicEvent>>>;
    using PolymorphicEventTuple = TS<HomogeneousTuple<PolymorphicEvent>>;
    using PolymorphicEventMap = TS<Map<Str, PolymorphicEvent>>;
    using PolymorphicEventSet = TS<Set<PolymorphicEvent>>;
    using PolymorphicEventWindow =
        TSB<"WindowResult[tests.emit::Event]",
            Field<"buffer", PolymorphicEventTuple>,
            Field<"index", TS<HomogeneousTuple<DateTime>>>>;

    struct PolymorphicEventDictEmitGraph
    {
        static constexpr auto name = "polymorphic_event_dict_emit_graph";

        static Port<PolymorphicEventKeyValue> compose(
            Wiring &w, Port<PolymorphicEventDict> events)
        {
            return wire<stdlib::emit>(w, events)
                .as<PolymorphicEventKeyValue>();
        }
    };

    struct TypedTssEmitGraph
    {
        static constexpr auto name = "typed_tss_emit_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TSS<Int>> values)
        {
            return wire<stdlib::emit, TS<Int>>(w, values);
        }
    };

    using UnsetPolymorphicEvent = unset_polymorphic_emit_repro::Event;
    using UnsetPolymorphicEventDict = TSD<Str, TS<UnsetPolymorphicEvent>>;
    using UnsetPolymorphicEventKeyValue =
        UnNamedTSB<Field<"key", TS<Str>>,
                   Field<"value", TS<UnsetPolymorphicEvent>>>;

    struct UnsetPolymorphicEventDictEmitGraph
    {
        static constexpr auto name = "unset_polymorphic_event_dict_emit_graph";

        static Port<UnsetPolymorphicEventKeyValue> compose(
            Wiring &w, Port<UnsetPolymorphicEventDict> events)
        {
            return wire<stdlib::emit>(w, events)
                .as<UnsetPolymorphicEventKeyValue>();
        }
    };

    struct PolymorphicEventSingletonTupleGraph
    {
        static Port<PolymorphicEventTuple> compose(
            Wiring &w, Port<TS<PolymorphicEvent>> event)
        {
            return wire<stdlib::convert, PolymorphicEventTuple>(w, event);
        }
    };

    struct PolymorphicEventTupleAddGraph
    {
        static Port<PolymorphicEventTuple> compose(
            Wiring &w, Port<PolymorphicEventTuple> lhs,
            Port<PolymorphicEventTuple> rhs)
        {
            return wire<stdlib::add_>(w, lhs, rhs)
                .as<PolymorphicEventTuple>();
        }
    };

    struct PolymorphicEventSingletonSetGraph
    {
        static Port<PolymorphicEventSet> compose(
            Wiring &w, Port<TS<PolymorphicEvent>> event)
        {
            return wire<stdlib::convert, PolymorphicEventSet>(w, event);
        }
    };

    struct PolymorphicEventMapGraph
    {
        static Port<PolymorphicEventMap> compose(
            Wiring &w, Port<TS<Str>> key,
            Port<TS<PolymorphicEvent>> event)
        {
            return wire<stdlib::convert, PolymorphicEventMap>(w, key, event);
        }
    };

    struct PolymorphicEventMapValuesGraph
    {
        static Port<PolymorphicEventTuple> compose(
            Wiring &w, Port<PolymorphicEventMap> events)
        {
            return wire<stdlib::values_>(w, events)
                .as<PolymorphicEventTuple>();
        }
    };

    struct PolymorphicEventCollectMapGraph
    {
        static Port<PolymorphicEventMap> compose(
            Wiring &w, Port<TS<Str>> key,
            Port<TS<PolymorphicEvent>> event)
        {
            return wire<stdlib::collect, PolymorphicEventMap>(w, key, event);
        }
    };

    struct PolymorphicEventBatchGraph
    {
        static Port<PolymorphicEventTuple> compose(
            Wiring &w, Port<TS<Bool>> condition,
            Port<TS<PolymorphicEvent>> event)
        {
            return wire<stdlib::batch, PolymorphicEventTuple>(
                w, condition, event, MIN_TD, Int{16});
        }
    };

    struct PolymorphicEventWindowGraph
    {
        static Port<PolymorphicEventWindow> compose(
            Wiring &w, Port<TS<PolymorphicEvent>> event)
        {
            return wire<stdlib::window, PolymorphicEventWindow>(
                w, event, Int{2});
        }
    };

    struct PolymorphicEventTupleFromJsonGraph
    {
        static Port<PolymorphicEventTuple> compose(
            Wiring &w, Port<TS<Str>> value)
        {
            return wire<stdlib::from_json, PolymorphicEventTuple>(w, value);
        }
    };

    struct SeriesAddGraph
    {
        static constexpr auto name = "series_add_graph";
        static Port<TS<SeriesOf<Int>>> compose(Wiring &w, Port<TS<SeriesOf<Int>>> lhs,
                                               Port<TS<SeriesOf<Int>>> rhs)
        {
            return wire<stdlib::add_>(w, lhs, rhs).as<TS<SeriesOf<Int>>>();
        }
    };

    struct SeriesMixedAddGraph
    {
        static constexpr auto name = "series_mixed_add_graph";
        static Port<TS<SeriesOf<Float>>> compose(Wiring &w, Port<TS<SeriesOf<Int>>> lhs,
                                                 Port<TS<Float>> rhs)
        {
            return wire<stdlib::add_>(w, lhs, rhs).as<TS<SeriesOf<Float>>>();
        }
    };

    struct SeriesDivGraph
    {
        static constexpr auto name = "series_div_graph";
        static Port<TS<SeriesOf<Float>>> compose(Wiring &w, Port<TS<SeriesOf<Int>>> lhs,
                                                 Port<TS<SeriesOf<Int>>> rhs)
        {
            return wire<stdlib::div_>(w, lhs, rhs).as<TS<SeriesOf<Float>>>();
        }
    };

    struct SeriesGetItemGraph
    {
        static constexpr auto name = "series_get_item_graph";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<SeriesOf<Int>>> ts,
                                     Port<TS<Int>> index)
        {
            return wire<stdlib::getitem_>(w, ts, index).as<TS<Int>>();
        }
    };

    using HeterogeneousTuple = FixedTuple<Str, Int>;

    struct HeterogeneousTupleFirstGraph
    {
        static constexpr auto name = "heterogeneous_tuple_first_graph";

        static Port<TS<Str>> compose(Wiring &w, Port<TS<HeterogeneousTuple>> ts)
        {
            return wire<stdlib::getitem_>(w, ts, Int{0}).as<TS<Str>>();
        }
    };

    struct HeterogeneousTupleLastGraph
    {
        static constexpr auto name = "heterogeneous_tuple_last_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<HeterogeneousTuple>> ts)
        {
            return wire<stdlib::getitem_>(w, ts, Int{-1}).as<TS<Int>>();
        }
    };

    Value heterogeneous_tuple(Str text, Int number)
    {
        Value value{ValuePlanFactory::instance().type_for(
            scalar_descriptor<HeterogeneousTuple>::value_meta())};
        auto tuple = value.as_tuple().begin_mutation();
        tuple.at(0).checked_mutable_as<Str>() = std::move(text);
        tuple.at(1).checked_mutable_as<Int>() = number;
        return value;
    }

    template <typename T>
    struct SeriesContainsGraph
    {
        static constexpr auto name = "series_contains_graph";
        static Port<TS<Bool>> compose(Wiring &w, Port<TS<SeriesOf<T>>> ts,
                                      Port<TS<T>> item)
        {
            return wire<stdlib::contains_>(w, ts, item).template as<TS<Bool>>();
        }
    };

    template <typename T, bool Min>
    struct SeriesExtremumGraph
    {
        static constexpr auto name = Min ? "series_min_graph" : "series_max_graph";

        static Port<TS<T>> compose(Wiring &w, Port<TS<SeriesOf<T>>> ts)
        {
            if constexpr (Min) { return wire<stdlib::min_>(w, ts).template as<TS<T>>(); }
            else { return wire<stdlib::max_>(w, ts).template as<TS<T>>(); }
        }
    };

    // Lightweight graphs with declared inputs/outputs, driven through eval_node.
    struct SyntaxArithmeticGraph
    {
        static constexpr auto name = "syntax_arithmetic_graph";
        static Port<TS<Int>>  compose(Wiring &, Port<TS<Int>> a, Port<TS<Int>> b)
        {
            using namespace hgraph::stdlib::syntax;
            return (a + b * Int{2}).as<TS<Int>>();
        }
    };

    struct SyntaxComparisonGraph
    {
        static constexpr auto name = "syntax_comparison_graph";
        static Port<TS<Bool>> compose(Wiring &, Port<TS<Int>> a, Port<TS<Float>> b)
        {
            using namespace hgraph::stdlib::syntax;
            return ((a < b) || !(a == Int{0})).as<TS<Bool>>();
        }
    };

    struct SyntaxNamedHelperGraph
    {
        static constexpr auto name = "syntax_named_helper_graph";
        static Port<TS<Float>> compose(Wiring &, Port<TS<Int>> a)
        {
            using namespace hgraph::stdlib::syntax;
            return (pow(abs(-a), Int{2}) / Int{2}).as<TS<Float>>();
        }
    };

    struct SyntaxBadCastGraph
    {
        static constexpr auto name = "syntax_bad_cast_graph";
        static Port<TS<Int>>  compose(Wiring &, Port<TS<Int>> a, Port<TS<Int>> b)
        {
            using namespace hgraph::stdlib::syntax;
            return (a / b).as<TS<Int>>();   // int / int -> float: the cast must throw
        }
    };

    struct ScheduleStartOffset
    {
        static void eval(In<"offset", TS<Int>> offset, Out<TS<DateTime>> out, DateTime now)
        {
            if (offset.value() < 0) { static_cast<void>(out.begin_mutation(now).invalidate()); }
            else { out.set(MIN_ST + MIN_TD * offset.value()); }
        }
    };

    struct ScheduleFromStart
    {
        static constexpr auto name = "schedule_from_start";

        static Port<TS<Bool>> compose(Wiring &w, Port<TS<TimeDelta>> delay, Port<TS<DateTime>> start)
        {
            return wire<stdlib::schedule, TS<Bool>>(w, delay, start, Bool{true}, Int{6});
        }
    };

    struct ScheduleWithClearableStart
    {
        static Port<TS<Bool>> compose(Wiring &w, Port<TS<TimeDelta>> delay, Port<TS<Int>> offset)
        {
            auto start = wire<ScheduleStartOffset>(w, offset);
            return wire<stdlib::schedule>(w, delay, start, Bool{true}, Int{4}, Bool{false}).as<TS<Bool>>();
        }
    };

    struct WindowSnapshot
    {
        static constexpr auto name = "window_snapshot";

        static void eval(In<"window", TsVar<"W">, InputValidity::Unchecked> input,
                         Out<TS<Int>> out)
        {
            auto window = input.base().as_window();
            Int  total  = 0;
            for (const ValueView value : window.values()) { total += value.checked_as<Int>(); }
            out.set(static_cast<Int>(window.size()) * 100 + total);
        }
    };

    template <typename Members>
    struct PublishKeyedReset
    {
        static void eval(In<"action", TS<Int>> action, Out<Members> out)
        {
            const Int value = action.value();
            if (value <= 0) {
                auto change = out.base().data_view().begin_mutation(out.evaluation_time());
                if (value < 0) { static_cast<void>(change.invalidate()); }
                else { change.mark_empty_delta(); }
            } else if constexpr (std::is_same_v<Members, TSS<Int>>) {
                out.add(value);
            } else {
                out[value].set(Int{7});
            }
        }
    };

    template <typename Members, bool Duration>
    struct KeyedResetWindow
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> actions, Port<TS<Int>> prices)
        {
            const auto members = wire<PublishKeyedReset<Members>>(w, actions);
            const auto window = [&] {
                if constexpr (Duration) { return wire<stdlib::to_window>(w, prices, 20 * MIN_TD, TimeDelta{}, members); }
                else { return wire<stdlib::to_window>(w, prices, Int{5}, Int{1}, members); }
            }();
            return wire<WindowSnapshot, TS<Int>>(w, window);
        }
    };

    template <typename Members>
    struct KeyedResetTake
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> actions, Port<TS<Int>> prices)
        {
            return wire<stdlib::take>(w, prices, wire<PublishKeyedReset<Members>>(w, actions), Int{1}).template as<TS<Int>>();
        }
    };

    template <typename Members>
    struct KeyedResetModified
    {
        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Int>> actions)
        {
            return wire<stdlib::modified, TS<Bool>>(w, wire<PublishKeyedReset<Members>>(w, actions));
        }
    };

    struct ResettableTickWindowGraph
    {
        static constexpr auto name = "resettable_tick_window_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> ts, Port<SIGNAL> reset)
        {
            auto window = wire<stdlib::to_window>(w, ts, Int{3}, Int{1}, reset);
            return wire<WindowSnapshot, TS<Int>>(w, window);
        }
    };

    template <bool ExplicitMinimum>
    struct DurationReadinessGraph
    {
        static Port<TS<Float>> compose(Wiring &w, Port<TS<Int>> ts)
        {
            auto window = [&] {
                if constexpr (ExplicitMinimum) { return wire<stdlib::to_window>(w, ts, MIN_TD * 2, TimeDelta{}); }
                else { return wire<stdlib::to_window>(w, ts, MIN_TD * 2); }
            }();
            return wire<stdlib::mean>(w, window).template as<TS<Float>>();
        }
    };

    struct ExplicitExpiryWindow
    {
        static void eval(In<"data", TS<Int>, InputValidity::Unchecked> data,
                         In<"expire", SIGNAL, InputValidity::Unchecked> expire,
                         Out<TSWDuration<Int, 2, 0>> out)
        {
            auto mutation = out.begin_mutation(out.evaluation_time());
            if (expire.modified()) { mutation.expire(); }
            if (data.modified()) { mutation.push(data.base().value()); }
        }
    };

    template <typename T>
    struct DurationWindowSum
    {
        static Port<TS<T>> compose(Wiring &w, Port<TS<T>> samples)
        {
            auto window = wire<stdlib::to_window>(w, samples, 2 * MIN_TD, 2 * MIN_TD);
            return wire<stdlib::sum_>(w, window).template as<TS<T>>();
        }
    };

    struct SumOfAbsoluteWindow
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> data, Port<SIGNAL> expire)
        {
            auto source = wire<ExplicitExpiryWindow>(w, data, expire);
            auto magnitude = wire<stdlib::abs_>(w, source);
            return wire<stdlib::sum_>(w, magnitude).as<TS<Int>>();
        }
    };

    struct ResettableDurationWindowGraph
    {
        static constexpr auto name = "resettable_duration_window_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> ts, Port<SIGNAL> reset)
        {
            auto window = wire<stdlib::to_window>(w, ts, MIN_TD * 10, MIN_TD, reset);
            return wire<WindowSnapshot, TS<Int>>(w, window);
        }
    };

    // Scalar-container TS schemas are runtime metadata today. The wrapper graph
    // pins the output type expectation while eval_runtime_schema_graph supplies
    // the input schema at replay.
    struct ScalarContainerMinGraph
    {
        static Port<TS<Int>>  compose(Wiring &w, Port<void> ts)
        {
            return wire<stdlib::min_>(w, ts).as<TS<Int>>();
        }
    };

    struct ScalarContainerSumGraph
    {
        static Port<TS<Int>>  compose(Wiring &w, Port<void> ts)
        {
            return wire<stdlib::sum_>(w, ts).as<TS<Int>>();
        }
    };

    struct ScalarContainerMeanGraph
    {
        static Port<TS<Float>> compose(Wiring &w, Port<void> ts)
        {
            return wire<stdlib::mean>(w, ts).as<TS<Float>>();
        }
    };

    struct MapGetitemDefaultGraph
    {
        static Port<TS<Float>> compose(Wiring &w, Port<TS<Str>> key,
                                       Port<TS<Float>> default_value)
        {
            auto values = wire<stdlib::const_, TS<Map<Str, Float>>>(
                w, stdlib::make_map<Str, Float>({{Str{"KRW"}, Float{1.0}}}));
            return wire<stdlib::getitem_>(w, values, key, default_value)
                .as<TS<Float>>();
        }
    };

    template <typename Result>
    struct ClearableFallback
    {
        static void eval(In<"command", TS<Int>> command, Out<TS<Result>> out)
        {
            if (command.value() < 0) { static_cast<void>(out.begin_mutation(out.evaluation_time()).invalidate()); }
            else { out.set(static_cast<Result>(command.value())); }
        }
    };

    struct DefaultWithClearableInputs
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> primary, Port<TS<Int>> fallback)
        {
            auto primary_value = wire<ClearableFallback<Int>>(w, primary);
            auto fallback_value = wire<ClearableFallback<Int>>(w, fallback);
            return wire<stdlib::default_>(w, primary_value, fallback_value).as<TS<Int>>();
        }
    };

    struct LookupWithFallback
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> key, Port<TS<Int>> command)
        {
            auto map = wire<stdlib::const_, TS<Map<Int, Int>>>(w, int_map({{1, 5}}));
            return wire<stdlib::getitem_>(w, map, key, wire<ClearableFallback<Int>>(w, command)).as<TS<Int>>();
        }
    };

    template <typename Op, typename Result>
    struct AggregateWithFallback
    {
        static Port<TS<Result>> compose(Wiring &w, Port<TS<HomogeneousTuple<Int>>> input, Port<TS<Int>> command)
        {
            return wire<Op>(w, input, arg<"default_value">(wire<ClearableFallback<Result>>(w, command)))
                .template as<TS<Result>>();
        }
    };

    Value mutable_int_map(std::initializer_list<std::pair<Int, Int>> entries)
    {
        const auto *item = scalar_descriptor<Int>::value_meta();
        Value map{ValuePlanFactory::instance().type_for(
            TypeRegistry::instance().mutable_map(item, item))};
        auto mutation = map.as_map().begin_mutation();
        for (const auto &[key, value] : entries)
        {
            mutation.set_item(Value{key}.view(), Value{value}.view());
        }
        return map;
    }

    struct MutableMapGetitemGraph
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> key)
        {
            return wire<stdlib::getitem_>(w, mutable_int_map({{Int{1}, Int{10}}}), key)
                .as<TS<Int>>();
        }
    };

    struct MutableMapGetitemDefaultGraph
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> key)
        {
            return wire<stdlib::getitem_>(
                       w, mutable_int_map({{Int{1}, Int{10}}}), key, Int{-1})
                .as<TS<Int>>();
        }
    };

    struct SplitToPairGraph
    {
        static constexpr auto  name = "split_to_pair_graph";
        static Port<TSL<TS<Str>, 2>> compose(Wiring &w, Port<TS<Str>> s)
        {
            return wire<stdlib::split, TSL<TS<Str>, 2>>(w, s, Str{","});
        }
    };

    /** An UNBOUNDED TSL target: as many elements as there are parts. */
    struct SplitToDynamicListGraph
    {
        static constexpr auto  name = "split_to_dynamic_list_graph";
        static Port<TSL<TS<Str>>> compose(Wiring &w, Port<TS<Str>> s)
        {
            return wire<stdlib::split, TSL<TS<Str>>>(w, s, Str{","});
        }
    };

    /** A FIXED TSL of three, used to pin the under-filled rejection. */
    struct SplitToTripleGraph
    {
        static constexpr auto  name = "split_to_triple_graph";
        static Port<TSL<TS<Str>, 3>> compose(Wiring &w, Port<TS<Str>> s)
        {
            return wire<stdlib::split, TSL<TS<Str>, 3>>(w, s, Str{","});
        }
    };

    /** The default split target: ``tuple[str, ...]``. */
    struct SplitToTupleGraph
    {
        static constexpr auto  name = "split_to_tuple_graph";
        static Port<TS<HomogeneousTuple<Str>>> compose(Wiring &w, Port<TS<Str>> s, Scalar<"separator", Str> separator)
        {
            return wire<stdlib::split, TS<HomogeneousTuple<Str>>>(w, s, separator.value());
        }
    };

    /** A fixed tuple target of two strings. */
    struct SplitToTuplePairGraph
    {
        static constexpr auto  name = "split_to_tuple_pair_graph";
        static Port<TS<FixedTuple<Str, Str>>> compose(Wiring &w, Port<TS<Str>> s, Scalar<"separator", Str> separator)
        {
            return wire<stdlib::split, TS<FixedTuple<Str, Str>>>(w, s, separator.value());
        }
    };

    /** A fixed tuple target of one: it never searches for the separator. */
    struct SplitToTupleSingleGraph
    {
        static constexpr auto  name = "split_to_tuple_single_graph";
        static Port<TS<FixedTuple<Str>>> compose(Wiring &w, Port<TS<Str>> s, Scalar<"separator", Str> separator)
        {
            return wire<stdlib::split, TS<FixedTuple<Str>>>(w, s, separator.value());
        }
    };

    struct JoinDefaultGraph
    {
        static constexpr auto name = "join_default_graph";
        static Port<TS<Str>> compose(Wiring &w, Port<TSL<TS<Str>, 3>> strings)
        {
            return wire<stdlib::join>(w, strings, Str{","}).as<TS<Str>>();
        }
    };

    struct JoinStrictGraph
    {
        static constexpr auto name = "join_strict_graph";
        static Port<TS<Str>> compose(Wiring &w, Port<TSL<TS<Str>, 3>> strings)
        {
            return wire<stdlib::join>(w, strings, Str{","}, arg<"__strict__">(Bool{true})).as<TS<Str>>();
        }
    };

    struct FormatArgsGraph
    {
        static constexpr auto name = "format_args_graph";
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Str>> fmt, Port<TS<Int>> ts1, Port<TS<Str>> ts2)
        {
            return wire<stdlib::format_>(w, fmt, ts1, ts2).as<TS<Str>>();
        }
    };

    struct FormatNoArgsGraph
    {
        static constexpr auto name = "format_no_args_graph";
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Str>> fmt)
        {
            return wire<stdlib::format_>(w, fmt).as<TS<Str>>();
        }
    };

    struct FormatFloatGraph
    {
        static constexpr auto name = "format_float_graph";
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Float>> value)
        {
            return wire<stdlib::format_>(w, Str{"{}"}, value).as<TS<Str>>();
        }
    };

    struct FloatToTextGraph
    {
        static constexpr auto name = "float_to_text_graph";
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Float>> value)
        {
            return wire<stdlib::convert, TS<Str>>(w, value);
        }
    };

    struct FormatBoolGraph
    {
        static constexpr auto name = "format_bool_graph";
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Bool>> value)
        {
            return wire<stdlib::format_>(w, Str{"value={}"}, value).as<TS<Str>>();
        }
    };

    struct FormatRefArgumentGraph
    {
        static constexpr auto name = "format_ref_argument_graph";
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Bool>> choose_minimum, Port<TS<Int>> lhs,
                                     Port<TS<Int>> rhs)
        {
            auto minimum   = wire<stdlib::min_>(w, lhs, rhs);
            auto maximum   = wire<stdlib::max_>(w, lhs, rhs);
            auto selected  = wire<stdlib::if_then_else>(w, choose_minimum, minimum, maximum);
            auto remainder = wire<stdlib::mod_>(w, lhs, rhs);
            return wire<stdlib::format_>(w, Str{"{}:{}"}, selected, remainder).as<TS<Str>>();
        }
    };

    struct ValidOverRefSelectionGraph
    {
        static constexpr auto name = "valid_over_ref_selection_graph";
        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Bool>> choose_minimum, Port<TS<Int>> lhs,
                                      Port<TS<Int>> rhs)
        {
            auto minimum  = wire<stdlib::min_>(w, lhs, rhs);
            auto maximum  = wire<stdlib::max_>(w, lhs, rhs);
            auto selected = wire<stdlib::if_then_else>(w, choose_minimum, minimum, maximum);
            return wire<stdlib::valid>(w, selected).as<TS<Bool>>();
        }
    };

    struct DedupIntConstGraph
    {
        static constexpr auto name = "dedup_int_const_graph";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> driver)
        {
            (void)driver;
            return wire<stdlib::dedup>(w, Int{2}).as<TS<Int>>();
        }
    };

    struct DedupIntToleranceGraph
    {
        static constexpr auto name = "dedup_int_tolerance_graph";
        static Port<TS<Float>> compose(Wiring &w, Port<TS<Float>> ts)
        {
            return wire<stdlib::dedup>(w, ts, Int{1}).as<TS<Float>>();
        }
    };

    struct FormatKwargsGraph
    {
        static constexpr auto name = "format_kwargs_graph";
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Str>> fmt, Port<TS<Int>> ts1, Port<TS<Str>> ts2)
        {
            return wire<stdlib::format_>(w, fmt, arg<"ts1">(ts1), arg<"ts2">(ts2)).as<TS<Str>>();
        }
    };

    struct FormatMixedGraph
    {
        static constexpr auto name = "format_mixed_graph";
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Str>> fmt, Port<TS<Float>> ts,
                                     Port<TS<Int>> ts1, Port<TS<Str>> ts2)
        {
            return wire<stdlib::format_>(w, fmt, ts, arg<"ts1">(ts1), arg<"ts2">(ts2)).as<TS<Str>>();
        }
    };

    struct FormatSampledGraph
    {
        static constexpr auto name = "format_sampled_graph";
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Str>> fmt, Port<TS<Int>> ts1, Port<TS<Str>> ts2)
        {
            return wire<stdlib::format_>(w, fmt, ts1, ts2, arg<"__sample__">(Int{3})).as<TS<Str>>();
        }
    };

    using ContainerAccessBundle = UnNamedTSB<Field<"a", TS<Int>>, Field<"b", TS<Str>>>;
    using ContainerAccessReferenceBundle =
        UnNamedTSB<Field<"a", REF<TS<Int>>>, Field<"b", REF<TS<Str>>>>;
    using NamedContainerAccessBundle =
        TSB<"NamedContainerAccessBundle", Field<"a", TS<Int>>, Field<"b", TS<Str>>>;
    using HandlerOutputBundle =
        UnNamedTSB<Field<"response", TS<Int>>, Field<"audit", TS<Str>>>;
    using HandlerResponseValue =
        Bundle<"HandlerResponseValue", Field<"response", Int>, Field<"audit", Str>>;
    using NumericTsbBundle      = UnNamedTSB<Field<"a", TS<Int>>, Field<"b", TS<Float>>>;
    using FloatTsbBundle        = UnNamedTSB<Field<"a", TS<Float>>, Field<"b", TS<Float>>>;
    using IntTsbBundle          = UnNamedTSB<Field<"a", TS<Int>>, Field<"b", TS<Int>>>;
    using SetFieldTsbBundle     = UnNamedTSB<Field<"values", TSS<Int>>>;
    using IfIntRefBundle        = UnNamedTSB<Field<"true", REF<TS<Int>>>, Field<"false", REF<TS<Int>>>>;
    using IfIntTsdRefBundle = UnNamedTSB<Field<"true", REF<TSD<Int, TS<Int>>>>,
                                         Field<"false", REF<TSD<Int, TS<Int>>>>>;
    using RoutedIntRefList      = TSL<REF<TS<Int>>, 3>;
    using IntTslPair            = TSL<TS<Int>, 2>;
    using IntTslPairReferences  = TSL<REF<TS<Int>>, 2>;
    using IntTsd                = TSD<Int, TS<Int>>;

    template <typename Op, typename R>
    struct TsbAggregateGraph
    {
        static constexpr auto name = "tsb_aggregate_graph";

        static Port<TS<R>> compose(Wiring &w, Port<TS<Int>> a, Port<TS<Int>> b, Port<TS<Int>> c)
        {
            using Fields = UnNamedTSB<Field<"a", TS<Int>>, Field<"b", TS<Int>>, Field<"c", TS<Int>>>;
            return wire<Op, TS<R>>(w, stdlib::to_tsb<Fields>(w, a, b, c));
        }
    };

    Value handler_response_value(Int response, Str audit)
    {
        BundleBuilder builder{ValuePlanFactory::instance().type_for(
            scalar_descriptor<HandlerResponseValue>::value_meta())};
        builder.set("response", Value{response}.view());
        builder.set("audit", Value{std::move(audit)}.view());
        return builder.build();
    }

    Value handler_response_dict_delta(std::vector<std::pair<Int, Value>> modified,
                                      std::vector<Int> removed = {})
    {
        auto &registry = TypeRegistry::instance();
        const auto *key_meta = scalar_descriptor<Int>::value_meta();
        const auto *value_meta = scalar_descriptor<HandlerResponseValue>::value_meta();
        const auto key_binding = ValuePlanFactory::instance().type_for(key_meta);
        const auto value_binding = ValuePlanFactory::instance().type_for(value_meta);

        SetBuilder removed_values{key_binding};
        for (const Int key : removed) { removed_values.insert_copy(&key); }

        MapBuilder modified_values{key_binding, value_binding};
        for (const auto &[key, value] : modified)
        {
            modified_values.set_item_copy(&key, value.view().data());
        }

        const auto *delta_meta = registry.un_named_bundle(
            {{"removed", registry.set(key_meta)},
             {"modified", registry.map(key_meta, value_meta)}});
        BundleBuilder delta{ValuePlanFactory::instance().type_for(delta_meta)};
        delta.set("removed", removed_values.build());
        delta.set("modified", modified_values.build());
        return delta.build();
    }

    struct ForwardReference
    {
        static constexpr auto name = "forward_reference";

        static void eval(In<"ts", REF<TS<Int>>> ts, Out<REF<TS<Int>>> out)
        {
            out.set(ts.reference());
        }
    };

    struct ForwardReferenceGraph
    {
        static constexpr auto name = "forward_reference_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> ts)
        {
            return wire<ForwardReference>(w, ts).as<TS<Int>>();
        }
    };

    /** convert[TSD](key, value) then ``len_``: the key set must not wait for
        the value (parity #852 and siblings). */
    struct ConvertKeyValueToDictSizeGraph
    {
        static constexpr auto name = "convert_key_value_to_dict_size_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Str>> key, Port<TS<Int>> value)
        {
            auto dict = wire<stdlib::convert, TSD<Str, TS<Int>>>(w, key, value);
            return wire<stdlib::len_>(w, dict).as<TS<Int>>();
        }
    };

    /** The same conversion read as a dictionary, so the entry's own value (or
        absence of one) is visible alongside the key. */
    struct ConvertKeyValueToDictGraph
    {
        static constexpr auto name = "convert_key_value_to_dict_graph";

        static Port<TSD<Str, TS<Int>>> compose(Wiring &w, Port<TS<Str>> key, Port<TS<Int>> value)
        {
            return wire<stdlib::convert, TSD<Str, TS<Int>>>(w, key, value);
        }
    };

    /** convert[TSD[K, TSD[...]]](key, inner): the entry is a whole nested
        dictionary, not a leaf (parity #818 item 2.7). */
    struct ConvertKeyValueToNestedDictGraph
    {
        static constexpr auto name = "convert_key_value_to_nested_dict_graph";

        static Port<TSD<Str, TSD<Str, TS<Int>>>> compose(
            Wiring &w, Port<TS<Str>> key, Port<TSD<Str, TS<Int>>> inner)
        {
            return wire<stdlib::convert, TSD<Str, TSD<Str, TS<Int>>>>(w, key, inner);
        }
    };

    struct ConvertDoubleKeyValueGraph
    {
        static constexpr auto name = "convert_double_key_value_graph";

        static Port<TSD<Str, TSD<Str, TS<Int>>>> compose(
            Wiring &w, Port<TS<Str>> key, Port<TS<Int>> value)
        {
            auto inner = wire<stdlib::convert, TSD<Str, TS<Int>>>(w, key, value);
            return wire<stdlib::convert, TSD<Str, TSD<Str, TS<Int>>>>(w, key, inner);
        }
    };

    struct InspectInvalidNestedKey
    {
        static constexpr auto name = "inspect_invalid_nested_key";

        static void eval(In<"key", TS<Str>> key,
                         In<"outer", TSD<Str, TSD<Str, TS<Int>>>, InputValidity::Unchecked> outer,
                         Out<TS<Int>> out)
        {
            const auto &k = key.value();
            const bool present = outer.valid() && outer.size() == 1 && outer.contains(k)
                && outer[k].valid() && outer[k].size() == 1 && outer[k].contains(k)
                && !outer[k][k].valid();
            out.set(present ? (outer.modified() ? Int{1} : Int{2}) : Int{0});
        }
    };

    struct InspectDoubleConvertedKeyGraph
    {
        static constexpr auto name = "inspect_double_converted_key_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Str>> key, Port<TS<Int>> value)
        {
            auto outer = wire<ConvertDoubleKeyValueGraph>(w, key, value);
            return wire<InspectInvalidNestedKey>(w, key, outer);
        }
    };

    struct ConvertSelectedIntGraph
    {
        static constexpr auto name = "convert_selected_int_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> condition,
                                     Port<TS<Int>> lhs, Port<TS<Int>> rhs)
        {
            auto selected = wire<stdlib::if_then_else>(w, condition, lhs, rhs);
            return wire<stdlib::convert, TS<Int>>(w, selected);
        }
    };

    /** convert[TS[Int|Float|Bool]](TS[Str]): the parsing overloads
        ``cast_`` lowers to (parity #818 item 2.5). */
    struct ParseStringToIntGraph
    {
        static constexpr auto name = "parse_string_to_int_graph";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Str>> ts)
        {
            return wire<stdlib::convert, TS<Int>>(w, ts).as<TS<Int>>();
        }
    };

    struct ParseStringToFloatGraph
    {
        static constexpr auto name = "parse_string_to_float_graph";
        static Port<TS<Float>> compose(Wiring &w, Port<TS<Str>> ts)
        {
            return wire<stdlib::convert, TS<Float>>(w, ts).as<TS<Float>>();
        }
    };

    struct StringToBoolGraph
    {
        static constexpr auto name = "string_to_bool_graph";
        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Str>> ts)
        {
            return wire<stdlib::convert, TS<Bool>>(w, ts).as<TS<Bool>>();
        }
    };

    /** take(ts, timedelta): the duration form (parity #818 item 2.4). */
    struct TakeByTimeGraph
    {
        static constexpr auto name = "take_by_time_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> ts)
        {
            return wire<stdlib::take>(w, ts, MIN_TD * 2).as<TS<Int>>();
        }
    };

    using ForwardedQuote = UnNamedTSB<Field<"bid", TS<Int>>, Field<"ask", TS<Int>>>;

    struct WriteForwardedQuote
    {
        static void eval(In<"phase", TS<Int>> phase, Out<ForwardedQuote> out)
        {
            auto bid = out.field<"bid">();
            switch (phase.value())
            {
            case 0: bid.set(Int{7}); out.field<"ask">().set(Int{42}); break;
            case 1: static_cast<void>(bid.begin_mutation(out.evaluation_time()).invalidate()); break;
            case 2: out.field<"ask">().set(Int{43}); break;
            case 3: bid.set(Int{11}); break;
            }
        }
    };

    struct ReadForwardedQuote
    {
        static void eval(In<"clock", TS<Bool>>,
                         In<"quote", ForwardedQuote, InputActivity::Passive> quote, Out<TS<Str>> out)
        {
            const auto bid = quote.field<"bid">();
            out.set(fmt::format("{}/{}", bid.valid() ? std::to_string(bid.value()) : "invalid",
                                quote.field<"ask">().value()));
        }
    };

    struct DropForwardedQuote
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> phase, Port<TS<Bool>> clock)
        {
            const auto source = wire<WriteForwardedQuote>(w, phase);
            return wire<ReadForwardedQuote>(w, clock, wire<stdlib::drop>(w, source, Int{0}).as<ForwardedQuote>());
        }
    };

    /** ``Op`` over ``d[0]``: the key leaves and comes back, so the source of a
        set or dictionary is lost and another one follows (hgraph#2466). */
    template <typename S, auto Op>
    struct LostSourceGraph
    {
        static constexpr auto name = "lost_source_graph";

        static Port<S> compose(Wiring &w, Port<TSD<Int, S>> d)
        {
            return Op(w, wire<stdlib::getitem_>(w, d, Int{0})).template as<S>();
        }
    };

    using HeldInner = UnNamedTSB<Field<"s", TSS<Int>>, Field<"d", TSD<Int, TS<Int>>>, Field<"v", TS<Int>>>;
    using HeldOuter = UnNamedTSB<Field<"inner", HeldInner>, Field<"w", TS<Int>>>;

    /** Phase 0 holds {1, 2}, phase 1 has no value, phase 2 holds {2, 3}. The
        bundle is invalidated in place, so no link moves (hgraph#2490). */
    struct WriteHeld
    {
        static constexpr auto name = "write_held";
        static void eval(In<"phase", TS<Int>> phase, Out<HeldInner> out)
        {
            const auto &erased = out.base();
            if (phase.value() == 1)
            {
                static_cast<void>(erased.begin_mutation(out.evaluation_time()).invalidate());
                return;
            }
            const Int first = phase.value() == 0 ? 1 : 2;
            const auto fields = erased.as_bundle();
            apply_delta(fields.at(0), set_delta<Int>({first, first + 1}, {}).view());
            apply_delta(fields.at(1), dict_delta<Int, TS<Int>>({{first, first}, {first + 1, first + 1}}).view());
            if (phase.value() == 0) { out.field<"v">().set(Int{7}); }
        }
    };

    struct ReadHeld
    {
        static constexpr auto name = "read_held";
        static std::string text(const TSInputView &held)
        {
            const auto fields = held.as_bundle();
            const auto s = fields.at(0), d = fields.at(1), v = fields.at(2);
            std::vector<Int> members, keys;
            if (s.valid()) { const auto set = s.as_set(); for (const auto m : set.values()) { members.push_back(m.checked_as<Int>()); } }
            if (d.valid()) { const auto dict = d.as_dict(); for (const auto &[k, c] : dict.items()) { keys.push_back(k.checked_as<Int>()); } }
            std::ranges::sort(members);
            std::ranges::sort(keys);
            return fmt::format("{} {} {}", s.valid() ? fmt::format("{}", fmt::join(members, ",")) : "-",
                               d.valid() ? fmt::format("{}", fmt::join(keys, ",")) : "-",
                               v.valid() ? std::to_string(v.value().checked_as<Int>()) : "-");
        }
        static void eval(In<"ts", HeldInner, InputValidity::Unchecked> ts, Out<TS<Str>> out) { out.set(text(ts.base())); }
    };

    struct ReadHeldOuter
    {
        static constexpr auto name = "read_held_outer";
        static void eval(In<"ts", HeldOuter, InputValidity::Unchecked> ts, Out<TS<Str>> out)
        {
            const auto fields = ts.base().as_bundle();
            out.set(ReadHeld::text(fields.at(0)));
        }
    };

    template <auto Op>
    struct InvalidatedHeldGraph
    {
        static constexpr auto name = "invalidated_held_graph";
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> phase)
        {
            return wire<ReadHeld>(w, Op(w, wire<WriteHeld>(w, phase)).template as<HeldInner>());
        }
    };

    /** The same inside a bundle that stays valid. */
    template <auto Op>
    struct NestedHeldGraph
    {
        static constexpr auto name = "nested_held_graph";
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> phase)
        {
            auto outer = stdlib::to_tsb<HeldOuter>(w, wire<WriteHeld>(w, phase), wire<stdlib::const_>(w, Int{1}).as<TS<Int>>());
            return wire<ReadHeldOuter>(w, Op(w, outer).template as<HeldOuter>());
        }
    };

    struct TakeByTimeDictGraph
    {
        static constexpr auto name = "take_by_time_dict_graph";

        static Port<TSD<Str, TS<Int>>> compose(Wiring &w, Port<TSD<Str, TS<Int>>> ts)
        {
            return wire<stdlib::take>(w, ts, MIN_TD).as<TSD<Str, TS<Int>>>();
        }
    };

    /** The NAMED set spellings over dictionaries (parity #818 item 2.3). */
    template <typename Operator>
    struct NamedSetOverDictsGraph
    {
        static constexpr auto name = "named_set_over_dicts_graph";

        static Port<TSD<Str, TS<Int>>> compose(
            Wiring &w, Port<TSD<Str, TS<Int>>> a, Port<TSD<Str, TS<Int>>> b)
        {
            return wire<Operator>(w, a, b).template as<TSD<Str, TS<Int>>>();
        }
    };

    struct UnionOverThreeDictsGraph
    {
        static constexpr auto name = "union_over_three_dicts_graph";

        static Port<TSD<Str, TS<Int>>> compose(
            Wiring &w, Port<TSD<Str, TS<Int>>> a, Port<TSD<Str, TS<Int>>> b,
            Port<TSD<Str, TS<Int>>> c)
        {
            return wire<stdlib::union_>(w, a, b, c).as<TSD<Str, TS<Int>>>();
        }
    };

    struct CombineTsdReferenceTopologyGraph
    {
        static constexpr auto name = "combine_tsd_reference_topology_graph";

        static Port<TSD<Str, TS<Int>>> compose(Wiring &w, Port<TS<Int>> a, Port<TS<Int>> b)
        {
            return wire<stdlib::combine_tsd>(
                       w, stdlib::make_list<Str>({Str{"a"}, Str{"b"}}), a, b)
                .as<TSD<Str, TS<Int>>>();
        }
    };

    template <typename Schema>
    struct EmptyReferenceSource
    {
        static constexpr auto name              = "empty_reference_source";
        static constexpr bool schedule_on_start = true;

        static void eval(Out<REF<Schema>> out)
        {
            out.set(TimeSeriesReference::empty(ts_type<Schema>()));
        }
    };

    struct MalformedNonPeeredTsbReferenceSource
    {
        static constexpr auto name              = "malformed_non_peered_tsb_reference_source";
        static constexpr bool schedule_on_start = true;

        static void eval(Out<REF<ContainerAccessBundle>> out)
        {
            out.set(TimeSeriesReference::non_peered(
                ts_type<ContainerAccessBundle>(),
                {TimeSeriesReference::empty(ts_type<TS<Float>>()),
                 TimeSeriesReference::empty(ts_type<TS<Str>>())}));
        }
    };

    struct MalformedNonPeeredTslReferenceSource
    {
        static constexpr auto name              = "malformed_non_peered_tsl_reference_source";
        static constexpr bool schedule_on_start = true;

        static void eval(Out<REF<IntTslPair>> out)
        {
            out.set(TimeSeriesReference::non_peered(
                ts_type<IntTslPair>(),
                {TimeSeriesReference::empty(ts_type<TS<Str>>()),
                 TimeSeriesReference::empty(ts_type<TS<Int>>())}));
        }
    };

    struct DereferenceMalformedNonPeeredTsbReferenceGraph
    {
        static constexpr auto name = "dereference_malformed_non_peered_tsb_reference_graph";

        static Port<ContainerAccessReferenceBundle> compose(Wiring &w)
        {
            return wire<stdlib::dereference>(w, wire<MalformedNonPeeredTsbReferenceSource>(w))
                .as<ContainerAccessReferenceBundle>();
        }
    };

    struct DereferenceMalformedNonPeeredTslReferenceGraph
    {
        static constexpr auto name = "dereference_malformed_non_peered_tsl_reference_graph";

        static Port<IntTslPairReferences> compose(Wiring &w)
        {
            return wire<stdlib::dereference>(w, wire<MalformedNonPeeredTslReferenceSource>(w))
                .as<IntTslPairReferences>();
        }
    };

    struct TslReferenceFlipGraph
    {
        static constexpr auto name = "tsl_reference_flip_graph";

        static Port<IntTslPair> compose(Wiring &w,
                                        Port<IntTslPair> first,
                                        Port<IntTslPair> second,
                                        Port<TS<Int>> index)
        {
            auto empty = wire<EmptyReferenceSource<IntTslPair>>(w);
            auto choices = stdlib::to_tsl<TSL<IntTslPair, 3>>(w, first, second, empty);
            return wire<stdlib::getitem_>(w, choices, index).as<IntTslPair>();
        }
    };

    struct FixedTslFirstGraph
    {
        static constexpr auto name = "fixed_tsl_first_graph";

        static Port<TS<Int>> compose(Wiring &, Port<IntTslPair> ts)
        {
            return tsl_element(ts, 0);
        }
    };

    struct DereferenceTslReferenceGraph
    {
        static constexpr auto name = "dereference_tsl_reference_graph";

        static Port<IntTslPair> compose(Wiring &w,
                                        Port<IntTslPair> first,
                                        Port<IntTslPair> second,
                                        Port<TS<Int>> index)
        {
            auto empty = wire<EmptyReferenceSource<IntTslPair>>(w);
            auto choices = stdlib::to_tsl<TSL<IntTslPair, 3>>(w, first, second, empty);
            auto selected = wire<stdlib::getitem_>(w, choices, index).as<REF<IntTslPair>>();
            auto references = wire<stdlib::dereference>(w, selected);
            if (references.erased().is_structural_source())
            {
                throw std::logic_error("dereference did not materialize a node output");
            }
            if (references.erased().schema != ts_type<IntTslPairReferences>())
            {
                throw std::logic_error("dereference did not resolve a TSL of element references");
            }

            auto materialized = references.as<IntTslPairReferences>();
            return stdlib::to_tsl<IntTslPair>(w, tsl_element(materialized, 0),
                                              tsl_element(materialized, 1))
                .template as<IntTslPair>();
        }
    };

    struct TsbReferenceFlipGraph
    {
        static constexpr auto name = "tsb_reference_flip_graph";

        static Port<ContainerAccessBundle> compose(Wiring &w,
                                                   Port<ContainerAccessBundle> first,
                                                   Port<ContainerAccessBundle> second,
                                                   Port<TS<Int>> index)
        {
            auto empty = wire<EmptyReferenceSource<ContainerAccessBundle>>(w);
            auto choices = stdlib::to_tsl<TSL<ContainerAccessBundle, 3>>(w, first, second, empty);
            return wire<stdlib::getitem_>(w, choices, index).as<ContainerAccessBundle>();
        }
    };

    struct DereferenceTsbReferenceGraph
    {
        static constexpr auto name = "dereference_tsb_reference_graph";

        static Port<ContainerAccessBundle> compose(Wiring &w,
                                                   Port<ContainerAccessBundle> first,
                                                   Port<ContainerAccessBundle> second,
                                                   Port<TS<Int>> index)
        {
            auto empty = wire<EmptyReferenceSource<ContainerAccessBundle>>(w);
            auto choices = stdlib::to_tsl<TSL<ContainerAccessBundle, 3>>(w, first, second, empty);
            auto selected = wire<stdlib::getitem_>(w, choices, index).as<REF<ContainerAccessBundle>>();
            auto references = wire<stdlib::dereference>(w, selected);
            if (references.erased().is_structural_source())
            {
                throw std::logic_error("dereference did not materialize a node output");
            }
            if (references.erased().schema != ts_type<ContainerAccessReferenceBundle>())
            {
                throw std::logic_error("dereference did not resolve a TSB of field references");
            }

            auto materialized = references.as<ContainerAccessReferenceBundle>();
            auto a = wire<stdlib::getattr_>(w, materialized, Str{"a"}).as<REF<TS<Int>>>();
            auto b = wire<stdlib::getattr_>(w, materialized, Str{"b"}).as<REF<TS<Str>>>();
            return stdlib::to_tsb<ContainerAccessBundle>(w, a, b);
        }
    };

    struct MakeContainerAccessBundle
    {
        static constexpr auto name = "make_container_access_bundle";

        static void eval(In<"a", TS<Int>> a, In<"b", TS<Str>> b, Out<ContainerAccessBundle> out)
        {
            out.field<"a">().set(a.value());
            out.field<"b">().set(b.value());
        }
    };

    struct StructuralTsbContainerAccessGraph
    {
        static constexpr auto name = "structural_tsb_container_access_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> a, Port<TS<Str>> b)
        {
            auto bundle     = stdlib::to_tsb<ContainerAccessBundle>(w, a, b);
            auto a_by_name  = wire<stdlib::getitem_>(w, bundle, Str{"a"}).as<TS<Int>>();
            auto b_by_index = wire<stdlib::getitem_>(w, bundle, Int{-1}).as<TS<Str>>();
            auto b_len      = wire<stdlib::len_>(w, b_by_index).as<TS<Int>>();
            return wire<stdlib::add_>(w, a_by_name, b_len).as<TS<Int>>();
        }
    };

    struct PeeredTsbContainerAccessGraph
    {
        static constexpr auto name = "peered_tsb_container_access_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> a, Port<TS<Str>> b)
        {
            auto bundle     = wire<MakeContainerAccessBundle>(w, a, b);
            auto a_by_index = wire<stdlib::getitem_>(w, bundle, Int{0}).as<TS<Int>>();
            auto b_by_attr  = wire<stdlib::getattr_>(w, bundle, Str{"b"}).as<TS<Str>>();
            auto b_len      = wire<stdlib::len_>(w, b_by_attr).as<TS<Int>>();
            return wire<stdlib::add_>(w, a_by_index, b_len).as<TS<Int>>();
        }
    };

    struct KeyedHandlerResponseProjectionGraph
    {
        static Port<TSD<Int, TS<Int>>> compose(Wiring &w,
                                               Port<TSD<Int, HandlerOutputBundle>> responses)
        {
            return wire<stdlib::getattr_>(w, responses, Str{"response"})
                .as<TSD<Int, TS<Int>>>();
        }
    };

    struct KeyedCompoundResponseProjectionGraph
    {
        static Port<TSD<Int, TS<Int>>> compose(
            Wiring &w, Port<TSD<Int, TS<HandlerResponseValue>>> responses)
        {
            return wire<stdlib::getattr_>(w, responses, Str{"response"})
                .as<TSD<Int, TS<Int>>>();
        }
    };

    struct TsbContainerMetadataGraph
    {
        static constexpr auto name = "tsb_container_metadata_graph";

        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Int>> a, Port<TS<Str>> b)
        {
            auto bundle        = stdlib::to_tsb<ContainerAccessBundle>(w, a, b);
            auto length        = wire<stdlib::len_>(w, bundle).as<TS<Int>>();
            auto empty         = wire<stdlib::is_empty>(w, bundle).as<TS<Bool>>();
            auto length_is_two = wire<stdlib::eq_>(w, length, Int{2}).as<TS<Bool>>();
            auto not_empty     = wire<stdlib::not_>(w, empty).as<TS<Bool>>();
            return wire<stdlib::and_>(w, length_is_two, not_empty).as<TS<Bool>>();
        }
    };

    struct TsbAddGraph
    {
        static constexpr auto name = "tsb_add_graph";

        static Port<NumericTsbBundle> compose(Wiring &w, Port<TS<Int>> a1, Port<TS<Float>> b1,
                                              Port<TS<Int>> a2, Port<TS<Float>> b2)
        {
            auto lhs = stdlib::to_tsb<NumericTsbBundle>(w, a1, b1);
            auto rhs = stdlib::to_tsb<NumericTsbBundle>(w, a2, b2);
            return wire<stdlib::add_>(w, lhs, rhs).as<NumericTsbBundle>();
        }
    };

    struct TsbDivGraph
    {
        static constexpr auto name = "tsb_div_graph";

        static Port<FloatTsbBundle> compose(Wiring &w, Port<TS<Int>> a1, Port<TS<Float>> b1,
                                            Port<TS<Int>> a2, Port<TS<Float>> b2)
        {
            auto lhs = stdlib::to_tsb<NumericTsbBundle>(w, a1, b1);
            auto rhs = stdlib::to_tsb<NumericTsbBundle>(w, a2, b2);
            return wire<stdlib::div_>(w, lhs, rhs).as<FloatTsbBundle>();
        }
    };

    struct TsbUnaryGraph
    {
        static constexpr auto name = "tsb_unary_graph";

        static Port<NumericTsbBundle> compose(Wiring &w, Port<TS<Int>> a, Port<TS<Float>> b)
        {
            auto ts = stdlib::to_tsb<NumericTsbBundle>(w, a, b);
            return wire<stdlib::neg_>(w, ts).as<NumericTsbBundle>();
        }
    };

    struct TsbDedupGraph
    {
        static constexpr auto name = "tsb_dedup_graph";

        static Port<ContainerAccessBundle> compose(Wiring &w, Port<TS<Int>> a, Port<TS<Str>> b)
        {
            auto ts = stdlib::to_tsb<ContainerAccessBundle>(w, a, b);
            return wire<stdlib::dedup>(w, ts).as<ContainerAccessBundle>();
        }
    };

    struct TsbProxyLagGraph
    {
        static constexpr auto name = "tsb_proxy_lag_graph";

        static Port<NumericTsbBundle> compose(Wiring &w, Port<TS<Int>> a,
                                              Port<TS<Float>> b, Port<TS<Bool>> proxy)
        {
            auto ts = stdlib::to_tsb<NumericTsbBundle>(w, a, b);
            return wire<stdlib::lag>(w, ts, Int{2}, proxy).as<NumericTsbBundle>();
        }
    };

    using RebasedDict = TSD<Str, TS<Int>>;
    using RebasedBundle =
        TSB<"RebasedBundle",
            Field<"unit_values", RebasedDict>,
            Field<"target_units", RebasedDict>>;
    using RebasedList = TSL<RebasedDict, std::size_t{2}>;

    struct SelectRebasedPrice
    {
        static constexpr auto name = "select_rebased_price";

        static Port<TS<Int>> compose(Wiring &, Port<TS<Int>>, Port<TS<Int>> price)
        {
            return price;
        }
    };

    struct TsbNestedTsdProxyLagFeedbackGraph
    {
        static constexpr auto name = "tsb_nested_tsd_proxy_lag_feedback_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<RebasedDict> target,
                                     Port<TS<Bool>> rebase, Port<RebasedDict> prices,
                                     Port<TS<Int>> trigger)
        {
            auto state_feedback = stdlib::feedback<RebasedBundle>(w);
            auto empty_values = wire<stdlib::const_, RebasedDict>(
                w, stdlib::make_map<Str, Int>({}));
            auto empty_targets = wire<stdlib::const_, RebasedDict>(
                w, stdlib::make_map<Str, Int>({}));
            auto initial_state =
                stdlib::to_tsb<RebasedBundle>(w, empty_values, empty_targets);
            auto state =
                wire<stdlib::default_>(
                    w,
                    wire<stdlib::lag>(w, state_feedback(), Int{1}, trigger),
                    initial_state)
                    .as<RebasedBundle>();

            auto prior_target =
                wire<stdlib::getitem_>(w, state, Str{"target_units"})
                    .as<RebasedDict>();
            auto target_units =
                wire<stdlib::if_then_else>(w, rebase, target, prior_target)
                    .as<RebasedDict>();
            auto unit_values =
                wire<stdlib::map_>(w, fn<SelectRebasedPrice>(), target_units,
                                   stdlib::no_key(prices))
                    .as<RebasedDict>();
            auto next_state =
                stdlib::to_tsb<RebasedBundle>(w, unit_values, target_units);
            state_feedback(next_state);

            auto prior_values =
                wire<stdlib::getitem_>(w, state, Str{"unit_values"})
                    .as<RebasedDict>();
            auto next =
                wire<stdlib::getitem_>(w, prior_values, Str{"next"}).as<TS<Int>>();
            auto missing = wire<stdlib::const_, TS<Int>>(w, Int{-1});
            return wire<stdlib::sample>(
                       w, trigger, wire<stdlib::default_>(w, next, missing))
                .as<TS<Int>>();
        }
    };

    struct TslNestedTsdProxyLagFeedbackGraph
    {
        static constexpr auto name = "tsl_nested_tsd_proxy_lag_feedback_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<RebasedDict> target,
                                     Port<TS<Bool>> rebase, Port<RebasedDict> prices,
                                     Port<TS<Int>> trigger)
        {
            auto state_feedback = stdlib::feedback<RebasedList>(w);
            auto empty_values = wire<stdlib::const_, RebasedDict>(
                w, stdlib::make_map<Str, Int>({}));
            auto empty_targets = wire<stdlib::const_, RebasedDict>(
                w, stdlib::make_map<Str, Int>({}));
            auto initial_state =
                stdlib::to_tsl<RebasedList>(w, empty_values, empty_targets);
            auto state =
                wire<stdlib::default_>(
                    w,
                    wire<stdlib::lag>(w, state_feedback(), Int{1}, trigger),
                    initial_state)
                    .as<RebasedList>();

            auto target_index = wire<stdlib::const_, TS<Int>>(w, Int{1});
            auto prior_target =
                wire<stdlib::getitem_>(w, state, target_index).as<RebasedDict>();
            auto target_units =
                wire<stdlib::if_then_else>(w, rebase, target, prior_target)
                    .as<RebasedDict>();
            auto unit_values =
                wire<stdlib::map_>(w, fn<SelectRebasedPrice>(), target_units,
                                   stdlib::no_key(prices))
                    .as<RebasedDict>();
            auto next_state =
                stdlib::to_tsl<RebasedList>(w, unit_values, target_units);
            state_feedback(next_state);

            auto values_index = wire<stdlib::const_, TS<Int>>(w, Int{0});
            auto prior_values =
                wire<stdlib::getitem_>(w, state, values_index).as<RebasedDict>();
            auto next =
                wire<stdlib::getitem_>(w, prior_values, Str{"next"}).as<TS<Int>>();
            auto missing = wire<stdlib::const_, TS<Int>>(w, Int{-1});
            return wire<stdlib::sample>(
                       w, trigger, wire<stdlib::default_>(w, next, missing))
                .as<TS<Int>>();
        }
    };

    struct NamedTsbDedupGraph
    {
        static constexpr auto name = "named_tsb_dedup_graph";

        static Port<NamedContainerAccessBundle> compose(
            Wiring &w, Port<TS<Int>> a, Port<TS<Str>> b)
        {
            auto ts = stdlib::to_tsb<NamedContainerAccessBundle>(w, a, b);
            auto out = wire<stdlib::dedup>(w, ts);
            if (out.erased().schema != ts_type<NamedContainerAccessBundle>())
            {
                throw std::logic_error("dedup did not preserve the named TSB schema");
            }
            return out.as<NamedContainerAccessBundle>();
        }
    };

    struct RefNamedTsbDedupGraph
    {
        static constexpr auto name = "ref_named_tsb_dedup_graph";

        static Port<NamedContainerAccessBundle> compose(
            Wiring &w, Port<TS<Int>> a, Port<TS<Str>> b)
        {
            auto ts = stdlib::to_tsb<NamedContainerAccessBundle>(w, a, b);
            auto selected = wire<stdlib::default_>(w, ts, ts);
            if (selected.erased().schema == nullptr ||
                selected.erased().schema->kind != TSTypeKind::REF)
            {
                throw std::logic_error("default did not expose its reference output");
            }
            return wire<stdlib::dedup>(w, selected).as<NamedContainerAccessBundle>();
        }
    };

    struct TsbBitwiseGraph
    {
        static constexpr auto name = "tsb_bitwise_graph";

        static Port<IntTsbBundle> compose(Wiring &w, Port<TS<Int>> a1, Port<TS<Int>> b1,
                                          Port<TS<Int>> a2, Port<TS<Int>> b2)
        {
            auto lhs = stdlib::to_tsb<IntTsbBundle>(w, a1, b1);
            auto rhs = stdlib::to_tsb<IntTsbBundle>(w, a2, b2);
            return wire<stdlib::bit_xor>(w, lhs, rhs).as<IntTsbBundle>();
        }
    };

    struct TsbMeanGraph
    {
        static constexpr auto name = "tsb_mean_graph";

        static Port<FloatTsbBundle> compose(Wiring &w, Port<TS<Int>> a1, Port<TS<Float>> b1,
                                            Port<TS<Int>> a2, Port<TS<Float>> b2)
        {
            auto lhs = stdlib::to_tsb<NumericTsbBundle>(w, a1, b1);
            auto rhs = stdlib::to_tsb<NumericTsbBundle>(w, a2, b2);
            return wire<stdlib::mean>(w, lhs, rhs).as<FloatTsbBundle>();
        }
    };

    struct TsbMinGraph
    {
        static constexpr auto name = "tsb_min_graph";

        static Port<ContainerAccessBundle> compose(Wiring &w, Port<TS<Int>> a1, Port<TS<Str>> b1,
                                                   Port<TS<Int>> a2, Port<TS<Str>> b2)
        {
            auto lhs = stdlib::to_tsb<ContainerAccessBundle>(w, a1, b1);
            auto rhs = stdlib::to_tsb<ContainerAccessBundle>(w, a2, b2);
            return wire<stdlib::min_>(w, lhs, rhs).as<ContainerAccessBundle>();
        }
    };

    struct TsbMaxGraph
    {
        static constexpr auto name = "tsb_max_graph";

        static Port<ContainerAccessBundle> compose(Wiring &w, Port<TS<Int>> a1, Port<TS<Str>> b1,
                                                   Port<TS<Int>> a2, Port<TS<Str>> b2)
        {
            auto lhs = stdlib::to_tsb<ContainerAccessBundle>(w, a1, b1);
            auto rhs = stdlib::to_tsb<ContainerAccessBundle>(w, a2, b2);
            return wire<stdlib::max_>(w, lhs, rhs).as<ContainerAccessBundle>();
        }
    };

    struct RaceGraph
    {
        static constexpr auto name = "race_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> lhs, Port<TS<Int>> rhs)
        {
            return wire<stdlib::race>(w, lhs, rhs).as<TS<Int>>();
        }
    };

    /** merge over two TSDs: map_(merge, ...) per key in both runtimes. */
    struct MergeTsdGraph
    {
        static constexpr auto name = "merge_tsd_graph";

        static Port<TSD<Str, TS<Int>>> compose(Wiring &w, Port<TSD<Str, TS<Int>>> lhs,
                                               Port<TSD<Str, TS<Int>>> rhs)
        {
            return wire<stdlib::merge>(w, lhs, rhs).as<TSD<Str, TS<Int>>>();
        }
    };

    struct MergeThreeTsdGraph
    {
        static constexpr auto name = "merge_three_tsd_graph";

        static Port<TSD<Str, TS<Int>>> compose(Wiring &w, Port<TSD<Str, TS<Int>>> first,
                                               Port<TSD<Str, TS<Int>>> second,
                                               Port<TSD<Str, TS<Int>>> third)
        {
            return wire<stdlib::merge>(w, first, second, third).as<TSD<Str, TS<Int>>>();
        }
    };

    struct MergeFourTsdGraph
    {
        static constexpr auto name = "merge_four_tsd_graph";

        static Port<TSD<Str, TS<Int>>> compose(Wiring &w, Port<TSD<Str, TS<Int>>> first,
                                               Port<TSD<Str, TS<Int>>> second,
                                               Port<TSD<Str, TS<Int>>> third,
                                               Port<TSD<Str, TS<Int>>> fourth)
        {
            return wire<stdlib::merge>(w, first, second, third, fourth).as<TSD<Str, TS<Int>>>();
        }
    };

    struct IfTrueRouteGraph
    {
        static constexpr auto name = "if_true_route_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> condition, Port<TS<Int>> ts)
        {
            auto routed = wire<stdlib::if_, IfIntRefBundle>(w, condition, ts).as<IfIntRefBundle>();
            return wire<stdlib::getitem_>(w, routed, Str{"true"}).as<TS<Int>>();
        }
    };

    struct IfFalseRouteGraph
    {
        static constexpr auto name = "if_false_route_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> condition, Port<TS<Int>> ts)
        {
            auto routed = wire<stdlib::if_, IfIntRefBundle>(w, condition, ts).as<IfIntRefBundle>();
            return wire<stdlib::getitem_>(w, routed, Str{"false"}).as<TS<Int>>();
        }
    };

    struct DereferenceDirectRefBundleGraph
    {
        static constexpr auto name = "dereference_direct_ref_bundle_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> condition,
                                     Port<TS<Int>> ts)
        {
            auto routed =
                wire<stdlib::if_, IfIntRefBundle>(w, condition, ts)
                    .as<IfIntRefBundle>();
            auto fields = wire<stdlib::dereference>(w, routed);
            if (fields.erased().schema != ts_type<IfIntRefBundle>())
            {
                throw std::logic_error(
                    "direct TSB dereference did not normalize interior REF fields");
            }
            return wire<stdlib::getitem_>(w, fields, Str{"true"})
                .as<TS<Int>>();
        }
    };

    struct DereferenceDirectRefListGraph
    {
        static constexpr auto name = "dereference_direct_ref_list_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> condition,
                                     Port<TS<Int>> ts)
        {
            auto routed =
                wire<stdlib::if_, IfIntRefBundle>(w, condition, ts)
                    .as<IfIntRefBundle>();
            auto true_branch = wire<stdlib::getitem_>(w, routed, Str{"true"})
                                   .as<REF<TS<Int>>>();
            auto false_branch =
                wire<stdlib::getitem_>(w, routed, Str{"false"})
                    .as<REF<TS<Int>>>();
            auto direct = stdlib::to_tsl<IntTslPairReferences>(
                w, true_branch, false_branch);
            auto elements = wire<stdlib::dereference>(w, direct);
            if (elements.erased().schema != ts_type<IntTslPairReferences>())
            {
                throw std::logic_error(
                    "direct TSL dereference did not normalize interior REF elements");
            }
            return tsl_element(elements.as<IntTslPairReferences>(), 0)
                .as<TS<Int>>();
        }
    };

    struct SampleIfTrueRouteGraph
    {
        static constexpr auto name = "sample_if_true_route_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> condition, Port<TS<Int>> ts)
        {
            auto routed = wire<stdlib::if_, IfIntRefBundle>(w, condition, ts).as<IfIntRefBundle>();
            auto signal = wire<stdlib::getitem_>(w, routed, Str{"true"}).as<TS<Int>>();
            auto one = wire<stdlib::const_, TS<Int>>(w, Int{1});
            return wire<stdlib::sample>(w, signal, one).as<TS<Int>>();
        }
    };

    /** The passive twin of SampleIfTrueRouteGraph: the if_-routed branch is
        the PASSIVELY sampled input and a separate trigger drives sample —
        the C++ public-wiring pin for passive reads following reference
        retargets (mirrors test_passive_read_follows_reference_retarget;
        review finding on #495). */
    struct SamplePassiveRoutedGraph
    {
        static constexpr auto name = "sample_passive_routed_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> condition, Port<TS<Int>> ts,
                                     Port<TS<Bool>> trigger)
        {
            auto routed = wire<stdlib::if_, IfIntRefBundle>(w, condition, ts).as<IfIntRefBundle>();
            auto branch = wire<stdlib::getitem_>(w, routed, Str{"true"}).as<TS<Int>>();
            return wire<stdlib::sample>(w, trigger, branch).as<TS<Int>>();
        }
    };

    struct IfTrueTsdFilterGraph
    {
        static constexpr auto name = "if_true_tsd_filter_graph";

        static Port<IntTsd> compose(Wiring &w, Port<IntTsd> tsd, Port<TS<Bool>> condition)
        {
            auto routed = wire<stdlib::if_, IfIntTsdRefBundle>(w, condition, tsd).as<IfIntTsdRefBundle>();
            auto branch = wire<stdlib::getitem_>(w, routed, Str{"true"}).as<IntTsd>();
            auto enabled = wire<stdlib::const_, TS<Bool>>(w, Bool{true});
            return wire<stdlib::filter_>(w, enabled, branch).as<IntTsd>();
        }
    };

    struct IfTrueTsdKeySetGraph
    {
        static constexpr auto name = "if_true_tsd_key_set_graph";

        static Port<TSS<Int>> compose(Wiring &w, Port<IntTsd> tsd, Port<TS<Bool>> condition)
        {
            auto routed = wire<stdlib::if_, IfIntTsdRefBundle>(w, condition, tsd).as<IfIntTsdRefBundle>();
            auto branch = wire<stdlib::getitem_>(w, routed, Str{"true"}).as<IntTsd>();
            return wire<stdlib::keys_>(w, branch).as<TSS<Int>>();
        }
    };

    // The first source goes away while ``condition`` is false.
    struct MergeRoutedSetGraph
    {
        static constexpr auto name = "merge_routed_set_graph";

        static Port<TSS<Int>> compose(Wiring &w, Port<IntTsd> tsd, Port<TS<Bool>> condition, Port<TSS<Int>> other)
        {
            return wire<stdlib::merge>(w, wire<IfTrueTsdKeySetGraph>(w, tsd, condition), other).as<TSS<Int>>();
        }
    };

    // The first source of the set operator is ``a`` or ``b``.
    template <typename Operator>
    struct SelectedSetGraph
    {
        static constexpr auto name = "selected_set_graph";

        static Port<TSS<Int>> compose(Wiring &w, Port<TS<Bool>> first, Port<TSS<Int>> a, Port<TSS<Int>> b,
                                      Port<TSS<Int>> other)
        {
            auto selected = wire<stdlib::if_then_else>(w, first, a, b).as<TSS<Int>>();
            return wire<Operator>(w, selected, other).template as<TSS<Int>>();
        }
    };

    // The members of ``ts``, or no value at all while ``live`` is false. The
    // output is cleared in place: its consumers are not re-pointed.
    struct ClearableSet
    {
        static constexpr auto name = "clearable_set";

        static void eval(In<"ts", TSS<Int>> ts, In<"live", TS<Bool>> live, Out<TSS<Int>> out, DateTime now)
        {
            TSSOutputView &erased = out;
            if (!live.value())
            {
                static_cast<void>(erased.TSOutputTypedView<TSSOutputView>::begin_mutation(now).invalidate());
                return;
            }
            auto                mutation = erased.begin_mutation(now);
            const TSSInputView &source   = ts;
            for (const ValueView &key : source.removed()) { static_cast<void>(mutation.remove(key)); }
            for (const ValueView &key : source.values()) { static_cast<void>(mutation.add(key)); }
        }
    };

    template <typename Operator>
    struct ClearedSetGraph
    {
        static constexpr auto name = "cleared_set_graph";

        static Port<TSS<Int>> compose(Wiring &w, Port<TSS<Int>> lhs, Port<TSS<Int>> rhs, Port<TS<Bool>> live)
        {
            return wire<Operator>(w, lhs, wire<ClearableSet>(w, rhs, live)).template as<TSS<Int>>();
        }
    };

    template <typename Operator, bool PassiveLhs, typename T = Int>
    struct PassiveSetGraph
    {
        static constexpr auto name = "passive_set_graph";

        static Port<TSS<T>> compose(Wiring &w, Port<TSS<T>> lhs, Port<TSS<T>> rhs)
        {
            if constexpr (PassiveLhs) { return wire<Operator>(w, passive(lhs), rhs).template as<TSS<T>>(); }
            else { return wire<Operator>(w, lhs, passive(rhs)).template as<TSS<T>>(); }
        }
    };

    // The members a set operator reads in a last cycle that applies the given
    // changes to two sets of ``size`` members that share half of them: a run
    // with that cycle, less a run in which nothing ticks. ``none`` is no change.
    template <typename Evaluate>
    std::size_t member_reads(Evaluate evaluate, std::int64_t size, std::optional<Value> lhs, std::optional<Value> rhs)
    {
        const auto range = [](std::int64_t from, std::int64_t to) {
            std::vector<CountedMember> members;
            for (std::int64_t value = from; value < to; ++value) { members.emplace_back(value); }
            return set_delta<CountedMember>(std::move(members), {});
        };
        const auto reads = [&](std::optional<Value> x, std::optional<Value> y) {
            const std::vector<std::optional<Value>> xs{range(0, size), std::move(x)};
            const std::vector<std::optional<Value>> ys{range(size / 2, size + size / 2), std::move(y)};
            CountedMember::reads = 0;
            static_cast<void>(evaluate(xs, ys));
            return CountedMember::reads;
        };
        return reads(std::move(lhs), std::move(rhs)) - reads(std::nullopt, std::nullopt);
    }

    std::vector<CountedMember> counted(std::int64_t value) { return {CountedMember{value}}; }

    struct CreateInvalidTsdChild
    {
        static constexpr auto name = "create_invalid_tsd_child";

        static void eval(In<"erase", TS<Bool>> erase, Out<IntTsd> out)
        {
            static_cast<void>(out.at(Int{9}));
            if (erase.value()) { static_cast<void>(out.erase(Int{9})); }
        }
    };

    struct InvalidTsdChildUnbindGraph
    {
        static constexpr auto name = "invalid_tsd_child_unbind_graph";

        static Port<IntTsd> compose(Wiring &w, Port<TS<Bool>> erase, Port<TS<Bool>> condition)
        {
            auto source = wire<CreateInvalidTsdChild>(w, erase).as<IntTsd>();
            auto routed = wire<stdlib::if_, IfIntTsdRefBundle>(w, condition, source).as<IfIntTsdRefBundle>();
            auto branch = wire<stdlib::getitem_>(w, routed, Str{"true"}).as<IntTsd>();
            auto enabled = wire<stdlib::const_, TS<Bool>>(w, Bool{true});
            return wire<stdlib::filter_>(w, enabled, branch).as<IntTsd>();
        }
    };

    struct RouteByIndexSlotTwoGraph
    {
        static constexpr auto name = "route_by_index_slot_two_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> index, Port<TS<Int>> ts)
        {
            auto routed = wire<stdlib::route_by_index, RoutedIntRefList>(w, index, ts).as<RoutedIntRefList>();
            return tsl_element(routed, 2).as<TS<Int>>();
        }
    };

    /** route_by_index consumed as a whole list of values: the consumer's children
        follow each child reference, so re-routing rebinds them. */
    struct RouteByIndexWholeListGraph
    {
        static constexpr auto name = "route_by_index_whole_list_graph";

        static Port<TSL<TS<Int>, 2>> compose(Wiring &w, Port<TS<Int>> index, Port<TS<Int>> ts)
        {
            return wire<stdlib::route_by_index, TSL<REF<TS<Int>>, 2>>(w, index, ts).as<TSL<TS<Int>, 2>>();
        }
    };

    struct RouteByIndexElementOneGraph
    {
        static constexpr auto name = "route_by_index_element_one_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> index, Port<TS<Int>> ts)
        {
            auto routed = wire<stdlib::route_by_index, TSL<REF<TS<Int>>, 2>>(w, index, ts).as<TSL<REF<TS<Int>>, 2>>();
            return tsl_element(routed, 1).as<TS<Int>>();
        }
    };

    /** if_ consumed as a whole bundle of values: both fields re-route together. */
    struct IfWholeBundleGraph
    {
        static constexpr auto name = "if_whole_bundle_graph";
        using Values = UnNamedTSB<Field<"true", TS<Int>>, Field<"false", TS<Int>>>;

        static Port<Values> compose(Wiring &w, Port<TS<Bool>> condition, Port<TS<Int>> ts)
        {
            return wire<stdlib::if_, IfIntRefBundle>(w, condition, ts).as<Values>();
        }
    };

    struct DynamicTslGetitemGraph
    {
        static constexpr auto name = "dynamic_tsl_getitem_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<IntTslPair> ts, Port<TS<Int>> key)
        {
            return wire<stdlib::getitem_>(w, ts, key).as<TS<Int>>();
        }
    };

    struct ReadSelectedPosition
    {
        static void eval(In<"item", TS<Int>, InputValidity::Unchecked> item, In<"clock", TS<Int>>, Out<TS<Int>> out)
        {
            out.set(item.valid() ? item.value() : Int{-1});
        }
    };

    struct GrowingListSelection
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TSL<TS<Int>>> items, Port<TS<Int>> index, Port<TS<Int>> clock)
        {
            auto selected = wire<stdlib::getitem_>(w, items, index).as<TS<Int>>();
            return wire<ReadSelectedPosition>(w, selected, clock);
        }
    };

    struct DynamicTsdGetitemGraph
    {
        static constexpr auto name = "dynamic_tsd_getitem_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<IntTsd> ts, Port<TS<Int>> key)
        {
            return wire<stdlib::getitem_>(w, ts, key).as<TS<Int>>();
        }
    };

    struct StructuralTsdActivityProbe
    {
        static constexpr auto name = "structural_tsd_activity_probe";

        static void start(State<Int> invocations) { invocations.set(Int{0}); }

        static void eval(In<"ts", IntTsd, InputActivity::Structural, InputValidity::Unchecked>,
                         State<Int> invocations, Out<TS<Int>> out)
        {
            const Int next = invocations.get() + 1;
            invocations.set(next);
            out.set(next);
        }
    };

    struct StructuralTsdActivityGraph
    {
        static constexpr auto name = "structural_tsd_activity_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<IntTsd> ts)
        {
            return wire<StructuralTsdActivityProbe>(w, ts);
        }
    };

    struct ForwardTsdReference
    {
        static constexpr auto name = "forward_tsd_reference";

        static void eval(In<"ts", IntTsd> ts, Out<REF<IntTsd>> out)
        {
            out.set(ts.base().reference());
        }
    };

    struct StructuralLinkedTsdActivityGraph
    {
        static constexpr auto name = "structural_linked_tsd_activity_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<IntTsd> ts)
        {
            auto linked = wire<ForwardTsdReference>(w, ts).as<IntTsd>();
            return wire<StructuralTsdActivityProbe>(w, linked);
        }
    };

    struct TextToBytesGraph
    {
        static constexpr auto name = "text_to_bytes_graph";

        static Port<TS<Bytes>> compose(Wiring &w, Port<TS<Str>> ts)
        {
            return wire<stdlib::convert, TS<Bytes>>(w, ts);
        }
    };

    struct BytesToTextGraph
    {
        static constexpr auto name = "bytes_to_text_graph";

        static Port<TS<Str>> compose(Wiring &w, Port<TS<Bytes>> ts)
        {
            return wire<stdlib::convert, TS<Str>>(w, ts);
        }
    };

    struct AnyNumericRoundTripGraph
    {
        static constexpr auto name = "any_numeric_round_trip_graph";

        static Port<TS<Float>> compose(Wiring &w, Port<TS<Int>> ts)
        {
            auto boxed = wire<stdlib::convert, TS<AnyValue>>(w, ts);
            return wire<stdlib::convert, TS<Float>>(w, boxed);
        }
    };

    struct FloatToIntGraph
    {
        static constexpr auto name = "float_to_int_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Float>> ts)
        {
            return wire<stdlib::convert, TS<Int>>(w, ts).as<TS<Int>>();
        }
    };

    struct AnyFloatToIntGraph
    {
        static constexpr auto name = "any_float_to_int_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Float>> ts)
        {
            auto boxed = wire<stdlib::convert, TS<AnyValue>>(w, ts);
            return wire<stdlib::convert, TS<Int>>(w, boxed);
        }
    };

    struct AnyDateRoundTripGraph
    {
        static constexpr auto name = "any_date_round_trip_graph";

        static Port<TS<DateTime>> compose(Wiring &w, Port<TS<Date>> ts)
        {
            auto boxed = wire<stdlib::convert, TS<AnyValue>>(w, ts);
            return wire<stdlib::convert, TS<DateTime>>(w, boxed);
        }
    };

    struct DateTimeToDateGraph
    {
        static constexpr auto name = "date_time_to_date_graph";

        static Port<TS<Date>> compose(Wiring &w, Port<TS<DateTime>> ts)
        {
            return wire<stdlib::convert, TS<Date>>(w, ts).as<TS<Date>>();
        }
    };

    struct AnyDateTimeToDateGraph
    {
        static constexpr auto name = "any_date_time_to_date_graph";

        static Port<TS<Date>> compose(Wiring &w, Port<TS<DateTime>> ts)
        {
            auto boxed = wire<stdlib::convert, TS<AnyValue>>(w, ts);
            return wire<stdlib::convert, TS<Date>>(w, boxed);
        }
    };

    struct AnyMapSetSize
    {
        static constexpr auto name = "any_map_set_size";

        static void eval(In<"values", TS<Map<Str, AnyValue>>> values, Out<TS<Int>> out)
        {
            const auto map_value = values.base().value().as_map();
            const auto boxed = map_value.at(Value{Str{"values"}}.view()).as_any().get();
            out.set(static_cast<Int>(boxed.as_set().size()));
        }
    };

    struct ConvertTsbSetFieldToAnyMapGraph
    {
        static constexpr auto name = "convert_tsb_set_field_to_any_map_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TSS<Int>> values)
        {
            auto bundle = stdlib::to_tsb<SetFieldTsbBundle>(w, values);
            auto map = wire<stdlib::convert, TS<Map<Str, AnyValue>>>(w, bundle);
            return wire<AnyMapSetSize>(w, map);
        }
    };

    struct AnyCheckedDowncastGraph
    {
        static constexpr auto name = "any_checked_downcast_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> ts)
        {
            auto boxed = wire<stdlib::convert, TS<AnyValue>>(w, ts);
            return wire<stdlib::downcast_, TS<Int>>(w, boxed);
        }
    };

    struct AnyRejectedDowncastGraph
    {
        static constexpr auto name = "any_rejected_downcast_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Str>> ts)
        {
            auto boxed = wire<stdlib::convert, TS<AnyValue>>(w, ts);
            return wire<stdlib::downcast_, TS<Int>>(w, boxed);
        }
    };

    struct ConvertNestedTsdGraph
    {
        static constexpr auto name = "convert_nested_tsd_graph";

        static Port<TSD<Str, TSD<Int, TS<Int>>>> compose(
            Wiring &w, Port<TS<Str>> key, Port<TSD<Int, TS<Int>>> values)
        {
            return wire<stdlib::convert, TSD<Str, TSD<Int, TS<Int>>>>(w, key, values);
        }
    };

    struct TripleValue
    {
        static constexpr auto name = "triple_value";
        [[nodiscard]] static Int apply(Int value) { return value * 3; }
    };

    struct AddValues
    {
        static constexpr auto name = "add_values";
        [[nodiscard]] static Int apply(Int lhs, Int rhs) { return lhs + rhs; }
    };

    struct CaptureValue
    {
        static constexpr auto name = "capture_value";
        inline static Int captured = 0;

        [[nodiscard]] static Int apply(Int value)
        {
            captured = value;
            return value;
        }
    };

    struct SameParity
    {
        static constexpr auto name = "same_parity";
        [[nodiscard]] static Bool apply(Int lhs, Int rhs) { return lhs % 2 == rhs % 2; }
    };

    struct AtLeastThree
    {
        static constexpr auto name = "at_least_three";
        [[nodiscard]] static Bool apply(Int value) { return value >= 3; }
    };

    struct ApplyValueCallableGraph
    {
        static constexpr auto name = "apply_value_callable_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> ts)
        {
            auto callable = wire<stdlib::const_, TS<ValueCallable>>(w, value_fn<TripleValue>());
            return wire<stdlib::apply_op, TS<Int>>(w, callable, ts);
        }
    };

    struct CallValueCallableGraph
    {
        static constexpr auto name = "call_value_callable_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> ts)
        {
            auto callable = wire<stdlib::const_, TS<ValueCallable>>(w, value_fn<CaptureValue>());
            wire<stdlib::call_op>(w, callable, ts);
            return ts;
        }
    };

    struct ApplyVariadicValueCallableGraph
    {
        static constexpr auto name = "apply_variadic_value_callable_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> lhs,
                                     Port<TS<Int>> rhs)
        {
            auto callable = wire<stdlib::const_, TS<ValueCallable>>(w, value_fn<AddValues>());
            return wire<stdlib::apply_op, TS<Int>>(w, callable, lhs, rhs);
        }
    };

}  // namespace

TEST_CASE("std operators: direct set and dictionary invalidation does not reset consumers", "[stdlib][keyed-reset]")
{
    stdlib::register_standard_operators();
    const auto check_members = []<typename Members>() {
        const auto actions = values<Int>(none, 0, none, -1, -1, none, 1, none, 2, none);
        const EvalNodeRunOptions options{.end_time = MIN_ST + 10 * MIN_TD};
        const auto check_window = [&]<bool Duration>() {
            // WindowSnapshot returns size * 100 + sum, so 360 retains prices 10, 20 and 30.
            CHECK_OUTPUT((eval_node_with_options<KeyedResetWindow<Members, Duration>>(
                             options, actions, values<Int>(4, 10, 20, 30, none, none, none, 40, 50, 60))),
                         values<Int>(104, 110, 230, 360, none, none, 0, 140, 150, 310));
            CHECK_OUTPUT((eval_node_with_options<KeyedResetWindow<Members, Duration>>(
                             options, actions, values<Int>(4, 10, 20, none, none, 30, none, 40, 50, 60))),
                         values<Int>(104, 110, 230, none, none, 360, 0, 140, 150, 310));
        };
        check_window.template operator()<false>();
        check_window.template operator()<true>();

        const auto changes = values<Int>(none, 0, none, -1, -1, none, 1, none);
        CHECK_OUTPUT(eval_node<KeyedResetModified<Members>>(changes),
                     values<Bool>(false, true, false, false, none, none, true, false));
        CHECK_OUTPUT(eval_node<KeyedResetTake<Members>>(changes, values<Int>(4, 10, 20, 30, none, 40, none, 50)),
                     values<Int>(4, 10, none, none, none, none, none, 50));
    };
    SECTION("set") { check_members.template operator()<TSS<Int>>(); }
    SECTION("dictionary") { check_members.template operator()<TSD<Int, TS<Int>>>(); }
}

TEST_CASE("std operators: add_ selects the int implementation for TS<Int> operands")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<stdlib::add_>(values<Int>(1, 2, 3), values<Int>(10, 20, 30)), values<Int>(11, 22, 33));
}

TEST_CASE("std operators: a converted dictionary's keys do not wait for the value")
{
    stdlib::register_standard_operators();

    // The dictionary's STRUCTURE follows the KEYS. With a key but no value the
    // key is still present -- the entry simply has no value yet. Released
    // hgraph reaches this by taking the value as a ``REF``, which is valid
    // before its target has ticked; ours takes the value unchecked.
    CHECK_OUTPUT(eval_node<ConvertKeyValueToDictSizeGraph>(values<Str>(none, Str{"c"}),
                                                           values<Int>(none, none)),
                 values<Int>(none, 1));
}

TEST_CASE("std operators: a key-only conversion leaves the entry without a value")
{
    stdlib::register_standard_operators();

    // The dictionary ticks (it gained a key) but the entry carries nothing, so
    // the delta names no value for it.
    CHECK_OUTPUT(eval_node<ConvertKeyValueToDictGraph>(values<Str>(none, Str{"c"}),
                                                       values<Int>(none, none)),
                 values<Value>(none, dict_delta<Str, TS<Int>>({})));
}

TEST_CASE("std operators: the entry fills in when its value finally arrives")
{
    stdlib::register_standard_operators();

    // Read the DICTIONARY, not its size: len_ stays 1 whether or not the value
    // is installed, so a size-only assertion cannot see the value arrive at all
    // (review). The delta must name the key and carry 7.
    CHECK_OUTPUT(eval_node<ConvertKeyValueToDictGraph>(values<Str>(none, Str{"c"}, none),
                                                       values<Int>(none, none, 7)),
                 values<Value>(none,
                               dict_delta<Str, TS<Int>>({}),
                               dict_delta<Str, TS<Int>>({{"c", 7}})));

    // The size is still worth pinning beside it: the key appears on the key
    // tick and does not move when the value lands.
    CHECK_OUTPUT(eval_node<ConvertKeyValueToDictSizeGraph>(values<Str>(none, Str{"c"}, none),
                                                           values<Int>(none, none, 7)),
                 values<Int>(none, 1, none));
}

TEST_CASE("std operators: a converted entry ticks again when its value re-sends")
{
    stdlib::register_standard_operators();

    // Released hgraph holds a REF to the value in every entry, so an entry
    // ticks exactly when the referenced output does -- a re-send of the value
    // it already carries included. Copying the value here must follow the same
    // tick, or a graph reading the dictionary stalls on the second send
    // (parity #909 and siblings).
    CHECK_OUTPUT(eval_node<ConvertKeyValueToDictGraph>(values<Str>(Str{"b"}, none),
                                                       values<Int>(19, 19)),
                 values<Value>(dict_delta<Str, TS<Int>>({{"b", 19}}),
                               dict_delta<Str, TS<Int>>({{"b", 19}})));

    // The other direction stays elided: the node ran because the KEY re-sent
    // the key it already had, and an entry whose value did not move is not
    // news. Released hgraph agrees -- re-setting the same reference is no
    // change there either.
    CHECK_OUTPUT(eval_node<ConvertKeyValueToDictGraph>(values<Str>(Str{"b"}, Str{"b"}),
                                                       values<Int>(19, none)),
                 values<Value>(dict_delta<Str, TS<Int>>({{"b", 19}}), none));
}

TEST_CASE("std operators: a converted dictionary entry may be a whole nested dictionary")
{
    stdlib::register_standard_operators();

    // Released hgraph declares the value as REF[TIME_SERIES_TYPE], so any
    // time series may be the entry. Requiring a leaf rejected the nested
    // spelling at wiring, and the fuzzer that found it had to route around
    // through map_ (parity #818 item 2.7). A TSD entry also refuses a generic
    // whole-value write -- its child notifications run through TSParentLink --
    // so the copy goes through the dictionary mutation view.
    CHECK_OUTPUT(eval_node<ConvertKeyValueToNestedDictGraph>(
                     values<Str>(Str{"k"}),
                     values<Value>(dict_delta<Str, TS<Int>>({{"a", 1}}))),
                 values<Value>(dict_delta<Str, TSD<Str, TS<Int>>>(
                     {{"k", dict_delta<Str, TS<Int>>({{"a", 1}})}})));
}

TEST_CASE("std operators: nested conversion preserves structure without key-only reticks")
{
    stdlib::register_standard_operators();
    const auto empty_inner = dict_delta<Str, TS<Int>>({});
    const auto initial = dict_delta<Str, TSD<Str, TS<Int>>>({{"a", empty_inner}});
    const auto seven = dict_delta<Str, TSD<Str, TS<Int>>>(
        {{"a", dict_delta<Str, TS<Int>>({{"a", 7}})}});
    const auto keys = values<Str>(Str{"a"}, Str{"a"});
    CHECK_OUTPUT(eval_node<ConvertDoubleKeyValueGraph>(keys, values<Int>(none, none)),
                 values<Value>(initial, none));
    // An empty delta does not mean an empty dictionary: the inner key lives
    // with an invalid scalar child, and remains present on the silent cycle.
    CHECK_OUTPUT(eval_node<InspectDoubleConvertedKeyGraph>(keys, values<Int>(none, none)),
                 values<Int>(1, 2));
    CHECK_OUTPUT(eval_node<ConvertDoubleKeyValueGraph>(keys, values<Int>(none, 7)),
                 values<Value>(initial, seven));
    CHECK_OUTPUT(eval_node<ConvertDoubleKeyValueGraph>(keys, values<Int>(7, 7)),
                 values<Value>(seven, seven));
    CHECK_OUTPUT(eval_node<ConvertDoubleKeyValueGraph>(keys, values<Int>(7, none)),
                 values<Value>(seven, none));
    CHECK_OUTPUT(eval_node<ConvertDoubleKeyValueGraph>(
                     values<Str>(Str{"a"}, Str{"b"}), values<Int>(none, none)),
                 values<Value>(initial,
                     dict_delta<Str, TSD<Str, TS<Int>>>({{"b", empty_inner}}, {Str{"a"}})));
}

namespace
{
    template <typename From, typename To>
    struct CollectWithReset
    {
        static constexpr auto name = "collect_with_reset";

        static Port<To> compose(Wiring &w, Port<From> ts, Port<TS<Bool>> reset)
        {
            return wire<stdlib::collect, To>(w, ts, arg<"reset">(reset));
        }
    };

    struct CollectPairWithReset
    {
        static constexpr auto name = "collect_pair_with_reset";

        static Port<TSD<Int, TS<Int>>> compose(Wiring &w, Port<TS<HomogeneousTuple<Int>>> keys,
                                               Port<TS<HomogeneousTuple<Int>>> items, Port<TS<Bool>> reset)
        {
            return wire<stdlib::collect, TSD<Int, TS<Int>>>(w, keys, items, arg<"reset">(reset));
        }
    };

    /** {size: size * 10}, or an empty map for size 0. */
    struct SmallMap
    {
        static constexpr auto name = "small_map";

        static void eval(In<"size", TS<Int>> size, Out<TS<Map<Int, Int>>> out)
        {
            const Int   key   = size.value();
            const Value value = key == 0 ? int_map({}) : int_map({{key, key * 10}});
            static_cast<void>(out.begin_mutation(out.evaluation_time()).copy_value_from(value.view()));
        }
    };

    struct CollectSmallMapWithReset
    {
        static constexpr auto name = "collect_small_map_with_reset";

        static Port<TSD<Int, TS<Int>>> compose(Wiring &w, Port<TS<Int>> size, Port<TS<Bool>> reset)
        {
            return wire<stdlib::collect, TSD<Int, TS<Int>>>(w, wire<SmallMap>(w, size), arg<"reset">(reset));
        }
    };
}  // namespace

TEST_CASE("std operators: collecting an empty first value publishes an empty collection once")
{
    stdlib::register_standard_operators();
    using IntTuple = TS<HomogeneousTuple<Int>>;
    using IntDict  = TSD<Int, TS<Int>>;

    // The reset before the first value, and the one over a repeated empty
    // value, publish nothing.
    const auto reset  = values<Bool>(true, none, true, none);
    const auto tuples = values<Value>(none, int_tuple({}), int_tuple({}), int_tuple({7}));
    const auto sets   = values<Value>(none, set_delta<Int>({}, {}), none, set_delta<Int>({7}, {}));
    const auto dicts  = values<Value>(none, dict_delta<Int, TS<Int>>({}), none, dict_delta<Int, TS<Int>>({{7, 70}}));

    CHECK_OUTPUT((eval_node<CollectWithReset<IntTuple, TSS<Int>>>(tuples, reset)), sets);
    CHECK_OUTPUT((eval_node<CollectWithReset<TS<Set<Int>>, TSS<Int>>>(
                     values<Value>(none, int_set({}), int_set({}), int_set({7})), reset)),
                 sets);
    CHECK_OUTPUT((eval_node<CollectWithReset<TSS<Int>, TSS<Int>>>(sets, reset)), sets);
    CHECK_OUTPUT((eval_node<CollectWithReset<IntDict, IntDict>>(dicts, reset)), dicts);
    CHECK_OUTPUT(eval_node<CollectSmallMapWithReset>(values<Int>(none, 0, 0, 7), reset), dicts);
    // One side alone is not an empty pair of tuples.
    CHECK_OUTPUT(eval_node<CollectPairWithReset>(values<Value>(int_tuple({}), none, none, int_tuple({7})),
                                                 values<Value>(none, int_tuple({}), none, int_tuple({70})), reset),
                 dicts);
}

TEST_CASE("std operators: the named set spellings work over dictionaries")
{
    stdlib::register_standard_operators();

    // Released hgraph registers the whole named family over dictionaries as
    // well as sets. Only the BITWISE spellings reached the TSD binaries here,
    // so union(a, b) was rejected at wiring while bit_or(a, b) evaluated
    // (parity #818 item 2.3).
    const auto lhs = values<Value>(dict_delta<Str, TS<Int>>({{"a", 1}, {"c", 3}}));
    const auto rhs = values<Value>(dict_delta<Str, TS<Int>>({{"b", 2}, {"c", 4}}));

    CHECK_OUTPUT(eval_node<NamedSetOverDictsGraph<stdlib::union_>>(lhs, rhs),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a", 1}, {"b", 2}, {"c", 3}})));
    CHECK_OUTPUT(eval_node<NamedSetOverDictsGraph<stdlib::intersection_>>(lhs, rhs),
                 values<Value>(dict_delta<Str, TS<Int>>({{"c", 3}})));
    CHECK_OUTPUT(eval_node<NamedSetOverDictsGraph<stdlib::difference_>>(lhs, rhs),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a", 1}})));
    CHECK_OUTPUT(eval_node<NamedSetOverDictsGraph<stdlib::symmetric_difference_>>(lhs, rhs),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a", 1}, {"b", 2}})));

    // The fold is pairwise and n-ary, which is what upstream's three-input
    // answer shows.
    CHECK_OUTPUT(eval_node<UnionOverThreeDictsGraph>(
                     values<Value>(dict_delta<Str, TS<Int>>({{"a", 1}})),
                     values<Value>(dict_delta<Str, TS<Int>>({{"b", 2}})),
                     values<Value>(dict_delta<Str, TS<Int>>({{"c", 3}}))),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a", 1}, {"b", 2}, {"c", 3}})));
}

TEST_CASE("std operators: take accepts a duration as well as a count")
{
    stdlib::register_standard_operators();

    // The window opens at the SOURCE'S FIRST TICK rather than at graph start,
    // and the source passivates once it moves beyond the span -- upstream's
    // take_by_time, whose count spelling the count overload already had
    // (parity #818 item 2.4).
    CHECK_OUTPUT(eval_node<TakeByTimeGraph>(values<Int>(1, 2, 3, 4, 5)),
                 values<Int>(1, 2, 3, none, none));

    // Any other shape forwards the delta, for the same reason the count form
    // gives: a whole-value apply would re-publish unchanged entries.
    CHECK_OUTPUT(eval_node<TakeByTimeDictGraph>(
                     values<Value>(dict_delta<Str, TS<Int>>({{"a", 1}}),
                                   dict_delta<Str, TS<Int>>({{"b", 2}}),
                                   dict_delta<Str, TS<Int>>({{"c", 3}}))),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a", 1}}),
                               dict_delta<Str, TS<Int>>({{"b", 2}}), none));
}

TEST_CASE("std operators: identity conversion follows reference rebinding and value ticks")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<ConvertSelectedIntGraph>(
                     values<Bool>(true, none, false, none, true),
                     values<Int>(1, 2, none, none, none),
                     values<Int>(10, none, none, 20, none)),
                 values<Int>(1, 2, 10, 20, 2));
}

TEST_CASE("std operators: float to int conversion raises when the value does not fit")
{
    stdlib::register_standard_operators();

    constexpr Float two_63 = 0x1p63;
    const auto fits = values<Float>(2.7, -2.7, -two_63, std::nextafter(two_63, 0.0));
    const auto ints = values<Int>(2, -2, std::numeric_limits<Int>::min(), Int{9'223'372'036'854'774'784});
    CHECK_OUTPUT(eval_node<FloatToIntGraph>(fits), ints);
    CHECK_OUTPUT(eval_node<AnyFloatToIntGraph>(fits), ints);

    const Float inf = std::numeric_limits<Float>::infinity();
    for (const Float bad : {std::numeric_limits<Float>::quiet_NaN(), inf, -inf, 1e30, -1e30, two_63})
    {
        INFO(bad);
        CHECK_THROWS(eval_node<FloatToIntGraph>(values<Float>(bad)));
        CHECK_THROWS(eval_node<AnyFloatToIntGraph>(values<Float>(bad)));
    }
}

TEST_CASE("std operators: convert parses a string into a number")
{
    stdlib::register_standard_operators();

    // cast_(int, ts) lowers to convert, and released hgraph spells the body
    // tp(ts.value), so the accepted text is Python's: surrounding whitespace
    // and a sign are allowed, underscores only between digits, and a float
    // additionally takes inf/nan. Only the PARSING overload was missing --
    // an unparseable string already raised on both sides (parity #818 item
    // 2.5).
    CHECK_OUTPUT(eval_node<ParseStringToIntGraph>(
                     values<Str>(Str{"12"}, Str{" 12 "}, Str{"-3"}, Str{"+3"}, Str{"1_000"})),
                 values<Int>(12, 12, -3, 3, 1000));
    CHECK_OUTPUT(eval_node<ParseStringToFloatGraph>(
                     values<Str>(Str{"1.5"}, Str{"1e3"}, Str{"-2.5"}, Str{".5"})),
                 values<Float>(1.5, 1000.0, -2.5, 0.5));

    // bool of a string is emptiness, as Python has it.
    CHECK_OUTPUT(eval_node<StringToBoolGraph>(values<Str>(Str{"x"}, Str{""})),
                 values<bool>(true, false));

    // Everything Python rejects is still rejected.
    for (const Str &text : {Str{"1.5"}, Str{"x"}, Str{""}, Str{"0x10"}, Str{"_1"}, Str{"1_"}})
    {
        CHECK_THROWS(eval_node<ParseStringToIntGraph>(values<Str>(text)));
    }
    // A float rejects the same spellings bar its own literal. "0x10" is the
    // one the parser has to turn away itself: strtod reads a hex float and
    // Python's float() does not.
    for (const Str &text : {Str{"x"}, Str{""}, Str{"0x10"}, Str{"_1"}, Str{"1_"}, Str{"1.5.5"},
                            Str{"1e"}, Str{"."}})
    {
        CHECK_THROWS(eval_node<ParseStringToFloatGraph>(values<Str>(text)));
    }

    // The word's ends parse: the most negative Int has no positive
    // counterpart, so the SIGNED text is parsed rather than the magnitude
    // and then negated (review).
    CHECK_OUTPUT(eval_node<ParseStringToIntGraph>(
                     values<Str>(Str{"-9223372036854775808"}, Str{"9223372036854775807"})),
                 values<Int>(std::numeric_limits<Int>::min(), std::numeric_limits<Int>::max()));

    // Past them is the RULED deviation, not a gap: released hgraph reads the
    // literal into a Python unbounded integer, and this runtime raises rather
    // than carry Python integer semantics into the value layer (issue #810
    // item 4.7).
    CHECK_THROWS(eval_node<ParseStringToIntGraph>(values<Str>(Str{"9223372036854775808"})));

    // A float SATURATES instead, which is what Python's parser does:
    // float("1e400") is inf and float("1e-400") is 0.0, both representable.
    CHECK_OUTPUT(eval_node<ParseStringToFloatGraph>(
                     values<Str>(Str{"1e400"}, Str{"-1e400"}, Str{"1e-400"})),
                 values<Float>(std::numeric_limits<Float>::infinity(),
                               -std::numeric_limits<Float>::infinity(), 0.0));
}

TEST_CASE("std operators: convert round trips numeric values through native Any")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<AnyNumericRoundTripGraph>(values<Int>(1, -2, 3)),
                 values<Float>(1.0, -2.0, 3.0));
}

TEST_CASE("std operators: convert dispatches from native Any by its contained schema")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<AnyDateRoundTripGraph>(values<Date>(ymd(2024, 1, 2), ymd(2025, 12, 31))),
                 values<DateTime>(DateTime{sys_days{ymd(2024, 1, 2)}},
                                  DateTime{sys_days{ymd(2025, 12, 31)}}));
}

TEST_CASE("std operators: convert keys an arbitrary live time series")
{
    using namespace std::string_literals;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(
        eval_node<ConvertNestedTsdGraph>(
            values<Str>("a", none, "b", none),
            values<Value>(
                dict_delta<Int, TS<Int>>({{1, 10}}),
                dict_delta<Int, TS<Int>>({{1, 11}, {2, 20}}),
                none,
                dict_delta<Int, TS<Int>>({{2, 21}}))),
        values<Value>(
            dict_delta<Str, TSD<Int, TS<Int>>>(
                {{"a"s, dict_delta<Int, TS<Int>>({{1, 10}})}}),
            dict_delta<Str, TSD<Int, TS<Int>>>(
                {{"a"s, dict_delta<Int, TS<Int>>({{1, 11}, {2, 20}})}}),
            dict_delta<Str, TSD<Int, TS<Int>>>(
                {{"b"s, dict_delta<Int, TS<Int>>({{1, 11}, {2, 20}})}}, {"a"s}),
            dict_delta<Str, TSD<Int, TS<Int>>>(
                {{"b"s, dict_delta<Int, TS<Int>>({{2, 21}})}})));
}

TEST_CASE("std operators: convert TSB collection fields to object mappings")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<ConvertTsbSetFieldToAnyMapGraph>(
                     values<Value>(set_delta<Int>({1, 2}, {}), set_delta<Int>({3}, {}))),
                 values<Int>(2, 3));
}

TEST_CASE("std operators: downcast checks the value contained by native Any")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<AnyCheckedDowncastGraph>(values<Int>(1, -2, 3)),
                 values<Int>(1, -2, 3));
    CHECK_THROWS_WITH(
        eval_node<AnyRejectedDowncastGraph>(values<Str>("wrong")),
        Catch::Matchers::ContainsSubstring(
            "contained Any value does not match the requested type"));

    auto &registry = TypeRegistry::instance();
    const auto *text = scalar_type<Str>();
    const auto *source_schema = registry.list(text, 0, true);
    ListBuilder source_builder{
        ValuePlanFactory::instance().type_for(text), *source_schema};
    source_builder.push_back(Str{"user@example.com"});
    source_builder.push_back(Str{"token"});
    Value source = source_builder.build();

    const auto *target = registry.tuple({text, text});
    auto narrowed = stdlib::conversion_detail::checked_narrow_value(
        source.view(), target);
    REQUIRE(narrowed.has_value());
    CHECK(narrowed->schema() == target);
    CHECK(narrowed->as_tuple().at(0).checked_as<Str>() == "user@example.com");
    CHECK(narrowed->as_tuple().at(1).checked_as<Str>() == "token");

    CHECK_FALSE(stdlib::conversion_detail::checked_narrow_value(
        source.view(), registry.tuple({text, scalar_type<Int>()})).has_value());
}

TEST_CASE("std operators: apply invokes a native runtime value callable")
{
    stdlib::register_standard_operators();
    const auto names = OperatorRegistry::instance().registered_names();
    CHECK(std::ranges::find(names, std::string{stdlib::apply_op::name}) != names.end());
    CHECK_OUTPUT(eval_node<ApplyValueCallableGraph>(values<Int>(2, -3, 5)),
                 values<Int>(6, -9, 15));
}

TEST_CASE("std operators: call invokes a native runtime value callable for side effects")
{
    stdlib::register_standard_operators();
    CaptureValue::captured = 0;
    CHECK_OUTPUT(eval_node<CallValueCallableGraph>(values<Int>(2, 7)), values<Int>(2, 7));
    CHECK(CaptureValue::captured == 7);
}

TEST_CASE("std operators: apply packs multiple native runtime callable arguments")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<ApplyVariadicValueCallableGraph>(values<Int>(2, -3, 5),
                                                            values<Int>(4, 7, -2)),
                 values<Int>(6, 4, 3));
}

TEST_CASE("std operators: tuple subtraction accepts a native erased comparator")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT((eval_node<stdlib::sub_, TS<HomogeneousTuple<Int>>>(
                     values<Value>(int_tuple({1, 2, 3, 4, 5})), values<Int>(1),
                     value_fn<SameParity>())),
                 values<Value>(int_tuple({2, 4})));
}

TEST_CASE("std operators: scalar indexing resolves heterogeneous tuple elements")
{
    stdlib::register_standard_operators();
    const auto tuples = values<Value>(
        heterogeneous_tuple("one", 1), heterogeneous_tuple("two", 2));

    CHECK_OUTPUT(eval_node<HeterogeneousTupleFirstGraph>(tuples),
                 values<Str>("one", "two"));
    CHECK_OUTPUT(eval_node<HeterogeneousTupleLastGraph>(tuples),
                 values<Int>(1, 2));
}

TEST_CASE("std operators: emit preserves a transitive concrete Bundle leaf")
{
    stdlib::register_standard_operators();

    auto       &registry = TypeRegistry::instance();
    const auto *text = registry.value_type("str");
    const auto *event = scalar_descriptor<PolymorphicEvent>::value_meta();
    const auto *order_event = registry.bundle(
        "tests.emit", "OrderEvent",
        {{"event_id", text}, {"order_id", text}}, {event}, true);
    const auto *create_event = registry.bundle(
        "tests.emit", "CreateEvent",
        {{"event_id", text}, {"order_id", text}, {"payload", text}},
        {order_event});

    BundleBuilder create{ValuePlanFactory::instance().type_for(create_event)};
    create.set("event_id", Value{Str{"event"}});
    create.set("order_id", Value{Str{"order"}});
    create.set("payload", Value{Str{"created"}});
    const Value created = create.build();

    const auto event_binding = value_type_for_wiring(event);
    Value event_value{event_binding};
    event_binding.ops_ref().copy_assign_from(
        event_binding, event_value.begin_mutation().mutable_data(),
        created.binding(), created.view().data());
    ListBuilder events_builder{event_binding};
    events_builder.push_back_copy(event_value.view().data());
    ListStorage events_storage = events_builder.build_storage();
    const auto *events_schema =
        scalar_descriptor<HomogeneousTuple<PolymorphicEvent>>::value_meta();
    const Value events{
        compact_list_type(event_binding, *events_schema), &events_storage};

    CHECK_OUTPUT(
        (eval_node<stdlib::emit, TS<HomogeneousTuple<PolymorphicEvent>>>(
            values<Value>(events))),
        values<Value>(created));
}

TEST_CASE("std operators: and_ and or_ take the truth of a fixed tuple from its size")
{
    stdlib::register_standard_operators();
    using Pair = TS<HeterogeneousTuple>;

    const auto pair = values<Value>(heterogeneous_tuple("a", 1));
    CHECK_OUTPUT((eval_node<stdlib::and_, Pair, Pair>(pair, pair)), values<Bool>(true));
    CHECK_OUTPUT((eval_node<stdlib::or_, Pair, Pair>(pair, pair)), values<Bool>(true));
}

TEST_CASE("std operators: a TSS emit resolves its scalar output from the signature")
{
    stdlib::register_standard_operators();

    WiringArg input;
    input.kind = WiringArg::Kind::TimeSeries;
    input.port.schema = ts_type<TSS<Int>>();
    const std::array args{input};
    const auto resolved = OperatorRegistry::instance().resolve(
        "emit", std::span<const WiringArg>{args}, true, ts_type<TS<Int>>());
    REQUIRE(resolved.impl != nullptr);
    CHECK_FALSE(resolved.impl->default_resolver);

    CHECK_OUTPUT(
        eval_node<TypedTssEmitGraph>(
            values<Value>(set_delta<Int>({1, 2, 3}, {}), none,
                          set_delta<Int>({4}, {}))),
        values<Int>(1, 2, 3, 4));
}

TEST_CASE("std operators: TSB conversion preserves a nested concrete Bundle leaf")
{
    stdlib::register_standard_operators();

    const auto *leaf_schema = scalar_descriptor<PolymorphicExplainLeaf>::value_meta();
    BundleBuilder leaf{ValuePlanFactory::instance().type_for(leaf_schema)};
    leaf.set("symbol", Value{Str{"ABC"}});
    leaf.set("detail", Value{Str{"derived detail"}});

    const auto actual = eval_node<PolymorphicTsbToCompoundScalarGraph>(
        values<Float>(42.0), values<Value>(leaf.build()));

    REQUIRE(actual.size() == 1);
    REQUIRE(actual.front().has_value());
    const auto price = actual.front()->view().as_bundle();
    CHECK(price.field("value").checked_as<Float>() == 42.0);
    const auto explain = price.field("explain").concrete();
    REQUIRE(explain.schema() == leaf_schema);
    CHECK(explain.as_bundle().field("symbol").checked_as<Str>() == Str{"ABC"});
    CHECK(explain.as_bundle().field("detail").checked_as<Str>() ==
          Str{"derived detail"});
}

TEST_CASE("std operators: keyed emit preserves a concrete Bundle leaf")
{
    stdlib::register_standard_operators();

    auto       &registry = TypeRegistry::instance();
    const auto *text = registry.value_type("str");
    const auto *event = scalar_descriptor<PolymorphicEvent>::value_meta();
    const auto *order_event = registry.bundle(
        "tests.emit", "OrderEvent",
        {{"event_id", text}, {"order_id", text}}, {event}, true);
    const auto *create_event = registry.bundle(
        "tests.emit", "CreateEvent",
        {{"event_id", text}, {"order_id", text}, {"payload", text}},
        {order_event});

    BundleBuilder create{ValuePlanFactory::instance().type_for(create_event)};
    create.set("event_id", Value{Str{"event"}});
    create.set("order_id", Value{Str{"order"}});
    create.set("payload", Value{Str{"created"}});
    const Value created = create.build();

    const auto realization = TypeRealizationSnapshot::capture(registry);
    TypeRealizationScope realization_scope{realization.get()};
    const auto key_binding = realization->type_for(text);
    const auto event_binding = realization->type_for(event);
    Value event_value{event_binding};
    event_binding.ops_ref().copy_assign_from(
        event_binding, event_value.begin_mutation().mutable_data(),
        created.binding(), created.view().data());

    SetBuilder removed{key_binding};
    MapBuilder modified{key_binding, event_binding};
    const Str key{"order"};
    modified.set_item_copy(&key, event_value.view().data());
    const auto *delta_schema = ts_type<PolymorphicEventDict>()->delta_value_schema;
    BundleBuilder delta{realization->type_for(delta_schema)};
    delta.set("removed", removed.build());
    delta.set("modified", modified.build());

    const Value input_delta = delta.build();
    CHECK_OUTPUT((eval_node<stdlib::len_, PolymorphicEventDict>(
                     values<Value>(input_delta))),
                 values<Int>(1));
    const auto actual = eval_node<PolymorphicEventDictEmitGraph>(
        values<Value>(input_delta));

    REQUIRE(actual.size() == 1);
    REQUIRE(actual.front().has_value());
    const auto fields = actual.front()->view().as_indexed_view();
    REQUIRE(fields.size() == 2);
    CHECK(fields.at(0).checked_as<Str>() == Str{"order"});
    const auto concrete = fields.at(1).concrete();
    REQUIRE(concrete.schema() == create_event);
    const auto event_fields = concrete.as_bundle();
    CHECK(event_fields.at("event_id").checked_as<Str>() == Str{"event"});
    CHECK(event_fields.at("order_id").checked_as<Str>() == Str{"order"});
    CHECK(event_fields.at("payload").checked_as<Str>() == Str{"created"});
}

TEST_CASE("std operators: keyed emit preserves an unset polymorphic field")
{
    // emit(TSD) assembles its {key, value} bundle with a BundleBuilder over
    // the output's published binding, and that binding is GRAPH-LOCAL while
    // the Value the builder allocates is the external owner it publishes.
    // Writing the fields through one realization and reading them back
    // through the other leaves a polymorphic field tagged with a record the
    // reader's closed-Bundle entry has never seen. An UNSET field typed as
    // the declared base is what exposes it: it stays on the base rather than
    // being replaced by a concrete leaf, so its realization is what has to
    // survive the round trip.
    stdlib::register_standard_operators();

    auto       &registry = TypeRegistry::instance();
    const auto *integer = registry.value_type("int");
    const auto *text     = registry.value_type("str");
    const auto *event    = scalar_descriptor<UnsetPolymorphicEvent>::value_meta();
    const auto *detail   = registry.named_bundle("tests.emit_unset", "Detail");
    REQUIRE(detail != nullptr);
    const auto *child_event = registry.bundle(
        "tests.emit_unset", "ChildEvent",
        {{"value", integer}, {"detail", detail}}, {event});

    // `detail` is deliberately never set.
    BundleBuilder child{ValuePlanFactory::instance().type_for(child_event)};
    child.set("value", Value{Int{7}});
    const Value created = child.build();

    const auto realization = TypeRealizationSnapshot::capture(registry);
    TypeRealizationScope realization_scope{realization.get()};
    const auto key_binding   = realization->type_for(text);
    const auto event_binding = realization->type_for(event);
    Value      event_value{event_binding};
    event_binding.ops_ref().copy_assign_from(
        event_binding, event_value.begin_mutation().mutable_data(),
        created.binding(), created.view().data());

    SetBuilder removed{key_binding};
    MapBuilder modified{key_binding, event_binding};
    const Str  key{"order"};
    modified.set_item_copy(&key, event_value.view().data());
    const auto *delta_schema =
        ts_type<UnsetPolymorphicEventDict>()->delta_value_schema;
    BundleBuilder delta{realization->type_for(delta_schema)};
    delta.set("removed", removed.build());
    delta.set("modified", modified.build());

    const auto actual = eval_node<UnsetPolymorphicEventDictEmitGraph>(
        values<Value>(delta.build()));

    REQUIRE(actual.size() == 1);
    REQUIRE(actual.front().has_value());
    const auto fields = actual.front()->view().as_indexed_view();
    REQUIRE(fields.size() == 2);
    CHECK(fields.at(0).checked_as<Str>() == Str{"order"});
    // The concrete leaf survives ...
    const auto concrete = fields.at(1).concrete();
    REQUIRE(concrete.schema() == child_event);
    const auto event_fields = concrete.as_bundle();
    CHECK(event_fields.at("value").checked_as<Int>() == Int{7});
    // ... and the unset polymorphic field is still unset, not dropped and
    // not filled with a default leaf.
    CHECK_FALSE(event_fields.at("detail").has_value());
}

TEST_CASE("std operators preserve concrete Bundle leaves across owned container transfers")
{
    stdlib::register_standard_operators();

    auto       &registry = TypeRegistry::instance();
    const auto *text = registry.value_type("str");
    const auto *event = scalar_descriptor<PolymorphicEvent>::value_meta();
    const auto *heartbeat_schema = registry.bundle(
        "tests.emit", "HeartbeatEvent", {{"event_id", text}}, {event});
    const auto *order_event = registry.bundle(
        "tests.emit", "OrderEvent",
        {{"event_id", text}, {"order_id", text}}, {event}, true);
    const auto *create_schema = registry.bundle(
        "tests.emit", "CreateEvent",
        {{"event_id", text}, {"order_id", text}, {"payload", text},
         {"details_a", text}, {"details_b", text},
         {"details_c", text}, {"details_d", text}},
        {order_event});

    const auto exercise = [&](bool pooled) {
        INFO("polymorphic container storage " << (pooled ? "pooled" : "inline"));
        GlobalState graph_state;
        if (pooled) { set_pooled_compound_scalar_storage(graph_state.view()); }
        GlobalContext graph_context{graph_state};

        const TypeRealizationOptions options{
            .polymorphic_compound_storage =
                pooled ? PolymorphicCompoundStoragePolicy::Pooled
                       : PolymorphicCompoundStoragePolicy::Inline,
        };
        const auto realization = TypeRealizationSnapshot::capture(registry, options);
        TypeRealizationScope realization_scope{realization.get()};
        if (pooled)
        {
            REQUIRE(realization->inspect(event).representation ==
                    GraphValueRepresentation::PooledUnion);
        }

        BundleBuilder heartbeat_builder{
            realization->exact_type_for(heartbeat_schema)};
        heartbeat_builder.set("event_id", Value{Str{"heartbeat"}});
        const Value heartbeat_concrete = heartbeat_builder.build();

        BundleBuilder create_builder{realization->exact_type_for(create_schema)};
        create_builder.set("event_id", Value{Str{"event"}});
        create_builder.set("order_id", Value{Str{"order"}});
        create_builder.set("payload", Value{Str{"created"}});
        create_builder.set("details_a", Value{Str{"a"}});
        create_builder.set("details_b", Value{Str{"b"}});
        create_builder.set("details_c", Value{Str{"c"}});
        create_builder.set("details_d", Value{Str{"d"}});
        const Value created_concrete = create_builder.build();

        const auto event_binding = realization->type_for(event);
        const auto realize_event = [&](const Value &concrete) {
            Value value{event_binding};
            event_binding.ops_ref().copy_assign_from(
                event_binding, value.begin_mutation().mutable_data(),
                concrete.binding(), concrete.view().data());
            return value;
        };
        const Value heartbeat = realize_event(heartbeat_concrete);
        const Value created = realize_event(created_concrete);

        const auto check_event = [&](const ValueView &actual,
                                     const ValueTypeMetaData *schema,
                                     std::string_view event_id) {
            const auto concrete = actual.concrete();
            REQUIRE(concrete.schema() == schema);
            const auto fields = concrete.as_bundle();
            CHECK(fields.field("event_id").checked_as<Str>() == Str{event_id});
            if (schema == create_schema)
            {
                CHECK(fields.field("order_id").checked_as<Str>() == Str{"order"});
                CHECK(fields.field("payload").checked_as<Str>() == Str{"created"});
                CHECK(fields.field("details_a").checked_as<Str>() == Str{"a"});
                CHECK(fields.field("details_b").checked_as<Str>() == Str{"b"});
                CHECK(fields.field("details_c").checked_as<Str>() == Str{"c"});
                CHECK(fields.field("details_d").checked_as<Str>() == Str{"d"});
            }
        };
        const auto check_events = [&](const Value &actual,
                                      std::initializer_list<const ValueTypeMetaData *> schemas) {
            const auto values = actual.as_list();
            REQUIRE(values.size() == schemas.size());
            std::size_t index = 0;
            for (const auto *schema : schemas)
            {
                check_event(
                    values.at(index++), schema,
                    schema == heartbeat_schema ? "heartbeat" : "event");
            }
        };
        const auto make_events = [&](std::initializer_list<const Value *> values) {
            ListBuilder builder{event_binding};
            for (const Value *value : values)
            {
                builder.push_back_copy(value->view().data());
            }
            ListStorage storage = builder.build_storage();
            const auto *schema =
                scalar_descriptor<HomogeneousTuple<PolymorphicEvent>>::value_meta();
            return Value{compact_list_type(event_binding, *schema), &storage};
        };
        const auto make_event_map = [&]() {
            const auto key_binding = realization->type_for(text);
            MapBuilder builder{key_binding, event_binding};
            const Str heartbeat_key{"heartbeat"};
            const Str created_key{"created"};
            builder.set_item_copy(
                &heartbeat_key, heartbeat.view().data());
            builder.set_item_copy(&created_key, created.view().data());
            return builder.build();
        };

        const auto singleton = eval_node<PolymorphicEventSingletonTupleGraph>(
            values<Value>(heartbeat, created));
        REQUIRE(singleton.size() == 2);
        REQUIRE(singleton[0].has_value());
        check_events(*singleton[0], {heartbeat_schema});
        REQUIRE(singleton[1].has_value());
        check_events(*singleton[1], {create_schema});

        const auto singleton_set = eval_node<PolymorphicEventSingletonSetGraph>(
            values<Value>(heartbeat, created));
        REQUIRE(singleton_set.size() == 2);
        REQUIRE(singleton_set[0].has_value());
        REQUIRE(singleton_set[0]->as_set().size() == 1);
        const auto first_set_values = singleton_set[0]->as_set().values();
        check_event(
            *first_set_values.begin(), heartbeat_schema, "heartbeat");
        REQUIRE(singleton_set[1].has_value());
        REQUIRE(singleton_set[1]->as_set().size() == 1);
        const auto second_set_values = singleton_set[1]->as_set().values();
        check_event(
            *second_set_values.begin(), create_schema, "event");

        const Value heartbeat_tuple = make_events({&heartbeat});
        const Value created_tuple = make_events({&created});
        const auto added = eval_node<PolymorphicEventTupleAddGraph>(
            values<Value>(heartbeat_tuple), values<Value>(created_tuple));
        REQUIRE(added.size() == 1);
        REQUIRE(added.front().has_value());
        check_events(*added.front(), {heartbeat_schema, create_schema});

        const auto converted_map = eval_node<PolymorphicEventMapGraph>(
            values<Str>(Str{"heartbeat"}, Str{"created"}),
            values<Value>(heartbeat, created));
        REQUIRE(converted_map.size() == 2);
        REQUIRE(converted_map[0].has_value());
        check_event(
            converted_map[0]->as_map().at(Value{Str{"heartbeat"}}.view()),
            heartbeat_schema, "heartbeat");
        REQUIRE(converted_map[1].has_value());
        check_event(
            converted_map[1]->as_map().at(Value{Str{"created"}}.view()),
            create_schema, "event");

        const auto collected_map = eval_node<PolymorphicEventCollectMapGraph>(
            values<Str>(Str{"order"}, Str{"order"}),
            values<Value>(heartbeat, created));
        REQUIRE(collected_map.size() == 2);
        REQUIRE(collected_map[0].has_value());
        check_event(
            collected_map[0]->as_map().at(Value{Str{"order"}}.view()),
            heartbeat_schema, "heartbeat");
        REQUIRE(collected_map[1].has_value());
        check_event(
            collected_map[1]->as_map().at(Value{Str{"order"}}.view()),
            create_schema, "event");

        const auto map_values = eval_node<PolymorphicEventMapValuesGraph>(
            values<Value>(make_event_map()));
        REQUIRE(map_values.size() == 1);
        REQUIRE(map_values.front().has_value());
        check_events(*map_values.front(), {heartbeat_schema, create_schema});

        const auto batched = eval_node<PolymorphicEventBatchGraph>(
            values<Bool>(false, true), values<Value>(heartbeat, created));
        REQUIRE(batched.size() == 2);
        CHECK_FALSE(batched[0].has_value());
        REQUIRE(batched[1].has_value());
        check_events(*batched[1], {heartbeat_schema, create_schema});

        const auto windowed = eval_node<PolymorphicEventWindowGraph>(
            values<Value>(heartbeat, created));
        REQUIRE(windowed.size() == 2);
        CHECK_FALSE(windowed[0].has_value());
        REQUIRE(windowed[1].has_value());
        const ValueView buffer =
            windowed[1]->as_bundle().field("buffer");
        REQUIRE(buffer.has_value());
        const auto buffer_values = buffer.as_list();
        REQUIRE(buffer_values.size() == 2);
        check_event(buffer_values.at(0), heartbeat_schema, "heartbeat");
        check_event(buffer_values.at(1), create_schema, "event");

        const auto decoded = eval_node<PolymorphicEventTupleFromJsonGraph>(
            values<Str>(Str{R"([
                {"__type__": "HeartbeatEvent", "event_id": "heartbeat"},
                {
                    "__type__": "CreateEvent",
                    "event_id": "event",
                    "order_id": "order",
                    "payload": "created",
                    "details_a": "a",
                    "details_b": "b",
                    "details_c": "c",
                    "details_d": "d"
                }
            ])"}));
        REQUIRE(decoded.size() == 1);
        REQUIRE(decoded.front().has_value());
        check_events(*decoded.front(), {heartbeat_schema, create_schema});
    };

    exercise(false);
    exercise(true);
}

TEST_CASE("window result nominal identity includes its element schema")
{
    const auto *integer = scalar_descriptor<Int>::value_meta();
    const auto *event = scalar_descriptor<PolymorphicEvent>::value_meta();

    const auto *integer_window =
        stdlib::stream_impl_detail::window_result_meta(integer);
    const auto *event_window =
        stdlib::stream_impl_detail::window_result_meta(event);

    REQUIRE(integer_window != event_window);
    CHECK(integer_window ==
          stdlib::stream_impl_detail::window_result_meta(integer));
    CHECK(event_window ==
          stdlib::stream_impl_detail::window_result_meta(event));
    CHECK(integer_window->name() == "WindowResult[int]");
    CHECK(event_window->name() == "WindowResult[tests.emit::Event]");
    REQUIRE(integer_window->field_count() == 2);
    REQUIRE(event_window->field_count() == 2);
    CHECK(integer_window->fields()[0].type->value_schema->element_type == integer);
    CHECK(event_window->fields()[0].type->value_schema->element_type == event);
}

TEST_CASE("std operators: len_ visits scalar tuple, set, and map values")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::len_, TS<HomogeneousTuple<Int>>>(
                     values<Value>(int_tuple({1, 2, 3}), int_tuple({4})))),
                 values<Int>(3, 1));
    CHECK_OUTPUT((eval_node<stdlib::len_, TS<Set<Int>>>(
                     values<Value>(int_set({1, 2, 2}), int_set({})))),
                 values<Int>(2, 0));
    CHECK_OUTPUT((eval_node<stdlib::len_, TS<Map<Int, Int>>>(
                     values<Value>(int_map({{1, 10}, {2, 20}}), int_map({{3, 30}})))),
                 values<Int>(2, 1));
}

TEST_CASE("stdlib nonthrowing schema helpers reject malformed compact kinds")
{
    using namespace hgraph;

    ValueTypeMetaData malformed{ValueTypeKind::Atomic, ValueTypeFlags::None, "malformed"};
    malformed.header.kind = static_cast<TypeKind>(ValueTypeKind::Optional) + 1;

    REQUIRE(stdlib::arithmetic_impl_detail::container_agg_element_meta<ValueTypeKind::Map>(&malformed) == nullptr);
    REQUIRE(stdlib::collection_impl_detail::nested_map_meta(&malformed) == nullptr);
}

TEST_CASE("std operators: add_ supports mixed numeric operands (int + float -> float)")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<stdlib::add_>(values<Int>(1, 2, 3), values<Float>(0.5, 1.5, 2.5)),
                 values<Float>(1.5, 3.5, 5.5));
}

TEST_CASE("std operators: add_ supports string concatenation")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<stdlib::add_>(values<Str>(Str{"a"}, Str{"h"}), values<Str>(Str{"b"}, Str{"g"})),
                 values<Str>(Str{"ab"}, Str{"hg"}));
}

TEST_CASE("std operators: add_ supports datetime + timedelta -> datetime")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<stdlib::add_>(values<DateTime>(dt(1'000'000), dt(2'000'000)),
                                         values<TimeDelta>(microseconds{500'000}, microseconds{1'500'000})),
                 values<DateTime>(dt(1'500'000), dt(3'500'000)));
}

namespace
{
    /** sum_ over a window with a MINIMUM period larger than what has
        arrived (parity #857). */
    struct SumOverMinWindowGraph
    {
        static constexpr auto name = "sum_over_min_window_graph";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> ts)
        {
            auto window = wire<stdlib::to_window>(w, ts, Int{2}, Int{2});
            return wire<stdlib::sum_>(w, window).as<TS<Int>>();
        }
    };

    /** The same window over the magnitudes of the samples. */
    struct SumOfAbsoluteTickWindow
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> ts)
        {
            auto window = wire<stdlib::to_window>(w, ts, Int{2}, Int{2});
            return wire<stdlib::sum_>(w, wire<stdlib::abs_>(w, window)).as<TS<Int>>();
        }
    };

    struct RunningSumWithReset
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> ts, Port<TS<Bool>> reset)
        {
            return wire<stdlib::sum_>(w, ts, arg<"reset">(reset)).as<TS<Int>>();
        }
    };

    struct SumOfIntPair
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> a, Port<TS<Int>> b)
        {
            using Pair = TSB<"SumOfIntPairBundle", Field<"a", TS<Int>>, Field<"b", TS<Int>>>;
            return wire<stdlib::sum_>(w, stdlib::to_tsb<Pair>(w, a, b)).as<TS<Int>>();
        }
    };

    /** The guard: mean over the same window still waits. */
    struct MeanOverMinWindowGraph
    {
        static constexpr auto name = "mean_over_min_window_graph";
        static Port<TS<Float>> compose(Wiring &w, Port<TS<Int>> ts)
        {
            auto window = wire<stdlib::to_window>(w, ts, Int{3}, Int{2});
            return wire<stdlib::mean>(w, window).as<TS<Float>>();
        }
    };

    /** sum_/mean over a FLOAT window: the recurrence upstream uses, where a
        full recompute answers a different number (parity #925/#927). */
    struct SumOverSingleFloatWindowGraph
    {
        static constexpr auto name = "sum_over_single_float_window_graph";
        static Port<TS<Float>> compose(Wiring &w, Port<TS<Float>> ts)
        {
            auto window = wire<stdlib::to_window>(w, ts, Int{1}, Int{1});
            return wire<stdlib::sum_>(w, window).as<TS<Float>>();
        }
    };

    struct SumOverFloatWindowGraph
    {
        static constexpr auto name = "sum_over_float_window_graph";
        static Port<TS<Float>> compose(Wiring &w, Port<TS<Float>> ts)
        {
            auto window = wire<stdlib::to_window>(w, ts, Int{5}, Int{1});
            return wire<stdlib::sum_>(w, window).as<TS<Float>>();
        }
    };

    /** The same float window under ``to_window``'s RESET, which released
        hgraph has no parameter for, so the recurrence has to reseed. */
    struct SumOverResettableFloatWindowGraph
    {
        static constexpr auto name = "sum_over_resettable_float_window_graph";
        static Port<TS<Float>> compose(Wiring &w, Port<TS<Float>> ts, Port<SIGNAL> reset)
        {
            auto window = wire<stdlib::to_window>(w, ts, Int{3}, Int{1}, reset);
            return wire<stdlib::sum_>(w, window).as<TS<Float>>();
        }
    };

    /** Replace a float window WHOLESALE, the RFC 0035 seam a push cannot
        reach: the aggregate standing from the old contents describes nothing
        in the new ones. */
    struct ReplaceFloatWindowNode
    {
        static constexpr auto name = "replace_float_window_node";

        static void eval(In<"ts", TS<Float>> ts, Out<TSW<Float, 3, 1>> out)
        {
            const Value contents =
                stdlib::make_list<Float>({ts.value(), ts.value() * 10.0});
            auto mutation = out.begin_mutation(out.evaluation_time());
            static_cast<void>(mutation.copy_value_from(contents.view()));
        }
    };

    struct SumOverReplacedFloatWindowGraph
    {
        static constexpr auto name = "sum_over_replaced_float_window_graph";
        static Port<TS<Float>> compose(Wiring &w, Port<TS<Float>> ts)
        {
            auto window = wire<ReplaceFloatWindowNode>(w, ts).as<TSW<Float, 3, 1>>();
            return wire<stdlib::sum_>(w, window).as<TS<Float>>();
        }
    };

    struct MeanOverFloatWindowGraph
    {
        static constexpr auto name = "mean_over_float_window_graph";
        static Port<TS<Float>> compose(Wiring &w, Port<TS<Float>> ts)
        {
            auto window = wire<stdlib::to_window>(w, ts, Int{5}, Int{1});
            return wire<stdlib::mean>(w, window).as<TS<Float>>();
        }
    };

    /** ``format_("{}", tsd)``: the whole dictionary through the placeholder,
        which is a different engine from ``str_``'s own overload. */
    struct FormatWholeDictGraph
    {
        static constexpr auto name = "format_whole_dict_graph";
        static Port<TS<Str>> compose(Wiring &w, Port<TSD<Str, TS<Int>>> ts)
        {
            return wire<stdlib::format_>(w, Str{"{}"}, ts).as<TS<Str>>();
        }
    };

    struct LenOverWindowGraph
    {
        static constexpr auto name = "len_over_window_graph";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> ts)
        {
            auto window = wire<stdlib::to_window>(w, ts, Int{3});
            return wire<stdlib::len_>(w, window).as<TS<Int>>();
        }
    };

    struct LenOverTslOfTssGraph
    {
        static constexpr auto name = "len_over_tsl_of_tss_graph";
        static Port<TS<Int>> compose(Wiring &w, Port<TSS<Int>> a, Port<TSS<Int>> b)
        {
            auto list = stdlib::to_tsl<TSL<TSS<Int>, 2>>(w, a, b);
            return wire<stdlib::len_>(w, list).as<TS<Int>>();
        }
    };
}  // namespace

TEST_CASE("std operators: sum over a window is a running sum below the minimum")
{
    stdlib::register_standard_operators();

    // sum_ carries no minimum-window gate: upstream's sum_tsw maintains a
    // running total from the first tick, so a window holding just [1] sums to
    // 1 even though its minimum is 2 (parity #857).
    CHECK_OUTPUT(eval_node<SumOverMinWindowGraph>(values<Int>(0)), values<Int>(0));
    CHECK_OUTPUT(eval_node<SumOverMinWindowGraph>(values<Int>(1, 2, 3)), values<Int>(1, 3, 5));
}

TEST_CASE("std operators: mean over a window still waits for the minimum")
{
    stdlib::register_standard_operators();

    // The guard for the above -- the gate is dropped for sum_ ONLY. An average
    // over fewer points than were asked for is not the average that was asked
    // for, and upstream says so with all_valid=("ts",) on mean_tsw.
    CHECK_OUTPUT(eval_node<MeanOverMinWindowGraph>(values<Int>(1, 2, 3, 4)),
                 values<Float>(none, 1.5, 2.0, 3.0));
}

TEST_CASE("std operators: a float window aggregate carries the running total")
{
    stdlib::register_standard_operators();

    // Upstream's sum_tsw and mean_tsw are recurrences over the previous
    // answer, the element just taken, and the one just evicted. Recomputing
    // the window instead answers a DIFFERENT number as soon as the additions
    // stop associating, and released hgraph's answers are what user code
    // already carries (parity #925/#927).

    // A window of one: 1.0 goes in, then leaves as the denormal arrives, so
    // the total lands on an exact zero the window contents cannot produce --
    // their sum is the denormal itself.
    CHECK_OUTPUT(eval_node<SumOverSingleFloatWindowGraph>(
                     values<Float>(1.0, -0x1.0p-126)),
                 values<Float>(1.0, 0.0));

    // A window of five, where the recompute and the recurrence differ in the
    // last place only.
    CHECK_OUTPUT(eval_node<SumOverFloatWindowGraph>(
                     values<Float>(14.69100284576416, 0.0, 0.0, -1.0, 0.0,
                                   9.999999960041972e-13)),
                 values<Float>(0x1.d61cb20000000p+3, 0x1.d61cb20000000p+3,
                               0x1.d61cb20000000p+3, 0x1.b61cb20000000p+3,
                               0x1.b61cb20000000p+3, -0x1.fffffffffdcd0p-1));

    // mean carries its own recurrence (previous mean times the previous
    // count, then the same add and evict), seeded by a full average on its
    // first evaluation.
    CHECK_OUTPUT(eval_node<MeanOverFloatWindowGraph>(
                     values<Float>(14.69100284576416, 0.0, 0.0, -1.0, 0.0,
                                   9.999999960041972e-13)),
                 values<Float>(0x1.d61cb20000000p+3, 0x1.d61cb20000000p+2,
                               0x1.396876aaaaaabp+2, 0x1.b61cb20000000p+1,
                               0x1.5e7d5b3333333p+1, -0x1.9999999997d73p-3));
}

TEST_CASE("std operators: a window aggregate reseeds when the window is not appended to")
{
    stdlib::register_standard_operators();

    // The recurrence is the answer only where the standing answer DESCRIBES
    // the window this tick appended to. Released hgraph has no way to move a
    // window except by appending, so its sum_tsw never checks; this runtime
    // has two, and both leave contents the standing aggregate never saw.

    // ``to_window``'s reset empties the window, so the sum starts again from
    // what arrives after it -- 3, then 3 + 4, not 1 + 2 + 3.
    CHECK_OUTPUT(eval_node<SumOverResettableFloatWindowGraph>(
                     values<Float>(1.0, 2.0, 3.0, 4.0),
                     values<bool>(none, none, true, none)),
                 values<Float>(1.0, 3.0, 3.0, 7.0));

    // A wholesale replacement writes a window whose every element is new, so
    // the aggregate is the new contents: 1 + 10, then 2 + 20. Carrying the
    // previous total forward would answer 31 on the second tick.
    CHECK_OUTPUT(eval_node<SumOverReplacedFloatWindowGraph>(values<Float>(1.0, 2.0)),
                 values<Float>(11.0, 22.0));
}

TEST_CASE("std operators: duration window sum publishes zero on its last departure")
{
    stdlib::register_standard_operators();
    // The first sample is below the two-microsecond minimum for all_valid.
    // The running sum observes each departure even after the source goes quiet.
    CHECK_OUTPUT(eval_node<DurationWindowSum<Int>>(values<Int>(7, 2)), values<Int>(7, 9, none, 2, 0));
    CHECK_OUTPUT(eval_node<DurationWindowSum<Float>>(values<Float>(7.5)), values<Float>(7.5, none, none, 0.0));
}

TEST_CASE("std operators: len_ covers windows and composite-element lists (issue #81)")
{
    stdlib::register_standard_operators();

    // TSW: the current buffer length — grows until the window fills, then
    // stays put (no-change means no tick).
    CHECK_OUTPUT(eval_node<LenOverWindowGraph>(values<Int>(1, 2, 3, 4, 5)),
                 values<Int>(1, 2, 3, none, none));

    // A TSL whose element is composite (TSS children here) has a size too:
    // len_tsl accepts any element kind.
    CHECK_OUTPUT(eval_node<LenOverTslOfTssGraph>(values<Value>(set_delta<Int>({1}, {})),
                                                 values<Value>(set_delta<Int>({2}, {}))),
                 values<Int>(2));
}

TEST_CASE("std operators: timedelta and datetime attribute operators (issue #82)")
{
    stdlib::register_standard_operators();

    // Python's normalized decomposition: -1 day + 1s + 5us has days=-1,
    // seconds=1, microseconds=5; total_seconds is the exact float.
    const TimeDelta negative = duration_cast<TimeDelta>(days{-1}) + seconds{1} + microseconds{5};
    CHECK_OUTPUT(eval_node<stdlib::days>(values<TimeDelta>(negative)), values<Int>(-1));
    CHECK_OUTPUT(eval_node<stdlib::seconds>(values<TimeDelta>(negative)), values<Int>(1));
    CHECK_OUTPUT(eval_node<stdlib::microseconds>(values<TimeDelta>(negative)), values<Int>(5));
    CHECK_OUTPUT(eval_node<stdlib::total_seconds>(
                     values<TimeDelta>(duration_cast<TimeDelta>(days{1}) + seconds{30})),
                 values<Float>(86430.0));

    // 2026-07-27T13:05:09.123456 is a Monday.
    const DateTime stamp = DateTime{sys_days{ymd(2026, 7, 27)}} + hours{13} + minutes{5} +
                           seconds{9} + microseconds{123'456};
    CHECK_OUTPUT(eval_node<stdlib::year>(values<DateTime>(stamp)), values<Int>(2026));
    CHECK_OUTPUT(eval_node<stdlib::month>(values<DateTime>(stamp)), values<Int>(7));
    CHECK_OUTPUT(eval_node<stdlib::day>(values<DateTime>(stamp)), values<Int>(27));
    CHECK_OUTPUT(eval_node<stdlib::hour>(values<DateTime>(stamp)), values<Int>(13));
    CHECK_OUTPUT(eval_node<stdlib::minute>(values<DateTime>(stamp)), values<Int>(5));
    CHECK_OUTPUT(eval_node<stdlib::second>(values<DateTime>(stamp)), values<Int>(9));
    CHECK_OUTPUT(eval_node<stdlib::microsecond>(values<DateTime>(stamp)), values<Int>(123'456));
    CHECK_OUTPUT(eval_node<stdlib::weekday>(values<DateTime>(stamp)), values<Int>(0));
    CHECK_OUTPUT(eval_node<stdlib::isoweekday>(values<DateTime>(stamp)), values<Int>(1));
    // timestamp(): FRACTIONAL epoch seconds (python parity) — the half
    // second survives, before and after the epoch.
    CHECK_OUTPUT(eval_node<stdlib::timestamp>(values<DateTime>(DateTime{microseconds{500'000}})),
                 values<Float>(0.5));
    CHECK_OUTPUT(eval_node<stdlib::timestamp>(values<DateTime>(DateTime{microseconds{-500'000}})),
                 values<Float>(-0.5));
    CHECK_OUTPUT(eval_node<stdlib::timestamp>(values<DateTime>(stamp)),
                 values<Float>(std::chrono::duration<Float>(stamp.time_since_epoch()).count()));

    CHECK_OUTPUT(eval_node<stdlib::hour>(values<Time>(time_of_day(13, 5, 9))), values<Int>(13));
    CHECK_OUTPUT(eval_node<stdlib::minute>(values<Time>(time_of_day(13, 5, 9))), values<Int>(5));
    CHECK_OUTPUT(eval_node<stdlib::second>(values<Time>(time_of_day(13, 5, 9))), values<Int>(9));
}

TEST_CASE("std operators: date and timedelta arithmetic matches Python normalized days")
{
    stdlib::register_standard_operators();
    const TimeDelta two_days  = duration_cast<TimeDelta>(days{2});
    const TimeDelta five_days = duration_cast<TimeDelta>(days{5});

    CHECK_OUTPUT(eval_node<stdlib::add_>(values<Date>(ymd(2020, 1, 1), ymd(2020, 1, 10)),
                                         values<TimeDelta>(two_days, five_days)),
                 values<Date>(ymd(2020, 1, 3), ymd(2020, 1, 15)));

    CHECK_OUTPUT(
        eval_node<stdlib::add_>(
            values<Date>(ymd(2020, 1, 2), ymd(2020, 1, 2)),
            values<TimeDelta>(hours{23}, microseconds{-1})),
        values<Date>(ymd(2020, 1, 2), ymd(2020, 1, 1)));
    CHECK_OUTPUT(
        eval_node<stdlib::sub_>(
            values<Date>(ymd(2020, 1, 2), ymd(2020, 1, 2)),
            values<TimeDelta>(hours{23}, microseconds{-1})),
        values<Date>(ymd(2020, 1, 2), ymd(2020, 1, 3)));
}

TEST_CASE("std operators: date and timedelta arithmetic raises outside years 1 to 9999")
{
    stdlib::register_standard_operators();
    for (const int count : {23'936'532, 24'000'000})
    {
        INFO(count);
        const TimeDelta delta = duration_cast<TimeDelta>(days{count});
        CHECK_THROWS(eval_node<stdlib::add_>(values<Date>(ymd(2026, 1, 1)), values<TimeDelta>(delta)));
        CHECK_THROWS(eval_node<stdlib::sub_>(values<Date>(ymd(2026, 1, 1)), values<TimeDelta>(delta)));
    }
}

TEST_CASE("std operators: combining a year, month and day raises when there is no such date")
{
    stdlib::register_standard_operators();
    const auto combined = [](Int year, Int month, Int day) {
        return eval_node<stdlib::combine_date_impl>(values<Int>(year), values<Int>(month), values<Int>(day));
    };
    CHECK_OUTPUT(combined(1, 1, 1), values<Date>(ymd(1, 1, 1)));
    CHECK_OUTPUT(combined(2024, 2, 29), values<Date>(ymd(2024, 2, 29)));
    CHECK_OUTPUT(combined(9999, 12, 31), values<Date>(ymd(9999, 12, 31)));

    // The last four are ordinary dates once a 16-bit year or an 8-bit month or day wraps.
    constexpr Int two_32 = Int{1} << 32;
    for (const auto &[year, month, day] :
         {std::array<Int, 3>{2024, 2, 31}, {2023, 2, 29}, {2024, 0, 1}, {2024, 13, 1}, {2024, 1, 0},
          {2024, 1, -1}, {0, 1, 1}, {-1, 1, 1}, {10000, 1, 1}, {100000, 1, 1},
          {67562, 1, 1}, {2024, 257, 1}, {2024, 2, 257}, {two_32 + 2024, two_32 + 1, two_32 + 1}})
    {
        INFO(year << "-" << month << "-" << day);
        CHECK_THROWS(combined(year, month, day));
    }
}

TEST_CASE("std operators: a datetime outside years 1 to 9999 has no date, text or date parts")
{
    stdlib::register_standard_operators();

    const DateTime first{sys_days{ymd(1, 1, 1)}};
    const DateTime last = DateTime{sys_days{ymd(9999, 12, 31)}} + hours{24} - microseconds{1};
    CHECK_OUTPUT(eval_node<DateTimeToDateGraph>(values<DateTime>(first, last)),
                 values<Date>(ymd(1, 1, 1), ymd(9999, 12, 31)));
    CHECK_OUTPUT(eval_node<AnyDateTimeToDateGraph>(values<DateTime>(first, last)),
                 values<Date>(ymd(1, 1, 1), ymd(9999, 12, 31)));
    CHECK_OUTPUT(eval_node<stdlib::str_>(values<DateTime>(first, last)),
                 values<Str>(Str{"0001-01-01 00:00:00"}, Str{"9999-12-31 23:59:59.999999"}));
    CHECK_OUTPUT(eval_node<stdlib::year>(values<DateTime>(first, last)), values<Int>(1, 9999));

    // 23'936'532 days is 65'536 years: a 16-bit year wraps back to 2026.
    const DateTime start{sys_days{ymd(2026, 1, 1)}};
    for (const DateTime when : {first - microseconds{1}, last + microseconds{1},
                                start + days{23'936'532}, start - days{23'936'532}})
    {
        INFO(when.time_since_epoch().count());
        CHECK_THROWS(eval_node<DateTimeToDateGraph>(values<DateTime>(when)));
        CHECK_THROWS(eval_node<AnyDateTimeToDateGraph>(values<DateTime>(when)));
        CHECK_THROWS(eval_node<stdlib::str_>(values<DateTime>(when)));
        CHECK_THROWS(eval_node<stdlib::year>(values<DateTime>(when)));
        CHECK_THROWS(eval_node<stdlib::month>(values<DateTime>(when)));
        CHECK_THROWS(eval_node<stdlib::day>(values<DateTime>(when)));
    }
}

TEST_CASE("std operators: div_ produces a different result type (int / int -> float)")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<stdlib::div_>(values<Int>(7, 9), values<Int>(2, 3)), values<Float>(3.5, 3.0));
}

TEST_CASE("std operators: sub_ of two datetimes yields a timedelta (result differs from both operands)")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<stdlib::sub_>(values<DateTime>(dt(3'000'000), dt(5'000'000)),
                                         values<DateTime>(dt(1'000'000), dt(2'000'000))),
                 values<TimeDelta>(microseconds{2'000'000}, microseconds{3'000'000}));
}

TEST_CASE("std operators: sub_ supports mixed numeric operands")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<stdlib::sub_>(values<Int>(5, 7), values<Float>(0.5, 2.25)),
                 values<Float>(4.5, 4.75));
}

TEST_CASE("std operators: mul_ supports numeric operands and string repetition")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<stdlib::mul_>(values<Int>(2, 3), values<Int>(4, 5)), values<Int>(8, 15));
    CHECK_OUTPUT(eval_node<stdlib::mul_>(values<Int>(2, 3), values<Float>(0.5, 1.5)), values<Float>(1.0, 4.5));
    CHECK_OUTPUT(eval_node<stdlib::mul_>(values<Str>(Str{"a"}, Str{"bc"}), values<Int>(3, 2)),
                 values<Str>(Str{"aaa"}, Str{"bcbc"}));
}

TEST_CASE("std operators: eq_ resolves its TS<Bool> output independently of the operand type")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<stdlib::eq_>(values<Int>(1, 2, 3), values<Int>(1, 5, 3)),
                 values<Bool>(true, false, true));
}

TEST_CASE("std operators: eq_ of sequences and records of different lengths is false in both orders",
          "[hgraph#2626]")
{
    stdlib::register_standard_operators();
    using Items = std::vector<Int>;
    const auto shorter = [] { return values<Items>(Items{1}, Items{}, Items{}, Items{1, 2}); };
    const auto longer  = [] { return values<Items>(Items{1, 2}, Items{1}, Items{}, Items{1, 2}); };
    CHECK_OUTPUT(eval_node<stdlib::eq_>(shorter(), longer()), values<Bool>(false, false, true, true));
    CHECK_OUTPUT(eval_node<stdlib::eq_>(longer(), shorter()), values<Bool>(false, false, true, true));
    CHECK_OUTPUT(eval_node<stdlib::ne_>(shorter(), longer()), values<Bool>(true, true, false, false));
    CHECK_OUTPUT(eval_node<stdlib::ne_>(longer(), shorter()), values<Bool>(true, true, false, false));

    using One = UnNamedTSB<Field<"a", TS<Int>>>;
    using Two = UnNamedTSB<Field<"a", TS<Int>>, Field<"b", TS<Int>>>;
    const auto one = [] { return values<Value>(tsb_delta<One>(1)); };
    const auto two = [] { return values<Value>(tsb_delta<Two>(1, 2)); };
    CHECK_OUTPUT((eval_node<stdlib::eq_, One, Two>(one(), two())), values<Bool>(false));
    CHECK_OUTPUT((eval_node<stdlib::eq_, Two, One>(two(), one())), values<Bool>(false));

    // Fixed lists of two sizes have no eq_ at all.
    const auto one_element  = [] { return values<Value>(list_delta<TS<Int>>({{0, 1}})); };
    const auto two_elements = [] { return values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 2}})); };
    CHECK_THROWS((eval_node<stdlib::eq_, TSL<TS<Int>, 1>, TSL<TS<Int>, 2>>(one_element(), two_elements())));
    CHECK_THROWS((eval_node<stdlib::eq_, TSL<TS<Int>, 2>, TSL<TS<Int>, 1>>(two_elements(), one_element())));
}

TEST_CASE("std operators: comparison operators support ordering and cmp_")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<stdlib::ne_>(values<Int>(1, 2), values<Int>(1, 3)), values<Bool>(false, true));
    CHECK_OUTPUT(eval_node<stdlib::lt_>(values<Int>(1, 5), values<Int>(2, 4)), values<Bool>(true, false));
    CHECK_OUTPUT(eval_node<stdlib::lt_>(values<Float>(1.0, 5.0), values<Float>(2.0, 4.0)),
                 values<Bool>(true, false));

    // The mixed int/float form is a deliberate SUPERSET: released hgraph
    // declares both operands as one TIME_SERIES_TYPE and refuses this at
    // wiring. Overload dispatch picks a kernel declared over the two operand
    // types -- nothing coerces an operand on the way in (parity_matrix.rst,
    // "Accepted deviations").
    CHECK_OUTPUT(eval_node<stdlib::lt_>(values<Int>(1, 5), values<Float>(2.0, 4.0)), values<Bool>(true, false));
    CHECK_OUTPUT(eval_node<stdlib::gt_>(values<Float>(1.0, 5.0), values<Int>(2, 4)), values<Bool>(false, true));
    CHECK_OUTPUT(eval_node<stdlib::eq_>(values<Float>(2.0), values<Int>(2)), values<Bool>(true));
    CHECK_OUTPUT(eval_node<stdlib::ge_>(values<Str>(Str{"b"}, Str{"a"}), values<Str>(Str{"a"}, Str{"a"})),
                 values<Bool>(true, true));
    CHECK_OUTPUT(eval_node<stdlib::cmp_>(values<Int>(1, 2, 3), values<Int>(2, 2, 1)),
                 values<stdlib::CmpResult>(stdlib::CmpResult::LT, stdlib::CmpResult::EQ, stdlib::CmpResult::GT));
}

TEST_CASE("std operators: min_ and max_ support binary scalar operands")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<stdlib::min_>(values<Int>(3, 1), values<Int>(2, 5)), values<Int>(2, 1));
    CHECK_OUTPUT(eval_node<stdlib::max_>(values<Int>(3, 1), values<Float>(2.5, 5.5)), values<Float>(3.0, 5.5));
    CHECK_OUTPUT(eval_node<stdlib::min_>(values<Str>(Str{"b"}, Str{"a"}), values<Str>(Str{"a"}, Str{"c"})),
                 values<Str>(Str{"a"}, Str{"a"}));
    CHECK_OUTPUT(eval_node<stdlib::max_>(values<Date>(ymd(2020, 1, 1), ymd(2020, 1, 10)),
                                         values<Date>(ymd(2020, 1, 3), ymd(2020, 1, 5))),
                 values<Date>(ymd(2020, 1, 3), ymd(2020, 1, 10)));
}

TEST_CASE("std operators: map getitem uses an explicit default for a missing key")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<MapGetitemDefaultGraph>(
                     values<Str>(Str{"KRW"}, Str{"USD"}),
                     values<Float>(none, Float{10000.0})),
                 values<Float>(Float{1.0}, Float{10000.0}));
}

TEST_CASE("std operators: clearing an unused map fallback preserves real key publications")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<LookupWithFallback>(
                     values<Int>(1, none, none, none, 1, 1, 2, none, none),
                     values<Int>(8, -1, 9, none, -1, none, 11, -1, 12)),
                 values<Int>(5, none, 5, none, 5, 5, 11, none, 12));
}

TEST_CASE("std operators: clearing an unused aggregate fallback preserves real container publications")
{
    stdlib::register_standard_operators();
    auto tuple = int_tuple({5, 6});
    auto check = [&]<typename Op, typename Result>(Op, Result selected) {
        CAPTURE(Op::name);
        using Graph = AggregateWithFallback<Op, Result>;
        CHECK_OUTPUT(eval_node<Graph>(values<Value>(tuple, none, none, none, tuple, int_tuple({}), none, none),
                                      values<Int>(8, -1, 9, none, -1, 11, -1, 12)),
                     values<Result>(selected, none, selected, none, selected, Result{11}, none, Result{12}));
    };
    check(stdlib::min_{}, Int{5});
    check(stdlib::max_{}, Int{6});
    check(stdlib::sum_{}, Int{11});
    check(stdlib::mean{}, Float{5.5});
}

TEST_CASE("std operators: map getitem snapshots mutable scalar constants")
{
    const auto types = stdlib::register_standard_types();
    static_cast<void>(types);
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<MutableMapGetitemGraph>(values<Int>(Int{1})),
                 values<Int>(Int{10}));
    CHECK_OUTPUT(eval_node<MutableMapGetitemDefaultGraph>(values<Int>(Int{1}, Int{2})),
                 values<Int>(Int{10}, Int{-1}));
}

TEST_CASE("std operators: scalar container aggregate overloads resolve by kind and element type")
{
    const auto types = stdlib::register_standard_types();
    stdlib::register_standard_operators();

    auto &registry = TypeRegistry::instance();

    CHECK_OUTPUT((eval_runtime_schema_graph<ScalarContainerMinGraph, Int>(
                     registry.ts(registry.set(types.int_type)),
                     values<Value>(stdlib::make_set<Int>({}),
                                   stdlib::make_set<Int>({Int{1}, Int{2}, Int{-1}})))),
                 values<Int>(none, Int{-1}));

    CHECK_OUTPUT((eval_runtime_schema_graph<ScalarContainerSumGraph, Int>(
                     registry.ts(registry.map(types.str_type, types.int_type)),
                     values<Value>(stdlib::make_map<Str, Int>({}),
                                   stdlib::make_map<Str, Int>({{Str{"a"}, Int{1}}, {Str{"b"}, Int{2}}})))),
                 values<Int>(Int{0}, Int{3}));

    const auto mean_out = eval_runtime_schema_graph<ScalarContainerMeanGraph, Float>(
        registry.ts(registry.list(types.int_type)),
        values<Value>(stdlib::make_list<Int>({}), stdlib::make_list<Int>({Int{1}, Int{2}})));
    REQUIRE(mean_out.size() == 2);
    REQUIRE(mean_out[0].has_value());
    CHECK(std::isnan(*mean_out[0]));
    REQUIRE(mean_out[1].has_value());
    CHECK(*mean_out[1] == Float{1.5});

}

TEST_CASE("std operators: eq_ works for strings")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<stdlib::eq_>(values<Str>(Str{"x"}, Str{"y"}), values<Str>(Str{"x"}, Str{"z"})),
                 values<Bool>(true, false));
}

TEST_CASE("std operators: eq_ uses epsilon for float-involved comparisons")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<stdlib::eq_>(values<Float>(1.0, 1.0), values<Float>(1.0 + 1e-11, 1.0 + 1e-5)),
                 values<Bool>(true, false));
    CHECK_OUTPUT(eval_node<stdlib::eq_>(values<Int>(1, 1), values<Float>(1.0 + 1e-11, 1.0 + 1e-5)),
                 values<Bool>(true, false));
    CHECK_OUTPUT(eval_node<stdlib::eq_>(values<Float>(1.0 + 1e-5), values<Int>(1), arg<"epsilon">(Float{1e-4})),
                 values<Bool>(true));
}

TEST_CASE("std operators: zero_ emits the op-aware zero for standard scalar outputs")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::zero_, TS<Int>>(arg<"op">(fn<stdlib::add_>()))), values<Int>(0));
    CHECK_OUTPUT((eval_node<stdlib::zero_, TS<Int>>(arg<"op">(fn<stdlib::mul_>()))), values<Int>(1));
    CHECK_OUTPUT((eval_node<stdlib::zero_, TS<Int>>(arg<"op">(fn<stdlib::min_>()))),
                 values<Int>(std::numeric_limits<Int>::max()));
    CHECK_OUTPUT((eval_node<stdlib::zero_, TS<Float>>(arg<"op">(fn<stdlib::add_>()))), values<Float>(Float{0}));
    CHECK_OUTPUT((eval_node<stdlib::zero_, TS<Float>>(arg<"op">(fn<stdlib::max_>()))),
                 values<Float>(-std::numeric_limits<Float>::infinity()));
    CHECK_OUTPUT((eval_node<stdlib::zero_, TS<Str>>(arg<"op">(fn<stdlib::add_>()))), values<Str>(Str{}));
}

TEST_CASE("std operators: default_ substitutes the default until ts first ticks")
{
    stdlib::register_standard_operators();

    // ts invalid for two cycles: the default (9) holds, then ts takes over.
    CHECK_OUTPUT(eval_node<stdlib::default_>(values<Int>(none, none, 3, 4), values<Int>(9)),
                 values<Int>(9, none, 3, 4));

    // ts valid from the first cycle: the default never shows.
    CHECK_OUTPUT(eval_node<stdlib::default_>(values<Int>(1, 2), values<Int>(9)), values<Int>(1, 2));
}

TEST_CASE("std operators: default_ follows primary withdrawals and forwards selected publications")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<DefaultWithClearableInputs>(
                     values<Int>(none, 7, none, 7, -1, -1, none, none, 8, -1, 8),
                     values<Int>(3, 9, 11, none, none, none, -1, 11, 12, 8, none)),
                 values<Int>(3, 7, none, 7, 11, none, none, 11, 8, 8, 8));
}

TEST_CASE("std operators: syntax sugar wires arithmetic expressions through standard overloads")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<SyntaxArithmeticGraph>(values<Int>(1, 2, 3), values<Int>(10, 20, 30)),
                 values<Int>(21, 42, 63));
}

TEST_CASE("std operators: syntax sugar composes comparisons and logical operators")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<SyntaxComparisonGraph>(values<Int>(1, 0, 5), values<Float>(2.0, -1.0, 4.0)),
                 values<Bool>(true, false, true));
}

TEST_CASE("std operators: syntax helpers cover non-overloadable arithmetic operators")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<SyntaxNamedHelperGraph>(values<Int>(-2, 3)), values<Float>(2.0, 4.5));
}

TEST_CASE("std operators: syntax port cast validates the resolved runtime schema")
{
    stdlib::register_standard_operators();
    REQUIRE_THROWS_AS(eval_node<SyntaxBadCastGraph>(values<Int>(7), values<Int>(2)), std::logic_error);
}

TEST_CASE("std operators: floordiv_ and mod_ use floor semantics")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<stdlib::floordiv_>(values<Int>(7, -7), values<Int>(3, 3)), values<Int>(2, -3));
    CHECK_OUTPUT(eval_node<stdlib::mod_>(values<Int>(7, -7), values<Int>(3, 3)), values<Int>(1, 2));
    CHECK_OUTPUT(eval_node<stdlib::floordiv_>(values<Float>(7.5, -7.5), values<Int>(2, 2)), values<Float>(3.0, -4.0));
    constexpr Int low = std::numeric_limits<Int>::min();
    constexpr Int high = std::numeric_limits<Int>::max();
    CHECK_OUTPUT(eval_node<stdlib::mod_>(values<Int>(low, low, high, 7, -7), values<Int>(3, -1, -3, -3, 3)),
                 values<Int>(1, 0, -2, -2, 2));
}

TEST_CASE("std operators: floating modulo preserves extreme operands and signed zero") {
    stdlib::register_standard_operators();
    constexpr Float inf      = std::numeric_limits<Float>::infinity();
    constexpr Float max      = std::numeric_limits<Float>::max();
    constexpr Float min      = std::numeric_limits<Float>::min();
    const auto      lhs      = values<Float>(1.0, -1.0, 1.0, -1.0, max, -max, -min, min, 0.0, -0.0, 4.0, -4.0);
    const auto      rhs      = values<Float>(inf, inf, -inf, -inf, min, -min, max, -max, -2.0, 2.0, -2.0, 2.0);
    const auto      expected = values<Float>(1.0, inf, -inf, -1.0, 0.0, -0.0, max, -max, -0.0, 0.0, -0.0, 0.0);
    for (const auto &actual : {eval_node<stdlib::mod_>(lhs, rhs), eval_node<stdlib::mod_>(lhs, rhs, stdlib::DivideByZero::Error)}) {
        CHECK_OUTPUT(actual, expected);
        for (std::size_t index = 0; index < expected.size(); ++index) {
            REQUIRE(actual[index]);
            CHECK(std::signbit(actual[index]->as<Float>()) == std::signbit(*expected[index]));
        }
    }
    const Float nan        = std::numeric_limits<Float>::quiet_NaN();
    const auto  non_finite = eval_node<stdlib::mod_>(values<Float>(inf, -inf, nan, 1.0), values<Float>(2.0, 2.0, 2.0, nan));
    for (const auto &value : non_finite) {
        REQUIRE(value);
        CHECK(std::isnan(value->as<Float>()));
    }
    CHECK_OUTPUT(eval_node<stdlib::mod_>(values<Int>(1, -1), values<Float>(inf, inf)), values<Float>(1.0, inf));
    CHECK_OUTPUT(eval_node<stdlib::mod_>(values<Float>(max, -max), values<Int>(2, -2)), values<Float>(0.0, -0.0));
}

TEST_CASE("std operators: divmod_ returns quotient and remainder as a two-element list")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<stdlib::divmod_>(values<Int>(5, -7), values<Int>(2, 3)),
                 values<Value>(list_delta<TS<Int>>({{0, 2}, {1, 1}}),
                               list_delta<TS<Int>>({{0, -3}, {1, 2}})));
    CHECK_OUTPUT(eval_node<stdlib::divmod_>(values<Float>(5.0), values<Int>(2)),
                 values<Value>(list_delta<TS<Float>>({{0, 2.0}, {1, 1.0}})));
    CHECK_OUTPUT(eval_node<stdlib::divmod_>(values<Int>(5), values<Float>(2.0)),
                 values<Value>(list_delta<TS<Float>>({{0, 2.0}, {1, 1.0}})));
}

TEST_CASE("std operators: float floor division takes the floor of the exact quotient")
{
    stdlib::register_standard_operators();
    constexpr Float inf = std::numeric_limits<Float>::infinity();
    struct Row
    {
        Float lhs, rhs, quotient, remainder;  // Python's divmod(lhs, rhs)
    };
    for (const Row &row : {Row{1.0, 0.1, 9.0, 0.09999999999999995}, Row{0.5, 0.1, 4.0, 0.09999999999999998},
                           Row{1.0, 0.2, 4.0, 0.19999999999999996}, Row{-1.0, 0.1, -10.0, 5.551115123125783e-17},
                           Row{1.0, -0.1, -10.0, -5.551115123125783e-17}, Row{-1.0, -0.1, 9.0, -0.09999999999999995},
                           Row{5.0, inf, 0.0, 5.0}, Row{-5.0, inf, -1.0, inf}, Row{-7.5, 2.0, -4.0, 0.5}})
    {
        CAPTURE(row.lhs, row.rhs);
        const auto lhs = values<Float>(row.lhs);
        const auto rhs = values<Float>(row.rhs);
        CHECK_OUTPUT(eval_node<stdlib::floordiv_>(lhs, rhs), values<Float>(row.quotient));
        CHECK_OUTPUT(eval_node<stdlib::floordiv_>(lhs, rhs, stdlib::DivideByZero::Nan), values<Float>(row.quotient));
        CHECK_OUTPUT(eval_node<stdlib::mod_>(lhs, rhs), values<Float>(row.remainder));
        CHECK_OUTPUT(eval_node<stdlib::divmod_>(lhs, rhs),
                     values<Value>(list_delta<TS<Float>>({{0, row.quotient}, {1, row.remainder}})));
    }

    // A mixed int and float pair uses the same arithmetic.
    CHECK_OUTPUT(eval_node<stdlib::floordiv_>(values<Int>(1), values<Float>(0.1)), values<Float>(9.0));
    CHECK_OUTPUT(eval_node<stdlib::floordiv_>(values<Int>(1), values<Float>(0.1), stdlib::DivideByZero::Nan),
                 values<Float>(9.0));
    CHECK_OUTPUT(eval_node<stdlib::divmod_>(values<Int>(1), values<Float>(0.1)),
                 values<Value>(list_delta<TS<Float>>({{0, 9.0}, {1, 0.09999999999999995}})));
    CHECK_OUTPUT(eval_node<stdlib::divmod_>(values<Float>(-5.5), values<Int>(2)),
                 values<Value>(list_delta<TS<Float>>({{0, -3.0}, {1, 0.5}})));
}

TEST_CASE("std operators: pow_ preserves homogeneous integer results")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<stdlib::pow_>(values<Int>(2, 9), values<Int>(3, 2)), values<Int>(8, 81));
    CHECK_OUTPUT(eval_node<stdlib::pow_>(values<Int>(2, 3), Int{3}), values<Int>(8, 27));
    CHECK_OUTPUT(eval_node<stdlib::pow_>(Int{2}, values<Int>(3, 4)), values<Int>(8, 16));
    CHECK_OUTPUT(eval_node<stdlib::pow_>(values<Float>(4.0, 9.0), values<Float>(0.5, 0.5)), values<Float>(2.0, 3.0));
    CHECK_OUTPUT(eval_node<stdlib::pow_>(values<Int>(4), values<Float>(0.5)), values<Float>(2.0));
}

TEST_CASE("std operators: pow_ takes divide-by-zero policy for zero raised to a negative power")
{
    using DBZ = stdlib::DivideByZero;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<stdlib::pow_>(values<Float>(0.0, 2.0), values<Int>(-1, 3), DBZ::Inf),
                 values<Float>(std::numeric_limits<Float>::infinity(), 8.0));
    CHECK_OUTPUT(eval_node<stdlib::pow_>(values<Float>(0.0, 2.0), values<Int>(-1, 3), DBZ::NoTick),
                 values<Float>(none, 8.0));
    CHECK_OUTPUT(eval_node<stdlib::pow_>(values<Float>(0.0), values<Int>(-1), DBZ::Zero), values<Float>(0.0));
    CHECK_OUTPUT(eval_node<stdlib::pow_>(values<Float>(0.0), values<Int>(-1), DBZ::One), values<Float>(1.0));
    CHECK_OUTPUT(eval_node<stdlib::pow_>(values<Int>(0), values<Int>(-1), DBZ::NoTick), values<Int>(none));
    CHECK_OUTPUT(eval_node<stdlib::pow_>(values<Int>(0, 2), values<Int>(-1, 3), DBZ::Zero), values<Int>(0, 8));
    CHECK_OUTPUT(eval_node<stdlib::pow_>(values<Int>(0, 2), values<Int>(-1, 3), DBZ::One), values<Int>(1, 8));
    // An integer result has no NaN or infinity, and a base other than zero is no division by zero.
    for (const DBZ policy : {DBZ::Error, DBZ::Nan, DBZ::Inf})
    {
        REQUIRE_THROWS(eval_node<stdlib::pow_>(values<Int>(0), values<Int>(-1), policy));
    }
    for (const DBZ policy : {DBZ::Zero, DBZ::One})
    {
        REQUIRE_THROWS(eval_node<stdlib::pow_>(values<Int>(2), values<Int>(-1), policy));
    }
    REQUIRE_THROWS(eval_node<stdlib::pow_>(values<Float>(0.0), values<Int>(-1)));
    REQUIRE_THROWS(eval_node<stdlib::pow_>(values<Int>(2), values<Int>(-1)));
}

TEST_CASE("std operators: integer arithmetic and sums wrap at the 64-bit limits")
{
    // A signed overflow is undefined in C++, so run this under
    // -fsanitize=signed-integer-overflow to see one: the wrapped results alone
    // do not show it.
    constexpr Int low  = std::numeric_limits<Int>::min();
    constexpr Int high = std::numeric_limits<Int>::max();
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<stdlib::add_>(values<Int>(high, low), values<Int>(1, -1)), values<Int>(low, high));
    CHECK_OUTPUT(eval_node<stdlib::sub_>(values<Int>(low, high), values<Int>(1, -1)), values<Int>(high, low));
    CHECK_OUTPUT(eval_node<stdlib::mul_>(values<Int>(high, low), values<Int>(2, -1)), values<Int>(-2, low));
    CHECK_OUTPUT(eval_node<stdlib::neg_>(values<Int>(low, high)), values<Int>(low, -high));
    CHECK_OUTPUT(eval_node<stdlib::abs_>(values<Int>(low, -high)), values<Int>(low, high));

    CHECK_OUTPUT(eval_node<stdlib::sum_>(values<Int>(high, 1, 1)), values<Int>(high, low, low + 1));
    CHECK_OUTPUT((eval_node<RunningSumWithReset>(values<Int>(high, 1), values<Bool>(none, none))),
                 values<Int>(high, low));
    CHECK_OUTPUT((eval_node<stdlib::sum_, TS<HomogeneousTuple<Int>>>(
                     values<Value>(stdlib::make_list<Int>({high, Int{1}})))),
                 values<Int>(low));
    CHECK_OUTPUT((eval_node<stdlib::sum_, TSS<Int>>(values<Value>(set_delta<Int>({high, Int{1}}, {})))),
                 values<Int>(low));
    CHECK_OUTPUT((eval_node<stdlib::sum_, TSL<TS<Int>, 2>>(values<Value>(list_delta<TS<Int>>({{0, high}, {1, 1}})))),
                 values<Int>(low));
    CHECK_OUTPUT((eval_node<stdlib::sum_, TSD<Str, TS<Int>>>(
                     values<Value>(dict_delta<Str, TS<Int>>({{"a", high}, {"b", 1}})))),
                 values<Int>(low));
    CHECK_OUTPUT(eval_node<SumOfIntPair>(values<Int>(high), values<Int>(1)), values<Int>(low));

    // A window sums afresh, then rolls by adding the arrival and removing the
    // departure: the total wraps out of range and back.
    CHECK_OUTPUT(eval_node<SumOverMinWindowGraph>(values<Int>(high, 1, 2, 3)), values<Int>(high, low, 3, 5));
    CHECK_OUTPUT(eval_node<SumOfAbsoluteTickWindow>(values<Int>(low, 1)), values<Int>(low, low + 1));
}

TEST_CASE("std operators: unary numeric operators support neg pos abs sign and ln")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<stdlib::neg_>(values<Int>(1, -2)), values<Int>(-1, 2));
    CHECK_OUTPUT(eval_node<stdlib::pos_>(values<Float>(-1.5, 2.5)), values<Float>(-1.5, 2.5));
    CHECK_OUTPUT(eval_node<stdlib::abs_>(values<Int>(-3, 4)), values<Int>(3, 4));
    CHECK_OUTPUT(eval_node<stdlib::sign>(values<Int>(-3, 0, 4)), values<Int>(-1, 1, 1));
    CHECK_OUTPUT(eval_node<stdlib::sign>(values<Float>(-3.5, -0.0, 4.25)), values<Float>(-1.0, 1.0, 1.0));
    CHECK_OUTPUT(eval_node<stdlib::ln>(values<Float>(1.0, std::numbers::e)), values<Float>(0.0, 1.0));
}

TEST_CASE("std operators: fixed TSL arithmetic maps elementwise")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::add_, TSL<TS<Int>, 4>, TSL<TS<Int>, 4>>(
                     values<Value>(list_delta<TS<Int>>({{0, 1}, {2, 2}, {3, 5}})),
                     values<Value>(list_delta<TS<Int>>({{0, 2}, {1, 3}, {3, 6}})))),
                 values<Value>(list_delta<TS<Int>>({{0, 3}, {3, 11}})));
    CHECK_OUTPUT((eval_node<stdlib::sub_, TSL<TS<Int>, 2>, TSL<TS<Int>, 2>>(
                     values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 2}})),
                     values<Value>(list_delta<TS<Int>>({{0, 2}, {1, 3}})))),
                 values<Value>(list_delta<TS<Int>>({{0, -1}, {1, -1}})));
    CHECK_OUTPUT((eval_node<stdlib::mul_, TSL<TS<Int>, 2>, TSL<TS<Int>, 2>>(
                     values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 2}})),
                     values<Value>(list_delta<TS<Int>>({{0, 2}, {1, 3}})))),
                 values<Value>(list_delta<TS<Int>>({{0, 2}, {1, 6}})));
    CHECK_OUTPUT((eval_node<stdlib::div_, TSL<TS<Float>, 2>, TSL<TS<Float>, 2>>(
                     values<Value>(list_delta<TS<Float>>({{0, 1.0}, {1, 2.0}})),
                     values<Value>(list_delta<TS<Float>>({{0, 2.0}, {1, 1.0}})))),
                 values<Value>(list_delta<TS<Float>>({{0, 0.5}, {1, 2.0}})));
    CHECK_OUTPUT((eval_node<stdlib::floordiv_, TSL<TS<Int>, 3>, TSL<TS<Int>, 3>>(
                     values<Value>(list_delta<TS<Int>>({{0, 3}, {1, 2}, {2, 100}})),
                     values<Value>(list_delta<TS<Int>>({{0, 2}, {1, 2}, {2, 10}})))),
                 values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 1}, {2, 10}})));
    CHECK_OUTPUT((eval_node<stdlib::mod_, TSL<TS<Int>, 3>, TSL<TS<Int>, 3>>(
                     values<Value>(list_delta<TS<Int>>({{0, 3}, {1, 2}, {2, 105}})),
                     values<Value>(list_delta<TS<Int>>({{0, 2}, {1, 2}, {2, 10}})))),
                 values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 0}, {2, 5}})));
    CHECK_OUTPUT((eval_node<stdlib::pow_, TSL<TS<Int>, 3>, TSL<TS<Int>, 3>>(
                     values<Value>(list_delta<TS<Int>>({{0, 3}, {1, 4}, {2, 5}})),
                     values<Value>(list_delta<TS<Int>>({{0, 3}, {1, 0}, {2, 1}})))),
                 values<Value>(list_delta<TS<Int>>({{0, 27}, {1, 1}, {2, 5}})));
}

TEST_CASE("std operators: fixed TSL arithmetic broadcasts scalar time-series")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::add_, TSL<TS<Int>, 2>>(
                     values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 2}})), values<Int>(2))),
                 values<Value>(list_delta<TS<Int>>({{0, 3}, {1, 4}})));
    CHECK_OUTPUT((eval_node<stdlib::sub_, TSL<TS<Int>, 2>>(
                     values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 2}})), values<Int>(2))),
                 values<Value>(list_delta<TS<Int>>({{0, -1}, {1, 0}})));
    CHECK_OUTPUT((eval_node<stdlib::sub_, TSL<TS<Int>, 2>>(
                     values<Int>(10), values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 2}})))),
                 values<Value>(list_delta<TS<Int>>({{0, 9}, {1, 8}})));
    CHECK_OUTPUT((eval_node<stdlib::mul_, TSL<TS<Int>, 2>>(
                     values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 2}})), values<Int>(2))),
                 values<Value>(list_delta<TS<Int>>({{0, 2}, {1, 4}})));
    CHECK_OUTPUT((eval_node<stdlib::div_, TSL<TS<Int>, 2>>(
                     values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 2}})), values<Int>(2))),
                 values<Value>(list_delta<TS<Float>>({{0, 0.5}, {1, 1.0}})));
    CHECK_OUTPUT((eval_node<stdlib::floordiv_, TSL<TS<Int>, 2>>(
                     values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 2}})), values<Int>(2))),
                 values<Value>(list_delta<TS<Int>>({{0, 0}, {1, 1}})));
    CHECK_OUTPUT((eval_node<stdlib::mod_, TSL<TS<Int>, 2>>(
                     values<Value>(list_delta<TS<Int>>({{0, 3}, {1, 2}})), values<Int>(2))),
                 values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 0}})));
    CHECK_OUTPUT((eval_node<stdlib::pow_, TSL<TS<Int>, 2>>(
                     values<Value>(list_delta<TS<Int>>({{0, 3}, {1, 2}})), values<Int>(2))),
                 values<Value>(list_delta<TS<Int>>({{0, 9}, {1, 4}})));
    CHECK_OUTPUT((eval_node<stdlib::div_, TSL<TS<Int>, 2>>(
                     values<Int>(12), values<Value>(list_delta<TS<Int>>({{0, 3}, {1, 4}})))),
                 values<Value>(list_delta<TS<Float>>({{0, 4.0}, {1, 3.0}})));
}

TEST_CASE("std operators: fixed TSL unary arithmetic maps elementwise")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::neg_, TSL<TS<Int>, 2>>(
                     values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 2}})))),
                 values<Value>(list_delta<TS<Int>>({{0, -1}, {1, -2}})));
    CHECK_OUTPUT((eval_node<stdlib::pos_, TSL<TS<Int>, 2>>(
                     values<Value>(list_delta<TS<Int>>({{0, 1}, {1, -2}})))),
                 values<Value>(list_delta<TS<Int>>({{0, 1}, {1, -2}})));
    CHECK_OUTPUT((eval_node<stdlib::abs_, TSL<TS<Int>, 2>>(
                     values<Value>(list_delta<TS<Int>>({{0, 1}, {1, -2}})))),
                 values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 2}})));
}

TEST_CASE("std operators: logical and bitwise operators support standard scalars")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<stdlib::not_>(values<Bool>(true, false)), values<Bool>(false, true));
    CHECK_OUTPUT(eval_node<stdlib::and_>(values<Int>(1, 0), values<Int>(2, 3)), values<Bool>(true, false));
    CHECK_OUTPUT(eval_node<stdlib::or_>(values<Str>(Str{}, Str{"x"}), values<Str>(Str{}, Str{})),
                 values<Bool>(false, true));
    CHECK_OUTPUT(eval_node<stdlib::bit_and>(values<Int>(6, 5), values<Int>(3, 1)), values<Int>(2, 1));
    CHECK_OUTPUT(eval_node<stdlib::bit_or>(values<Bool>(true, false), values<Bool>(false, false)),
                 values<Bool>(true, false));
    CHECK_OUTPUT(eval_node<stdlib::invert_>(values<Int>(0, 1)), values<Int>(~Int{0}, ~Int{1}));
    CHECK_OUTPUT(eval_node<stdlib::invert_>(values<Bool>(true, false)), values<Int>(-2, -1));
    CHECK_OUTPUT(eval_node<stdlib::lshift_>(values<Int>(1, 2), values<Int>(3, 2)), values<Int>(8, 8));
    CHECK_OUTPUT(eval_node<stdlib::rshift_>(values<Int>(8, 9), values<Int>(1, 2)), values<Int>(4, 2));
}

TEST_CASE("std operators: a right shift past the width is always exact")
{
    stdlib::register_standard_operators();

    // Every bit shifts out, leaving 0 -- or -1 where the sign bit fills an
    // arithmetic shift. Those are exactly Python's answers, so a right shift
    // agrees with upstream for every input (parity #865). Refusing instead
    // rejected 5 >> 70, whose answer is exact.
    CHECK_OUTPUT(eval_node<stdlib::rshift_>(values<Int>(0), values<Int>(70)), values<Int>(0));
    CHECK_OUTPUT(eval_node<stdlib::rshift_>(values<Int>(5), values<Int>(70)), values<Int>(0));
    CHECK_OUTPUT(eval_node<stdlib::rshift_>(values<Int>(-5), values<Int>(70)), values<Int>(-1));
    CHECK_OUTPUT(eval_node<stdlib::rshift_>(values<Int>(5), values<Int>(64)), values<Int>(0));
}

TEST_CASE("std operators: a left shift past the width answers only for zero")
{
    stdlib::register_standard_operators();

    // 0 << 70 is 0 in Python and representable here (parity #862).
    CHECK_OUTPUT(eval_node<stdlib::lshift_>(values<Int>(0), values<Int>(70)), values<Int>(0));

    // Anything else needs the unbounded width that issue #810 item 4.7
    // declined to emulate, so it still REFUSES. Answering the wrapped 0 would
    // replace a loud refusal with a silently wrong answer -- upstream says
    // 1180591620717411303424 here, not 0.
    CHECK_THROWS(eval_node<stdlib::lshift_>(values<Int>(1), values<Int>(70)));
}

TEST_CASE("std operators: a shift of 63 is a shift rather than an error")
{
    stdlib::register_standard_operators();

    // The old bound was ``digits`` (63, the VALUE bits) rather than the width,
    // so it rejected a shift C++ defines perfectly well while 3 << 62 wrapped
    // quietly -- the same overflow, two different behaviours. It wraps now,
    // exactly as 2**62 + 2**62 already does here.
    CHECK_OUTPUT(eval_node<stdlib::lshift_>(values<Int>(3), values<Int>(62)),
                 values<Int>(static_cast<Int>(static_cast<std::uint64_t>(3) << 62U)));
    CHECK_OUTPUT(eval_node<stdlib::lshift_>(values<Int>(1), values<Int>(63)),
                 values<Int>(std::numeric_limits<Int>::min()));
    CHECK_OUTPUT(eval_node<stdlib::lshift_>(values<Int>(1), values<Int>(62)),
                 values<Int>(Int{4611686018427387904}));
}

TEST_CASE("std operators: a negative shift count is still an error")
{
    stdlib::register_standard_operators();

    // Python rejects it too, so this is parity, not a local restriction.
    CHECK_THROWS(eval_node<stdlib::lshift_>(values<Int>(1), values<Int>(-1)));
    CHECK_THROWS(eval_node<stdlib::rshift_>(values<Int>(1), values<Int>(-1)));
}

TEST_CASE("std operators: fixed TSL bitwise operators map elementwise")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::invert_, TSL<TS<Int>, 2>>(
                     values<Value>(list_delta<TS<Int>>({{0, 1}, {1, -2}})))),
                 values<Value>(list_delta<TS<Int>>({{0, -2}, {1, 1}})));
    CHECK_OUTPUT((eval_node<stdlib::bit_and, TSL<TS<Int>, 3>, TSL<TS<Int>, 3>>(
                     values<Value>(list_delta<TS<Int>>({{0, 2}, {1, 8}, {2, 7}})),
                     values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 9}, {2, 5}})))),
                 values<Value>(list_delta<TS<Int>>({{0, 0}, {1, 8}, {2, 5}})));
    CHECK_OUTPUT((eval_node<stdlib::bit_or, TSL<TS<Int>, 3>, TSL<TS<Int>, 3>>(
                     values<Value>(list_delta<TS<Int>>({{0, 2}, {1, 8}, {2, 7}})),
                     values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 9}, {2, 5}})))),
                 values<Value>(list_delta<TS<Int>>({{0, 3}, {1, 9}, {2, 7}})));
    CHECK_OUTPUT((eval_node<stdlib::bit_xor, TSL<TS<Int>, 3>, TSL<TS<Int>, 3>>(
                     values<Value>(list_delta<TS<Int>>({{0, 2}, {1, 8}, {2, 7}})),
                     values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 9}, {2, 5}})))),
                 values<Value>(list_delta<TS<Int>>({{0, 3}, {1, 1}, {2, 2}})));
    CHECK_OUTPUT((eval_node<stdlib::lshift_, TSL<TS<Int>, 3>, TSL<TS<Int>, 3>>(
                     values<Value>(list_delta<TS<Int>>({{0, 2}, {1, 10}, {2, 8}})),
                     values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 2}, {2, 3}})))),
                 values<Value>(list_delta<TS<Int>>({{0, 4}, {1, 40}, {2, 64}})));
    CHECK_OUTPUT((eval_node<stdlib::rshift_, TSL<TS<Int>, 3>, TSL<TS<Int>, 3>>(
                     values<Value>(list_delta<TS<Int>>({{0, 2}, {1, 10}, {2, 1024}})),
                     values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 2}, {2, 3}})))),
                 values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 2}, {2, 128}})));
    CHECK_OUTPUT((eval_node<stdlib::bit_and, TSL<TS<Int>, 2>>(
                     values<Value>(list_delta<TS<Int>>({{0, 3}, {1, 6}})), values<Int>(2))),
                 values<Value>(list_delta<TS<Int>>({{0, 2}, {1, 2}})));
    CHECK_OUTPUT((eval_node<stdlib::lshift_, TSL<TS<Int>, 2>>(
                     values<Int>(1), values<Value>(list_delta<TS<Int>>({{0, 3}, {1, 4}})))),
                 values<Value>(list_delta<TS<Int>>({{0, 8}, {1, 16}})));
}

namespace
{
    using EqPair = TSL<TS<Int>, 2>;
    using EqNest = TSL<EqPair, 2>;
    using EqDict = TSD<Int, TS<Int>>;

    /** ``Op`` over two bundles whose fields arrive as separate inputs. */
    template <typename Op, typename A, typename B>
    struct BundleComparison
    {
        static constexpr auto name = "bundle_comparison";

        static Port<TS<Bool>> compose(Wiring &w, Port<A> la, Port<B> lb, Port<A> ra, Port<B> rb)
        {
            using Bundle = UnNamedTSB<Field<"a", A>, Field<"b", B>>;
            return wire<Op, TS<Bool>>(w, stdlib::to_tsb<Bundle>(w, la, lb), stdlib::to_tsb<Bundle>(w, ra, rb));
        }
    };

    template <typename Op, typename A, typename B>
    struct ListOfBundlesComparison
    {
        static constexpr auto name = "list_of_bundles_comparison";

        static Port<TS<Bool>> compose(Wiring &w, Port<A> la, Port<B> lb, Port<A> ra, Port<B> rb)
        {
            using Bundle = UnNamedTSB<Field<"a", A>, Field<"b", B>>;
            auto lhs = stdlib::to_tsl(w, stdlib::to_tsb<Bundle>(w, la, lb), stdlib::to_tsb<Bundle>(w, la, la));
            auto rhs = stdlib::to_tsl(w, stdlib::to_tsb<Bundle>(w, ra, rb), stdlib::to_tsb<Bundle>(w, ra, ra));
            return wire<Op, TS<Bool>>(w, lhs, rhs);
        }
    };

    using EqWindow = TSW<Int, 3, 1>;

    /** ``eq_`` over two bundles that hold a fixed list of windows, or with
        ``Nested`` a list of such lists. */
    template <bool Nested>
    struct WindowListBundleEquality
    {
        static constexpr auto name = "window_list_bundle_equality";

        static auto bundle(Wiring &w, Port<TS<Int>> a, Port<TS<Int>> b)
        {
            const auto window = [&](Port<TS<Int>> ts) {
                return wire<stdlib::to_window>(w, ts, Int{3}, Int{1}).template as<EqWindow>();
            };
            auto windows = stdlib::to_tsl(w, window(a), window(b));
            if constexpr (Nested)
            {
                using Bundle = UnNamedTSB<Field<"a", TS<Int>>, Field<"b", TSL<TSL<EqWindow, 2>, 1>>>;
                return stdlib::to_tsb<Bundle>(w, a, stdlib::to_tsl(w, windows));
            }
            else
            {
                using Bundle = UnNamedTSB<Field<"a", TS<Int>>, Field<"b", TSL<EqWindow, 2>>>;
                return stdlib::to_tsb<Bundle>(w, a, windows);
            }
        }

        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Int>> la, Port<TS<Int>> lb, Port<TS<Int>> ra,
                                      Port<TS<Int>> rb)
        {
            return wire<stdlib::eq_, TS<Bool>>(w, bundle(w, la, lb), bundle(w, ra, rb));
        }
    };
}  // namespace

TEST_CASE("std operators: eq_ over TSBs that hold a fixed list of windows compares the whole value")
{
    stdlib::register_standard_operators();
    // The last elements agree again on the third tick, but the windows still
    // hold the difference of the second.
    const auto a = values<Int>(1, 2, 3), b = values<Int>(4, 5, 6), other = values<Int>(4, 7, 6);
    CHECK_OUTPUT((eval_node<WindowListBundleEquality<false>>(a, b, a, b)), values<Bool>(true, true, true));
    CHECK_OUTPUT((eval_node<WindowListBundleEquality<false>>(a, b, a, other)), values<Bool>(true, false, false));
    CHECK_OUTPUT((eval_node<WindowListBundleEquality<true>>(a, b, a, b)), values<Bool>(true, true, true));
    CHECK_OUTPUT((eval_node<WindowListBundleEquality<true>>(a, b, a, other)), values<Bool>(true, false, false));
}

namespace
{
    using EqDeclared  = TSB<"EqDeclaredInner", Field<"a", TS<Int>>, Field<"b", TS<Int>>>;
    using EqUnnamed   = UnNamedTSB<Field<"a", TS<Int>>, Field<"b", TS<Int>>>;
    using EqReordered = UnNamedTSB<Field<"b", TS<Int>>, Field<"a", TS<Int>>>;

    /** Forwards ``ts`` through a node, so its output has the type ``Bundle``. */
    template <typename Bundle>
    struct EqBundleSource
    {
        static constexpr auto name = "eq_bundle_source";

        static void eval(In<"a", TS<Int>> a, In<"b", TS<Int>> b, Out<Bundle> out)
        {
            out.template field<"a">().set(a.value());
            out.template field<"b">().set(b.value());
        }
    };

    /** ``eq_`` over two bundles that declare a named bundle field, the left one
        assembled from a port of type ``Bundle``. */
    template <typename Bundle, bool PassiveField = false>
    struct AssembledBundleEquality
    {
        static constexpr auto name = "assembled_bundle_equality";

        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Int>> a, Port<TS<Int>> b, Port<TS<Int>> c)
        {
            using Outer = UnNamedTSB<Field<"x", EqDeclared>, Field<"y", TS<Int>>>;
            const auto outer = [&](WiringPortRef x) {
                if constexpr (PassiveField) { x = x.with_arg_tag(WiringPortRef::ArgTag::Passive); }
                return Port<void>{w, WiringPortRef::structural_source(schema_descriptor<Outer>::ts_meta(),
                                                                      {std::move(x), a.erased()})};
            };
            return wire<stdlib::eq_, TS<Bool>>(w, outer(wire<EqBundleSource<Bundle>>(w, a, b).erased()),
                                               outer(wire<EqBundleSource<EqDeclared>>(w, a, c).erased()));
        }
    };
}  // namespace

TEST_CASE("std operators: eq_ compares the fields of an assembled TSB as the types it declares")
{
    stdlib::register_standard_operators();
    const auto a = values<Int>(1, none, 5, none, 6), b = values<Int>(2, 3, none, 8, none),
               c = values<Int>(2, none, 3, 8, 9);
    const auto equal = values<Bool>(true, false, true, true, false);
    CHECK_OUTPUT((eval_node<AssembledBundleEquality<EqDeclared>>(a, b, c)), equal);
    CHECK_OUTPUT((eval_node<AssembledBundleEquality<EqUnnamed>>(a, b, c)), equal);
    // Fields pair by name, not by position.
    CHECK_OUTPUT((eval_node<AssembledBundleEquality<EqReordered>>(a, b, c)), equal);
    // A field passive on both sides is sampled when another field ticks.
    CHECK_OUTPUT((eval_node<AssembledBundleEquality<EqUnnamed, true>>(a, b, c)),
                 values<Bool>(true, none, true, none, false));
}

TEST_CASE("std operators: eq_ and ne_ over fixed TSLs count a missing element as a difference")
{
    stdlib::register_standard_operators();
    const auto at = [](Int index, Int value) { return list_delta<TS<Int>>({{index, value}}); };
    const auto full = [] { return list_delta<TS<Int>>({{0, 1}, {1, 2}}); };

    const auto check = [](const auto &lhs, const auto &rhs, const auto &equal, const auto &different) {
        CHECK_OUTPUT((eval_node<stdlib::eq_, EqPair, EqPair>(lhs, rhs)), equal);
        CHECK_OUTPUT((eval_node<stdlib::ne_, EqPair, EqPair>(lhs, rhs)), different);
    };
    // [1, -] and [1, 2], then the left side completes.
    check(values<Value>(at(0, 1), at(1, 2)), values<Value>(full(), none),
          values<Bool>(false, true), values<Bool>(true, false));
    check(values<Value>(full(), none), values<Value>(at(0, 1), at(1, 2)),
          values<Bool>(false, true), values<Bool>(true, false));
    // [1, -] and [-, 2]: nothing to compare until both complete.
    check(values<Value>(at(0, 1), at(1, 2)), values<Value>(at(1, 2), at(0, 1)),
          values<Bool>(none, true), values<Bool>(none, false));
    // [1, -] twice: released hgraph does not call them equal.
    check(values<Value>(at(0, 1), at(1, 2)), values<Value>(at(0, 1), at(1, 2)),
          values<Bool>(false, true), values<Bool>(true, false));
    // Nothing has ticked at first.
    check(values<Value>(none, full()), values<Value>(none, full()),
          values<Bool>(none, true), values<Bool>(none, false));
}

TEST_CASE("std operators: ne_ over fixed TSLs is the negation of eq_")
{
    stdlib::register_standard_operators();
    // Within eq_'s tolerance, so not different either.
    CHECK_OUTPUT((eval_node<stdlib::ne_, TSL<TS<Float>, 2>, TSL<TS<Float>, 2>>(
                     values<Value>(list_delta<TS<Float>>({{0, 1.0}, {1, 2.0}})),
                     values<Value>(list_delta<TS<Float>>({{0, 1.0 + 1e-11}, {1, 2.0}})))),
                 values<Bool>(false));
}

TEST_CASE("std operators: eq_ and ne_ over nested TSLs count a missing element as a difference")
{
    stdlib::register_standard_operators();
    const auto pair = [](Int a, Int b) { return list_delta<TS<Int>>({{0, a}, {1, b}}); };
    const auto one = [](Int index, Int value) { return list_delta<TS<Int>>({{index, value}}); };

    const auto check = [](const auto &lhs, const auto &rhs, const auto &equal, const auto &different) {
        CHECK_OUTPUT((eval_node<stdlib::eq_, EqNest, EqNest>(lhs, rhs)), equal);
        CHECK_OUTPUT((eval_node<stdlib::ne_, EqNest, EqNest>(lhs, rhs)), different);
    };
    // [[1, 2], [3, -]] twice, then 4 on both.
    check(values<Value>(list_delta<EqPair>({{0, pair(1, 2)}, {1, one(0, 3)}}), list_delta<EqPair>({{1, one(1, 4)}})),
          values<Value>(list_delta<EqPair>({{0, pair(1, 2)}, {1, one(0, 3)}}), list_delta<EqPair>({{1, one(1, 4)}})),
          values<Bool>(false, true), values<Bool>(true, false));
    // [[1, 2], -] and [[1, 2], [3, 4]], then the left side completes.
    check(values<Value>(list_delta<EqPair>({{0, pair(1, 2)}}), list_delta<EqPair>({{1, pair(3, 4)}})),
          values<Value>(list_delta<EqPair>({{0, pair(1, 2)}, {1, pair(3, 4)}}), none),
          values<Bool>(false, true), values<Bool>(true, false));
}

TEST_CASE("std operators: eq_ and ne_ over TSBs count a missing field as a difference")
{
    stdlib::register_standard_operators();
    const auto check = [](const auto &la, const auto &lb, const auto &ra, const auto &rb,
                          const auto &equal, const auto &different) {
        CHECK_OUTPUT((eval_node<BundleComparison<stdlib::eq_, TS<Int>, TS<Int>>>(la, lb, ra, rb)), equal);
        CHECK_OUTPUT((eval_node<BundleComparison<stdlib::ne_, TS<Int>, TS<Int>>>(la, lb, ra, rb)), different);
        CHECK_OUTPUT((eval_node<ListOfBundlesComparison<stdlib::eq_, TS<Int>, TS<Int>>>(la, lb, ra, rb)), equal);
        CHECK_OUTPUT((eval_node<ListOfBundlesComparison<stdlib::ne_, TS<Int>, TS<Int>>>(la, lb, ra, rb)),
                     different);
    };
    const auto now = values<Int>(1, none), later = values<Int>(none, 2), never = values<Int>(none, none);
    // One side lacks b, then gets it.
    check(now, later, now, values<Int>(2, none), values<Bool>(false, true), values<Bool>(true, false));
    // Both lack b, then get it.
    check(now, later, now, later, values<Bool>(false, true), values<Bool>(true, false));
    // Both lack b throughout.
    check(now, never, now, never, values<Bool>(false, none), values<Bool>(true, none));

    // {1, -} and {-, 2}: nothing to compare until both complete.
    CHECK_OUTPUT((eval_node<BundleComparison<stdlib::eq_, TS<Int>, TS<Int>>>(
                     now, later, values<Int>(none, 1), values<Int>(2, none))),
                 values<Bool>(none, true));
    CHECK_OUTPUT((eval_node<BundleComparison<stdlib::ne_, TS<Int>, TS<Int>>>(
                     now, later, values<Int>(none, 1), values<Int>(2, none))),
                 values<Bool>(none, false));
}

TEST_CASE("std operators: eq_ over TSDs counts an element missing under a key as a difference")
{
    stdlib::register_standard_operators();
    const auto check = []<typename Element>(std::type_identity<Element>, const auto &lhs, const auto &rhs) {
        CHECK_OUTPUT((eval_node<stdlib::eq_, TSD<Int, Element>, TSD<Int, Element>>(lhs, rhs)),
                     values<Bool>(false, true));
    };
    const auto pair = [](Value list) { return dict_delta<Int, EqPair>({{7, std::move(list)}}); };
    const auto one  = [=](Int index, Int value) { return pair(list_delta<TS<Int>>({{index, value}})); };
    const auto bundle = [](std::optional<Int> a, std::optional<Int> b) {
        return dict_delta<Int, EqDeclared>({{7, tsb_delta<EqDeclared>(a, b)}});
    };
    // Both sides lack the element, then get it (hgraph#2489).
    check(std::type_identity<EqPair>{}, values<Value>(one(0, 1), one(1, 2)),
          values<Value>(one(0, 1), one(1, 2)));
    check(std::type_identity<EqDeclared>{}, values<Value>(bundle(1, std::nullopt), bundle(std::nullopt, 2)),
          values<Value>(bundle(1, std::nullopt), bundle(std::nullopt, 2)));
    // One side lacks it.
    check(std::type_identity<EqPair>{}, values<Value>(one(0, 1), one(1, 2)),
          values<Value>(pair(list_delta<TS<Int>>({{0, 1}, {1, 2}})), none));
    // No element has both sides: a key without an answer is a difference.
    check(std::type_identity<EqDeclared>{}, values<Value>(bundle(1, std::nullopt), bundle(std::nullopt, 2)),
          values<Value>(bundle(std::nullopt, 2), bundle(1, std::nullopt)));
}

TEST_CASE("std operators: a dictionary that has never ticked compares as an empty one inside a TSB")
{
    stdlib::register_standard_operators();
    const auto one = [] { return dict_delta<Int, TS<Int>>({{1, 1}}); };
    const auto a = values<Int>(1, none), late = values<Int>(none, 1);
    const auto check = [&](const auto &la, const auto &lb, const auto &rb, const auto &equal, const auto &different) {
        CHECK_OUTPUT((eval_node<BundleComparison<stdlib::eq_, TS<Int>, EqDict>>(la, lb, a, rb)), equal);
        CHECK_OUTPUT((eval_node<BundleComparison<stdlib::ne_, TS<Int>, EqDict>>(la, lb, a, rb)), different);
    };
    check(a, values<Value>(none, one()), values<Value>(none, one()), values<Bool>(true, true), values<Bool>(false, false));
    check(a, values<Value>(none, one()), values<Value>(one(), none), values<Bool>(false, true), values<Bool>(true, false));
    // The left bundle has no value until its integer ticks, so there is no result (hgraph#2565).
    check(late, values<Value>(none, none), values<Value>(none, none), values<Bool>(none, true), values<Bool>(none, false));
}

TEST_CASE("std operators: fixed TSL comparisons and extrema match Python contracts")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::eq_, TSL<TS<Int>, 2>, TSL<TS<Int>, 2>>(
                     values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 2}})),
                     values<Value>(list_delta<TS<Int>>({{0, 2}, {1, 3}})))),
                 values<Bool>(false));
    CHECK_OUTPUT((eval_node<stdlib::eq_, TSL<TS<Float>, 2>, TSL<TS<Float>, 2>>(
                     values<Value>(list_delta<TS<Float>>({{0, 1.0}, {1, 2.0}})),
                     values<Value>(list_delta<TS<Float>>({{0, 1.0 + 1e-11}, {1, 2.0}})))),
                 values<Bool>(true));
    CHECK_OUTPUT((eval_node<stdlib::ne_, TSL<TS<Int>, 2>, TSL<TS<Int>, 2>>(
                     values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 2}})),
                     values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 2}})))),
                 values<Bool>(false));
    CHECK_OUTPUT((eval_node<stdlib::min_, TSL<TS<Int>, 2>, TSL<TS<Int>, 2>>(
                     values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 2}})),
                     values<Value>(list_delta<TS<Int>>({{0, 2}, {1, 3}})))),
                 values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 2}})));
    CHECK_OUTPUT((eval_node<stdlib::max_, TSL<TS<Float>, 2>, TSL<TS<Float>, 2>>(
                     values<Value>(list_delta<TS<Float>>({{0, 1.0}, {1, 2.0}})),
                     values<Value>(list_delta<TS<Float>>({{0, 2.0}, {1, 3.0}})))),
                 values<Value>(list_delta<TS<Float>>({{0, 2.0}, {1, 3.0}})));
}

TEST_CASE("std operators: fixed TSL binary aggregations map elementwise")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::sum_, TSL<TS<Int>, 2>, TSL<TS<Int>, 2>>(
                     values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 2}})),
                     values<Value>(list_delta<TS<Int>>({{0, 2}, {1, 3}})))),
                 values<Value>(list_delta<TS<Int>>({{0, 3}, {1, 5}})));
    CHECK_OUTPUT((eval_node<stdlib::mean, TSL<TS<Int>, 2>, TSL<TS<Int>, 2>>(
                     values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 2}})),
                     values<Value>(list_delta<TS<Int>>({{0, 2}, {1, 3}})))),
                 values<Value>(list_delta<TS<Float>>({{0, 1.5}, {1, 2.5}})));
}

TEST_CASE("std operators: replace honours the Python replacement template")
{
    stdlib::register_standard_operators();

    // ``replace`` is ``re.sub`` upstream, so the template is Python's: groups
    // are backslash-numbered, ``$`` is an ordinary character, and the usual
    // string escapes are processed. Asserted end to end, because the template
    // is compiled into pieces and applied by hand -- there is no intermediate
    // encoding worth pinning on its own.
    const auto replaced = [](const char *pattern, const char *repl, const char *subject) {
        return eval_node<stdlib::replace>(values<Str>(Str{pattern}), values<Str>(Str{repl}),
                                          values<Str>(Str{subject}));
    };

    SECTION("group references")
    {
        CHECK_OUTPUT(replaced("(a)(b)", "\\2\\1", "abab"), values<Str>(Str{"baba"}));
        CHECK_OUTPUT(replaced("(a)(b)", "\\g<2>\\g<1>", "ab"), values<Str>(Str{"ba"}));
        CHECK_OUTPUT(replaced("(a)(b)", "\\g<0>", "ab"), values<Str>(Str{"ab"}));
    }

    SECTION("a reference keeps its boundary against a following digit")
    {
        // std::regex_replace's ``$nn`` takes two digits, so encoding these as
        // ``$12`` would read as group 12. Not encoding is the fix.
        CHECK_OUTPUT(replaced("(a)", "\\g<1>2", "a"), values<Str>(Str{"a2"}));
        // ``\\12`` is group 12, not group 1 then '2' -- so with one group it
        // is rejected, exactly as Python rejects it. ``\\g<1>`` is the only
        // spelling that can express the boundary, which is why it must survive.
        CHECK_THROWS(replaced("(a)", "\\1" "2", "a"));
    }

    SECTION("a dollar is an ordinary character")
    {
        CHECK_OUTPUT(replaced("(a)", "$1", "a"), values<Str>(Str{"$1"}));
        CHECK_OUTPUT(replaced("(a)", "$&", "a"), values<Str>(Str{"$&"}));
    }

    SECTION("string escapes are processed")
    {
        CHECK_OUTPUT(replaced("(a)", "x\\ny", "a"), values<Str>(Str{"x\ny"}));
        CHECK_OUTPUT(replaced("(a)", "\\\\", "a"), values<Str>(Str{"\\"}));
        // Three octal digits are a character; one or two are a group.
        CHECK_OUTPUT(replaced("(a)", "\\012", "a"), values<Str>(Str{"\n"}));
        // An octal escape is a character, written as UTF-8: ASCII is one
        // byte, U+0080..U+00FF two, never the raw code-point byte.
        CHECK_OUTPUT(replaced("(a)", "\\101", "a"), values<Str>(Str{"A"}));
        CHECK_OUTPUT(replaced("(a)", "\\177", "a"), values<Str>(Str{"\x7f"}));
        CHECK_OUTPUT(replaced("(a)", "\\200", "a"), values<Str>(Str{"\xc2\x80"}));
        CHECK_OUTPUT(replaced("(a)", "[\\351]", "a"), values<Str>(Str{"[\xc3\xa9]"}));
        CHECK_OUTPUT(replaced("(a)", "\\377", "a"), values<Str>(Str{"\xc3\xbf"}));
        // A leading zero takes at most two more digits: \035 then '1'.
        CHECK_OUTPUT(replaced("(a)", "\\0351", "a"), values<Str>(Str{"\x1d" "1"}));
        // A backslash before a non-alphanumeric stays two characters.
        CHECK_OUTPUT(replaced("(a)", "\\-", "a"), values<Str>(Str{"\\-"}));
    }

    SECTION("an unmatched group contributes nothing")
    {
        CHECK_OUTPUT(replaced("(a)|(b)", "[\\2]", "a"), values<Str>(Str{"[]"}));
    }

    SECTION("invalid templates are rejected as upstream rejects them")
    {
        using stdlib::string_impl_detail::compile_replacement_template;
        CHECK_THROWS_AS(compile_replacement_template(Str{"\\9"}, 1), std::invalid_argument);
        CHECK_THROWS_AS(compile_replacement_template(Str{"\\q"}, 1), std::invalid_argument);
        CHECK_THROWS_AS(compile_replacement_template(Str{"\\g<name>"}, 1), std::invalid_argument);
        CHECK_THROWS_AS(compile_replacement_template(Str{"\\g<1"}, 1), std::invalid_argument);
        CHECK_THROWS_AS(compile_replacement_template(Str{"trailing\\"}, 1), std::invalid_argument);
        // Python rejects an octal escape above \377 rather than truncating it.
        CHECK_THROWS_AS(compile_replacement_template(Str{"\\400"}, 1), std::invalid_argument);
        CHECK_THROWS_AS(compile_replacement_template(Str{"\\777"}, 1), std::invalid_argument);
        CHECK_NOTHROW(compile_replacement_template(Str{"\\377"}, 1));
    }
}

TEST_CASE("std operators: replace re-compiles the template when either input changes")
{
    stdlib::register_standard_operators();

    // The compiled template is cached beside the regex and validated against
    // its group count, so a change to either must recompile.
    CHECK_OUTPUT(eval_node<stdlib::replace>(values<Str>(Str{"(a)(b)"}, Str{"(a)(b)"}, Str{"(ab)"}),
                                            values<Str>(Str{"\\2\\1"}, Str{"\\1\\2"}, Str{"[\\1]"}),
                                            values<Str>(Str{"ab"}, Str{"ab"}, Str{"ab"})),
                 values<Str>(Str{"ba"}, Str{"ab"}, Str{"[ab]"}));
}

TEST_CASE("std operators: string operators support replace substr and container basics")
{
    stdlib::register_standard_operators();

    // hgraph shape: TSB{is_match: TS[bool], groups: TS[tuple[str, ...]]}.
    const auto match_delta = [](Bool flag, std::optional<std::vector<Str>> groups) {
        const auto *schema = stdlib::match_impl::result_schema();
        BundleBuilder builder{ValuePlanFactory::instance().type_for(schema->delta_value_schema)};
        builder.set("is_match", Value{flag});
        if (groups.has_value())
        {
            const auto *groups_meta = schema->fields()[1].type->value_schema;
            ListBuilder items{ValuePlanFactory::instance().type_for(groups_meta->element_type)};
            for (const Str &group : *groups) { items.push_back(group); }
            builder.set("groups", items.build());
        }
        return builder.build();
    };
    // a match with no capture groups still writes groups = () (hgraph shape)
    CHECK_OUTPUT(eval_node<stdlib::match_>(values<Str>(Str{"a"}), values<Str>(Str{"a"})),
                 values<Value>(match_delta(true, std::vector<Str>{})));
    CHECK_OUTPUT(eval_node<stdlib::match_>(values<Str>(Str{"(a)"}), values<Str>(Str{"aa"})),
                 values<Value>(match_delta(true, std::vector<Str>{Str{"a"}})));
    CHECK_OUTPUT(eval_node<stdlib::match_>(values<Str>(Str{"a"}), values<Str>(Str{"b"})),
                 values<Value>(match_delta(false, std::nullopt)));
    CHECK_OUTPUT(eval_node<stdlib::replace>(values<Str>(Str{"a"}, Str{"^a"}),
                                            values<Str>(Str{"z"}, Str{"z"}),
                                            values<Str>(Str{"abcabcabc"}, Str{"abcabcabc"})),
                 values<Str>(Str{"zbczbczbc"}, Str{"zbcabcabc"}));
    CHECK_OUTPUT(eval_node<stdlib::substr>(values<Str>(Str{"abcdef"}, Str{"abcdef"}, Str{"abcdef"}),
                                           values<Int>(0, 2, 1),
                                           values<Int>(3, 4, 5)),
                 values<Str>(Str{"abc"}, Str{"cd"}, Str{"bcde"}));
    CHECK_OUTPUT(eval_node<stdlib::contains_>(values<Str>(Str{"abc"}, none, Str{}),
                                              values<Str>(Str{"z"}, Str{"bc"}, Str{})),
                 values<Bool>(false, true, true));
    CHECK_OUTPUT(eval_node<stdlib::len_>(values<Str>(Str{}, Str{"abc"})), values<Int>(0, 3));
    CHECK_OUTPUT(eval_node<stdlib::is_empty>(values<Str>(Str{}, Str{"abc"})), values<Bool>(true, false));
    CHECK_OUTPUT(eval_node<stdlib::getitem_>(values<Str>(Str{"abc"}, Str{"abc"}), values<Int>(1, -1)),
                 values<Str>(Str{"b"}, Str{"c"}));

    CHECK_OUTPUT(eval_node<SplitToPairGraph>(values<Str>(Str{"a,b,c"})),
                 values<Value>(list_delta<TS<Str>>({{0, Str{"a"}}, {1, Str{"b,c"}}})));

    WiringArg split_source;
    split_source.kind        = WiringArg::Kind::TimeSeries;
    split_source.port.schema = ts_type<TS<Str>>();

    WiringArg split_separator;
    split_separator.kind         = WiringArg::Kind::Scalar;
    split_separator.scalar_value = Value{Str{","}};
    split_separator.scalar_meta  = split_separator.scalar_value.schema();

    std::array<WiringArg, 2> unresolved_split_args{split_source, split_separator};
    // hgraph parity: split WITHOUT an expected type resolves to the default
    // TS[tuple[str, ...]] shape (all splits).
    {
        ResolvedOperatorCall default_split = OperatorRegistry::instance().resolve(
            "split", std::span<const WiringArg>{unresolved_split_args.data(), unresolved_split_args.size()}, true);
        const auto *out = default_split.map.find_ts("O");
        REQUIRE(out != nullptr);
        CHECK(out->value_schema->value_kind() == ValueTypeKind::List);
        CHECK(out->value_schema->has(ValueTypeFlags::VariadicTuple));
    }

    ResolvedOperatorCall resolved_split = OperatorRegistry::instance().resolve(
        "split", std::span<const WiringArg>{unresolved_split_args.data(), unresolved_split_args.size()}, true,
        ts_type<TSL<TS<Str>, 2>>());
    REQUIRE(resolved_split.map.find_size("N").has_value());
    CHECK(*resolved_split.map.find_size("N") == 2);
    CHECK(ts_pattern_resolve(resolved_split.impl->output, resolved_split.map) == ts_type<TSL<TS<Str>, 2>>());

    CHECK_OUTPUT(eval_node<JoinDefaultGraph>(values<Value>(list_delta<TS<Str>>({{0, Str{"a"}}, {2, Str{"c"}}}),
                                                           list_delta<TS<Str>>({{1, Str{"b"}}}))),
                 values<Str>(Str{"a,c"}, Str{"a,b,c"}));
    CHECK_OUTPUT(eval_node<JoinStrictGraph>(values<Value>(list_delta<TS<Str>>({{0, Str{"a"}}, {2, Str{"c"}}}),
                                                          list_delta<TS<Str>>({{1, Str{"b"}}}))),
                 values<Str>(none, Str{"a,b,c"}));

    CHECK_OUTPUT(eval_node<FormatArgsGraph>(values<Str>(Str{"{} is a test {}"}, none),
                                            values<Int>(1, 2),
                                            values<Str>(Str{"a"}, Str{"b"})),
                 values<Str>(Str{"1 is a test a"}, Str{"2 is a test b"}));
    CHECK_OUTPUT(eval_node<FormatNoArgsGraph>(values<Str>(Str{"plain"}, Str{"escaped {{brace}}"})),
                 values<Str>(Str{"plain"}, Str{"escaped {brace}"}));
    CHECK_OUTPUT(eval_node<FormatBoolGraph>(values<Bool>(true, false)),
                 values<Str>(Str{"value=True"}, Str{"value=False"}));
    CHECK_OUTPUT(eval_node<FormatKwargsGraph>(values<Str>(Str{"{ts1} is a test {ts2}"}, none),
                                              values<Int>(1, 2),
                                              values<Str>(Str{"a"}, Str{"b"})),
                 values<Str>(Str{"1 is a test a"}, Str{"2 is a test b"}));
    CHECK_OUTPUT(eval_node<FormatMixedGraph>(values<Str>(Str{"{ts1} is a test {ts2}"}, none),
                                             values<Float>(1.1, 1.2),
                                             values<Int>(1, 2),
                                             values<Str>(Str{"a"}, Str{"b"})),
                 values<Str>(Str{"1 is a test a"}, Str{"2 is a test b"}));
    CHECK_OUTPUT(eval_node<FormatSampledGraph>(values<Str>(Str{"{} is a test {}"}, none, none, none),
                                               values<Int>(1, 2, 3, 4),
                                               values<Str>(Str{"a"}, Str{"b"}, Str{"c"}, Str{"d"})),
                 values<Str>(none, none, Str{"3 is a test c"}, none));
}

TEST_CASE("std operators: collection container operators support TSS TSD and fixed TSL")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::len_, TSS<Int>>(values<Value>(set_delta<Int>({}, {}),
                                                                  set_delta<Int>({1}, {}),
                                                                  set_delta<Int>({2, 3}, {}),
                                                                  set_delta<Int>({}, {1})))),
                 values<Int>(0, 1, 3, 2));
    CHECK_OUTPUT((eval_node<stdlib::is_empty, TSS<Int>>(values<Value>(none,
                                                                      set_delta<Int>({1}, {}),
                                                                      set_delta<Int>({2}, {}),
                                                                      set_delta<Int>({}, {1}),
                                                                      set_delta<Int>({}, {2})))),
                 values<Bool>(true, false, none, none, true));
    CHECK_OUTPUT((eval_node<stdlib::contains_, TSS<Int>>(values<Value>(set_delta<Int>({1, 2, 3}, {})),
                                                         values<Int>(1, 4))),
                 values<Bool>(true, false));
    CHECK_OUTPUT((eval_node<stdlib::contains_, TSS<Int>>(
                     values<Value>(none, set_delta<Int>({1}, {})),
                     values<Int>(1, 1))),
                 values<Bool>(false, true));
    CHECK_OUTPUT((eval_node<stdlib::contains_, TSS<Int>, TSS<Int>>(
                     values<Value>(set_delta<Int>({1, 2, 3}, {})),
                     values<Value>(set_delta<Int>({1, 2}, {}), set_delta<Int>({4}, {1, 2})))),
                 values<Bool>(true, false));

    CHECK_OUTPUT((eval_node<stdlib::len_, TSD<Int, TS<Int>>>(values<Value>(dict_delta<Int, TS<Int>>({}),
                                                                           dict_delta<Int, TS<Int>>({{0, 1}}),
                                                                           dict_delta<Int, TS<Int>>({}, {0})))),
                 values<Int>(0, 1, 0));

    CHECK_OUTPUT((eval_node<stdlib::values_, TSD<Int, TS<Int>>>(
                     values<Value>(dict_delta<Int, TS<Int>>({{1, 4}, {2, 5}, {3, 6}}),
                                   dict_delta<Int, TS<Int>>({}, {1})))),
                 values<Value>(set_delta<Int>({4, 5, 6}, {}), set_delta<Int>({}, {4})));

    // A NEVER-VALID input (upstream parity): len_ stays silent until the
    // first real delta (issue #116 family); contains_ SEEDS False — upstream
    // initializes the contains ref-output before the container first ticks
    // (issue #149); is_empty (above) keeps its True start tick per the
    // upstream port.
    CHECK_OUTPUT((eval_node<stdlib::len_, TSS<Int>>(values<Value>(none, set_delta<Int>({1}, {})))),
                 values<Int>(none, 1));
    CHECK_OUTPUT((eval_node<stdlib::len_, TSD<Int, TS<Int>>>(
                     values<Value>(none, dict_delta<Int, TS<Int>>({{1, 1}})))),
                 values<Int>(none, 1));
    CHECK_OUTPUT((eval_node<stdlib::contains_, TSD<Int, TS<Int>>>(
                     values<Value>(none, dict_delta<Int, TS<Int>>({{1, 10}})),
                     values<Int>(1, none))),
                 values<Bool>(false, true));
    CHECK_OUTPUT((eval_node<stdlib::contains_, TSS<Int>, TSS<Int>>(
                     values<Value>(none, set_delta<Int>({1, 2}, {})),
                     values<Value>(set_delta<Int>({1}, {}), none))),
                 values<Bool>(none, true));

    // Removal-driven re-ticks over EXPLICIT removal deltas — plain correct
    // behaviour on which both runtimes agree (the #120/#129 divergences were
    // the harness None-convention, hhenson/hgraph#363, not len semantics):
    // a partial removal shrinks len_, emptying flips is_empty, removing the
    // probed key flips contains_.
    CHECK_OUTPUT((eval_node<stdlib::len_, TSD<Int, TS<Int>>>(
                     values<Value>(dict_delta<Int, TS<Int>>({{1, 1}, {2, 2}}),
                                   dict_delta<Int, TS<Int>>({}, {1})))),
                 values<Int>(2, 1));
    CHECK_OUTPUT((eval_node<stdlib::len_, TSD<Int, TS<Int>>>(
                     values<Value>(dict_delta<Int, TS<Int>>({{1, 1}, {2, 2}}),
                                   dict_delta<Int, TS<Int>>({{2, 5}}, {1})))),
                 values<Int>(2, 1));
    CHECK_OUTPUT((eval_node<stdlib::is_empty, TSD<Int, TS<Int>>>(
                     values<Value>(dict_delta<Int, TS<Int>>({{1, 1}}),
                                   dict_delta<Int, TS<Int>>({}, {1}),
                                   dict_delta<Int, TS<Int>>({{2, 2}})))),
                 values<Bool>(false, true, false));
    CHECK_OUTPUT((eval_node<stdlib::contains_, TSD<Int, TS<Int>>>(
                     values<Value>(dict_delta<Int, TS<Int>>({{1, 10}}),
                                   dict_delta<Int, TS<Int>>({}, {1})),
                     values<Int>(1, none))),
                 values<Bool>(true, false));
    CHECK_OUTPUT((eval_node<stdlib::is_empty, TSD<Int, TS<Int>>>(values<Value>(none,
                                                                               dict_delta<Int, TS<Int>>({{1, 1}}),
                                                                               dict_delta<Int, TS<Int>>({{2, 2}}),
                                                                               dict_delta<Int, TS<Int>>({}, {1}),
                                                                               dict_delta<Int, TS<Int>>({}, {2})))),
                 values<Bool>(true, false, none, none, true));
    CHECK_OUTPUT((eval_node<stdlib::contains_, TSD<Int, TS<Int>>>(
                     values<Value>(dict_delta<Int, TS<Int>>({{1, 10}, {2, 20}})), values<Int>(1, 3))),
                 values<Bool>(true, false));
    CHECK_OUTPUT(eval_node<stdlib::make_tsd>(
                     Str{"key"}, values<Int>(1, 2)),
                 values<Value>(dict_delta<Str, TS<Int>>({{Str{"key"}, 1}}),
                               dict_delta<Str, TS<Int>>({{Str{"key"}, 2}})));

    CHECK_OUTPUT((eval_node<stdlib::len_, TSL<TS<Int>, 2>>(values<Value>(list_delta<TS<Int>>({}),
                                                                         list_delta<TS<Int>>({{0, 1}}),
                                                                         list_delta<TS<Int>>({{1, 2}})))),
                 values<Int>(2, none, none));
    CHECK_OUTPUT((eval_node<stdlib::len_, TSL<TS<Int>, 4>>(values<Value>(list_delta<TS<Int>>({1, 2, 3, 4})))),
                 values<Int>(4));
    CHECK_OUTPUT(eval_node<DynamicTslGetitemGraph>(values<Value>(list_delta<TS<Int>>({1, 10}),
                                                                  list_delta<TS<Int>>({2, 20}),
                                                                  list_delta<TS<Int>>({3, 30}),
                                                                  list_delta<TS<Int>>({4, 40})),
                                                    values<Int>(0, none, 1, none)),
                 values<Int>(1, 2, 30, 40));
    CHECK_OUTPUT(eval_node<DynamicTsdGetitemGraph>(
                     values<Value>(dict_delta<Int, TS<Int>>({{1, 10}, {2, 20}}),
                                   dict_delta<Int, TS<Int>>({{1, 11}}),
                                   dict_delta<Int, TS<Int>>({}, {1}),
                                   dict_delta<Int, TS<Int>>({{1, 12}}),
                                   dict_delta<Int, TS<Int>>({{2, 22}})),
                     values<Int>(1, none, none, none, 2)),
                 values<Int>(10, 11, none, 12, 22));
    CHECK_OUTPUT((eval_node<stdlib::index_of, TSL<TS<Int>, 3>>(
                     values<Value>(list_delta<TS<Int>>({1, 2, 3}),
                                   none,
                                   list_delta<TS<Int>>({2, 3, 4}),
                                   list_delta<TS<Int>>({-1, 0, 1})),
                     values<Int>(2, 1))),
                 values<Int>(1, 0, -1, 2));
}

TEST_CASE("growing list selection becomes invalid outside the live extent and rebinds on regrowth")
{
    stdlib::register_standard_operators();
    const auto input = values<Value>(dynamic_list_delta<TS<Int>>({{0, 1}, {1, 2}, {2, 3}}, {}, 3),
                                     dynamic_list_delta<TS<Int>>({}, {1, 2}, 1), none,
                                     dynamic_list_delta<TS<Int>>({{1, 7}}, {}, 2));
    const auto clock = values<Int>(0, 1, 2, 3);
    CHECK_OUTPUT(eval_node<GrowingListSelection>(input, values<Int>(1), clock), values<Int>(2, -1, -1, 7));
    CHECK_OUTPUT(eval_node<GrowingListSelection>(input, values<Int>(-2), clock), values<Int>(2, -1, -1, 1));
}

TEST_CASE("std operators: a set and a scalar combine whichever ticks first")
{
    stdlib::register_standard_operators();

    const auto set = values<Value>(set_delta<Int>({1, 2, 3}, {}), none, none);
    // A later scalar still adds to, or takes from, what the output holds.
    CHECK_OUTPUT((eval_node<stdlib::add_, TSS<Int>>(set, values<Int>(none, 4, 5))),
                 values<Value>(none, set_delta<Int>({1, 2, 3, 4}, {}), set_delta<Int>({5}, {})));
    CHECK_OUTPUT((eval_node<stdlib::sub_, TSS<Int>>(set, values<Int>(none, 3, 1))),
                 values<Value>(none, set_delta<Int>({1, 2}, {}), set_delta<Int>({}, {1})));

    // The set ticks again in the cycle the scalar arrives.
    const auto moving = values<Value>(set_delta<Int>({1, 2}, {}), set_delta<Int>({3}, {1}));
    CHECK_OUTPUT((eval_node<stdlib::add_, TSS<Int>>(moving, values<Int>(none, 9))),
                 values<Value>(none, set_delta<Int>({2, 3, 9}, {})));
    CHECK_OUTPUT((eval_node<stdlib::sub_, TSS<Int>>(moving, values<Int>(none, 3))),
                 values<Value>(none, set_delta<Int>({2}, {})));

    // Nothing left is a published empty set.
    CHECK_OUTPUT((eval_node<stdlib::sub_, TSS<Int>>(values<Value>(set_delta<Int>({3}, {}), none),
                                                    values<Int>(none, 3))),
                 values<Value>(none, set_delta<Int>({}, {})));
}

TEST_CASE("std operators: index_of waits for a list with something in it")
{
    stdlib::register_standard_operators();

    // Nothing to search yet: no answer, rather than "-1, not found". The list
    // input is validity-checked, and a collection becomes valid once at least
    // one child has a value (parity #861).
    CHECK_OUTPUT((eval_node<stdlib::index_of, TSL<TS<Int>, 2>>(
                     values<Value>(none, none),
                     values<Int>(none, 0))),
                 values<Int>(none, none));

    // The item arrives first; the answer waits for the list, then says -1.
    CHECK_OUTPUT((eval_node<stdlib::index_of, TSL<TS<Int>, 2>>(
                     values<Value>(none, list_delta<TS<Int>>({5, 7})),
                     values<Int>(3, none))),
                 values<Int>(none, -1));
}

TEST_CASE("std operators: index_of searches a partly valid list")
{
    stdlib::register_standard_operators();

    // One valid child is enough -- the gaps are skipped, not waited for.
    CHECK_OUTPUT((eval_node<stdlib::index_of, TSL<TS<Int>, 2>>(
                     values<Value>(none, list_delta<TS<Int>>({{0, 5}})),
                     values<Int>(none, 5))),
                 values<Int>(none, 0));
    CHECK_OUTPUT((eval_node<stdlib::index_of, TSL<TS<Int>, 2>>(
                     values<Value>(none, list_delta<TS<Int>>({{0, 5}})),
                     values<Int>(none, 9))),
                 values<Int>(none, -1));
}

TEST_CASE("static input activity: TSD structural subscriptions ignore child value ticks")
{
    const auto input = values<Value>(dict_delta<Int, TS<Int>>({{1, 10}}),
                                     dict_delta<Int, TS<Int>>({{1, 11}}),
                                     dict_delta<Int, TS<Int>>({{2, 20}}),
                                     dict_delta<Int, TS<Int>>({{1, 12}}),
                                     dict_delta<Int, TS<Int>>({}, {2}));
    const auto expected = values<Int>(1, none, 2, none, 3);

    CHECK_OUTPUT(eval_node<StructuralTsdActivityGraph>(input), expected);
    CHECK_OUTPUT(eval_node<StructuralLinkedTsdActivityGraph>(input), expected);
}

TEST_CASE("std operators: TSB container access projects structural and peered fields")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<StructuralTsbContainerAccessGraph>(values<Int>(1, 10),
                                                              values<Str>(Str{"xy"}, Str{"abcd"})),
                 values<Int>(3, 14));
    CHECK_OUTPUT(eval_node<PeeredTsbContainerAccessGraph>(values<Int>(2, 20),
                                                          values<Str>(Str{"abc"}, Str{"z"})),
                 values<Int>(5, 21));
}

TEST_CASE("std operators: keyed bundle projection exposes the response field")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT(
        eval_node<KeyedHandlerResponseProjectionGraph>(
            values<Value>(
                dict_delta<Int, HandlerOutputBundle>(
                    {{1, tsb_delta<HandlerOutputBundle>(Int{10}, Str{"first"})},
                     {2, tsb_delta<HandlerOutputBundle>(Int{20}, Str{"second"})}}),
                dict_delta<Int, HandlerOutputBundle>(
                    {{1, tsb_delta<HandlerOutputBundle>(Int{11}, std::nullopt)}}),
                dict_delta<Int, HandlerOutputBundle>({}, {2}))),
        values<Value>(dict_delta<Int, TS<Int>>({{1, 10}, {2, 20}}),
                      dict_delta<Int, TS<Int>>({{1, 11}}),
                      dict_delta<Int, TS<Int>>({}, {2})));
}

TEST_CASE("std operators: keyed compound scalar projection exposes the response field")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT(
        eval_node<KeyedCompoundResponseProjectionGraph>(
            values<Value>(
                handler_response_dict_delta(
                    {{1, handler_response_value(Int{10}, Str{"first"})},
                     {2, handler_response_value(Int{20}, Str{"second"})}}),
                handler_response_dict_delta(
                    {{1, handler_response_value(Int{10}, Str{"updated"})}}),
                handler_response_dict_delta({}, {2}))),
        values<Value>(dict_delta<Int, TS<Int>>({{1, 10}, {2, 20}}),
                      dict_delta<Int, TS<Int>>({{1, 10}}),
                      dict_delta<Int, TS<Int>>({}, {2})));
}

TEST_CASE("std operators: active reference topology receives one explicit startup sample")
{
    stdlib::register_standard_operators();

    // ForwardReference has no hand-written schedule_on_start flag. Static C++
    // authoring infers the startup sample from its active REF input, after
    // which target value ticks flow through the published reference directly.
    CHECK_OUTPUT(eval_node<ForwardReferenceGraph>(values<Int>(1, 2)), values<Int>(1, 2));

    CHECK_OUTPUT(eval_node<CombineTsdReferenceTopologyGraph>(values<Int>(1, 2), values<Int>(3, none)),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a", 1}, {"b", 3}}),
                               dict_delta<Str, TS<Int>>({{"a", 2}})));
}

TEST_CASE("std operators: fixed TSL scalar indexing is a structural projection")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<FixedTslFirstGraph>(
                     values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 2}}),
                                   list_delta<TS<Int>>({{0, 3}, {1, 4}}),
                                   list_delta<TS<Int>>({{1, 5}}))),
                 values<Int>(1, 3, none));
}

TEST_CASE("std operators: TSB len and is_empty are schema metadata")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<TsbContainerMetadataGraph>(values<Int>(1), values<Str>(Str{"x"})), values<Bool>(true));
}

TEST_CASE("std operators: TSB aggregates skip a field that has never ticked (hgraph#2346)")
{
    stdlib::register_standard_operators();

    // c ticks for the first time in the third cycle.
    const auto a       = values<Int>(7, none, none);
    const auto b       = values<Int>(none, 8, none);
    const auto minus_a = values<Int>(-8, none, none);
    const auto minus_b = values<Int>(none, -7, none);
    const auto c       = values<Int>(none, none, 3);
    CHECK_OUTPUT((eval_node<TsbAggregateGraph<stdlib::min_, Int>>(a, b, c)), values<Int>(7, 7, 3));
    CHECK_OUTPUT((eval_node<TsbAggregateGraph<stdlib::max_, Int>>(minus_a, minus_b, c)), values<Int>(-8, -7, 3));
    CHECK_OUTPUT((eval_node<TsbAggregateGraph<stdlib::sum_, Int>>(a, b, c)), values<Int>(7, 15, 18));
    CHECK_OUTPUT((eval_node<TsbAggregateGraph<stdlib::mean, Float>>(a, b, c)), values<Float>(7.0, 7.5, 6.0));
}

TEST_CASE("std operators: TSB itemwise arithmetic maps each field through the scalar operators")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<TsbAddGraph>(values<Int>(1, 10),
                                        values<Float>(2.5, 1.0),
                                        values<Int>(3, 4),
                                        values<Float>(4.5, 2.0)),
                 values<Value>(tsb_delta<NumericTsbBundle>(Int{4}, Float{7.0}),
                               tsb_delta<NumericTsbBundle>(Int{14}, Float{3.0})));
    CHECK_OUTPUT(eval_node<TsbDivGraph>(values<Int>(8),
                                        values<Float>(9.0),
                                        values<Int>(4),
                                        values<Float>(3.0)),
                 values<Value>(tsb_delta<FloatTsbBundle>(Float{2.0}, Float{3.0})));
    CHECK_OUTPUT(eval_node<TsbUnaryGraph>(values<Int>(3), values<Float>(-4.5)),
                 values<Value>(tsb_delta<NumericTsbBundle>(Int{-3}, Float{4.5})));
}

TEST_CASE("std operators: dedup suppresses unchanged TSB fields independently")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<TsbDedupGraph>(values<Int>(1, 1, 2, 2),
                                          values<Str>(Str{"x"}, Str{"y"}, Str{"y"}, Str{"y"})),
                 values<Value>(tsb_delta<ContainerAccessBundle>(Int{1}, Str{"x"}),
                               tsb_delta<ContainerAccessBundle>(std::nullopt, Str{"y"}),
                               tsb_delta<ContainerAccessBundle>(Int{2}, std::nullopt),
                               none));
}

TEST_CASE("std operators: dedup preserves a named TSB schema")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<NamedTsbDedupGraph>(values<Int>(1, 1, 2),
                                               values<Str>(Str{"x"}, Str{"y"}, Str{"y"})),
                 values<Value>(tsb_delta<NamedContainerAccessBundle>(Int{1}, Str{"x"}),
                               tsb_delta<NamedContainerAccessBundle>(std::nullopt, Str{"y"}),
                               tsb_delta<NamedContainerAccessBundle>(Int{2}, std::nullopt)));
}

TEST_CASE("std operators: dedup projects a named TSB through REF")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<RefNamedTsbDedupGraph>(values<Int>(1, 1, 2),
                                                  values<Str>("x", "x", "y")),
                 values<Value>(tsb_delta<NamedContainerAccessBundle>(Int{1}, Str{"x"}),
                               none,
                               tsb_delta<NamedContainerAccessBundle>(Int{2}, Str{"y"})));
}

TEST_CASE("std operators: TSB itemwise bitwise and analytics reuse field operator resolution")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<TsbBitwiseGraph>(values<Int>(7),
                                            values<Int>(8),
                                            values<Int>(5),
                                            values<Int>(9)),
                 values<Value>(tsb_delta<IntTsbBundle>(Int{2}, Int{1})));
    CHECK_OUTPUT(eval_node<TsbMeanGraph>(values<Int>(7),
                                         values<Float>(8.0),
                                         values<Int>(5),
                                         values<Float>(9.0)),
                 values<Value>(tsb_delta<FloatTsbBundle>(Float{6.0}, Float{8.5})));
    CHECK_OUTPUT(eval_node<TsbMinGraph>(values<Int>(7),
                                        values<Str>(Str{"8"}),
                                        values<Int>(5),
                                        values<Str>(Str{"9"})),
                 values<Value>(tsb_delta<ContainerAccessBundle>(Int{5}, Str{"8"})));
    CHECK_OUTPUT(eval_node<TsbMaxGraph>(values<Int>(7),
                                        values<Str>(Str{"8"}),
                                        values<Int>(5),
                                        values<Str>(Str{"9"})),
                 values<Value>(tsb_delta<ContainerAccessBundle>(Int{7}, Str{"9"})));
}

TEST_CASE("std operators: convert copies an Arrow Series into a native variadic tuple")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<SeriesToTupleGraph>(
                     values<Series>(int_series({}), int_series({Int{1}}),
                                    int_series({Int{2}, std::nullopt, Int{3}}))),
                 values<Value>(int_tuple({}), int_tuple({Int{1}}),
                               nullable_int_tuple({Int{2}, std::nullopt, Int{3}})));
}

namespace
{
    using IntTuple = TS<HomogeneousTuple<Int>>;

    template <typename From, typename To>
    struct ConvertGraph
    {
        static constexpr auto name = "convert_graph";

        static Port<To> compose(Wiring &w, Port<From> ts) { return wire<stdlib::convert, To>(w, ts); }
    };

    template <typename From, typename To>
    struct CollectGraph
    {
        static constexpr auto name = "collect_graph";

        static Port<To> compose(Wiring &w, Port<From> ts) { return wire<stdlib::collect, To>(w, ts); }
    };
}  // namespace

TEST_CASE("std operators: tuple operators keep an unset element unset")
{
    stdlib::register_standard_operators();

    using Elements = std::vector<std::optional<Int>>;
    const auto joined = [](Elements lhs, const Elements &rhs) {
        lhs.insert(lhs.end(), rhs.begin(), rhs.end());
        return lhs;
    };

    for (const Elements &elements : {Elements{std::nullopt, 1, 2}, Elements{1, std::nullopt, 2},
                                     Elements{1, 2, std::nullopt}})
    {
        const auto input = values<Value>(nullable_int_tuple(elements));
        CHECK_OUTPUT((eval_node<stdlib::add_, IntTuple>(input, values<Int>(9))),
                     values<Value>(nullable_int_tuple(joined(elements, {9}))));
        CHECK_OUTPUT((eval_node<stdlib::add_, IntTuple, IntTuple>(input, values<Value>(nullable_int_tuple({9})))),
                     values<Value>(nullable_int_tuple(joined(elements, {9}))));
        CHECK_OUTPUT((eval_node<stdlib::mul_, IntTuple>(input, values<Int>(2))),
                     values<Value>(nullable_int_tuple(joined(elements, elements))));
        // An unset element equals no scalar, so subtraction keeps it.
        Elements without_one = elements;
        std::erase(without_one, std::optional<Int>{1});
        CHECK_OUTPUT((eval_node<stdlib::sub_, IntTuple>(input, values<Int>(1))),
                     values<Value>(nullable_int_tuple(without_one)));
        CHECK_OUTPUT((eval_node<CollectGraph<IntTuple, IntTuple>>(
                         values<Value>(nullable_int_tuple(elements), nullable_int_tuple({3})))),
                     values<Value>(nullable_int_tuple(elements), nullable_int_tuple(joined(elements, {3}))));
        CHECK_THROWS_WITH((eval_node<ConvertGraph<IntTuple, TS<Set<Int>>>>(input)),
                          Catch::Matchers::ContainsSubstring("unset element"));
        CHECK_THROWS_WITH((eval_node<ConvertGraph<IntTuple, TSS<Int>>>(input)),
                          Catch::Matchers::ContainsSubstring("unset element"));
    }

    // The non-strict concatenation and the fixed-to-variadic conversion are
    // their own implementations.
    struct LenientConcatGraph
    {
        static Port<IntTuple> compose(Wiring &w, Port<IntTuple> lhs, Port<IntTuple> rhs)
        {
            return wire<stdlib::add_>(w, lhs, rhs, arg<"__strict__">(false)).as<IntTuple>();
        }
    };
    CHECK_OUTPUT(eval_node<LenientConcatGraph>(values<Value>(nullable_int_tuple({1, std::nullopt}), none),
                                               values<Value>(none, nullable_int_tuple({std::nullopt, 9}))),
                 values<Value>(nullable_int_tuple({1, std::nullopt}),
                               nullable_int_tuple({1, std::nullopt, std::nullopt, 9})));

    BundleBuilder half{ValuePlanFactory::instance().type_for(scalar_descriptor<Tuple<Int, Int>>::value_meta())};
    half.set(1, Value{Int{5}});
    CHECK_OUTPUT(eval_node<FixedToVariadicTupleGraph>(values<Value>(half.build())),
                 values<Value>(nullable_int_tuple({std::nullopt, 5})));
}

TEST_CASE("std operators: tuple conversion retains scalar set support")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<SetToVariadicTupleGraph>(
                     values<Value>(int_set({}), int_set({1}), int_set({3}), int_set({}))),
                 values<Value>(int_tuple({}), int_tuple({1}), int_tuple({3}), int_tuple({})));
}

TEST_CASE("std operators: convert rebuilds a homogeneous fixed tuple as a variadic tuple")
{
    stdlib::register_standard_operators();

    const auto *meta = scalar_descriptor<Tuple<Int, Int>>::value_meta();
    BundleBuilder input{ValuePlanFactory::instance().type_for(meta)};
    input.set(0, Value{Int{3}});
    input.set(1, Value{Int{5}});

    CHECK_OUTPUT(eval_node<FixedToVariadicTupleGraph>(values<Value>(input.build())),
                 values<Value>(int_tuple({Int{3}, Int{5}})));
}

TEST_CASE("std operators: convert publishes the first empty tuple as a fixed-empty TSL")
{
    stdlib::register_standard_operators();

    const auto empty = int_tuple({});
    CHECK_OUTPUT(eval_node<TupleToFixedEmptyTslGraph>(values<Value>(none, empty, empty)),
                 values<Value>(none, list_delta<TS<Int>>({}), none));
}

namespace
{
    template <typename From, typename To>
    struct ConvertedSizeGraph
    {
        static constexpr auto name = "converted_size_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<From> ts)
        {
            return wire<stdlib::len_>(w, wire<stdlib::convert, To>(w, ts)).template as<TS<Int>>();
        }
    };

    struct ZippedSizeGraph
    {
        static constexpr auto name = "zipped_size_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<HomogeneousTuple<Int>>> keys,
                                     Port<TS<HomogeneousTuple<Int>>> items)
        {
            return wire<stdlib::len_>(w, wire<stdlib::convert, TSD<Int, TS<Int>>>(w, keys, items)).as<TS<Int>>();
        }
    };

    struct TupleToSetGraph
    {
        static constexpr auto name = "tuple_to_set_graph";

        static Port<TSS<Int>> compose(Wiring &w, Port<TS<HomogeneousTuple<Int>>> ts)
        {
            return wire<stdlib::convert, TSS<Int>>(w, ts);
        }
    };
}  // namespace

TEST_CASE("std operators: converting an empty first value publishes an empty collection once")
{
    stdlib::register_standard_operators();
    using IntTuple = TS<HomogeneousTuple<Int>>;

    const auto sizes  = values<Int>(0, none, 1);
    const auto tuples = values<Value>(int_tuple({}), int_tuple({}), int_tuple({7}));
    CHECK_OUTPUT((eval_node<ConvertedSizeGraph<IntTuple, TSS<Int>>>(tuples)), sizes);
    CHECK_OUTPUT((eval_node<ConvertedSizeGraph<IntTuple, TSD<Int, TS<Int>>>>(tuples)), sizes);
    CHECK_OUTPUT((eval_node<ConvertedSizeGraph<TS<Set<Int>>, TSS<Int>>>(
                     values<Value>(int_set({}), int_set({}), int_set({7})))),
                 sizes);
    CHECK_OUTPUT((eval_node<ConvertedSizeGraph<TS<Map<Int, Int>>, TSD<Int, TS<Int>>>>(
                     values<Value>(int_map({}), int_map({}), int_map({{7, 70}})))),
                 sizes);
    CHECK_OUTPUT(eval_node<ZippedSizeGraph>(tuples, tuples), sizes);
    // One side alone is not an empty pair of tuples.
    CHECK_OUTPUT(eval_node<ZippedSizeGraph>(values<Value>(int_tuple({7}), none),
                                            values<Value>(none, int_tuple({70}))),
                 values<Int>(none, 1));

    // The repeated empty value publishes nothing.
    CHECK_OUTPUT(eval_node<TupleToSetGraph>(tuples),
                 values<Value>(set_delta<Int>({}, {}), none, set_delta<Int>({7}, {})));
}

TEST_CASE("std operators: Arrow Series arithmetic and access use public typed wiring")
{
    stdlib::register_standard_operators();

    check_series_output(
        eval_node<SeriesAddGraph>(values<Series>(int_series({1, 2, 3})),
                                  values<Series>(int_series({4, 5, 6}))),
        values<Series>(int_series({5, 7, 9})));
    check_series_output(
        eval_node<SeriesMixedAddGraph>(values<Series>(int_series({1, 2, 3})),
                                       values<Float>(0.5)),
        values<Series>(float_series({1.5, 2.5, 3.5})));
    check_series_output(
        eval_node<SeriesDivGraph>(values<Series>(int_series({4, 6, 9})),
                                  values<Series>(int_series({2, 4, 3}))),
        values<Series>(float_series({2.0, 1.5, 3.0})));
    CHECK_OUTPUT(eval_node<SeriesGetItemGraph>(values<Series>(int_series({1, 2, 3})),
                                               values<Int>(2)),
                 values<Int>(3));
    CHECK_OUTPUT(eval_node<SeriesContainsGraph<Int>>(values<Series>(int_series({1, 2, 3}),
                                                                     int_series({1, 2, 3})),
                                                     values<Int>(2, 4)),
                 values<Bool>(true, false));
    CHECK_OUTPUT(eval_node<SeriesContainsGraph<DateTime>>(
                     values<Series>(datetime_series({dt(10), std::nullopt, dt(30)}),
                                    datetime_series({dt(10), std::nullopt, dt(30)})),
                     values<DateTime>(dt(30), dt(20))),
                 values<Bool>(true, false));
    REQUIRE_THROWS(eval_node<SeriesGetItemGraph>(values<Series>(int_series({1, 2, 3})),
                                                 values<Int>(3)));
}

TEST_CASE("std operators: Arrow Series extrema preserve element types and ignore nulls")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<SeriesExtremumGraph<Int, true>>(
                     values<Series>(int_series({3, std::nullopt, 1}), int_series({})))),
                 values<Int>(1, none));
    CHECK_OUTPUT((eval_node<SeriesExtremumGraph<Int, false>>(
                     values<Series>(int_series({3, std::nullopt, 1}),
                                    int_series({std::nullopt})))),
                 values<Int>(3, none));
    CHECK_OUTPUT((eval_node<SeriesExtremumGraph<DateTime, true>>(
                     values<Series>(datetime_series({dt(30), std::nullopt, dt(10)})))),
                 values<DateTime>(dt(10)));
    CHECK_OUTPUT((eval_node<SeriesExtremumGraph<DateTime, false>>(
                     values<Series>(datetime_series({dt(30), std::nullopt, dt(10)})))),
                 values<DateTime>(dt(30)));
}

TEST_CASE("std operators: str_ converts scalar time-series values to strings")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<stdlib::str_>(values<Int>(3, -2)), values<Str>(Str{"3"}, Str{"-2"}));
    // True/False, not true/false: str_ is the USER-facing spelling and a
    // Python reader expects Python's. The diagnostic to_string keeps the C++
    // spelling, and JSON writes its own lowercase literals (issue #819).
    CHECK_OUTPUT(eval_node<stdlib::str_>(values<Bool>(true, false)), values<Str>(Str{"True"}, Str{"False"}));
}

TEST_CASE("std operators: a tuple renders with round brackets")
{
    stdlib::register_standard_operators();

    // A tuple reads back as a tuple, so it has to look like one; square
    // brackets said "list". The one-element trailing comma is what tells
    // (1,) apart from a parenthesised 1. Released hgraph 0.5.41 answers each
    // of these exactly (issue #819).
    CHECK_OUTPUT((eval_node<stdlib::str_, TS<HomogeneousTuple<Int>>>(
                     values<Value>(int_tuple({1, 2})))),
                 values<Str>(Str{"(1, 2)"}));
    CHECK_OUTPUT((eval_node<stdlib::str_, TS<HomogeneousTuple<Int>>>(
                     values<Value>(int_tuple({1})))),
                 values<Str>(Str{"(1,)"}));
    CHECK_OUTPUT((eval_node<stdlib::str_, TS<HomogeneousTuple<Int>>>(
                     values<Value>(int_tuple({})))),
                 values<Str>(Str{"()"}));

    // Only the variadic instantiation moved: the list storage also backs a
    // plain list and a shaped array, and those still read back as [...].
}

TEST_CASE("std operators: named scalar bundles and TSBs use distinct renderings")
{
    stdlib::register_standard_operators();

    // A named value-layer Bundle is the first-class C++ counterpart of a
    // Python CompoundScalar and therefore uses constructor spelling.
    CHECK_OUTPUT((eval_node<stdlib::str_, TS<RenderPair>>(
                     values<Value>(render_pair_value(Int{1}, Str{"x"})))),
                 values<Str>(Str{"RenderPair(a=1, b='x')"}));

    // The corresponding TimeSeriesSchema shares that value schema but remains
    // structural, so its live TSB value keeps mapping spelling.
    CHECK_OUTPUT((eval_node<stdlib::str_, RenderPairTSB>(
                     values<Value>(tsb_delta<RenderPairTSB>(Int{1}, Str{"x"})))),
                 values<Str>(Str{"{'a': 1, 'b': 'x'}"}));
}

TEST_CASE("std operators: a string is quoted inside a container and bare on its own")
{
    stdlib::register_standard_operators();

    // Python's rule, and the one worth having: str() at the top level, repr()
    // inside a container. A bare element is ambiguous -- {a} could be a name
    // or the text "a" -- and quoting says which (issue #819).
    CHECK_OUTPUT(eval_node<stdlib::str_>(values<Str>(Str{"a"})), values<Str>(Str{"a"}));
    CHECK_OUTPUT((eval_node<stdlib::str_, TSS<Str>>(
                     values<Value>(set_delta<Str>({Str{"a"}}, {})))),
                 values<Str>(Str{"{'a'}"}));

    // The quote follows Python's choice: single unless the text contains one
    // and no double, so an apostrophe stays readable.
    CHECK_OUTPUT((eval_node<stdlib::str_, TSS<Str>>(
                     values<Value>(set_delta<Str>({Str{"it's"}}, {})))),
                 values<Str>(Str{"{\"it's\"}"}));
}

TEST_CASE("std operators: a temporal value renders the way Python prints it")
{
    stdlib::register_standard_operators();

    // libc++ streams a sys_time<microseconds> with six fractional digits
    // always and a chrono::microseconds as its raw count, so a whole second
    // read "...05.000000" and 90 seconds read "90000000us". Released hgraph
    // 0.5.41 answers "2020-01-01 03:04:05" and "0:01:30" (issue #819, found
    // by asking the same question of the neighbouring temporal types).
    CHECK_OUTPUT(eval_node<stdlib::str_>(values<DateTime>(
                     DateTime{sys_days{ymd(2020, 1, 1)}} + hours{3} + minutes{4} + seconds{5},
                     DateTime{sys_days{ymd(2020, 1, 1)}} + hours{3} + minutes{4} + seconds{5} +
                         microseconds{123456},
                     DateTime{sys_days{ymd(2020, 1, 1)}} + hours{3} + minutes{4} + seconds{5} +
                         microseconds{1000})),
                 values<Str>(Str{"2020-01-01 03:04:05"},
                             Str{"2020-01-01 03:04:05.123456"},
                             Str{"2020-01-01 03:04:05.001000"}));

    // "[D day[s], ]H:MM:SS[.ffffff]", with the day count floor-divided so a
    // negative duration borrows rather than writing a negative clock.
    CHECK_OUTPUT(eval_node<stdlib::str_>(values<TimeDelta>(
                     seconds{90}, -hours{24}, hours{24} + seconds{2},
                     hours{48} + microseconds{5}, TimeDelta{0})),
                 values<Str>(Str{"0:01:30"}, Str{"-1 day, 0:00:00"},
                             Str{"1 day, 0:00:02"}, Str{"2 days, 0:00:00.000005"},
                             Str{"0:00:00"}));

    // The two that already agreed, pinned beside them so the date half of a
    // datetime and the standalone date cannot drift apart.
    CHECK_OUTPUT(eval_node<stdlib::str_>(values<Date>(ymd(2020, 1, 1))),
                 values<Str>(Str{"2020-01-01"}));
    CHECK_OUTPUT(eval_node<stdlib::str_>(values<Time>(time_of_day(3, 4, 5),
                                                      time_of_day(3, 4, 5, 500000))),
                 values<Str>(Str{"03:04:05"}, Str{"03:04:05.500000"}));
}

TEST_CASE("std operators: a recorded rendering deviation keeps its native spelling")
{
    stdlib::register_standard_operators();

    // Released hgraph is literally str(python_value), so a container reaches
    // Python's repr and a temporal value writes its CONSTRUCTOR CALL --
    // {'a': datetime.date(2020, 1, 1)} and {datetime.date(2020, 1, 1)}.
    // Emitting Python source from a value layer that holds no Python objects
    // is not something to reproduce, so parity_matrix.rst records it. Pinned
    // here as well as in Python, because this is the first-class API and a
    // regression confined to it would pass a compatibility test (review).
    CHECK_OUTPUT((eval_node<stdlib::str_, TSD<Str, TS<Date>>>(
                     values<Value>(dict_delta<Str, TS<Date>>({{"a", ymd(2020, 1, 1)}})))),
                 values<Str>(Str{"{'a': 2020-01-01}"}));
    CHECK_OUTPUT((eval_node<stdlib::str_, TSS<Date>>(
                     values<Value>(set_delta<Date>({ymd(2020, 1, 1)}, {})))),
                 values<Str>(Str{"{2020-01-01}"}));

    // The same deviation one level up: released hgraph fills the placeholder
    // from the TSD's scalar value, which is a frozendict there, so the text
    // carries that class's name. str_ of the same TSD agrees on both sides.
    CHECK_OUTPUT(eval_node<FormatWholeDictGraph>(
                     values<Value>(dict_delta<Str, TS<Int>>({{"a", 1}}))),
                 values<Str>(Str{"{'a': 1}"}));
    CHECK_OUTPUT((eval_node<stdlib::str_, TSD<Str, TS<Int>>>(
                     values<Value>(dict_delta<Str, TS<Int>>({{"a", 1}})))),
                 values<Str>(Str{"{'a': 1}"}));
}

TEST_CASE("std operators: a NaN renders as nan whatever its sign bit (hgraph#2281)")
{
    stdlib::register_standard_operators();

    // x86 sets the sign bit on ``inf - inf``; set it here, so that the test
    // does not depend on the processor.
    const Float nan      = std::copysign(std::numeric_limits<Float>::quiet_NaN(), -1.0);
    const Str   expected = Str{"nan"};
    REQUIRE(std::signbit(nan));

    CHECK_OUTPUT(eval_node<stdlib::str_>(values<Float>(nan)), values<Str>(expected));
    CHECK_OUTPUT(eval_node<FloatToTextGraph>(values<Float>(nan)), values<Str>(expected));
    CHECK_OUTPUT(eval_node<FormatFloatGraph>(values<Float>(nan)), values<Str>(expected));
    CHECK(Value{nan}.view().to_string() == "nan");
    const Value converted =
        ValueConversionRegistry::instance().convert(Value{nan}.view(), scalar_descriptor<Str>::value_meta());
    CHECK(converted.view().checked_as<Str>() == expected);
}

TEST_CASE("std operators: a float renders as the shortest string that reads back")
{
    stdlib::register_standard_operators();

    // The stream default is six significant figures, so 1.0/3 rendered as
    // "0.333333" and every string built from a double was silently truncated
    // (issue #831). Each of these is the shortest form that reads back
    // exactly, and each matches released hgraph 0.5.41 verbatim.
    CHECK_OUTPUT(eval_node<stdlib::str_>(values<Float>(1.0 / 3.0)),
                 values<Str>(Str{"0.3333333333333333"}));
    CHECK_OUTPUT(eval_node<stdlib::str_>(values<Float>(0.1 + 0.2)),
                 values<Str>(Str{"0.30000000000000004"}));
    CHECK_OUTPUT(eval_node<stdlib::str_>(values<Float>(2.5, 1e20, 1e-7)),
                 values<Str>(Str{"2.5"}, Str{"1e+20"}, Str{"1e-07"}));

    // A float whose value is integral still has to LOOK like a float: "3"
    // says nothing about the type and "3.0" does. The point is only added
    // where the shortest form omits it and the value is finite, so exponent
    // and non-finite spellings are untouched.
    CHECK_OUTPUT(eval_node<stdlib::str_>(values<Float>(3.0, -7.0, 0.0, -0.0)),
                 values<Str>(Str{"3.0"}, Str{"-7.0"}, Str{"0.0"}, Str{"-0.0"}));
    CHECK_OUTPUT(eval_node<stdlib::str_>(values<Float>(1e15, 123456789.0)),
                 values<Str>(Str{"1000000000000000.0"}, Str{"123456789.0"}));
    CHECK_OUTPUT(eval_node<stdlib::str_>(values<Float>(std::numeric_limits<Float>::infinity(),
                                                       -std::numeric_limits<Float>::infinity())),
                 values<Str>(Str{"inf"}, Str{"-inf"}));

    // The rendered text must parse back to the same bits -- the property the
    // issue is actually about. Run it through str_ so the assertion exercises
    // the value layer under test; formatting the input with fmt here instead
    // would only have re-tested fmt (review).
    const std::vector<Float> round_trip{1.0 / 3.0, 0.1 + 0.2, 2.5, 1e20, 1e-7, 3.14159265358979,
                                        -2.718281828459045, 1e-300, 9007199254740993.0};
    const auto rendered = eval_node<stdlib::str_>(
        values<Float>(round_trip[0], round_trip[1], round_trip[2], round_trip[3], round_trip[4],
                      round_trip[5], round_trip[6], round_trip[7], round_trip[8]));
    REQUIRE(rendered.size() == round_trip.size());
    for (std::size_t index = 0; index < round_trip.size(); ++index)
    {
        REQUIRE(rendered[index].has_value());
        const auto text = rendered[index]->view().checked_as<Str>();
        CHECK(std::stod(std::string{text}) == round_trip[index]);
    }
}

TEST_CASE("std operators: convert preserves UTF-8 payloads between text and bytes")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<TextToBytesGraph>(
                     values<Str>(Str{"plain"}, Str{"caf\xC3\xA9"}))),
                 values<Bytes>(bytes_("plain"), bytes_("caf\xC3\xA9")));
    CHECK_OUTPUT((eval_node<BytesToTextGraph>(
                     values<Bytes>(bytes_("plain"), bytes_("caf\xC3\xA9")))),
                 values<Str>(Str{"plain"}, Str{"caf\xC3\xA9"}));
    CHECK_THROWS((eval_node<BytesToTextGraph>(
        values<Bytes>(bytes_(std::string_view{"\xFF", 1})))));
}

TEST_CASE("std operators: stream operators cover sampling filtering slicing and windows")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<stdlib::sample>(values<Bool>(none, true, none, true),
                                           values<Int>(1, 2, 3, 4, 5)),
                 values<Int>(none, 2, none, 4, none));

    CHECK_OUTPUT(eval_node<stdlib::filter_>(values<Bool>(true, false, false, true, true, none),
                                            values<Int>(1, 2, 3, none, none, 4)),
                 values<Int>(1, none, none, 3, none, 4));
    CHECK_OUTPUT((eval_node<stdlib::filter_, TSS<Int>>(
                     values<Bool>(true, false, none, true),
                     values<Value>(set_delta<Int>({1}, {}),
                                   set_delta<Int>({2}, {}),
                                   set_delta<Int>({}, {1}),
                                   set_delta<Int>({3}, {})))),
                 values<Value>(set_delta<Int>({1}, {}),
                               none,
                               none,
                               set_delta<Int>({2, 3}, {1})));
    CHECK_OUTPUT((eval_node<stdlib::filter_, TSD<Int, TS<Int>>>(
                     values<Bool>(true, false, none, true),
                     values<Value>(dict_delta<Int, TS<Int>>({{1, 1}}),
                                   dict_delta<Int, TS<Int>>({{1, 2}, {2, 2}}),
                                   dict_delta<Int, TS<Int>>({}, {1}),
                                   dict_delta<Int, TS<Int>>({{3, 3}})))),
                 values<Value>(dict_delta<Int, TS<Int>>({{1, 1}}),
                               none,
                               none,
                               dict_delta<Int, TS<Int>>({{2, 2}, {3, 3}}, {1})));

    CHECK_OUTPUT(eval_node<stdlib::lag>(values<Int>(1, 2, 3, 4), Int{1}),
                 values<Int>(none, 1, 2, 3));
    CHECK_OUTPUT(eval_node<stdlib::lag>(values<Int>(1, 2, 3, 4), Int{2}),
                 values<Int>(none, none, 1, 2));
    // A simulation graph treats wall-clock requests as ordinary graph-time
    // schedules. Real-time executors still supply an explicit wall clock.
    CHECK_OUTPUT(eval_node<stdlib::lag>(values<Int>(1), MIN_TD, Bool{true}),
                 values<Int>(none, 1));
    // A shorter period applies to the values already waiting. Overdue values
    // come out one in each cycle, in arrival order.
    CHECK_OUTPUT(eval_node<stdlib::lag>(values<Int>(1, 2), values<TimeDelta>(10 * MIN_TD, 2 * MIN_TD)),
                 values<Int>(none, none, 1, 2));
    CHECK_OUTPUT(eval_node<stdlib::lag>(values<Int>(1, 2, 3),
                                        values<TimeDelta>(10 * MIN_TD, none, none, none, none, MIN_TD)),
                 values<Int>(none, none, none, none, none, 1, 2, 3));
    CHECK_OUTPUT(eval_node<stdlib::schedule>(MIN_TD, Bool{true}, Int{1}, Bool{true}),
                 values<Bool>(none, true));
    CHECK_OUTPUT(eval_node<stdlib::schedule>(values<TimeDelta>(MIN_TD),
                                             Bool{true},
                                             Int{1},
                                             Bool{true}),
                 values<Bool>(none, true));
    CHECK_OUTPUT(eval_node<stdlib::schedule>(values<TimeDelta>(MIN_TD),
                                             values<DateTime>(MIN_ST),
                                             Bool{true},
                                             Int{1},
                                             Bool{true}),
                 values<Bool>(none, true));
    CHECK_OUTPUT((eval_node<stdlib::lag, TSS<Int>>(
                     values<Value>(set_delta<Int>({1}, {}),
                                   set_delta<Int>({2}, {}),
                                   set_delta<Int>({3}, {})),
                     Int{1})),
                 values<Value>(none, set_delta<Int>({1}, {}), set_delta<Int>({2}, {})));

    CHECK_OUTPUT(eval_node<stdlib::until_true>(values<Bool>(false, false, true, false)),
                 values<Bool>(false, false, true, none));

    CHECK_OUTPUT(eval_node<stdlib::freeze>(values<Bool>(false, false, true, false),
                                           values<Int>(1, 2, 3, 4)),
                 values<Int>(1, 2, 3, none));

    // The C++ PREDICATE forms (hgraph's callable predicate as a WiredFn):
    // until_true(fn, ts) inlines the predicate; freeze(fn, ts) freezes once
    // it fires.
    CHECK_OUTPUT(eval_node<stdlib::until_true>(fn<stdlib::not_>(),
                                               values<Bool>(true, true, false, true)),
                 values<Bool>(false, false, true, none));
    CHECK_OUTPUT(eval_node<stdlib::freeze>(fn<stdlib::not_>(),
                                           values<Bool>(true, true, false, true)),
                 values<Bool>(true, true, false, none));
    // Runtime value callables execute inside the native node. Python
    // callables use this same overload through the bridge.
    CHECK_OUTPUT(eval_node<stdlib::until_true>(value_fn<AtLeastThree>(),
                                               values<Int>(1, 2, 3, 4)),
                 values<Bool>(false, false, true, none));
    CHECK_OUTPUT(eval_node<stdlib::freeze>(value_fn<AtLeastThree>(),
                                           values<Int>(1, 2, 3, 4)),
                 values<Int>(1, 2, 3, none));
    CHECK_OUTPUT(eval_node<stdlib::gate>(values<Bool>(false, false, true, true),
                                         values<Int>(1, 2, 3, none),
                                         Int{8}),
                 values<Int>(none, none, 1, 2, 3));
    CHECK_OUTPUT(eval_node<stdlib::batch>(values<Bool>(true, none),
                                          values<Int>(1, 2),
                                          MIN_TD,
                                          std::numeric_limits<Int>::max(),
                                          Bool{true}),
                 values<Value>(int_tuple({1}), none, int_tuple({2})));
    // hgraph semantics: a tick landing on the cycle the window releases
    // MERGES into that release (upstream throttle accumulates before the
    // scheduled drain), so t2 emits 3 (not the buffered 2) and t4 emits 5.
    CHECK_OUTPUT(eval_node<stdlib::throttle>(values<Int>(1, 2, 3, 4, 5),
                                             values<TimeDelta>(MIN_TD * 2,
                                                               none,
                                                               none,
                                                               none,
                                                               none)),
                 values<Int>(1, none, 3, none, 5));
    CHECK_OUTPUT(eval_node<stdlib::throttle>(values<Int>(1, 2, 0, 4, 0),
                                             values<TimeDelta>(MIN_TD * 2,
                                                               none,
                                                               none,
                                                               none,
                                                               none)),
                 values<Int>(1, none, 0, none, 0));
    CHECK_OUTPUT(eval_node<stdlib::throttle>(values<Int>(1, 2, 3),
                                             values<TimeDelta>(MIN_TD * 2, none, none),
                                             Bool{false},
                                             Bool{true}),
                 values<Int>(1, none, 3));
    CHECK_OUTPUT(eval_node<stdlib::throttle>(
                     values<Str>(Str{"1"}, Str{"2"}, Str{}, Str{"4"}, Str{}),
                     values<TimeDelta>(MIN_TD * 2, none, none, none, none)),
                 values<Str>(Str{"1"}, none, Str{}, none, Str{}));
    // TSS selects its netting release strategy once when the node starts.
    // Opposing changes within a window cancel, including a completely
    // cancelled window which must not publish an empty delta.
    CHECK_OUTPUT((eval_node<stdlib::throttle, TSS<Int>>(
                     values<Value>(set_delta<Int>({1, 2}, {}),
                                   set_delta<Int>({3}, {}),
                                   set_delta<Int>({}, {2}),
                                   set_delta<Int>({5}, {1}),
                                   set_delta<Int>({1}, {}),
                                   set_delta<Int>({6}, {}),
                                   set_delta<Int>({}, {6})),
                     values<TimeDelta>(MIN_TD * 2, none, none, none, none, none, none))),
                 values<Value>(set_delta<Int>({1, 2}, {}),
                               none,
                               set_delta<Int>({3}, {2}),
                               none,
                               set_delta<Int>({5}, {}),
                               none,
                               none));

    CHECK_OUTPUT(eval_node<stdlib::take>(values<Int>(1, 2, 3, 4, 5), Int{3}),
                 values<Int>(1, 2, 3, none, none));
    CHECK_OUTPUT(eval_node<stdlib::drop>(values<Int>(1, 2, 3, 4, 5), Int{3}),
                 values<Int>(none, none, none, 4, 5));
    CHECK_OUTPUT(eval_node<stdlib::step>(values<Int>(1, 2, 3, 4, 5, 6, 7, 8), Int{2}),
                 values<Int>(1, none, 3, none, 5, none, 7, none));
    CHECK_OUTPUT(eval_node<stdlib::slice_>(values<Int>(0, 1, 2, 3, 4, 5, 6, 7, 8), Int{2}, Int{-1}, Int{2}),
                 values<Int>(none, none, 2, none, 4, none, 6, none, 8));
    CHECK_OUTPUT(eval_node<stdlib::slice_>(values<Int>(0, 1, 2, 3), Int{-1}, Int{-1}, Int{2}),
                 values<Int>(none, none, none, none));

    CHECK_OUTPUT(eval_node<stdlib::to_window>(values<Int>(1, 2, 3, 4, 5), MIN_TD * 2),
                 values<Value>(window_delta<Int>(1), window_delta<Int>(2), window_delta<Int>(3),
                               window_delta<Int>(4, {{1, MIN_ST}}),
                               window_delta<Int>(5, {{2, MIN_ST + MIN_TD}}),
                               window_delta<Int>(std::nullopt, {{3, MIN_ST + 2 * MIN_TD}}),
                               window_delta<Int>(std::nullopt, {{4, MIN_ST + 3 * MIN_TD}}),
                               window_delta<Int>(std::nullopt, {{5, MIN_ST + 4 * MIN_TD}})));
    CHECK_THROWS_WITH(
        (eval_node<stdlib::to_window>(values<Int>(1), Int{0})),
        Catch::Matchers::ContainsSubstring("to_window: period must be positive"));
    CHECK_THROWS_WITH(
        (eval_node<stdlib::to_window>(values<Int>(1), Int{3}, Int{-1})),
        Catch::Matchers::ContainsSubstring("to_window: min_window_period must be between zero and period"));
    CHECK_THROWS_WITH(
        (eval_node<stdlib::to_window>(values<Int>(1), Int{3}, Int{4})),
        Catch::Matchers::ContainsSubstring("to_window: min_window_period must be between zero and period"));
    // Expiring -3 leaves only -4. Neither abs_ nor sum_ may count -4 twice.
    CHECK_OUTPUT(eval_node<SumOfAbsoluteWindow>(values<Int>(-3, -4, none, none, none, -5),
                                                values<Bool>(none, none, none, true, none, none)),
                 values<Int>(3, 7, none, 4, 0, 5, none, none, 0));
    CHECK_OUTPUT(eval_node<DurationReadinessGraph<true>>(values<Int>(2, 4, 6)), values<Float>(2., 3., 4., 5., 6.));
    CHECK_OUTPUT(eval_node<DurationReadinessGraph<false>>(values<Int>(2, 4, 6)), values<Float>(none, none, 4.));
    CHECK_THROWS_WITH(
        (eval_node<stdlib::to_window>(values<Int>(1), MIN_TD * 2, -MIN_TD)),
        Catch::Matchers::ContainsSubstring("to_window: min_window_period must be between zero and period"));
    CHECK_THROWS_WITH(
        (eval_node<stdlib::to_window>(values<Int>(1), TimeDelta{})),
        Catch::Matchers::ContainsSubstring("to_window: period must be positive"));
    CHECK_THROWS_WITH(
        (eval_node<stdlib::to_window>(values<Int>(1), MIN_TD * 3, MIN_TD * 4)),
        Catch::Matchers::ContainsSubstring("to_window: min_window_period must be between zero and period"));
    CHECK_OUTPUT(eval_node<ResettableTickWindowGraph>(
                     values<Int>(1, 2, none, 3, 4),
                     values<Bool>(none, none, true, none, none)),
                 values<Int>(101, 203, 0, 103, 207));
    CHECK_OUTPUT(eval_node<ResettableTickWindowGraph>(
                     values<Int>(1, 2, 3),
                     values<Bool>(none, true, none)),
                 values<Int>(101, 102, 205));
    auto reset_history = values<Int>(101, 203, 0, 103);
    // The sample at t3 remains through t13. The cleared samples have no outstanding departures.
    reset_history.resize(14);
    reset_history.emplace_back(0);
    CHECK_OUTPUT(eval_node<ResettableDurationWindowGraph>(
                     values<Int>(1, 2, none, 3),
                     values<Bool>(none, none, true, none)), reset_history);
    CHECK_OUTPUT(eval_node<stdlib::dedup>(values<Int>(1, 2, 2, 3, 3, 3, 4)),
                 values<Int>(1, 2, none, 3, none, none, 4));
    CHECK_OUTPUT((eval_node<stdlib::dedup, TSS<Int>>(
                     values<Value>(set_delta<Int>({1}, {}),
                                   set_delta<Int>({1}, {}),
                                   set_delta<Int>({}, {1}),
                                   set_delta<Int>({}, {1})))),
                 values<Value>(set_delta<Int>({1}, {}), none,
                               set_delta<Int>({}, {1}), none));
}

// hgraph#2290: opposing changes to one element inside a throttle window.
TEST_CASE("std operators: throttle keeps the last of several opposing set changes in one window")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();
    const auto throttled = [](std::vector<std::optional<Value>> ticks) {
        return eval_node<stdlib::throttle, TSS<Int>>(ticks, values<TimeDelta>(MIN_TD * 5));
    };
    const auto first = set_delta<Int>({1, 2}, {});
    const auto add   = set_delta<Int>({1}, {});
    const auto drop  = set_delta<Int>({}, {1});

    // 1 is published, then removed, added and removed again: the removal wins.
    CHECK_OUTPUT(throttled(values<Value>(first, drop, add, drop, none, none)),
                 values<Value>(first, none, none, none, none, drop));
    CHECK_OUTPUT(throttled(values<Value>(first, drop, add, set_delta<Int>({3}, {1}), none, none)),
                 values<Value>(first, none, none, none, none, set_delta<Int>({3}, {1})));
    // The mirror case: 1 is not published, and the last change adds it.
    CHECK_OUTPUT(throttled(values<Value>(set_delta<Int>({2}, {}), add, drop, add, none, none)),
                 values<Value>(set_delta<Int>({2}, {}), none, none, none, none, add));
    // A window that cancels out publishes nothing and opens no new window, so
    // the next change is published at once.
    CHECK_OUTPUT(throttled(values<Value>(first, drop, add, none, none, none, none, set_delta<Int>({9}, {}))),
                 values<Value>(first, none, none, none, none, none, none, set_delta<Int>({9}, {})));
}

TEST_CASE("std operators: TSB proxy lag preserves sparse field deltas")
{
    stdlib::register_standard_operators();

    const auto bundle_delta = [](std::optional<Int> a, std::optional<Float> b) {
        const auto *schema = ts_type<NumericTsbBundle>();
        BundleBuilder builder{
            ValuePlanFactory::instance().type_for(schema->delta_value_schema)};
        if (a.has_value()) { builder.set("a", Value{*a}); }
        if (b.has_value()) { builder.set("b", Value{*b}); }
        return builder.build();
    };

    CHECK_OUTPUT(eval_node<TsbProxyLagGraph>(
                     values<Int>(1, 2, 3, 4, 5),
                     values<Float>(1.0, 2.0, none, none, none),
                     values<Bool>(true, none, true, true, true)),
                 values<Value>(none, none, none,
                               bundle_delta(Int{2}, Float{2.0}),
                               bundle_delta(Int{3}, std::nullopt)));
}

TEST_CASE("std operators: structural proxy lag recursively preserves nested TSD keys")
{
    using namespace std::string_literals;

    stdlib::register_standard_operators();

    const auto target =
        values<Value>(dict_delta<Str, TS<Int>>({{"next"s, Int{1}}}), none, none, none);
    const auto rebase = values<Bool>(true, false, false, false);
    const auto prices =
        values<Value>(dict_delta<Str, TS<Int>>({{"next"s, Int{10}}}), none, none, none);
    const auto trigger = values<Int>(0, 1, 2, 3);
    const auto feedback_expected = values<Int>(-1, -1, 10, 10);

    CHECK_OUTPUT(
        eval_node<TsbNestedTsdProxyLagFeedbackGraph>(
            target, rebase, prices, trigger),
        feedback_expected);
    CHECK_OUTPUT(
        eval_node<TslNestedTsdProxyLagFeedbackGraph>(
            target, rebase, prices, trigger),
        feedback_expected);
}

TEST_CASE("std operators: clearing the optional start preserves scheduled alarms")
{
    stdlib::register_standard_operators();
    const auto offsets = [](const std::vector<std::optional<Int>> &starts) {
        auto ticks = eval_node<ScheduleWithClearableStart>(values<TimeDelta>(MIN_TD * 5), starts);
        std::vector<std::size_t> result;
        for (std::size_t i = 0; i < ticks.size(); ++i)
        {
            if (ticks[i])
            {
                CHECK(*ticks[i]);
                result.push_back(i);
            }
        }
        return result;
    };
    const std::vector<std::size_t> original{5, 10, 15, 20};
    CHECK(offsets(values<Int>(0)) == original);
    CHECK(offsets(values<Int>(0, none, -1)) == original);
    CHECK(offsets(values<Int>(0, none, none, none, none, -1)) == original);
    CHECK(offsets(values<Int>(0, none, 2)) == std::vector<std::size_t>{7, 12, 17, 22});
    CHECK(offsets(values<Int>(0, none, -1, none, none, none, 6)) == std::vector<std::size_t>{5, 11, 16, 21, 26});
}

TEST_CASE("std operators: a new schedule delay replaces the pending alarm")
{
    stdlib::register_standard_operators();
    using Offsets = std::vector<std::size_t>;
    const auto offsets = [](const auto &ticks) {
        Offsets result;
        for (std::size_t i = 0; i < ticks.size(); ++i) { if (ticks[i]) { result.push_back(i); } }
        return result;
    };
    const auto run = [&](std::vector<std::optional<TimeDelta>> delays, bool initial_delay = true) {
        return offsets(eval_node<stdlib::schedule>(delays, Bool{initial_delay}, Int{6}));
    };
    CHECK(run(values<TimeDelta>(MIN_TD * 5, none, MIN_TD * 10)) == Offsets{12, 22, 32, 42, 52, 62});
    CHECK(run(values<TimeDelta>(MIN_TD * 10, none, MIN_TD * 5)) == Offsets{7, 12, 17, 22, 27, 32});
    // Two changes before the first alarm leave one chain.
    CHECK(run(values<TimeDelta>(MIN_TD * 5, MIN_TD * 7, MIN_TD * 10)) == Offsets{12, 22, 32, 42, 52, 62});
    CHECK(run(values<TimeDelta>(MIN_TD * 5, none, MIN_TD * 10), false) == Offsets{0, 2, 12, 22, 32, 42});
    // Unchanged today: the change lands on the cycle the alarm is due.
    CHECK(run(values<TimeDelta>(MIN_TD * 5, none, none, none, none, MIN_TD * 10)) == Offsets{15, 25, 35, 45, 55, 65});
    CHECK(offsets(eval_node<ScheduleFromStart>(values<TimeDelta>(MIN_TD * 5, none, MIN_TD * 10),
                                               values<DateTime>(MIN_ST))) == Offsets{10, 20, 30, 40, 50, 60});
}

TEST_CASE("std operators: schedule is bounded by executor end time")
{
    stdlib::register_standard_operators();

    {
        Wiring w;
        auto   ticks = wire<stdlib::schedule>(w, MIN_TD * 2);
        wire<stdlib::dense_record_impl>(w, ticks, Str{"schedule_out"});

        GraphBuilder graph_builder = std::move(w).finish();
        GraphExecutorBuilder executor_builder;
        executor_builder.graph_builder(std::move(graph_builder))
            .start_time(MIN_ST)
            .end_time(MIN_ST + MIN_TD * 6);
        GraphExecutorValue executor = executor_builder.make_executor();
        auto               view     = executor.view();
        view.run();

        CHECK_OUTPUT(get_recorded_values<Bool>(view.graph().global_state(), "schedule_out"),
                     values<Bool>(none, none, true, none, true));
    }

}

TEST_CASE("std operators: control operators cover variadic booleans merge and selection")
{
    stdlib::register_standard_operators();

    // Nothing before an argument is valid (runtime spec OP-2, parity #1181).
    CHECK_OUTPUT(eval_node<stdlib::all_>(values<Bool>(none, true, false)),
                 values<Bool>(none, true, false));
    CHECK_OUTPUT(eval_node<stdlib::any_>(values<Bool>(none, true, false)),
                 values<Bool>(none, true, false));
    CHECK_OUTPUT(eval_node<stdlib::all_>(values<Bool>(true, true, true),
                                         values<Bool>(true, false, true),
                                         values<Bool>(true, true, none)),
                 values<Bool>(true, false, true));
    CHECK_OUTPUT(eval_node<stdlib::any_>(values<Bool>(false, false, none),
                                         values<Bool>(false, true, false),
                                         values<Bool>(false, false, none)),
                 values<Bool>(false, true, false));
    CHECK_OUTPUT((eval_node<stdlib::all_, TSD<Int, TS<Bool>>>(
                     values<Value>(dict_delta<Int, TS<Bool>>({}),
                                   dict_delta<Int, TS<Bool>>({{1, false}}),
                                   dict_delta<Int, TS<Bool>>({{2, true}}),
                                   dict_delta<Int, TS<Bool>>({{1, true}}),
                                   dict_delta<Int, TS<Bool>>({{2, false}}),
                                   dict_delta<Int, TS<Bool>>({}, {2}),
                                   dict_delta<Int, TS<Bool>>({}, {1})))),
                 values<Bool>(true, false, false, true, false, true, true));
    CHECK_OUTPUT((eval_node<stdlib::any_, TSD<Int, TS<Bool>>>(
                     values<Value>(dict_delta<Int, TS<Bool>>({}),
                                   dict_delta<Int, TS<Bool>>({{1, false}}),
                                   dict_delta<Int, TS<Bool>>({{2, false}}),
                                   dict_delta<Int, TS<Bool>>({{1, true}}),
                                   dict_delta<Int, TS<Bool>>({{2, true}}),
                                   dict_delta<Int, TS<Bool>>({{2, false}}),
                                   dict_delta<Int, TS<Bool>>({}, {1})))),
                 values<Bool>(false, false, false, true, true, true, false));

    CHECK_OUTPUT(eval_node<stdlib::merge>(values<Int>(none, 2, none, none, 6),
                                          values<Int>(1, none, 4, none, none),
                                          values<Int>(none, 3, 5, none, none)),
                 values<Int>(1, 2, 4, none, 6));
    // A removal that re-selects the SAME value is not news (issue #823).
    // Released merge_ts_scalar guards its re-selection branch with
    // `out != _output.value`; we did not, so "a" re-emitted. "b" differs in
    // the fallback and still ticks, which proves the guard elides rather than
    // suppressing the fallback outright.
    CHECK_OUTPUT((eval_node<MergeTsdGraph>(
                     values<Value>(dict_delta<Str, TS<Int>>({{Str{"a"}, 1}, {Str{"b"}, 2}}), none,
                                   dict_delta<Str, TS<Int>>({}, {Str{"a"}, Str{"b"}})),
                     values<Value>(dict_delta<Str, TS<Int>>({{Str{"a"}, 1}, {Str{"b"}, 20}})))),
                 values<Value>(dict_delta<Str, TS<Int>>({{Str{"a"}, 1}, {Str{"b"}, 2}}), none,
                               dict_delta<Str, TS<Int>>({{Str{"b"}, 20}})));

    CHECK_OUTPUT(eval_node<RaceGraph>(values<Int>(none, 1, 10, 11),
                                      values<Int>(2, 3, 4, 5)),
                 values<Int>(2, 3, 4, 5));
    CHECK_OUTPUT(eval_node<IfTrueRouteGraph>(values<Bool>(true, true, false, false, true),
                                             values<Int>(1, 2, 3, 4, 5)),
                 values<Int>(1, 2, none, none, 5));
    CHECK_OUTPUT(eval_node<IfFalseRouteGraph>(values<Bool>(true, true, false, false, true),
                                              values<Int>(1, 2, 3, 4, 5)),
                 values<Int>(none, none, 3, 4, none));
    CHECK_OUTPUT(eval_node<SampleIfTrueRouteGraph>(values<Bool>(false, false, true, false, true),
                                                   values<Int>(1, 2, 3, 4, 5)),
                 values<Int>(none, none, 1, none, 1));
    // Passive twin: the routed branch is the sampled (passive) input; every
    // trigger must observe the branch's CURRENT binding across retargets.
    CHECK_OUTPUT(eval_node<SamplePassiveRoutedGraph>(
                     values<Bool>(true, none, false, none, true, none),
                     values<Int>(1, 2, 3, 4, 5, 6),
                     values<Bool>(none, true, none, true, none, true)),
                 values<Int>(none, 2, none, none, none, 6));
    CHECK_OUTPUT(eval_node<RouteByIndexSlotTwoGraph>(values<Int>(0, 2, none, 1, 2),
                                                     values<Int>(10, 20, 30, 40, 50)),
                 values<Int>(none, 20, 30, none, 50));

    // One routed element read on its own follows its reference the same way.
    CHECK_OUTPUT(eval_node<RouteByIndexElementOneGraph>(values<Int>(0, none, 1, none, 0),
                                                        values<Int>(5, 6, none, 7, none)),
                 values<Int>(none, none, 6, 7, none));

    // Re-routing rebinds the consumer's children: the newly routed child samples
    // the target's current value, and later target ticks reach that child only
    // (the Python reference publishes the same sequence).
    CHECK_OUTPUT(eval_node<RouteByIndexWholeListGraph>(values<Int>(0, none, 1, none, 0),
                                                       values<Int>(5, 6, none, 7, none)),
                 values<Value>(list_delta<TS<Int>>({{0, 5}}),
                               list_delta<TS<Int>>({{0, 6}}),
                               list_delta<TS<Int>>({{1, 6}}),
                               list_delta<TS<Int>>({{1, 7}}),
                               list_delta<TS<Int>>({{0, 7}})));

    // The same holds for a bundle of references (Python reference:
    // [{true: 5}, {true: 6}, {false: 6}, {false: 7}, {true: 7}]).
    using IfValues = IfWholeBundleGraph::Values;
    CHECK_OUTPUT(eval_node<IfWholeBundleGraph>(values<Bool>(true, none, false, none, true),
                                               values<Int>(5, 6, none, 7, none)),
                 values<Value>(tsb_delta<IfValues>(Int{5}, none), tsb_delta<IfValues>(Int{6}, none),
                               tsb_delta<IfValues>(none, Int{6}), tsb_delta<IfValues>(none, Int{7}),
                               tsb_delta<IfValues>(Int{7}, none)));

    CHECK_OUTPUT(eval_node<stdlib::if_true>(values<Bool>(true, false, true)),
                 values<Bool>(true, none, true));
    CHECK_OUTPUT(eval_node<stdlib::if_true>(values<Bool>(true, false, true), Bool{true}),
                 values<Bool>(true, none, none));
    CHECK_OUTPUT(eval_node<stdlib::if_then_else>(values<Bool>(true, false, true),
                                                 values<Int>(1, 2, 3),
                                                 values<Int>(4, 5, 6)),
                 values<Int>(1, 5, 3));
    CHECK_OUTPUT(eval_node<stdlib::if_then_else>(
                     values<Bool>(true, false, true),
                     values<stdlib::CmpResult>(stdlib::CmpResult::LT,
                                                stdlib::CmpResult::EQ,
                                                stdlib::CmpResult::GT),
                     values<stdlib::CmpResult>(stdlib::CmpResult::GT,
                                                stdlib::CmpResult::LT,
                                                stdlib::CmpResult::EQ)),
                 values<stdlib::CmpResult>(stdlib::CmpResult::LT,
                                            stdlib::CmpResult::LT,
                                            stdlib::CmpResult::GT));
    CHECK_OUTPUT(eval_node<stdlib::if_cmp>(values<stdlib::CmpResult>(stdlib::CmpResult::LT,
                                                                     stdlib::CmpResult::EQ,
                                                                     stdlib::CmpResult::GT),
                                           values<Int>(1, 2, 3),
                                           values<Int>(10, 20, 30),
                                           values<Int>(100, 200, 300)),
                 values<Int>(1, 20, 300));
}

TEST_CASE("std operators: structural REF unbind publishes only previously visible removals")
{
    stdlib::register_standard_operators();

    const auto source = values<Value>(none,
                                      dict_delta<Int, TS<Int>>({{1, 1}, {2, 2}}),
                                      dict_delta<Int, TS<Int>>({{3, 3}}, {2}),
                                      none);
    const auto condition = values<Bool>(true, true, false, true);

    CHECK_OUTPUT(eval_node<IfTrueTsdFilterGraph>(source, condition),
                 values<Value>(none,
                               dict_delta<Int, TS<Int>>({{1, 1}, {2, 2}}),
                               dict_delta<Int, TS<Int>>({}, {1, 2}),
                               dict_delta<Int, TS<Int>>({{1, 1}, {3, 3}})));
    CHECK_OUTPUT(eval_node<IfTrueTsdKeySetGraph>(source, condition),
                 values<Value>(none,
                               set_delta<Int>({1, 2}, {}),
                               set_delta<Int>({}, {1, 2}),
                               set_delta<Int>({1, 3}, {})));
    CHECK_OUTPUT(eval_node<InvalidTsdChildUnbindGraph>(values<Bool>(false, true),
                                                       values<Bool>(true, false)),
                 values<Value>(none, none));
    CHECK_OUTPUT(eval_node<IfTrueTsdFilterGraph>(
                     values<Value>(dict_delta<Int, TS<Int>>({{1, 19}}),
                                   dict_delta<Int, TS<Int>>({}, {1}), none),
                     values<Bool>(true, none, false)),
                 values<Value>(dict_delta<Int, TS<Int>>({{1, 19}}),
                               dict_delta<Int, TS<Int>>({}, {1}), none));
}

TEST_CASE("std operators: merge fallback uses original source ages")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<MergeThreeTsdGraph>(
                     values<Value>(dict_delta<Str, TS<Int>>({{"k", 1}}), none, none, none),
                     values<Value>(dict_delta<Str, TS<Int>>({{"k", 2}}), none,
                                   dict_delta<Str, TS<Int>>({{"k", 22}}),
                                   dict_delta<Str, TS<Int>>({}, {Str{"k"}})),
                     values<Value>(dict_delta<Str, TS<Int>>({{"k", 3}}),
                                   dict_delta<Str, TS<Int>>({{"k", 33}}), none, none)),
                 values<Value>(dict_delta<Str, TS<Int>>({{"k", 1}}),
                               dict_delta<Str, TS<Int>>({{"k", 33}}),
                               dict_delta<Str, TS<Int>>({{"k", 22}}),
                               dict_delta<Str, TS<Int>>({{"k", 33}})));
    // Equal-age fallback ties are leftmost; equal explicit writes still tick.
    CHECK_OUTPUT(eval_node<MergeThreeTsdGraph>(
                     values<Value>(dict_delta<Str, TS<Int>>({{"k", 1}}),
                                   dict_delta<Str, TS<Int>>({{"k", 1}}),
                                   dict_delta<Str, TS<Int>>({}, {Str{"k"}}), none),
                     values<Value>(dict_delta<Str, TS<Int>>({{"k", 2}}), none, none, none),
                     values<Value>(dict_delta<Str, TS<Int>>({{"k", 3}}), none, none, none)),
                 values<Value>(dict_delta<Str, TS<Int>>({{"k", 1}}),
                               dict_delta<Str, TS<Int>>({{"k", 1}}),
                               dict_delta<Str, TS<Int>>({{"k", 2}}), none));
    // Removing an unselected source is silent. After the selected source
    // goes away, the surviving newer original source still wins with four inputs.
    CHECK_OUTPUT(eval_node<MergeFourTsdGraph>(
                     values<Value>(dict_delta<Str, TS<Int>>({{"k", 1}}), none, none, none, none),
                     values<Value>(dict_delta<Str, TS<Int>>({{"k", 2}}),
                                   dict_delta<Str, TS<Int>>({{"k", 20}}), none,
                                   dict_delta<Str, TS<Int>>({}, {Str{"k"}}), none),
                     values<Value>(dict_delta<Str, TS<Int>>({{"k", 3}}), none,
                                   dict_delta<Str, TS<Int>>({{"k", 30}}), none,
                                   dict_delta<Str, TS<Int>>({}, {Str{"k"}})),
                     values<Value>(dict_delta<Str, TS<Int>>({{"k", 4}}),
                                   dict_delta<Str, TS<Int>>({{"k", 40}}), none, none, none)),
                 values<Value>(dict_delta<Str, TS<Int>>({{"k", 1}}),
                               dict_delta<Str, TS<Int>>({{"k", 20}}),
                               dict_delta<Str, TS<Int>>({{"k", 30}}), none,
                               dict_delta<Str, TS<Int>>({{"k", 40}})));
}

// A bundle and a fixed list select per child, as a dictionary does per key:
// the whole value of one source published fields that had not ticked, and lost
// a tick of another source's field.
TEST_CASE("std operators: merge selects each bundle field and list position on its own")
{
    stdlib::register_standard_operators();
    const auto pair = [](std::optional<Int> a, std::optional<Int> b) { return tsb_delta<IntTsbBundle>(a, b); };
    const auto x    = values<Value>(pair(1, 2), pair(3, std::nullopt), none, pair(5, std::nullopt));
    const auto y    = values<Value>(pair(10, 20), none, pair(std::nullopt, 21), pair(std::nullopt, 22));
    const auto xy   = values<Value>(pair(1, 2), pair(3, std::nullopt), pair(std::nullopt, 21), pair(5, 22));
    CHECK_OUTPUT((eval_node<stdlib::merge, IntTsbBundle, IntTsbBundle>(x, y)), xy);

    // Under a key; the last cycle removes the leading source's key.
    using Dict     = TSD<Str, IntTsbBundle>;
    const auto key = [](Value inner) { return dict_delta<Str, IntTsbBundle>({{Str{"p"}, std::move(inner)}}); };
    const auto off = dict_delta<Str, IntTsbBundle>({}, {Str{"p"}});
    CHECK_OUTPUT((eval_node<stdlib::merge, Dict, Dict>(
                     values<Value>(key(pair(1, 2)), key(pair(3, std::nullopt)), none, off),
                     values<Value>(key(pair(10, 20)), none, key(pair(std::nullopt, 21)), none))),
                 values<Value>(key(pair(1, 2)), key(pair(3, std::nullopt)), key(pair(std::nullopt, 21)),
                               key(pair(10, std::nullopt))));

    // A dictionary field keeps its own per-key merge.
    using Inner  = TSD<Str, TS<Int>>;
    using Nested = UnNamedTSB<Field<"n", TS<Int>>, Field<"d", Inner>>;
    const auto d = [](Str name, Int value) { return Value{dict_delta<Str, TS<Int>>({{std::move(name), value}})}; };
    CHECK_OUTPUT((eval_node<stdlib::merge, Nested, Nested>(
                     values<Value>(tsb_delta<Nested>(1, d(Str{"i"}, 1)), none, tsb_delta<Nested>(2, std::nullopt)),
                     values<Value>(none, tsb_delta<Nested>(std::nullopt, d(Str{"k"}, 7)), none))),
                 values<Value>(tsb_delta<Nested>(1, d(Str{"i"}, 1)), tsb_delta<Nested>(std::nullopt, d(Str{"k"}, 7)),
                               tsb_delta<Nested>(2, std::nullopt)));

    using List = TSL<TS<Int>, 2>;
    CHECK_OUTPUT((eval_node<stdlib::merge, List, List>(
                     values<Value>(list_delta<TS<Int>>({1, 2}), list_delta<TS<Int>>({{0, 3}})),
                     values<Value>(list_delta<TS<Int>>({10, 20}), list_delta<TS<Int>>({{1, 21}})))),
                 values<Value>(list_delta<TS<Int>>({1, 2}), list_delta<TS<Int>>({3, 21})));
}

// Sets merge to their union. Publishing the set of the source that ticked last
// lost the members the other sources still held (issue #2449).
TEST_CASE("std operators: merge publishes the union of its set sources")
{
    stdlib::register_standard_operators();
    using Set      = TSS<Int>;
    const auto set = [](std::vector<Int> added, std::vector<Int> removed = {}) {
        return set_delta<Int>(std::move(added), std::move(removed));
    };

    // Both hold 1: it leaves with its last holder.
    CHECK_OUTPUT((eval_node<stdlib::merge, Set, Set>(values<Value>(set({1, 2}), set({}, {1}), none),
                                                     values<Value>(set({1, 3}), none, set({}, {1})))),
                 values<Value>(set({1, 2, 3}), none, set({}, {1})));
    // Both change in one cycle; then 1 moves from one source to the other.
    CHECK_OUTPUT((eval_node<stdlib::merge, Set, Set>(values<Value>(set({1}), set({2}), set({}, {1})),
                                                     values<Value>(set({5}), set({6}), set({1})))),
                 values<Value>(set({1, 5}), set({2, 6}), none));
    // A source that becomes valid late, with a shared member and with none.
    CHECK_OUTPUT((eval_node<stdlib::merge, Set, Set>(values<Value>(set({1, 2}), none, none),
                                                     values<Value>(none, set({2, 3}), set({}, {2})))),
                 values<Value>(set({1, 2}), set({3}), none));
    CHECK_OUTPUT((eval_node<stdlib::merge, Set, Set>(values<Value>(set({1}), none), values<Value>(none, set({})))),
                 values<Value>(set({1}), none));
    // Three sources that all change in one cycle.
    CHECK_OUTPUT((eval_node<stdlib::merge, Set, Set, Set>(values<Value>(set({1}), set({2}, {1})),
                                                          values<Value>(set({1}), set({3})),
                                                          values<Value>(set({4}), set({1}, {4})))),
                 values<Value>(set({1, 4}), set({2, 3}, {4})));

    // A source that goes away takes only the members no other source holds.
    // When it was the only valid one the output is empty, not invalid.
    const auto keys  = values<Value>(dict_delta<Int, TS<Int>>({{1, 1}, {2, 2}}), none, none);
    const auto route = values<Bool>(true, false, true);
    CHECK_OUTPUT(eval_node<MergeRoutedSetGraph>(keys, route, values<Value>(set({2, 3}), none, none)),
                 values<Value>(set({1, 2, 3}), set({}, {1}), set({1})));
    CHECK_OUTPUT(eval_node<MergeRoutedSetGraph>(keys, route, values<Value>(none, none, none)),
                 values<Value>(set({1, 2}), set({}, {1, 2}), set({1, 2})));

    // Under a key; the last cycle removes one source's key.
    using Dict     = TSD<Str, Set>;
    const auto key = [](Value inner) { return dict_delta<Str, Set>({{Str{"p"}, std::move(inner)}}); };
    CHECK_OUTPUT((eval_node<stdlib::merge, Dict, Dict>(
                     values<Value>(key(set({1, 2})), key(set({}, {1})), dict_delta<Str, Set>({}, {Str{"p"}})),
                     values<Value>(key(set({1, 3})), none, none))),
                 values<Value>(key(set({1, 2, 3})), none, key(set({}, {2}))));

    // In a bundle field.
    using Bundle = UnNamedTSB<Field<"m", Set>, Field<"a", TS<Int>>>;
    CHECK_OUTPUT((eval_node<stdlib::merge, Bundle, Bundle>(
                     values<Value>(tsb_delta<Bundle>(Value{set({1})}, 1), tsb_delta<Bundle>(std::nullopt, 2), none),
                     values<Value>(tsb_delta<Bundle>(Value{set({5})}, std::nullopt), none,
                                   tsb_delta<Bundle>(Value{set({6})}, std::nullopt)))),
                 values<Value>(tsb_delta<Bundle>(Value{set({1, 5})}, 1), tsb_delta<Bundle>(std::nullopt, 2),
                               tsb_delta<Bundle>(Value{set({6})}, std::nullopt)));
}

// hgraph#2457: every tick read both sets in full. The work is counted, not
// timed: the same change must read as many members in a large set as in a small
// one.
TEST_CASE("std operators: a set union and merge read only the members that changed")
{
    stdlib::register_standard_operators();
    static_cast<void>(TypeRegistry::instance().register_scalar<CountedMember>("tests.CountedMember"));
    using Set = TSS<CountedMember>;

    const auto check = [&](auto evaluate) {
        const auto compare = [&](auto change) {
            const std::size_t small = member_reads(evaluate, 1'000, change(1'000), std::nullopt);
            CHECK(small > 0);
            CHECK(member_reads(evaluate, 100'000, change(100'000), std::nullopt) == small);
        };
        compare([](std::int64_t) { return set_delta<CountedMember>(counted(-1), {}); });
        // One that no other set holds, and one that another set still holds.
        compare([](std::int64_t) { return set_delta<CountedMember>({}, counted(0)); });
        compare([](std::int64_t size) { return set_delta<CountedMember>({}, counted(size - 1)); });
    };
    check([](const auto &x, const auto &y) { return eval_node<stdlib::union_, Set, Set>(x, y); });
    check([](const auto &x, const auto &y) { return eval_node<stdlib::merge, Set, Set>(x, y); });
    // Chained in pairs: the later pair reads only what the earlier one changed.
    check([](const auto &x, const auto &y) { return eval_node<stdlib::union_, Set, Set, Set>(x, y, y); });
}

// A source that was re-pointed is read in full, and its later changes alone.
TEST_CASE("std operators: a set union follows a re-pointed source and then its changes")
{
    stdlib::register_standard_operators();
    const auto set = [](std::vector<Int> added, std::vector<Int> removed = {}) {
        return set_delta<Int>(std::move(added), std::move(removed));
    };
    // The third cycle moves to b, which changes in the same cycle; b then
    // changes twice; a changes unseen; the last two cycles move back to a.
    CHECK_OUTPUT(eval_node<SelectedSetGraph<stdlib::union_>>(
                     values<Bool>(true, none, false, none, none, none, true, none),
                     values<Value>(set({1, 2}), set({3}), none, none, none, set({4}, {1}), none, set({}, {2})),
                     values<Value>(set({2, 7}), none, set({8}), set({9}, {7}), set({}, {8}), none, none, set({5})),
                     values<Value>(set({3, 9}), none, none, none, set({}, {9}), none, none, set({6}))),
                 values<Value>(set({1, 2, 3, 9}), none, set({7, 8}, {1}), set({}, {7}), set({}, {8}), none,
                               set({4}, {9}), set({6}, {2})));

    // The first source goes away, comes back, and changes after each move.
    const auto keys = values<Value>(dict_delta<Int, TS<Int>>({{1, 1}, {2, 2}}), none, dict_delta<Int, TS<Int>>({{4, 4}}),
                                    none, dict_delta<Int, TS<Int>>({{5, 5}}, {1}));
    CHECK_OUTPUT(eval_node<MergeRoutedSetGraph>(keys, values<Bool>(true, false, none, true, none),
                                                values<Value>(set({2, 3}), none, set({6}), none, set({}, {2}))),
                 values<Value>(set({1, 2, 3}), set({}, {1}), set({6}), set({1, 4}), set({5}, {1})));
}

// hgraph#2459: as for union. A change of either set can add a member to the
// result or remove one.
TEST_CASE("std operators: set intersection and differences read only the members that changed")
{
    stdlib::register_standard_operators();
    static_cast<void>(TypeRegistry::instance().register_scalar<CountedMember>("tests.CountedMember"));
    using Set = TSS<CountedMember>;

    const auto check = [](auto evaluate) {
        const auto compare = [&](auto lhs, auto rhs) {
            const std::size_t small = member_reads(evaluate, 1'000, lhs(1'000), rhs(1'000));
            CHECK(small > 0);
            CHECK(member_reads(evaluate, 100'000, lhs(100'000), rhs(100'000)) == small);
        };
        const auto add    = [](auto member) {
            return [=](std::int64_t size) {
                return std::optional{set_delta<CountedMember>(counted(member(size)), {})};
            };
        };
        const auto remove = [](auto member) {
            return [=](std::int64_t size) {
                return std::optional{set_delta<CountedMember>({}, counted(member(size)))};
            };
        };
        const auto idle       = [](std::int64_t) { return std::optional<Value>{}; };
        const auto lhs_only   = [](std::int64_t) { return std::int64_t{0}; };
        const auto shared     = [](std::int64_t size) { return size - 1; };
        const auto rhs_only   = [](std::int64_t size) { return size; };
        const auto in_neither = [](std::int64_t) { return std::int64_t{-1}; };

        compare(add(in_neither), idle);
        compare(add(rhs_only), idle);
        compare(remove(lhs_only), idle);
        compare(remove(shared), idle);
        compare(idle, add(in_neither));
        compare(idle, add(lhs_only));
        compare(idle, remove(rhs_only));
        compare(idle, remove(shared));
        compare(remove(shared), remove(shared));
    };
    check([](const auto &x, const auto &y) { return eval_node<stdlib::intersection_, Set, Set>(x, y); });
    check([](const auto &x, const auto &y) { return eval_node<stdlib::difference_, Set, Set>(x, y); });
    check([](const auto &x, const auto &y) { return eval_node<stdlib::symmetric_difference_, Set, Set>(x, y); });
}

// The inputs of the union test above, for the three other operators.
TEST_CASE("std operators: set intersection and differences follow a re-pointed source and then its changes")
{
    stdlib::register_standard_operators();
    const auto set = [](std::vector<Int> added, std::vector<Int> removed = {}) {
        return set_delta<Int>(std::move(added), std::move(removed));
    };
    const auto first = values<Bool>(true, none, false, none, none, none, true, none);
    const auto a     = values<Value>(set({1, 2}), set({3}), none, none, none, set({4}, {1}), none, set({}, {2}));
    const auto b     = values<Value>(set({2, 7}), none, set({8}), set({9}, {7}), set({}, {8}), none, none, set({5}));
    const auto other = values<Value>(set({3, 9}), none, none, none, set({}, {9}), none, none, set({6}));
    CHECK_OUTPUT(eval_node<SelectedSetGraph<stdlib::intersection_>>(first, a, b, other),
                 values<Value>(set({}), set({3}), set({}, {3}), set({9}), set({}, {9}), none, set({3}), none));
    CHECK_OUTPUT(eval_node<SelectedSetGraph<stdlib::difference_>>(first, a, b, other),
                 values<Value>(set({1, 2}), none, set({7, 8}, {1}), set({}, {7}), set({9}, {8}), none, set({4}, {9}),
                               set({}, {2})));
    CHECK_OUTPUT(eval_node<SelectedSetGraph<stdlib::symmetric_difference_>>(first, a, b, other),
                 values<Value>(set({1, 2, 3, 9}), set({}, {3}), set({3, 7, 8}, {1}), set({}, {7, 9}), set({9}, {8}),
                               none, set({4}, {3, 9}), set({6}, {2})));
}

// hgraph#2505: a passive input does not run the node, so its changes of an
// earlier cycle are in no delta that the node reads.
TEST_CASE("std operators: set operators see what a passive input did between evaluations")
{
    stdlib::register_standard_operators();
    const auto set = [](std::vector<Int> added, std::vector<Int> removed = {}) {
        return set_delta<Int>(std::move(added), std::move(removed));
    };
    // The active set runs the node in cycles 1, 3 and 4. The passive one adds 4
    // and 1 and removes 5 unseen, then changes together with the active one.
    const auto active = values<Value>(set({1, 5}), none, set({3}), set({6}));
    const auto quiet  = values<Value>(set({2, 5}), set({4, 1}, {5}), none, set({7}, {2}));

    const auto either = [&](auto lhs_passive, auto rhs_passive, const auto &expected) {
        CHECK_OUTPUT(lhs_passive(quiet, active), expected);
        CHECK_OUTPUT(rhs_passive(active, quiet), expected);
    };
#define HGRAPH_PASSIVE_SET(OPERATOR, PASSIVE_LHS)                                                                      \
    [](const auto &x, const auto &y) { return eval_node<PassiveSetGraph<OPERATOR, PASSIVE_LHS>>(x, y); }

    const auto joined = values<Value>(set({1, 2, 5}), none, set({3, 4}), set({6, 7}, {2}));
    either(HGRAPH_PASSIVE_SET(stdlib::union_, true), HGRAPH_PASSIVE_SET(stdlib::union_, false), joined);
    either(HGRAPH_PASSIVE_SET(stdlib::merge, true), HGRAPH_PASSIVE_SET(stdlib::merge, false), joined);
    either(HGRAPH_PASSIVE_SET(stdlib::intersection_, true), HGRAPH_PASSIVE_SET(stdlib::intersection_, false),
           values<Value>(set({5}), none, set({1}, {5}), none));
    either(HGRAPH_PASSIVE_SET(stdlib::symmetric_difference_, true),
           HGRAPH_PASSIVE_SET(stdlib::symmetric_difference_, false),
           values<Value>(set({1, 2}), none, set({3, 4, 5}, {1}), set({6, 7}, {2})));
    CHECK_OUTPUT((eval_node<PassiveSetGraph<stdlib::difference_, false>>(active, quiet)),
                 values<Value>(set({1}), none, set({3, 5}, {1}), set({6})));
    CHECK_OUTPUT((eval_node<PassiveSetGraph<stdlib::difference_, true>>(quiet, active)),
                 values<Value>(set({2}), none, set({4}), set({7}, {2})));
#undef HGRAPH_PASSIVE_SET
}

// A passive input that stood still since the last evaluation costs nothing.
TEST_CASE("std operators: a set operator does not read an unchanged passive input in full")
{
    stdlib::register_standard_operators();
    static_cast<void>(TypeRegistry::instance().register_scalar<CountedMember>("tests.CountedMember"));

    const auto check = [](auto evaluate) {
        const auto added = [](std::int64_t) { return set_delta<CountedMember>(counted(-1), {}); };
        const std::size_t small = member_reads(evaluate, 1'000, added(1'000), std::nullopt);
        CHECK(small > 0);
        CHECK(member_reads(evaluate, 100'000, added(100'000), std::nullopt) == small);
    };
    check([](const auto &x, const auto &y) {
        return eval_node<PassiveSetGraph<stdlib::union_, false, CountedMember>>(x, y);
    });
    check([](const auto &x, const auto &y) {
        return eval_node<PassiveSetGraph<stdlib::difference_, false, CountedMember>>(x, y);
    });
}

// difference does not run while an input has no value, so it does not see what
// the other input changes meanwhile. The second source is cleared in the second
// cycle and is back, with the same members, in the fourth.
TEST_CASE("std operators: set operators catch up when a cleared source has a value again")
{
    stdlib::register_standard_operators();
    const auto set = [](std::vector<Int> added, std::vector<Int> removed = {}) {
        return set_delta<Int>(std::move(added), std::move(removed));
    };
    const auto lhs  = values<Value>(set({1, 2, 3}), none, set({4}, {1}), set({5}), set({}, {2}));
    const auto rhs  = values<Value>(set({3, 9}), none, none, none, none);
    const auto live = values<Bool>(true, false, none, true, none);
    CHECK_OUTPUT(eval_node<ClearedSetGraph<stdlib::difference_>>(lhs, rhs, live),
                 values<Value>(set({1, 2}), none, none, set({4, 5}, {1}), set({}, {2})));
    CHECK_OUTPUT(eval_node<ClearedSetGraph<stdlib::intersection_>>(lhs, rhs, live),
                 values<Value>(set({3}), set({}, {3}), none, set({3}), none));
    CHECK_OUTPUT(eval_node<ClearedSetGraph<stdlib::symmetric_difference_>>(lhs, rhs, live),
                 values<Value>(set({1, 2, 9}), set({3}, {9}), set({4}, {1}), set({5, 9}, {3}), set({}, {2})));
    CHECK_OUTPUT(eval_node<ClearedSetGraph<stdlib::union_>>(lhs, rhs, live),
                 values<Value>(set({1, 2, 3, 9}), set({}, {9}), set({4}, {1}), set({5, 9}), set({}, {2})));
}

TEST_CASE("std operators: fixed TSL REF composition flips through an empty reference")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<TslReferenceFlipGraph>(
                     values<Value>(list_delta<TS<Int>>({1, 1}), none, none, none),
                     values<Value>(list_delta<TS<Int>>({2, 2}), none, none, none),
                     values<Int>(0, 2, 1, 2)),
                 values<Value>(list_delta<TS<Int>>({1, 1}), none,
                               list_delta<TS<Int>>({2, 2}), none));
}

TEST_CASE("std operators: TSB REF composition flips through an empty reference")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<TsbReferenceFlipGraph>(
                     values<Value>(tsb_delta<ContainerAccessBundle>(Int{1}, std::nullopt),
                                   tsb_delta<ContainerAccessBundle>(std::nullopt, Str{"a"}),
                                   none, none),
                     values<Value>(tsb_delta<ContainerAccessBundle>(Int{2}, std::nullopt),
                                   tsb_delta<ContainerAccessBundle>(std::nullopt, Str{"b"}),
                                   none, none),
                     values<Int>(0, 2, 1, 2)),
                 values<Value>(tsb_delta<ContainerAccessBundle>(Int{1}, std::nullopt),
                               none,
                               tsb_delta<ContainerAccessBundle>(Int{2}, Str{"b"}),
                               none));
}

TEST_CASE("std operators: dereference materializes REF TSB fields as references")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<DereferenceTsbReferenceGraph>(
                     values<Value>(tsb_delta<ContainerAccessBundle>(Int{1}, std::nullopt),
                                   tsb_delta<ContainerAccessBundle>(std::nullopt, Str{"a"}),
                                   none, none, none),
                     values<Value>(tsb_delta<ContainerAccessBundle>(Int{2}, std::nullopt),
                                   tsb_delta<ContainerAccessBundle>(std::nullopt, Str{"b"}),
                                   none, none, none),
                     values<Int>(0, none, 2, 1, 2)),
                 values<Value>(tsb_delta<ContainerAccessBundle>(Int{1}, std::nullopt),
                               tsb_delta<ContainerAccessBundle>(std::nullopt, Str{"a"}),
                               none,
                               tsb_delta<ContainerAccessBundle>(Int{2}, Str{"b"}),
                               none));
}

TEST_CASE("std operators: dereference materializes REF TSL elements as references")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<DereferenceTslReferenceGraph>(
                     values<Value>(list_delta<TS<Int>>({{0, 1}}),
                                   list_delta<TS<Int>>({{1, 10}}),
                                   none, none, none),
                     values<Value>(list_delta<TS<Int>>({{0, 2}}),
                                   list_delta<TS<Int>>({{1, 20}}),
                                   none, none, none),
                     values<Int>(0, none, 2, 1, 2)),
                 values<Value>(list_delta<TS<Int>>({{0, 1}}),
                               list_delta<TS<Int>>({{1, 10}}),
                               none,
                               list_delta<TS<Int>>({{0, 2}, {1, 20}}),
                               none));
}

TEST_CASE("std operators: dereference direct containers normalizes interior references")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<DereferenceDirectRefBundleGraph>(
                     values<Bool>(true, true, false, true),
                     values<Int>(1, 2, 3, 4)),
                 values<Int>(1, 2, none, 4));
    CHECK_OUTPUT(eval_node<DereferenceDirectRefListGraph>(
                     values<Bool>(true, true, false, true),
                     values<Int>(1, 2, 3, 4)),
                 values<Int>(1, 2, none, 4));
}

TEST_CASE("std operators: dereference rejects incompatible non-peered child references")
{
    stdlib::register_standard_operators();

    CHECK_THROWS_WITH(
        eval_node<DereferenceMalformedNonPeeredTsbReferenceGraph>(),
        Catch::Matchers::ContainsSubstring(
            "dereference: REF[TSB] field 'a' reference targets schema"));
    CHECK_THROWS_WITH(
        eval_node<DereferenceMalformedNonPeeredTslReferenceGraph>(),
        Catch::Matchers::ContainsSubstring(
            "dereference: REF[TSL] element '0' reference targets schema"));
}

TEST_CASE("std operators: date component operators extract day month year and explode")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<stdlib::day_of_month>(values<Date>(ymd(2020, 1, 3), ymd(2021, 12, 31))),
                 values<Int>(3, 31));
    CHECK_OUTPUT(eval_node<stdlib::month_of_year>(values<Date>(ymd(2020, 1, 3), ymd(2021, 12, 31))),
                 values<Int>(1, 12));
    CHECK_OUTPUT(eval_node<stdlib::year>(values<Date>(ymd(2020, 1, 3), ymd(2021, 12, 31))), values<Int>(2020, 2021));
    CHECK_OUTPUT(eval_node<stdlib::explode>(values<Date>(ymd(2024, 1, 1), ymd(2024, 1, 2),
                                                          ymd(2024, 2, 2), ymd(2025, 2, 2))),
                 values<Value>(list_delta<TS<Int>>({{0, 2024}, {1, 1}, {2, 1}}),
                               list_delta<TS<Int>>({{2, 2}}),
                               list_delta<TS<Int>>({{1, 2}}),
                               list_delta<TS<Int>>({{0, 2025}})));
}

namespace
{
    [[nodiscard]] Value str_tuple(std::initializer_list<Str> values)
    {
        const auto *meta = scalar_descriptor<HomogeneousTuple<Str>>::value_meta();
        const auto binding = ValuePlanFactory::instance().type_for(scalar_descriptor<Str>::value_meta());
        ListBuilder builder{binding};
        for (const Str &value : values) { builder.push_back(value); }
        ListStorage storage = builder.build_storage();
        return Value{compact_list_type(binding, *meta), &storage};
    }

    [[nodiscard]] Value str_pair(Str first, Str second)
    {
        Value value{ValuePlanFactory::instance().type_for(scalar_descriptor<FixedTuple<Str, Str>>::value_meta())};
        auto tuple = value.as_tuple().begin_mutation();
        tuple.at(0).checked_mutable_as<Str>() = std::move(first);
        tuple.at(1).checked_mutable_as<Str>() = std::move(second);
        return value;
    }
}  // namespace

TEST_CASE("std operators: tuple split rejects an empty separator")
{
    stdlib::register_standard_operators();
    const auto rejected = Catch::Matchers::ContainsSubstring("split: separator must not be empty");

    // The fixed targets come first: before the fix they returned wrong parts,
    // while the default target never terminated.
    CHECK_THROWS_WITH(eval_node<SplitToTuplePairGraph>(values<Str>(Str{"abc"}), Str{}), rejected);
    CHECK_THROWS_WITH(eval_node<SplitToTupleSingleGraph>(values<Str>(Str{"abc"}), Str{}), rejected);
    CHECK_THROWS_WITH(eval_node<SplitToTupleGraph>(values<Str>(Str{"abc"}), Str{}), rejected);
    CHECK_THROWS_WITH(eval_node<SplitToTupleGraph>(values<Str>(Str{}), Str{}), rejected);
}

TEST_CASE("std operators: tuple split keeps its parts for a non-empty separator")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<SplitToTupleGraph>(
                     values<Str>(Str{"a::b::c"}, Str{"::a::"}, Str{"x"}, Str{}), Str{"::"}),
                 values<Value>(str_tuple({"a", "b", "c"}), str_tuple({"", "a", ""}),
                               str_tuple({"x"}), str_tuple({""})));

    // A fixed target keeps the remainder in the last slot and rejects too few parts.
    CHECK_OUTPUT(eval_node<SplitToTuplePairGraph>(values<Str>(Str{"a::b::c"}, Str{"a::"}), Str{"::"}),
                 values<Value>(str_pair("a", "b::c"), str_pair("a", "")));
    CHECK_THROWS_WITH(eval_node<SplitToTuplePairGraph>(values<Str>(Str{"abc"}), Str{"::"}),
                      Catch::Matchers::ContainsSubstring("split: input does not produce the fixed tuple arity"));
}

TEST_CASE("std operators: the split target's shape chooses its arity contract")
{
    stdlib::register_standard_operators();

    // A FIXED TSL means exactly that many parts. Filling only part of a
    // declared arity and leaving the rest unset was the divergence -- released
    // hgraph raises (issue #810 item 4.9). More parts than the arity put the
    // remainder in the last slot, which is str.split(maxsplit=N-1) and still
    // yields N, and both runtimes already agreed on that.
    CHECK_THROWS(eval_node<SplitToTripleGraph>(values<Str>(Str{"a,b"})));
    CHECK_OUTPUT(eval_node<SplitToPairGraph>(values<Str>(Str{"a,b"})),
                 values<Value>(list_delta<TS<Str>>({{0, Str{"a"}}, {1, Str{"b"}}})));
    CHECK_OUTPUT(eval_node<SplitToPairGraph>(values<Str>(Str{"a,b,c"})),
                 values<Value>(list_delta<TS<Str>>({{0, Str{"a"}}, {1, Str{"b,c"}}})));

    // An UNBOUNDED TSL takes as many parts as there are, and TRACKS the count
    // rather than being capped by whatever length an earlier tick reached.
    // Before this, the second tick below split into two and jammed "b,c" into
    // element 1, and a shorter input left stale trailing elements behind.
    CHECK_OUTPUT(eval_node<SplitToDynamicListGraph>(
                     values<Str>(Str{"a,b"}, Str{"a,b,c"})),
                 values<Value>(dynamic_list_delta<TS<Str>>({{0, Str{"a"}}, {1, Str{"b"}}}, {}, 2),
                               dynamic_list_delta<TS<Str>>({{2, Str{"c"}}}, {}, 3)));

    // Truncating emits the removals, which it never did before: the list used
    // to keep whatever length it had reached.
    CHECK_OUTPUT(eval_node<SplitToDynamicListGraph>(
                     values<Str>(Str{"a,b,c"}, Str{"x"})),
                 values<Value>(
                     dynamic_list_delta<TS<Str>>({{0, Str{"a"}}, {1, Str{"b"}}, {2, Str{"c"}}}, {}, 3),
                     dynamic_list_delta<TS<Str>>({{0, Str{"x"}}}, {1, 2}, 1)));
}

namespace
{
    /** ``ts.<attr>`` on a date: the ATTRIBUTE spelling, which reaches
        ``getattr_(ts, attr)`` rather than ``explode(ts)[n]``. */
    struct DateDayAttributeGraph
    {
        static constexpr auto name = "date_day_attribute_graph";
        static Port<TS<Int>>  compose(Wiring &w, Port<TS<Date>> ts)
        {
            return wire<stdlib::getattr_, TS<Int>>(w, ts, Str{"day"});
        }
    };

    struct DateMonthAttributeGraph
    {
        static constexpr auto name = "date_month_attribute_graph";
        static Port<TS<Int>>  compose(Wiring &w, Port<TS<Date>> ts)
        {
            return wire<stdlib::getattr_, TS<Int>>(w, ts, Str{"month"});
        }
    };

    struct DateYearAttributeGraph
    {
        static constexpr auto name = "date_year_attribute_graph";
        static Port<TS<Int>>  compose(Wiring &w, Port<TS<Date>> ts)
        {
            return wire<stdlib::getattr_, TS<Int>>(w, ts, Str{"year"});
        }
    };

    struct DateUnknownAttributeGraph
    {
        static constexpr auto name = "date_unknown_attribute_graph";
        static Port<TS<Int>>  compose(Wiring &w, Port<TS<Date>> ts)
        {
            return wire<stdlib::getattr_, TS<Int>>(w, ts, Str{"weekday"});
        }
    };
}  // namespace

TEST_CASE("std operators: date component operators elide an unchanged component")
{
    stdlib::register_standard_operators();

    // Released hgraph spells each of these ``explode(ts)[n]`` over an explode
    // that publishes only the components that changed, so a date moving from
    // 2024-01-21 to 2024-02-21 is not a day event. This runtime's own
    // no-change ruling (2026-07-17, roadmap.rst) says the same, and these
    // three were the only operators found on the wrong side of it.
    const auto dates = [] {
        return values<Date>(ymd(2024, 1, 21), ymd(2024, 2, 21), ymd(2024, 2, 22));
    };
    CHECK_OUTPUT(eval_node<stdlib::day_of_month>(dates()), values<Int>(21, none, 22));
    CHECK_OUTPUT(eval_node<stdlib::month_of_year>(dates()), values<Int>(1, 2, none));
    CHECK_OUTPUT(eval_node<stdlib::year>(dates()), values<Int>(2024, none, none));

    // explode, which the released implementation projects these from, already
    // agreed and must keep agreeing.
    CHECK_OUTPUT(eval_node<stdlib::explode>(dates()),
                 values<Value>(list_delta<TS<Int>>({{0, 2024}, {1, 1}, {2, 21}}),
                               list_delta<TS<Int>>({{1, 2}}),
                               list_delta<TS<Int>>({{2, 22}})));
}

TEST_CASE("std operators: the date ATTRIBUTE spelling re-emits an unchanged component")
{
    stdlib::register_standard_operators();

    // The two spellings reach DIFFERENT operators upstream and must keep
    // doing so here. ``day_of_month()`` is ``explode(ts)[n]`` over an explode
    // that publishes only what changed, so it elides (the test above).
    // ``ts.day`` is ``getattr_(ts, "day")``, which recomputes and publishes
    // every tick. Verified against released hgraph 0.5.41, which answers
    // [21, 21, 22] for the attribute and [21, none, 22] for the operator.
    const auto dates = [] {
        return values<Date>(ymd(2024, 1, 21), ymd(2024, 2, 21), ymd(2024, 2, 22));
    };
    CHECK_OUTPUT(eval_node<DateDayAttributeGraph>(dates()), values<Int>(21, 21, 22));
    CHECK_OUTPUT(eval_node<DateMonthAttributeGraph>(dates()), values<Int>(1, 2, 2));
    CHECK_OUTPUT(eval_node<DateYearAttributeGraph>(dates()), values<Int>(2024, 2024, 2024));

    // An attribute the date does not carry must not be swallowed by the new
    // overload: it stays a failure rather than silently answering.
    CHECK_THROWS(eval_node<DateUnknownAttributeGraph>(dates()));
}

TEST_CASE("a count-based drop forwards withdrawals without changing its neighbor")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<DropForwardedQuote>(values<Int>(0, 1, 2, 3, none),
                                               values<Bool>(true, true, true, true, true)),
                 values<Str>("7/42", "invalid/42", "invalid/43", "11/43", "11/43"));
}

TEST_CASE("std operators: the members in a bundle go when it loses its value")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    // hgraph#2490. The scalar beside them keeps its value, as in 0.5.41.
    const auto phases = values<Int>(0, none, 1, none, 2, none, none);
    const auto at_once = values<Str>(Str{"1,2 1,2 7"}, none, Str{"  7"}, none, Str{"2,3 2,3 7"}, none, none);
    const auto one_late = values<Str>(none, Str{"1,2 1,2 7"}, none, Str{"  7"}, none, Str{"2,3 2,3 7"}, none);

    constexpr auto pass     = [](Wiring &w, auto x) { return wire<stdlib::pass_through_node>(w, x); };
    constexpr auto open     = [](Wiring &w, auto x) { return wire<stdlib::filter_>(w, wire<stdlib::const_>(w, true), x); };
    constexpr auto throttle = [](Wiring &w, auto x) { return wire<stdlib::throttle>(w, x, MIN_TD); };
    constexpr auto gate     = [](Wiring &w, auto x) { return wire<stdlib::gate>(w, wire<stdlib::const_>(w, true), x); };
    constexpr auto take     = [](Wiring &w, auto x) { return wire<stdlib::take>(w, x, Int{100}); };
    constexpr auto lag      = [](Wiring &w, auto x) { return wire<stdlib::lag>(w, x, MIN_TD); };
    constexpr auto loop     = [](Wiring &w, auto x) {
        using S = typename decltype(x)::schema;
        auto held = stdlib::feedback<S>(w);
        held(x);
        return held();
    };

    CHECK_OUTPUT(eval_node<InvalidatedHeldGraph<pass>>(phases), at_once);
    CHECK_OUTPUT(eval_node<InvalidatedHeldGraph<open>>(phases), at_once);
    CHECK_OUTPUT(eval_node<InvalidatedHeldGraph<throttle>>(phases), at_once);
    CHECK_OUTPUT(eval_node<InvalidatedHeldGraph<gate>>(phases), at_once);
    CHECK_OUTPUT(eval_node<InvalidatedHeldGraph<take>>(phases), at_once);
    CHECK_OUTPUT(eval_node<InvalidatedHeldGraph<lag>>(phases), one_late);
    CHECK_OUTPUT(eval_node<InvalidatedHeldGraph<loop>>(phases), one_late);

    CHECK_OUTPUT(eval_node<NestedHeldGraph<pass>>(phases), at_once);
    CHECK_OUTPUT(eval_node<NestedHeldGraph<throttle>>(phases), at_once);
    CHECK_OUTPUT(eval_node<NestedHeldGraph<gate>>(phases), at_once);
    CHECK_OUTPUT(eval_node<NestedHeldGraph<lag>>(phases), one_late);
    CHECK_OUTPUT(eval_node<NestedHeldGraph<loop>>(phases), one_late);
}

TEST_CASE("std operators: a set or dictionary that loses its source gives up its members downstream")
{
    stdlib::register_standard_operators();

    // hgraph#2466. {1, 2}, then no source, then {2, 3}, then 4 joins. The next
    // source reports no removal, so an operator that skips the loss keeps 1.
    using S = TSS<Int>;
    const auto source = [](Value members) { return dict_delta<Int, S>({{0, std::move(members)}}); };
    const auto lost   = dict_delta<Int, S>({}, {0});
    const auto first = set_delta<Int>({1, 2}, {}), gone = set_delta<Int>({}, {1, 2}), next = set_delta<Int>({2, 3}, {}),
               more  = set_delta<Int>({4}, {});
    const auto ticks = values<Value>(source(first), none, lost, none, source(next), none, source(more), none, none);
    const auto at_once = values<Value>(first, none, gone, none, next, none, more, none, none);
    const auto one_late = values<Value>(none, first, none, gone, none, next, none, more, none);

    CHECK_OUTPUT((eval_node<LostSourceGraph<S, [](Wiring &w, auto x) {
                     return wire<stdlib::pass_through_node>(w, x);
                 }>>(ticks)),
                 at_once);
    CHECK_OUTPUT((eval_node<LostSourceGraph<S, [](Wiring &w, auto x) {
                     return wire<stdlib::throttle>(w, x, MIN_TD);
                 }>>(ticks)),
                 at_once);
    CHECK_OUTPUT((eval_node<LostSourceGraph<S, [](Wiring &w, auto x) {
                     return wire<stdlib::gate>(w, wire<stdlib::const_>(w, true), x);
                 }>>(ticks)),
                 at_once);
    CHECK_OUTPUT((eval_node<LostSourceGraph<S, [](Wiring &w, auto x) {
                     return wire<stdlib::freeze>(w, wire<stdlib::const_>(w, false), x);
                 }>>(ticks)),
                 at_once);
    CHECK_OUTPUT((eval_node<LostSourceGraph<S, [](Wiring &w, auto x) {
                     return wire<stdlib::take>(w, x, Int{100});
                 }>>(ticks)),
                 at_once);
    CHECK_OUTPUT((eval_node<LostSourceGraph<S, [](Wiring &w, auto x) {
                     return wire<stdlib::take>(w, x, MIN_TD * 100);
                 }>>(ticks)),
                 at_once);
    CHECK_OUTPUT((eval_node<LostSourceGraph<S, [](Wiring &w, auto x) { return wire<stdlib::lag>(w, x, MIN_TD); }>>(ticks)),
                 one_late);
    CHECK_OUTPUT((eval_node<LostSourceGraph<S, [](Wiring &w, auto x) {
                     return wire<stdlib::lag>(w, x, wire<stdlib::const_>(w, MIN_TD));
                 }>>(ticks)),
                 one_late);
    CHECK_OUTPUT((eval_node<LostSourceGraph<S, [](Wiring &w, auto x) {
                     auto loop = stdlib::feedback<TSS<Int>>(w);
                     loop(x.template as<TSS<Int>>());
                     return loop();
                 }>>(ticks)),
                 one_late);
    CHECK_OUTPUT((eval_node<LostSourceGraph<S, [](Wiring &w, auto x) { return wire<stdlib::step>(w, x, Int{1}); }>>(ticks)),
                 at_once);
    CHECK_OUTPUT((eval_node<LostSourceGraph<S, [](Wiring &w, auto x) {
                     return wire<stdlib::slice_>(w, x, Int{0}, Int{100}, Int{1});
                 }>>(ticks)),
                 at_once);
    // The loss is one source tick: it moves a lag by ticks on, and uses up one
    // of the ticks that take and drop count.
    CHECK_OUTPUT((eval_node<LostSourceGraph<S, [](Wiring &w, auto x) { return wire<stdlib::lag>(w, x, Int{1}); }>>(ticks)),
                 values<Value>(none, none, first, none, gone, none, next, none, none));
    CHECK_OUTPUT((eval_node<LostSourceGraph<S, [](Wiring &w, auto x) { return wire<stdlib::take>(w, x, Int{2}); }>>(ticks)),
                 values<Value>(first, none, gone, none, none, none, none, none, none));
    CHECK_OUTPUT((eval_node<LostSourceGraph<S, [](Wiring &w, auto x) { return wire<stdlib::drop>(w, x, Int{0}); }>>(ticks)),
                 at_once);
    CHECK_OUTPUT((eval_node<LostSourceGraph<S, [](Wiring &w, auto x) { return wire<stdlib::drop>(w, x, Int{1}); }>>(ticks)),
                 values<Value>(none, none, none, none, next, none, more, none, none));

    // The same for the keys of a dictionary.
    using D = TSD<Int, TS<Int>>;
    const auto dict_ticks = values<Value>(dict_delta<Int, D>({{0, dict_delta<Int, TS<Int>>({{1, 10}, {2, 20}})}}), none,
                                          dict_delta<Int, D>({}, {0}), none,
                                          dict_delta<Int, D>({{0, dict_delta<Int, TS<Int>>({{2, 20}, {3, 30}})}}));
    const auto dict_out = values<Value>(dict_delta<Int, TS<Int>>({{1, 10}, {2, 20}}), none,
                                        dict_delta<Int, TS<Int>>({}, {1, 2}), none,
                                        dict_delta<Int, TS<Int>>({{2, 20}, {3, 30}}));
    CHECK_OUTPUT((eval_node<LostSourceGraph<D, [](Wiring &w, auto x) {
                     return wire<stdlib::pass_through_node>(w, x);
                 }>>(dict_ticks)),
                 dict_out);
    CHECK_OUTPUT((eval_node<LostSourceGraph<D, [](Wiring &w, auto x) {
                     return wire<stdlib::throttle>(w, x, MIN_TD);
                 }>>(dict_ticks)),
                 dict_out);
    CHECK_OUTPUT((eval_node<LostSourceGraph<D, [](Wiring &w, auto x) {
                     return wire<stdlib::take>(w, x, Int{100});
                 }>>(dict_ticks)),
                 dict_out);
}

TEST_CASE("std operators: drop with a duration publishes the held value at the boundary")
{
    stdlib::register_standard_operators();

    // The gate opens on a SCHEDULE, not on the next input tick. A sparse
    // series whose last tick falls inside the window stayed suppressed until
    // it ticked again, so the value it held when the window expired was never
    // published (issue #810 item 7.1).
    const TimeDelta window{5};

    // Nothing ticks at the cycle where the window expires, but 3 is still the
    // current value and must be published there.
    CHECK_OUTPUT(eval_node<stdlib::drop>(
                     values<Int>(1, 2, 3, none, none, none, none, 8), window),
                 values<Int>(none, none, none, none, none, none, 3, 8));

    // A single tick then silence is the same case with nothing after it.
    CHECK_OUTPUT(eval_node<stdlib::drop>(values<Int>(7, none, none, none, none), TimeDelta{3}),
                 values<Int>(none, none, none, none, 7));

    // A dense series is unchanged: the boundary cycle has a tick of its own,
    // and the alarm must not add a second publication there.
    CHECK_OUTPUT(eval_node<stdlib::drop>(values<Int>(1, 2, 3, 4, 5, 6), TimeDelta{3}),
                 values<Int>(none, none, none, none, 5, 6));

    // The count form is untouched.
    CHECK_OUTPUT(eval_node<stdlib::drop>(values<Int>(1, 2, 3, 4, 5), Int{3}),
                 values<Int>(none, none, none, 4, 5));
}

TEST_CASE("std operators: time-series property operators report valid modified and last-modified")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<stdlib::valid>(values<Int>(none, 1)), values<Bool>(false, true));
    CHECK_OUTPUT(eval_node<stdlib::modified>(values<Int>(none, 1, none, none, 2, none)),
                 values<Bool>(false, true, false, none, true, false));
    CHECK_OUTPUT(eval_node<stdlib::last_modified_time>(values<Int>(1, none, 2)),
                 values<DateTime>(MIN_ST, none, MIN_ST + 2 * MIN_TD));

    const Date start_date{std::chrono::floor<std::chrono::days>(MIN_ST)};
    CHECK_OUTPUT(eval_node<stdlib::last_modified_date>(values<Int>(1, none, 2)),
                 values<Date>(start_date, none, start_date));

    const std::vector<std::optional<Value>> wall_clock =
        eval_node<stdlib::last_modified_wall_clock_time>(values<Int>(1, none, 2));
    REQUIRE(wall_clock.size() == 3);
    REQUIRE(wall_clock[0].has_value());
    CHECK(wall_clock[0]->view().checked_as<DateTime>() != MIN_DT);
    CHECK_FALSE(wall_clock[1].has_value());
    REQUIRE(wall_clock[2].has_value());
    CHECK(wall_clock[2]->view().checked_as<DateTime>() != MIN_DT);
}

TEST_CASE("std operators: float dedup applies the upstream default tolerance")
{
    stdlib::register_standard_operators();

    // parity issue #69: upstream's float dedup overload defaults
    // abs_tol=1e-15, so a sub-tolerance change from the last emitted value
    // does not tick; a real change still does.
    CHECK_OUTPUT(eval_node<stdlib::dedup>(values<Float>(0.0, 9.395605309808467e-37, 1.0)),
                 values<Float>(0.0, none, 1.0));
}

TEST_CASE("std operators: format renders REF arguments dereferenced")
{
    stdlib::register_standard_operators();

    // parity issue #72: a REF-valued argument (if_then_else selection)
    // formats its referenced VALUE, never the reference itself.
    CHECK_OUTPUT(eval_node<FormatRefArgumentGraph>(values<Bool>(true), values<Int>(8), values<Int>(-6)),
                 values<Str>("-6:-4"));
}

TEST_CASE("std operators: valid over a REF source stays silent until the reference arrives")
{
    stdlib::register_standard_operators();

    // parity issue #70: upstream's valid_impl requires the REF input valid,
    // so a REF-valued source that never ticks produces NO output; once the
    // selection resolves, validity publishes.
    CHECK_OUTPUT(eval_node<ValidOverRefSelectionGraph>(values<Bool>(none), values<Int>(none), values<Int>(none)),
                 values<Bool>(none));
    CHECK_OUTPUT(eval_node<ValidOverRefSelectionGraph>(values<Bool>(true), values<Int>(8), values<Int>(-6)),
                 values<Bool>(true));
}

TEST_CASE("std operators: an int const dedup stays int")
{
    stdlib::register_standard_operators();

    // parity issue #74: an int scalar auto-const is NOT a match for a
    // ``TS<Float>`` input (cross-family coercion), so the generic dedup
    // overload wins; the float-tolerance overload (single-arg callable since
    // the #69 fix) can never capture it.
    CHECK_OUTPUT(eval_node<DedupIntConstGraph>(values<Int>(none)), values<Int>(2));

    // The same rule as a hard reject: an int tolerance for the float
    // overload's ``TS<Float>`` abs_tol leaves no matching candidate.
    REQUIRE_THROWS_AS(eval_node<DedupIntToleranceGraph>(values<Float>(1.0)), OperatorResolutionError);
}

TEST_CASE("std operators: an operand combination with no registered implementation raises")
{
    stdlib::register_standard_operators();   // bool arithmetic is deliberately not registered
    REQUIRE_THROWS_AS(eval_node<stdlib::add_>(values<Bool>(true), values<Bool>(false)), OperatorResolutionError);
}

TEST_CASE("std operators: div_ takes an optional divide-by-zero policy scalar")
{
    using DBZ = stdlib::DivideByZero;
    stdlib::register_standard_operators();

    const Float inf = std::numeric_limits<Float>::infinity();

    // Non-zero divisors are unaffected by the policy.
    CHECK_OUTPUT(eval_node<stdlib::div_>(values<Int>(6, 9), values<Int>(2, 3), DBZ::Inf), values<Float>(3.0, 3.0));

    // A zero divisor takes the policy's value.
    CHECK_OUTPUT(eval_node<stdlib::div_>(values<Int>(1, 1), values<Int>(2, 0), DBZ::Inf), values<Float>(0.5, inf));
    CHECK_OUTPUT(eval_node<stdlib::div_>(values<Int>(1, 1), values<Int>(2, 0), DBZ::Zero), values<Float>(0.5, 0.0));
    CHECK_OUTPUT(eval_node<stdlib::div_>(values<Int>(1, 1), values<Int>(2, 0), DBZ::One), values<Float>(0.5, 1.0));

    // NoTick produces a gap (no tick) on the zero-divisor cycle.
    CHECK_OUTPUT(eval_node<stdlib::div_>(values<Int>(1, 1, 1), values<Int>(2, 0, 4), DBZ::NoTick),
                 values<Float>(0.5, none, 0.25));

    CHECK_OUTPUT(eval_node<stdlib::floordiv_>(values<Int>(5, 5, 5), values<Int>(2, 0, 4), DBZ::NoTick),
                 values<Int>(2, none, 1));
    CHECK_OUTPUT(eval_node<stdlib::mod_>(values<Int>(5, 5, 5), values<Int>(2, 0, 4), DBZ::NoTick),
                 values<Int>(1, none, 1));
}

TEST_CASE("std operators: div_ NaN policy emits NaN on a zero divisor")
{
    using DBZ = stdlib::DivideByZero;
    stdlib::register_standard_operators();

    const std::vector<std::optional<Value>> out =
        eval_node<stdlib::div_>(values<Int>(1, 1), values<Int>(2, 0), DBZ::Nan);
    REQUIRE(out.size() == 2);
    REQUIRE(out[0].has_value());
    CHECK(out[0]->view().checked_as<Float>() == Float{0.5});
    REQUIRE(out[1].has_value());
    CHECK(std::isnan(out[1]->view().checked_as<Float>()));
}

TEST_CASE("std operators: div_ Error policy raises on a zero divisor")
{
    using DBZ = stdlib::DivideByZero;
    stdlib::register_standard_operators();

    REQUIRE_THROWS(eval_node<stdlib::div_>(values<Int>(1), values<Int>(0), DBZ::Error));
}

TEST_CASE("std operators: div_ without a policy defaults to Error and raises on a zero divisor")
{
    stdlib::register_standard_operators();
    REQUIRE_THROWS(eval_node<stdlib::div_>(values<Int>(1), values<Int>(0)));
}

TEST_CASE("std operators: div_ of two timedeltas applies the divide-by-zero policy")
{
    using DBZ = stdlib::DivideByZero;
    stdlib::register_standard_operators();

    const Float inf  = std::numeric_limits<Float>::infinity();
    const auto  lhs  = values<TimeDelta>(microseconds{1}, microseconds{1}, microseconds{0});
    const auto  rhs  = values<TimeDelta>(microseconds{2}, microseconds{0}, microseconds{0});

    CHECK_OUTPUT(eval_node<stdlib::div_>(values<TimeDelta>(microseconds{3}), values<TimeDelta>(microseconds{2})),
                 values<Float>(1.5));
    CHECK_THROWS(eval_node<stdlib::div_>(values<TimeDelta>(microseconds{1}), values<TimeDelta>(microseconds{0})));
    CHECK_THROWS(eval_node<stdlib::div_>(values<TimeDelta>(microseconds{0}), values<TimeDelta>(microseconds{0})));
    CHECK_THROWS(eval_node<stdlib::div_>(lhs, rhs, DBZ::Error));

    CHECK_OUTPUT(eval_node<stdlib::div_>(lhs, rhs, DBZ::Inf), values<Float>(0.5, inf, inf));
    CHECK_OUTPUT(eval_node<stdlib::div_>(lhs, rhs, DBZ::Zero), values<Float>(0.5, 0.0, 0.0));
    CHECK_OUTPUT(eval_node<stdlib::div_>(lhs, rhs, DBZ::One), values<Float>(0.5, 1.0, 1.0));
    CHECK_OUTPUT(eval_node<stdlib::div_>(lhs, rhs, DBZ::NoTick), values<Float>(0.5, none, none));

    const auto nan = eval_node<stdlib::div_>(lhs, rhs, DBZ::Nan);
    REQUIRE(nan.size() == 3);
    REQUIRE((nan[1].has_value() && nan[2].has_value()));
    CHECK(std::isnan(nan[1]->view().checked_as<Float>()));
    CHECK(std::isnan(nan[2]->view().checked_as<Float>()));
}

TEST_CASE("std operators: request_id uses the native service identifier allocator")
{
    stdlib::register_standard_operators();

    const auto first = eval_node<stdlib::request_id>(Int{1});
    const auto second = eval_node<stdlib::request_id>(Int{1});
    REQUIRE(first.size() == 1);
    REQUIRE(second.size() == 1);
    REQUIRE(first[0].has_value());
    REQUIRE(second[0].has_value());
    CHECK(first[0]->view().checked_as<Int>() != second[0]->view().checked_as<Int>());
}

TEST_CASE("std operators: decimal rounding preserves magnitude and rounds negative digits to even") {
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<stdlib::round_>(
                     values<Float>(1e100, 149.0, 125.0, 135.0, 145.00000000000003, 144.99999999999997, 2.675, -2.5, 995.0),
                     values<Int>(0, -1, -1, -1, -1, -1, 2, 0, -1)),
                 values<Float>(1e100, 150.0, 120.0, 140.0, 150.0, 140.0, 2.67, -2.0, 1000.0));
    const auto special = eval_node<stdlib::round_>(
        values<Float>(-0.0, -1.0, 1.25, std::numeric_limits<Float>::infinity(), std::numeric_limits<Float>::quiet_NaN()),
        values<Int>(0, std::numeric_limits<Int>::min(), std::numeric_limits<Int>::max(), 0, 0));
    REQUIRE(special.size() == 5);
    CHECK(std::signbit(special[0]->view().checked_as<Float>()));
    CHECK(std::signbit(special[1]->view().checked_as<Float>()));
    CHECK(special[2]->view().checked_as<Float>() == 1.25);
    CHECK(std::isinf(special[3]->view().checked_as<Float>()));
    CHECK(std::isnan(special[4]->view().checked_as<Float>()));
    CHECK_THROWS(eval_node<stdlib::round_>(values<Float>(1.7e308), values<Int>(-308)));
}

TEST_CASE("std operators: dictionary lookup follows missing changing and recovered keys", "[keyed]")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<DynamicTsdGetitemGraph>(
        values<Value>(dict_delta<Int, TS<Int>>({{2, 20}}),
                      dict_delta<Int, TS<Int>>({{3, 30}}),
                      dict_delta<Int, TS<Int>>({{1, 10}}),
                      dict_delta<Int, TS<Int>>({{1, 11}}),
                      dict_delta<Int, TS<Int>>({}, {1}),
                      dict_delta<Int, TS<Int>>({{1, 12}}),
                      dict_delta<Int, TS<Int>>({{4, 40}}),
                      dict_delta<Int, TS<Int>>({{5, 50}})),
        values<Int>(1, none, none, none, none, none, 5, none)),
        values<Int>(none, none, 10, 11, none, 12, none, 50));
}

TEST_CASE("std operators: TSL-to-tuple conversion requires matching fixed arities while keeping variadic tuples",
          "[conversion][tsl]")
{
    stdlib::register_standard_operators();

    const auto try_wire_strict = []<std::size_t InN, typename OutValue>() {
        Wiring w;
        auto in = wire<stdlib::replay_impl, TSL<TS<Int>, InN>>(w, Str{"in"});
        static_cast<void>(wire<stdlib::convert, TS<OutValue>>(w, in));
    };
    const auto try_wire_lenient = []<std::size_t InN, typename OutValue>() {
        Wiring w;
        auto in = wire<stdlib::replay_impl, TSL<TS<Int>, InN>>(w, Str{"in"});
        static_cast<void>(wire<stdlib::convert, TS<OutValue>>(w, in, arg<"__strict__">(false)));
    };

    // Both directions of fixed tuple arity mismatch are rejected in strict and lenient modes.
    CHECK_THROWS((try_wire_strict.template operator()<3, Tuple<Int, Int>>()));
    CHECK_THROWS((try_wire_lenient.template operator()<3, Tuple<Int, Int>>()));
    CHECK_THROWS((try_wire_strict.template operator()<2, Tuple<Int, Int, Int>>()));
    CHECK_THROWS((try_wire_lenient.template operator()<2, Tuple<Int, Int, Int>>()));

    // Fixed list arity mismatches are rejected in both directions too.
    CHECK_THROWS((try_wire_strict.template operator()<3, std::array<Int, 2>>()));
    CHECK_THROWS((try_wire_lenient.template operator()<3, std::array<Int, 2>>()));
    CHECK_THROWS((try_wire_strict.template operator()<2, std::array<Int, 3>>()));
    CHECK_THROWS((try_wire_lenient.template operator()<2, std::array<Int, 3>>()));

    // Equal fixed arity control (strict and lenient).
    struct StrictFixedTslToTuple2
    {
        static Port<TS<Tuple<Int, Int>>> compose(Wiring &w, Port<TSL<TS<Int>, 2>> ts)
        {
            return wire<stdlib::convert, TS<Tuple<Int, Int>>>(w, ts);
        }
    };
    struct LenientFixedTslToTuple2
    {
        static Port<TS<Tuple<Int, Int>>> compose(Wiring &w, Port<TSL<TS<Int>, 2>> ts)
        {
            return wire<stdlib::convert, TS<Tuple<Int, Int>>>(w, ts, arg<"__strict__">(false));
        }
    };
    struct StrictFixedTslToArray2
    {
        static Port<TS<std::array<Int, 2>>> compose(Wiring &w, Port<TSL<TS<Int>, 2>> ts)
        {
            return wire<stdlib::convert, TS<std::array<Int, 2>>>(w, ts);
        }
    };
    // Variadic tuple conversion remains available for any fixed TSL length.
    struct StrictFixedTslToVariadicTuple
    {
        static Port<TS<HomogeneousTuple<Int>>> compose(Wiring &w, Port<TSL<TS<Int>, 3>> ts)
        {
            return wire<stdlib::convert, TS<HomogeneousTuple<Int>>>(w, ts);
        }
    };
    struct LenientFixedTslToVariadicTuple
    {
        static Port<TS<HomogeneousTuple<Int>>> compose(Wiring &w, Port<TSL<TS<Int>, 3>> ts)
        {
            return wire<stdlib::convert, TS<HomogeneousTuple<Int>>>(w, ts, arg<"__strict__">(false));
        }
    };

    const auto pair_tick = list_delta<TS<Int>>({{0, Int{10}}, {1, Int{20}}});
    const Value expected_pair{std::tuple<Int, Int>{10, 20}};
    CHECK_OUTPUT(eval_node<StrictFixedTslToTuple2>(values<Value>(pair_tick)), values<Value>(expected_pair));
    CHECK_OUTPUT(eval_node<LenientFixedTslToTuple2>(values<Value>(pair_tick)), values<Value>(expected_pair));
    CHECK_OUTPUT(eval_node<StrictFixedTslToArray2>(values<Value>(pair_tick)),
                 values<std::array<Int, 2>>(std::array<Int, 2>{10, 20}));

    const auto triple_tick = list_delta<TS<Int>>({{0, Int{1}}, {1, Int{2}}, {2, Int{3}}});
    const Value expected_variadic{std::vector<Int>{1, 2, 3}};
    CHECK_OUTPUT(eval_node<StrictFixedTslToVariadicTuple>(values<Value>(triple_tick)),
                 values<Value>(expected_variadic));
    CHECK_OUTPUT(eval_node<LenientFixedTslToVariadicTuple>(values<Value>(triple_tick)),
                 values<Value>(expected_variadic));
}

namespace
{
    using CollectTarget = TSD<Str, TS<Int>>;

    struct CollectZipWithReset
    {
        static Port<CollectTarget> compose(Wiring &w, Port<TS<HomogeneousTuple<Str>>> keys,
                                           Port<TS<HomogeneousTuple<Int>>> items, Port<TS<Bool>> reset)
        {
            return wire<stdlib::collect, CollectTarget>(w, keys, items, arg<"reset">(reset));
        }
    };

    struct SingleEntryMap
    {
        static constexpr auto name = "single_entry_map";

        static void eval(In<"key", TS<Str>> key, In<"value", TS<Int>> value, Out<TS<Map<Str, Int>>> out)
        {
            const Value entry = stdlib::make_map<Str, Int>({{key.value(), value.value()}});
            static_cast<void>(out.begin_mutation(out.evaluation_time()).copy_value_from(entry.view()));
        }
    };

    struct CollectMapWithReset
    {
        static Port<CollectTarget> compose(Wiring &w, Port<TS<Str>> key, Port<TS<Int>> value, Port<TS<Bool>> reset)
        {
            return wire<stdlib::collect, CollectTarget>(w, wire<SingleEntryMap>(w, key, value), arg<"reset">(reset));
        }
    };
}  // namespace

TEST_CASE("std operators: a reset on its own clears collect[TSD] (hgraph#2351)")
{
    using namespace hgraph::testing;
    stdlib::register_standard_operators();
    const auto put    = [](Str key, Int value) { return dict_delta<Str, TS<Int>>({{key, value}}); };
    const auto strs   = [](Str key) { return stdlib::make_list<Str>({key}); };
    const auto ints   = [](Int value) { return stdlib::make_list<Int>({value}); };
    const Str  a{"a"}, b{"b"};

    CHECK_OUTPUT(eval_node<CollectZipWithReset>(values<Value>(strs(a), none), values<Value>(ints(1), none),
                                                values<Bool>(none, true)),
                 values<Value>(put(a, 1), dict_delta<Str, TS<Int>>({}, {a})));
    CHECK_OUTPUT(eval_node<CollectZipWithReset>(values<Value>(strs(a), strs(b), none, strs(b)),
                                                values<Value>(ints(1), ints(2), none, ints(3)),
                                                values<Bool>(none, none, true, true)),
                 values<Value>(put(a, 1), put(b, 2), dict_delta<Str, TS<Int>>({}, {a, b}), put(b, 3)));

    CHECK_OUTPUT(eval_node<CollectMapWithReset>(values<Str>(a, none), values<Int>(1, none), values<Bool>(none, true)),
                 values<Value>(put(a, 1), dict_delta<Str, TS<Int>>({}, {a})));
    CHECK_OUTPUT(eval_node<CollectMapWithReset>(values<Str>(a, b, none, b), values<Int>(1, 2, none, 3),
                                                values<Bool>(none, none, true, true)),
                 values<Value>(put(a, 1), put(b, 2), dict_delta<Str, TS<Int>>({}, {a, b}), put(b, 3)));
}

TEST_CASE("std operators: string length and positions count code points")
{
    stdlib::register_standard_operators();

    // One character each of one, two, three and four bytes: a, é, 日, 😀.
    const Str text{"a\xC3\xA9\xE6\x97\xA5\xF0\x9F\x98\x80"};
    const Str e_acute{"\xC3\xA9"}, day{"\xE6\x97\xA5"}, face{"\xF0\x9F\x98\x80"};

    CHECK_OUTPUT(eval_node<stdlib::len_>(values<Str>(text, e_acute, day, face, Str{"abc"}, Str{})),
                 values<Int>(4, 1, 1, 1, 3, 0));

    CHECK_OUTPUT(eval_node<stdlib::getitem_>(values<Str>(text, text, text, text), values<Int>(0, 1, 2, 3)),
                 values<Str>(Str{"a"}, e_acute, day, face));
    CHECK_OUTPUT(eval_node<stdlib::getitem_>(values<Str>(text, text, text, text), values<Int>(-1, -2, -3, -4)),
                 values<Str>(face, day, e_acute, Str{"a"}));
    CHECK_THROWS(eval_node<stdlib::getitem_>(values<Str>(text), values<Int>(4)));
    CHECK_THROWS(eval_node<stdlib::getitem_>(values<Str>(text), values<Int>(-5)));

    const auto slice = [&](Int start, Int end) {
        return eval_node<stdlib::substr>(values<Str>(text), values<Int>(start), values<Int>(end));
    };
    CHECK_OUTPUT(slice(0, 2), values<Str>("a" + e_acute));
    CHECK_OUTPUT(slice(1, 3), values<Str>(e_acute + day));
    CHECK_OUTPUT(slice(-2, 4), values<Str>(day + face));
    CHECK_OUTPUT(slice(-3, -1), values<Str>(e_acute + day));
    CHECK_OUTPUT(slice(-99, 99), values<Str>(text));
    CHECK_OUTPUT(slice(4, 99), values<Str>(Str{}));
    CHECK_OUTPUT(slice(3, 1), values<Str>(Str{}));
}

namespace source_gap
{
    // The input is the element at key 0, which goes away and comes back.
    using Sets = TSD<Int, TSS<Int>>;
    using Dict = TSD<Int, TS<Int>>;
    using Dicts = TSD<Int, Dict>;

    struct Dedup
    {
        static Port<TSS<Int>> compose(Wiring &w, Port<Sets> d)
        {
            return wire<stdlib::dedup>(w, wire<stdlib::getitem_>(w, d, Int{0}).as<TSS<Int>>()).as<TSS<Int>>();
        }
    };

    template <typename Op>
    struct Adjust
    {
        static Port<TSS<Int>> compose(Wiring &w, Port<Sets> d, Port<TS<Int>> scalar)
        {
            return wire<Op>(w, wire<stdlib::getitem_>(w, d, Int{0}).as<TSS<Int>>(), scalar).template as<TSS<Int>>();
        }
    };

    struct Difference
    {
        static Port<Dict> compose(Wiring &w, Port<Dict> lhs, Port<Dicts> d)
        {
            return wire<stdlib::difference_>(w, lhs, wire<stdlib::getitem_>(w, d, Int{0}).as<Dict>()).as<Dict>();
        }
    };

    std::vector<std::optional<Value>> gap(Value first, Value second)
    {
        return values<Value>(dict_delta<Int, TSS<Int>>({{0, std::move(first)}}), none, dict_delta<Int, TSS<Int>>({}, {0}),
                             none, dict_delta<Int, TSS<Int>>({{0, std::move(second)}}));
    }
}  // namespace source_gap

TEST_CASE("std operators: set operators drop the members of a source that went away")
{
    using namespace source_gap;
    stdlib::register_standard_operators();
    const auto set = [](std::vector<Int> added, std::vector<Int> removed) {
        return set_delta<Int>(std::move(added), std::move(removed));
    };

    // They go when the source goes, and the output stays valid (hgraph#2461).
    // The values are those of released hgraph 0.5.41.
    CHECK_OUTPUT(eval_node<Dedup>(gap(set({1, 2}, {}), set({2, 3}, {}))),
                 values<Value>(set({1, 2}, {}), none, set({}, {1, 2}), none, set({2, 3}, {})));
    CHECK_OUTPUT(eval_node<Dedup>(gap(set({1, 2}, {}), set({}, {}))),
                 values<Value>(set({1, 2}, {}), none, set({}, {1, 2}), none, none));
    CHECK_OUTPUT(eval_node<Adjust<stdlib::add_>>(gap(set({1, 2}, {}), set({2, 3}, {})), values<Int>(9)),
                 values<Value>(set({1, 2, 9}, {}), none, set({}, {1, 2}), none, set({2, 3}, {})));
    // The scalar keeps a member that only the old source had.
    CHECK_OUTPUT(eval_node<Adjust<stdlib::add_>>(gap(set({1, 2}, {}), set({2, 3}, {})), values<Int>(1)),
                 values<Value>(set({1, 2}, {}), none, set({}, {2}), none, set({2, 3}, {})));
    CHECK_OUTPUT(eval_node<Adjust<stdlib::sub_>>(gap(set({1, 2}, {}), set({2, 3}, {})), values<Int>(2)),
                 values<Value>(set({1}, {}), none, set({}, {1}), none, set({3}, {})));
    // A scalar that arrives meanwhile finds an empty set.
    CHECK_OUTPUT(eval_node<Adjust<stdlib::add_>>(gap(set({1, 2}, {}), set({2, 9}, {})), values<Int>(8, none, none, 9)),
                 values<Value>(set({1, 2, 8}, {}), none, set({}, {1, 2}), set({9}, {}), set({2}, {8})));
}

TEST_CASE("std operators: a set that switches source keeps the elements of earlier scalars")
{
    using namespace source_gap;
    stdlib::register_standard_operators();

    struct Switched
    {
        static Port<TSS<Int>> compose(Wiring &w, Port<TS<Bool>> first, Port<TSS<Int>> a, Port<TSS<Int>> b,
                                      Port<TS<Int>> scalar)
        {
            auto source = wire<stdlib::if_then_else>(w, first, a, b).as<TSS<Int>>();
            return wire<stdlib::add_>(w, source, scalar).as<TSS<Int>>();
        }
    };
    CHECK_OUTPUT(eval_node<Switched>(values<Bool>(true, none, false),
                                     values<Value>(set_delta<Int>({1, 2}, {})),
                                     values<Value>(set_delta<Int>({2, 3}, {})), values<Int>(8, 9)),
                 values<Value>(set_delta<Int>({1, 2, 8}, {}), set_delta<Int>({9}, {}), set_delta<Int>({3}, {1})));
}

TEST_CASE("std operators: a dictionary difference gives back the keys only the old source had")
{
    using namespace source_gap;
    stdlib::register_standard_operators();

    // The value at key 4 moves while the right-hand side has no source.
    CHECK_OUTPUT(eval_node<Difference>(
                     values<Value>(dict_delta<Int, TS<Int>>({{1, 10}, {2, 20}, {3, 30}, {4, 40}}), none, none,
                                   dict_delta<Int, TS<Int>>({{4, 41}})),
                     values<Value>(dict_delta<Int, Dict>({{0, dict_delta<Int, TS<Int>>({{1, 0}, {2, 0}})}}), none,
                                   dict_delta<Int, Dict>({}, {0}), none,
                                   dict_delta<Int, Dict>({{0, dict_delta<Int, TS<Int>>({{2, 0}, {3, 0}})}}))),
                 values<Value>(dict_delta<Int, TS<Int>>({{3, 30}, {4, 40}}), none,
                               dict_delta<Int, TS<Int>>({{1, 10}, {2, 20}}), dict_delta<Int, TS<Int>>({{4, 41}}),
                               dict_delta<Int, TS<Int>>({}, {2, 3})));
}

namespace window_minimum
{
    using namespace hgraph;
    using namespace hgraph::testing;

    template <typename Period, bool Zero>
    struct WindowSizes
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> ts)
        {
            Period period{};
            if constexpr (std::is_same_v<Period, Int>) { period = 3; }
            else { period = 3 * MIN_TD; }
            const auto window = [&] {
                if constexpr (Zero) { return wire<stdlib::window>(w, ts, period, Period{}); }
                else { return wire<stdlib::window>(w, ts, period); }
            }();
            auto buffer = wire<stdlib::getattr_>(w, window, Str{"buffer"});
            return wire<stdlib::len_>(w, buffer).template as<TS<Int>>();
        }
    };
}  // namespace window_minimum

TEST_CASE("std operators: window waits for the full period only when no minimum is given")
{
    using namespace window_minimum;
    stdlib::register_standard_operators();
    // The results of released hgraph 0.5.41 (hgraph#2494).
    const auto ts = values<Int>(1, 2, 3, 4, 5);
    CHECK_OUTPUT((eval_node<WindowSizes<Int, true>>(ts)), values<Int>(1, 2, 3, 3, 3));
    CHECK_OUTPUT((eval_node<WindowSizes<Int, false>>(ts)), values<Int>(none, none, 3, 3, 3));
    CHECK_OUTPUT((eval_node<WindowSizes<TimeDelta, true>>(ts)), values<Int>(1, 2, 3, 4, 4));
    CHECK_OUTPUT((eval_node<WindowSizes<TimeDelta, false>>(ts)), values<Int>(none, none, none, 4, 4));
}

namespace divmod_policy
{
    using namespace hgraph;

    template <typename T, stdlib::DivideByZero Policy>
    struct Quotient
    {
        static Port<TS<T>> compose(Wiring &w, Port<TS<T>> lhs, Port<TS<T>> rhs)
        {
            auto parts = wire<stdlib::divmod_>(w, lhs, rhs, arg<"divide_by_zero">(Policy));
            return tsl_element(parts.template as<TSL<TS<T>, 2>>(), 0);
        }
    };
}  // namespace divmod_policy

TEST_CASE("std operators: divmod_ takes a divide_by_zero policy")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    using divmod_policy::Quotient;
    using stdlib::DivideByZero;
    stdlib::register_standard_operators();
    // As released hgraph 0.5.41 (hgraph#2494).
    const auto ints  = [] { return std::pair{values<Int>(1, 7), values<Int>(0, 2)}; }();
    const auto reals = [] { return std::pair{values<Float>(1.0, 7.0), values<Float>(0.0, 2.0)}; }();
    CHECK_OUTPUT((eval_node<Quotient<Int, DivideByZero::NoTick>>(ints.first, ints.second)), values<Int>(none, 3));
    CHECK_THROWS((eval_node<Quotient<Int, DivideByZero::Error>>(ints.first, ints.second)));
    CHECK_THROWS((eval_node<Quotient<Int, DivideByZero::Zero>>(ints.first, ints.second)));
    CHECK_OUTPUT((eval_node<Quotient<Float, DivideByZero::NoTick>>(reals.first, reals.second)),
                 values<Float>(none, 3.0));
    CHECK_OUTPUT((eval_node<Quotient<Float, DivideByZero::Zero>>(reals.first, reals.second)),
                 values<Float>(none, 3.0));
    CHECK_THROWS((eval_node<Quotient<Float, DivideByZero::Error>>(reals.first, reals.second)));
}

TEST_CASE("std operators: combine to a duration raises when the duration does not fit")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    struct Days
    {
        static Port<TS<TimeDelta>> compose(Wiring &w, Port<TS<Int>> days, Port<TS<Int>> seconds)
        {
            const auto zero = wire<stdlib::const_, TS<Int>>(w, Int{0});
            return wire<stdlib::combine, TS<TimeDelta>>(
                w, arg<"weeks">(zero), arg<"days">(days), arg<"hours">(zero), arg<"minutes">(zero),
                arg<"seconds">(seconds), arg<"milliseconds">(zero), arg<"microseconds">(zero));
        }
    };
    CHECK_OUTPUT(eval_node<Days>(values<Int>(1, -1), values<Int>(1, 1)),
                 values<TimeDelta>(std::chrono::seconds{86'401}, std::chrono::seconds{-86'399}));
    CHECK_OUTPUT(eval_node<Days>(values<Int>(106'751'991), values<Int>(0)),
                 values<TimeDelta>(std::chrono::days{106'751'991}));
    CHECK_THROWS(eval_node<Days>(values<Int>(200'000'000), values<Int>(0)));
    CHECK_THROWS(eval_node<Days>(values<Int>(-200'000'000), values<Int>(0)));
    CHECK_THROWS(eval_node<Days>(values<Int>(106'751'991), values<Int>(86'400)));
}

TEST_CASE("std operators: str_ of a one-element list has Python's trailing comma")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    struct One
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> ts)
        {
            return wire<stdlib::str_, TS<Str>>(w, stdlib::to_tsl<TSL<TS<Int>, 1>>(w, ts));
        }
    };
    struct Two
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> ts)
        {
            return wire<stdlib::str_, TS<Str>>(w, stdlib::to_tsl<TSL<TS<Int>, 2>>(w, ts, ts));
        }
    };
    CHECK_OUTPUT(eval_node<One>(values<Int>(3)), values<Str>(Str{"(3,)"}));
    CHECK_OUTPUT(eval_node<Two>(values<Int>(3)), values<Str>(Str{"(3, 3)"}));
}

TEST_CASE("std operators: an integer argument takes no float and no integer outside its range")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    const auto ts = values<Int>(1, 2, 3, 4, 5);
    CHECK_OUTPUT(eval_node<stdlib::step>(ts, Int{2}), values<Int>(1, none, 3, none, 5));
    CHECK_OUTPUT(eval_node<stdlib::step>(ts, std::int8_t{2}), values<Int>(1, none, 3, none, 5));
    // The type decides, not the value (hgraph#2442).
    for (const Float given : {2.9, -2.9, 2.0, -0.0, 1e300, std::numeric_limits<Float>::infinity(),
                              -std::numeric_limits<Float>::infinity(), std::numeric_limits<Float>::quiet_NaN()})
    {
        CAPTURE(given);
        CHECK_THROWS(eval_node<stdlib::step>(ts, given));
    }
    CHECK_THROWS(eval_node<stdlib::step>(ts, std::numeric_limits<std::uint64_t>::max()));
}

namespace declared_list
{
    using namespace hgraph;
    using namespace hgraph::testing;

    using Named   = TSB<"tests.declared_list::Named", Field<"x", TS<Int>>>;
    using Unnamed = UnNamedTSB<Field<"x", TS<Int>>>;

    template <typename S>
    struct MakeBundle
    {
        static void eval(In<"ts", TS<Int>> ts, Out<S> out)
        {
            const auto set = [&](auto &&self, const TSOutputView &output) -> void {
                const auto *shape = output.schema();
                const auto  size = shape->kind == TSTypeKind::TSL ? shape->fixed_size() : shape->field_count();
                for (std::size_t index = 0; index < size; ++index)
                {
                    auto        field  = output.indexed_child_at(index);
                    const auto *schema = field.schema();
                    if (schema->kind == TSTypeKind::TSB || schema->kind == TSTypeKind::TSL)
                    {
                        self(self, field);
                        continue;
                    }
                    Value value = schema->value_schema == scalar_descriptor<Float>::value_meta()
                                      ? Value{static_cast<Float>(ts.value())}
                                      : Value{ts.value()};
                    static_cast<void>(
                        field.begin_mutation(out.evaluation_time()).move_value_from(std::move(value)));
                }
            };
            set(set, out.base());
        }
    };

    /** Two lists that declare ``Declared``, of one ``Left`` and one ``Right``. */
    template <typename Operator, typename Declared = Named, typename Left = Unnamed, typename Right = Named>
    struct ComparedLists
    {
        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Int>> lhs, Port<TS<Int>> rhs)
        {
            const auto *declared = TypeRegistry::instance().tsl(schema_descriptor<Declared>::ts_meta(), 1);
            const auto  list     = [&](WiringPortRef element) {
                return Port<void>{w, WiringPortRef::structural_source(declared, {std::move(element)})};
            };
            return wire<Operator>(w, list(wire<MakeBundle<Left>>(w, lhs).erased()),
                                  list(wire<MakeBundle<Right>>(w, rhs).erased()))
                .template as<TS<Bool>>();
        }
    };

    using OtherName  = TSB<"tests.declared_list::OtherName", Field<"x", TS<Int>>>;
    using OtherField = UnNamedTSB<Field<"y", TS<Int>>>;
    using MoreFields = UnNamedTSB<Field<"x", TS<Int>>, Field<"y", TS<Int>>>;
    using OtherType  = UnNamedTSB<Field<"x", TS<Float>>>;
    using Outer      = UnNamedTSB<Field<"s", Unnamed>>;
    using OtherOuter = UnNamedTSB<Field<"s", OtherField>>;

    /** A list of signals takes any two bundles; ``Left`` and ``Right`` are unequal. */
    template <typename Left, typename Right>
    void check_unrelated()
    {
        using Equal    = ComparedLists<stdlib::eq_, SIGNAL, Left, Right>;
        using Swapped  = ComparedLists<stdlib::eq_, SIGNAL, Right, Left>;
        using NotEqual = ComparedLists<stdlib::ne_, SIGNAL, Left, Right>;
        const auto lhs = values<Int>(1, 2, none), rhs = values<Int>(1, none, 2);
        CHECK_OUTPUT(eval_node<Equal>(lhs, rhs), values<Bool>(false, false, false));
        CHECK_OUTPUT(eval_node<Swapped>(lhs, rhs), values<Bool>(false, false, false));
        CHECK_OUTPUT(eval_node<NotEqual>(lhs, rhs), values<Bool>(true, true, true));
    }
}  // namespace declared_list

TEST_CASE("std operators: eq_ compares the elements of a list as the type the list declares")
{
    using namespace declared_list;
    stdlib::register_standard_operators();
    // hgraph#2549: this was always False.
    CHECK_OUTPUT(eval_node<ComparedLists<stdlib::eq_>>(values<Int>(1, 2, none), values<Int>(1, none, 2)),
                 values<Bool>(true, false, true));
    CHECK_OUTPUT(eval_node<ComparedLists<stdlib::ne_>>(values<Int>(1, 2, none), values<Int>(1, none, 2)),
                 values<Bool>(false, true, false));
}

TEST_CASE("std operators: eq_ finds two unrelated bundles in lists of signals unequal")
{
    using namespace declared_list;
    stdlib::register_standard_operators();
    // hgraph#2634: as released hgraph, and as eq_ over the two bundles themselves.
    SECTION("another field name") { check_unrelated<Unnamed, OtherField>(); }
    SECTION("another number of fields") { check_unrelated<Unnamed, MoreFields>(); }
    SECTION("another field type") { check_unrelated<Unnamed, OtherType>(); }
    SECTION("another bundle name") { check_unrelated<Named, OtherName>(); }
    SECTION("another field name in a nested bundle") { check_unrelated<Outer, OtherOuter>(); }
    SECTION("another bundle name in an inner list") { check_unrelated<TSL<Named, 2>, TSL<OtherName, 2>>(); }
    SECTION("another field name in an inner list") { check_unrelated<TSL<Unnamed, 2>, TSL<OtherField, 2>>(); }
}

TEST_CASE("std operators: eq_ compares bundles of two names as the unnamed bundle that their lists declare")
{
    using namespace declared_list;
    stdlib::register_standard_operators();
    // Neither binds as the other, but both are what the list declares (hgraph#2634).
    using Equal    = ComparedLists<stdlib::eq_, Unnamed, Named, OtherName>;
    using NotEqual = ComparedLists<stdlib::ne_, Unnamed, Named, OtherName>;
    using InField =
        ComparedLists<stdlib::eq_, Outer, UnNamedTSB<Field<"s", Named>>, UnNamedTSB<Field<"s", OtherName>>>;
    const auto lhs = values<Int>(1, 2, none), rhs = values<Int>(1, none, 2);
    CHECK_OUTPUT(eval_node<Equal>(lhs, rhs), values<Bool>(true, false, true));
    CHECK_OUTPUT(eval_node<NotEqual>(lhs, rhs), values<Bool>(false, true, false));
    CHECK_OUTPUT(eval_node<InField>(lhs, rhs), values<Bool>(true, false, true));
}
