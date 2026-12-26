// End-to-end public-wiring and runtime tests for storage-category transparency
// on TSS elements and TSD keys (hgraph#2074).

#include "current_delta_checks.h"

#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/static_node.h>
#include <hgraph/types/time_series/ts_data/checkpoint.h>
#include <hgraph/types/time_series/ts_delta.h>
#include <hgraph/types/time_series/ts_input.h>
#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/time_series/ts_output.h>
#include <hgraph/types/value/value_builder.h>

#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <fmt/format.h>

#include <algorithm>
#include <array>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace
{
    using namespace hgraph;
    using testing::none;
    using testing::values;

    using KeyBundle       = Bundle<"KeyStorageBundle", Field<"id", Int>, Field<"tag", Str>>;
    using OwnedKeyBundle  = Owned<KeyBundle>;
    using SharedKeyBundle = Shared<KeyBundle>;

    [[nodiscard]] Value make_key_bundle(Int id, const std::string &tag)
    {
        const auto binding = ValuePlanFactory::instance().type_for(scalar_descriptor<KeyBundle>::value_meta());
        BundleBuilder builder{binding};
        const Value id_val{id};
        const Value tag_val{Str{tag}};
        builder.set(0, id_val.view());
        builder.set(1, tag_val.view());
        return builder.build();
    }

    template <typename TKeySchema>
    [[nodiscard]] Value make_key_value(Int id)
    {
        const auto binding = ValuePlanFactory::instance().type_for(scalar_descriptor<TKeySchema>::value_meta());
        if constexpr (std::is_same_v<TKeySchema, Int>) { return Value{id}; }
        else if constexpr (std::is_same_v<TKeySchema, Owned<Int>>)
        {
            const Value plain{id};
            return Value{binding, plain.view()};
        }
        else if constexpr (std::is_same_v<TKeySchema, KeyBundle>)
        {
            return make_key_bundle(id, fmt::format("k{}", id));
        }
        else
        {
            const Value plain = make_key_bundle(id, fmt::format("k{}", id));
            return Value{binding, plain.view()};
        }
    }

    [[nodiscard]] Int extract_key_id(const ValueView &key, const ValueTypeMetaData *expected_schema)
    {
        if (key.schema() != expected_schema)
        {
            throw std::logic_error(fmt::format("expected key schema '{}' but got '{}'",
                                               expected_schema != nullptr ? expected_schema->name() : "<null>",
                                               key.schema() != nullptr ? key.schema()->name() : "<null>"));
        }
        const ValueView concrete = key.concrete();
        if (concrete.schema() == scalar_descriptor<Int>::value_meta()) { return concrete.checked_as<Int>(); }
        if (concrete.schema() == scalar_descriptor<KeyBundle>::value_meta())
        {
            return concrete.as_bundle().at(0).checked_as<Int>();
        }
        throw std::logic_error("unexpected concrete key schema");
    }

    [[nodiscard]] std::string format_ids(std::vector<Int> ids)
    {
        std::sort(ids.begin(), ids.end());
        std::string out = "[";
        for (std::size_t i = 0; i < ids.size(); ++i)
        {
            if (i > 0) { out += ","; }
            out += std::to_string(ids[i]);
        }
        out += "]";
        return out;
    }

    [[nodiscard]] std::string format_pairs(std::vector<std::pair<Int, Int>> pairs)
    {
        std::sort(pairs.begin(), pairs.end());
        std::string out = "[";
        for (std::size_t i = 0; i < pairs.size(); ++i)
        {
            if (i > 0) { out += ","; }
            out += fmt::format("{}:{}", pairs[i].first, pairs[i].second);
        }
        out += "]";
        return out;
    }

    // -------------------------------------------------------------------------
    // Generic TSS producer / consumer / delta-replay nodes
    // -------------------------------------------------------------------------

    template <typename TKeySchema>
    struct EmitSetByStep
    {
        static void eval(In<"step", TS<Int>> step, Out<TSS<TKeySchema>> out)
        {
            auto mut = out.begin_mutation(out.evaluation_time());
            switch (step.value())
            {
                case 1:
                    static_cast<void>(mut.add(make_key_value<TKeySchema>(10).view()));
                    static_cast<void>(mut.add(make_key_value<TKeySchema>(20).view()));
                    break;
                case 2:
                    static_cast<void>(mut.add(make_key_value<TKeySchema>(30).view()));
                    static_cast<void>(mut.remove(make_key_value<TKeySchema>(10).view()));
                    break;
                case 3:
                    static_cast<void>(mut.remove(make_key_value<TKeySchema>(20).view()));
                    static_cast<void>(mut.add(make_key_value<TKeySchema>(40).view()));
                    break;
                case 4:
                    mut.clear();
                    break;
                default:
                    break;
            }
        }
    };

    // Typed TSS<Int> consumer reproducing the PR #2140 r23 Owned<Int> read path.
    struct TypedObservePlainIntSet
    {
        static void eval(In<"s", TSS<Int>> s, Out<TS<Str>> out)
        {
            const auto *int_schema = scalar_descriptor<Int>::value_meta();
            REQUIRE(s.data_view().layout().key_binding.schema() == int_schema);

            const auto vals = s.values();
            const auto add  = s.added();
            const auto rem  = s.removed();

            const bool has10 = s.contains(Int{10});
            const bool has20 = s.contains(Int{20});
            const bool has30 = s.contains(Int{30});
            const bool has99 = s.contains(Int{99});
            REQUIRE_FALSE(has99);

            // Exercise aggregate value(), delta_value(), and capture_delta() on the adapted TSS.
            const ValueView val_view = s.value();
            REQUIRE(val_view.valid());
            REQUIRE(val_view.as_set().size() == vals.size());
            for (Int v : vals)
            {
                const Value kv{v};
                REQUIRE(val_view.as_set().contains(kv.view()));
            }
            const Value captured = capture_delta(s.base());
            REQUIRE(captured.has_value());

            out.set(Str{fmt::format("v={} a={} r={} c={}{}{}",
                                    format_ids(vals), format_ids(add), format_ids(rem),
                                    has10 ? 1 : 0, has20 ? 1 : 0, has30 ? 1 : 0)});
        }
    };

    template <typename TConsumerKey>
    struct ErasedObserveSet
    {
        static void eval(In<"s", TSS<TConsumerKey>> s, Out<TS<Str>> out)
        {
            const auto *expected = scalar_descriptor<TConsumerKey>::value_meta();
            REQUIRE(s.data_view().layout().key_binding.schema() == expected);

            std::vector<Int> vals;
            for (const ValueView v : s.TSSInputView::values()) { vals.push_back(extract_key_id(v, expected)); }
            std::vector<Int> add;
            for (const ValueView v : s.TSSInputView::added()) { add.push_back(extract_key_id(v, expected)); }
            std::vector<Int> rem;
            for (const ValueView v : s.TSSInputView::removed()) { rem.push_back(extract_key_id(v, expected)); }

            const Value k10 = make_key_value<TConsumerKey>(10);
            const Value k20 = make_key_value<TConsumerKey>(20);
            const Value k30 = make_key_value<TConsumerKey>(30);
            const Value k99 = make_key_value<TConsumerKey>(99);
            const bool has10 = s.TSSInputView::contains(k10.view());
            const bool has20 = s.TSSInputView::contains(k20.view());
            const bool has30 = s.TSSInputView::contains(k30.view());
            REQUIRE_FALSE(s.TSSInputView::contains(k99.view()));

            // Aggregate Value materialization & delta capture must preserve consumer key schema.
            const Value materialized{s.value()};
            REQUIRE(materialized.has_value());
            const auto mat_view = materialized.view();
            const auto mat_set  = mat_view.as_set();
            REQUIRE(mat_set.size() == vals.size());
            for (const auto elem : mat_set.values())
            {
                REQUIRE(elem.schema() == expected);
            }

            const ValueView delta_view = s.delta_value();
            REQUIRE(delta_view.valid());
            const Value captured = capture_delta(s.base());
            REQUIRE(captured.has_value());
            REQUIRE(captured.view().as_bundle().at(0).as_set().size() == add.size());
            REQUIRE(captured.view().as_bundle().at(1).as_set().size() == rem.size());

            out.set(Str{fmt::format("v={} a={} r={} c={}{}{}",
                                    format_ids(vals), format_ids(add), format_ids(rem),
                                    has10 ? 1 : 0, has20 ? 1 : 0, has30 ? 1 : 0)});
        }
    };

    template <typename TInKey, typename TOutKey>
    struct ReplaySetDelta
    {
        static void eval(In<"s", TSS<TInKey>> s, Out<TSS<TOutKey>> out)
        {
            const Value delta = capture_delta(s.base());
            apply_delta(out.base(), delta.view());
        }
    };

    template <typename TProducerKey, typename TConsumerKey>
    struct CrossSetGraph
    {
        static auto compose(Wiring &w, Port<TS<Int>> step) -> Port<TS<Str>>
        {
            auto produced = wire<EmitSetByStep<TProducerKey>>(w, step);
            return wire<ErasedObserveSet<TConsumerKey>>(w, produced);
        }
    };

    struct OwnedIntToTypedPlainSetGraph
    {
        static auto compose(Wiring &w, Port<TS<Int>> step) -> Port<TS<Str>>
        {
            auto produced = wire<EmitSetByStep<Owned<Int>>>(w, step);
            return wire<TypedObservePlainIntSet>(w, produced);
        }
    };

    template <typename TProducerKey, typename TBridgeKey, typename TReplayOutKey, typename TObserveKey>
    struct SetDeltaReplayGraph
    {
        static auto compose(Wiring &w, Port<TS<Int>> step) -> Port<TS<Str>>
        {
            auto produced = wire<EmitSetByStep<TProducerKey>>(w, step);
            auto replayed = wire<ReplaySetDelta<TBridgeKey, TReplayOutKey>>(w, produced);
            return wire<ErasedObserveSet<TObserveKey>>(w, replayed);
        }
    };

    // -------------------------------------------------------------------------
    // Generic TSD producer / consumer / delta-replay / key_set / make_key_active nodes
    // -------------------------------------------------------------------------

    template <typename TKeySchema>
    struct EmitDictByStep
    {
        static void eval(In<"step", TS<Int>> step, Out<TSD<TKeySchema, TS<Int>>> out)
        {
            auto mut = out.begin_mutation(out.evaluation_time());
            const auto write_entry = [&](Int key_id, Int val) {
                const Value k = make_key_value<TKeySchema>(key_id);
                const Value v{val};
                auto child = mut.at(k.view());
                static_cast<void>(child.begin_mutation(out.evaluation_time()).copy_value_from(v.view()));
            };
            const auto erase_entry = [&](Int key_id) {
                const Value k = make_key_value<TKeySchema>(key_id);
                static_cast<void>(mut.erase(k.view()));
            };

            switch (step.value())
            {
                case 1:
                    write_entry(1, 100);
                    write_entry(2, 200);
                    break;
                case 2:
                    write_entry(2, 205);
                    write_entry(3, 300);
                    break;
                case 3:
                    erase_entry(1);
                    write_entry(3, 310);
                    break;
                case 4:
                    mut.clear();
                    break;
                default:
                    break;
            }
        }
    };

    struct TypedObservePlainIntDict
    {
        static void eval(In<"d", TSD<Int, TS<Int>>> d, Out<TS<Str>> out)
        {
            const auto *int_schema = scalar_descriptor<Int>::value_meta();
            REQUIRE(d.data_view().layout().key_binding.schema() == int_schema);

            std::vector<std::pair<Int, Int>> items;
            for (const auto &[k, v] : d.items())
            {
                const Int kid = extract_key_id(k, int_schema);
                REQUIRE(d.contains(kid));
                REQUIRE(d[kid].value() == v.value());
                items.emplace_back(kid, v.value());
            }
            std::vector<std::pair<Int, Int>> modified;
            for (const auto &[k, v] : d.modified_items())
            {
                modified.emplace_back(extract_key_id(k, int_schema), v.value());
            }
            std::vector<std::pair<Int, Int>> removed;
            for (const auto &[k, v] : d.removed_items())
            {
                removed.emplace_back(extract_key_id(k, int_schema), v.value());
            }
            std::vector<Int> ks;
            const auto key_set = d.data_view().key_set();
            for (const auto k : key_set.values()) { ks.push_back(extract_key_id(k, int_schema)); }

            const Value mat{d.value()};
            REQUIRE(mat.has_value());
            REQUIRE(mat.view().as_map().size() == items.size());
            const Value captured = capture_delta(d.base());
            REQUIRE(captured.has_value());

            out.set(Str{fmt::format("i={} m={} r={} ks={}",
                                    format_pairs(items), format_pairs(modified),
                                    format_pairs(removed), format_ids(ks))});
        }
    };

    template <typename TConsumerKey>
    struct ErasedObserveDict
    {
        static void eval(In<"d", TSD<TConsumerKey, TS<Int>>> d, Out<TS<Str>> out)
        {
            const auto *expected = scalar_descriptor<TConsumerKey>::value_meta();
            REQUIRE(d.data_view().layout().key_binding.schema() == expected);

            std::vector<std::pair<Int, Int>> items;
            for (const auto &[k, v] : d.TSDInputView::items())
            {
                const Int kid = extract_key_id(k, expected);
                const Value lookup = make_key_value<TConsumerKey>(kid);
                REQUIRE(d.TSDInputView::contains(lookup.view()));
                REQUIRE(d.TSDInputView::find_slot(lookup.view()) != TS_DATA_NO_CHILD_ID);
                const Int val = v.value().template checked_as<Int>();
                REQUIRE(d.TSDInputView::at(lookup.view()).value().template checked_as<Int>() == val);
                items.emplace_back(kid, val);
            }
            std::vector<std::pair<Int, Int>> modified;
            for (const auto &[k, v] : d.TSDInputView::modified_items())
            {
                modified.emplace_back(extract_key_id(k, expected), v.value().template checked_as<Int>());
            }
            std::vector<std::pair<Int, Int>> removed;
            for (const auto &[k, v] : d.TSDInputView::removed_items())
            {
                const Int val = v.valid() ? v.value().template checked_as<Int>() : Int{-1};
                removed.emplace_back(extract_key_id(k, expected), val);
            }
            const auto key_set = d.data_view().key_set();
            std::vector<Int> ks;
            for (const auto k : key_set.values()) { ks.push_back(extract_key_id(k, expected)); }
            std::vector<Int> ks_add;
            for (const auto k : key_set.added()) { ks_add.push_back(extract_key_id(k, expected)); }
            std::vector<Int> ks_rem;
            for (const auto k : key_set.removed()) { ks_rem.push_back(extract_key_id(k, expected)); }

            // Materialize aggregate value & delta, checking key schema preservation.
            const Value mat{d.value()};
            REQUIRE(mat.has_value());
            const auto mat_view = mat.view();
            const auto mat_map  = mat_view.as_map();
            REQUIRE(mat_map.size() == items.size());
            for (const auto k : mat_map.keys()) { REQUIRE(k.schema() == expected); }

            const Value captured = capture_delta(d.base());
            REQUIRE(captured.has_value());
            REQUIRE(captured.view().as_bundle().at(0).as_set().size() == removed.size());
            REQUIRE(captured.view().as_bundle().at(1).as_map().size() == modified.size());

            out.set(Str{fmt::format("i={} m={} r={} ks={} ka={} kr={}",
                                    format_pairs(items), format_pairs(modified), format_pairs(removed),
                                    format_ids(ks), format_ids(ks_add), format_ids(ks_rem))});
        }
    };

    template <typename TInKey, typename TOutKey>
    struct ReplayDictDelta
    {
        static void eval(In<"d", TSD<TInKey, TS<Int>>> d, Out<TSD<TOutKey, TS<Int>>> out)
        {
            const Value delta = capture_delta(d.base());
            apply_delta(out.base(), delta.view());
        }
    };

    template <typename TProducerKey, typename TConsumerKey>
    struct CrossDictGraph
    {
        static auto compose(Wiring &w, Port<TS<Int>> step) -> Port<TS<Str>>
        {
            auto produced = wire<EmitDictByStep<TProducerKey>>(w, step);
            return wire<ErasedObserveDict<TConsumerKey>>(w, produced);
        }
    };

    struct OwnedIntToTypedPlainDictGraph
    {
        static auto compose(Wiring &w, Port<TS<Int>> step) -> Port<TS<Str>>
        {
            auto produced = wire<EmitDictByStep<Owned<Int>>>(w, step);
            return wire<TypedObservePlainIntDict>(w, produced);
        }
    };

    template <typename TProducerKey, typename TBridgeKey, typename TReplayOutKey, typename TObserveKey>
    struct DictDeltaReplayGraph
    {
        static auto compose(Wiring &w, Port<TS<Int>> step) -> Port<TS<Str>>
        {
            auto produced = wire<EmitDictByStep<TProducerKey>>(w, step);
            auto replayed = wire<ReplayDictDelta<TBridgeKey, TReplayOutKey>>(w, produced);
            return wire<ErasedObserveDict<TObserveKey>>(w, replayed);
        }
    };

    // Passive keyed wake-up via make_key_active across storage categories.
    template <typename TConsumerKey>
    struct WatchSingleKeyNode
    {
        static void start(In<"d", TSD<TConsumerKey, TS<Int>>, InputActivity::Passive, InputValidity::Unchecked> d)
        {
            const Value watched = make_key_value<TConsumerKey>(2);
            d.base().make_key_active(watched.view());
        }

        static void eval(In<"d", TSD<TConsumerKey, TS<Int>>, InputActivity::Passive, InputValidity::Unchecked> d,
                         Out<TS<Int>> out)
        {
            const Value watched = make_key_value<TConsumerKey>(2);
            if (d.TSDInputView::contains(watched.view()))
            {
                out.set(d.TSDInputView::at(watched.view()).value().template checked_as<Int>());
            }
            else
            {
                out.set(Int{-1});
            }
        }
    };

    template <typename TProducerKey, typename TConsumerKey>
    struct MakeKeyActiveGraph
    {
        static auto compose(Wiring &w, Port<TS<Int>> step) -> Port<TS<Int>>
        {
            auto produced = wire<EmitDictByStep<TProducerKey>>(w, step);
            return wire<WatchSingleKeyNode<TConsumerKey>>(w, produced);
        }
    };

    // -------------------------------------------------------------------------
    // Interior REF routes (from-REF interior and to-REF) + TSDProxy key_set
    // -------------------------------------------------------------------------

    template <typename TKeySchema>
    struct EmitRefDictByStep
    {
        static void eval(In<"step", TS<Int>> step,
                         In<"a", TS<Int>, InputActivity::Passive, InputValidity::Unchecked> a,
                         In<"b", TS<Int>, InputActivity::Passive, InputValidity::Unchecked> b,
                         Out<TSD<TKeySchema, REF<TS<Int>>>> out)
        {
            auto mut = out.begin_mutation(out.evaluation_time());
            const auto set_ref = [&](Int key_id, const TimeSeriesReference &ref) {
                const Value k = make_key_value<TKeySchema>(key_id);
                const Value v{ref};
                auto child = mut.at(k.view());
                static_cast<void>(child.begin_mutation(out.evaluation_time()).copy_value_from(v.view()));
            };
            const auto erase_ref = [&](Int key_id) {
                const Value k = make_key_value<TKeySchema>(key_id);
                static_cast<void>(mut.erase(k.view()));
            };

            switch (step.value())
            {
                case 1:
                    set_ref(1, a.reference());
                    set_ref(2, b.reference());
                    break;
                case 2:
                    // Retarget key 1 from a -> b
                    set_ref(1, b.reference());
                    break;
                case 3:
                    erase_ref(2);
                    break;
                default:
                    break;
            }
        }
    };

    template <typename TProducerKey, typename TConsumerKey>
    struct FromRefInteriorDictGraph
    {
        static auto compose(Wiring &w, Port<TS<Int>> step, Port<TS<Int>> a, Port<TS<Int>> b) -> Port<TS<Str>>
        {
            auto ref_dict = wire<EmitRefDictByStep<TProducerKey>>(w, step, a, b);
            return wire<ErasedObserveDict<TConsumerKey>>(w, ref_dict);
        }
    };

    // To-REF route: TSD<TProducerKey, TS<Int>> -> TSD<TRefKey, REF<TS<Int>>> -> TSD<TFinalKey, TS<Int>>
    template <typename TRefKey>
    struct ObserveAndForwardRefDict
    {
        static void eval(In<"d", TSD<TRefKey, REF<TS<Int>>>> d,
                         Out<TSD<TRefKey, REF<TS<Int>>>> out)
        {
            const auto *expected = scalar_descriptor<TRefKey>::value_meta();
            const auto key_set   = d.data_view().key_set();
            REQUIRE(d.data_view().layout().key_binding.schema() == expected);
            REQUIRE(key_set.layout().key_binding.schema() == expected);

            // Verify TSDProxy key_set() yields keys in TRefKey schema and lookup matches.
            std::size_t ks_count = 0;
            for (const auto k : key_set.values())
            {
                REQUIRE(k.schema() == expected);
                REQUIRE(d.TSDInputView::contains(k));
                ++ks_count;
            }
            REQUIRE(ks_count == d.size());

            const Value delta = capture_delta(d.base());
            apply_delta(out.base(), delta.view());
        }
    };

    template <typename TProducerKey, typename TRefKey, typename TFinalKey>
    struct ToRefDictRoundTripGraph
    {
        static auto compose(Wiring &w, Port<TS<Int>> step) -> Port<TS<Str>>
        {
            auto produced = wire<EmitDictByStep<TProducerKey>>(w, step);
            auto as_ref   = wire<ObserveAndForwardRefDict<TRefKey>>(w, produced);
            return wire<ErasedObserveDict<TFinalKey>>(w, as_ref);
        }
    };

    // -------------------------------------------------------------------------
    // Outer REF switching across plain and wrapped producers
    // -------------------------------------------------------------------------

    struct SwitchSetRefProducer
    {
        static void eval(In<"pick_wrapped", TS<Bool>> pick,
                         In<"plain", TSS<Int>, InputActivity::Passive, InputValidity::Unchecked> plain,
                         In<"wrapped", TSS<Owned<Int>>, InputActivity::Passive, InputValidity::Unchecked> wrapped,
                         Out<REF<TSS<Owned<Int>>>> out)
        {
            out.set(pick.value() ? wrapped.base().reference() : plain.base().reference());
        }
    };

    struct OuterRefSetSwitchGraph
    {
        static auto compose(Wiring &w, Port<TS<Bool>> pick, Port<TS<Int>> step_plain, Port<TS<Int>> step_wrapped)
            -> Port<TS<Str>>
        {
            auto plain   = wire<EmitSetByStep<Int>>(w, step_plain);
            auto wrapped = wire<EmitSetByStep<Owned<Int>>>(w, step_wrapped);
            auto ref     = wire<SwitchSetRefProducer>(w, pick, plain, wrapped);
            return wire<TypedObservePlainIntSet>(w, ref);
        }
    };

    // -------------------------------------------------------------------------
    // Nested structural container (TSB) with key-layout mismatches
    // -------------------------------------------------------------------------

    using WrappedStructBundle =
        UnNamedTSB<Field<"s", TSS<Owned<Int>>>, Field<"d", TSD<Owned<Int>, TS<Int>>>>;
    using PlainStructBundle =
        UnNamedTSB<Field<"s", TSS<Int>>, Field<"d", TSD<Int, TS<Int>>>>;

    struct EmitWrappedStructBundle
    {
        static void eval(In<"step", TS<Int>> step, Out<WrappedStructBundle> out)
        {
            auto sm = out.template field<"s">().begin_mutation(out.evaluation_time());
            auto dm = out.template field<"d">().begin_mutation(out.evaluation_time());
            const Value k = make_key_value<Owned<Int>>(step.value());
            const Value v{step.value() * 10};
            static_cast<void>(sm.add(k.view()));
            auto child = dm.at(k.view());
            static_cast<void>(child.begin_mutation(out.evaluation_time()).copy_value_from(v.view()));
        }
    };

    struct ObservePlainStructBundle
    {
        static void eval(In<"b", PlainStructBundle> b, Out<TS<Str>> out)
        {
            auto s = b.template field<"s">();
            auto d = b.template field<"d">();
            std::vector<std::pair<Int, Int>> items;
            for (const auto &[k, v] : d.items()) { items.emplace_back(k.checked_as<Int>(), v.value()); }
            out.set(Str{fmt::format("s={} d={}", format_ids(s.values()), format_pairs(items))});
        }
    };

    struct NestedBundleKeyAdaptGraph
    {
        static auto compose(Wiring &w, Port<TS<Int>> step) -> Port<TS<Str>>
        {
            auto b = wire<EmitWrappedStructBundle>(w, step);
            return wire<ObservePlainStructBundle>(w, b);
        }
    };

    // -------------------------------------------------------------------------
    // Unset handle nodes
    // -------------------------------------------------------------------------

    template <typename TIndirectKey>
    struct EmitUnsetSet
    {
        static void eval(In<"trigger", TS<Bool>>, Out<TSS<TIndirectKey>> out)
        {
            const auto binding = ValuePlanFactory::instance().type_for(scalar_descriptor<TIndirectKey>::value_meta());
            const Value unset_key{binding};  // default-constructed indirect handle is unset
            auto mut = out.begin_mutation(out.evaluation_time());
            static_cast<void>(mut.add(unset_key.view()));
        }
    };

    template <typename TPlainKey>
    struct ProbeUnsetLookupInPlainSet
    {
        static void eval(In<"s", TSS<TPlainKey>> s, Out<TS<Str>> out)
        {
            const Value plain_default = make_key_value<TPlainKey>(0);
            // Lookup of plain 0 against wrapped store containing unset handle must be FALSE.
            const bool found_default = s.TSSInputView::contains(plain_default.view());
            bool threw_on_iter = false;
            try
            {
                for (const ValueView v : s.TSSInputView::values()) { static_cast<void>(v); }
            }
            catch (const std::invalid_argument &)
            {
                threw_on_iter = true;
            }
            bool threw_on_value = false;
            try
            {
                const Value v{s.value()};
                static_cast<void>(v);
            }
            catch (const std::invalid_argument &)
            {
                threw_on_value = true;
            }
            out.set(Str{fmt::format("found_default={} threw_iter={} threw_val={}",
                                    found_default ? 1 : 0, threw_on_iter ? 1 : 0, threw_on_value ? 1 : 0)});
        }
    };

    template <typename TIndirectKey, typename TPlainKey>
    struct UnsetWrappedToPlainSetGraph
    {
        static auto compose(Wiring &w, Port<TS<Bool>> trigger) -> Port<TS<Str>>
        {
            auto wrapped = wire<EmitUnsetSet<TIndirectKey>>(w, trigger);
            return wire<ProbeUnsetLookupInPlainSet<TPlainKey>>(w, wrapped);
        }
    };

    template <typename TIndirectKey>
    struct EmitUnsetDict
    {
        static void eval(In<"trigger", TS<Bool>>, Out<TSD<TIndirectKey, TS<Int>>> out)
        {
            const auto binding = ValuePlanFactory::instance().type_for(scalar_descriptor<TIndirectKey>::value_meta());
            const Value unset_key{binding};
            const Value val{Int{77}};
            auto mut = out.begin_mutation(out.evaluation_time());
            auto child = mut.at(unset_key.view());
            static_cast<void>(child.begin_mutation(out.evaluation_time()).copy_value_from(val.view()));
        }
    };

    template <typename TPlainKey>
    struct ProbeUnsetLookupInPlainDict
    {
        static void eval(In<"d", TSD<TPlainKey, TS<Int>>> d, Out<TS<Str>> out)
        {
            const Value plain_default = make_key_value<TPlainKey>(0);
            const bool found_default = d.TSDInputView::contains(plain_default.view());
            const bool slot_none     = d.TSDInputView::find_slot(plain_default.view()) == TS_DATA_NO_CHILD_ID;
            bool threw_on_iter = false;
            try
            {
                for (const auto &[k, v] : d.TSDInputView::items())
                {
                    static_cast<void>(k);
                    static_cast<void>(v);
                }
            }
            catch (const std::invalid_argument &)
            {
                threw_on_iter = true;
            }
            bool threw_on_capture = false;
            try
            {
                const Value c = capture_delta(d.base());
                static_cast<void>(c);
            }
            catch (const std::invalid_argument &)
            {
                threw_on_capture = true;
            }
            out.set(Str{fmt::format("found={} none={} iter={} cap={}",
                                    found_default ? 1 : 0, slot_none ? 1 : 0,
                                    threw_on_iter ? 1 : 0, threw_on_capture ? 1 : 0)});
        }
    };

    template <typename TIndirectKey, typename TPlainKey>
    struct UnsetWrappedToPlainDictGraph
    {
        static auto compose(Wiring &w, Port<TS<Bool>> trigger) -> Port<TS<Str>>
        {
            auto wrapped = wire<EmitUnsetDict<TIndirectKey>>(w, trigger);
            return wire<ProbeUnsetLookupInPlainDict<TPlainKey>>(w, wrapped);
        }
    };

    template <typename TPlainKey>
    struct EmitPlainZeroSet
    {
        static void eval(In<"trigger", TS<Bool>>, Out<TSS<TPlainKey>> out)
        {
            auto mut = out.begin_mutation(out.evaluation_time());
            static_cast<void>(mut.add(make_key_value<TPlainKey>(0).view()));
        }
    };

    template <typename TIndirectKey>
    struct ProbeUnsetLookupAgainstPlainSet
    {
        static void eval(In<"s", TSS<TIndirectKey>> s, Out<TS<Str>> out)
        {
            const auto binding = ValuePlanFactory::instance().type_for(scalar_descriptor<TIndirectKey>::value_meta());
            const Value unset_key{binding};
            const Value zero_key = make_key_value<TIndirectKey>(0);
            const bool found_unset = s.TSSInputView::contains(unset_key.view());
            const bool found_zero  = s.TSSInputView::contains(zero_key.view());
            out.set(Str{fmt::format("unset={} zero={}", found_unset ? 1 : 0, found_zero ? 1 : 0)});
        }
    };

    template <typename TPlainKey, typename TIndirectKey>
    struct PlainZeroToWrappedSetUnsetLookupGraph
    {
        static auto compose(Wiring &w, Port<TS<Bool>> trigger) -> Port<TS<Str>>
        {
            auto plain = wire<EmitPlainZeroSet<TPlainKey>>(w, trigger);
            return wire<ProbeUnsetLookupAgainstPlainSet<TIndirectKey>>(w, plain);
        }
    };

    template <typename TTargetIndirect>
    struct ObserveUnsetIndirectSet
    {
        static void eval(In<"s", TSS<TTargetIndirect>> s, Out<TS<Str>> out)
        {
            const auto binding = ValuePlanFactory::instance().type_for(scalar_descriptor<TTargetIndirect>::value_meta());
            const Value unset_key{binding};
            const bool has_unset = s.TSSInputView::contains(unset_key.view());
            std::size_t unset_seen = 0;
            for (const ValueView v : s.TSSInputView::values())
            {
                REQUIRE(v.schema() == binding.schema());
                if (v.concrete().schema()->is_indirect()) { ++unset_seen; }
            }
            const Value mat{s.value()};
            REQUIRE(mat.has_value());
            REQUIRE(mat.view().as_set().size() == 1);
            out.set(Str{fmt::format("has={} seen={}", has_unset ? 1 : 0, unset_seen)});
        }
    };

    struct OwnedUnsetToSharedSetGraph
    {
        static auto compose(Wiring &w, Port<TS<Bool>> trigger) -> Port<TS<Str>>
        {
            auto owned = wire<EmitUnsetSet<OwnedKeyBundle>>(w, trigger);
            return wire<ObserveUnsetIndirectSet<SharedKeyBundle>>(w, owned);
        }
    };

    struct SharedUnsetToOwnedSetGraph
    {
        static auto compose(Wiring &w, Port<TS<Bool>> trigger) -> Port<TS<Str>>
        {
            auto shared = wire<EmitUnsetSet<SharedKeyBundle>>(w, trigger);
            return wire<ObserveUnsetIndirectSet<OwnedKeyBundle>>(w, shared);
        }
    };
}  // namespace

TEST_CASE("TSS storage-category transparency: Owned<Int> <-> Int public wiring and delta replay",
          "[key_storage_transparency]")
{
    const auto steps = values<Int>(1, 2, 3, 4);
    const auto expected = values<Str>(
        Str{"v=[10,20] a=[10,20] r=[] c=110"},
        Str{"v=[20,30] a=[30] r=[10] c=011"},
        Str{"v=[30,40] a=[40] r=[20] c=001"},
        Str{"v=[] a=[] r=[30,40] c=000"});

    // PR #2140 r23 reproducer: TSS<Owned<Int>> -> typed In<"s", TSS<Int>>
    CHECK_OUTPUT(testing::eval_node<OwnedIntToTypedPlainSetGraph>(steps), expected);

    // Reverse direction: TSS<Int> -> TSS<Owned<Int>>
    CHECK_OUTPUT((testing::eval_node<CrossSetGraph<Int, Owned<Int>>>(steps)), expected);

    // Delta capture & replay in both directions
    CHECK_OUTPUT((testing::eval_node<SetDeltaReplayGraph<Owned<Int>, Int, Owned<Int>, Int>>(steps)), expected);
    CHECK_OUTPUT((testing::eval_node<SetDeltaReplayGraph<Int, Owned<Int>, Int, Owned<Int>>>(steps)), expected);
}

TEST_CASE("TSS storage-category transparency: Owned/Shared/plain bundle keys in all 6 cross-category pairs",
          "[key_storage_transparency]")
{
    const auto steps = values<Int>(1, 2, 3, 4);
    const auto expected = values<Str>(
        Str{"v=[10,20] a=[10,20] r=[] c=110"},
        Str{"v=[20,30] a=[30] r=[10] c=011"},
        Str{"v=[30,40] a=[40] r=[20] c=001"},
        Str{"v=[] a=[] r=[30,40] c=000"});

    CHECK_OUTPUT((testing::eval_node<CrossSetGraph<OwnedKeyBundle, KeyBundle>>(steps)), expected);
    CHECK_OUTPUT((testing::eval_node<CrossSetGraph<KeyBundle, OwnedKeyBundle>>(steps)), expected);
    CHECK_OUTPUT((testing::eval_node<CrossSetGraph<SharedKeyBundle, KeyBundle>>(steps)), expected);
    CHECK_OUTPUT((testing::eval_node<CrossSetGraph<KeyBundle, SharedKeyBundle>>(steps)), expected);
    CHECK_OUTPUT((testing::eval_node<CrossSetGraph<OwnedKeyBundle, SharedKeyBundle>>(steps)), expected);
    CHECK_OUTPUT((testing::eval_node<CrossSetGraph<SharedKeyBundle, OwnedKeyBundle>>(steps)), expected);

    // Delta capture & replay across Owned <-> Shared <-> plain
    CHECK_OUTPUT(
        (testing::eval_node<SetDeltaReplayGraph<OwnedKeyBundle, SharedKeyBundle, KeyBundle, OwnedKeyBundle>>(steps)),
        expected);
}

TEST_CASE("TSD storage-category transparency: Owned<Int> <-> Int and bundle keys in all directions",
          "[key_storage_transparency]")
{
    const auto steps = values<Int>(1, 2, 3, 4);
    const auto expected_typed = values<Str>(
        Str{"i=[1:100,2:200] m=[1:100,2:200] r=[] ks=[1,2]"},
        Str{"i=[1:100,2:205,3:300] m=[2:205,3:300] r=[] ks=[1,2,3]"},
        Str{"i=[2:205,3:310] m=[3:310] r=[1:100] ks=[2,3]"},
        Str{"i=[] m=[] r=[2:205,3:310] ks=[]"});

    const auto expected_erased = values<Str>(
        Str{"i=[1:100,2:200] m=[1:100,2:200] r=[] ks=[1,2] ka=[1,2] kr=[]"},
        Str{"i=[1:100,2:205,3:300] m=[2:205,3:300] r=[] ks=[1,2,3] ka=[3] kr=[]"},
        Str{"i=[2:205,3:310] m=[3:310] r=[1:100] ks=[2,3] ka=[] kr=[1]"},
        Str{"i=[] m=[] r=[2:205,3:310] ks=[] ka=[] kr=[2,3]"});

    // Typed In<"d", TSD<Int, TS<Int>>> reading TSD<Owned<Int>, TS<Int>>
    CHECK_OUTPUT(testing::eval_node<OwnedIntToTypedPlainDictGraph>(steps), expected_typed);

    // Both directions for Int <-> Owned<Int>
    CHECK_OUTPUT((testing::eval_node<CrossDictGraph<Owned<Int>, Int>>(steps)), expected_erased);
    CHECK_OUTPUT((testing::eval_node<CrossDictGraph<Int, Owned<Int>>>(steps)), expected_erased);

    // All 6 cross-category pairs for KeyBundle
    CHECK_OUTPUT((testing::eval_node<CrossDictGraph<OwnedKeyBundle, KeyBundle>>(steps)), expected_erased);
    CHECK_OUTPUT((testing::eval_node<CrossDictGraph<KeyBundle, OwnedKeyBundle>>(steps)), expected_erased);
    CHECK_OUTPUT((testing::eval_node<CrossDictGraph<SharedKeyBundle, KeyBundle>>(steps)), expected_erased);
    CHECK_OUTPUT((testing::eval_node<CrossDictGraph<KeyBundle, SharedKeyBundle>>(steps)), expected_erased);
    CHECK_OUTPUT((testing::eval_node<CrossDictGraph<OwnedKeyBundle, SharedKeyBundle>>(steps)), expected_erased);
    CHECK_OUTPUT((testing::eval_node<CrossDictGraph<SharedKeyBundle, OwnedKeyBundle>>(steps)), expected_erased);

    // Delta capture & replay in both directions
    CHECK_OUTPUT((testing::eval_node<DictDeltaReplayGraph<Owned<Int>, Int, Owned<Int>, Int>>(steps)), expected_erased);
    CHECK_OUTPUT(
        (testing::eval_node<DictDeltaReplayGraph<OwnedKeyBundle, SharedKeyBundle, KeyBundle, OwnedKeyBundle>>(steps)),
        expected_erased);

    // Passive keyed notification via make_key_active across storage categories
    // (TSInputActivityMode::Key wakes on membership add/remove of the watched key).
    const auto expected_active = values<Int>(200, none, none, -1);
    CHECK_OUTPUT((testing::eval_node<MakeKeyActiveGraph<Owned<Int>, Int>>(steps)), expected_active);
    CHECK_OUTPUT((testing::eval_node<MakeKeyActiveGraph<Int, Owned<Int>>>(steps)), expected_active);
    CHECK_OUTPUT((testing::eval_node<MakeKeyActiveGraph<OwnedKeyBundle, SharedKeyBundle>>(steps)), expected_active);
}

TEST_CASE("TSDProxy and interior REF routes preserve key storage-category transparency in both directions",
          "[key_storage_transparency][reference]")
{
    // A removed child stays bound for the removal cycle (TS-11), including
    // the last update of its reference target in that cycle.
    // 1. From-REF interior: TSD<K1, REF<TS<Int>>> -> TSD<K2, TS<Int>>
    {
        const auto steps = values<Int>(1, 2, 3);
        const auto a     = values<Int>(10, none, 11);
        const auto b     = values<Int>(20, 21, 22);
        const auto expected = values<Str>(
            Str{"i=[1:10,2:20] m=[1:10,2:20] r=[] ks=[1,2] ka=[1,2] kr=[]"},
            Str{"i=[1:21,2:21] m=[1:21,2:21] r=[] ks=[1,2] ka=[] kr=[]"},
            Str{"i=[1:22] m=[1:22] r=[2:22] ks=[1] ka=[] kr=[2]"});

        CHECK_OUTPUT((testing::eval_node<FromRefInteriorDictGraph<Owned<Int>, Int>>(steps, a, b)), expected);
        CHECK_OUTPUT((testing::eval_node<FromRefInteriorDictGraph<Int, Owned<Int>>>(steps, a, b)), expected);
        CHECK_OUTPUT((testing::eval_node<FromRefInteriorDictGraph<SharedKeyBundle, KeyBundle>>(steps, a, b)), expected);
        CHECK_OUTPUT((testing::eval_node<FromRefInteriorDictGraph<KeyBundle, SharedKeyBundle>>(steps, a, b)), expected);
        CHECK_OUTPUT((testing::eval_node<FromRefInteriorDictGraph<OwnedKeyBundle, SharedKeyBundle>>(steps, a, b)),
                     expected);
    }

    // 2. To-REF: TSD<K1, TS<Int>> -> TSD<K2, REF<TS<Int>>> -> TSD<K3, TS<Int>>
    {
        const auto steps = values<Int>(1, 2, 3, 4);
        const auto expected = values<Str>(
            Str{"i=[1:100,2:200] m=[1:100,2:200] r=[] ks=[1,2] ka=[1,2] kr=[]"},
            Str{"i=[1:100,2:205,3:300] m=[2:205,3:300] r=[] ks=[1,2,3] ka=[3] kr=[]"},
            Str{"i=[2:205,3:310] m=[3:310] r=[1:100] ks=[2,3] ka=[] kr=[1]"},
            Str{"i=[] m=[] r=[2:205,3:310] ks=[] ka=[] kr=[2,3]"});

        CHECK_OUTPUT((testing::eval_node<ToRefDictRoundTripGraph<Owned<Int>, Int, Int>>(steps)), expected);
        CHECK_OUTPUT((testing::eval_node<ToRefDictRoundTripGraph<Int, Owned<Int>, Int>>(steps)), expected);
        CHECK_OUTPUT((testing::eval_node<ToRefDictRoundTripGraph<SharedKeyBundle, KeyBundle, OwnedKeyBundle>>(steps)),
                     expected);
        CHECK_OUTPUT((testing::eval_node<ToRefDictRoundTripGraph<KeyBundle, SharedKeyBundle, KeyBundle>>(steps)),
                     expected);
    }

    // 3. Outer REF dynamically switching between plain and wrapped producers
    {
        const auto pick         = values<Bool>(false, true);
        const auto step_plain   = values<Int>(1, none);
        const auto step_wrapped = values<Int>(2, none);
        CHECK_OUTPUT(
            testing::eval_node<OuterRefSetSwitchGraph>(pick, step_plain, step_wrapped),
            values<Str>(
                Str{"v=[10,20] a=[10,20] r=[] c=110"},
                Str{"v=[30] a=[30] r=[10,20] c=001"}));
    }

    // 4. Nested structural container (TSB) with key-layout mismatches
    {
        CHECK_OUTPUT(
            testing::eval_node<NestedBundleKeyAdaptGraph>(values<Int>(1, 2)),
            values<Str>(
                Str{"s=[1] d=[1:10]"},
                Str{"s=[1,2] d=[1:10,2:20]"}));
    }
}

TEST_CASE("Unset indirect keys never invent plain default keys and stay safe across wrapped categories",
          "[key_storage_transparency]")
{
    const auto trigger = values<Bool>(true);

    // Wrapped store containing unset handle read by plain consumer:
    // lookup of plain 0 / default KeyBundle returns false; iteration/materialization throws.
    CHECK_OUTPUT((testing::eval_node<UnsetWrappedToPlainSetGraph<Owned<Int>, Int>>(trigger)),
                 values<Str>(Str{"found_default=0 threw_iter=1 threw_val=1"}));
    CHECK_OUTPUT((testing::eval_node<UnsetWrappedToPlainSetGraph<OwnedKeyBundle, KeyBundle>>(trigger)),
                 values<Str>(Str{"found_default=0 threw_iter=1 threw_val=1"}));
    CHECK_OUTPUT((testing::eval_node<UnsetWrappedToPlainSetGraph<SharedKeyBundle, KeyBundle>>(trigger)),
                 values<Str>(Str{"found_default=0 threw_iter=1 threw_val=1"}));

    CHECK_OUTPUT((testing::eval_node<UnsetWrappedToPlainDictGraph<Owned<Int>, Int>>(trigger)),
                 values<Str>(Str{"found=0 none=1 iter=1 cap=1"}));
    CHECK_OUTPUT((testing::eval_node<UnsetWrappedToPlainDictGraph<OwnedKeyBundle, KeyBundle>>(trigger)),
                 values<Str>(Str{"found=0 none=1 iter=1 cap=1"}));
    CHECK_OUTPUT((testing::eval_node<UnsetWrappedToPlainDictGraph<SharedKeyBundle, KeyBundle>>(trigger)),
                 values<Str>(Str{"found=0 none=1 iter=1 cap=1"}));

    // Plain store containing 0 / default KeyBundle queried with unset indirect key:
    // unset lookup returns false; populated 0 lookup returns true.
    CHECK_OUTPUT((testing::eval_node<PlainZeroToWrappedSetUnsetLookupGraph<Int, Owned<Int>>>(trigger)),
                 values<Str>(Str{"unset=0 zero=1"}));
    CHECK_OUTPUT((testing::eval_node<PlainZeroToWrappedSetUnsetLookupGraph<KeyBundle, OwnedKeyBundle>>(trigger)),
                 values<Str>(Str{"unset=0 zero=1"}));
    CHECK_OUTPUT((testing::eval_node<PlainZeroToWrappedSetUnsetLookupGraph<KeyBundle, SharedKeyBundle>>(trigger)),
                 values<Str>(Str{"unset=0 zero=1"}));

    // Cross-wrapped indirect <-> indirect preserves unset handle cleanly.
    CHECK_OUTPUT(testing::eval_node<OwnedUnsetToSharedSetGraph>(trigger), values<Str>(Str{"has=1 seen=1"}));
    CHECK_OUTPUT(testing::eval_node<SharedUnsetToOwnedSetGraph>(trigger), values<Str>(Str{"has=1 seen=1"}));

    // Direct insertion of an unset indirect key into a plain TSS / TSD rejects cleanly.
    {
        TSOutput plain_set{schema_descriptor<TSS<Int>>::ts_meta()};
        TSOutput plain_dict{schema_descriptor<TSD<Int, TS<Int>>>::ts_meta()};
        const auto owned_int_binding =
            ValuePlanFactory::instance().type_for(scalar_descriptor<Owned<Int>>::value_meta());
        const Value unset_owned{owned_int_binding};
        const DateTime t1{std::chrono::microseconds{1}};

        auto plain_set_view  = plain_set.view(t1);
        auto plain_dict_view = plain_dict.view(t1);
        CHECK_THROWS_AS(static_cast<void>(plain_set_view.as_set().begin_mutation(t1).add(unset_owned.view())),
                        std::invalid_argument);
        CHECK_THROWS_AS(static_cast<void>(plain_dict_view.as_dict().begin_mutation(t1).at(unset_owned.view())),
                        std::invalid_argument);
    }
}

TEST_CASE("Unrelated keys are rejected and with_typed_view never aliases raw bytes across storage categories",
          "[key_storage_transparency]")
{
    auto &registry = TypeRegistry::instance();
    const auto *int_meta = registry.value_type("int");
    const auto *str_meta = registry.value_type("str");
    REQUIRE(int_meta != nullptr);
    REQUIRE(str_meta != nullptr);

    const auto *tss_int        = registry.tss(int_meta);
    const auto *tss_owned_str  = registry.tss(registry.owned(str_meta));
    const auto *tsd_int        = registry.tsd(int_meta, registry.ts(int_meta));
    const auto *tsd_owned_str  = registry.tsd(registry.owned(str_meta), registry.ts(int_meta));

    TSOutput out_tss_str{tss_owned_str};
    CHECK_FALSE(TSOutput::binding_compatible(tss_owned_str, *tss_int));
    CHECK_THROWS_AS(out_tss_str.binding_for(out_tss_str.view(), *tss_int), std::invalid_argument);

    TSOutput out_tsd_str{tsd_owned_str};
    CHECK_FALSE(TSOutput::binding_compatible(tsd_owned_str, *tsd_int));
    CHECK_THROWS_AS(out_tsd_str.binding_for(out_tsd_str.view(), *tsd_int), std::invalid_argument);

    // Compile-time static wiring rejects unrelated wrapped keys.
    static_assert(!graph_wiring_detail::statically_accepts_output_v<TSS<Int>, TSS<Owned<Str>>>);
    static_assert(!graph_wiring_detail::statically_accepts_output_v<TSD<Int, TS<Int>>, TSD<Owned<Str>, TS<Int>>>);

    // Runtime erased wiring rejects unrelated wrapped keys.
    CHECK_THROWS_AS(
        ([&] {
            Wiring w;
            struct EmitStrSet
            {
                static void eval(Out<TSS<Owned<Str>>>) {}
            };
            auto produced = wire<EmitStrSet>(w);
            static_cast<void>(wire<TypedObservePlainIntSet>(w, Port<void>{w, produced.erased()}));
        }()),
        std::logic_error);
    CHECK_THROWS_AS(
        ([&] {
            Wiring w;
            struct EmitStrDict
            {
                static void eval(Out<TSD<Owned<Str>, TS<Int>>>) {}
            };
            auto produced = wire<EmitStrDict>(w);
            static_cast<void>(wire<TypedObservePlainIntDict>(w, Port<void>{w, produced.erased()}));
        }()),
        std::logic_error);

    // Erased lookup with unrelated key type returns false / TS_DATA_NO_CHILD_ID.
    {
        const DateTime t1{std::chrono::microseconds{1}};
        TSOutput out_owned_int{schema_descriptor<TSS<Owned<Int>>>::ts_meta()};
        auto out_view = out_owned_int.view(t1);
        static_cast<void>(out_view.as_set().begin_mutation(t1).add(make_key_value<Owned<Int>>(42).view()));

        auto adapted_handle = out_owned_int.binding_for(out_view, *tss_int);
        auto adapted_data   = adapted_handle.data_view();
        const Value unrelated{Str{"42"}};
        CHECK_FALSE(adapted_data.as_set().contains(unrelated.view()));
        CHECK(adapted_data.as_set().find_slot(unrelated.view()) == TS_DATA_NO_CHILD_ID);
    }

    // with_typed_view with Owned<Int> binding boxes and converts instead of borrowing &Int.
    {
        const auto owned_int_binding =
            ValuePlanFactory::instance().type_for(scalar_descriptor<Owned<Int>>::value_meta());
        const Int raw = 123;
        bool checked = false;
        static_node_detail::with_typed_view(owned_int_binding, raw, [&](const ValueView &v) {
            CHECK(v.binding() == owned_int_binding);
            CHECK(v.data() != static_cast<const void *>(&raw));
            CHECK(v.concrete().checked_as<Int>() == 123);
            checked = true;
        });
        CHECK(checked);
    }
}

TEST_CASE("Projected keys keep their addresses when the source grows", "[key_storage_transparency]")
{
    TSOutput source{schema_descriptor<TSS<Int>>::ts_meta()};
    auto output = source.view(MIN_ST);
    const auto projected = output.binding_for(*schema_descriptor<TSS<Owned<Int>>>::ts_meta());
    const Value first{Int{123}};
    {
        auto writer = output.as_set().begin_mutation(MIN_ST);
        REQUIRE(writer.add(first.view()));
    }
    const auto data = projected.data_view();
    const auto keys = data.as_set();
    const auto lookup = make_key_value<Owned<Int>>(123);
    const auto slot = keys.find_slot(lookup.view());
    REQUIRE(slot != TS_DATA_NO_CHILD_ID);
    const auto held = keys.at_slot(slot);
    const auto before = keys.slot_capacity();
    {
        auto writer = output.as_set().begin_mutation(MIN_ST);
        for (std::size_t i = 0; i <= before; ++i)
        {
            REQUIRE(writer.add(Value{static_cast<Int>(i + 500)}.view()));
        }
    }
    REQUIRE(keys.slot_capacity() > before);
    REQUIRE(keys.at_slot(slot).data() == held.data());
    CHECK(held.concrete().checked_as<Int>() == 123);
    CHECK(held.hash() == lookup.view().hash());
}

TEST_CASE("Whole-value replacement tests membership in the source key layout", "[key_storage_transparency]")
{
    const auto replace = []<typename From, typename To>() {
        TSOutput incoming_set{schema_descriptor<TSS<From>>::ts_meta()};
        TSOutput incoming_dict{schema_descriptor<TSD<From, TS<Int>>>::ts_meta()};
        TSOutput target_set{schema_descriptor<TSS<To>>::ts_meta()};
        TSOutput target_dict{schema_descriptor<TSD<To, TS<Int>>>::ts_meta()};
        const auto a = make_key_value<From>(1);
        const auto b = make_key_value<To>(2);
        const auto expected = make_key_value<To>(1);
        const Value value{Int{42}};
        {
            auto s = incoming_set.view(MIN_ST);
            auto d = incoming_dict.view(MIN_ST);
            auto old_s = target_set.view(MIN_ST);
            auto old_d = target_dict.view(MIN_ST);
            REQUIRE(s.as_set().begin_mutation(MIN_ST).add(a.view()));
            d.as_dict().begin_mutation(MIN_ST).set(a.view(), value.view());
            REQUIRE(old_s.as_set().begin_mutation(MIN_ST).add(b.view()));
            old_d.as_dict().begin_mutation(MIN_ST).set(b.view(), value.view());
        }
        auto s = target_set.view(MIN_ST + MIN_TD);
        auto d = target_dict.view(MIN_ST + MIN_TD);
        Value keys{incoming_set.view(MIN_ST).value()};
        Value items{incoming_dict.view(MIN_ST).value()};
        SECTION("apply current value")
        {
            apply_current_value(s, keys.view());
            apply_current_value(d, items.view());
        }
        SECTION("copy")
        {
            static_cast<void>(s.begin_mutation(s.evaluation_time()).copy_value_from(keys.view()));
            static_cast<void>(d.as_dict().begin_mutation(d.evaluation_time()).copy_value_from(items.view()));
        }
        SECTION("erased move")
        {
            static_cast<void>(s.begin_mutation(s.evaluation_time()).move_value_from(std::move(keys)));
            static_cast<void>(d.begin_mutation(d.evaluation_time()).move_value_from(std::move(items)));
        }
        SECTION("typed dictionary move")
        {
            static_cast<void>(s.begin_mutation(s.evaluation_time()).move_value_from(std::move(keys)));
            TSDDataMutationView dictionary = d.as_dict().begin_mutation(d.evaluation_time());
            static_cast<void>(dictionary.move_value_from(std::move(items)));
        }
        REQUIRE(s.as_set().size() == 1);
        CHECK(s.as_set().contains(expected.view()));
        REQUIRE(d.as_dict().size() == 1);
        CHECK(d.value().as_map().at(expected.view()).template checked_as<Int>() == 42);
    };
    SECTION("to owned") { replace.operator()<Int, Owned<Int>>(); }
    SECTION("to plain") { replace.operator()<Owned<Int>, Int>(); }
    SECTION("between wrappers") { replace.operator()<SharedKeyBundle, OwnedKeyBundle>(); }
}

TEST_CASE("Whole map writes convert child handles alongside keys", "[key_storage_transparency]")
{
    const auto check = []<typename From, typename To>() {
        TSOutput source{schema_descriptor<TSD<From, TS<From>>>::ts_meta()};
        const auto key = make_key_value<From>(1);
        const auto lookup = make_key_value<To>(1);
        auto input = source.view(MIN_ST);
        input.as_dict().begin_mutation(MIN_ST).set(key.view(), make_key_value<From>(42).view());
        for (bool move : {false, true})
        {
            TSOutput target{schema_descriptor<TSD<To, TS<To>>>::ts_meta()};
            auto output = target.view(MIN_ST);
            Value items{input.value()};
            auto mutation = output.begin_mutation(MIN_ST);
            if (move) { static_cast<void>(mutation.move_value_from(std::move(items))); }
            else { static_cast<void>(mutation.copy_value_from(items.view())); }
            CHECK(extract_key_id(output.value().as_map().at(lookup.view()), lookup.schema()) == 42);
        }
    };
    check.operator()<Int, Owned<Int>>();
    check.operator()<Owned<Int>, Int>();
    check.operator()<OwnedKeyBundle, SharedKeyBundle>();
}

TEST_CASE("Forwarding checkpoints require the declared storage category", "[key_storage_transparency][checkpoint]")
{
    const auto check = [](const TSValueTypeMetaData *plain, const TSValueTypeMetaData *wrapped) {
        REQUIRE(TSOutput::binding_compatible(plain, *wrapped));
        TSOutput saved{TSEndpointSchema::peered(plain)};
        TSOutput exact{TSEndpointSchema::peered(plain)};
        TSOutput different{TSEndpointSchema::peered(wrapped)};
        const auto image = saved.view(MIN_ST).checkpoint_forwarding();
        CHECK_NOTHROW(exact.view(MIN_ST).restore_checkpoint_forwarding({}, image));
        CHECK_THROWS_AS(different.view(MIN_ST).restore_checkpoint_forwarding({}, image), std::invalid_argument);
    };
    check(schema_descriptor<TSS<Int>>::ts_meta(), schema_descriptor<TSS<Owned<Int>>>::ts_meta());
    check(schema_descriptor<TSD<KeyBundle, TS<Int>>>::ts_meta(),
          schema_descriptor<TSD<SharedKeyBundle, TS<Int>>>::ts_meta());
}

TEST_CASE("A borrowed map child keeps its physical binding when keys and values both differ",
          "[key_storage_transparency]")
{
    const auto check = []<typename From, typename To>() {
        TSOutput source{schema_descriptor<TSD<From, TS<From>>>::ts_meta()};
        auto output = source.view(MIN_ST);
        const auto key = make_key_value<From>(1);
        const auto value = make_key_value<From>(42);
        output.as_dict().begin_mutation(MIN_ST).set(key.view(), value.view());
        const auto *requested = schema_descriptor<TSD<To, TS<To>>>::ts_meta();
        const auto data = output.binding_for(*requested).data_view();
        const auto lookup = make_key_value<To>(1);
        const auto borrowed = data.value().as_map().at(lookup.view());
        REQUIRE(borrowed.binding() == value.binding());
        CHECK(borrowed.concrete().template checked_as<Int>() == 42);
        const Value owned{data.value()};
        REQUIRE(owned.schema() == requested->value_schema);
        CHECK(owned.view().as_map().at(lookup.view()).concrete().template checked_as<Int>() == 42);
    };
    check.operator()<Int, Owned<Int>>();
    check.operator()<Owned<Int>, Int>();
}

TEST_CASE("An adapted dictionary with an unpublished child hashes like its owned value",
          "[key_storage_transparency]")
{
    TSOutput source{schema_descriptor<TSD<Int, TS<Int>>>::ts_meta()};
    auto output = source.view(MIN_ST);
    const Value key{Int{3}};
    static_cast<void>(output.as_dict().begin_mutation(MIN_ST).at(key.view()));
    const auto adapted = output.binding_for(*schema_descriptor<TSD<Owned<Int>, TS<Int>>>::ts_meta());
    const auto observed = adapted.data_view().value();
    const Value retained{observed};
    REQUIRE(observed.as_map().size() == 1);
    CHECK(observed.hash() == retained.view().hash());
}

namespace
{
    void check_forwarding_refusal(const TSOutputView &link, const TSValueTypeMetaData *requested)
    {
        const auto before = link.forwarding_target();
        CHECK_THROWS_AS(link.binding_for(*requested), std::invalid_argument);
        CHECK_THROWS_WITH(link.binding_for(*requested),
                          Catch::Matchers::ContainsSubstring(std::string{link.schema()->name()}) &&
                          Catch::Matchers::ContainsSubstring(std::string{requested->name()}) &&
                          Catch::Matchers::ContainsSubstring("#2166"));
        CHECK(link.forwarding_target().same_as(before));
    }
}

TEST_CASE("Forwarded map refuses key projection before key-set removal iteration", "[key_storage_transparency]")
{
    const auto *wrapped = ts_type<TSD<Owned<Int>, TS<Owned<Int>>>>();
    const auto *plain = ts_type<TSD<Int, TS<Int>>>();
    TSOutput first{wrapped}, second{ts_type<TSD<Owned<Int>, TS<Int>>>()};
    TSOutput forwarding{TSEndpointSchema::peered(wrapped)};
    const auto key = make_key_value<Owned<Int>>(1);
    const auto check = [&](TSOutput &producer, DateTime now, const Value &value) {
        auto from = producer.view(now);
        from.as_dict().begin_mutation(now).set(key.view(), value.view());
        auto link = forwarding.view(now);
        link.bind_forwarding_target(from);
        check_forwarding_refusal(link, plain);
        CHECK_THROWS_AS(forwarding.checkpoint_binding_for(link, *plain), std::invalid_argument);
        CHECK_THROWS_AS(forwarding.restore_checkpoint_alternative(link, *plain, {}, now), std::invalid_argument);
        CHECK(link.as_dict().at(key.view()).value().concrete().checked_as<Int>() ==
              value.view().concrete().checked_as<Int>());
    };
    check(first, MIN_ST, make_key_value<Owned<Int>>(41));
    check(second, MIN_ST + MIN_TD, Value{Int{42}});
    const auto next = MIN_ST + 2 * MIN_TD;
    auto from = second.view(next);
    REQUIRE(from.as_dict().begin_mutation(next).erase(key.view()));
    check_forwarding_refusal(forwarding.view(next), plain);
}

TEST_CASE("Cross-layout forwarding cannot hide a cycle or replace the previous target", "[key_storage_transparency]")
{
    const auto check = [](const TSValueTypeMetaData *a, const TSValueTypeMetaData *b) {
        TSOutput first{a}, second{b};
        TSOutput left{TSEndpointSchema::peered(a)}, right{TSEndpointSchema::peered(b)};
        auto x = left.view(MIN_DT);
        auto y = right.view(MIN_DT);
        x.bind_forwarding_target(first.view(MIN_DT));
        y.bind_forwarding_target(second.view(MIN_DT));
        CHECK_THROWS_WITH(y.bind_forwarding_target(x), Catch::Matchers::ContainsSubstring("#2166"));
        CHECK_THROWS_WITH(left.view(MIN_ST).bind_forwarding_target_sampled(right.view(MIN_ST)),
                          Catch::Matchers::ContainsSubstring("#2166"));
        CHECK(x.forwarding_target().same_as(first.view(MIN_ST).handle()));
        CHECK(y.forwarding_target().same_as(second.view(MIN_ST).handle()));
        TSOutput fresh{TSEndpointSchema::peered(a)};
        auto restored = fresh.view(MIN_ST);
        CHECK_THROWS_WITH(restored.restore_checkpoint_forwarding(y, x.checkpoint_forwarding()),
                          Catch::Matchers::ContainsSubstring("#2166"));
        CHECK_FALSE(restored.forwarding_bound());
    };
    check(ts_type<TSS<Int>>(), ts_type<TSS<Owned<Int>>>());
    check(ts_type<TSD<Int, TS<Int>>>(), ts_type<TSD<Owned<Int>, TS<Int>>>());
}

TEST_CASE("Dictionary value proxies cannot hide forwarding cycles", "[key_storage_transparency]")
{
    const auto *plain = ts_type<TSD<Int, TSS<Int>>>();
    const auto *wrapped = ts_type<TSD<Int, TSS<Owned<Int>>>>();
    const auto endpoint = TSEndpointSchema::peered(plain);
    TSOutput first{plain}, second{wrapped};
    TSOutput left{endpoint}, right{TSEndpointSchema::peered(wrapped)};
    auto x = left.view(MIN_DT);
    auto y = right.view(MIN_DT);
    x.bind_forwarding_target(first.view(MIN_DT));
    y.bind_forwarding_target(second.view(MIN_DT));
    const auto original = x.forwarding_target();
    const auto cycle = Catch::Matchers::ContainsSubstring("forwarding output cycle");
    const auto check_route = [&](const TSOutputView &source) {
        REQUIRE(source.forwarding_target().same_as(original));
        const auto data = first.data_view();
        CHECK(source.data_view().as_dict().slot_capacity() == data.as_dict().slot_capacity());
        const auto now = MIN_ST + MIN_TD;
        const Value key{Int{1}};
        auto producer = first.view(now);
        auto child = producer.as_dict().begin_mutation(now).at(key.view());
        REQUIRE(child.as_set().begin_mutation(now).add(Value{Int{10}}.view()));
        const auto observed = right.data_view();
        const auto item = observed.as_dict().at(key.view());
        CHECK(item.as_set().contains(make_key_value<Owned<Int>>(10).view()));
    };

    SECTION("One-way projection")
    {
        y.bind_forwarding_target(x);
        check_route(x);
    }
    SECTION("Ordinary bind with no registered follower")
    {
        y.bind_forwarding_target(x);
        const auto observers = y.data_view().observer_count();
        REQUIRE_THROWS_WITH(x.bind_forwarding_target(y), cycle);
        CHECK(y.data_view().observer_count() == observers);
        check_route(x);
    }
    SECTION("Sampled bind with no registered follower")
    {
        y.bind_forwarding_target(x);
        REQUIRE_THROWS_WITH(left.view(MIN_ST).bind_forwarding_target_sampled(right.view(MIN_ST)), cycle);
        check_route(x);
    }
    SECTION("Restore into a fresh endpoint already observed through a proxy")
    {
        TSOutput fresh{endpoint};
        auto restored = fresh.view(MIN_ST);
        y.bind_forwarding_target(restored);
        const auto previous = y.forwarding_target();
        REQUIRE_THROWS_WITH(restored.restore_checkpoint_forwarding(y, x.checkpoint_forwarding()), cycle);
        CHECK_FALSE(restored.forwarding_bound());
        CHECK(y.forwarding_target().same_as(previous));
        restored.restore_checkpoint_forwarding(first.view(MIN_ST), x.checkpoint_forwarding());
        check_route(restored);
    }
    SECTION("A same-layout bind can also close a path through proxies")
    {
        TSOutput relay{endpoint};
        auto z = relay.view(MIN_DT);
        y.bind_forwarding_target(x);
        z.bind_forwarding_target(y);
        const auto previous = z.forwarding_target();
        REQUIRE_THROWS_WITH(x.bind_forwarding_target(z), cycle);
        REQUIRE(x.forwarding_target().same_as(original));
        CHECK(z.forwarding_target().same_as(previous));
        CHECK(z.data_view().as_dict().slot_capacity() == x.data_view().as_dict().slot_capacity());
    }
    SECTION("A proxy can lead back through a registered follower")
    {
        TSOutput relay{endpoint};
        auto z = relay.view(MIN_DT);
        z.bind_forwarding_target(x);
        y.bind_forwarding_target(z);
        REQUIRE_THROWS_WITH(x.bind_forwarding_target(y), cycle);
        check_route(x);
    }
    SECTION("A follower retains a proxy across a silent stop")
    {
        TSOutput watcher{endpoint}, relay{TSEndpointSchema::peered(wrapped)};
        watcher.view(MIN_DT).bind_forwarding_target(x);
        SECTION("The retained proxy reads the destination directly") { y.bind_forwarding_target(x); }
        SECTION("The retained proxy reads a follower of the destination")
        {
            y.bind_forwarding_target(watcher.view(MIN_DT));
        }
        auto z = relay.view(MIN_DT);
        z.bind_forwarding_target(y);
        y.clear_forwarding_target();
        REQUIRE_FALSE(y.forwarding_bound());
        const auto observers = z.data_view().observer_count();
        REQUIRE_THROWS_WITH(x.bind_forwarding_target(z), cycle);
        CHECK(z.data_view().observer_count() == observers);
        REQUIRE(x.forwarding_target().same_as(original));
        CHECK(z.data_view().as_dict().slot_capacity() == x.data_view().as_dict().slot_capacity());
    }
}

TEST_CASE("Sampled set switch refuses a projection before it can lose removals", "[key_storage_transparency]")
{
    const auto *schema = ts_type<TSS<Owned<Int>>>();
    TSOutput first{schema}, second{schema}, link{TSEndpointSchema::peered(schema)};
    auto a = first.view(MIN_ST);
    auto b = second.view(MIN_ST);
    REQUIRE(a.as_set().begin_mutation(MIN_ST).add(make_key_value<Owned<Int>>(1).view()));
    REQUIRE(b.as_set().begin_mutation(MIN_ST).add(make_key_value<Owned<Int>>(2).view()));
    link.view(MIN_ST).bind_forwarding_target(a);
    const auto move = MIN_ST + MIN_TD;
    link.view(move).bind_forwarding_target_sampled(second.view(move));
    check_forwarding_refusal(link.view(move), ts_type<TSS<Int>>());
}

TEST_CASE("Sampled dictionary refuses a projection before it can truncate a child delta", "[key_storage_transparency]")
{
    const auto *schema = ts_type<TSD<Owned<Int>, TSS<Int>>>();
    TSOutput producer{schema}, link{TSEndpointSchema::peered(schema)};
    const auto key = make_key_value<Owned<Int>>(1);
    auto now = MIN_ST;
    for (Int item : {10, 20})
    {
        auto from = producer.view(now);
        auto child = from.as_dict().begin_mutation(now).at(key.view());
        REQUIRE(child.as_set().begin_mutation(now).add(Value{item}.view()));
        now += MIN_TD;
    }
    link.view(now).bind_forwarding_target_sampled(producer.view(now));
    check_forwarding_refusal(link.view(now), ts_type<TSD<Int, TSS<Int>>>());
}

TEST_CASE("Dictionary proxies refuse key projections over forwarding links", "[key_storage_transparency]")
{
    const auto refuse = [](const TSOutputView &link, const TSOutputView &source,
                           const TSValueTypeMetaData *requested) {
        const auto target = link.forwarding_target();
        const auto observers = link.data_view().observer_count();
        const auto alternatives = [&] {
            std::size_t count = 0;
            link.output()->visit_checkpoint_alternative_endpoints([&](const auto &, const auto &entry) {
                if (entry.path.empty()) { ++count; }
            });
            return count;
        };
        const auto before = alternatives();
        if (source.handle().same_as(link.handle())) { REQUIRE(before == 0); }
        try
        {
            static_cast<void>(source.binding_for(*requested));
            FAIL_CHECK("Projected dictionary keys backed by a forwarding link");
        }
        catch (const std::invalid_argument &error)
        {
            CHECK_THAT(std::string{error.what()},
                       Catch::Matchers::ContainsSubstring(std::string{source.schema()->name()}) &&
                       Catch::Matchers::ContainsSubstring(std::string{requested->name()}) &&
                       Catch::Matchers::ContainsSubstring("#2166"));
        }
        CHECK(link.forwarding_target().same_as(target));
        CHECK(link.data_view().observer_count() == observers);
        CHECK(alternatives() == before);
    };

    const auto sets = [&]<typename From, typename To>(bool through_proxy) {
        using Source = TSD<From, TSS<From>>;
        using Values = TSD<From, TSS<To>>;
        using Both = TSD<To, TSS<To>>;
        CAPTURE(ts_type<Source>()->name(), through_proxy);
        TSOutput producer{ts_type<Source>()}, upstream{TSEndpointSchema::peered(ts_type<Source>())};
        auto from = producer.view(MIN_ST);
        const auto key = make_key_value<From>(1);
        auto child = from.as_dict().begin_mutation(MIN_ST).at(key.view());
        REQUIRE(child.as_set().begin_mutation(MIN_ST).add(make_key_value<From>(10).view()));
        auto link = upstream.view(MIN_ST);
        link.bind_forwarding_target(from);
        const auto check = [](const TSOutputHandle &handle, const Value &lookup) {
            const auto data = handle.data_view();
            const auto item = data.as_dict().at(lookup.view());
            REQUIRE(item.as_set().size() == 1);
            REQUIRE(item.as_set().contains(make_key_value<To>(10).view()));
        };
        if (through_proxy)
        {
            const auto proxy = link.binding_for(*ts_type<Values>());
            check(proxy, key);
            // Reject before a removed-key iterator can reach the link through the proxy.
            refuse(link, proxy.view(MIN_ST), ts_type<Both>());
            check(proxy, key);
        }
        else { refuse(link, link, ts_type<Both>()); }

        const auto local = through_proxy ? from.binding_for(*ts_type<Values>()) : from.handle();
        check(local.view(MIN_ST).binding_for(*ts_type<Both>()), make_key_value<To>(1));
    };
    SECTION("Change the key after projecting the set value")
    {
        sets.operator()<Int, Owned<Int>>(true);
        sets.operator()<Owned<Int>, Int>(true);
    }
    SECTION("Change the key and set value in one request")
    {
        sets.operator()<Int, Owned<Int>>(false);
        sets.operator()<Owned<Int>, Int>(false);
    }
    SECTION("Change the key after dereferencing a dictionary value")
    {
        using Source = TSD<Int, REF<TS<Int>>>;
        using Values = TSD<Int, TS<Int>>;
        using Requested = TSD<Owned<Int>, TS<Int>>;
        TSOutput scalar{ts_type<TS<Int>>()};
        TSOutput producer{ts_type<Source>()}, upstream{TSEndpointSchema::peered(ts_type<Source>())};
        auto from = producer.view(MIN_ST);
        REQUIRE(scalar.view(MIN_ST).begin_mutation(MIN_ST).copy_value_from(Value{Int{42}}.view()));
        const Value ref{TimeSeriesReference{scalar.view(MIN_ST)}};
        from.as_dict().begin_mutation(MIN_ST).set(Value{Int{1}}.view(), ref.view());
        auto link = upstream.view(MIN_ST);
        link.bind_forwarding_target(from);
        const auto proxy = link.binding_for(*ts_type<Values>());
        refuse(link, proxy.view(MIN_ST), ts_type<Requested>());

        const auto local = from.binding_for(*ts_type<Values>());
        const auto data = local.view(MIN_ST).binding_for(*ts_type<Requested>()).data_view();
        CHECK(data.as_dict().at(make_key_value<Owned<Int>>(1).view()).value().checked_as<Int>() == 42);
    }
    SECTION("Change the key while creating references to dictionary values")
    {
        using Source = TSD<Int, TS<Int>>;
        using Requested = TSD<Owned<Int>, REF<TS<Int>>>;
        TSOutput producer{ts_type<Source>()}, upstream{TSEndpointSchema::peered(ts_type<Source>())};
        auto from = producer.view(MIN_ST);
        from.as_dict().begin_mutation(MIN_ST).set(Value{Int{1}}.view(), Value{Int{42}}.view());
        auto link = upstream.view(MIN_ST);
        link.bind_forwarding_target(from);
        refuse(link, link, ts_type<Requested>());

        const auto data = from.binding_for(*ts_type<Requested>()).data_view();
        const auto item = data.as_dict().at(make_key_value<Owned<Int>>(1).view());
        const auto value = item.value();
        const auto &ref = value.checked_as<TimeSeriesReference>();
        CHECK(ref.target_output().view(MIN_ST).value().checked_as<Int>() == 42);
    }
}

TEST_CASE("REF refuses a forwarding source when the designation needs a key projection", "[key_storage_transparency]")
{
    using Source = TSS<Owned<Int>>;
    TSOutput producer{ts_type<Source>()}, forwarding{TSEndpointSchema::peered(ts_type<Source>())};
    TSOutput reference{ts_type<REF<Source>>()};
    const auto reader = reference.view(MIN_ST).binding_for(*ts_type<TSS<Int>>());
    auto from = producer.view(MIN_ST);
    REQUIRE(from.as_set().begin_mutation(MIN_ST).add(make_key_value<Owned<Int>>(1).view()));
    forwarding.view(MIN_ST).bind_forwarding_target(from);
    const Value direct{TimeSeriesReference{from}};
    REQUIRE(reference.view(MIN_ST).begin_mutation(MIN_ST).copy_value_from(direct.view()));
    const auto now = MIN_ST + MIN_TD;
    const Value indirect{TimeSeriesReference{forwarding.view(now)}};
    CHECK_THROWS_WITH(reference.view(now).begin_mutation(now).copy_value_from(indirect.view()),
                      Catch::Matchers::ContainsSubstring("#2166"));
    CHECK(reader.view(now).valid());
}

TEST_CASE("Fixed key projections refuse a whole forwarding link at any depth", "[key_storage_transparency]")
{
    using Items = UnNamedTSB<Field<"items", TSS<Int>>>;
    using Requested = UnNamedTSB<Field<"items", TSS<Owned<Int>>>>;
    const auto *source = ts_type<Items>();
    const auto *target = ts_type<Requested>();
    TSOutput producer{source};
    SECTION("An unbound forwarding endpoint and a restore with valid clocks both refuse")
    {
        TSOutput upstream{TSEndpointSchema::peered(source)};
        auto link = upstream.view(MIN_ST);
        CHECK_THROWS_WITH(link.binding_for(*target), Catch::Matchers::ContainsSubstring("#2166"));
        CHECK_FALSE(link.forwarding_bound());
        CHECK(upstream.capture_checkpoint_alternatives().empty());

        static_cast<void>(producer.view(MIN_ST).binding_for(*target));
        const auto images = producer.capture_checkpoint_alternatives();
        REQUIRE(images.size() == 1);
        link.bind_forwarding_target(producer.view(MIN_ST));
        // The coordinator retries a failed restore while other bindings make progress.
        for (int attempt = 0; attempt < 2; ++attempt)
        {
            CAPTURE(attempt);
            try
            {
                upstream.restore_checkpoint_alternative(link, *target, images.front().clocks, MIN_ST);
                FAIL("Restore accepted a projection across a forwarded bundle");
            }
            catch (const std::invalid_argument &error)
            {
                CHECK_THAT(std::string{error.what()}, Catch::Matchers::ContainsSubstring(std::string{source->name()}) &&
                                                      Catch::Matchers::ContainsSubstring(std::string{target->name()}) &&
                                                      Catch::Matchers::ContainsSubstring("#2166"));
            }
            CHECK(link.forwarding_target().same_as(producer.view(MIN_ST).handle()));
        }
    }
    SECTION("A REF beside the differing child does not bypass the refusal")
    {
        using WithRef = UnNamedTSB<Field<"items", TSS<Int>>, Field<"other", REF<TS<Int>>>>;
        using Read = UnNamedTSB<Field<"items", TSS<Owned<Int>>>, Field<"other", TS<Int>>>;
        TSOutput from{ts_type<WithRef>()}, upstream{TSEndpointSchema::peered(ts_type<WithRef>())};
        upstream.view(MIN_ST).bind_forwarding_target(from.view(MIN_ST));
        const auto leaf = from.view(MIN_ST).indexed_child_at(1);
        const auto root_observers = upstream.data_view().observer_count();
        const auto leaf_observers = leaf.data_view().observer_count();
        check_forwarding_refusal(upstream.view(MIN_ST), ts_type<Read>());
        CHECK(upstream.data_view().observer_count() == root_observers);
        CHECK(leaf.data_view().observer_count() == leaf_observers);
        CHECK(upstream.capture_checkpoint_alternatives().empty());
    }
    SECTION("A locally owned parent can have a whole forwarded child")
    {
        using Parent = UnNamedTSB<Field<"inner", Items>>;
        using Read = UnNamedTSB<Field<"inner", Requested>>;
        TSOutput outer{TSEndpointSchema::non_peered(ts_type<Parent>(), {TSEndpointSchema::peered(source)})};
        auto child = outer.view(MIN_ST).indexed_child_at(0);
        child.bind_forwarding_target(producer.view(MIN_ST));
        CHECK_THROWS_WITH(outer.view(MIN_ST).binding_for(*ts_type<Read>()),
                          Catch::Matchers::ContainsSubstring("#2166"));
        CHECK(child.forwarding_target().same_as(producer.view(MIN_ST).handle()));
        CHECK(outer.capture_checkpoint_alternatives().empty());
    }
}

TEST_CASE("REF bundle projections match the same-layout reader across forwarding switches",
          "[key_storage_transparency]")
{
    const auto check = []<typename From, typename To>(bool child_ref) {
        using Items = UnNamedTSB<Field<"items", TSS<From>>>;
        using Requested = UnNamedTSB<Field<"items", TSS<To>>>;
        using RefItems = UnNamedTSB<Field<"items", REF<TSS<From>>>>;
        CAPTURE(child_ref, ts_type<Items>()->name());
        const auto *schema = ts_type<Items>();
        TSOutput first{schema}, second{schema}, third{schema}, fourth{schema};
        TSOutput upstream{TSEndpointSchema::peered(schema)};
        TSOutput reference{child_ref ? ts_type<RefItems>() : ts_type<REF<Items>>()};
        TSOutput container{TSEndpointSchema::peered(ts_type<RefItems>())};
        if (child_ref) { container.view(MIN_ST).bind_forwarding_target(reference.view(MIN_ST)); }
        auto source = (child_ref ? container : reference).view(MIN_ST);
        const auto control = source.binding_for(*schema);
        const auto projected = source.binding_for(*ts_type<Requested>());
        auto now = MIN_ST;
        const auto designate = [&](TSOutput &out) {
            auto ref = child_ref ? reference.view(now).indexed_child_at(0) : reference.view(now);
            auto dest = child_ref ? out.view(now).indexed_child_at(0) : out.view(now);
            REQUIRE(ref.begin_mutation(now).copy_value_from(Value{TimeSeriesReference{dest}}.view()));
        };
        const auto ids = [](const ValueView &set, const ValueTypeMetaData *key) {
            std::vector<Int> result;
            for (const auto element : set.as_set()) { result.push_back(extract_key_id(element, key)); }
            std::sort(result.begin(), result.end());
            return result;
        };
        const auto step = [&](TSOutput &out, Int id) {
            CAPTURE(id);
            auto child = out.view(MIN_ST).indexed_child_at(0);
            REQUIRE(child.as_set().begin_mutation(MIN_ST).add(make_key_value<From>(id).view()));
            if (child_ref || id == 4) { designate(out); }
            else if (id == 3) { upstream.view(now).bind_forwarding_target_sampled(out.view(now)); }
            else
            {
                upstream.view(now).bind_forwarding_target(out.view(now));
                if (id == 1) { designate(upstream); }
            }
            auto expected = control.view(now);
            auto actual = projected.view(now);
            REQUIRE(expected.valid());
            REQUIRE(actual.valid());
            const auto *from = scalar_descriptor<From>::value_meta();
            const auto *to = scalar_descriptor<To>::value_meta();
            const auto values = ids(expected.value().as_bundle().at(0), from);
            CHECK(values == std::vector<Int>{id});
            CHECK(ids(actual.value().as_bundle().at(0), to) == values);
            CHECK(actual.modified() == expected.modified());
            const auto delta = expected.delta_value().as_bundle().at(0);
            const auto adapted = actual.delta_value().as_bundle().at(0);
            for (std::size_t i : {0, 1})
                CHECK(ids(adapted.as_bundle().at(i), to) == ids(delta.as_bundle().at(i), from));
            now += MIN_TD;
        };
        step(first, 1);
        step(second, 2);
        step(third, 3);
        step(fourth, 4);
    };
    SECTION("Root REF to a forwarded plain bundle") { check.operator()<Int, Owned<Int>>(false); }
    SECTION("Root REF to a forwarded wrapped bundle") { check.operator()<Owned<Int>, Int>(false); }
    SECTION("Only a REF child of the forwarded bundle changes layout") { check.operator()<Int, Owned<Int>>(true); }
}

TEST_CASE("Static wiring rejects key projections from forwarding endpoints", "[key_storage_transparency]")
{
    const auto check = []<typename Source, typename Same, typename Other>(bool use_override, bool through_ref = false) {
        const auto *schema = ts_type<Source>();
        Wiring w;
        NodeTypeMetaData meta;
        meta.display_name = "forward_keys";
        meta.output_schema = schema;
        if (!use_override) { meta.output_endpoint_schema = TSEndpointSchema::peered(schema); }
        auto builder = NodeBuilder::native(std::move(meta));
        if (use_override) { builder.output_endpoint(TSEndpointSchema::peered(schema)); }
        const auto port = w.add_node(typeid(Source), std::move(builder), std::span<const WiringPortRef>{}, Value{});
        const Port<Source> output{w, port};
        CHECK_NOTHROW(wire<Same>(w, output));
        if (through_ref)
        {
            CHECK_NOTHROW(wire<Other>(w, output));
            return;
        }
        CHECK_THROWS_WITH(wire<Other>(w, output),
                          Catch::Matchers::ContainsSubstring("wire<T>") &&
                          Catch::Matchers::ContainsSubstring("#2166"));
    };
    for (bool use_override : {false, true})
    {
        check.operator()<TSS<Owned<Int>>, ErasedObserveSet<Owned<Int>>, TypedObservePlainIntSet>(use_override);
        check.operator()<TSD<Int, TS<Int>>, TypedObservePlainIntDict, ErasedObserveDict<Owned<Int>>>(use_override);
        struct Same { static void eval(In<"sets", TSL<TSS<Int>, 1>>) {} };
        struct Other { static void eval(In<"sets", TSL<TSS<Owned<Int>>, 1>>) {} };
        check.operator()<TSL<TSS<Int>, 1>, Same, Other>(use_override);
        check.operator()<TSL<REF<TSS<Int>>, 1>, Same, Other>(use_override, true);
    }
}

TEST_CASE("Forwarding outputs read slot-store key projections across switches", "[key_storage_transparency]")
{
    const auto check = [](const TSValueTypeMetaData *source, const TSValueTypeMetaData *target,
                          auto position, auto key) {
        DYNAMIC_SECTION(source->name() << " to " << target->name())
        {
            const auto publish = [&](TSOutput &out, const Value &k, Int id) {
                auto child = position(out.data_view());
                if (child.schema()->kind == TSTypeKind::TSS)
                    REQUIRE(child.as_set().begin_mutation(MIN_ST).add(k.view()));
                else
                    child.as_dict().begin_mutation(MIN_ST).set(k.view(), Value{id}.view());
            };
            TSOutput first{source}, second{source}, third{source};
            TSOutput a{target}, b{target}, c{target};
            TSOutput link{TSEndpointSchema::peered(target)}, control{TSEndpointSchema::peered(target)};
            TSOutput upstream{TSEndpointSchema::peered(source)};
            TSOutputHandle below;
            auto now = MIN_ST;
            const auto move = [&](TSOutput &producer, TSOutput &peer, Int id, bool sampled) {
                CAPTURE(id, sampled);
                publish(producer, key(id, false), id);
                publish(peer, key(id, true), id);
                auto actual = link.view(now);
                auto expected = control.view(now);
                if (sampled)
                {
                    actual.bind_forwarding_target_sampled(producer.view(now));
                    expected.bind_forwarding_target_sampled(peer.view(now));
                }
                else
                {
                    actual.bind_forwarding_target(producer.view(now));
                    expected.bind_forwarding_target(peer.view(now));
                }
                REQUIRE(actual.valid());
                CHECK(actual.value().equals(expected.value()));
                CHECK(actual.delta_value().equals(expected.delta_value()));
                if (source->kind == TSTypeKind::TSB || source->kind == TSTypeKind::TSL)
                {
                    if (id == 1)
                    {
                        auto forwarded = upstream.view(now);
                        forwarded.bind_forwarding_target(producer.view(now));
                        check_forwarding_refusal(forwarded, target);
                        CHECK(upstream.capture_checkpoint_alternatives().empty());
                    }
                }
                else if (source->kind == TSTypeKind::TSD && source->key_type() == target->key_type())
                {
                    auto forwarded = upstream.view(now);
                    if (sampled) { forwarded.bind_forwarding_target_sampled(producer.view(now)); }
                    else { forwarded.bind_forwarding_target(producer.view(now)); }
                    if (!below.bound()) { below = forwarded.binding_for(*target); }
                    auto nested = below.view(now);
                    CHECK(nested.value().equals(expected.value()));
                    CHECK(nested.delta_value().equals(expected.delta_value()));
                }
                now += MIN_TD;
            };
            move(first, a, 1, false);
            move(second, b, 2, false);
            move(third, c, 3, true);
        }
    };
    const auto rows = [&]<typename From, typename To>() {
        const auto key = [](Int id, bool control) {
            return control ? make_key_value<To>(id) : make_key_value<From>(id);
        };
        const auto root = [](TSDataView data) { return data; };
        const auto fixed = [](TSDataView data) { return data.indexed_child_at(0); };
        const auto dict = [](TSDataView data) {
            return data.as_dict().begin_mutation(MIN_ST).at(Value{Int{8}}.view());
        };
        const auto shapes = [&]<typename A, typename B>() {
            check(ts_type<A>(), ts_type<B>(), root, key);
            check(ts_type<TSD<Int, A>>(), ts_type<TSD<Int, B>>(), dict, key);
            check(ts_type<UnNamedTSB<Field<"items", A>>>(), ts_type<UnNamedTSB<Field<"items", B>>>(), fixed, key);
            check(ts_type<TSL<A, 1>>(), ts_type<TSL<B, 1>>(), fixed, key);
        };
        shapes.template operator()<TSS<From>, TSS<To>>();
        shapes.template operator()<TSD<From, TS<Int>>, TSD<To, TS<Int>>>();
    };
    rows.template operator()<Int, Owned<Int>>();
    rows.template operator()<Owned<Int>, Int>();
}

TEST_CASE("Adapted dictionary captures current and sampled child deltas in the requested storage",
          "[key_storage_transparency]")
{
    const auto check = []<typename From, typename To>(bool unset) {
        const auto *requested = schema_descriptor<TSD<To, TS<To>>>::ts_meta();
        TSOutput source{schema_descriptor<TSD<From, TS<From>>>::ts_meta()};
        const auto key = make_key_value<From>(1);
        const auto lookup = make_key_value<To>(1);
        const auto value = unset ? Value{key.binding()} : make_key_value<From>(42);
        auto from = source.view(MIN_ST);
        from.as_dict().begin_mutation(MIN_ST).set(key.view(), value.view());
        TSInput input{TSInputBuilderFactory::checked_builder_for(*requested, TSEndpointSchema::peered(requested))};
        const auto now = MIN_ST + MIN_TD;
        auto view = input.view(nullptr, now);
        view.bind_output_sampled(source.view(now), now);
        const auto verify = [&](const ValueView &map) {
            REQUIRE(map.as_map().contains(lookup.view()));
            const auto item = map.as_map().at(lookup.view());
            if (!unset) { CHECK(extract_key_id(item, lookup.schema()) == 42); }
            else if (lookup.schema()->is_indirect())
            {
                REQUIRE(item.has_value());
                CHECK(item.concrete().schema() == lookup.schema());
            }
            else { CHECK_FALSE(item.has_value()); }
        };
        const Value owned{view.value()};
        verify(owned.view());
        const auto captured = capture_delta(view);
        verify(captured.view().as_bundle().at(1));
        // A sampled input exposes its full map. Capture normalizes it to a delta bundle.
        const Value sampled_map{view.delta_value()};
        verify(sampled_map.view());
        const Value current = capture_current_delta(view);
        verify(current.view().as_bundle().at(1));
        const auto data = source.view(now).binding_for(*requested).data_view();
        TSInput live{TSInputBuilderFactory::checked_builder_for(*requested, TSEndpointSchema::peered(requested))};
        auto original = live.view(nullptr, MIN_ST);
        original.bind_output(source.view(MIN_ST));
        const auto tick = capture_delta(original);
        verify(tick.view().as_bundle().at(1));
        const auto sampled = detail::capture_current_delta(data, now);
        verify(sampled.view().as_bundle().at(1));
        current_delta_checks::check(data, now);
    };
    check.operator()<Owned<Int>, Int>(false);
    check.operator()<Int, Owned<Int>>(false);
    check.operator()<SharedKeyBundle, KeyBundle>(false);
    check.operator()<OwnedKeyBundle, SharedKeyBundle>(false);
    check.operator()<SharedKeyBundle, OwnedKeyBundle>(true);
    check.operator()<OwnedKeyBundle, SharedKeyBundle>(true);
    check.operator()<Owned<Int>, Int>(true);
}

TEST_CASE("Adapted dictionary materializes structured children in the consumer layout",
          "[key_storage_transparency]")
{
    const auto check = []<typename From, typename To>() {
        auto &registry = TypeRegistry::instance();
        const auto key = make_key_value<From>(1);
        const auto lookup = make_key_value<To>(1);
        const auto value = make_key_value<From>(42);
        const auto expected = make_key_value<To>(42);
        const auto children = []<typename T>() {
            return std::array{ts_type<UnNamedTSB<Field<"x", TS<T>>, Field<"y", TS<T>>>>(),
                              ts_type<TSL<TS<T>, 2>>(), ts_type<TSW<T, 2, 1>>(), ts_type<TSD<Int, TS<T>>>()};
        };
        const auto producers = children.template operator()<From>();
        const auto consumers = children.template operator()<To>();
        for (std::size_t i = 0; i < producers.size(); ++i)
        {
            DYNAMIC_SECTION(producers[i]->name() << " to " << consumers[i]->name())
            {
                TSOutput source{registry.tsd(key.schema(), producers[i])};
                const auto *requested = registry.tsd(lookup.schema(), consumers[i]);
                TSOutput peer{requested};
                const auto publish = [](TSOutput &out, const Value &k, const Value &v, DateTime now) {
                    auto data = out.data_view();
                    auto child = data.as_dict().begin_mutation(now).at(k.view());
                    if (child.schema()->kind == TSTypeKind::TSW)
                        child.as_window().begin_mutation(now).push(v.view());
                    else if (child.schema()->kind == TSTypeKind::TSD)
                        child.as_dict().begin_mutation(now).set(Value{Int{2}}.view(), v.view());
                    else
                        REQUIRE(child.indexed_child_at(0).begin_mutation(now).copy_value_from(v.view()));
                };
                publish(source, key, value, MIN_ST);
                publish(peer, lookup, expected, MIN_ST);
                const auto data = source.view(MIN_ST).binding_for(*requested).data_view();
                const auto canonical = peer.data_view().current_delta_value();
                CHECK(data.current_delta_value().equals(canonical));
                CHECK(canonical.equals(data.current_delta_value()));
                current_delta_checks::check(data, MIN_ST);
                CHECK(data.current_delta_value().to_string() == canonical.to_string());
                CHECK(Value{data.value()}.equals(Value{peer.data_view().value()}));
                CHECK(Value{data.delta_value(MIN_ST)}.equals(Value{peer.data_view().delta_value(MIN_ST)}));
                TSInput input{TSInputBuilderFactory::checked_builder_for(*requested, TSEndpointSchema::peered(requested))};
                auto in = input.view(nullptr, MIN_ST);
                in.bind_output(source.view(MIN_ST));
                CHECK(capture_delta(in).equals(Value{peer.data_view().delta_value(MIN_ST)}));
                CHECK(capture_current_delta(in).equals(Value{canonical}));
                TSInput sampled{TSInputBuilderFactory::checked_builder_for(*requested, TSEndpointSchema::peered(requested))};
                const auto later = MIN_ST + MIN_TD;
                auto rebound = sampled.view(nullptr, later);
                rebound.bind_output_sampled(source.view(later), later);
                CHECK(capture_delta(rebound).equals(Value{canonical}));
                CHECK(capture_current_delta(rebound).equals(Value{canonical}));
                CHECK(Value{rebound.value()}.equals(Value{peer.data_view().value()}));

                const auto next = later + MIN_TD;
                publish(source, key, make_key_value<From>(43), next);
                CHECK_FALSE(data.current_delta_value().equals(peer.data_view().current_delta_value()));
                publish(peer, lookup, make_key_value<To>(43), next);
                CHECK(capture_delta(input.view(nullptr, next)).equals(Value{peer.data_view().delta_value(next)}));
                CHECK(data.current_delta_value().equals(peer.data_view().current_delta_value()));
                current_delta_checks::check(data, next);
            }
        }
    };
    check.operator()<Owned<Int>, Int>();
    check.operator()<Int, Owned<Int>>();
}

TEST_CASE("Adapted dictionary current deltas preserve projected presence for empty nested handles",
          "[key_storage_transparency]")
{
    const auto check = []<typename From, typename To>() {
        using Source = TSD<Owned<Int>, UnNamedTSB<Field<"x", TS<From>>>>;
        using Target = TSD<Int, UnNamedTSB<Field<"x", TS<To>>>>;
        TSOutput source{ts_type<Source>()};
        const auto key = make_key_value<Owned<Int>>(1);
        const Value empty{make_key_value<From>(1).binding()};
        auto from = source.data_view();
        auto child = from.as_dict().begin_mutation(MIN_ST).at(key.view());
        REQUIRE(child.indexed_child_at(0).begin_mutation(MIN_ST).copy_value_from(empty.view()));
        const auto data = source.view(MIN_ST).binding_for(*ts_type<Target>()).data_view();
        current_delta_checks::check(data, MIN_ST);
        const auto borrowed = data.current_delta_value();
        const Value copy{borrowed};
        const auto field = copy.view().as_bundle().at(1).as_map().at(Value{Int{1}}.view()).as_indexed_view().at(0);
        CHECK(field.has_value() == scalar_descriptor<To>::value_meta()->is_indirect());
        CHECK(borrowed.equals(copy.view()));
        CHECK(copy.view().equals(borrowed));
        CHECK(borrowed.hash() == copy.hash());
        for (const auto &view : {data.value(), data.delta_value(MIN_ST)})
        {
            const Value detached{view};
            CHECK(view.equals(detached.view()));
            CHECK(detached.view().equals(view));
            CHECK(view.hash() == detached.hash());
        }
    };
    check.operator()<Owned<Int>, Int>();
    check.operator()<SharedKeyBundle, KeyBundle>();
    check.operator()<OwnedKeyBundle, SharedKeyBundle>();
    check.operator()<SharedKeyBundle, OwnedKeyBundle>();
}

TEST_CASE("A missing plain field stays distinct from an empty handle in a wrapped dictionary",
          "[key_storage_transparency]")
{
    using Plain = UnNamedTSB<Field<"y", TS<Int>>, Field<"x", TS<Int>>>;
    using Wrapped = UnNamedTSB<Field<"y", TS<Int>>, Field<"x", TS<Owned<Int>>>>;
    const auto *target = ts_type<TSD<Int, Wrapped>>();
    TSOutput source{ts_type<TSD<Owned<Int>, Plain>>()};
    TSOutput peer{target};
    const auto key = make_key_value<Owned<Int>>(1);
    const Value lookup{Int{1}};
    const Value y{Int{42}};
    const Value empty{key.binding()};
    auto from = source.data_view();
    auto to = peer.data_view();
    auto plain = from.as_dict().begin_mutation(MIN_ST).at(key.view());
    auto wrapped = to.as_dict().begin_mutation(MIN_ST).at(lookup.view());
    REQUIRE(plain.indexed_child_at(0).begin_mutation(MIN_ST).copy_value_from(y.view()));
    REQUIRE(wrapped.indexed_child_at(0).begin_mutation(MIN_ST).copy_value_from(y.view()));
    const auto data = source.view(MIN_ST).binding_for(*target).data_view();
    const Value missing{data.value()};
    CHECK(data.value().equals(missing.view()));
    CHECK(missing.view().equals(data.value()));
    CHECK(data.value().hash() == missing.hash());
    CHECK(missing.equals(Value{to.value()}));

    REQUIRE(wrapped.indexed_child_at(1).begin_mutation(MIN_ST).copy_value_from(empty.view()));
    const Value published{to.value()};
    CHECK_FALSE(missing.equals(published));
    CHECK_FALSE(data.value().equals(published.view()));
    CHECK_FALSE(published.view().equals(data.value()));
    CHECK_FALSE(data.delta_value(MIN_ST).equals(to.delta_value(MIN_ST)));
    CHECK_FALSE(to.delta_value(MIN_ST).equals(data.delta_value(MIN_ST)));
    CHECK_FALSE(data.current_delta_value().equals(to.current_delta_value()));
    CHECK_FALSE(to.current_delta_value().equals(data.current_delta_value()));
}

TEST_CASE("Two dictionaries with the same projection compare fields in their shared consumer layout",
          "[key_storage_transparency]")
{
    using Wrapped = UnNamedTSB<Field<"y", TS<Int>>, Field<"x", TS<Owned<Int>>>>;
    using Plain = UnNamedTSB<Field<"y", TS<Int>>, Field<"x", TS<Int>>>;
    const auto key = make_key_value<Owned<Int>>(1);
    const Value empty{key.binding()};
    const auto compare = [](const ValueView &a, const ValueView &b, bool equal = true) {
        REQUIRE(a.binding() == b.binding());
        INFO(a.schema()->name());
        const Value left{a};
        const Value right{b};
        REQUIRE(left.equals(right) == equal);
        CHECK(a.equals(right.view()) == equal);
        CHECK(b.equals(left.view()) == equal);
        CHECK(a.equals(b) == equal);
        CHECK(b.equals(a) == equal);
        CHECK((a.compare(b) == std::partial_ordering::equivalent) == equal);
        CHECK((b.compare(a) == std::partial_ordering::equivalent) == equal);
        if (equal) CHECK(a.hash() == b.hash());
        CHECK(a.hash() == left.hash());
        CHECK(b.hash() == right.hash());
    };
    SECTION("proxy with a referenced scalar")
    {
        TSOutput first{ts_type<TS<Owned<Int>>>()}, second{ts_type<TS<Owned<Int>>>()};
        REQUIRE(second.view(MIN_ST).begin_mutation(MIN_ST).copy_value_from(empty.view()));
        const auto *schema = ts_type<TSD<Owned<Int>, REF<TS<Owned<Int>>>>>();
        const auto *target = ts_type<TSD<Int, TS<Int>>>();
        TSOutput lhs{schema}, rhs{schema};
        auto a = lhs.view(MIN_ST);
        auto b = rhs.view(MIN_ST);
        const auto left = a.binding_for(*target);
        const auto right = b.binding_for(*target);
        a.as_dict().begin_mutation(MIN_ST).set(key.view(), Value{TimeSeriesReference{first.view(MIN_ST)}}.view());
        b.as_dict().begin_mutation(MIN_ST).set(key.view(), Value{TimeSeriesReference{second.view(MIN_ST)}}.view());
        compare(left.data_view().value(), right.data_view().value());
        // Only the published scalar contributes a modified key.
        compare(left.data_view().delta_value(MIN_ST), right.data_view().delta_value(MIN_ST), false);
        CHECK_FALSE(left.data_view().current_delta_value().equals(right.data_view().current_delta_value()));
        CHECK_FALSE(right.data_view().current_delta_value().equals(left.data_view().current_delta_value()));
    }
    const auto verify = [&](const TSValueTypeMetaData *schema, const TSValueTypeMetaData *target,
                            const Value &value, bool sparse) {
        TSOutput lhs{schema}, rhs{schema};
        auto a = lhs.data_view();
        auto b = rhs.data_view();
        auto first = a.as_dict().begin_mutation(MIN_ST).at(key.view());
        auto second = b.as_dict().begin_mutation(MIN_ST).at(key.view());
        REQUIRE(first.indexed_child_at(0).begin_mutation(MIN_ST).copy_value_from(value.view()));
        REQUIRE(second.indexed_child_at(0).begin_mutation(MIN_ST).copy_value_from(value.view()));
        REQUIRE(second.indexed_child_at(1).begin_mutation(MIN_ST).copy_value_from(empty.view()));
        const auto left = lhs.view(MIN_ST).binding_for(*target).data_view();
        const auto right = rhs.view(MIN_ST).binding_for(*target).data_view();
        compare(left.value(), right.value());
        // A sparse list delta preserves the published ordinal, even when
        // its projected value is absent. A bundle has fixed fields.
        compare(left.delta_value(MIN_ST), right.delta_value(MIN_ST), !sparse);
        compare(left.current_delta_value(), right.current_delta_value(), !sparse);
    };
    SECTION("adapted bundle")
    {
        verify(ts_type<TSD<Owned<Int>, Wrapped>>(), ts_type<TSD<Int, Plain>>(), Value{Int{42}}, false);
    }
    SECTION("adapted named bundle read as an unnamed one")
    {
        using Named = TSB<"KeyStorageNamedQuote", Field<"y", TS<Int>>, Field<"x", TS<Owned<Int>>>>;
        verify(ts_type<TSD<Owned<Int>, Named>>(), ts_type<TSD<Int, Plain>>(), Value{Int{42}}, false);

        // The same content behind another key layout, so the two views have
        // different bindings.
        TSOutput lhs{ts_type<TSD<OwnedKeyBundle, Named>>()}, rhs{ts_type<TSD<SharedKeyBundle, Named>>()};
        const auto owned_key = make_key_value<OwnedKeyBundle>(1);
        const auto shared_key = make_key_value<SharedKeyBundle>(1);
        auto a = lhs.data_view();
        auto b = rhs.data_view();
        auto first = a.as_dict().begin_mutation(MIN_ST).at(owned_key.view());
        auto second = b.as_dict().begin_mutation(MIN_ST).at(shared_key.view());
        REQUIRE(first.indexed_child_at(0).begin_mutation(MIN_ST).copy_value_from(Value{Int{42}}.view()));
        REQUIRE(second.indexed_child_at(0).begin_mutation(MIN_ST).copy_value_from(Value{Int{42}}.view()));
        REQUIRE(second.indexed_child_at(1).begin_mutation(MIN_ST).copy_value_from(empty.view()));
        const auto *target = ts_type<TSD<KeyBundle, Plain>>();
        const auto left = lhs.view(MIN_ST).binding_for(*target).data_view();
        const auto right = rhs.view(MIN_ST).binding_for(*target).data_view();
        CHECK(Value{left.value()}.equals(Value{right.value()}));
        CHECK(left.value().equals(right.value()));
        CHECK(right.value().equals(left.value()));
        CHECK(left.value().hash() == right.value().hash());
    }
    SECTION("adapted fixed list")
    {
        verify(ts_type<TSD<Owned<Int>, TSL<TS<Owned<Int>>, 2>>>(), ts_type<TSD<Int, TSL<TS<Int>, 2>>>(),
               make_key_value<Owned<Int>>(42), true);
    }
}

TEST_CASE("Adapted dictionaries reject empty window samples before plain capture or replay",
          "[key_storage_transparency]")
{
    const auto key = make_key_value<Owned<Int>>(1);
    const Value empty{key.binding()};
    auto *target = ts_type<TSD<Int, TSW<Int, 2, 1>>>();
    auto *producer = ts_type<TSD<Owned<Int>, TSW<Owned<Int>, 2, 1>>>();
    SECTION("count window") {}
    SECTION("duration window")
    {
        auto &registry = TypeRegistry::instance();
        const auto duration = [&](const TSValueTypeMetaData *dict) {
            return registry.tsd(dict->key_type(), registry.tsw_duration(dict->element_ts()->value_type, MIN_TD * 2));
        };
        target = duration(target);
        producer = duration(producer);
    }
    TSOutput source{producer};
    TSInput input{TSInputBuilderFactory::checked_builder_for(*target, TSEndpointSchema::peered(target))};
    auto in = input.view(nullptr, MIN_ST);
    in.bind_output(source.view(MIN_ST));
    auto from = source.data_view();
    auto child = from.as_dict().begin_mutation(MIN_ST).at(key.view());
    child.as_window().begin_mutation(MIN_ST).push(empty.view());
    const auto data = source.view(MIN_ST).binding_for(*target).data_view();
    CHECK_THROWS_AS(Value{data.value()}, std::invalid_argument);
    CHECK_THROWS_AS(Value{data.delta_value(MIN_ST)}, std::invalid_argument);
    CHECK_THROWS_AS(Value{data.current_delta_value()}, std::invalid_argument);
    CHECK_THROWS_AS(capture_delta(in), std::invalid_argument);
    CHECK_THROWS_AS(capture_current_delta(in), std::invalid_argument);
    TSInput sampled{TSInputBuilderFactory::checked_builder_for(*target, TSEndpointSchema::peered(target))};
    const auto later = MIN_ST + MIN_TD;
    auto held = sampled.view(nullptr, later);
    held.bind_output_sampled(source.view(later), later);
    CHECK_THROWS_AS(capture_delta(held), std::invalid_argument);
    CHECK_THROWS_AS(Value{held.value()}, std::invalid_argument);

    // A subsequent representable change still captures and replays.
    const auto next = later + MIN_TD;
    child.as_window().begin_mutation(next).push(make_key_value<Owned<Int>>(42).view());
    const auto change = capture_delta(input.view(nullptr, next));
    TSOutput replay{target};
    auto out = replay.view(next);
    apply_delta(out, change.view());
    CHECK(out.as_dict().at(Value{Int{1}}.view()).value().as_list().at(0).checked_as<Int>() == 42);
    CHECK_THROWS_AS(capture_current_delta(input.view(nullptr, next)), std::invalid_argument);
    const auto eviction = next + MIN_TD;
    child.as_window().begin_mutation(eviction).push(make_key_value<Owned<Int>>(43).view());
    CHECK_THROWS_AS(capture_delta(input.view(nullptr, eviction)), std::invalid_argument);
    const auto snapshot = capture_current_delta(input.view(nullptr, eviction));
    auto restored = replay.view(eviction);
    apply_delta(restored, snapshot.view());
    CHECK(restored.as_dict().at(Value{Int{1}}.view()).value().as_list().at(1).checked_as<Int>() == 43);
}

TEST_CASE("Key projections keep enclosing slot lifetime through the removal cycle only",
          "[key_storage_transparency]")
{
    const auto check = []<typename From, typename To>(bool forwarded) {
        TSOutput outer{schema_descriptor<TSD<Int, From>>::ts_meta()};
        const Value index{Int{3}};
        const auto key = make_key_value<Owned<Int>>(7);
        auto container = outer.view(MIN_ST);
        {
            auto position = container.as_dict().begin_mutation(MIN_ST).at(index.view());
            if constexpr (std::is_same_v<From, TSS<Owned<Int>>>)
                REQUIRE(position.as_set().begin_mutation(MIN_ST).add(key.view()));
            else
                position.as_dict().begin_mutation(MIN_ST).set(key.view(), index.view());
        }
        TSOutput forwarding{TSEndpointSchema::peered(schema_descriptor<From>::ts_meta())};
        const auto direct = container.as_dict().at(index.view());
        if (forwarded) { forwarding.view(MIN_ST).bind_forwarding_target(direct); }
        const auto child = forwarded ? forwarding.view(MIN_ST) : direct.borrowed_ref();
        const auto *schema = schema_descriptor<To>::ts_meta();
        if (forwarded)
        {
            check_forwarding_refusal(child, schema);
            return;
        }
        const auto projected = child.binding_for(*schema);
        TSInput input{TSInputBuilderFactory::checked_builder_for(*schema, TSEndpointSchema::peered(schema))};
        input.view(nullptr, MIN_ST).bind_output(child);
        const auto removed = MIN_ST + MIN_TD;
        auto next = outer.view(removed);
        REQUIRE(next.as_dict().begin_mutation(removed).erase(index.view()));
        REQUIRE(projected.view(removed).valid());
        REQUIRE(input.view(nullptr, removed).valid());
        CHECK_FALSE(projected.view(removed + MIN_TD).valid());
        CHECK_FALSE(input.view(nullptr, removed + MIN_TD).valid());
        if constexpr (!std::is_same_v<From, TSS<Owned<Int>>>)
        {
            auto expired = projected.view(removed + MIN_TD);
            CHECK_FALSE(expired.as_dict().key_set().valid());
        }
    };
    for (const bool forwarded : {false, true})
    {
        CAPTURE(forwarded);
        check.operator()<TSS<Owned<Int>>, TSS<Int>>(forwarded);
        check.operator()<TSD<Owned<Int>, TS<Int>>, TSD<Int, TS<Int>>>(forwarded);
    }
}

TEST_CASE("Key projection clocks follow quiet restore without a fresh bind",
          "[key_storage_transparency][checkpoint]")
{
    TSOutput set{schema_descriptor<TSS<Int>>::ts_meta()};
    TSOutput dict{schema_descriptor<TSD<Int, TS<Int>>>::ts_meta()};
    const Value key{Int{1}};
    auto sv = set.view(MIN_ST);
    auto dv = dict.view(MIN_ST);
    REQUIRE(sv.as_set().begin_mutation(MIN_ST).add(key.view()));
    dv.as_dict().begin_mutation(MIN_ST).set(key.view(), key.view());
    const auto later = MIN_ST + MIN_TD;
    auto updated = dict.view(later);
    updated.as_dict().begin_mutation(later).set(key.view(), Value{Int{2}}.view());
    const auto set_live = capture_ts_checkpoint(set.data_view());
    const auto dict_live = capture_ts_checkpoint(dict.data_view());
    TSOutput restored_set{schema_descriptor<TSS<Int>>::ts_meta()};
    TSOutput restored_dict{schema_descriptor<TSD<Int, TS<Int>>>::ts_meta()};
    const auto s = restored_set.view(MIN_ST).binding_for(*schema_descriptor<TSS<Owned<Int>>>::ts_meta());
    const auto d = restored_dict.view(MIN_ST).binding_for(*schema_descriptor<TSD<Owned<Int>, TS<Int>>>::ts_meta());
    REQUIRE(s.data_view().last_modified_time() == MIN_DT);
    REQUIRE(d.data_view().last_modified_time() == MIN_DT);
    const auto data = d.data_view();
    REQUIRE(data.as_dict().key_set().last_modified_time() == MIN_DT);
    restore_ts_checkpoint(restored_set.data_view(), set_live);
    restore_ts_checkpoint(restored_dict.data_view(), dict_live);
    CHECK(s.data_view().modified(MIN_ST));
    CHECK(d.data_view().modified(later));
    CHECK(data.as_dict().key_set().last_modified_time() == MIN_ST);
    current_delta_checks::check(s.data_view(), later);
    current_delta_checks::check(data, later);
    current_delta_checks::check(data.as_dict().key_set().base(), later);
}

namespace
{
    using BaseKey = NominalBundle<"storage_category", "BaseKey", true,
                                  BundleParents<>, BundleArguments<>, Field<"id", Int>>;
    using LeafKey = NominalBundle<"storage_category", "LeafKey", false,
                                  BundleParents<BaseKey>, BundleArguments<>, Field<"id", Int>, Field<"name", Str>>;

    Value leaf_key(Int id)
    {
        BundleBuilder builder{ValuePlanFactory::instance().type_for(scalar_descriptor<LeafKey>::value_meta())};
        builder.set("id", Value{id});
        builder.set("name", Value{Str{"child"}});
        return builder.build();
    }

    struct EmitLeafKey
    {
        static void eval(In<"step", TS<Int>> step, Out<TSD<Owned<BaseKey>, TS<Int>>> out)
        {
            auto edit = out.begin_mutation(out.evaluation_time());
            const auto key = leaf_key(step.value());
            edit.set(key.view(), Value{step.value()}.view());
        }
    };

    struct WatchLeafKey
    {
        using Input = In<"d", TSD<BaseKey, TS<Int>>, InputActivity::Passive, InputValidity::Unchecked>;
        static void start(Input d) { d.base().make_key_active(leaf_key(2).view()); }
        static void eval(Input d, Out<TS<Int>> out)
        {
            const auto key = leaf_key(2);
            out.set(d.TSDInputView::at(key.view()).value().checked_as<Int>());
        }
    };

    struct WatchLeafGraph
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> step)
        {
            return wire<WatchLeafKey>(w, wire<EmitLeafKey>(w, step));
        }
    };

    template <typename Leaf>
    struct EmitLeafValue
    {
        static void eval(In<"step", TS<Int>> step, Out<TSD<Owned<Int>, TS<Leaf>>> out)
        {
            const auto key = make_key_value<Owned<Int>>(1);
            auto edit = out.begin_mutation(out.evaluation_time());
            // -1 removes membership, -2 withdraws only the child, 0 creates a member.
            if (step.value() == -1) { static_cast<void>(edit.erase(key.view())); }
            else if (step.value() == 0) { static_cast<void>(edit.at(key.view())); }
            else if (step.value() == -2)
            {
                auto child = edit.at(key.view());
                static_cast<void>(child.begin_mutation(out.evaluation_time()).invalidate());
            }
            else { edit.set(key.view(), leaf_key(step.value()).view()); }
        }
    };

    struct ReadBaseValue
    {
        static void eval(In<"d", TSD<Int, TS<BaseKey>>> d, Out<TS<Int>> out)
        {
            if (!d.contains(Int{1})) { out.set(Int{-1}); return; }
            const auto child = d.TSDInputView::at(Value{Int{1}}.view());
            if (!child.valid()) { out.set(Int{0}); return; }
            out.set(child.value().concrete().as_bundle().at(0).checked_as<Int>());
        }
    };

    template <typename Leaf>
    struct UpcastGraph
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> step)
        {
            return wire<ReadBaseValue>(w, wire<EmitLeafValue<Leaf>>(w, step));
        }
    };
}

TEST_CASE("Polymorphic key projections and builders respect graph and external plans", "[key_storage_transparency]")
{
    const auto *base = scalar_descriptor<BaseKey>::value_meta();
    const auto leaf = leaf_key(5);
    const auto *source_schema = schema_descriptor<TSD<Owned<BaseKey>, TS<Owned<BaseKey>>>>::ts_meta();
    const auto *target_schema = schema_descriptor<TSD<BaseKey, TS<BaseKey>>>::ts_meta();
    const auto *set_source = schema_descriptor<TSS<BaseKey>>::ts_meta();
    const auto *set_target = schema_descriptor<TSS<Owned<BaseKey>>>::ts_meta();
    const auto *proxy_schema = schema_descriptor<TSD<BaseKey, REF<TS<Owned<BaseKey>>>>>::ts_meta();
    const auto *owned_leaf = scalar_descriptor<Owned<LeafKey>>::value_meta();
    const auto snapshot = TypeRealizationSnapshot::capture(TypeRegistry::instance(),
        {.polymorphic_compound_storage = PolymorphicCompoundStoragePolicy::Pooled});
    TypeRealizationScope realization{snapshot.get()};
    const auto wrapped = Value{snapshot->type_for(owned_leaf), leaf.view()};
    REQUIRE(snapshot->type_for(base) != snapshot->graph_type_for(base));
    const GraphValueRealizationScope graph_storage;
    TSOutput dict{source_schema};
    TSOutput set{set_source};
    auto output = dict.view(MIN_ST);
    auto sv = set.view(MIN_ST);
    auto projected = output.binding_for(*target_schema);
    auto set_view = sv.binding_for(*set_target);
    auto proxy = output.binding_for(*proxy_schema);
    REQUIRE(sv.as_set().begin_mutation(MIN_ST).add(wrapped.view()));
    output.as_dict().begin_mutation(MIN_ST).set(leaf.view(), leaf.view());
    const auto data = projected.data_view();
    const auto sd = set_view.data_view();
    const auto pd = proxy.data_view();
    REQUIRE(sd.as_set().contains(leaf.view()));
    REQUIRE(data.as_dict().contains(wrapped.view()));
    REQUIRE(pd.as_dict().contains(leaf.view()));
    CHECK(pd.as_dict().key_set().contains(wrapped.view()));
    const Value stored{data.value()};
    REQUIRE(stored.as_map().size() == 1);
    const auto item = *stored.as_map().items().begin();
    CHECK(item.second.concrete().as_bundle().at(0).checked_as<Int>() == 5);
    const Value changes{data.delta_value(MIN_ST)};
    CHECK(changes.as_bundle().at(1).as_map().size() == 1);
    const Value additions{sd.delta_value(MIN_ST)};
    CHECK(additions.as_bundle().at(0).as_set().size() == 1);
    const auto later = MIN_ST + MIN_TD;
    REQUIRE(output.as_dict().begin_mutation(later).erase(wrapped.view()));
    REQUIRE(sv.as_set().begin_mutation(later).remove(leaf.view()));
    CHECK(data.as_dict().find_stored_slot(leaf.view()) != TS_DATA_NO_CHILD_ID);
    const Value removed{data.delta_value(later)};
    CHECK(removed.as_bundle().at(0).as_set().size() == 1);
    const Value set_removed{sd.delta_value(later)};
    CHECK(set_removed.as_bundle().at(1).as_set().size() == 1);
}

// hgraph#2168: the modified map's key_set() holds the modified keys, and detaches to an owning
// Set (never a graph-local binding) for a polymorphic key held in pooled graph storage.
TEST_CASE("A polymorphic key's modified key set detaches to an owning set under graph storage",
          "[key_storage_transparency][dict_delta]")
{
    enum class Reader { Slot, KeyProjection, Proxy };
    const auto reader = GENERATE(Reader::Slot, Reader::KeyProjection, Reader::Proxy);
    CAPTURE(static_cast<int>(reader));

    const auto *base = scalar_descriptor<BaseKey>::value_meta();
    const auto *source_schema = schema_descriptor<TSD<Owned<BaseKey>, TS<Int>>>::ts_meta();
    const auto *target_schema = schema_descriptor<TSD<BaseKey, TS<Int>>>::ts_meta();
    const auto *proxy_schema = schema_descriptor<TSD<BaseKey, REF<TS<Int>>>>::ts_meta();
    // The concrete alternatives must be registered before the snapshot is captured.
    const auto one = leaf_key(1);
    const auto two = leaf_key(2);
    static_cast<void>(scalar_descriptor<Owned<LeafKey>>::value_meta());
    const auto snapshot = TypeRealizationSnapshot::capture(TypeRegistry::instance(),
        {.polymorphic_compound_storage = PolymorphicCompoundStoragePolicy::Pooled});
    TypeRealizationScope realization{snapshot.get()};
    REQUIRE(snapshot->type_for(base) != snapshot->graph_type_for(base));
    const GraphValueRealizationScope graph_storage;

    const Value initial{Int{10}}, updated{Int{20}};
    const auto t1 = MIN_ST;
    const auto t2 = t1 + MIN_TD;

    TSOutput dict{source_schema};
    auto output = dict.view(t1);
    std::optional<std::remove_cvref_t<decltype(output.binding_for(*target_schema))>> projected;
    if (reader == Reader::KeyProjection) { projected.emplace(output.binding_for(*target_schema)); }
    else if (reader == Reader::Proxy) { projected.emplace(output.binding_for(*proxy_schema)); }
    {
        auto edit = output.as_dict().begin_mutation(t1);
        edit.set(one.view(), initial.view());
        edit.set(two.view(), initial.view());
    }
    output.as_dict().begin_mutation(t2).set(one.view(), updated.view());

    const auto check = [&](const TSDataView &data) {
        const auto modified = data.as_dict().delta_value(t2).as_bundle().at("modified").as_map();
        const auto key_set  = modified.key_set();
        // A polymorphic key is probed by content: a lookup by a differently-bound view is not the contract here.
        const auto id_of = [](const ValueView &key) { return key.concrete().as_bundle().at("id").checked_as<Int>(); };
        std::set<Int> modified_ids, key_set_ids;
        for (const auto key : modified.keys()) { modified_ids.insert(id_of(key)); }
        for (const auto key : key_set) { key_set_ids.insert(id_of(key)); }
        CHECK(key_set.size() == modified_ids.size());
        CHECK(key_set_ids == modified_ids);
        if (reader != Reader::Proxy) { REQUIRE(modified_ids == std::set<Int>{1}); }

        // Detach: an owning Value, never a graph-local binding, equal to a set built outside the graph.
        const Value copied{key_set};
        CHECK(copied.binding() == value_owning_type(copied.binding()));
        CHECK(copied.as_set().size() == modified_ids.size());
        if (reader != Reader::Proxy)
        {
            SetBuilder builder{compact_element_binding(copied.binding())};
            REQUIRE(builder.insert(one.view()));
            const Value external = builder.build();
            CHECK(copied.view().equals(external.view()));
            CHECK(copied.view().hash() == external.view().hash());
        }
    };
    if (projected) { check(projected->data_view()); }
    else { check(output.data_view()); }
}

TEST_CASE("Derived key notifications wake the declared key and nominal value upcasts rekey the dictionary",
          "[key_storage_transparency]")
{
    static_cast<void>(scalar_descriptor<LeafKey>::value_meta());
    stdlib::register_standard_operators();
    CHECK_OUTPUT(testing::eval_node<WatchLeafGraph>(values<Int>(1, 2, 3)), values<Int>(none, 2, none));
    CHECK_OUTPUT(testing::eval_node<UpcastGraph<LeafKey>>(values<Int>(0, -1, 0, 4, -2, 5, -1)),
                 values<Int>(0, -1, 0, 4, 0, 5, -1));
    CHECK_OUTPUT(testing::eval_node<UpcastGraph<Owned<LeafKey>>>(values<Int>(4, 5, -1)), values<Int>(4, 5, -1));
}

TEST_CASE("Dictionary proxies preserve live and sampled link bindings through another projection",
          "[key_storage_transparency][reference]")
{
    const auto check = []<typename Payload>() {
        using Source = TSD<Owned<Int>, REF<TS<Payload>>>;
        using Plain = TSD<Int, TS<Payload>>;
        using Projected = TSD<Owned<Int>, TS<Payload>>;
        TSOutput target{schema_descriptor<TS<Payload>>::ts_meta()};
        TSOutput refs{schema_descriptor<Source>::ts_meta()};
        const auto wrapped = make_key_value<Owned<Int>>(1);
        const Value plain{Int{1}};
        const auto value = make_key_value<Payload>(42);
        REQUIRE(target.view(MIN_ST).begin_mutation(MIN_ST).copy_value_from(value.view()));
        const auto now = MIN_ST + MIN_TD;
        auto source = refs.view(now);
        const auto proxy = source.binding_for(*schema_descriptor<Plain>::ts_meta());
        const auto projected = proxy.view(now).binding_for(*schema_descriptor<Projected>::ts_meta());
        const Value ref{TimeSeriesReference{target.view(now)}};
        source.as_dict().begin_mutation(now).set(wrapped.view(), ref.view());
        const auto verify = [&](const TSDataView &data, const Value &key) {
            const auto verify_map = [&](const ValueView &map) {
                const auto item = map.as_map().at(key.view());
                REQUIRE(item.binding() == value.view().concrete().binding());
                CHECK(item.equals(value.view().concrete()));
                CHECK_NOTHROW(map.hash());
                CHECK_NOTHROW(map.to_string());
                const Value copy{map};
                CHECK(copy.as_map().at(key.view()).concrete().equals(item));
            };
            verify_map(data.value());
            verify_map(data.delta_value(now).as_bundle().at(1));
        };
        verify(proxy.data_view(), plain);
        verify(projected.data_view(), wrapped);
    };
    check.operator()<Owned<Int>>();
    check.operator()<SharedKeyBundle>();
}

TEST_CASE("A captured unset child withdraws its plain payload but retains dictionary membership",
          "[key_storage_transparency]")
{
    const auto *schema = schema_descriptor<TSD<Int, TS<Int>>>::ts_meta();
    TSOutput source{schema_descriptor<TSD<Owned<Int>, TS<Owned<Int>>>>::ts_meta()};
    TSInput input{TSInputBuilderFactory::checked_builder_for(*schema, TSEndpointSchema::peered(schema))};
    input.view(nullptr, MIN_ST).bind_output(source.view(MIN_ST));
    TSOutput replay{schema};
    TSOutput observed{schema};
    const auto key = make_key_value<Owned<Int>>(1);
    const Value lookup{Int{1}};
    const auto publish = [&](DateTime now, const Value &value) {
        auto from = source.view(now);
        from.as_dict().begin_mutation(now).set(key.view(), value.view());
        const auto delta = capture_delta(input.view(nullptr, now));
        auto to = replay.view(now);
        apply_delta(to, delta.view());
        auto mirror = observed.view(now);
        apply_observed_delta(mirror, delta.view());
        REQUIRE(to.as_dict().contains(lookup.view()));
        REQUIRE(mirror.as_dict().contains(lookup.view()));
        const auto published = to.as_dict().at(lookup.view()).valid();
        CHECK(mirror.as_dict().at(lookup.view()).valid() == published);
        return published;
    };
    REQUIRE(publish(MIN_ST, make_key_value<Owned<Int>>(42)));
    CHECK_FALSE(publish(MIN_ST + MIN_TD, Value{key.binding()}));
    CHECK(publish(MIN_ST + 2 * MIN_TD, make_key_value<Owned<Int>>(7)));
}

TEST_CASE("An unset key rejects the whole replacement before a valid key can publish",
          "[key_storage_transparency]")
{
    const auto valid = make_key_value<Owned<Int>>(1);
    const Value unset{valid.binding()};
    const Value old{Int{2}};
    const Value payload{Int{42}};
    enum class Replacement { Apply, Copy, Move };
    for (auto mode : {Replacement::Apply, Replacement::Copy, Replacement::Move})
    {
        CAPTURE(mode);
        SetBuilder set{valid.binding()};
        MapBuilder map{valid.binding(), payload.binding()};
        for (const auto *key : {&valid, &unset})
        {
            set.insert_copy(key->view().data());
            map.set_item_copy(key->view().data(), payload.view().data());
        }
        Value keys = set.build();
        Value values = map.build();
        TSOutput set_out{schema_descriptor<TSS<Int>>::ts_meta()};
        TSOutput dict_out{schema_descriptor<TSD<Int, TS<Int>>>::ts_meta()};
        auto initial_set = set_out.view(MIN_ST);
        auto initial_dict = dict_out.view(MIN_ST);
        REQUIRE(initial_set.as_set().begin_mutation(MIN_ST).add(old.view()));
        initial_dict.as_dict().begin_mutation(MIN_ST).set(old.view(), old.view());
        const auto now = MIN_ST + MIN_TD;
        auto s = set_out.view(now);
        auto d = dict_out.view(now);
        if (mode == Replacement::Apply)
        {
            CHECK_THROWS_AS(apply_current_value(s, keys.view()), std::invalid_argument);
            CHECK_THROWS_AS(apply_current_value(d, values.view()), std::invalid_argument);
        }
        else if (mode == Replacement::Copy)
        {
            CHECK_THROWS_AS(s.begin_mutation(now).copy_value_from(keys.view()), std::invalid_argument);
            CHECK_THROWS_AS(d.as_dict().begin_mutation(now).copy_value_from(values.view()), std::invalid_argument);
        }
        else
        {
            CHECK_THROWS_AS(s.begin_mutation(now).move_value_from(std::move(keys)), std::invalid_argument);
            CHECK_THROWS_AS(d.as_dict().begin_mutation(now).move_value_from(std::move(values)), std::invalid_argument);
        }
        CHECK_FALSE(s.modified());
        CHECK_FALSE(d.modified());
        CHECK(s.as_set().size() == 1);
        CHECK(s.as_set().contains(old.view()));
        CHECK(d.as_dict().size() == 1);
        CHECK(d.as_dict().at(old.view()).value().checked_as<Int>() == 2);
    }
}

namespace
{
    enum GrowingRoute : Int
    {
        Direct, Fixed, SingleRef, ChainedRef, MixedRef, ListField, BundleField, DictValue, Relay,
        Reordered, ReorderedRef
    };

    template <typename Key, bool Dict>
    struct GrowingShapes
    {
        using List = TSL<std::conditional_t<Dict, TSD<Key, TS<Int>>, TSS<Key>>>;
        using Mixed = UnNamedTSB<Field<"x", REF<TS<Int>>>, Field<"items", List>>;
        using ObservedMixed = UnNamedTSB<Field<"x", TS<Int>>, Field<"items", List>>;
        using Bundle = UnNamedTSB<Field<"items", List>>;
        using RefBundle = UnNamedTSB<Field<"items", REF<List>>>;
        using RefItems = UnNamedTSB<Field<"x", TS<Int>>, Field<"items", REF<List>>>;
        using ItemsFirst = UnNamedTSB<Field<"items", List>, Field<"x", TS<Int>>>;

        template <typename Shape>
        struct Emit
        {
            static void eval(In<"step", TS<Int>> step, Out<Shape> out)
            {
                auto &&list = [&]() -> decltype(auto) {
                    if constexpr (std::same_as<Shape, List>) { return (out); }
                    else if constexpr (std::same_as<Shape, Mixed> || std::same_as<Shape, ObservedMixed>)
                        return out.template field<"items">();
                    else { return out[0]; }
                }();
                list.resize(1);
                auto item = list[0];
                auto edit = item.begin_mutation(out.evaluation_time());
                const auto key = make_key_value<Key>(step.value());
                if constexpr (Dict) { edit.set(key.view(), Value{step.value()}.view()); }
                else { static_cast<void>(edit.add(key.view())); }
            }
        };

        template <typename Source, typename Shape = REF<Source>>
        struct Designate
        {
            static void eval(In<"source", Source> source, Out<Shape> out)
            {
                const TimeSeriesReference ref{source.base().bound_output()};
                if constexpr (std::same_as<Shape, TSL<REF<List>, 1>>) { out[0].set(ref); }
                else if constexpr (std::same_as<Shape, RefBundle> || std::same_as<Shape, RefItems>)
                    out.template field<"items">().set(ref);
                else if constexpr (std::same_as<Shape, TSD<Int, REF<List>>>)
                {
                    auto edit = out.begin_mutation(out.evaluation_time());
                    edit.set(Value{Int{1}}.view(), Value{ref}.view());
                }
                else { out.set(ref); }
            }
        };

        struct RelayRef
        {
            static void eval(In<"ref", REF<List>> ref, Out<REF<List>> out) { out.set(ref.base().reference()); }
        };

        template <typename Shape>
        struct Read
        {
            static void eval(In<"items", Shape> input, Out<TS<Int>> out)
            {
                auto read = [&](const TSInputView &list) {
                    auto item = list.indexed_child_at(0);
                    const auto key = make_key_value<Key>(1);
                    if constexpr (Dict) { out.set(item.as_dict().contains(key.view())); }
                    else { out.set(item.as_set().contains(key.view())); }
                };
                if constexpr (std::same_as<Shape, List>) { read(input.base()); }
                else if constexpr (std::same_as<Shape, TSD<Int, List>>)
                {
                    read(input.base().as_dict().at(Value{Int{1}}.view()));
                }
                else if constexpr (std::same_as<Shape, ObservedMixed>) { read(input.base().indexed_child_at(1)); }
                else { read(input.base().indexed_child_at(0)); }
            }
        };
    };

    template <typename From, typename To, bool Dict>
    struct GrowingEdge
    {
        using A = GrowingShapes<From, Dict>;
        using B = GrowingShapes<To, Dict>;
        using List = typename A::List;
        using Target = typename B::List;

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> step, Scalar<"route", Int> route)
        {
            using Reader = typename B::template Read<Target>;
            using FixedReader = typename B::template Read<TSL<Target, 1>>;
            if (route.value() == Fixed)
                return wire<FixedReader>(w, wire<typename A::template Emit<TSL<List, 1>>>(w, step));
            if (route.value() == MixedRef)
            {
                using Mixed = typename A::Mixed;
                auto bundle = wire<typename A::template Emit<Mixed>>(w, step);
                auto ref = wire<typename A::template Designate<Mixed>>(w, bundle);
                return wire<typename B::template Read<typename B::ObservedMixed>>(w, ref);
            }

            // Field reordering is resolved by name for erased ports.
            using ReorderedReader = typename B::template Read<typename B::ItemsFirst>;
            if (route.value() == Reordered)
            {
                auto source = wire<typename A::template Emit<typename A::ObservedMixed>>(w, step);
                return wire<ReorderedReader>(w, Port<void>{w, source.erased()});
            }
            auto list = wire<typename A::template Emit<List>>(w, step);
            switch (route.value())
            {
                case ReorderedRef:
                {
                    auto source = wire<typename A::template Designate<List, typename A::RefItems>>(w, list);
                    return wire<ReorderedReader>(w, Port<void>{w, source.erased()});
                }
                case Direct: return wire<Reader>(w, list);
                case ListField:
                    return wire<FixedReader>(w, wire<typename A::template Designate<List, TSL<REF<List>, 1>>>(w, list));
                case BundleField:
                    return wire<typename B::template Read<typename B::Bundle>>(
                        w, wire<typename A::template Designate<List, typename A::RefBundle>>(w, list));
                case DictValue:
                    return wire<typename B::template Read<TSD<Int, Target>>>(
                        w, wire<typename A::template Designate<List, TSD<Int, REF<List>>>>(w, list));
            }
            auto ref = wire<typename A::template Designate<List>>(w, list);
            if (route.value() == ChainedRef)
                return wire<Reader>(w, wire<typename A::template Designate<REF<List>>>(w, ref));
            if (route.value() == Relay) { return wire<Reader>(w, wire<typename B::RelayRef>(w, ref)); }
            return wire<Reader>(w, ref);
        }
    };

    template <typename Key, typename Other, bool Dict>
    void check_growing_edges()
    {
        for (Int route : {Direct, Fixed, SingleRef, ChainedRef, MixedRef, ListField, BundleField, DictValue, Relay,
                          Reordered, ReorderedRef})
        {
            CAPTURE(route, Dict);
            CHECK_OUTPUT((testing::eval_node<GrowingEdge<Key, Key, Dict>>(values<Int>(1), route)), values<Int>(1));
            CHECK_THROWS_WITH((testing::eval_node<GrowingEdge<Key, Other, Dict>>(values<Int>(1), route)),
                              Catch::Matchers::ContainsSubstring(route == Reordered || route == ReorderedRef
                                  ? "wire<T>: erased port schema" : "wire<T>: unsupported growing-list key layout from '") &&
                              Catch::Matchers::ContainsSubstring("' to '") &&
                              Catch::Matchers::ContainsSubstring("Owned[int]"));
        }
        using A = GrowingShapes<Key, Dict>;
        using B = GrowingShapes<Other, Dict>;
        const auto *target = ts_type<typename B::ItemsFirst>();
        for (const auto *source : {ts_type<typename A::ObservedMixed>(), ts_type<typename A::RefItems>()})
        {
            CHECK(TSOutput::binding_compatible(source, *ts_type<typename A::ItemsFirst>()));
            CHECK_FALSE(TSOutput::binding_compatible(source, *target));
            auto &registry = TypeRegistry::instance();
            CHECK_FALSE(TSOutput::binding_compatible(registry.ref(source), *target));
            CHECK_FALSE(TSOutput::binding_compatible(registry.tsd(scalar_descriptor<Int>::value_meta(), source),
                                                     *registry.tsd(scalar_descriptor<Int>::value_meta(), target)));
        }
    }
}

TEST_CASE("Growing lists require the same key layouts through every REF route", "[key_storage_transparency]")
{
    check_growing_edges<Int, Owned<Int>, false>();
    check_growing_edges<Owned<Int>, Int, false>();
    check_growing_edges<Int, Owned<Int>, true>();
    check_growing_edges<Owned<Int>, Int, true>();
}

TEST_CASE("Runtime binding refuses growing-list key conversions through a REF", "[key_storage_transparency]")
{
    using From = REF<TSL<TSS<Owned<Int>>>>;
    using To = REF<TSL<TSS<Int>>>;
    TSOutput source{ts_type<From>()};
    CHECK_FALSE(TSOutput::binding_compatible(source.schema(), *ts_type<To>()));
    CHECK_THROWS_AS(source.view().binding_for(*ts_type<To>()), std::invalid_argument);

    // A REF inside the growing list also has a common token layout.
    using SetFrom = TSL<REF<TSS<Owned<Int>>>>;
    using SetTo = TSL<REF<TSS<Int>>>;
    TSOutput sets{ts_type<SetFrom>()};
    CHECK_FALSE(TSOutput::binding_compatible(sets.schema(), *ts_type<SetTo>()));
    CHECK_THROWS_AS(sets.view().binding_for(*ts_type<SetTo>()), std::invalid_argument);

    using InnerFrom = TSL<REF<TSD<Owned<Int>, TS<Int>>>>;
    using InnerTo = TSL<REF<TSD<Int, TS<Int>>>>;
    TSOutput inner{ts_type<InnerFrom>()};
    CHECK_FALSE(TSOutput::binding_compatible(inner.schema(), *ts_type<InnerTo>()));
    CHECK_FALSE(TSOutput::binding_compatible(inner.schema(), *ts_type<TSL<TSD<Int, TS<Int>>>>()));
    CHECK_THROWS_AS(inner.checkpoint_binding_for(inner.view(), *ts_type<InnerTo>()), std::invalid_argument);
}

TEST_CASE("Direct REF borrows tolerate a bundle named like the dereferenced target", "[key_storage_transparency]")
{
    auto &registry = TypeRegistry::instance();
    const auto *quote = registry.tsb("KeyStorageQuote", {{"px", ts_type<REF<TS<Int>>>()}});
    const auto *other = registry.tsb("KeyStorageQuote_deref", {{"other", ts_type<TS<Int>>()}});
    REQUIRE(other != quote);
    TSOutput source{registry.ref(quote)};
    const auto &requested = *ts_type<REF<UnNamedTSB<Field<"px", REF<TS<Int>>>>>>();
    const auto view = source.view();
    REQUIRE(TSOutput::binding_compatible(source.schema(), requested));
    CHECK(view.binding_for(requested).same_as(view.handle()));
    CHECK(source.checkpoint_binding_for(view, requested).same_as(view.handle()));
    CHECK_THROWS_WITH(source.restore_checkpoint_alternative(view, requested, {}, MIN_DT),
                      "checkpoint adapter restore requires a schema adaptation");
}
