// End-to-end public-wiring and runtime tests for storage-category transparency
// on TSS elements and TSD keys (hgraph#2074).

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
#include <catch2/matchers/catch_matchers_string.hpp>

#include <fmt/format.h>

#include <algorithm>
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

TEST_CASE("Forwarded map reads follow the live child layout across a switch", "[key_storage_transparency]")
{
    using Wrapped = TSD<Owned<Int>, TS<Owned<Int>>>;
    using Mixed = TSD<Owned<Int>, TS<Int>>;
    using Plain = TSD<Int, TS<Int>>;
    TSOutput first{schema_descriptor<Wrapped>::ts_meta()};
    TSOutput second{schema_descriptor<Mixed>::ts_meta()};
    TSOutput forwarding{TSEndpointSchema::peered(schema_descriptor<Wrapped>::ts_meta())};
    const auto key = make_key_value<Owned<Int>>(1);
    const Value lookup{Int{1}};
    const auto check = [&](TSOutput &producer, DateTime now, const Value &value) {
        auto from = producer.view(now);
        from.as_dict().begin_mutation(now).set(key.view(), value.view());
        forwarding.view(now).bind_forwarding_target(producer.view(now));
        const auto handle = forwarding.view(now).binding_for(*schema_descriptor<Plain>::ts_meta());
        const auto data = handle.data_view();
        const auto verify = [&](const ValueView &map) {
            const auto item = map.as_map().at(lookup.view());
            REQUIRE(item.binding() == value.binding());
            const auto *ops = specialized_view_detail::checked_map_ops(map.binding(), "forwarded map");
            REQUIRE(ops->value_view_at != nullptr);
            CHECK(ops->value_binding(ops->context, map.data()) == item.binding());
            CHECK(ops->value_at(ops->context, map.data(), lookup.view().data()) == item.data());
            CHECK(item.concrete().checked_as<Int>() == value.view().concrete().checked_as<Int>());
            CHECK_NOTHROW(map.hash());
            const Value owned{map};
            CHECK(owned.view().as_map().at(lookup.view()).concrete().checked_as<Int>() ==
                  value.view().concrete().checked_as<Int>());
        };
        verify(data.value());
        verify(data.delta_value(now).as_bundle().at(1));
    };
    check(first, MIN_ST, make_key_value<Owned<Int>>(41));
    check(second, MIN_ST + MIN_TD, Value{Int{42}});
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
    };
    check.operator()<Owned<Int>, Int>(false);
    check.operator()<Int, Owned<Int>>(false);
    check.operator()<SharedKeyBundle, KeyBundle>(false);
    check.operator()<OwnedKeyBundle, SharedKeyBundle>(false);
    check.operator()<SharedKeyBundle, OwnedKeyBundle>(true);
    check.operator()<Owned<Int>, Int>(true);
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

namespace
{
    template <typename K, bool Dict>
    using Growing = TSL<std::conditional_t<Dict, TSD<K, TS<Int>>, TSS<K>>>;

    template <typename K, bool Dict, bool Nested>
    using GrowingInput = std::conditional_t<Nested, TSL<Growing<K, Dict>, 1>, Growing<K, Dict>>;

    template <bool Nested, typename View>
    decltype(auto) growing_list(View &view)
    {
        if constexpr (Nested) { return view[0]; }
        else { return (view); }
    }

    template <typename K, bool Dict, bool Nested>
    struct GrowKeys
    {
        static void eval(In<"step", TS<Int>> step, Out<GrowingInput<K, Dict, Nested>> target)
        {
            auto &&out = growing_list<Nested>(target);
            const Int n = step.value();
            out.resize(n == 2 ? 2 : 1);
            auto item = out[n == 2 ? 1 : 0];
            const auto key = make_key_value<K>(n == 3 ? 1 : n);
            auto edit = item.begin_mutation(out.evaluation_time());
            if constexpr (Dict)
            {
                if (n == 3) { static_cast<void>(edit.erase(key.view())); }
                else { edit.set(key.view(), Value{n}.view()); }
            }
            else
            {
                if (n == 3) { static_cast<void>(edit.remove(key.view())); }
                else { static_cast<void>(edit.add(key.view())); }
            }
        }
    };

    template <typename K, bool Dict, bool Nested>
    struct ReadGrowingKeys
    {
        static void eval(In<"items", GrowingInput<K, Dict, Nested>> input, Out<TS<Int>> out)
        {
            auto &&items = growing_list<Nested>(input);
            Int sum = 0;
            for (std::size_t i = 0; i < items.size(); ++i)
            {
                auto item = items[i];
                const auto key = make_key_value<K>(static_cast<Int>(i + 1));
                if constexpr (Dict)
                {
                    if (item.TSDInputView::contains(key.view()))
                        sum += item.TSDInputView::at(key.view()).value().template checked_as<Int>();
                }
                else if (item.TSSInputView::contains(key.view())) { sum += static_cast<Int>(i + 1); }
            }
            out.set(sum + static_cast<Int>(items.size()) * 10);
        }
    };

    template <typename From, typename To, bool Dict, bool Nested = false>
    struct GrowingGraph
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> step)
        {
            return wire<ReadGrowingKeys<To, Dict, Nested>>(w, wire<GrowKeys<From, Dict, Nested>>(w, step));
        }
    };
}

TEST_CASE("Growing lists adapt keyed elements across growth, removal and truncation", "[key_storage_transparency]")
{
    stdlib::register_standard_operators();
    const auto input = values<Int>(1, 2, 3);
    const auto expected = values<Int>(11, 23, 10);
    CHECK_OUTPUT((testing::eval_node<GrowingGraph<Owned<Int>, Int, false>>(input)), expected);
    CHECK_OUTPUT((testing::eval_node<GrowingGraph<Int, Owned<Int>, false>>(input)), expected);
    CHECK_OUTPUT((testing::eval_node<GrowingGraph<Owned<Int>, Int, true>>(input)), expected);
    CHECK_OUTPUT((testing::eval_node<GrowingGraph<Int, Owned<Int>, true>>(input)), expected);
    CHECK_OUTPUT((testing::eval_node<GrowingGraph<Owned<Int>, Int, true, true>>(input)), expected);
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
    using WrappedList = Growing<Owned<Int>, false>;
    using PlainList = Growing<Int, false>;

    template <bool Nested>
    struct SelectGrowing
    {
        using List = GrowingInput<Owned<Int>, false, Nested>;
        using Candidate = In<"a", List, InputActivity::Passive, InputValidity::Unchecked>;
        static void eval(In<"pick", TS<Int>> pick, Candidate a,
                         In<"b", List, InputActivity::Passive, InputValidity::Unchecked> b,
                         Out<REF<List>> out)
        {
            if (pick.value() == 0) { out.set(TimeSeriesReference{}); }
            else { out.set(pick.value() == 1 ? a.base().reference() : b.base().reference()); }
        }
    };

    struct SelectGrowingGraph
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> pick, Port<TS<Int>> a, Port<TS<Int>> b)
        {
            using Emit = GrowKeys<Owned<Int>, false, false>;
            auto ref = wire<SelectGrowing<false>>(w, pick, wire<Emit>(w, a), wire<Emit>(w, b));
            return wire<ReadGrowingKeys<Int, false, false>>(w, ref);
        }
    };

    struct EmitGrowingSample
    {
        static void eval(In<"key", TS<Int>> key, Out<WrappedList> out)
        {
            // Two producers can agree on the first set and differ on the second.
            out.resize(key.value() == 1 ? 1 : 2);
            for (std::size_t i = 0; i < out.size(); ++i)
            {
                auto child = out[i];
                auto edit = child.begin_mutation(out.evaluation_time());
                static_cast<void>(edit.add(make_key_value<Owned<Int>>(i == 0 ? 1 : key.value()).view()));
            }
        }
    };

    struct ObserveGrowingSample
    {
        static void eval(In<"items", PlainList, InputActivity::Active, InputValidity::Unchecked> items,
                         In<"pulse", TS<Int>>, Out<TS<Int>> out)
        {
            if (!items.valid())
            {
                REQUIRE(items.size() == 0);
                REQUIRE_FALSE(items.modified());
                out.set(-1);
                return;
            }
            REQUIRE(items.modified());
            const auto delta = capture_delta(items.base());
            const auto modified = delta.as_bundle().at(1).as_map();
            REQUIRE(modified.size() == items.size());
            Int sum = 0;
            for (std::size_t i = 0; i < items.size(); ++i)
            {
                auto child = items[i];
                REQUIRE(child.modified());
                REQUIRE(modified.contains(Value{static_cast<Int>(i)}.view()));
                for (const auto key : child.TSSInputView::values()) { sum += key.checked_as<Int>(); }
            }
            out.set(sum);
        }
    };

    struct GrowingSampleGraph
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> pick, Port<TS<Int>> a, Port<TS<Int>> b,
                                     Port<TS<Int>> pulse)
        {
            auto ref = wire<SelectGrowing<false>>(w, pick, wire<EmitGrowingSample>(w, a), wire<EmitGrowingSample>(w, b));
            return wire<ObserveGrowingSample>(w, ref, pulse);
        }
    };

    template <bool Nested>
    struct ResizeBeforePublication
    {
        static void eval(In<"publish", TS<Bool>> publish, Out<GrowingInput<Owned<Int>, false, Nested>> target)
        {
            auto &&out = growing_list<Nested>(target);
            if (!publish.value()) { out.resize(2); }
            else
            {
                auto first = out[0];
                auto edit = first.begin_mutation(out.evaluation_time());
                static_cast<void>(edit.add(make_key_value<Owned<Int>>(7).view()));
            }
        }
    };

    template <bool Nested>
    struct ObserveGrowingExtent
    {
        using Items = In<"items", GrowingInput<Int, false, Nested>, InputActivity::Active, InputValidity::Unchecked>;

        static void eval(Items input, In<"pulse", TS<Int>>, Out<TS<Int>> out)
        {
            auto &&items = growing_list<Nested>(input);
            REQUIRE(items.size() == 2);
            CHECK_FALSE(items[1].valid());
            CHECK(items.valid() == items[0].valid());
            CHECK(items.modified() == items[0].modified());
            if (items.valid()) { CHECK(items[0].TSSInputView::contains(Value{Int{7}}.view())); }
            out.set(items.valid() ? 7 : -1);
        }
    };

    template <bool Nested>
    struct GrowingExtentGraph
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> publish, Port<TS<Int>> pulse)
        {
            return wire<ObserveGrowingExtent<Nested>>(w, wire<ResizeBeforePublication<Nested>>(w, publish), pulse);
        }
    };

    template <bool Nested>
    struct ObserveSelectedExtent
    {
        using Items = In<"items", GrowingInput<Int, false, Nested>, InputActivity::Active, InputValidity::Unchecked>;

        static void eval(Items input, In<"pulse", TS<Int>>, Out<TS<Int>> out)
        {
            auto &&items = growing_list<Nested>(input);
            if (!items.valid())
            {
                CHECK_FALSE(items.modified());
                if (items.size() == 0) { CHECK_FALSE(items.size_modified().has_value()); }
                for (std::size_t i = 0; i < items.size(); ++i) { CHECK_FALSE(items[i].valid()); }
            }
            out.set(items.valid() ? -1 : static_cast<Int>(items.size()));
        }
    };

    template <bool Nested>
    struct SelectedExtentGraph
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> pick, Port<TS<Int>> live,
                                     Port<TS<Bool>> publish, Port<TS<Int>> pulse)
        {
            auto ref = wire<SelectGrowing<Nested>>(w, pick, wire<GrowKeys<Owned<Int>, false, Nested>>(w, live),
                                                   wire<ResizeBeforePublication<Nested>>(w, publish));
            return wire<ObserveSelectedExtent<Nested>>(w, ref, pulse);
        }
    };

    using MixedGrowing = UnNamedTSB<Field<"x", REF<TS<Int>>>, Field<"items", WrappedList>>;
    using PlainGrowing = UnNamedTSB<Field<"x", TS<Int>>, Field<"items", PlainList>>;

    struct ResizeMixed
    {
        static void eval(In<"n", TS<Int>> n, Out<MixedGrowing> out)
        {
            out.field<"items">().resize(n.value());
        }
    };

    struct SelectMixed
    {
        static void eval(In<"select", TS<Int>> select,
                         In<"a", MixedGrowing, InputActivity::Passive, InputValidity::Unchecked> a,
                         Out<REF<MixedGrowing>> out)
        {
            out.set(select.value() ? a.base().reference() : TimeSeriesReference{});
        }
    };

    struct ObserveMixed
    {
        static void eval(In<"b", PlainGrowing, InputValidity::Unchecked> b, In<"pulse", TS<Int>>, Out<TS<Int>> out)
        {
            auto items = b.field<"items">();
            CHECK_FALSE(items.valid());
            CHECK_FALSE(items.modified());
            out.set(static_cast<Int>(items.size()));
        }
    };

    struct MixedGrowingGraph
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> pick, Port<TS<Int>> n, Port<TS<Int>> pulse)
        {
            return wire<ObserveMixed>(w, wire<SelectMixed>(w, pick, wire<ResizeMixed>(w, n)), pulse);
        }
    };

    struct HoldGrowingRef
    {
        static void eval(In<"select", TS<Int>> select,
                         In<"inner", REF<WrappedList>, InputActivity::Passive, InputValidity::Unchecked> inner,
                         Out<REF<REF<WrappedList>>> out)
        {
            out.set(select.value() ? TimeSeriesReference{inner.base().bound_output()} : TimeSeriesReference{});
        }
    };

    struct GrowingChainGraph
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> outer, Port<TS<Int>> inner, Port<TS<Int>> live,
                                     Port<TS<Bool>> publish, Port<TS<Int>> pulse)
        {
            auto ref = wire<SelectGrowing<false>>(w, inner, wire<GrowKeys<Owned<Int>, false, false>>(w, live),
                                                 wire<ResizeBeforePublication<false>>(w, publish));
            return wire<ObserveSelectedExtent<false>>(w, wire<HoldGrowingRef>(w, outer, ref), pulse);
        }
    };

    struct EmitInteriorGrowing
    {
        static void eval(In<"list", WrappedList> list, Out<TSL<REF<WrappedList>, 1>> out)
        {
            out[0].set(list.base().reference());
        }
    };

    struct EmitDictGrowing
    {
        static void eval(In<"list", WrappedList> list, Out<TSD<Int, REF<WrappedList>>> out)
        {
            auto edit = out.begin_mutation(out.evaluation_time());
            edit.set(Value{Int{1}}.view(), Value{list.base().reference()}.view());
        }
    };

    struct ReadDictGrowing
    {
        static void eval(In<"d", TSD<Int, PlainList>> d, Out<TS<Int>> out)
        {
            auto child = d.base().as_dict().at(Value{Int{1}}.view());
            auto list = child.as_list();
            auto item = list.at(0);
            CHECK(item.as_set().contains(Value{Int{1}}.view()));
            out.set(static_cast<Int>(list.size()));
        }
    };

    struct DictGrowingGraph
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> step)
        {
            auto list = wire<GrowKeys<Owned<Int>, false, false>>(w, step);
            return wire<ReadDictGrowing>(w, wire<EmitDictGrowing>(w, list));
        }
    };

    template <typename List>
    struct RelayGrowing
    {
        static void eval(In<"ref", REF<List>> ref, Out<REF<List>> out)
        {
            out.set(ref.base().reference());
        }
    };

    template <bool Relay, typename List = PlainList>
    struct GrowingEdgeGraph
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> step)
        {
            auto list = wire<GrowKeys<Owned<Int>, false, false>>(w, step);
            if constexpr (Relay)
            {
                auto ref = wire<SelectGrowing<false>>(w, step, list, list);
                return wire<ReadGrowingKeys<Int, false, false>>(w, wire<RelayGrowing<List>>(w, ref));
            }
            else { return wire<ReadGrowingKeys<Int, false, true>>(w, wire<EmitInteriorGrowing>(w, list)); }
        }
    };

    struct TouchGrowing
    {
        static void eval(In<"step", TS<Int>> step, Out<WrappedList> out)
        {
            const auto now = out.evaluation_time();
            if (step.value() == 1) { out.resize(64); }
            if (step.value() != 4)
            {
                auto first = out[0];
                auto edit = first.begin_mutation(now);
                if (step.value() == 1) { static_cast<void>(edit.add(make_key_value<Owned<Int>>(1).view())); }
                else { edit.touch(); }
            }
            if (step.value() >= 3)
            {
                auto last = out[63];
                static_cast<void>(last.begin_mutation(now).add(make_key_value<Owned<Int>>(step.value()).view()));
            }
        }
    };

    struct ObserveListTicks
    {
        static void eval(In<"items", PlainList> items, Out<TS<Int>> out)
        {
            const auto delta = capture_delta(items.base());
            const auto modified = delta.as_bundle().at(1).as_map();
            const Int ticks = (items[0].modified() ? 1 : 0) + (items[63].modified() ? 2 : 0);
            out.set(10 * static_cast<Int>(modified.size()) + ticks);
        }
    };

    struct TouchGrowingGraph
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> step)
        {
            return wire<ObserveListTicks>(w, wire<TouchGrowing>(w, step));
        }
    };
}

TEST_CASE("Growing key conversion follows a REF retarget to a populated list", "[key_storage_transparency]")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(testing::eval_node<SelectGrowingGraph>(values<Int>(1, 2, 1),
                                                        values<Int>(1, none, none), values<Int>(2, none, none)),
                 values<Int>(11, 22, 11));
}

TEST_CASE("Growing key conversion exposes a bound list's extent before its first child publishes",
          "[key_storage_transparency]")
{
    stdlib::register_standard_operators();
    const auto publish = values<Bool>(false, none, true);
    const auto pulse = values<Int>(1, 2, 3);
    CHECK_OUTPUT(testing::eval_node<GrowingExtentGraph<false>>(publish, pulse), values<Int>(-1, -1, 7));
    CHECK_OUTPUT(testing::eval_node<GrowingExtentGraph<true>>(publish, pulse), values<Int>(-1, -1, 7));
}

TEST_CASE("Growing key conversion withdraws a vacant or empty REF before the next publication",
          "[key_storage_transparency]")
{
    stdlib::register_standard_operators();
    // The independent pulse also reads the converted list on the quiet cycle
    // between selecting the vacant producer and its first publication.
    CHECK_OUTPUT(testing::eval_node<GrowingSampleGraph>(values<Int>(1, 2, none, none, 0, 1),
                                                        values<Int>(1, none, none, none, none, none),
                                                        values<Int>(none, none, none, 2, none, none),
                                                        values<Int>(1, 2, 3, 4, 5, 6)),
                 values<Int>(1, -1, -1, 3, -1, 1));
}

TEST_CASE("Clearing a REF silently withdraws the converted list's unpublished positions",
          "[key_storage_transparency]")
{
    stdlib::register_standard_operators();
    const auto pick = values<Int>(1, 2, none, 0, none, 2, none, none);
    const auto live = values<Int>(1);
    const auto publish = values<Bool>(false, none, none, none, none, none, none, true);
    // Observe the extent during the move, the held interval and the clear.
    const auto pulse = values<Int>(1, 2, 3, 4, 5, 6, 7, 8);
    const auto expected = values<Int>(-1, 2, 2, 0, 0, 2, 2, -1);
    CHECK_OUTPUT(testing::eval_node<SelectedExtentGraph<false>>(pick, live, publish, pulse), expected);
    CHECK_OUTPUT(testing::eval_node<SelectedExtentGraph<true>>(pick, live, publish, pulse), expected);
    // Switching between an empty designation and an unpublished producer
    // must not itself wake a value reader.
    const auto wakes = values<Int>(-1, 2, none, none, none, none, none, -1);
    CHECK_OUTPUT(testing::eval_node<SelectedExtentGraph<false>>(pick, live, publish, values<Int>(1)), wakes);
    CHECK_OUTPUT(testing::eval_node<SelectedExtentGraph<true>>(pick, live, publish, values<Int>(1)), wakes);
}

TEST_CASE("A REF to a mixed bundle mirrors unpublished list positions", "[key_storage_transparency]")
{
    CHECK_OUTPUT(testing::eval_node<MixedGrowingGraph>(values<Int>(1, none, 0, 1), values<Int>(2),
                                                       values<Int>(1, 2, 3, 4)), values<Int>(2, 2, 0, 2));
}

TEST_CASE("A held outer REF follows an inner growing list clear", "[key_storage_transparency]")
{
    const auto outer = values<Int>(1, none, none, none, 0, none);
    const auto inner = values<Int>(1, 2, 0, 2, none, 1);
    const auto live = values<Int>(1);
    const auto unpublished = values<Bool>(false);
    CHECK_OUTPUT(testing::eval_node<GrowingChainGraph>(outer, inner, live, unpublished, values<Int>(1, 2, 3, 4, 5, 6)),
                 values<Int>(-1, 2, 0, 2, 0, 0));
    // The inner clear and reselection are silent. After the outer clear
    // the old inner producer can publish without waking this reader.
    CHECK_OUTPUT(testing::eval_node<GrowingChainGraph>(outer, inner, live, unpublished, values<Int>(1)),
                 values<Int>(-1, 2, none, none, none, none));
}

TEST_CASE("Growing list keys across a REF relay or an interior REF", "[key_storage_transparency]")
{
    SECTION("relay")
    {
        TSOutput source{ts_type<REF<WrappedList>>()};
        CHECK_FALSE(TSOutput::binding_compatible(source.schema(), *ts_type<REF<PlainList>>()));
        CHECK_THROWS_AS(source.view().binding_for(*ts_type<REF<PlainList>>()), std::invalid_argument);
        CHECK_OUTPUT((testing::eval_node<GrowingEdgeGraph<true, WrappedList>>(values<Int>(1, 2))),
                     values<Int>(11, 23));
        CHECK_THROWS_WITH(testing::eval_node<GrowingEdgeGraph<true>>(values<Int>(1)),
                          "wire<T>: a REF cannot relay a growing list with a different key layout");
    }
    SECTION("interior")
    {
        CHECK_FALSE(TSOutput::binding_compatible(ts_type<TSL<REF<WrappedList>, 1>>(), *ts_type<TSL<PlainList, 1>>()));
        CHECK_OUTPUT(testing::eval_node<GrowingEdgeGraph<false>>(values<Int>(1, 2, 3)), values<Int>(11, 23, 10));
    }
    SECTION("dictionary")
    {
        CHECK_OUTPUT(testing::eval_node<DictGrowingGraph>(values<Int>(1, 2)), values<Int>(1, 2));
    }
}

TEST_CASE("Growing key conversion samples equal REF children even when a sibling changes",
          "[key_storage_transparency]")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(testing::eval_node<GrowingSampleGraph>(values<Int>(1, 2, 1), values<Int>(1, none, none),
                                                        values<Int>(1, none, none), values<Int>(1, 2, 3)),
                 values<Int>(1, 1, 1));
    CHECK_OUTPUT(testing::eval_node<GrowingSampleGraph>(values<Int>(1, 2, 1), values<Int>(2, none, none),
                                                        values<Int>(3, none, none), values<Int>(1, 2, 3)),
                 values<Int>(3, 4, 3));
}

TEST_CASE("Growing key conversion preserves sparse child touches and sibling deltas", "[key_storage_transparency]")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(testing::eval_node<TouchGrowingGraph>(values<Int>(1, 2, 3, 4)), values<Int>(11, 11, 23, 12));
}
