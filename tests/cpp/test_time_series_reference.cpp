// Tests for the TimeSeriesReference struct — the C++ value type that
// backs the canonical ``TimeSeriesReference`` atomic schema in the type
// registry.

#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

#include <cstdint>

#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/ts_data_plan_factory.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/registry_reset.h>
#include <hgraph/types/time_series/ts_data/storage.h>
#include <hgraph/types/time_series/ts_input.h>
#include <hgraph/types/time_series/ts_output.h>
#include <hgraph/types/time_series/ts_type_ref.h>
#include <hgraph/types/time_series_reference.h>
#include <hgraph/types/utils/memory_utils.h>
#include <hgraph/types/utils/counted_mutex.h>
#include <hgraph/types/value/specialized_views.h>
#include <hgraph/types/value/value.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/std/operators/collection.h>
#include <hgraph/lib/std/operators/impl/container_impl.h>
#include <hgraph/lib/std/operators/conversion.h>
#include <hgraph/lib/std/std_operators.h>
#include <hgraph/types/time_series/ts_input/impl/reference_publication.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <iostream>
#include <memory>
#include <initializer_list>
#include <optional>
#include <string>
#include <type_traits>
#include <unordered_set>
#include <utility>
#include <vector>

namespace
{
    struct CaptureReferenceIdentity
    {
        static inline std::array<hgraph::TimeSeriesReference, 2> saved{};
        static void eval(hgraph::In<"first", hgraph::REF<hgraph::TS<hgraph::Int>>> first,
                         hgraph::In<"second", hgraph::REF<hgraph::TS<hgraph::Int>>> second,
                         hgraph::Out<hgraph::TS<hgraph::Bool>> out) {
            saved = {first.value(), second.value()};
            out.set(saved[0] == saved[1]);
        }
    };

    struct CaptureReferenceIdentityGraph
    {
        static hgraph::Port<hgraph::TS<hgraph::Bool>> compose(hgraph::Wiring &w,
            hgraph::Port<hgraph::TS<hgraph::Int>> first, hgraph::Port<hgraph::TS<hgraph::Int>> second) {
            return hgraph::wire<CaptureReferenceIdentity>(w, first, second);
        }
    };

    std::uint64_t structural_reference_locks_before{0};
    std::uint64_t structural_reference_locks{0};

    struct StructuralReferenceProbeBefore
    {
        static void eval(hgraph::In<"step", hgraph::TS<hgraph::Int>> step,
                         hgraph::Out<hgraph::TS<hgraph::Int>> out) {
            out.set(step.value());
            structural_reference_locks_before = hgraph::type_system_lock_count();
        }
    };

    struct StructuralReferenceProbeAfter
    {
        static void eval(hgraph::In<"reference", hgraph::REF<hgraph::TsVar<"S">>> reference,
                         hgraph::In<"step", hgraph::TS<hgraph::Int>> step,
                         hgraph::Out<hgraph::TS<hgraph::Bool>> out) {
            static_cast<void>(reference);
            static_cast<void>(step);
            structural_reference_locks += hgraph::type_system_lock_count() - structural_reference_locks_before;
            out.set(true);
        }
    };

    struct StructuralReferencePreparationGraph
    {
        static hgraph::Port<hgraph::TS<hgraph::Bool>> compose(hgraph::Wiring &w,
            hgraph::Port<hgraph::TS<hgraph::Int>> step) {
            auto before = hgraph::wire<StructuralReferenceProbeBefore>(w, step);
            auto children = hgraph::stdlib::to_tsl(w, before, before);
            return hgraph::wire<StructuralReferenceProbeAfter>(w, children, before).as<hgraph::TS<hgraph::Bool>>();
        }
    };

    using ProducerPair = hgraph::TSL<hgraph::TS<hgraph::Int>, 2>;
    using ProducerNestedPair = hgraph::TSL<ProducerPair, 2>;
    struct OwnedProducerPair
    {
        static void eval(hgraph::In<"value", hgraph::TS<hgraph::Int>> value, hgraph::Out<ProducerPair> out) {
            out[0].set(value.value());
            out[1].set(value.value() + 1);
        }
    };
    struct SelectProducerPair
    {
        static void eval(hgraph::In<"index", hgraph::TS<hgraph::Int>> index,
                         hgraph::In<"assembled", hgraph::REF<ProducerPair>> assembled,
                         hgraph::In<"owned", hgraph::REF<ProducerPair>> owned,
                         hgraph::Out<hgraph::REF<ProducerPair>> out) {
            if (index.value() < 0) {
                out.set(hgraph::TimeSeriesReference::empty(assembled.value().target_schema()));
                return;
            }
            out.set(index.value() == 0 ? assembled.value() : owned.value());
        }
    };
    struct ReadProducerNestedPair
    {
        static void eval(hgraph::In<"value", ProducerNestedPair, hgraph::InputValidity::Unchecked> value,
                         hgraph::Out<hgraph::TS<hgraph::Int>> out) {
            auto child = value[0][0];
            if (child.valid() && child.modified()) { out.set(child.value()); }
        }
    };
    template <typename Schema>
    struct ForwardProducerReference
    {
        static void eval(hgraph::In<"value", hgraph::REF<Schema>> value, hgraph::Out<hgraph::REF<Schema>> out) {
            out.set(value.value());
        }
    };
    struct ProducerDesignationSwitchGraph
    {
        static hgraph::Port<hgraph::TS<hgraph::Int>> compose(hgraph::Wiring &w,
            hgraph::Port<hgraph::TS<hgraph::Int>> index, hgraph::Port<hgraph::TS<hgraph::Int>> first,
            hgraph::Port<hgraph::TS<hgraph::Int>> second) {
            auto assembled = hgraph::stdlib::to_tsl(w, first, second);
            auto owned = hgraph::wire<OwnedProducerPair>(w, first);
            auto selected = hgraph::wire<SelectProducerPair>(w, index, assembled, owned);
            auto owned_reference = hgraph::wire<ForwardProducerReference<ProducerPair>>(w, owned);
            auto outer = hgraph::stdlib::to_tsl(w, selected, owned_reference);
            // A concrete ordinary consumer forces the assembled outer source
            // through the synthetic reference owner and its nested binding.
            auto reference = hgraph::wire<ForwardProducerReference<ProducerNestedPair>>(w, outer);
            return hgraph::wire<ReadProducerNestedPair>(w, reference);
        }
    };

    struct ProjectMappedPairChild
    {
        static hgraph::Port<hgraph::REF<hgraph::TS<hgraph::Int>>> compose(hgraph::Wiring &w,
            hgraph::Port<hgraph::TS<hgraph::Int>> value) {
            auto pair = hgraph::wire<OwnedProducerPair>(w, value);
            auto reference = hgraph::wire<ForwardProducerReference<ProducerPair>>(w, pair);
            return hgraph::wire<hgraph::stdlib::getitem_>(w, reference, hgraph::Int{1})
                .as<hgraph::REF<hgraph::TS<hgraph::Int>>>();
        }
    };
    struct ProjectMappedPairChildren
    {
        static hgraph::Port<hgraph::TSD<hgraph::Str, hgraph::TS<hgraph::Int>>> compose(hgraph::Wiring &w,
            hgraph::Port<hgraph::TSD<hgraph::Str, hgraph::TS<hgraph::Int>>> values) {
            return hgraph::wire<hgraph::stdlib::map_>(w, hgraph::fn<ProjectMappedPairChild>(), values)
                .as<hgraph::TSD<hgraph::Str, hgraph::TS<hgraph::Int>>>();
        }
    };

    struct ExplicitScalarInvalidation
    {
        static void eval(hgraph::In<"step", hgraph::TS<hgraph::Int>> step,
                         hgraph::Out<hgraph::TS<hgraph::Int>> out) {
            const auto control = step.value();
            if (control == 1 || control == 4 || control == 5) { out.set(7 + control); }
            else if (control == 2) {
                static_cast<void>(out.data_view().begin_mutation(out.evaluation_time()).invalidate());
            }
        }
    };
    struct ChooseOpaqueReference
    {
        static void eval(hgraph::In<"index", hgraph::TS<hgraph::Int>> index,
                         hgraph::In<"first", hgraph::REF<hgraph::TS<hgraph::Int>>> first,
                         hgraph::In<"second", hgraph::REF<hgraph::TS<hgraph::Int>>> second,
                         hgraph::Out<hgraph::REF<hgraph::TS<hgraph::Int>>> out) {
            out.set(index.value() == 0 ? first.value() : second.value());
        }
    };
    struct ObserveOpaqueReferenceModification
    {
        static void eval(hgraph::In<"value", hgraph::REF<hgraph::TS<hgraph::Int>>> value,
                         hgraph::In<"step", hgraph::TS<hgraph::Int>> step,
                         hgraph::Out<hgraph::TS<hgraph::Bool>> out) {
            static_cast<void>(step);
            out.set(value.modified());
        }
    };
    std::uint64_t signal_observation_locks{0};
    struct ObserveSignalModification
    {
        static void eval(hgraph::In<"value", hgraph::SIGNAL> value,
                         hgraph::In<"step", hgraph::TS<hgraph::Int>> step,
                         hgraph::Out<hgraph::TS<hgraph::Bool>> out) {
            const auto before = hgraph::type_system_lock_count();
            static_cast<void>(step);
            out.set(value.modified());
            signal_observation_locks += hgraph::type_system_lock_count() - before;
        }
    };
    struct RepeatedReferenceDesignationGraph
    {
        static hgraph::Port<hgraph::TS<hgraph::Bool>> compose(hgraph::Wiring &w,
            hgraph::Port<hgraph::TS<hgraph::Int>> index, hgraph::Port<hgraph::TS<hgraph::Int>> first,
            hgraph::Port<hgraph::TS<hgraph::Int>> second, hgraph::Port<hgraph::TS<hgraph::Int>> step) {
            auto selected = hgraph::wire<ChooseOpaqueReference>(w, index, first, second);
            return hgraph::wire<ObserveOpaqueReferenceModification>(w, selected, step);
        }
    };
    struct SignalReferenceDesignationGraph
    {
        static hgraph::Port<hgraph::TS<hgraph::Bool>> compose(hgraph::Wiring &w,
            hgraph::Port<hgraph::TS<hgraph::Int>> index, hgraph::Port<hgraph::TS<hgraph::Int>> first,
            hgraph::Port<hgraph::TS<hgraph::Int>> second, hgraph::Port<hgraph::TS<hgraph::Int>> step) {
            auto selected = hgraph::wire<ChooseOpaqueReference>(w, index, first, second);
            return hgraph::wire<ObserveSignalModification>(w, selected, step);
        }
    };

    struct SignalOrdinaryReferenceViewGraph
    {
        static hgraph::Port<hgraph::TS<hgraph::Bool>> compose(hgraph::Wiring &w,
            hgraph::Port<hgraph::TS<hgraph::Int>> index, hgraph::Port<hgraph::TS<hgraph::Int>> first,
            hgraph::Port<hgraph::TS<hgraph::Int>> second, hgraph::Port<hgraph::TS<hgraph::Int>> step) {
            auto selected = hgraph::wire<ChooseOpaqueReference>(w, index, first, second);
            return hgraph::wire<ObserveSignalModification>(w, selected.as<hgraph::TS<hgraph::Int>>(), step);
        }
    };

    struct SignalFacadeObservationGraph
    {
        static hgraph::Port<hgraph::TS<hgraph::Bool>> compose(hgraph::Wiring &w,
            hgraph::Port<hgraph::SIGNAL> value, hgraph::Port<hgraph::TS<hgraph::Int>> step) {
            return hgraph::wire<ObserveSignalModification>(w, value, step);
        }
    };
    template <bool OrdinaryView>
    struct WrappedSignalReferenceGraph
    {
        static hgraph::Port<hgraph::TS<hgraph::Bool>> compose(hgraph::Wiring &w,
            hgraph::Port<hgraph::TS<hgraph::Int>> index, hgraph::Port<hgraph::TS<hgraph::Int>> first,
            hgraph::Port<hgraph::TS<hgraph::Int>> second, hgraph::Port<hgraph::TS<hgraph::Int>> step) {
            auto selected = hgraph::wire<ChooseOpaqueReference>(w, index, first, second);
            if constexpr (OrdinaryView) {
                return hgraph::wire<SignalFacadeObservationGraph>(w, selected.as<hgraph::TS<hgraph::Int>>(), step);
            } else {
                return hgraph::wire<SignalFacadeObservationGraph>(w, selected, step);
            }
        }
    };

    std::uint64_t empty_scalar_observation_locks{0};
    std::uint64_t empty_scalar_metadata_errors{0};

    struct ObserveSignalMetadata
    {
        static void eval(hgraph::In<"value", hgraph::SIGNAL, hgraph::InputValidity::Unchecked> value,
                         hgraph::In<"step", hgraph::TS<hgraph::Int>> step,
                         hgraph::Out<hgraph::TS<hgraph::Int>> out) {
            const auto locks = hgraph::type_system_lock_count();
            static_cast<void>(step);
            if (!value.valid() && value.last_modified_time() != hgraph::MIN_DT) {
                ++empty_scalar_metadata_errors;
            }
            out.set((value.valid() ? 2 : 0) + (value.modified() ? 1 : 0));
            empty_scalar_observation_locks += hgraph::type_system_lock_count() - locks;
        }
    };

    struct ObserveScalarMetadata
    {
        static void eval(hgraph::In<"value", hgraph::TS<hgraph::Int>, hgraph::InputValidity::Unchecked> value,
                         hgraph::In<"step", hgraph::TS<hgraph::Int>> step,
                         hgraph::Out<hgraph::TS<hgraph::Int>> out) {
            const auto locks = hgraph::type_system_lock_count();
            static_cast<void>(step);
            if (!value.valid() && (value.last_modified_time() != hgraph::MIN_DT || value.delta_value().has_value())) {
                ++empty_scalar_metadata_errors;
            }
            out.set((value.valid() ? 2 : 0) + (value.modified() ? 1 : 0));
            empty_scalar_observation_locks += hgraph::type_system_lock_count() - locks;
        }
    };

    struct SignalScalarMetadataFacade
    {
        static hgraph::Port<hgraph::TS<hgraph::Int>> compose(hgraph::Wiring &w,
            hgraph::Port<hgraph::TS<hgraph::Int>> value, hgraph::Port<hgraph::TS<hgraph::Int>> step) {
            return hgraph::wire<ObserveSignalMetadata>(w, value, step);
        }
    };

    template <bool OrdinaryView, bool Signal = true>
    struct ConditionalSignalMetadataGraph
    {
        static hgraph::Port<hgraph::TS<hgraph::Int>> compose(hgraph::Wiring &w,
            hgraph::Port<hgraph::TS<hgraph::Bool>> select, hgraph::Port<hgraph::TS<hgraph::Int>> value,
            hgraph::Port<hgraph::TS<hgraph::Int>> step) {
            using Branches = hgraph::UnNamedTSB<hgraph::Field<"true", hgraph::REF<hgraph::TS<hgraph::Int>>>,
                                              hgraph::Field<"false", hgraph::REF<hgraph::TS<hgraph::Int>>>>;
            auto branches = hgraph::wire<hgraph::stdlib::if_, Branches>(w, select, value).as<Branches>();
            auto selected = hgraph::wire<hgraph::stdlib::getitem_>(w, branches, hgraph::Str{"true"});
            if constexpr (!Signal) {
                return hgraph::wire<ObserveScalarMetadata>(w, selected.as<hgraph::TS<hgraph::Int>>(), step);
            } else if constexpr (OrdinaryView) {
                return hgraph::wire<SignalScalarMetadataFacade>(w, selected.as<hgraph::TS<hgraph::Int>>(), step);
            } else {
                return hgraph::wire<ObserveSignalMetadata>(w, selected.as<hgraph::REF<hgraph::TS<hgraph::Int>>>(), step);
            }
        }
    };

    template <std::size_t Count>
    [[nodiscard]] std::array<hgraph::DateTime, Count> sequential_times(
        hgraph::DateTime start = hgraph::MIN_ST,
        hgraph::TimeDelta step = hgraph::TimeDelta{1})
    {
        std::array<hgraph::DateTime, Count> result{};
        auto                                     next = start;
        for (auto &time : result)
        {
            time = next;
            next += step;
        }
        return result;
    }

    template <typename Range>
    std::size_t range_count(const Range &range)
    {
        std::size_t count = 0;
        for (auto it = range.begin(); it != range.end(); ++it) { ++count; }
        return count;
    }

    template <typename Range>
    [[nodiscard]] auto collect_range(const Range &range)
    {
        using value_type = std::decay_t<decltype(*range.begin())>;
        std::vector<value_type> result;
        for (auto value : range) { result.emplace_back(std::move(value)); }
        return result;
    }

    void set_output_value(hgraph::TSOutput &output, int value, hgraph::DateTime time)
    {
        hgraph::Value stored{value};
        auto mutation = output.view(time).begin_mutation(time);
        REQUIRE(mutation.copy_value_from(stored.view()));
    }

    void set_output_reference(hgraph::TSOutput &output,
                              hgraph::TimeSeriesReference reference,
                              hgraph::DateTime time)
    {
        hgraph::Value stored{std::move(reference)};
        auto mutation = output.view(time).begin_mutation(time);
        REQUIRE(mutation.copy_value_from(stored.view()));
    }

    void set_list_child_reference(hgraph::TSOutput &output, std::size_t index,
                                  hgraph::TimeSeriesReference reference, hgraph::DateTime time)
    {
        hgraph::Value stored{std::move(reference)};
        auto data = output.data_view();
        auto list = data.as_list();
        REQUIRE(list.at(index).begin_mutation(time).copy_value_from(stored.view()));
    }

    void add_set_values(hgraph::TSOutput &output,
                        std::initializer_list<std::int32_t> values,
                        hgraph::DateTime time)
    {
        auto data     = output.data_view();
        auto set      = data.as_set();
        auto mutation = set.begin_mutation(time);
        for (const auto value : values)
        {
            hgraph::Value key{value};
            REQUIRE(mutation.add(key.view()));
        }
    }

    void set_dict_value(hgraph::TSOutput &output,
                        std::int32_t key,
                        std::int32_t value,
                        hgraph::DateTime time)
    {
        hgraph::Value key_value{key};
        hgraph::Value stored{value};
        auto          data = output.data_view();
        auto          dict = data.as_dict();
        auto          mutation = dict.begin_mutation(time);
        auto          child = mutation.at(key_value.view());
        REQUIRE(child.begin_mutation(time).copy_value_from(stored.view()));
    }

    struct ReferenceSlotObserver final : hgraph::SlotObserver
    {
        std::vector<std::string> events;

        void on_capacity(std::size_t, std::size_t) override {}
        void on_insert(std::size_t slot) override { events.emplace_back("insert:" + std::to_string(slot)); }
        void on_remove(std::size_t slot) override { events.emplace_back("remove:" + std::to_string(slot)); }
        void on_erase(std::size_t slot) override { events.emplace_back("erase:" + std::to_string(slot)); }
        void on_clear() override { events.emplace_back("clear"); }
    };

    struct ReferenceInvalidationObserver final : hgraph::Notifiable
    {
        std::size_t invalidations{0};
        const hgraph::TSDataTracking *source{nullptr};

        void notify(hgraph::DateTime) override {}
        void source_invalidated(const hgraph::TSDataTracking *invalidated) noexcept override
        {
            ++invalidations;
            source = invalidated;
        }
    };
}

namespace {
    struct ScalarInvalidationNotification {
        static void eval(hgraph::In<"value", hgraph::TS<hgraph::Int>, hgraph::InputValidity::Unchecked> value,
                         hgraph::Out<hgraph::TS<hgraph::Int>> out) {
            out.set((value.valid() ? 2 : 0) + (value.modified() ? 1 : 0));
        }
    };
    template <bool FollowReference>
    struct ScalarInvalidationNotificationGraph {
        static hgraph::Port<hgraph::TS<hgraph::Int>> compose(hgraph::Wiring &w,
            hgraph::Port<hgraph::TS<hgraph::Int>> index, hgraph::Port<hgraph::TS<hgraph::Int>> step) {
            auto producer = hgraph::wire<ExplicitScalarInvalidation>(w, step);
            if constexpr (FollowReference) {
                auto unpublished = hgraph::wire<hgraph::stdlib::nothing, hgraph::TS<hgraph::Int>>(w);
                auto selected = hgraph::wire<ChooseOpaqueReference>(w, index, producer, unpublished);
                return hgraph::wire<ScalarInvalidationNotification>(w, selected);
            } else { return hgraph::wire<ScalarInvalidationNotification>(w, producer); }
        }
    };

    template <int Mode>
    struct ExplicitScalarInvalidationGraph
    {
        static hgraph::Port<hgraph::TS<hgraph::Int>> compose(hgraph::Wiring &w,
            hgraph::Port<hgraph::TS<hgraph::Int>> index, hgraph::Port<hgraph::TS<hgraph::Int>> step) {
            auto producer = hgraph::wire<ExplicitScalarInvalidation>(w, step);
            if constexpr (Mode == 0) {
                return hgraph::wire<ObserveScalarMetadata>(w, producer, step);
            } else {
                auto unpublished = hgraph::wire<hgraph::stdlib::nothing, hgraph::TS<hgraph::Int>>(w);
                auto selected = hgraph::wire<ChooseOpaqueReference>(w, index, producer, unpublished);
                if constexpr (Mode == 1) { return hgraph::wire<ObserveScalarMetadata>(w, selected, step); }
                else { return hgraph::wire<ObserveSignalMetadata>(w, selected, step); }
            }
        }
    };
}

TEST_CASE("producer invalidation notifies while scalar REF and SIGNAL inputs read unmodified",
          "[reference][signal][invalidation]") {
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();
    const auto index = values<Int>(0, std::nullopt, std::nullopt, std::nullopt, std::nullopt, 1);
    const auto step = values<Int>(0, 1, 2, 3, 4, 5);
    // Initially unset, then publish, invalidate, stay silent, republish. The
    // final cycle publishes on the old target before selecting an unset one.
    CHECK_OUTPUT(eval_node<ExplicitScalarInvalidationGraph<0>>(index, step), values<Int>(0, 3, 0, 0, 3, 3));
    CHECK_OUTPUT(eval_node<ExplicitScalarInvalidationGraph<1>>(index, step), values<Int>(0, 3, 0, 0, 3, 0));
    CHECK_OUTPUT(eval_node<ExplicitScalarInvalidationGraph<2>>(index, step), values<Int>(0, 3, 0, 0, 3, 0));
    // No independent step input wakes these consumers: the invalidation itself
    // must schedule them even though their scalar metadata is unmodified.
    CHECK_OUTPUT(eval_node<ScalarInvalidationNotificationGraph<false>>(index, step), values<Int>(none, 3, 0, none, 3, 3));
    CHECK_OUTPUT(eval_node<ScalarInvalidationNotificationGraph<true>>(index, step), values<Int>(none, 3, 0, none, 3, 0));
}

TEST_CASE("TimeSeriesReference: alternative identities reseed after registry reset")
{
    using namespace hgraph;

    const auto exercise_generation = [] {
        auto &registry = TypeRegistry::instance();
        const auto *integer = registry.register_scalar<std::int32_t>("int32");
        const auto *ts = registry.ts(integer);
        const auto *ref = registry.ref(ts);
        const auto *dict = registry.tsd(integer, ts);
        const auto *ref_dict = registry.ref(dict);
        const auto *dict_of_ref = registry.tsd(integer, ref);
        const auto *source_bundle = registry.tsb("AlternativeResetSource", {{"value", ts}});
        // Unnamed: two named bundles match only by name (runtime spec WIR-15).
        const auto *requested_bundle = registry.un_named_tsb({{"value", ref}});

        TSOutput scalar_source{ts};
        TSOutput bundle_source{source_bundle};
        TSOutput scalar_ref_source{ref};
        TSOutput dict_ref_source{ref_dict};
        TSOutput interior_source{dict_of_ref};

        std::vector<std::string> labels;
        std::unordered_set<const void *> ops;
        const auto capture = [&](const TSOutputHandle &handle) {
            const auto type = handle.type_ref();
            REQUIRE(type.valid());
            labels.emplace_back(type.record()->implementation_name());
            ops.insert(type.record()->ops);
        };

        const auto scalar_to_ref = scalar_source.view(MIN_ST).binding_for(*ref);
        capture(scalar_to_ref);
        REQUIRE(scalar_to_ref.type_ref().ops() ==
                TSDataPlanFactory::instance().output_type_for(ref).ops());
        const auto bundle_to_ref = bundle_source.view(MIN_ST).binding_for(*requested_bundle);
        capture(bundle_to_ref);
        REQUIRE(bundle_to_ref.type_ref().ops() ==
                TSDataPlanFactory::instance().output_type_for(requested_bundle).ops());
        capture(scalar_ref_source.view(MIN_ST).binding_for(*ts));
        capture(dict_ref_source.view(MIN_ST).binding_for(*dict));
        capture(interior_source.view(MIN_ST).binding_for(*dict));
        REQUIRE(ops.size() == labels.size());
        return labels;
    };

    const auto first = exercise_generation();
    REQUIRE(first == std::vector<std::string>{
                         "ts.alternative.to-ref.output",
                         "ts.alternative.to-ref.output",
                         "ts.alternative.from-ref.output",
                         "ts.alternative.from-ref.output",
                         "ts.alternative.interior-ref.output"});

    reset_all_registries();
    const auto second = exercise_generation();
    REQUIRE(second == first);
}

TEST_CASE("TimeSeriesReference: default-constructed is empty with no target schema")
{
    using namespace hgraph;
    TimeSeriesReference ref;
    REQUIRE(ref.kind() == TimeSeriesReference::Kind::EMPTY);
    REQUIRE(ref.is_empty());
    REQUIRE_FALSE(ref.is_peered());
    REQUIRE_FALSE(ref.is_non_peered());
    REQUIRE(ref.target_schema() == nullptr);
}

TEST_CASE("TimeSeriesReference: empty reference can record an expected target schema")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);

    TimeSeriesReference ref{ts_int};
    REQUIRE(ref.is_empty());
    REQUIRE(ref.target_schema() == ts_int);
}

TEST_CASE("TimeSeriesReference: peered reference carries kind and target schema")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);

    TSOutput output{*ts_int};
    auto     ref = TimeSeriesReference::peered(output.view());
    REQUIRE(ref.is_peered());
    REQUIRE(ref.has_output());
    REQUIRE(ref.target_schema() == ts_int);
    REQUIRE(ref == TimeSeriesReference{output.view()});
}

TEST_CASE("TimeSeriesReference: non-peered reference holds sub-references")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *tsl      = registry.tsl(ts_int, /*fixed_size=*/2);

    TSOutput lhs{*ts_int};
    TSOutput rhs{*ts_int};

    auto composite = TimeSeriesReference::non_peered(
        tsl,
        {
            TimeSeriesReference{lhs.view()},
            TimeSeriesReference{rhs.view()},
        });

    REQUIRE(composite.is_non_peered());
    REQUIRE(composite.target_schema() == tsl);
    REQUIRE(composite.items().size() == 2);
    REQUIRE(composite[0].target_schema() == ts_int);
    REQUIRE(composite[1].is_peered());
    REQUIRE(composite[1] == TimeSeriesReference{rhs.view()});
}

TEST_CASE("TimeSeriesReference: a composite reference is valid while some designated leaf is valid",
          "[reference][hgraph#2071]")
{
    // hgraph#2071: a NON_PEERED reference designates a non-peered composite,
    // which is valid exactly while some child is valid (runtime spec,
    // time_series.md "Common state"; TS-9). Unpublished or invalidated peers,
    // and nested composites with no valid leaf, do not count.
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *pair     = registry.tsl(ts_int, /*fixed_size=*/2);
    const auto *nested   = registry.tsl(pair, /*fixed_size=*/2);

    TSOutput lhs{*ts_int};
    TSOutput rhs{*ts_int};
    const auto [t1, t2, t3] = sequential_times<3>();

    const auto composite = TimeSeriesReference::non_peered(
        pair, {TimeSeriesReference{lhs.view(t1)}, TimeSeriesReference{rhs.view(t1)}});
    const auto partial = TimeSeriesReference::non_peered(
        pair, {TimeSeriesReference{lhs.view(t1)}, TimeSeriesReference::empty(ts_int)});
    const auto all_empty = TimeSeriesReference::non_peered(
        pair, {TimeSeriesReference::empty(ts_int), TimeSeriesReference::empty(ts_int)});
    const auto outer = TimeSeriesReference::non_peered(nested, {all_empty, partial});

    // Never-published peers: designated, but nothing is valid yet.
    CHECK_FALSE(composite.is_empty());
    CHECK_FALSE(composite.is_valid(t1));
    CHECK_FALSE(partial.is_valid(t1));
    CHECK_FALSE(all_empty.is_valid(t1));
    CHECK_FALSE(outer.is_valid(t1));

    // One leaf publishes: every composite that reaches it is valid.
    set_output_value(lhs, 1, t2);
    CHECK(composite.is_valid(t2));
    CHECK(partial.is_valid(t2));
    CHECK(outer.is_valid(t2));
    CHECK_FALSE(all_empty.is_valid(t2));

    // That leaf is invalidated: validity follows it at the requested time.
    static_cast<void>(lhs.view(t3).begin_mutation(t3).invalidate());
    CHECK_FALSE(composite.is_valid(t3));
    CHECK_FALSE(partial.is_valid(t3));
    CHECK_FALSE(outer.is_valid(t3));
}

TEST_CASE("TimeSeriesReference: items() and operator[] throw for non-NON_PEERED references")
{
    using namespace hgraph;
    TimeSeriesReference empty;
    REQUIRE_THROWS_AS(empty.items(), std::logic_error);
    REQUIRE_THROWS_AS(empty[0], std::logic_error);
}

TEST_CASE("TimeSeriesReference: operator[] bounds-checks NON_PEERED indexes")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);

    TSOutput output{*ts_int};
    auto     composite = TimeSeriesReference::non_peered(ts_int, {TimeSeriesReference{output.view()}});

    REQUIRE(composite[0].is_peered());
    REQUIRE_THROWS_AS(composite[1], std::out_of_range);
}

TEST_CASE("TimeSeriesReference: equality and hash respect kind, target_schema, and sub-items")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);

    const TimeSeriesReference empty_a;
    const TimeSeriesReference empty_b;
    REQUIRE(empty_a == empty_b);
    REQUIRE(empty_a.hash() == empty_b.hash());

    const TimeSeriesReference empty_with_schema{ts_int};
    REQUIRE_FALSE(empty_a == empty_with_schema);

    TSOutput first{*ts_int};
    TSOutput second{*ts_int};

    const auto peered_a = TimeSeriesReference::peered(first.view());
    const auto peered_b = TimeSeriesReference::peered(first.view());
    const auto peered_other = TimeSeriesReference::peered(second.view());
    REQUIRE(peered_a == peered_b);
    REQUIRE(peered_a.hash() == peered_b.hash());
    REQUIRE_FALSE(peered_a == peered_other);

    const auto composite_a = TimeSeriesReference::non_peered(ts_int, {TimeSeriesReference{first.view()}});
    const auto composite_b = TimeSeriesReference::non_peered(ts_int, {TimeSeriesReference{first.view()}});
    const TimeSeriesReference composite_diff{ts_int, {empty_a}};
    REQUIRE(composite_a == composite_b);
    REQUIRE_FALSE(composite_a == composite_diff);

    // hash should distinguish between kinds.
    REQUIRE(empty_a.hash() != peered_a.hash());

    // A live designation can become empty without a write to its token, so
    // neither C++ nor erased scalar containers may retain it as a hash key.
    STATIC_REQUIRE_FALSE(hgraph::detail::Hashable<TimeSeriesReference>);
    CHECK_FALSE(registry.register_scalar<TimeSeriesReference>("TimeSeriesReference")->is_hashable());
    CHECK(hgraph::ops_for<TimeSeriesReference>().hash_impl == nullptr);
}

TEST_CASE("TimeSeriesReference: input view construction handles peered terminals and non-peered prefixes")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *list     = registry.tsl(ts_int, 2);
    const auto *root     = registry.tsb("TimeSeriesReferenceInputRoot", {{"leaf", ts_int}, {"items", list}});

    const auto endpoint_schema = TSEndpointSchema::non_peered(
        root,
        {
            TSEndpointSchema::peered(ts_int),
            TSEndpointSchema::non_peered_list(list, TSEndpointSchema::peered(ts_int)),
        });

    TSOutput leaf_output{*ts_int};
    TSOutput item_output{*ts_int};
    TSOutput second_item_output{*ts_int};
    TSInput  input{TSInputBuilderFactory::checked_builder_for(*root, endpoint_schema)};

    auto root_view = input.view();
    auto bundle    = root_view.as_bundle();
    auto leaf      = bundle.field("leaf");
    leaf.bind_output(leaf_output.view());

    auto items      = bundle.field("items");
    auto list_view  = items.as_list();
    auto first_item = list_view[0];
    first_item.bind_output(item_output.view());

    const TimeSeriesReference leaf_ref = leaf.reference();
    REQUIRE(leaf_ref.is_peered());
    REQUIRE(leaf_ref == TimeSeriesReference{leaf_output.view()});

    const TimeSeriesReference missing_ref = list_view[1].reference();
    REQUIRE(missing_ref.is_empty());
    REQUIRE(missing_ref.target_schema() == ts_int);

    const TimeSeriesReference partial_root_ref{root_view};
    REQUIRE(partial_root_ref.is_non_peered());
    REQUIRE(partial_root_ref[1].is_non_peered());
    REQUIRE(partial_root_ref[1][1].is_empty());
    REQUIRE(partial_root_ref[1][1].target_schema() == ts_int);

    list_view[1].bind_output(second_item_output.view());

    const TimeSeriesReference root_ref{root_view};
    REQUIRE(root_ref.is_non_peered());
    REQUIRE(root_ref.target_schema() == root);
    REQUIRE(root_ref.items().size() == 2);
    REQUIRE(root_ref[0] == TimeSeriesReference{leaf_output.view()});
    REQUIRE(root_ref[1].is_non_peered());
    REQUIRE(root_ref[1].items().size() == 2);
    REQUIRE(root_ref[1][0] == TimeSeriesReference{item_output.view()});
    REQUIRE(root_ref[1][1] == TimeSeriesReference{second_item_output.view()});
}

TEST_CASE("TimeSeriesReference: target link negotiates output as REF alternative")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *ref_int  = registry.ref(ts_int);
    const auto *root     = registry.tsb("TimeSeriesReferenceAlternativeInputRoot", {{"ref", ref_int}});

    const auto endpoint_schema = TSEndpointSchema::non_peered(
        root,
        {
            TSEndpointSchema::peered(ref_int),
        });

    TSOutput target{*ts_int};
    Value    value{17};
    const auto t1 = MIN_ST;
    {
        auto mutation = target.view(t1).begin_mutation(t1);
        REQUIRE(mutation.copy_value_from(value.view()));
    }

    TSInput input{TSInputBuilderFactory::checked_builder_for(*root, endpoint_schema)};
    auto    root_view = input.view(nullptr, t1);
    auto    root_bundle = root_view.as_bundle();
    auto    ref_input = root_bundle.field("ref");

    ref_input.bind_output(target.view(t1));

    REQUIRE(ref_input.bound());
    REQUIRE(ref_input.valid());
    REQUIRE(ref_input.modified());

    const auto  reference_value = ref_input.value();
    const auto &reference       = reference_value.checked_as<TimeSeriesReference>();
    REQUIRE(reference.is_peered());
    REQUIRE(reference.target_schema() == ts_int);
    REQUIRE(reference == TimeSeriesReference{target.view(t1)});

    Value next_value{18};
    const auto t2 = t1 + TimeDelta{1};
    {
        auto mutation = target.view(t2).begin_mutation(t2);
        REQUIRE(mutation.copy_value_from(next_value.view()));
    }

    auto t2_root_view = input.view(nullptr, t2);
    auto t2_bundle = t2_root_view.as_bundle();
    auto t2_ref_input = t2_bundle.field("ref");
    REQUIRE(t2_ref_input.valid());
    REQUIRE_FALSE(t2_ref_input.modified());
    const auto t2_reference_value = t2_ref_input.value().clone();
    REQUIRE(t2_reference_value.as<TimeSeriesReference>() == TimeSeriesReference{target.view(t2)});
}

TEST_CASE("TimeSeriesReference: to-REF alternative samples at bind time and ignores source value ticks")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *ref_int  = registry.ref(ts_int);
    const auto *root     = registry.tsb("TimeSeriesReferenceProjectionTimingRoot", {{"ref", ref_int}});

    const auto endpoint_schema = TSEndpointSchema::non_peered(
        root,
        {
            TSEndpointSchema::peered(ref_int),
        });

    TSOutput target{*ts_int};
    {
        Value value{17};
        auto mutation = target.view(MIN_ST).begin_mutation(MIN_ST);
        REQUIRE(mutation.copy_value_from(value.view()));
    }

    TSInput input{TSInputBuilderFactory::checked_builder_for(*root, endpoint_schema)};
    const auto bind_time = MIN_ST + TimeDelta{1};
    auto       root_view = input.view(nullptr, bind_time);
    auto       root_bundle = root_view.as_bundle();
    auto       ref_input = root_bundle.field("ref");
    ref_input.bind_output(target.view(bind_time));

    REQUIRE(ref_input.valid());
    REQUIRE(ref_input.modified());
    REQUIRE(ref_input.last_modified_time() == bind_time);

    auto reference_value = ref_input.value().clone();
    REQUIRE(reference_value.as<TimeSeriesReference>() == TimeSeriesReference{target.view(bind_time)});

    const auto source_tick_time = bind_time + TimeDelta{1};
    {
        Value value{18};
        auto mutation = target.view(source_tick_time).begin_mutation(source_tick_time);
        REQUIRE(mutation.copy_value_from(value.view()));
    }

    auto after_tick_root = input.view(nullptr, source_tick_time);
    auto after_tick_bundle = after_tick_root.as_bundle();
    auto after_tick_ref  = after_tick_bundle.field("ref");
    REQUIRE(after_tick_ref.valid());
    REQUIRE_FALSE(after_tick_ref.modified());
    REQUIRE(after_tick_ref.last_modified_time() == bind_time);

    auto after_tick_reference = after_tick_ref.value().clone();
    REQUIRE(after_tick_reference.as<TimeSeriesReference>() == TimeSeriesReference{target.view(source_tick_time)});
}

TEST_CASE("TimeSeriesReference: output alternatives are keyed by starting view and requested schema")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *named_bundle      = registry.tsb("TimeSeriesReferenceAlternativeKeyNamed", {{"value", ts_int}});
    const auto *structural_bundle = registry.un_named_tsb({{"value", ts_int}});
    const auto *ref_named         = registry.ref(named_bundle);
    const auto *ref_structural    = registry.ref(structural_bundle);

    TSOutput target{*named_bundle};
    {
        Value value{17};
        auto  target_data = target.data_view();
        auto  bundle = target_data.as_bundle();
        auto  child = bundle.field("value");
        auto  mutation = child.begin_mutation(MIN_ST);
        REQUIRE(mutation.copy_value_from(value.view()));
    }

    auto source = target.view(MIN_ST);
    const auto before_alternatives = target.dynamic_storage_metrics();
    auto named_ref_handle = source.binding_for(*ref_named);
    auto structural_ref_handle = source.binding_for(*ref_structural);
    const auto after_alternatives = target.dynamic_storage_metrics();

    CHECK(after_alternatives.live_bytes > before_alternatives.live_bytes);
    CHECK(after_alternatives.reserved_bytes > before_alternatives.reserved_bytes);

    REQUIRE(named_ref_handle.schema() == ref_named);
    REQUIRE(structural_ref_handle.schema() == ref_structural);
    REQUIRE(named_ref_handle.data_view().data() != structural_ref_handle.data_view().data());

    const auto named_ref_value = named_ref_handle.view(MIN_ST).value().clone();
    const auto structural_ref_value = structural_ref_handle.view(MIN_ST).value().clone();

    REQUIRE(named_ref_value.as<TimeSeriesReference>().target_schema() == named_bundle);
    REQUIRE(structural_ref_value.as<TimeSeriesReference>().target_schema() == structural_bundle);
}

TEST_CASE("TimeSeriesReference: to-REF metrics include compiled plan trees")
{
    using namespace hgraph;
    constexpr std::size_t child_count = 64;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *ref_int  = registry.ref(ts_int);
    const auto *source_list = registry.tsl(ts_int, child_count);
    const auto *requested_list = registry.tsl(ref_int, child_count);
    const auto *root = registry.tsb(
        "TimeSeriesReferenceAlternativePlanMetricsRoot",
        {{"scalar", ts_int}, {"wide", source_list}});

    TSOutput output{*root};
    auto     source_view = output.view(MIN_ST);
    auto     source = source_view.as_bundle();

    const auto before_scalar = output.dynamic_storage_metrics();
    const auto scalar = source.field("scalar").binding_for(*ref_int);
    const auto after_scalar = output.dynamic_storage_metrics();
    const auto scalar_data = scalar.data_view().dynamic_storage_metrics();

    const auto before_wide = after_scalar;
    const auto wide = source.field("wide").binding_for(*requested_list);
    const auto after_wide = output.dynamic_storage_metrics();
    const auto wide_data = wide.data_view().dynamic_storage_metrics();

    const auto scalar_non_data_live =
        (after_scalar.live_bytes - before_scalar.live_bytes) - scalar_data.live_bytes;
    const auto scalar_non_data_reserved =
        (after_scalar.reserved_bytes - before_scalar.reserved_bytes) - scalar_data.reserved_bytes;
    const auto wide_non_data_live =
        (after_wide.live_bytes - before_wide.live_bytes) - wide_data.live_bytes;
    const auto wide_non_data_reserved =
        (after_wide.reserved_bytes - before_wide.reserved_bytes) - wide_data.reserved_bytes;

    // Both alternatives own the same state type. The wide alternative also
    // owns one compiled child-plan entry per fixed-list element, which must be
    // visible independently of the TSData storage those plans operate on.
    CHECK(wide_non_data_live > scalar_non_data_live);
    CHECK(wide_non_data_reserved > scalar_non_data_reserved);
}

TEST_CASE("TimeSeriesReference: from-REF metrics include endpoint plan and schema trees")
{
    using namespace hgraph;
    constexpr std::size_t child_count = 64;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *ref_int  = registry.ref(ts_int);
    const auto *list     = registry.tsl(ts_int, child_count);
    const auto *ref_list = registry.ref(list);
    const auto *root = registry.tsb(
        "TimeSeriesReferenceFromRefPlanMetricsRoot",
        {{"scalar", ref_int}, {"wide", ref_list}});

    TSOutput output{*root};
    auto     source_view = output.view(MIN_ST);
    auto     source = source_view.as_bundle();

    const auto before_scalar = output.dynamic_storage_metrics();
    const auto scalar = source.field("scalar").binding_for(*ts_int);
    const auto after_scalar = output.dynamic_storage_metrics();
    const auto scalar_data = scalar.data_view().dynamic_storage_metrics();

    const auto before_wide = after_scalar;
    const auto wide = source.field("wide").binding_for(*list);
    const auto after_wide = output.dynamic_storage_metrics();
    const auto wide_data = wide.data_view().dynamic_storage_metrics();

    const auto scalar_non_data_live =
        (after_scalar.live_bytes - before_scalar.live_bytes) - scalar_data.live_bytes;
    const auto scalar_non_data_reserved =
        (after_scalar.reserved_bytes - before_scalar.reserved_bytes) - scalar_data.reserved_bytes;
    const auto wide_non_data_live =
        (after_wide.live_bytes - before_wide.live_bytes) - wide_data.live_bytes;
    const auto wide_non_data_reserved =
        (after_wide.reserved_bytes - before_wide.reserved_bytes) - wide_data.reserved_bytes;

    // Fixed structural dereferencing copies the endpoint-schema topology and
    // compiles a matching endpoint plan. Both independently own vector trees.
    CHECK(wide_non_data_live > scalar_non_data_live);
    CHECK(wide_non_data_reserved > scalar_non_data_reserved);
}

TEST_CASE("TimeSeriesReference: interior from-REF metrics include leaf observers")
{
    using namespace hgraph;
    constexpr std::size_t child_count = 64;

    auto       &registry   = TypeRegistry::instance();
    const auto *int_meta   = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int     = registry.ts(int_meta);
    const auto *ref_int    = registry.ref(ts_int);
    const auto *ref_list   = registry.tsl(ref_int, child_count);
    const auto *value_list = registry.tsl(ts_int, child_count);

    TSOutput refs{*ref_list};
    const auto [t1, t2] = sequential_times<2>();

    // The adapter observes every reference leaf of the list. Releasing its
    // subscriptions frees those observers and leaves the compiled plan, so
    // the difference is the observers' storage.
    auto handle = refs.view(t1).binding_for(*value_list);
    const auto alternative_bytes = [&] {
        const auto total = refs.dynamic_storage_metrics();
        const auto own   = refs.data_view().dynamic_storage_metrics();
        const auto data  = handle.data_view().dynamic_storage_metrics();
        return std::pair{total.live_bytes - own.live_bytes - data.live_bytes,
                         total.reserved_bytes - own.reserved_bytes - data.reserved_bytes};
    };
    const auto observed = alternative_bytes();

    refs.release_alternative_subscriptions(t2);
    const auto released = alternative_bytes();

    const auto per_leaf = sizeof(void *) + sizeof(std::size_t);
    CHECK(observed.first - released.first >= child_count * per_leaf);
    CHECK(observed.second - released.second >= child_count * per_leaf);
}

TEST_CASE("TimeSeriesReference: interior from-REF metrics include compiled plan trees")
{
    using namespace hgraph;
    constexpr std::size_t child_count = 64;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *ref_int  = registry.ref(ts_int);
    const auto *narrow_source = registry.tsl(ref_int, 1);
    const auto *narrow_requested = registry.tsl(ts_int, 1);
    const auto *wide_source = registry.tsl(ref_int, child_count);
    const auto *wide_requested = registry.tsl(ts_int, child_count);
    const auto *root = registry.tsb(
        "TimeSeriesReferenceInteriorFromRefPlanMetricsRoot",
        {{"narrow", narrow_source}, {"wide", wide_source}});

    TSOutput output{*root};
    auto     source_view = output.view(MIN_ST);
    auto     source = source_view.as_bundle();

    const auto before_narrow = output.dynamic_storage_metrics();
    const auto narrow = source.field("narrow").binding_for(*narrow_requested);
    const auto after_narrow = output.dynamic_storage_metrics();
    const auto narrow_data = narrow.data_view().dynamic_storage_metrics();

    const auto before_wide = after_narrow;
    const auto wide = source.field("wide").binding_for(*wide_requested);
    const auto after_wide = output.dynamic_storage_metrics();
    const auto wide_data = wide.data_view().dynamic_storage_metrics();

    const auto narrow_non_data_live =
        (after_narrow.live_bytes - before_narrow.live_bytes) - narrow_data.live_bytes;
    const auto narrow_non_data_reserved =
        (after_narrow.reserved_bytes - before_narrow.reserved_bytes) - narrow_data.reserved_bytes;
    const auto wide_non_data_live =
        (after_wide.live_bytes - before_wide.live_bytes) - wide_data.live_bytes;
    const auto wide_non_data_reserved =
        (after_wide.reserved_bytes - before_wide.reserved_bytes) - wide_data.reserved_bytes;

    CHECK(wide_non_data_live > narrow_non_data_live);
    CHECK(wide_non_data_reserved > narrow_non_data_reserved);
}

TEST_CASE("TimeSeriesReference: to-REF alternative stores fixed list children through TSData")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *ref_int  = registry.ref(ts_int);
    const auto *source_schema = registry.tsl(ts_int, 2);
    const auto *requested_schema = registry.tsl(ref_int, 2);

    TSOutput target{*source_schema};
    auto     target_data = target.data_view();
    auto     source_list = target_data.as_list();
    {
        Value one{1};
        auto  mutation = source_list.at(0).begin_mutation(MIN_ST);
        REQUIRE(mutation.copy_value_from(one.view()));
    }
    {
        Value two{2};
        auto  mutation = source_list.at(1).begin_mutation(MIN_ST);
        REQUIRE(mutation.copy_value_from(two.view()));
    }

    auto source_output = target.view(MIN_ST);
    auto source_output_list = source_output.as_list();
    auto first_ref_handle = source_output_list.at(0).binding_for(*ref_int);
    auto second_ref_handle = source_output_list.at(1).binding_for(*ref_int);
    REQUIRE(first_ref_handle.data_view().data() != second_ref_handle.data_view().data());
    REQUIRE(first_ref_handle.view(MIN_ST).value().checked_as<TimeSeriesReference>() ==
            TimeSeriesReference{source_output_list.at(0)});
    REQUIRE(second_ref_handle.view(MIN_ST).value().checked_as<TimeSeriesReference>() ==
            TimeSeriesReference{source_output_list.at(1)});

    auto handle = target.view(MIN_ST).binding_for(*requested_schema);
    REQUIRE(handle.schema() == requested_schema);
    REQUIRE(handle.storage_type().record() != nullptr);
    REQUIRE(handle.type_ref().as_role().role() == TypeRole::Output);
    const auto requested_data_type = TSDataPlanFactory::instance().data_type_for(requested_schema);
    REQUIRE(handle.type_ref().plan() == requested_data_type.plan());

    TSData data_owner{requested_data_type};
    TSOutputHandle wrong_role{&target, data_owner.view()};
    REQUIRE_THROWS_AS(wrong_role.type_ref(), std::invalid_argument);

    auto projected_view = handle.view(MIN_ST);
    REQUIRE(projected_view.valid());
    REQUIRE(projected_view.modified());
    auto projected_list = projected_view.as_list();
    REQUIRE(projected_list.size() == 2);

    const auto  first_value  = projected_list.at(0).value();
    const auto  second_value = projected_list.at(1).value();
    const auto &first        = first_value.checked_as<TimeSeriesReference>();
    const auto &second       = second_value.checked_as<TimeSeriesReference>();
    REQUIRE(first.target_schema() == ts_int);
    REQUIRE(second.target_schema() == ts_int);
    REQUIRE(first == TimeSeriesReference{source_output_list.at(0)});
    REQUIRE(second == TimeSeriesReference{source_output_list.at(1)});
}

TEST_CASE("TimeSeriesReference: fixed to-REF owns Data storage behind an Output role facade")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *ref = registry.ref(ts);
    const auto *source_nested = registry.tsb("ToRefRoleSourceNested", {{"value", ts}});
    // The requested bundles are unnamed: two named bundles match only by
    // name (runtime spec WIR-15).
    const auto *requested_nested = registry.un_named_tsb({{"value", ref}});
    const auto *source_root = registry.tsb("ToRefRoleSourceRoot", {{"nested", source_nested}});
    const auto *requested_root = registry.un_named_tsb({{"nested", requested_nested}});

    TSOutput target{source_root};
    auto target_view = target.view(MIN_ST);
    auto target_bundle = target_view.as_bundle();
    auto target_nested_view = target_bundle.field("nested");
    auto target_nested = target_nested_view.as_bundle();
    Value stored{std::int32_t{42}};
    REQUIRE(target_nested.field("value").begin_mutation(MIN_ST).copy_value_from(stored.view()));

    auto handle = target.view(MIN_ST).binding_for(*requested_root);
    const auto data_type = TSDataPlanFactory::instance().data_type_for(requested_root);
    REQUIRE(handle.storage_type().record() != nullptr);
    REQUIRE(handle.type_ref().as_role().role() == TypeRole::Output);
    REQUIRE(handle.type_ref().plan() == data_type.plan());
    REQUIRE(std::string{handle.type_ref().record()->implementation_name()} ==
            "ts.alternative.to-ref.output");

    auto projected = handle.view(MIN_ST);
    REQUIRE(projected.type_ref() == handle.type_ref());
    auto projected_bundle = projected.as_bundle();
    auto projected_nested_view = projected_bundle.field("nested");
    REQUIRE(projected_nested_view.type_ref().as_role().role() == TypeRole::Output);
    REQUIRE(std::string{projected_nested_view.type_ref().record()->implementation_name()} ==
            "ts.fixed.output.embedded");
    auto projected_nested = projected_nested_view.as_bundle();
    const auto reference_value = projected_nested.field("value").value();
    REQUIRE(reference_value.checked_as<TimeSeriesReference>() ==
            TimeSeriesReference{target_nested.field("value")});

    TSData owner{data_type};
    REQUIRE(owner.type_ref().role() == TypeRole::Data);
    TSOutputHandle wrong_role{&target, owner.view()};
    REQUIRE_THROWS_AS(wrong_role.type_ref(), std::invalid_argument);
}

TEST_CASE("TimeSeriesReference: to-REF TSD alternative keeps keys synchronized")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *ref_int  = registry.ref(ts_int);
    const auto *source_schema = registry.tsd(int_meta, ts_int);
    const auto *requested_schema = registry.tsd(int_meta, ref_int);

    TSOutput target{*source_schema};
    Value    key_one{1};
    Value    key_two{2};
    {
        Value value{11};
        auto  data = target.data_view();
        auto  dict = data.as_dict();
        auto  mutation = dict.begin_mutation(MIN_ST);
        auto  child = mutation.at(key_one.view());
        auto  child_mutation = child.begin_mutation(MIN_ST);
        REQUIRE(child_mutation.copy_value_from(value.view()));
    }

    auto handle       = target.view(MIN_ST).binding_for(*requested_schema);
    auto initial_view = handle.view(MIN_ST);
    auto initial_dict = initial_view.as_dict();
    REQUIRE(initial_dict.contains(key_one.view()));
    REQUIRE(range_count(initial_dict.items()) == 1);

    const auto t2 = MIN_ST + TimeDelta{1};
    {
        Value value{22};
        auto  data = target.data_view();
        auto  dict = data.as_dict();
        auto  mutation = dict.begin_mutation(t2);
        auto  child = mutation.at(key_two.view());
        auto  child_mutation = child.begin_mutation(t2);
        REQUIRE(child_mutation.copy_value_from(value.view()));
    }

    auto add_view  = handle.view(t2);
    auto after_add = add_view.as_dict();
    REQUIRE(after_add.modified());
    REQUIRE(after_add.contains(key_one.view()));
    REQUIRE(after_add.contains(key_two.view()));
    REQUIRE(range_count(after_add.items()) == 2);
    auto source_after_add = target.view(t2);
    auto source_after_add_dict = source_after_add.as_dict();
    REQUIRE(after_add.at(key_one.view()).value().checked_as<TimeSeriesReference>() ==
            TimeSeriesReference{source_after_add_dict.at(key_one.view())});
    REQUIRE(after_add.at(key_two.view()).value().checked_as<TimeSeriesReference>() ==
            TimeSeriesReference{source_after_add_dict.at(key_two.view())});

    auto value_snapshot = add_view.value().clone();
    auto value_map = value_snapshot.as_map();
    REQUIRE(value_map.contains(key_one.view()));
    REQUIRE(value_map.contains(key_two.view()));
    REQUIRE(value_map.at(key_two.view()).checked_as<TimeSeriesReference>() ==
            TimeSeriesReference{source_after_add_dict.at(key_two.view())});

    const auto t3 = t2 + TimeDelta{1};
    {
        auto data = target.data_view();
        auto dict = data.as_dict();
        auto mutation = dict.begin_mutation(t3);
        REQUIRE(mutation.erase(key_one.view()));
    }

    auto remove_view  = handle.view(t3);
    auto after_remove = remove_view.as_dict();
    REQUIRE(after_remove.modified());
    REQUIRE_FALSE(after_remove.contains(key_one.view()));
    REQUIRE(after_remove.contains(key_two.view()));
    REQUIRE(range_count(after_remove.items()) == 1);
    auto delta_snapshot = remove_view.delta_value().clone();
    auto delta_bundle = delta_snapshot.as_bundle();
    auto removed_keys = delta_bundle.field("removed").as_set();
    REQUIRE(removed_keys.contains(key_one.view()));
}

TEST_CASE("TimeSeriesReference: to-REF TSD path constructs normal child structures before REF leaves")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *ref_int  = registry.ref(ts_int);
    const auto *source_list = registry.tsl(ts_int, 2);
    const auto *requested_list = registry.tsl(ref_int, 2);
    const auto *source_bundle = registry.tsb("TimeSeriesReferenceTSDPathSourceBundle", {{"items", source_list}});
    const auto *requested_bundle =
        registry.un_named_tsb({{"items", requested_list}});  // unnamed: WIR-15
    const auto *source_schema = registry.tsd(int_meta, source_bundle);
    const auto *requested_schema = registry.tsd(int_meta, requested_bundle);

    TSOutput target{*source_schema};
    Value    key_one{1};
    Value    key_two{2};

    {
        auto data = target.data_view();
        auto dict = data.as_dict();
        auto dict_mutation = dict.begin_mutation(MIN_ST);
        auto child = dict_mutation.at(key_one.view());
        auto bundle = child.as_bundle();
        auto items_child = bundle.field("items");
        auto items = items_child.as_list();
        Value first{11};
        Value second{12};
        REQUIRE(items.at(0).begin_mutation(MIN_ST).copy_value_from(first.view()));
        REQUIRE(items.at(1).begin_mutation(MIN_ST).copy_value_from(second.view()));
    }

    auto target_view = target.view(MIN_ST);
    auto handle = target_view.binding_for(*requested_schema);
    auto handle_view = handle.view(MIN_ST);
    auto projected = handle_view.as_dict();
    REQUIRE(projected.contains(key_one.view()));
    REQUIRE(projected.at(key_one.view()).schema() == requested_bundle);

    auto projected_child = projected.at(key_one.view());
    auto projected_bundle = projected_child.as_bundle();
    auto projected_items_child = projected_bundle.field("items");
    auto projected_items = projected_items_child.as_list();
    REQUIRE(projected_items.at(0).schema() == ref_int);
    REQUIRE(projected_items.at(1).schema() == ref_int);

    auto source_view = target.view(MIN_ST);
    auto source = source_view.as_dict();
    auto source_child = source.at(key_one.view());
    auto source_bundle_view = source_child.as_bundle();
    auto source_items_child = source_bundle_view.field("items");
    auto source_items = source_items_child.as_list();
    REQUIRE(projected_items.at(0).value().checked_as<TimeSeriesReference>() ==
            TimeSeriesReference{source_items.at(0)});
    REQUIRE(projected_items.at(1).value().checked_as<TimeSeriesReference>() ==
            TimeSeriesReference{source_items.at(1)});

    const auto t2 = MIN_ST + TimeDelta{1};
    {
        auto data = target.data_view();
        auto dict = data.as_dict();
        auto dict_mutation = dict.begin_mutation(t2);
        auto child = dict_mutation.at(key_two.view());
        auto bundle = child.as_bundle();
        auto items_child = bundle.field("items");
        auto items = items_child.as_list();
        Value first{21};
        Value second{22};
        REQUIRE(items.at(0).begin_mutation(t2).copy_value_from(first.view()));
        REQUIRE(items.at(1).begin_mutation(t2).copy_value_from(second.view()));
    }

    auto after_add_view = handle.view(t2);
    auto after_add = after_add_view.as_dict();
    REQUIRE(after_add.modified());
    REQUIRE(after_add.contains(key_one.view()));
    REQUIRE(after_add.contains(key_two.view()));
    REQUIRE(range_count(after_add.items()) == 2);
    REQUIRE(after_add.at(key_two.view()).schema() == requested_bundle);

    auto added_child = after_add.at(key_two.view());
    auto added_bundle = added_child.as_bundle();
    auto added_items_child = added_bundle.field("items");
    auto added_items = added_items_child.as_list();
    auto source_after_add_view = target.view(t2);
    auto source_after_add = source_after_add_view.as_dict();
    auto source_added_child = source_after_add.at(key_two.view());
    auto source_added_bundle = source_added_child.as_bundle();
    auto source_added_items_child = source_added_bundle.field("items");
    auto source_added_items = source_added_items_child.as_list();
    REQUIRE(added_items.at(0).value().checked_as<TimeSeriesReference>() ==
            TimeSeriesReference{source_added_items.at(0)});
    REQUIRE(added_items.at(1).value().checked_as<TimeSeriesReference>() ==
            TimeSeriesReference{source_added_items.at(1)});
}

TEST_CASE("TimeSeriesReference: to-REF nested TSD alternative keeps each proxy subscribed")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *ref_int  = registry.ref(ts_int);
    const auto *source_inner_schema = registry.tsd(int_meta, ts_int);
    const auto *requested_inner_schema = registry.tsd(int_meta, ref_int);
    const auto *source_schema = registry.tsd(int_meta, source_inner_schema);
    const auto *requested_schema = registry.tsd(int_meta, requested_inner_schema);

    TSOutput target{*source_schema};
    Value    outer_key{1};
    Value    inner_key_one{11};
    Value    inner_key_two{22};

    {
        Value value{11};
        auto  target_data = target.data_view();
        auto  source_dict = target_data.as_dict();
        auto  outer_mutation = source_dict.begin_mutation(MIN_ST);
        auto  inner = outer_mutation.at(outer_key.view());
        auto  inner_dict = inner.as_dict();
        auto  inner_mutation = inner_dict.begin_mutation(MIN_ST);
        auto  child = inner_mutation.at(inner_key_one.view());
        auto  child_mutation = child.begin_mutation(MIN_ST);
        REQUIRE(child_mutation.copy_value_from(value.view()));
    }

    auto handle = target.view(MIN_ST).binding_for(*requested_schema);
    auto projected_view = handle.view(MIN_ST);
    auto projected_dict = projected_view.as_dict();
    REQUIRE(projected_dict.contains(outer_key.view()));
    auto projected_inner_child = projected_dict.at(outer_key.view());
    auto projected_inner = projected_inner_child.as_dict();
    REQUIRE(projected_inner.contains(inner_key_one.view()));
    REQUIRE(range_count(projected_inner.items()) == 1);
    const auto t2 = MIN_ST + TimeDelta{1};
    {
        Value value{22};
        auto  target_data = target.data_view();
        auto  source_dict = target_data.as_dict();
        auto  outer_child = source_dict.at(outer_key.view());
        auto  inner_dict = outer_child.as_dict();
        auto  inner_mutation = inner_dict.begin_mutation(t2);
        auto  child = inner_mutation.at(inner_key_two.view());
        auto  child_mutation = child.begin_mutation(t2);
        REQUIRE(child_mutation.copy_value_from(value.view()));
    }

    auto after_add_view = handle.view(t2);
    auto after_add_dict = after_add_view.as_dict();
    auto after_add_inner_child = after_add_dict.at(outer_key.view());
    auto after_add_inner = after_add_inner_child.as_dict();
    REQUIRE(after_add_inner.modified());
    REQUIRE(after_add_inner.contains(inner_key_one.view()));
    REQUIRE(after_add_inner.contains(inner_key_two.view()));
    REQUIRE(range_count(after_add_inner.items()) == 2);

    auto source_after_add = target.view(t2);
    auto source_after_add_dict = source_after_add.as_dict();
    auto source_after_add_inner_child = source_after_add_dict.at(outer_key.view());
    auto source_after_add_inner = source_after_add_inner_child.as_dict();
    REQUIRE(after_add_inner.at(inner_key_two.view()).value().checked_as<TimeSeriesReference>() ==
            TimeSeriesReference{source_after_add_inner.at(inner_key_two.view())});
}

TEST_CASE("TimeSeriesReference: from-REF alternative binds peered target and follows target ticks")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *ref_int  = registry.ref(ts_int);

    TSOutput first_target{*ts_int};
    TSOutput second_target{*ts_int};
    TSOutput ref_output{*ref_int};

    const auto [t1, t2, t3, t4, t5] = sequential_times<5>();

    set_output_value(first_target, 11, t1);
    set_output_reference(ref_output, TimeSeriesReference{first_target.view(t1)}, t2);

    auto handle = ref_output.view(t2).binding_for(*ts_int);
    auto dereferenced = handle.view(t2);
    REQUIRE(dereferenced.valid());
    REQUIRE(dereferenced.modified());
    REQUIRE(dereferenced.value().checked_as<std::int32_t>() == 11);
    REQUIRE(dereferenced.last_modified_time() == t2);

    set_output_value(first_target, 12, t3);
    auto after_target_tick = handle.view(t3);
    REQUIRE(after_target_tick.valid());
    REQUIRE(after_target_tick.modified());
    REQUIRE(after_target_tick.value().checked_as<std::int32_t>() == 12);

    set_output_value(second_target, 21, t4);
    set_output_reference(ref_output, TimeSeriesReference{second_target.view(t4)}, t4);
    auto after_rebind = handle.view(t4);
    REQUIRE(after_rebind.valid());
    REQUIRE(after_rebind.modified());
    REQUIRE(after_rebind.value().checked_as<std::int32_t>() == 21);
    REQUIRE(after_rebind.last_modified_time() == t4);

    set_output_reference(ref_output, TimeSeriesReference::empty(ts_int), t5);
    auto after_unbind = handle.view(t5);
    // TS-7 / TS-17 / hgraph#2114: a cleared scalar from-REF forwarding output
    // wakes watchers and reads invalid, unmodified, with time never (and saves
    // MIN_DT in its adapter checkpoint, even after the prior target ticks later).
    REQUIRE_FALSE(after_unbind.valid());
    REQUIRE_FALSE(after_unbind.modified());
    REQUIRE(after_unbind.last_modified_time() == MIN_DT);
    {
        const auto images = ref_output.capture_checkpoint_alternatives();
        REQUIRE(images.size() == 1);
        CHECK(images[0].clocks.last_modified_time == MIN_DT);
        CHECK_FALSE(images[0].clocks.sampled_binding);
    }

    const auto t6 = t5 + MIN_TD;
    set_output_value(second_target, 22, t6);
    auto after_prior_tick = handle.view(t6);
    CHECK_FALSE(after_prior_tick.valid());
    CHECK_FALSE(after_prior_tick.modified());
    CHECK(after_prior_tick.last_modified_time() == MIN_DT);
    {
        const auto images = ref_output.capture_checkpoint_alternatives();
        REQUIRE(images.size() == 1);
        CHECK(images[0].clocks.last_modified_time == MIN_DT);
    }
}

TEST_CASE("TimeSeriesReference: from-REF set alternative rebinds target links")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *set_schema  = registry.tss(int_meta);
    const auto *ref_set     = registry.ref(set_schema);

    TSOutput first_target{*set_schema};
    TSOutput second_target{*set_schema};
    TSOutput ref_output{*ref_set};

    const auto [t1, t2, t3, t4, t5] = sequential_times<5>();

    add_set_values(first_target, {std::int32_t{1}, std::int32_t{2}}, t1);
    set_output_reference(ref_output, TimeSeriesReference{first_target.view(t1)}, t2);

    auto handle       = ref_output.view(t2).binding_for(*set_schema);
    TSInput follower{TSInputBuilderFactory::checked_builder_for(*set_schema, TSEndpointSchema::peered(set_schema))};
    follower.view(nullptr, t2).bind_output_sampled(ref_output.view(t2), t2);
    auto dereferenced = handle.view(t2);
    auto set          = dereferenced.as_set();
    Value one{std::int32_t{1}};
    Value two{std::int32_t{2}};
    Value three{std::int32_t{3}};
    Value four{std::int32_t{4}};
    REQUIRE(dereferenced.valid());
    REQUIRE(dereferenced.modified());
    REQUIRE(set.size() == 2);
    REQUIRE(set.contains(one.view()));
    REQUIRE(set.contains(two.view()));

    add_set_values(second_target, {std::int32_t{3}}, t3);
    set_output_reference(ref_output, TimeSeriesReference{second_target.view(t3)}, t3);

    auto after_rebind = handle.view(t3);
    auto rebound_set  = after_rebind.as_set();
    REQUIRE(after_rebind.valid());
    REQUIRE(after_rebind.modified());
    REQUIRE(rebound_set.size() == 1);
    REQUIRE_FALSE(rebound_set.contains(one.view()));
    REQUIRE(rebound_set.contains(three.view()));
    REQUIRE(std::ranges::equal(rebound_set.added(), std::array{three.view()}));
    REQUIRE(std::ranges::is_permutation(rebound_set.removed(), std::array{one.view(), two.view()}));

    add_set_values(second_target, {std::int32_t{4}}, t4);
    auto after_target_tick = handle.view(t4);
    auto ticked_set        = after_target_tick.as_set();
    REQUIRE(after_target_tick.valid());
    REQUIRE(after_target_tick.modified());
    REQUIRE(ticked_set.size() == 2);
    REQUIRE(ticked_set.contains(three.view()));
    REQUIRE(ticked_set.contains(four.view()));

    set_output_reference(ref_output, TimeSeriesReference::empty(set_schema), t5);
    auto after_unbind = handle.view(t5);
    auto unbound_set  = after_unbind.as_set();
    // TS-7 / TS-17 / hgraph#2114: an invalidated from-REF forwarding output
    // reads invalid, unmodified, with time never; TS-15 removals belong to the
    // keyed input following it.
    REQUIRE_FALSE(after_unbind.valid());
    REQUIRE_FALSE(after_unbind.modified());
    REQUIRE(after_unbind.last_modified_time() == MIN_DT);
    REQUIRE(unbound_set.size() == 0);
    REQUIRE_FALSE(unbound_set.contains(three.view()));
    REQUIRE(std::ranges::empty(unbound_set.removed()));

    auto follower_after_unbind = follower.view(nullptr, t5);
    const auto follower_set    = follower_after_unbind.as_set();
    REQUIRE_FALSE(follower_after_unbind.valid());
    REQUIRE(follower_after_unbind.modified());
    REQUIRE(follower_set.size() == 0);
    REQUIRE(std::ranges::is_permutation(follower_set.removed(), std::array{three.view(), four.view()}));
}

TEST_CASE("TimeSeriesReference: elementwise from-REF dict alternative follows per-key references")
{
    using namespace hgraph;
    auto       &registry  = TypeRegistry::instance();
    const auto *int_meta  = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int    = registry.ts(int_meta);
    const auto *ref_ts    = registry.ref(ts_int);
    const auto *source_schema    = registry.tsd(int_meta, ref_ts);   // TSD[int, REF[TS[int]]]
    const auto *requested_schema = registry.tsd(int_meta, ts_int);   // TSD[int, TS[int]]

    TSOutput target_a{*ts_int};
    TSOutput target_b{*ts_int};
    TSOutput source{*source_schema};

    const auto [t1, t2, t3, t4, t5] = sequential_times<5>();
    Value key_one{std::int32_t{1}};
    Value key_two{std::int32_t{2}};

    set_output_value(target_a, 11, t1);

    // key 1 -> ref(target_a)
    {
        Value ref_value{TimeSeriesReference{target_a.view(t2)}};
        auto  data     = source.data_view();
        auto  dict     = data.as_dict();
        auto  mutation = dict.begin_mutation(t2);
        auto  child    = mutation.at(key_one.view());
        REQUIRE(child.begin_mutation(t2).copy_value_from(ref_value.view()));
    }

    auto handle       = source.view(t2).binding_for(*requested_schema);
    REQUIRE(std::string{handle.type_ref().record()->implementation_name()} ==
            "ts.alternative.interior-ref.output");
    auto dereferenced = handle.view(t2);
    auto dict         = dereferenced.as_dict();
    REQUIRE(dereferenced.valid());
    REQUIRE(dereferenced.modified());
    REQUIRE(dict.size() == 1);
    REQUIRE(dict.contains(key_one.view()));
    REQUIRE(dict.at(key_one.view()).value().checked_as<std::int32_t>() == 11);

    // The referenced target ticks: write-through, no proxy involvement.
    set_output_value(target_a, 12, t3);
    {
        auto view = handle.view(t3);
        auto d    = view.as_dict();
        REQUIRE(d.at(key_one.view()).value().checked_as<std::int32_t>() == 12);
        REQUIRE(d.at(key_one.view()).last_modified_time() == t3);
    }

    // RETARGET key 1 to target_b: the proxy refreshes the LIVE slot.
    set_output_value(target_b, 22, t3);
    {
        Value ref_value{TimeSeriesReference{target_b.view(t4)}};
        auto  data        = source.data_view();
        auto  source_dict = data.as_dict();
        auto  mutation    = source_dict.begin_mutation(t4);
        auto  child       = mutation.at(key_one.view());
        REQUIRE(child.begin_mutation(t4).copy_value_from(ref_value.view()));
    }
    auto retargeted = handle.view(t4);
    auto retargeted_dict = retargeted.as_dict();
    REQUIRE(retargeted.modified());
    REQUIRE(retargeted_dict.at(key_one.view()).value().checked_as<std::int32_t>() == 22);

    // A NEW key materialises its own link.
    {
        Value ref_value{TimeSeriesReference{target_a.view(t5)}};
        auto  data        = source.data_view();
        auto  source_dict = data.as_dict();
        auto  mutation    = source_dict.begin_mutation(t5);
        auto  child       = mutation.at(key_two.view());
        REQUIRE(child.begin_mutation(t5).copy_value_from(ref_value.view()));
    }
    auto grown = handle.view(t5);
    auto grown_dict = grown.as_dict();
    REQUIRE(grown_dict.size() == 2);
    REQUIRE(grown_dict.at(key_two.view()).value().checked_as<std::int32_t>() == 12);
}

TEST_CASE("TimeSeriesReference: same-cycle interior-REF resurrection eagerly restores retained links")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *ref = registry.ref(ts);
    const auto *source_schema = registry.tsd(integer, ref);
    const auto *requested_schema = registry.tsd(integer, ts);

    TSOutput target_a{ts};
    TSOutput target_b{ts};
    TSOutput source{source_schema};
    const auto [t1, t2, t3, t4, t5] = sequential_times<5>();
    Value key{1};
    set_output_value(target_a, 11, t1);
    set_output_value(target_b, 21, t1);
    {
        auto source_data = source.data_view();
        auto mutation = source_data.as_dict().begin_mutation(t1);
        auto child = mutation.at(key.view());
        Value reference{TimeSeriesReference{target_a.view(t1)}};
        REQUIRE(child.begin_mutation(t1).copy_value_from(reference.view()));
    }

    auto handle = source.view(t1).binding_for(*requested_schema);
    auto initial = handle.view(t1);
    auto initial_dict = initial.as_dict();
    const auto slot = initial_dict.find_slot(key.view());
    const auto child_address = initial_dict.at_slot(slot).data_view().data();
    const auto capacity = initial_dict.slot_capacity();
    REQUIRE(initial_dict.at(key.view()).value().checked_as<std::int32_t>() == 11);

    ReferenceSlotObserver observer;
    initial_dict.key_set().data_view().as_set().subscribe_slot_observer(&observer);
    {
        auto source_data = source.data_view();
        auto mutation = source_data.as_dict().begin_mutation(t2);
        REQUIRE(mutation.erase(key.view()));
        auto retained = mutation.at(key.view());
        // The key returns as a new member, without its old designation (hgraph#2448).
        REQUIRE_FALSE(retained.has_current_value());
        Value reference{TimeSeriesReference{target_a.view(t2)}};
        REQUIRE(retained.begin_mutation(t2).copy_value_from(reference.view()));
    }

    auto resurrected_view = handle.view(t2);
    auto resurrected = resurrected_view.as_dict();
    REQUIRE(resurrected.contains(key.view()));
    REQUIRE(resurrected.at_slot(slot).data_view().data() == child_address);
    REQUIRE(resurrected.slot_capacity() == capacity);
    REQUIRE_FALSE(resurrected.slot_added(slot));
    REQUIRE_FALSE(resurrected.slot_removed(slot));
    REQUIRE(resurrected.at(key.view()).value().checked_as<std::int32_t>() == 11);
    REQUIRE(observer.events == std::vector<std::string>{
                                   "remove:" + std::to_string(slot),
                                   "insert:" + std::to_string(slot)});

    set_output_value(target_a, 12, t3);
    auto after_old_target_tick = handle.view(t3);
    REQUIRE(after_old_target_tick.as_dict().at(key.view()).value().checked_as<std::int32_t>() == 12);

    {
        auto source_data = source.data_view();
        auto child = source_data.as_dict().at(key.view());
        Value reference{TimeSeriesReference{target_b.view(t4)}};
        REQUIRE(child.begin_mutation(t4).copy_value_from(reference.view()));
    }
    auto after_retarget = handle.view(t4);
    REQUIRE(after_retarget.as_dict().at(key.view()).value().checked_as<std::int32_t>() == 21);
    set_output_value(target_b, 22, t5);
    auto after_new_target_tick = handle.view(t5);
    REQUIRE(after_new_target_tick.as_dict().at(key.view()).value().checked_as<std::int32_t>() == 22);
    REQUIRE(std::ranges::count(observer.events, "insert:" + std::to_string(slot)) == 1);
    after_new_target_tick.as_dict().key_set().data_view().as_set().unsubscribe_slot_observer(&observer);
}

TEST_CASE("TimeSeriesReference: interior from-REF link children expire with their removed slot",
          "[reference][expiry]")
{
    // hgraph#2065: a from-REF dictionary's children are non-keyed target
    // links. Removing the slot that holds one stops it, and from the next
    // cycle the link is expired whatever it showed: a saved REF to it names no
    // endpoint, even though the producer lives on. A live slot's link, bound or
    // unbound, stays an endpoint.
    using namespace hgraph;
    auto       &registry         = TypeRegistry::instance();
    const auto *integer          = registry.register_scalar<std::int32_t>("int32");
    const auto *ts               = registry.ts(integer);
    const auto *ref              = registry.ref(ts);
    const auto *source_schema    = registry.tsd(integer, ref);
    const auto *requested_schema = registry.tsd(integer, ts);

    TSOutput target{ts};
    TSOutput source{source_schema};
    const auto [t1, t2, t3] = sequential_times<3>();
    Value bound_key{std::int32_t{1}};
    Value unbound_key{std::int32_t{2}};
    Value kept_key{std::int32_t{3}};
    Value kept_unbound_key{std::int32_t{4}};
    set_output_value(target, 11, t1);
    {
        auto  source_data = source.data_view();
        auto  mutation    = source_data.as_dict().begin_mutation(t1);
        Value peered{TimeSeriesReference{target.view(t1)}};
        Value empty{TimeSeriesReference::empty(ts)};
        REQUIRE(mutation.at(bound_key.view()).begin_mutation(t1).copy_value_from(peered.view()));
        REQUIRE(mutation.at(unbound_key.view()).begin_mutation(t1).copy_value_from(empty.view()));
        REQUIRE(mutation.at(kept_key.view()).begin_mutation(t1).copy_value_from(peered.view()));
        REQUIRE(mutation.at(kept_unbound_key.view()).begin_mutation(t1).copy_value_from(empty.view()));
    }

    auto handle       = source.view(t1).binding_for(*requested_schema);
    auto initial_view = handle.view(t1);
    auto initial      = initial_view.as_dict();
    REQUIRE(initial.at(bound_key.view()).forwarding());
    REQUIRE(initial.at(bound_key.view()).forwarding_bound());
    REQUIRE(initial.at(unbound_key.view()).forwarding());
    REQUIRE_FALSE(initial.at(unbound_key.view()).forwarding_bound());
    TimeSeriesReference saved_bound{initial.at(bound_key.view())};
    TimeSeriesReference saved_unbound{initial.at(unbound_key.view())};
    TimeSeriesReference saved_kept{initial.at(kept_key.view())};
    TimeSeriesReference saved_kept_unbound{initial.at(kept_unbound_key.view())};
    REQUIRE(saved_bound.is_valid(t1));
    REQUIRE(saved_kept.is_valid(t1));

    {
        auto source_data = source.data_view();
        auto mutation    = source_data.as_dict().begin_mutation(t2);
        REQUIRE(mutation.erase(bound_key.view()));
        REQUIRE(mutation.erase(unbound_key.view()));
    }
    // The producer outlives the slot and ticks again.
    set_output_value(target, 12, t3);
    CHECK_FALSE(saved_bound.is_valid(t3));
    CHECK(saved_kept.is_valid(t3));

    // A from-REF consumer of a saved REF binds only to a live endpoint
    // (apply_reference_to_from_ref_data asks ts_data_alive_at).
    const auto follow = [&](const TimeSeriesReference &reference) {
        TSOutput ref_output{ref};
        set_output_reference(ref_output, reference, t3);
        return ref_output.view(t3).binding_for(*ts).view(t3).forwarding_bound();
    };
    CHECK_FALSE(follow(saved_unbound));
    CHECK(follow(saved_kept_unbound));
    CHECK_FALSE(follow(saved_bound));
    CHECK(follow(saved_kept));
}

TEST_CASE("TimeSeriesReference: same-time resurrected REF identity reconciles before target forwarding")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *ref = registry.ref(ts);
    const auto *source_schema = registry.tsd(integer, ref);
    const auto *requested_schema = registry.tsd(integer, ts);
    TSOutput target_a{ts};
    TSOutput target_b{ts};
    TSOutput source{source_schema};
    const auto [t1, t2, t3, t4, t5, t6] = sequential_times<6>();
    Value key{1};
    Value rollover_key{2};
    set_output_value(target_a, 11, t1);
    set_output_value(target_b, 21, t1);
    {
        auto source_data = source.data_view();
        auto mutation = source_data.as_dict().begin_mutation(t1);
        auto child = mutation.at(key.view());
        Value reference{TimeSeriesReference{target_a.view(t1)}};
        REQUIRE(child.begin_mutation(t1).copy_value_from(reference.view()));
    }

    auto handle = source.view(t1).binding_for(*requested_schema);
    // One forwarding subscription and one shared reference-lifetime subscription.
    REQUIRE(target_a.data_view().observer_count() == 2);
    REQUIRE(target_b.data_view().observer_count() == 0);
    {
        auto source_data = source.data_view();
        auto mutation = source_data.as_dict().begin_mutation(t2);
        REQUIRE(mutation.erase(key.view()));
        auto child = mutation.at(key.view());
        Value reference{TimeSeriesReference{target_b.view(t2)}};
        REQUIRE(child.begin_mutation(t2).copy_value_from(reference.view()));
    }

    auto reconciled_view = handle.view(t2);
    auto reconciled = reconciled_view.as_dict();
    REQUIRE(reconciled.at(key.view()).value().checked_as<std::int32_t>() == 21);
    REQUIRE(target_a.data_view().observer_count() == 0);
    REQUIRE(target_b.data_view().observer_count() == 2);
    const auto reconciled_time = reconciled.at(key.view()).last_modified_time();
    REQUIRE(reconciled.at(key.view()).value().checked_as<std::int32_t>() == 21);
    REQUIRE(reconciled.at(key.view()).last_modified_time() == reconciled_time);

    set_output_value(target_a, 12, t3);
    auto after_old_tick_view = handle.view(t3);
    REQUIRE(after_old_tick_view.as_dict().at(key.view()).value().checked_as<std::int32_t>() == 21);
    set_output_value(target_b, 22, t4);
    auto after_new_tick_view = handle.view(t4);
    REQUIRE(after_new_tick_view.as_dict().at(key.view()).value().checked_as<std::int32_t>() == 22);

    // Repeat the same-time retarget, but advance the source delta before the
    // first projected read. Reconciliation must not depend on slot_modified.
    {
        auto source_data = source.data_view();
        auto mutation = source_data.as_dict().begin_mutation(t5);
        REQUIRE(mutation.erase(key.view()));
        auto child = mutation.at(key.view());
        Value reference{TimeSeriesReference{target_a.view(t5)}};
        REQUIRE(child.begin_mutation(t5).copy_value_from(reference.view()));
    }
    {
        auto source_data = source.data_view();
        auto mutation = source_data.as_dict().begin_mutation(t6);
        auto child = mutation.at(rollover_key.view());
        Value reference{TimeSeriesReference{target_a.view(t6)}};
        REQUIRE(child.begin_mutation(t6).copy_value_from(reference.view()));
    }
    // Each key holds its reference guard and its forwarding subscription. The
    // new key's reference followed the root wake and is bound without a read
    // (hgraph#2619).
    REQUIRE(target_a.data_view().observer_count() == 4);
    REQUIRE(target_b.data_view().observer_count() == 0);
    auto after_rollover_view = handle.view(t6);
    REQUIRE(after_rollover_view.as_dict().at(key.view()).value().checked_as<std::int32_t>() == 12);
}

TEST_CASE("TimeSeriesReference: cached to-REF sync does not repeat inserts for same-time new keys")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *ref = registry.ref(ts);
    const auto *source_schema = registry.tsd(integer, ts);
    const auto *requested_schema = registry.tsd(integer, ref);

    TSOutput source{source_schema};
    const auto [t1, t2, t3] = sequential_times<3>();
    Value key_one{1};
    Value key_two{2};
    auto handle = source.view(t1).binding_for(*requested_schema);
    auto empty_view = handle.view(t1);
    auto empty = empty_view.as_dict();
    ReferenceSlotObserver lifecycle;
    empty.key_set().data_view().as_set().subscribe_slot_observer(&lifecycle);

    {
        auto source_data = source.data_view();
        auto mutation = source_data.as_dict().begin_mutation(t2);
        auto one = mutation.at(key_one.view());
        Value first{11};
        REQUIRE(one.begin_mutation(t2).copy_value_from(first.view()));
        auto two = mutation.at(key_two.view());
        Value second{21};
        REQUIRE(two.begin_mutation(t2).copy_value_from(second.view()));
    }

    auto source_after_insert = source.view(t2);
    auto source_dict = source_after_insert.as_dict();
    const auto slot_one = source_dict.find_slot(key_one.view());
    const auto slot_two = source_dict.find_slot(key_two.view());
    REQUIRE(lifecycle.events == std::vector<std::string>{
                                    "insert:" + std::to_string(slot_one),
                                    "insert:" + std::to_string(slot_two)});

    // The second child write shared the root's evaluation time, so its root
    // notification was coalesced. The cache hit completes any deferred build
    // but both structural inserts have already been announced.
    auto cache_hit = source.view(t2).binding_for(*requested_schema);
    REQUIRE(cache_hit.data_view().data() == handle.data_view().data());
    auto cached_view = cache_hit.view(t2);
    auto cached = cached_view.as_dict();
    REQUIRE(lifecycle.events.size() == 2);
    REQUIRE(cached.at(key_one.view()).value().checked_as<TimeSeriesReference>() ==
            TimeSeriesReference{source_dict.at(key_one.view())});
    REQUIRE(cached.at(key_two.view()).value().checked_as<TimeSeriesReference>() ==
            TimeSeriesReference{source_dict.at(key_two.view())});
    auto reference = cached.at(key_two.view()).value().checked_as<TimeSeriesReference>();
    const auto second_built_time = cached.at(key_two.view()).last_modified_time();

    auto repeat_hit = source.view(t2).binding_for(*requested_schema);
    REQUIRE(repeat_hit.data_view().data() == handle.data_view().data());
    auto repeated_view = repeat_hit.view(t2);
    auto repeated = repeated_view.as_dict();
    REQUIRE(lifecycle.events.size() == 2);
    REQUIRE(repeated.at(key_two.view()).last_modified_time() == second_built_time);

    {
        auto source_data = source.data_view();
        auto child = source_data.as_dict().at(key_two.view());
        Value next{22};
        REQUIRE(child.begin_mutation(t3).copy_value_from(next.view()));
    }
    REQUIRE(reference.target_output().view(t3).value().checked_as<std::int32_t>() == 22);
    REQUIRE(lifecycle.events.size() == 2);
    repeated.key_set().data_view().as_set().unsubscribe_slot_observer(&lifecycle);
}

TEST_CASE("TimeSeriesReference: cached nested to-REF bind retains pending children until resurrection or erase")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *ref = registry.ref(ts);
    const auto *source_inner = registry.tsd(integer, ts);
    const auto *requested_inner = registry.tsd(integer, ref);
    const auto *source_schema = registry.tsd(integer, source_inner);
    const auto *requested_schema = registry.tsd(integer, requested_inner);

    TSOutput source{source_schema};
    const auto [t1, t2, t3] = sequential_times<3>();
    Value erased_key{1};
    Value resurrected_key{2};
    Value inner_key{10};
    {
        auto source_data = source.data_view();
        auto outer = source_data.as_dict().begin_mutation(t1);
        const auto add_outer_child = [&](const Value &key) {
            auto inner = outer.at(key.view());
            auto inner_mutation = inner.as_dict().begin_mutation(t1);
            auto leaf = inner_mutation.at(inner_key.view());
            Value value{11};
            REQUIRE(leaf.begin_mutation(t1).copy_value_from(value.view()));
        };
        add_outer_child(erased_key);
        add_outer_child(resurrected_key);
    }

    auto handle = source.view(t1).binding_for(*requested_schema);
    auto initial_view = handle.view(t1);
    auto initial = initial_view.as_dict();
    const auto erased_slot = initial.find_slot(erased_key.view());
    const auto resurrected_slot = initial.find_slot(resurrected_key.view());
    const auto capacity = initial.slot_capacity();
    auto erased_child = initial.at_slot(erased_slot);
    auto resurrected_child = initial.at_slot(resurrected_slot);
    const auto erased_address = erased_child.data_view().data();
    const auto resurrected_address = resurrected_child.data_view().data();

    ReferenceSlotObserver outer_lifecycle;
    ReferenceInvalidationObserver erased_invalidation;
    initial.key_set().data_view().as_set().subscribe_slot_observer(&outer_lifecycle);
    erased_child.data_view().subscribe(&erased_invalidation);
    const auto *erased_tracking = &erased_child.data_view().tracking();

    {
        auto source_data = source.data_view();
        auto mutation = source_data.as_dict().begin_mutation(t2);
        REQUIRE(mutation.erase(erased_key.view()));
        REQUIRE(mutation.erase(resurrected_key.view()));
    }

    auto pending_view = handle.view(t2);
    auto pending = pending_view.as_dict();
    REQUIRE_FALSE(pending.slot_live(erased_slot));
    REQUIRE(pending.slot_removed(erased_slot));
    REQUIRE(pending.slot_occupied(erased_slot));
    REQUIRE_FALSE(pending.slot_live(resurrected_slot));
    REQUIRE(pending.slot_removed(resurrected_slot));
    REQUIRE(pending.slot_occupied(resurrected_slot));
    auto pending_erased_child = pending.at_slot(erased_slot);
    auto pending_resurrected_child = pending.at_slot(resurrected_slot);
    REQUIRE(pending_erased_child.data_view().data() == erased_address);
    REQUIRE(pending_resurrected_child.data_view().data() == resurrected_address);
    REQUIRE(pending.slot_capacity() == capacity);
    REQUIRE(outer_lifecycle.events == std::vector<std::string>{
                                          "remove:" + std::to_string(erased_slot),
                                          "remove:" + std::to_string(resurrected_slot)});
    REQUIRE(erased_invalidation.invalidations == 0);

    // This is a cache hit and re-enters populate_to_ref_dict/bind_tsd_proxy.
    // Pending slots must remain stopped and must not emit insert.
    auto cache_hit = source.view(t2).binding_for(*requested_schema);
    REQUIRE(cache_hit.data_view().data() == handle.data_view().data());
    auto after_cache_hit_view = cache_hit.view(t2);
    auto after_cache_hit = after_cache_hit_view.as_dict();
    auto cached_erased_child = after_cache_hit.at_slot(erased_slot);
    auto cached_resurrected_child = after_cache_hit.at_slot(resurrected_slot);
    REQUIRE(cached_erased_child.data_view().data() == erased_address);
    REQUIRE(cached_resurrected_child.data_view().data() == resurrected_address);
    REQUIRE(after_cache_hit.slot_capacity() == capacity);
    REQUIRE_FALSE(after_cache_hit.slot_live(erased_slot));
    REQUIRE(after_cache_hit.slot_removed(erased_slot));
    REQUIRE(after_cache_hit.slot_occupied(erased_slot));
    REQUIRE(outer_lifecycle.events.size() == 2);
    REQUIRE(erased_invalidation.invalidations == 0);

    {
        auto source_data = source.data_view();
        auto mutation = source_data.as_dict().begin_mutation(t2);
        auto retained = mutation.at(resurrected_key.view());
        // The key returns as a new member, without its old value (hgraph#2448).
        REQUIRE_FALSE(retained.has_current_value());
        auto  leaf = retained.as_dict().begin_mutation(t2).at(inner_key.view());
        Value value{11};
        REQUIRE(leaf.begin_mutation(t2).copy_value_from(value.view()));
    }

    auto resurrected_view = cache_hit.view(t2);
    auto resurrected = resurrected_view.as_dict();
    REQUIRE(resurrected.slot_live(resurrected_slot));
    REQUIRE_FALSE(resurrected.slot_removed(resurrected_slot));
    REQUIRE(resurrected.at_slot(resurrected_slot).data_view().data() == resurrected_address);
    REQUIRE(resurrected.slot_capacity() == capacity);
    REQUIRE(std::ranges::count(outer_lifecycle.events,
                               "insert:" + std::to_string(resurrected_slot)) == 1);
    auto resurrected_child_view = resurrected.at_slot(resurrected_slot);
    auto resurrected_inner = resurrected_child_view.as_dict();
    auto reference = resurrected_inner.at(inner_key.view()).value().checked_as<TimeSeriesReference>();

    {
        auto source_data = source.data_view();
        auto outer = source_data.as_dict().begin_mutation(t3);
        auto inner = outer.at(resurrected_key.view());
        auto inner_mutation = inner.as_dict().begin_mutation(t3);
        auto leaf = inner_mutation.at(inner_key.view());
        Value value{12};
        REQUIRE(leaf.begin_mutation(t3).copy_value_from(value.view()));
    }

    auto after_erase_view = cache_hit.view(t3);
    auto after_erase = after_erase_view.as_dict();
    REQUIRE_FALSE(after_erase.slot_occupied(erased_slot));
    REQUIRE(std::ranges::count(outer_lifecycle.events,
                               "erase:" + std::to_string(erased_slot)) == 1);
    REQUIRE(erased_invalidation.invalidations == 1);
    REQUIRE(erased_invalidation.source == erased_tracking);
    REQUIRE(reference.target_output().view(t3).value().checked_as<std::int32_t>() == 12);

    after_erase.key_set().data_view().as_set().unsubscribe_slot_observer(&outer_lifecycle);
}

TEST_CASE("TimeSeriesReference: nested interior-REF resurrection rebinds retained proxy storage")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *ref = registry.ref(ts);
    const auto *source_inner = registry.tsd(integer, ref);
    const auto *requested_inner = registry.tsd(integer, ts);
    const auto *source_schema = registry.tsd(integer, source_inner);
    const auto *requested_schema = registry.tsd(integer, requested_inner);

    TSOutput target{ts};
    TSOutput source{source_schema};
    const auto [t1, t2, t3] = sequential_times<3>();
    Value outer_key{1};
    Value inner_key{2};
    set_output_value(target, 11, t1);
    {
        auto source_data = source.data_view();
        auto outer_mutation = source_data.as_dict().begin_mutation(t1);
        auto inner = outer_mutation.at(outer_key.view());
        auto inner_mutation = inner.as_dict().begin_mutation(t1);
        auto leaf = inner_mutation.at(inner_key.view());
        Value reference{TimeSeriesReference{target.view(t1)}};
        REQUIRE(leaf.begin_mutation(t1).copy_value_from(reference.view()));
    }

    auto handle = source.view(t1).binding_for(*requested_schema);
    auto initial = handle.view(t1);
    auto outer = initial.as_dict();
    const auto outer_slot = outer.find_slot(outer_key.view());
    const auto outer_address = outer.at_slot(outer_slot).data_view().data();
    const auto outer_capacity = outer.slot_capacity();
    auto inner_output = outer.at(outer_key.view());
    auto inner_dict = inner_output.as_dict();
    const auto inner_slot = inner_dict.find_slot(inner_key.view());
    const auto inner_address = inner_dict.at_slot(inner_slot).data_view().data();
    const auto inner_capacity = inner_dict.slot_capacity();
    REQUIRE(inner_dict.at(inner_key.view()).value().checked_as<std::int32_t>() == 11);

    {
        auto source_data = source.data_view();
        auto mutation = source_data.as_dict().begin_mutation(t2);
        REQUIRE(mutation.erase(outer_key.view()));
        auto retained = mutation.at(outer_key.view());
        // The key returns as a new member, without its old value (hgraph#2448).
        REQUIRE_FALSE(retained.has_current_value());
        auto  leaf = retained.as_dict().begin_mutation(t2).at(inner_key.view());
        Value reference{TimeSeriesReference{target.view(t1)}};
        REQUIRE(leaf.begin_mutation(t2).copy_value_from(reference.view()));
    }

    auto resurrected_view = handle.view(t2);
    auto resurrected_outer = resurrected_view.as_dict();
    auto resurrected_inner_output = resurrected_outer.at(outer_key.view());
    auto resurrected_inner = resurrected_inner_output.as_dict();
    REQUIRE(resurrected_outer.at_slot(outer_slot).data_view().data() == outer_address);
    REQUIRE(resurrected_outer.slot_capacity() == outer_capacity);
    REQUIRE(resurrected_inner.at_slot(inner_slot).data_view().data() == inner_address);
    REQUIRE(resurrected_inner.slot_capacity() == inner_capacity);
    REQUIRE(resurrected_inner.at(inner_key.view()).value().checked_as<std::int32_t>() == 11);

    set_output_value(target, 12, t3);
    auto after_tick = handle.view(t3);
    auto after_tick_outer = after_tick.as_dict();
    auto after_tick_inner_output = after_tick_outer.at(outer_key.view());
    REQUIRE(after_tick_inner_output.as_dict().at(inner_key.view()).value().checked_as<std::int32_t>() == 12);
}

TEST_CASE("TimeSeriesReference: elementwise from-REF dict reorders bundle fields by name")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *source_bundle = registry.tsb(
        "TimeSeriesReferenceReorderedSource", {{"values", ts_int}, {"status", ts_int}});
    const auto *requested_bundle = registry.tsb(
        "TimeSeriesReferenceReorderedRequested", {{"status", ts_int}, {"values", ts_int}});
    const auto *source_schema = registry.tsd(int_meta, registry.ref(source_bundle));
    const auto *requested_schema = registry.tsd(int_meta, requested_bundle);

    TSOutput target{*source_bundle};
    TSOutput source{*source_schema};
    const auto [t1, t2, t3] = sequential_times<3>();
    Value key{std::int32_t{1}};

    {
        auto target_data = target.data_view();
        auto bundle      = target_data.as_bundle();
        Value values{std::int32_t{7}};
        Value status{std::int32_t{2}};
        REQUIRE(bundle.field("values").begin_mutation(t1).copy_value_from(values.view()));
        REQUIRE(bundle.field("status").begin_mutation(t1).copy_value_from(status.view()));
    }
    {
        Value reference{TimeSeriesReference{target.view(t1)}};
        auto source_data     = source.data_view();
        auto source_dict     = source_data.as_dict();
        auto source_mutation = source_dict.begin_mutation(t2);
        auto child           = source_mutation.at(key.view());
        REQUIRE(child.begin_mutation(t2).copy_value_from(reference.view()));
    }

    auto handle = source.view(t2).binding_for(*requested_schema);
    auto initial      = handle.view(t2);
    auto initial_dict = initial.as_dict();
    auto item_output  = initial_dict.at(key.view());
    auto item         = item_output.as_bundle();
    REQUIRE(item.field("status").value().checked_as<std::int32_t>() == 2);
    REQUIRE(item.field("values").value().checked_as<std::int32_t>() == 7);

    Value next{std::int32_t{8}};
    auto target_data   = target.data_view();
    auto target_bundle = target_data.as_bundle();
    REQUIRE(target_bundle.field("values").begin_mutation(t3).copy_value_from(next.view()));
    auto updated      = handle.view(t3);
    auto updated_dict = updated.as_dict();
    auto ticked_item  = updated_dict.at(key.view());
    auto ticked       = ticked_item.as_bundle();
    REQUIRE(ticked.field("values").modified());
    REQUIRE(ticked.field("values").value().checked_as<std::int32_t>() == 8);
    REQUIRE_FALSE(ticked.field("status").modified());
}

TEST_CASE("TimeSeriesReference: with_fields_paired_by_name puts bundle fields in the declared order (WIR-15)",
          "[hgraph#2557]")
{
    using namespace hgraph;
    auto       &registry  = TypeRegistry::instance();
    const auto *ts_int    = registry.ts(registry.register_scalar<std::int32_t>("int32"));
    const auto *declared  = registry.un_named_tsb({{"a", ts_int}, {"b", ts_int}});
    const auto *reordered = registry.un_named_tsb({{"b", ts_int}, {"a", ts_int}});
    const auto  time      = MIN_ST;

    TSOutput target{*reordered};
    for (const auto &[index, value] : {std::pair{0, 2}, std::pair{1, 1}})
    {
        REQUIRE(target.view(time).indexed_child_at(index).begin_mutation(time).copy_value_from(Value{value}.view()));
    }
    const TimeSeriesReference peer{target.view(time)};

    const auto fields_of = [&](const TimeSeriesReference &reference) {
        const auto view = reference.target_output().view(time);
        return std::pair{view.indexed_child_at(0).value().checked_as<int>(),
                         view.indexed_child_at(1).value().checked_as<int>()};
    };

    SECTION("a peer is replaced by its adapter, once")
    {
        const auto paired = peer.with_fields_paired_by_name(declared, time);
        REQUIRE(paired.target_schema() == declared);
        REQUIRE(fields_of(paired) == std::pair{1, 2});
        REQUIRE(paired == peer.with_fields_paired_by_name(declared, time));
        REQUIRE(paired == paired.with_fields_paired_by_name(declared, time));
    }
    SECTION("the adapter expires with its peer, also when a new peer takes the storage (hgraph#2563)")
    {
        const auto                paired = peer.with_fields_paired_by_name(declared, time);
        const TimeSeriesReference adapter{target.view(time).binding_for(*declared)};
        REQUIRE(adapter == paired);

        detail::invalidate_owned_ts_data_tree(target.data_view().borrowed_ref());
        CHECK_FALSE(paired.has_output());
        CHECK_FALSE(adapter.has_output());

        const auto next = TimeSeriesReference{target.view(time)}.with_fields_paired_by_name(declared, time);
        CHECK(fields_of(next) == std::pair{1, 2});
        CHECK_FALSE(paired.has_output());
        CHECK_FALSE(adapter.has_output());
    }
    SECTION("a dictionary's adapter follows the next dictionary in the storage (hgraph#2576)")
    {
        const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
        TSOutput    dict{*registry.tsd(int_meta, reordered)};
        const Value key{std::int32_t{7}};
        const auto  set = [&](DateTime at, int a) {
            auto view     = dict.view(at);
            auto entries  = view.as_dict();
            auto mutation = entries.begin_mutation(at);
            auto item     = mutation.at(key.view());
            REQUIRE(item.indexed_child_at(0).begin_mutation(at).copy_value_from(Value{a + 1}.view()));
            REQUIRE(item.indexed_child_at(1).begin_mutation(at).copy_value_from(Value{a}.view()));
        };
        const auto read = [&](DateTime at) {
            const auto view    = dict.view(at).binding_for(*registry.tsd(int_meta, declared)).view(at);
            const auto entries = view.as_dict();
            const auto item    = entries.at(key.view());
            return std::pair{item.indexed_child_at(0).value().checked_as<int>(),
                             item.indexed_child_at(1).value().checked_as<int>()};
        };
        set(time, 1);
        REQUIRE(read(time) == std::pair{1, 2});

        detail::invalidate_owned_ts_data_tree(dict.data_view().borrowed_ref());
        set(time + MIN_TD, 3);
        CHECK(read(time + MIN_TD) == std::pair{3, 4});
    }
    SECTION("a reference in the declared order is kept, and takes no registry lock")
    {
        const auto locks = type_system_lock_count();
        const auto same  = peer.with_fields_paired_by_name(reordered, time);
        REQUIRE(type_system_lock_count() == locks);
        REQUIRE(same == peer);
    }
    SECTION("the children of a composite are put in the declared order")
    {
        TSOutput a{*ts_int}, b{*ts_int};
        const TimeSeriesReference to_a{a.view(time)}, to_b{b.view(time)};
        const auto composite = TimeSeriesReference::non_peered(reordered, {to_b, to_a});
        REQUIRE(composite.with_fields_paired_by_name(declared, time) ==
                TimeSeriesReference::non_peered(declared, {to_a, to_b}));

        const auto list = TimeSeriesReference::non_peered(registry.tsl(reordered, 1), {peer});
        const auto paired = list.with_fields_paired_by_name(registry.tsl(registry.ref(declared), 1), time);
        REQUIRE(fields_of(paired[0]) == std::pair{1, 2});
    }
    SECTION("fields that cannot be paired are refused")
    {
        const auto *other = registry.un_named_tsb({{"x", ts_int}, {"y", ts_int}});
        REQUIRE_THROWS_AS(peer.with_fields_paired_by_name(other, time), std::invalid_argument);
        const auto composite = TimeSeriesReference::non_peered(
            reordered, {TimeSeriesReference::empty(ts_int), TimeSeriesReference::empty(ts_int)});
        REQUIRE_THROWS_AS(composite.with_fields_paired_by_name(other, time), std::invalid_argument);
        const auto *wider = registry.un_named_tsb({{"b", ts_int}, {"a", ts_int}, {"c", ts_int}});
        const TimeSeriesReference none = TimeSeriesReference::empty(ts_int);
        REQUIRE_THROWS_AS(TimeSeriesReference::non_peered(wider, {none, none, none})
                              .with_fields_paired_by_name(declared, time),
                          std::invalid_argument);
    }
}

TEST_CASE("TimeSeriesReference: from-REF dict alternative rebinds target links")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int      = registry.ts(int_meta);
    const auto *dict_schema = registry.tsd(int_meta, ts_int);
    const auto *ref_dict    = registry.ref(dict_schema);

    TSOutput first_target{*dict_schema};
    TSOutput second_target{*dict_schema};
    TSOutput ref_output{*ref_dict};

    const auto [t1, t2, t3, t4, t5] = sequential_times<5>();
    Value      key_one{std::int32_t{1}};
    Value      key_two{std::int32_t{2}};

    set_dict_value(first_target, std::int32_t{1}, std::int32_t{11}, t1);
    set_output_reference(ref_output, TimeSeriesReference{first_target.view(t1)}, t2);

    auto handle       = ref_output.view(t2).binding_for(*dict_schema);
    TSInput follower{TSInputBuilderFactory::checked_builder_for(*dict_schema, TSEndpointSchema::peered(dict_schema))};
    follower.view(nullptr, t2).bind_output_sampled(ref_output.view(t2), t2);
    REQUIRE(std::string{handle.type_ref().record()->implementation_name()} ==
            "ts.alternative.from-ref.output");
    auto dereferenced = handle.view(t2);
    auto dict         = dereferenced.as_dict();
    REQUIRE(dereferenced.valid());
    REQUIRE(dereferenced.modified());
    REQUIRE(dict.size() == 1);
    REQUIRE(dict.contains(key_one.view()));
    REQUIRE(dict.at(key_one.view()).value().checked_as<std::int32_t>() == 11);

    set_dict_value(second_target, std::int32_t{2}, std::int32_t{22}, t3);
    set_output_reference(ref_output, TimeSeriesReference{second_target.view(t3)}, t3);

    auto after_rebind = handle.view(t3);
    auto rebound_dict = after_rebind.as_dict();
    REQUIRE(after_rebind.valid());
    REQUIRE(after_rebind.modified());
    REQUIRE(rebound_dict.size() == 1);
    REQUIRE_FALSE(rebound_dict.contains(key_one.view()));
    REQUIRE(rebound_dict.contains(key_two.view()));
    REQUIRE(rebound_dict.at(key_two.view()).value().checked_as<std::int32_t>() == 22);
    REQUIRE(std::ranges::equal(rebound_dict.removed_keys(), std::array{key_one.view()}));
    REQUIRE(std::ranges::equal(rebound_dict.modified_keys(), std::array{key_two.view()}));

    set_dict_value(second_target, std::int32_t{2}, std::int32_t{23}, t4);
    auto after_target_tick = handle.view(t4);
    auto ticked_dict       = after_target_tick.as_dict();
    REQUIRE(after_target_tick.valid());
    REQUIRE(after_target_tick.modified());
    REQUIRE(ticked_dict.size() == 1);
    REQUIRE(ticked_dict.contains(key_two.view()));
    REQUIRE(ticked_dict.at(key_two.view()).value().checked_as<std::int32_t>() == 23);

    set_output_reference(ref_output, TimeSeriesReference::empty(dict_schema), t5);
    auto after_unbind = handle.view(t5);
    auto unbound_dict = after_unbind.as_dict();
    // TS-7 / TS-17 / hgraph#2114: an invalidated from-REF forwarding output
    // reads invalid, unmodified, with time never; TS-15 removals belong to the
    // keyed input following it.
    REQUIRE_FALSE(after_unbind.valid());
    REQUIRE_FALSE(after_unbind.modified());
    REQUIRE(after_unbind.last_modified_time() == MIN_DT);
    REQUIRE(unbound_dict.size() == 0);
    REQUIRE_FALSE(unbound_dict.contains(key_two.view()));
    REQUIRE(std::ranges::empty(unbound_dict.removed_keys()));

    auto follower_after_unbind = follower.view(nullptr, t5);
    const auto follower_dict   = follower_after_unbind.as_dict();
    REQUIRE_FALSE(follower_after_unbind.valid());
    REQUIRE(follower_after_unbind.modified());
    REQUIRE(follower_dict.size() == 0);
    REQUIRE(std::ranges::equal(follower_dict.removed_keys(), std::array{key_two.view()}));
}

TEST_CASE("TimeSeriesReference: from-REF alternative expands non-peered bundle references")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *bundle_schema =
        registry.tsb("TimeSeriesReferenceFromRefNonPeeredBundle", {{"lhs", ts_int}, {"rhs", ts_int}});
    const auto *ref_bundle = registry.ref(bundle_schema);

    TSOutput lhs_target{*ts_int};
    TSOutput rhs_target{*ts_int};
    TSOutput ref_output{*ref_bundle};

    const auto [t1, t2, t3] = sequential_times<3>();

    set_output_value(lhs_target, 1, t1);
    set_output_value(rhs_target, 2, t1);
    set_output_reference(ref_output,
                         TimeSeriesReference::non_peered(
                             bundle_schema,
                             {
                                 TimeSeriesReference{lhs_target.view(t1)},
                                 TimeSeriesReference{rhs_target.view(t1)},
                             }),
                         t2);

    auto handle = ref_output.view(t2).binding_for(*bundle_schema);
    auto dereferenced_view = handle.view(t2);
    auto bundle = dereferenced_view.as_bundle();
    auto lhs = bundle.field("lhs");
    auto rhs = bundle.field("rhs");
    REQUIRE(dereferenced_view.valid());
    REQUIRE(dereferenced_view.modified());
    REQUIRE(lhs.value().checked_as<std::int32_t>() == 1);
    REQUIRE(rhs.value().checked_as<std::int32_t>() == 2);

    set_output_value(rhs_target, 3, t3);
    auto after_rhs_tick_view = handle.view(t3);
    auto after_rhs_tick = after_rhs_tick_view.as_bundle();
    REQUIRE(after_rhs_tick_view.modified());
    auto modified_items = collect_range(after_rhs_tick.modified_items());
    REQUIRE(modified_items.size() == 1);
    REQUIRE(std::string{modified_items[0].first} == "rhs");
    REQUIRE(modified_items[0].second.value().checked_as<std::int32_t>() == 3);
}

TEST_CASE("A REF observes a live forwarding endpoint across removal of its target", "[reference]")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *scalar = registry.ts(integer);
    const auto *pair = registry.tsl(scalar, 2);
    const auto [start, remove, refresh, retarget] = sequential_times<4>();

    TSOutput values{registry.tsd(integer, scalar)}, sibling{scalar};
    TSOutput forwarding{TSEndpointSchema::peered(scalar)}, selected{registry.ref(pair)};
    const Value one{1}, two{2};
    set_dict_value(values, 1, 10, start);
    set_dict_value(values, 2, 20, start);
    set_output_value(sibling, 30, start);
    auto initial = values.view(start);
    forwarding.view(start).bind_forwarding_target(initial.as_dict().at(one.view()));
    const TimeSeriesReference peer{forwarding.view(start)};
    set_output_reference(selected, TimeSeriesReference::non_peered(pair, {peer, {}}), start);
    const auto projected = selected.view(start).binding_for(*pair);
    REQUIRE(projected.view(start).indexed_child_at(0).value().checked_as<int>() == 10);

    auto data = values.data_view();
    REQUIRE(data.as_dict().begin_mutation(remove).erase(one.view()));
    set_output_reference(selected, TimeSeriesReference::non_peered(pair, {peer, TimeSeriesReference{sibling.view(refresh)}}),
                         refresh);
    CHECK_FALSE(projected.view(refresh).indexed_child_at(0).valid());
    auto current = values.view(retarget);
    forwarding.view(retarget).bind_forwarding_target_sampled(current.as_dict().at(two.view()));
    const auto recovered = projected.view(retarget).indexed_child_at(0);
    REQUIRE(recovered.valid());
    CHECK(recovered.value().checked_as<int>() == 20);
}

TEST_CASE("A REF refresh leaves peers invalidated during rebinding detached", "[reference]")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *scalar = registry.ts(registry.register_scalar<int>("int32"));
    const auto *pair = registry.tsl(scalar, 2);
    const auto [start, retarget] = sequential_times<2>();
    TSOutput value{scalar}, forwarding{TSEndpointSchema::peered(scalar)}, selected{registry.ref(pair)};
    set_output_value(value, 10, start);
    forwarding.view(start).bind_forwarding_target(value.view(start));
    const TimeSeriesReference peer{forwarding.view(start)};
    set_output_reference(selected, TimeSeriesReference::non_peered(pair, {{}, peer}), start);
    const auto projected = selected.view(start).binding_for(*pair);

    // Model a child projection retiring a peer during a sibling rebind. Keep
    // the endpoint allocated so we can inspect its observer set afterwards.
    struct RetirePeer final : Notifiable
    {
        explicit RetirePeer(TSOutput &peer) : peer{peer} {}
        void notify(DateTime) override { detail::invalidate_owned_ts_data_tree(peer.data_view().borrowed_ref()); }
        TSOutput &peer;
    } retire{forwarding};
    auto first = projected.view(start).indexed_child_at(0);
    first.data_view().subscribe(&retire);
    set_output_reference(selected, TimeSeriesReference::non_peered(pair, {TimeSeriesReference{value.view(retarget)}, peer}),
                         retarget);
    first.data_view().unsubscribe(&retire);
    REQUIRE(peer.is_empty());
    CHECK_FALSE(projected.view(retarget).indexed_child_at(1).valid());
    CHECK(forwarding.data_view().tracking().observers.empty());
}

namespace
{
    struct ExpandedPeerNotifications final : hgraph::Notifiable
    {
        std::size_t count{0};
        void notify(hgraph::DateTime) override { ++count; }
        void source_invalidated(const hgraph::TSDataTracking *) noexcept override {}
    };

    void set_indexed_child_value(hgraph::TSOutput &output, std::size_t index, int value, hgraph::DateTime time)
    {
        hgraph::Value stored{value};
        auto mutation = output.view(time).indexed_child_at(index).begin_mutation(time);
        REQUIRE(mutation.copy_value_from(stored.view()));
    }
}

TEST_CASE("Growing list writers can keep retained children without waking their readers", "[reference]")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *scalar = registry.ts(integer);
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    const Value key{std::int32_t{7}};
    const Value value{std::int32_t{42}};

    auto check = [&](const TSValueTypeMetaData *schema, auto seed) {
        ExpandedPeerNotifications direct, through_ref;
        TSOutput output{*registry.tsl(schema)};
        auto initial = output.view(t1);
        auto children = initial.as_list();
        children.resize(1);
        auto child = children.at(0);
        seed(child);
        REQUIRE(child.valid());
        REQUIRE(child.last_modified_time() == t1);
        const Value before{child.value()};
        const TimeSeriesReference saved{child};
        auto reader = saved.target_output().view(t2);
        child.subscribe(&direct);
        reader.subscribe(&through_ref);

        auto current = output.view(t2);
        auto list = current.as_list();
        list.resize(0);
        list.resize(1, TSLRegrowth::Keep);

        REQUIRE(saved.has_output());
        REQUIRE(list.at(0).data_view().data() == child.data_view().data());
        CHECK(list.at(0).valid());
        CHECK(list.at(0).last_modified_time() == t1);
        CHECK_FALSE(reader.modified());
        CHECK((reader.value() == before.view()));
        CHECK(direct.count == 0);
        CHECK(through_ref.count == 0);
        CHECK_FALSE(list.size_modified().has_value());
        CHECK(range_count(list.removed_positions()) == 0);
        CHECK(range_count(list.modified_items()) == 0);
        auto delta = current.delta_value().as_bundle();
        CHECK(delta.at("removed").as_set().size() == 0);
        CHECK(delta.at("modified").as_map().size() == 0);
        CHECK_FALSE(delta.at("size_modified").has_value());
        child.unsubscribe(&direct);
        reader.unsubscribe(&through_ref);
    };

    SECTION("growing list")
    {
        check(registry.tsl(scalar), [&](TSOutputView &child) {
            auto inner = child.as_list();
            inner.resize(1);
            REQUIRE(inner.at(0).begin_mutation(t1).copy_value_from(value.view()));
        });
    }
    SECTION("empty growing list")
    {
        check(registry.tsl(scalar), [](TSOutputView &child) {
            child.as_list().resize(0);
        });
    }
    SECTION("empty fixed list")
    {
        check(registry.tsl(scalar, 0), [&](TSOutputView &child) {
            child.begin_mutation(t1).mark_empty_delta();
        });
    }
    SECTION("dictionary")
    {
        check(registry.tsd(integer, scalar), [&](TSOutputView &child) {
            auto dict = child.data_view().as_dict();
            auto mutation = dict.begin_mutation(t1);
            REQUIRE(mutation.at(key.view()).begin_mutation(t1).copy_value_from(value.view()));
        });
    }
    SECTION("bundle")
    {
        check(registry.tsb("RetainedListBundle", {{"item", scalar}}), [&](TSOutputView &child) {
            REQUIRE(child.indexed_child_at(0).begin_mutation(t1).copy_value_from(value.view()));
        });
    }
}

TEST_CASE("Growing list regrowth reports only net losses and subsequent writes")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *scalar = registry.ts(registry.register_scalar<std::int32_t>("int32"));
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    ExpandedPeerNotifications observer;
    TSOutput output{*registry.tsl(scalar)};
    auto initial = output.view(t1);
    auto children = initial.as_list();
    children.resize(2);
    set_indexed_child_value(output, 0, 11, t1);
    set_indexed_child_value(output, 1, 22, t1);
    auto current = output.view(t2);
    auto list = current.as_list();
    SECTION("partial return followed by a write")
    {
        list.at(0).subscribe(&observer);
        list.resize(0);
        list.resize(1, TSLRegrowth::Keep);
        CHECK(observer.count == 0);
        CHECK(list.size_modified() == 1);
        CHECK(collect_range(list.removed_positions()) == std::vector<std::size_t>{1});
        CHECK(range_count(list.modified_items()) == 0);
        auto delta = current.delta_value().as_bundle();
        const Value lost{std::int64_t{1}};
        CHECK(delta.at("removed").as_set().size() == 1);
        CHECK(delta.at("removed").as_set().contains(lost.view()));
        CHECK(delta.at("modified").as_map().size() == 0);
        CHECK(list.retained_at(1).value().checked_as<std::int32_t>() == 22);
        set_indexed_child_value(output, 0, 33, t2);
        CHECK(observer.count == 1);
        CHECK(list.at(0).modified());
        CHECK(list.at(0).value().checked_as<std::int32_t>() == 33);
        auto updates = collect_range(list.modified_items());
        REQUIRE(updates.size() == 1);
        CHECK(updates.front().first == 0);
        list.at(0).unsubscribe(&observer);
    }
    SECTION("growth past the retained extent")
    {
        list.resize(0);
        list.resize(3, TSLRegrowth::Keep);
        CHECK(list.at(0).value().checked_as<std::int32_t>() == 11);
        CHECK(list.at(1).value().checked_as<std::int32_t>() == 22);
        CHECK_FALSE(list.at(2).valid());
        CHECK(collect_range(list.added_indices()) == std::vector<std::size_t>{2});
    }
    SECTION("a later cycle starts with fresh positions")
    {
        list.resize(0);
        auto later = output.view(t2 + TimeDelta{1});
        auto next = later.as_list();
        next.resize(2, TSLRegrowth::Keep);
        CHECK_FALSE(next.at(0).valid());
        CHECK_FALSE(next.at(1).valid());
        CHECK(range_count(next.added_indices()) == 2);
    }
    SECTION("ordinary growth clears the old value")
    {
        list.resize(0);
        list.resize(2);
        CHECK_FALSE(list.at(0).valid());
        CHECK(list.at(0).data_view().invalidated(t2));
    }
}

// hgraph#2051: a REF to a fixed TSL or TSB expands into child links. Behind a
// forwarding peer those links bind to the forwarded container's children, so
// the peer's own follower expiry never reaches them.
TEST_CASE("An expanded REF projection detaches when its forwarding fixed-container peer expires", "[reference]")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *scalar = registry.ts(registry.register_scalar<std::int32_t>("int32"));
    const auto *pair = registry.tsl(scalar, 2);
    const auto *bundle = registry.tsb("ExpandedRefPeerExpiryBundle", {{"a", scalar}, {"b", scalar}});
    const auto *pairs = registry.tsl(pair, 2);

    // Nested: the peer is one item of a non-peered REF<TSL<TSL<TS, 2>, 2>>;
    // its sibling names a live container and must stay bound.
    enum class Shape { List, Bundle, Nested };
    const auto shape = GENERATE(Shape::List, Shape::Bundle, Shape::Nested);
    // Observers hear an invalidation in subscription order. With a placeholder
    // removed first, the alternative is told before the saved REF expires.
    const bool alternative_first = GENERATE(false, true);
    CAPTURE(shape, alternative_first);

    const auto *container = shape == Shape::Bundle ? bundle : pair;
    const auto *requested = shape == Shape::Nested ? pairs : container;
    const auto [start, tick] = sequential_times<2>();

    TSOutput outer{*container}, sibling{*container};
    TSOutput forwarding{TSEndpointSchema::peered(container)}, selected{registry.ref(requested)};
    set_indexed_child_value(outer, 0, 10, start);
    set_indexed_child_value(outer, 1, 20, start);
    set_indexed_child_value(sibling, 0, 30, start);
    set_indexed_child_value(sibling, 1, 40, start);
    forwarding.view(start).bind_forwarding_target(outer.view(start));

    ExpandedPeerNotifications placeholder;
    if (alternative_first) { forwarding.data_view().subscribe(&placeholder); }
    const TimeSeriesReference peer{forwarding.view(start)};
    set_output_reference(selected,
                         shape == Shape::Nested
                             ? TimeSeriesReference::non_peered(requested, {peer, TimeSeriesReference{sibling.view(start)}})
                             : peer,
                         start);
    const auto projected = selected.view(start).binding_for(*requested);
    if (alternative_first) { forwarding.data_view().unsubscribe(&placeholder); }

    const auto expanded = [&](DateTime time) -> TSOutputView {
        auto view = projected.view(time);
        if (shape == Shape::Nested) { return view.indexed_child_at(0); }
        return view;
    };
    REQUIRE(expanded(start).indexed_child_at(0).value().checked_as<int>() == 10);
    ExpandedPeerNotifications relayed;
    expanded(start).indexed_child_at(0).data_view().subscribe(&relayed);

    detail::invalidate_owned_ts_data_tree(forwarding.data_view().borrowed_ref());
    REQUIRE(peer.is_empty());
    CHECK(forwarding.data_view().tracking().observers.empty());

    set_indexed_child_value(outer, 0, 11, tick);
    CHECK(relayed.count == 0);
    for (std::size_t index = 0; index < 2; ++index)
    {
        CHECK_FALSE(expanded(tick).indexed_child_at(index).valid());
    }
    if (shape == Shape::Nested)
    {
        const auto kept = projected.view(tick).indexed_child_at(1).indexed_child_at(0);
        REQUIRE(kept.valid());
        CHECK(kept.value().checked_as<int>() == 30);
    }
    expanded(tick).indexed_child_at(0).data_view().unsubscribe(&relayed);
}

// hgraph#2051: when the REF itself is invalidated (a REF slot retired while
// the owning output lives) the alternative releases everything it holds.
TEST_CASE("An expanded REF projection releases its peers when the REF source is invalidated", "[reference]")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *scalar = registry.ts(registry.register_scalar<std::int32_t>("int32"));
    const auto *pair = registry.tsl(scalar, 2);
    const auto [start, retire, tick] = sequential_times<3>();

    TSOutput outer{*pair}, forwarding{TSEndpointSchema::peered(pair)}, selected{registry.ref(pair)};
    set_indexed_child_value(outer, 0, 10, start);
    set_indexed_child_value(outer, 1, 20, start);
    forwarding.view(start).bind_forwarding_target(outer.view(start));
    set_output_reference(selected, TimeSeriesReference{forwarding.view(start)}, start);
    const auto projected = selected.view(start).binding_for(*pair);
    REQUIRE(projected.view(start).indexed_child_at(0).value().checked_as<int>() == 10);

    detail::invalidate_owned_ts_data_tree(selected.data_view().borrowed_ref());
    for (std::size_t index = 0; index < 2; ++index)
    {
        CHECK_FALSE(projected.view(retire).indexed_child_at(index).valid());
    }
    // Drop the saved REF's own lifetime guard: only the alternative remains.
    set_output_reference(selected, TimeSeriesReference::empty(), retire);
    CHECK(forwarding.data_view().tracking().observers.empty());
    set_indexed_child_value(outer, 0, 11, tick);
    CHECK_FALSE(projected.view(tick).indexed_child_at(0).valid());
}

TEST_CASE("TimeSeriesReference: from-REF alternative expands non-peered fixed-list references")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *list_schema = registry.tsl(ts_int, 2);
    const auto *ref_list = registry.ref(list_schema);

    TSOutput first_target{*ts_int};
    TSOutput second_target{*ts_int};
    TSOutput ref_output{*ref_list};

    const auto [t1, t2, t3] = sequential_times<3>();

    set_output_value(first_target, 4, t1);
    set_output_value(second_target, 5, t1);
    set_output_reference(ref_output,
                         TimeSeriesReference::non_peered(
                             list_schema,
                             {
                                 TimeSeriesReference{first_target.view(t1)},
                                 TimeSeriesReference{second_target.view(t1)},
                             }),
                         t2);

    auto handle = ref_output.view(t2).binding_for(*list_schema);
    auto dereferenced_view = handle.view(t2);
    auto list = dereferenced_view.as_list();
    REQUIRE(dereferenced_view.valid());
    REQUIRE(dereferenced_view.modified());
    REQUIRE(list[0].value().checked_as<std::int32_t>() == 4);
    REQUIRE(list[1].value().checked_as<std::int32_t>() == 5);

    set_output_value(first_target, 6, t3);
    auto after_first_tick_view = handle.view(t3);
    auto after_first_tick = after_first_tick_view.as_list();
    REQUIRE(after_first_tick_view.modified());
    auto modified_items = collect_range(after_first_tick.modified_items());
    REQUIRE(modified_items.size() == 1);
    REQUIRE(modified_items[0].first == 0);
    REQUIRE(modified_items[0].second.value().checked_as<std::int32_t>() == 6);
}

TEST_CASE("TimeSeriesReference: interior from-REF applies every list child retargeted in one cycle")
{
    using namespace hgraph;
    auto       &registry   = TypeRegistry::instance();
    const auto *int_meta   = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int     = registry.ts(int_meta);
    const auto *ref_int    = registry.ref(ts_int);
    const auto *ref_list   = registry.tsl(ref_int, 2);
    const auto *value_list = registry.tsl(ts_int, 2);

    // The adapter observes the list of references directly, or through a
    // forwarding endpoint bound to it, as a nested-graph boundary does.
    enum class Source { Direct, Forwarded, Reused };
    const auto route = GENERATE(Source::Direct, Source::Forwarded, Source::Reused);
    CAPTURE(route);

    TSOutput target{*ts_int};
    TSOutput refs{*ref_list};
    TSOutput forwarding{TSEndpointSchema::peered(ref_list)};
    const auto [t1, t2, t3] = sequential_times<3>();

    set_output_value(target, 5, t1);
    set_list_child_reference(refs, 0, TimeSeriesReference{target.view(t1)}, t1);
    set_list_child_reference(refs, 1, TimeSeriesReference::empty(), t1);
    if (route != Source::Direct) { forwarding.view(t1).bind_forwarding_target(refs.view(t1)); }
    TSOutput &source = route == Source::Direct ? refs : forwarding;

    auto handle = source.view(t1).binding_for(*value_list);
    {
        auto view = handle.view(t1);
        auto list = view.as_list();
        REQUIRE(list[0].valid());
        CHECK(list[0].value().checked_as<std::int32_t>() == 5);
        CHECK_FALSE(list[1].valid());
    }

    if (route == Source::Reused)
    {
        detail::invalidate_owned_ts_data_tree(refs.data_view().borrowed_ref());
        forwarding.view(t2).bind_forwarding_target_sampled(refs.view(t2));
    }

    // Both children retarget in one evaluation, child 0 written first.
    set_list_child_reference(refs, 0, TimeSeriesReference::empty(), t2);
    set_list_child_reference(refs, 1, TimeSeriesReference{target.view(t2)}, t2);
    {
        auto view = handle.view(t2);
        auto list = view.as_list();
        CHECK_FALSE(list[0].valid());
        REQUIRE(list[1].valid());
        CHECK(list[1].value().checked_as<std::int32_t>() == 5);
        CHECK(list[1].modified());
    }

    // And back again, so both directions are covered.
    set_list_child_reference(refs, 0, TimeSeriesReference{target.view(t3)}, t3);
    set_list_child_reference(refs, 1, TimeSeriesReference::empty(), t3);
    {
        auto view = handle.view(t3);
        auto list = view.as_list();
        REQUIRE(list[0].valid());
        CHECK(list[0].value().checked_as<std::int32_t>() == 5);
        CHECK_FALSE(list[1].valid());
    }
}

namespace
{
    /** Child ``index`` of a fixed list or bundle output, as a forwarding endpoint to bind. */
    [[nodiscard]] hgraph::TSOutputView fixed_output_child(hgraph::TSOutput &output, bool bundle, std::size_t index,
                                                          hgraph::DateTime time)
    {
        auto view = output.view(time);
        if (bundle)
        {
            auto fields = view.as_bundle();
            return fields.at(index);
        }
        auto items = view.as_list();
        return items.at(index);
    }

    [[nodiscard]] std::optional<int> projected_int(const hgraph::TSOutputView &view)
    {
        if (!view.valid()) { return std::nullopt; }
        return view.value().checked_as<std::int32_t>();
    }
}  // namespace

// hgraph#2052: a non-forwarding fixed source whose child forwards to a list
// of references, as at a nested-graph boundary. The leaves observed are those
// of the child's current target, across a live retarget and across
// invalidation and reuse of the target; both leaves written in one cycle are
// applied.
TEST_CASE("TimeSeriesReference: interior from-REF follows leaves through a forwarding child", "[reference]")
{
    using namespace hgraph;
    auto       &registry   = TypeRegistry::instance();
    const auto *ts_int     = registry.ts(registry.register_scalar<std::int32_t>("int32"));
    const auto *ref_list   = registry.tsl(registry.ref(ts_int), 2);
    const auto *value_list = registry.tsl(ts_int, 2);

    enum class Shape { List, Bundle };
    enum class Change { Retarget, Reused };
    const auto shape  = GENERATE(Shape::List, Shape::Bundle);
    const auto change = GENERATE(Change::Retarget, Change::Reused);
    CAPTURE(shape, change);
    const bool bundle = shape == Shape::Bundle;

    const auto *source_schema =
        bundle ? registry.tsb("InteriorRefForwardingChildSource", {{"items", ref_list}, {"spare", ref_list}})
               : registry.tsl(ref_list, 2);
    const auto *requested =
        bundle ? registry.tsb("InteriorRefForwardingChildValues", {{"items", value_list}, {"spare", value_list}})
               : registry.tsl(value_list, 2);
    const auto endpoint = TSEndpointSchema::non_peered(
        source_schema, {TSEndpointSchema::peered(ref_list), TSEndpointSchema::peered(ref_list)});
    const auto [t1, t2, t3, t4] = sequential_times<4>();

    TSOutput x{*ts_int}, y{*ts_int};
    TSOutput refs_a{*ref_list}, refs_b{*ref_list}, refs_spare{*ref_list};
    TSOutput container{endpoint};
    set_output_value(x, 1, t1);
    set_output_value(y, 2, t1);
    set_list_child_reference(refs_a, 0, TimeSeriesReference{x.view(t1)}, t1);
    set_list_child_reference(refs_a, 1, TimeSeriesReference::empty(), t1);
    set_list_child_reference(refs_spare, 0, TimeSeriesReference{y.view(t1)}, t1);
    set_list_child_reference(refs_spare, 1, TimeSeriesReference{y.view(t1)}, t1);
    fixed_output_child(container, bundle, 0, t1).bind_forwarding_target(refs_a.view(t1));
    fixed_output_child(container, bundle, 1, t1).bind_forwarding_target(refs_spare.view(t1));
    REQUIRE_FALSE(container.view(t1).forwarding());

    const auto handle    = container.view(t1).binding_for(*requested);
    const auto projected = [&](std::size_t outer, std::size_t inner, DateTime time) {
        return projected_int(handle.view(time).indexed_child_at(outer).indexed_child_at(inner));
    };
    CHECK(projected(0, 0, t1) == 1);
    CHECK_FALSE(projected(0, 1, t1).has_value());
    CHECK(projected(1, 0, t1) == 2);

    TSOutput &items = change == Change::Retarget ? refs_b : refs_a;
    if (change == Change::Retarget)
    {
        fixed_output_child(container, bundle, 0, t2).bind_forwarding_target(refs_b.view(t2));
    }
    else
    {
        detail::invalidate_owned_ts_data_tree(refs_a.data_view().borrowed_ref());
        fixed_output_child(container, bundle, 0, t2).bind_forwarding_target_sampled(refs_a.view(t2));
    }

    // Both leaves of the new target written in one cycle, leaf 0 first.
    set_list_child_reference(items, 0, TimeSeriesReference{y.view(t3)}, t3);
    set_list_child_reference(items, 1, TimeSeriesReference{x.view(t3)}, t3);
    CHECK(projected(0, 0, t3) == 2);
    CHECK(projected(0, 1, t3) == 1);
    CHECK(projected(1, 0, t3) == 2);

    set_list_child_reference(items, 0, TimeSeriesReference::empty(), t4);
    set_list_child_reference(items, 1, TimeSeriesReference{y.view(t4)}, t4);
    CHECK_FALSE(projected(0, 0, t4).has_value());
    CHECK(projected(0, 1, t4) == 2);

    if (change == Change::Retarget)
    {
        // The leaves of the previous target are no longer observed.
        auto previous = refs_a.data_view();
        auto leaves   = previous.as_list();
        for (std::size_t index = 0; index < 2; ++index)
        {
            CHECK(leaves.at(index).tracking().observers.empty());
        }
    }
}

// hgraph#2052 (review): a fixed parent notifies only at its first child change
// of a cycle. Every forwarding child that moves in that cycle is followed:
// both children retargeted at one time, or a sibling written before a child
// binds. Leaves of the moved children are observed from then on.
TEST_CASE("TimeSeriesReference: interior from-REF follows every forwarding child moved in one cycle",
          "[reference]")
{
    using namespace hgraph;
    auto       &registry   = TypeRegistry::instance();
    const auto *ts_int     = registry.ts(registry.register_scalar<std::int32_t>("int32"));
    const auto *ref_list   = registry.tsl(registry.ref(ts_int), 2);
    const auto *value_list = registry.tsl(ts_int, 2);

    enum class Shape { List, Bundle };
    enum class Change { RetargetBoth, WriteThenBind };
    const auto shape  = GENERATE(Shape::List, Shape::Bundle);
    const auto change = GENERATE(Change::RetargetBoth, Change::WriteThenBind);
    CAPTURE(shape, change);
    const bool bundle = shape == Shape::Bundle;

    const auto *source_schema =
        bundle ? registry.tsb("InteriorRefForwardingChildSource", {{"items", ref_list}, {"spare", ref_list}})
               : registry.tsl(ref_list, 2);
    const auto *requested =
        bundle ? registry.tsb("InteriorRefForwardingChildValues", {{"items", value_list}, {"spare", value_list}})
               : registry.tsl(value_list, 2);
    const auto endpoint = TSEndpointSchema::non_peered(
        source_schema, {TSEndpointSchema::peered(ref_list), TSEndpointSchema::peered(ref_list)});
    const auto [t1, t2, t3] = sequential_times<3>();

    TSOutput w{*ts_int}, x{*ts_int}, y{*ts_int}, z{*ts_int};
    TSOutput first_a{*ref_list}, first_b{*ref_list}, second_a{*ref_list}, second_b{*ref_list};
    TSOutput container{endpoint};
    set_output_value(w, 1, t1);
    set_output_value(x, 2, t1);
    set_output_value(y, 3, t1);
    set_output_value(z, 4, t1);
    const auto fill = [&](TSOutput &refs, TSOutput &lhs, TSOutput &rhs) {
        set_list_child_reference(refs, 0, TimeSeriesReference{lhs.view(t1)}, t1);
        set_list_child_reference(refs, 1, TimeSeriesReference{rhs.view(t1)}, t1);
    };
    fill(first_a, w, w);
    fill(first_b, x, y);
    fill(second_a, w, w);
    fill(second_b, y, z);
    fixed_output_child(container, bundle, 0, t1).bind_forwarding_target(first_a.view(t1));
    if (change == Change::RetargetBoth)
    {
        fixed_output_child(container, bundle, 1, t1).bind_forwarding_target(second_a.view(t1));
    }

    const auto handle    = container.view(t1).binding_for(*requested);
    const auto projected = [&](std::size_t outer, std::size_t inner, DateTime time) {
        return projected_int(handle.view(time).indexed_child_at(outer).indexed_child_at(inner));
    };
    CHECK(projected(0, 0, t1) == 1);
    if (change == Change::RetargetBoth) { CHECK(projected(1, 1, t1) == 1); }
    else { CHECK_FALSE(projected(1, 0, t1).has_value()); }

    // One cycle: the first child moves (or its target is written), then the
    // second child moves. The parent has already notified for this cycle.
    if (change == Change::RetargetBoth)
    {
        fixed_output_child(container, bundle, 0, t2).bind_forwarding_target_sampled(first_b.view(t2));
    }
    else { set_list_child_reference(first_a, 1, TimeSeriesReference{x.view(t2)}, t2); }
    fixed_output_child(container, bundle, 1, t2).bind_forwarding_target_sampled(second_b.view(t2));

    if (change == Change::RetargetBoth)
    {
        CHECK(projected(0, 0, t2) == 2);
        CHECK(projected(0, 1, t2) == 3);
    }
    else
    {
        CHECK(projected(0, 0, t2) == 1);
        CHECK(projected(0, 1, t2) == 2);
    }
    CHECK(projected(1, 0, t2) == 3);
    CHECK(projected(1, 1, t2) == 4);

    // The second child's new leaves are observed: both written in one cycle.
    set_list_child_reference(second_b, 0, TimeSeriesReference{z.view(t3)}, t3);
    set_list_child_reference(second_b, 1, TimeSeriesReference{x.view(t3)}, t3);
    CHECK(projected(1, 0, t3) == 4);
    CHECK(projected(1, 1, t3) == 2);

    // Nothing observes the leaves of the targets the children left.
    for (TSOutput *left : {&first_a, &second_a})
    {
        if (left == &first_a && change == Change::WriteThenBind) { continue; }
        auto previous = left->data_view();
        auto leaves   = previous.as_list();
        for (std::size_t index = 0; index < 2; ++index)
        {
            CHECK(leaves.at(index).tracking().observers.empty());
        }
    }
}

// Guardrail (iv): moving every forwarding child of a large list in one cycle,
// then writing one leaf of each, costs the same per child at every size.
// Run with: hgraph_unit_tests "[interior-ref-scaling]"
TEST_CASE("TimeSeriesReference: interior from-REF forwarding-child scaling", "[.][interior-ref-scaling]")
{
    using namespace hgraph;
    auto       &registry   = TypeRegistry::instance();
    const auto *ts_int     = registry.ts(registry.register_scalar<std::int32_t>("int32"));
    const auto *ref_list   = registry.tsl(registry.ref(ts_int), 2);
    const auto *value_list = registry.tsl(ts_int, 2);
    for (const std::size_t count : {1000, 2000, 4000, 8000})
    {
        const auto [t1, t2, t3] = sequential_times<3>();
        TSOutput target{*ts_int};
        set_output_value(target, 1, t1);
        std::vector<std::unique_ptr<TSOutput>> before, after;
        for (std::size_t index = 0; index < count; ++index)
        {
            before.push_back(std::make_unique<TSOutput>(*ref_list));
            after.push_back(std::make_unique<TSOutput>(*ref_list));
        }
        TSOutput container{TSEndpointSchema::non_peered_list(registry.tsl(ref_list, count),
                                                             TSEndpointSchema::peered(ref_list))};
        for (std::size_t index = 0; index < count; ++index)
        {
            fixed_output_child(container, false, index, t1).bind_forwarding_target(before[index]->view(t1));
        }
        const auto handle = container.view(t1).binding_for(*registry.tsl(value_list, count));

        const auto start = std::chrono::steady_clock::now();
        for (std::size_t index = 0; index < count; ++index)
        {
            fixed_output_child(container, false, index, t2).bind_forwarding_target_sampled(after[index]->view(t2));
        }
        for (std::size_t index = 0; index < count; ++index)
        {
            set_list_child_reference(*after[index], 0, TimeSeriesReference{target.view(t3)}, t3);
        }
        const auto elapsed = std::chrono::duration<double, std::nano>(std::chrono::steady_clock::now() - start).count();
        REQUIRE(projected_int(handle.view(t3).indexed_child_at(count - 1).indexed_child_at(0)) == 1);
        std::cout << "interior_ref_forwarding_children count=" << count
                  << " ns_per_child=" << elapsed / static_cast<double>(count) << '\n';
    }
}

// hgraph#2053: a fixed container behind an unbound forwarding link has no
// children yet. The interior projection reads as unbound instead of throwing,
// follows the container leaf by leaf once the link binds, and unbinds again
// when the link is cleared.
TEST_CASE("TimeSeriesReference: interior from-REF over an unbound forwarding container stays unbound",
          "[reference]")
{
    using namespace hgraph;
    auto       &registry   = TypeRegistry::instance();
    const auto *ts_int     = registry.ts(registry.register_scalar<std::int32_t>("int32"));
    const auto *ref_list   = registry.tsl(registry.ref(ts_int), 2);
    const auto *value_list = registry.tsl(ts_int, 2);

    // Root: the source is the forwarding list. Child: the source is a
    // non-forwarding list whose first child forwards.
    enum class Route { Root, Child };
    const auto route = GENERATE(Route::Root, Route::Child);
    CAPTURE(route);
    const bool nested = route == Route::Child;
    const auto [t1, t2, t3, t4] = sequential_times<4>();

    TSOutput x{*ts_int}, y{*ts_int};
    TSOutput refs{*ref_list}, refs_spare{*ref_list};
    set_output_value(x, 1, t1);
    set_output_value(y, 2, t1);
    set_list_child_reference(refs, 0, TimeSeriesReference{x.view(t1)}, t1);
    set_list_child_reference(refs, 1, TimeSeriesReference::empty(), t1);
    set_list_child_reference(refs_spare, 0, TimeSeriesReference{y.view(t1)}, t1);
    set_list_child_reference(refs_spare, 1, TimeSeriesReference::empty(), t1);

    TSOutput source{nested ? TSEndpointSchema::non_peered_list(registry.tsl(ref_list, 2),
                                                               TSEndpointSchema::peered(ref_list))
                           : TSEndpointSchema::peered(ref_list)};
    const auto link = [&](DateTime time) {
        return nested ? fixed_output_child(source, false, 0, time) : source.view(time);
    };
    if (nested) { fixed_output_child(source, false, 1, t1).bind_forwarding_target(refs_spare.view(t1)); }
    REQUIRE(link(t1).forwarding());
    REQUIRE_FALSE(link(t1).forwarding_bound());

    std::optional<TSOutputHandle> handle;
    REQUIRE_NOTHROW(handle.emplace(source.view(t1).binding_for(nested ? *registry.tsl(value_list, 2) : *value_list)));
    const auto projected = [&](std::size_t index, DateTime time) {
        auto view = handle->view(time);
        if (nested) { view = view.indexed_child_at(0); }
        return projected_int(view.indexed_child_at(index));
    };
    CHECK_FALSE(projected(0, t1).has_value());
    CHECK_FALSE(projected(1, t1).has_value());
    if (nested) { CHECK(projected_int(handle->view(t1).indexed_child_at(1).indexed_child_at(0)) == 2); }

    link(t2).bind_forwarding_target_sampled(refs.view(t2));
    CHECK(projected(0, t2) == 1);
    CHECK_FALSE(projected(1, t2).has_value());

    // The leaves are observed once bound: both written in one cycle apply.
    set_list_child_reference(refs, 0, TimeSeriesReference::empty(), t3);
    set_list_child_reference(refs, 1, TimeSeriesReference{y.view(t3)}, t3);
    CHECK_FALSE(projected(0, t3).has_value());
    CHECK(projected(1, t3) == 2);

    link(t4).clear_forwarding_target();
    REQUIRE_FALSE(link(t4).forwarding_bound());
    CHECK_FALSE(projected(0, t4).has_value());
    CHECK_FALSE(projected(1, t4).has_value());
    auto observed = refs.data_view();
    auto leaves   = observed.as_list();
    for (std::size_t index = 0; index < 2; ++index) { CHECK(leaves.at(index).tracking().observers.empty()); }
}

TEST_CASE("TimeSeriesReference: from-REF alternative splits peered bundle references into child links")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *bundle_schema =
        registry.tsb("TimeSeriesReferenceFromRefPeeredBundle", {{"lhs", ts_int}, {"rhs", ts_int}});
    const auto *ref_bundle = registry.ref(bundle_schema);

    TSOutput target{*bundle_schema};
    TSOutput ref_output{*ref_bundle};

    const auto [t1, t2, t3] = sequential_times<3>();

    {
        auto data = target.data_view();
        auto bundle = data.as_bundle();
        auto lhs = bundle.field("lhs");
        auto rhs = bundle.field("rhs");
        Value lhs_value{5};
        Value rhs_value{6};
        REQUIRE(lhs.begin_mutation(t1).copy_value_from(lhs_value.view()));
        REQUIRE(rhs.begin_mutation(t1).copy_value_from(rhs_value.view()));
    }

    set_output_reference(ref_output, TimeSeriesReference{target.view(t1)}, t2);

    auto handle = ref_output.view(t2).binding_for(*bundle_schema);
    auto dereferenced_view = handle.view(t2);
    auto bundle = dereferenced_view.as_bundle();
    REQUIRE(bundle.field("lhs").value().checked_as<std::int32_t>() == 5);
    REQUIRE(bundle.field("rhs").value().checked_as<std::int32_t>() == 6);

    {
        auto target_view = target.view(t3);
        auto target_bundle = target_view.as_bundle();
        auto rhs = target_bundle.field("rhs");
        Value rhs_value{7};
        REQUIRE(rhs.begin_mutation(t3).copy_value_from(rhs_value.view()));
    }

    auto after_rhs_tick_view = handle.view(t3);
    auto after_rhs_tick = after_rhs_tick_view.as_bundle();
    REQUIRE(after_rhs_tick_view.modified());
    auto modified_items = collect_range(after_rhs_tick.modified_items());
    REQUIRE(modified_items.size() == 1);
    REQUIRE(std::string{modified_items[0].first} == "rhs");
    REQUIRE(modified_items[0].second.value().checked_as<std::int32_t>() == 7);
}

TEST_CASE("TimeSeriesReference: empty_reference() returns a stable singleton")
{
    using namespace hgraph;
    const auto &a = TimeSeriesReference::empty_reference();
    const auto &b = TimeSeriesReference::empty_reference();
    REQUIRE(&a == &b);
    REQUIRE(a.is_empty());
    REQUIRE(a.target_schema() == nullptr);
}

TEST_CASE("TimeSeriesReference: registry pairs the type with a real plan via ValuePlanFactory")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    auto       &factory  = ValuePlanFactory::instance();

    // Trigger registration by asking for any REF schema.
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    (void)registry.ref(ts_int);

    const auto *ref_atom = registry.value_type("TimeSeriesReference");
    REQUIRE(ref_atom != nullptr);
    REQUIRE(ref_atom->value_kind() == ValueTypeKind::Atomic);

    // Unlike the previous synthetic atomic, the registered type now has a
    // canonical plan paired with it.
    const auto *plan = factory.find(ref_atom);
    REQUIRE(plan != nullptr);
    REQUIRE(plan == &MemoryUtils::plan_for<TimeSeriesReference>());
}

TEST_CASE("prepared input reference routes retain finite children and follow their live bindings", "[reference][prepared]") {
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *leaf = registry.ts(registry.register_scalar<std::int32_t>("int32"));
    const auto *list = registry.tsl(leaf, 2);
    const auto *schema = registry.tsb("PreparedReferenceRoot", {{"leaf", leaf}, {"items", list}});
    const auto endpoint = TSEndpointSchema::non_peered(schema, {
        TSEndpointSchema::peered(leaf), TSEndpointSchema::non_peered_list(list, TSEndpointSchema::peered(leaf))});
    TSInput input{TSInputBuilderFactory::checked_builder_for(*schema, endpoint)};
    TSOutput first{*leaf};
    TSOutput second{*leaf};
    TSOutput replacement{*leaf};
    auto root = input.view();
    auto selected = root.indexed_child_at(0);
    selected.bind_output(first.view());
    auto items = root.indexed_child_at(1);
    items.indexed_child_at(0).bind_output(second.view());
    auto original = root.prepare_reference_route();
    const auto prepared = std::move(original);
    CHECK(original.read(MIN_ST).is_empty());
    CHECK(original.read(MIN_ST).target_schema() == nullptr);
    const auto initial = prepared.read(MIN_ST);
    REQUIRE(initial.is_non_peered());
    CHECK(initial[0] == TimeSeriesReference{first.view()});
    CHECK(initial[1][0] == TimeSeriesReference{second.view()});
    CHECK(initial[1][1].is_empty());
    CHECK(initial[1][1].target_schema() == leaf);
    items.indexed_child_at(1).bind_output(replacement.view());
    selected.bind_output(replacement.view());
    const auto locks = type_system_lock_count();
    for (int iteration = 0; iteration < 8; ++iteration) {
        const auto current = prepared.read(MIN_ST);
        CHECK(current[0] == TimeSeriesReference{replacement.view()});
        CHECK(current[1][1] == TimeSeriesReference{replacement.view()});
    }
    CHECK(type_system_lock_count() == locks);
    TimeSeriesReference saved;
    {
        TSOutput temporary{*leaf};
        selected.bind_output(temporary.view());
        saved = prepared.read(MIN_ST)[0];
        REQUIRE(saved.has_output());
    }
    CHECK(saved.is_empty());
    CHECK(prepared.read(MIN_ST)[0].is_empty());
}

TEST_CASE("prepared input reference routes borrow typed REF values and retain cold binding checks", "[reference][prepared]") {
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *leaf = registry.ts(registry.register_scalar<std::int32_t>("int32"));
    const auto *ref = registry.ref(leaf);
    TSOutput first{*leaf};
    TSOutput second{*leaf};
    TSOutput reference{*ref};
    TSInput input{TSInputBuilderFactory::checked_builder_for(*ref, TSEndpointSchema::peered(ref))};
    input.view().bind_output(reference.view());
    const auto prepared = input.view().prepare_reference_route();
    CHECK(prepared.read(MIN_ST).is_empty());
    const std::array<Value, 2> references{Value{TimeSeriesReference{first.view()}}, Value{TimeSeriesReference{second.view()}}};
    const auto locks = type_system_lock_count();
    auto time = MIN_ST;
    for (const auto &value : references) {
        {
            auto transaction = reference.view(time).begin_mutation(time);
            REQUIRE(transaction.copy_value_from(value.view()));
        }
        CHECK(prepared.read(time) == value.as<TimeSeriesReference>());
        time += TimeDelta{1};
    }
    CHECK(type_system_lock_count() == locks);

    const auto *left = registry.tsb("PreparedReferenceNominalLeft", {{"value", leaf}});
    const auto *text = registry.ts(registry.register_scalar<std::string>("str"));
    const auto *right = registry.tsb("PreparedReferenceNominalRight", {{"value", text}});
    TSInput named{TSInputBuilderFactory::checked_builder_for(*left, TSEndpointSchema::peered(left))};
    TSOutput wrong{*right};
    CHECK_THROWS(named.view().bind_output(wrong.view()));
    // Failed cold binding cannot manufacture a designation of an incompatible child.
    CHECK(named.view().prepare_reference_route().read(MIN_ST).is_empty());
}

TEST_CASE("expired reference identity and hash use the current empty designation", "[reference][expiry][identity]") {
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *leaf = registry.ts(registry.register_scalar<std::int32_t>("int32"));
    const auto *other_leaf = registry.ts(registry.register_scalar<std::string>("str"));
    const auto *list = registry.tsl(leaf, 2);
    TimeSeriesReference first;
    TimeSeriesReference second;
    TimeSeriesReference children;
    {
        TSOutput left{*leaf};
        TSOutput right{*leaf};
        first = TimeSeriesReference{left.view()};
        second = TimeSeriesReference{right.view()};
        children = TimeSeriesReference::non_peered(list, {first, second});
        REQUIRE_FALSE(first == second);
        REQUIRE_FALSE(first == TimeSeriesReference::empty(leaf));
    }
    const auto empty = TimeSeriesReference::empty(leaf);
    REQUIRE(first.kind() == TimeSeriesReference::Kind::EMPTY);
    REQUIRE(second.kind() == TimeSeriesReference::Kind::EMPTY);
    CHECK(first == empty);
    CHECK(first == second);
    CHECK(first.hash() == empty.hash());
    CHECK(first.hash() == second.hash());
    CHECK_FALSE(first == TimeSeriesReference::empty(other_leaf));
    const auto empty_children = TimeSeriesReference::non_peered(list, {empty, empty});
    CHECK(children == empty_children);
    CHECK(children.hash() == empty_children.hash());
    // An assembled designation retains its child tree; expiry does not erase
    // the distinction between that tree and an empty whole-container token.
    CHECK_FALSE(children == TimeSeriesReference::empty(list));
    // Current-designation comparison remains correct; hashing is only an
    // immediate observation and does not advertise resident-key stability.
    (void)registry.ref(leaf);
    const Value expired_value{first};
    CHECK_THROWS_AS(expired_value.hash(), std::logic_error);
}

TEST_CASE("references saved by a public node compare empty after their graph endpoints expire",
          "[reference][expiry][identity]") {
    using namespace hgraph;
    using namespace hgraph::testing;
    CHECK(eval_node<CaptureReferenceIdentityGraph>(values<Int>(7), values<Int>(7)) == values<Bool>(false));
    const auto empty = TimeSeriesReference::empty(ts_type<TS<Int>>());
    CHECK(CaptureReferenceIdentity::saved[0].is_empty());
    CHECK(CaptureReferenceIdentity::saved[1].is_empty());
    CHECK(CaptureReferenceIdentity::saved[0] == empty);
    CHECK(CaptureReferenceIdentity::saved[0] == CaptureReferenceIdentity::saved[1]);
    CHECK(CaptureReferenceIdentity::saved[0].hash() == empty.hash());
    CaptureReferenceIdentity::saved = {};
}

TEST_CASE("structural REF producers prepare bindings before their first public node cycle", "[reference][prepared][producer]") {
    using namespace hgraph;
    using namespace hgraph::testing;
    structural_reference_locks = 0;
    CHECK(eval_node<StructuralReferencePreparationGraph>(values<Int>(1, 2, 3, 4)) == values<Bool>(true, true, true, true));
    CHECK(structural_reference_locks == 0);
}

TEST_CASE("structural REF publication follows peered and assembled child designation switches",
          "[reference][prepared][producer]") {
    using namespace hgraph;
    using namespace hgraph::testing;
    CHECK(eval_node<ProducerDesignationSwitchGraph>(values<Int>(0, 1, 0, std::nullopt, 1, 0, 0),
        values<Int>(7, std::nullopt, std::nullopt, 9), values<Int>(8)) ==
        values<Int>(7, 7, 7, 9, 9, 9, std::nullopt));
    CHECK(eval_node<ProducerDesignationSwitchGraph>(values<Int>(0, -1, 1, 0, std::nullopt, 0),
        values<Int>(7, std::nullopt, std::nullopt, std::nullopt, 9), values<Int>(8)) ==
        values<Int>(7, std::nullopt, 7, 7, 9, std::nullopt));
}

TEST_CASE("prepared reference assignment preserves tree ownership across kind switches and expiry",
          "[reference][prepared][producer]") {
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *leaf = registry.ts(registry.register_scalar<std::int32_t>("int32"));
    const auto *list = registry.tsl(leaf, 2);
    detail::PreparedReferenceAssignment cache{list};
    TSOutput first{*leaf};
    TSOutput second{*leaf};
    TSOutput owned{*list};
    const auto assembled = TimeSeriesReference::non_peered(list, {TimeSeriesReference{first.view()}, TimeSeriesReference{second.view()}});
    const auto peered = TimeSeriesReference{owned.view()};
    auto destination = TimeSeriesReference::empty(list);
    const auto locks = type_system_lock_count();
    REQUIRE(cache.assign(destination, assembled));
    const auto retained = destination;
    REQUIRE(cache.assign(destination, peered));
    CHECK(destination == peered);
    CHECK(retained == assembled);
    REQUIRE(cache.assign(destination, assembled));
    CHECK(destination == assembled);
    CHECK_FALSE(cache.assign(destination, assembled));
    REQUIRE(cache.assign(destination, TimeSeriesReference::empty(list)));
    REQUIRE(cache.assign(destination, assembled));
    CHECK(destination == retained);
    CHECK(type_system_lock_count() == locks);

    TimeSeriesReference expired;
    {
        TSOutput temporary{*leaf};
        expired = TimeSeriesReference::non_peered(list, {TimeSeriesReference{temporary.view()}, TimeSeriesReference::empty(leaf)});
        REQUIRE(cache.assign(destination, expired));
    }
    CHECK(destination[0].is_empty());
    CHECK(destination[1].is_empty());
    CHECK(destination == TimeSeriesReference::non_peered(list, {TimeSeriesReference::empty(leaf), TimeSeriesReference::empty(leaf)}));
}

TEST_CASE("prepared structural reference publication primes privately and moves to a no-op owner",
          "[reference][prepared][producer]") {
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *leaf = registry.ts(registry.register_scalar<std::int32_t>("int32"));
    const auto *reference = registry.ref(leaf);
    TSOutput source{*leaf};
    TSInput input{TSInputBuilderFactory::checked_builder_for(*leaf, TSEndpointSchema::peered(leaf))};
    input.view().bind_output(source.view());
    TSOutput output{*reference};
    CHECK_THROWS_AS((detail::PreparedReferencePublication{input.view(), source.view(), MIN_ST}), std::logic_error);
    detail::PreparedReferencePublication original{input.view(), output.view(), MIN_ST};
    CHECK_FALSE(output.view().valid());
    auto prepared = std::move(original);
    CHECK_FALSE(original.publish(MIN_ST));
    CHECK_FALSE(output.view().valid());
    REQUIRE(prepared.publish(MIN_ST));
    CHECK(output.view().value().checked_as<TimeSeriesReference>() == TimeSeriesReference{source.view()});
    detail::PreparedReferencePublication moved;
    moved = std::move(prepared);
    CHECK_FALSE(prepared.publish(MIN_ST + TimeDelta{1}));
    CHECK_FALSE(moved.publish(MIN_ST + TimeDelta{1}));
    moved = {};
    CHECK_FALSE(moved.publish(MIN_ST + TimeDelta{2}));
}

TEST_CASE("public REF writes tick only when their designation changes", "[reference][publication]") {
    using namespace hgraph;
    using namespace hgraph::testing;
    CHECK(eval_node<RepeatedReferenceDesignationGraph>(values<Int>(0, std::nullopt, 0, 1, std::nullopt, 1, 0, std::nullopt),
        values<Int>(7, 8, std::nullopt, std::nullopt, 9), values<Int>(7, 20, std::nullopt, std::nullopt, 21),
        values<Int>(1, 1, 1, 1, 1, 1, 1, 1)) == values<Bool>(true, false, false, true, false, false, true, false));
}

TEST_CASE("signal inputs follow the designated output through an opaque REF", "[reference][publication][signal]") {
    using namespace hgraph;
    using namespace hgraph::testing;
    // TS-18: a SIGNAL never binds to the reference. It samples on each
    // re-pointing and ticks with the designated output; a repeated equal
    // designation (TS-16) and a quiet target are not ticks.
    signal_observation_locks = 0;
    CHECK(eval_node<SignalReferenceDesignationGraph>(values<Int>(0, std::nullopt, 0, 1, std::nullopt, 1, 0, std::nullopt),
        values<Int>(7, 8, std::nullopt, std::nullopt, 9), values<Int>(7, 20, std::nullopt, std::nullopt, 21),
        values<Int>(1, 1, 1, 1, 1, 1, 1, 1)) == values<Bool>(true, true, false, true, true, false, true, false));
    CHECK(signal_observation_locks == 0);
}

TEST_CASE("signal inputs over an explicit ordinary REF view observe the same target metadata", "[reference][publication][signal]") {
    using namespace hgraph;
    using namespace hgraph::testing;
    signal_observation_locks = 0;
    CHECK(eval_node<SignalOrdinaryReferenceViewGraph>(values<Int>(0, std::nullopt, 0, 1, std::nullopt, 1, 0, std::nullopt),
        values<Int>(7, 8, std::nullopt, std::nullopt, 9), values<Int>(7, 20, std::nullopt, std::nullopt, 21),
        values<Int>(1, 1, 1, 1, 1, 1, 1, 1)) == values<Bool>(true, true, false, true, true, false, true, false));
    CHECK(signal_observation_locks == 0);
}

TEST_CASE("REF copy and move suppress equal designations while scalar equal writes still tick", "[reference][publication]") {
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *leaf = registry.ts(registry.register_scalar<std::int32_t>("int32"));
    const auto *ref = registry.ref(leaf);
    TSOutput first{*leaf}, second{*leaf}, output{*ref};
    Value empty{TimeSeriesReference::empty(leaf)};
    {
        auto mutation = output.view(MIN_ST).begin_mutation(MIN_ST);
        REQUIRE(mutation.copy_value_from(empty.view()));
    }
    const auto next = MIN_ST + TimeDelta{1};
    {
        auto mutation = output.view(next).begin_mutation(next);
        CHECK_FALSE(mutation.copy_value_from(empty.view()));
        Value again{TimeSeriesReference::empty(leaf)};
        CHECK_FALSE(mutation.move_value_from(std::move(again)));
    }
    CHECK(output.view(next).last_modified_time() == MIN_ST);
    const Value designation{TimeSeriesReference{first.view()}};
    {
        auto mutation = output.view(next).begin_mutation(next);
        REQUIRE(mutation.copy_value_from(designation.view()));
    }
    const auto later = next + TimeDelta{1};
    {
        auto mutation = output.view(later).begin_mutation(later);
        Value again{TimeSeriesReference{first.view()}};
        CHECK_FALSE(mutation.move_value_from(std::move(again)));
        Value distinct{TimeSeriesReference{second.view()}};
        CHECK(mutation.move_value_from(std::move(distinct)));
        Value wrong{std::int32_t{7}};
        CHECK_THROWS_AS(mutation.copy_value_from(wrong.view()), std::invalid_argument);
    }
    Value number{std::int32_t{7}};
    {
        auto mutation = first.view(MIN_ST).begin_mutation(MIN_ST);
        CHECK(mutation.copy_value_from(number.view()));
    }
    {
        auto mutation = first.view(next).begin_mutation(next);
        CHECK(mutation.copy_value_from(number.view()));
    }
}

TEST_CASE("declared nested source views reuse output-owned routes without type-system locks",
          "[reference][signal][prepared]") {
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *leaf = registry.ts(registry.register_scalar<std::int32_t>("int32"));
    const auto *ref = registry.ref(leaf);
    TSOutput first{*leaf}, second{*leaf}, reference{*ref};
    const auto write = [](TSOutput &output, Value value, DateTime time) {
        auto transaction = output.view(time).begin_mutation(time);
        REQUIRE(transaction.copy_value_from(value.view()));
    };
    write(first, Value{std::int32_t{7}}, MIN_ST);
    write(second, Value{std::int32_t{7}}, MIN_ST);
    write(reference, Value{TimeSeriesReference{first.view()}}, MIN_ST);
    const auto *signal = registry.signal();
    TSInput input{TSInputBuilderFactory::checked_builder_for(*signal, TSEndpointSchema::peered(signal))};
    auto target = input.view(nullptr, MIN_ST);
    auto route = detail::declared_source_view(target, reference.view(MIN_ST), leaf);
    target.bind_output(route);
    const auto initial = route.handle();
    const auto locks = type_system_lock_count();
    for (std::size_t count : {64U, 128U, 256U, 512U}) {
        for (std::size_t index = 0; index < count; ++index) {
            auto current = detail::declared_source_view(target, reference.view(MIN_ST), leaf);
            REQUIRE(current.handle().same_as(initial));
            REQUIRE(target.bound_to_source(current));
        }
    }
    CHECK(type_system_lock_count() == locks);
    // The existing adapter follows designation changes without rebuilding
    // the declared route or rediscovering its type.
    const auto next = MIN_ST + TimeDelta{1};
    write(reference, Value{TimeSeriesReference{second.view()}}, next);
    auto changed = detail::declared_source_view(target, reference.view(next), leaf);
    CHECK(changed.handle().same_as(initial));
    CHECK(changed.value().checked_as<std::int32_t>() == 7);
    input.view(nullptr, next).unbind_output();
    // A new source owner receives a new prepared route; equal payloads do
    // not make these distinct producer identities interchangeable.
    TSOutput another_reference{*ref};
    write(another_reference, Value{TimeSeriesReference{second.view()}}, next);
    auto another = detail::declared_source_view(target, another_reference.view(next), leaf);
    CHECK_FALSE(another.handle().same_as(initial));
}

TEST_CASE("typed signal graph facades follow the designated output without payload capability",
          "[reference][signal][wiring]") {
    using namespace hgraph;
    using namespace hgraph::testing;
    const auto indices = values<Int>(0, std::nullopt, 0, 1, std::nullopt, 1, 0, std::nullopt);
    const auto first = values<Int>(7, 8, std::nullopt, std::nullopt, 9);
    const auto second = values<Int>(7, 20, std::nullopt, std::nullopt, 21);
    const auto steps = values<Int>(1, 1, 1, 1, 1, 1, 1, 1);
    // A SIGNAL facade over the opaque REF and over its ordinary view observe
    // the same thing: the designated output's ticks (TS-18).
    CHECK(eval_node<WrappedSignalReferenceGraph<false>>(indices, first, second, steps) ==
          values<Bool>(true, true, false, true, true, false, true, false));
    CHECK(eval_node<WrappedSignalReferenceGraph<true>>(indices, first, second, steps) ==
          values<Bool>(true, true, false, true, true, false, true, false));
    stdlib::register_standard_operators();
    Wiring w;
    auto value = wire<stdlib::const_, TS<Int>>(w, Int{7});
    auto signal = value.as<SIGNAL>();
    CHECK(signal.erased().schema->kind == TSTypeKind::SIGNAL);
    CHECK(signal.erased().declared_source_view()->kind == TSTypeKind::TS);
    CHECK_THROWS_AS(signal.as<TS<Int>>(), std::logic_error);
}

TEST_CASE("declared source caches distinguish views and expire through the input owner",
          "[reference][signal][lifecycle]") {
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *leaf = registry.ts(registry.register_scalar<std::int32_t>("int32"));
    const auto *ref = registry.ref(leaf);
    const auto *signal = registry.signal();
    TSOutput first{*leaf}, second{*leaf};
    const auto write = [](TSOutput &output, Value value, DateTime time) {
        auto transaction = output.view(time).begin_mutation(time);
        REQUIRE(transaction.copy_value_from(value.view()));
    };
    write(first, Value{std::int32_t{7}}, MIN_ST);
    write(second, Value{std::int32_t{8}}, MIN_ST);
    std::optional<TSOutput> producer{std::in_place, *ref};
    write(*producer, Value{TimeSeriesReference{first.view()}}, MIN_ST);
    TSInput input{TSInputBuilderFactory::checked_builder_for(*signal, TSEndpointSchema::peered(signal))};
    auto target = input.view(nullptr, MIN_ST);
    auto ordinary = detail::declared_source_view(target, producer->view(MIN_ST), leaf);
    target.bind_output(ordinary);
    auto opaque = detail::declared_source_view(target, producer->view(MIN_ST), ref);
    CHECK(opaque.schema() == ref);
    CHECK_FALSE(opaque.handle().same_as(ordinary.handle()));
    target.bind_output(opaque);
    auto ordinary_again = detail::declared_source_view(target, producer->view(MIN_ST), leaf);
    REQUIRE(ordinary_again.handle().same_as(ordinary.handle()));
    target.bind_output(ordinary_again);
    const auto *producer_address = &*producer;
    producer.reset();
    // Disposal invalidates the existing bound adapter and input before a
    // producer can occupy this same object address again.
    CHECK_FALSE(target.bound());
    producer.emplace(*ref);
    REQUIRE(&*producer == producer_address);
    write(*producer, Value{TimeSeriesReference{second.view()}}, MIN_ST);
    auto reconstructed = detail::declared_source_view(target, producer->view(MIN_ST), leaf);
    CHECK(reconstructed.value().checked_as<std::int32_t>() == 8);
    target.bind_output(reconstructed);
    target.unbind_output();
    CHECK_FALSE(target.bound());
    auto rebound = detail::declared_source_view(target, producer->view(MIN_ST), leaf);
    target.bind_output(rebound);
    CHECK(target.bound_to_source(rebound));
    const auto *wrong = registry.ts(scalar_descriptor<Str>::value_meta());
    CHECK_THROWS_AS(detail::declared_source_view(target, producer->view(MIN_ST), wrong), std::invalid_argument);
    target.unbind_output();

    // The owner-internal storage cache is discarded by copy/move protocols,
    // while moving the actual link retains its normal live subscription.
    detail::TSInputTargetLinkStorage original;
    auto prepared = original.declared_source_view(producer->view(MIN_ST), *leaf, *signal);
    original.bind(*signal, prepared);
    detail::TSInputTargetLinkStorage moved{std::move(original)};
    CHECK_FALSE(original.bound());
    CHECK(moved.bound());
    auto after_move = moved.declared_source_view(producer->view(MIN_ST), *leaf, *signal);
    CHECK(after_move.value().checked_as<std::int32_t>() == 8);
    detail::TSInputTargetLinkStorage assigned;
    assigned = std::move(moved);
    CHECK_FALSE(moved.bound());
    CHECK(assigned.bound());
    detail::TSInputTargetLinkStorage copied{assigned};
    CHECK_FALSE(copied.bound());
    auto after_copy = copied.declared_source_view(producer->view(MIN_ST), *leaf, *signal);
    CHECK(after_copy.value().checked_as<std::int32_t>() == 8);
    assigned.unbind();
    original.unbind_noexcept();
    moved.unbind_noexcept();
}

TEST_CASE("prepared REF child projection publishes through mapped forwarding terminals", "[reference][prepared][projection]") {
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<ProjectMappedPairChildren>(values<Value>(
        dict_delta<Str, TS<Int>>({{"first", 7}, {"second", 20}}),
        dict_delta<Str, TS<Int>>({{"first", 8}}),
        dict_delta<Str, TS<Int>>({{"second", 21}}))),
        values<Value>(dict_delta<Str, TS<Int>>({{"first", 8}, {"second", 21}}),
                      dict_delta<Str, TS<Int>>({{"first", 9}}),
                      dict_delta<Str, TS<Int>>({{"second", 22}})));
}

TEST_CASE("prepared REF child projection uses the output owner's forwarding route", "[reference][prepared][projection]") {
    using namespace hgraph;
    const auto *pair_schema = schema_descriptor<ProducerPair>::ts_meta();
    const auto *leaf_schema = schema_descriptor<TS<Int>>::ts_meta();
    const auto *ref_schema = schema_descriptor<REF<TS<Int>>>::ts_meta();
    TSOutput pair{*pair_schema};
    TSOutput first{*ref_schema};
    TSOutput second{*ref_schema};
    TSOutput intermediate{TSEndpointSchema::peered(ref_schema)};
    const auto set_child = [&](Int number, DateTime time) {
        Value payload{number};
        auto mutation = pair.view(time).indexed_child_at(1).begin_mutation(time);
        static_cast<void>(mutation.copy_value_from(payload.view()));
    };
    set_child(8, MIN_ST);
    ResolutionMap resolution;
    resolution.bind_ts("S", pair_schema);
    resolution.bind_ts("E", leaf_schema);
    NodeBuilder builder;
    builder.implementation<stdlib::prepared_ref_child_projection>(resolution)
        .output_endpoint(TSEndpointSchema::peered(ref_schema));
    Value scalars{ValuePlanFactory::instance().type_for(builder.type().schema()->scalar_schema)};
    scalars.as_bundle().begin_mutation().field("index").checked_mutable_as<Int>() = Int{1};
    builder.scalars(std::move(scalars));
    auto node = builder.make_node();
    const auto view = node.view();
    bool forwarding_chain = false;
    SECTION("native target") {
        view.output(MIN_ST).bind_forwarding_target(first.view(MIN_ST));
    }
    SECTION("forwarding target") {
        forwarding_chain = true;
        intermediate.view(MIN_ST).bind_forwarding_target(first.view(MIN_ST));
        view.output(MIN_ST).bind_forwarding_target(intermediate.view(MIN_ST));
    }
    REQUIRE(view.output(MIN_ST).forwarding());
    // The old projection's native-only TSData precondition rejects this
    // public forwarding representation even though its target is native.
    CHECK_FALSE(view.output(MIN_ST).data_view().ops().direct_native_value);
    auto input = view.input(MIN_ST);
    auto inputs = input.as_bundle();
    inputs.field("designation").bind_output(pair.view(MIN_ST));
    inputs.field("observed").bind_output(pair.view(MIN_ST));
    view.start(MIN_ST);
    REQUIRE(view.evaluate(MIN_ST));
    REQUIRE(first.view(MIN_ST).valid());
    const auto child = TimeSeriesReference{pair.view(MIN_ST).indexed_child_at(1)};
    CHECK(first.view(MIN_ST).value().checked_as<TimeSeriesReference>() == child);
    const auto *route = prepared_output_route_for(view);
    REQUIRE(route != nullptr);
    CHECK(route->native() == !forwarding_chain);
    if (!forwarding_chain) { CHECK(route->link_tracking != nullptr); }
    const auto locks = type_system_lock_count();
    for (Int repeat = 1; repeat <= 64; ++repeat) {
        REQUIRE(view.evaluate(MIN_ST + TimeDelta{repeat}));
    }
    CHECK(first.view().last_modified_time() == MIN_ST);
    CHECK(type_system_lock_count() == locks);
    const auto next = MIN_ST + TimeDelta{65};
    view.output(next).bind_forwarding_target(second.view(next));
    CHECK_FALSE(route->native());
    REQUIRE(view.evaluate(next));
    REQUIRE(second.view(next).valid());
    CHECK(second.view(next).value().checked_as<TimeSeriesReference>() == child);
    CHECK(second.view(next).last_modified_time() == next);
    CHECK(first.view().last_modified_time() == MIN_ST);
    CHECK(type_system_lock_count() == locks);
    view.stop(next);
}

namespace
{
    /** Keeps the designation it saw first and assembles it with a changing
        sibling, so the same saved token is published again after its peer has
        expired. */
    struct AssembleSavedDesignation
    {
        static void eval(hgraph::In<"saved", hgraph::REF<hgraph::TS<hgraph::Int>>, hgraph::InputValidity::Unchecked> source,
                         hgraph::In<"first", hgraph::REF<hgraph::TS<hgraph::Int>>> first,
                         hgraph::In<"second", hgraph::REF<hgraph::TS<hgraph::Int>>> second,
                         hgraph::In<"step", hgraph::TS<hgraph::Int>> step,
                         hgraph::State<hgraph::TimeSeriesReference> saved,
                         hgraph::Out<hgraph::REF<ProducerPair>> out) {
            if (step.modified() && step.value() == 0) { saved.set(source.value()); }
            out.set(hgraph::TimeSeriesReference::non_peered(
                hgraph::ts_type<ProducerPair>(),
                {saved.get(), step.value() % 2 == 0 ? first.value() : second.value()}));
        }
    };
    /** Evaluates only when its REF ticks: 1 while it designates an output. */
    struct ObserveScalarDesignation
    {
        static void eval(hgraph::In<"value", hgraph::REF<hgraph::TS<hgraph::Int>>, hgraph::InputValidity::Unchecked> value,
                         hgraph::Out<hgraph::TS<hgraph::Int>> out) {
            out.set(value.value().is_empty() ? 0 : 1);
        }
    };
    struct ProjectSavedDesignation
    {
        static hgraph::Port<hgraph::TS<hgraph::Int>> compose(hgraph::Wiring &w,
            hgraph::Port<hgraph::TSD<hgraph::Int, hgraph::TS<hgraph::Int>>> values,
            hgraph::Port<hgraph::TS<hgraph::Int>> first, hgraph::Port<hgraph::TS<hgraph::Int>> second,
            hgraph::Port<hgraph::TS<hgraph::Int>> step) {
            auto keyed = hgraph::wire<hgraph::stdlib::getitem_>(w, values, hgraph::Int{1})
                             .as<hgraph::REF<hgraph::TS<hgraph::Int>>>();
            auto assembled = hgraph::wire<AssembleSavedDesignation>(w, keyed, first, second, step);
            auto child = hgraph::wire<hgraph::stdlib::getitem_>(w, assembled, hgraph::Int{0})
                             .as<hgraph::REF<hgraph::TS<hgraph::Int>>>();
            return hgraph::wire<ObserveScalarDesignation>(w, child);
        }
    };
}  // namespace

TEST_CASE("REF child projection publishes the withdrawal of an expired peer once",
          "[reference][expiry][projection][hgraph#2072]") {
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();
    // Key 1 is removed at 1 and its slot is reclaimed by the write at 2, so
    // the projected designation has expired before it is published again at 3.
    const auto values_in = values<Value>(dict_delta<Int, TS<Int>>({{1, 10}}),
        dict_delta<Int, TS<Int>>({}, {1}), dict_delta<Int, TS<Int>>({{2, 20}}), none, none, none);
    const auto steps = values<Int>(0, none, none, 1, 2, 3);
    CHECK_OUTPUT(eval_node<ProjectSavedDesignation>(values_in, values<Int>(7), values<Int>(8), steps),
                 values<Int>(1, none, none, 0, none, none));
}

TEST_CASE("prepared REF child projection commits the withdrawal of an expired peer nested in a composite",
          "[reference][prepared][projection][expiry][hgraph#2072]") {
    using namespace hgraph;
    const auto *nested_schema = schema_descriptor<ProducerNestedPair>::ts_meta();
    const auto *pair_schema = schema_descriptor<ProducerPair>::ts_meta();
    const auto *leaf_schema = schema_descriptor<TS<Int>>::ts_meta();
    const auto *ref_schema = schema_descriptor<REF<ProducerPair>>::ts_meta();
    TSOutput survivor{*leaf_schema};
    std::optional<TSOutput> peer{std::in_place, *leaf_schema};
    TSOutput sink{*ref_schema};
    ResolutionMap resolution;
    resolution.bind_ts("S", nested_schema);
    resolution.bind_ts("E", pair_schema);
    NodeBuilder builder;
    builder.implementation<stdlib::prepared_ref_child_projection>(resolution)
        .output_endpoint(TSEndpointSchema::peered(ref_schema));
    const auto *input_schema = builder.type().schema()->input_schema;
    builder.input_endpoint(TSEndpointSchema::non_peered(input_schema,
        {TSEndpointSchema::peered(input_schema->fields()[0].type),
         TSEndpointSchema::non_peered_list(nested_schema,
             TSEndpointSchema::non_peered_list(pair_schema, TSEndpointSchema::peered(leaf_schema)))}));
    Value scalars{ValuePlanFactory::instance().type_for(builder.type().schema()->scalar_schema)};
    scalars.as_bundle().begin_mutation().field("index").checked_mutable_as<Int>() = Int{1};
    builder.scalars(std::move(scalars));
    auto node = builder.make_node();
    const auto view = node.view();
    view.output(MIN_ST).bind_forwarding_target(sink.view(MIN_ST));
    auto input = view.input(MIN_ST);
    auto inputs = input.as_bundle();
    auto observed = inputs.field("observed");
    auto child = observed.indexed_child_at(1);
    child.indexed_child_at(0).bind_output(peer->view(MIN_ST));
    child.indexed_child_at(1).bind_output(survivor.view(MIN_ST));
    view.start(MIN_ST);
    REQUIRE(view.evaluate(MIN_ST));
    const auto kept = TimeSeriesReference{survivor.view()};
    REQUIRE(sink.view(MIN_ST).value().checked_as<TimeSeriesReference>() ==
            TimeSeriesReference::non_peered(pair_schema, {TimeSeriesReference{peer->view()}, kept}));

    peer.reset();
    const auto expired = MIN_ST + TimeDelta{1};
    REQUIRE(view.evaluate(expired));
    CHECK(sink.view(expired).last_modified_time() == expired);
    CHECK(sink.view(expired).value().checked_as<TimeSeriesReference>() ==
          TimeSeriesReference::non_peered(pair_schema, {TimeSeriesReference::empty(leaf_schema), kept}));
    REQUIRE(view.evaluate(expired + TimeDelta{1}));
    CHECK(sink.view().last_modified_time() == expired);
    view.stop(expired + TimeDelta{1});
}

TEST_CASE("prepared REF child projection commits an expired peer's withdrawal on every output route",
          "[reference][prepared][projection][expiry][hgraph#2072]") {
    using namespace hgraph;
    const auto *pair_schema = schema_descriptor<ProducerPair>::ts_meta();
    const auto *leaf_schema = schema_descriptor<TS<Int>>::ts_meta();
    const auto *ref_schema = schema_descriptor<REF<TS<Int>>>::ts_meta();
    std::optional<TSOutput> pair{std::in_place, *pair_schema};
    TSOutput first{*ref_schema};
    TSOutput second{*ref_schema};
    TSOutput intermediate{TSEndpointSchema::peered(ref_schema)};
    {
        Value payload{Int{8}};
        auto mutation = pair->view(MIN_ST).indexed_child_at(1).begin_mutation(MIN_ST);
        static_cast<void>(mutation.copy_value_from(payload.view()));
    }
    ResolutionMap resolution;
    resolution.bind_ts("S", pair_schema);
    resolution.bind_ts("E", leaf_schema);
    NodeBuilder builder;
    builder.implementation<stdlib::prepared_ref_child_projection>(resolution)
        .output_endpoint(TSEndpointSchema::peered(ref_schema));
    Value scalars{ValuePlanFactory::instance().type_for(builder.type().schema()->scalar_schema)};
    scalars.as_bundle().begin_mutation().field("index").checked_mutable_as<Int>() = Int{1};
    builder.scalars(std::move(scalars));
    auto node = builder.make_node();
    const auto view = node.view();
    bool retarget = false;
    TSOutput *sink = &first;
    SECTION("native target") {
        view.output(MIN_ST).bind_forwarding_target(first.view(MIN_ST));
    }
    SECTION("forwarding target") {
        intermediate.view(MIN_ST).bind_forwarding_target(first.view(MIN_ST));
        view.output(MIN_ST).bind_forwarding_target(intermediate.view(MIN_ST));
    }
    SECTION("terminal retargeted after start") {
        retarget = true;
        view.output(MIN_ST).bind_forwarding_target(first.view(MIN_ST));
    }
    auto input = view.input(MIN_ST);
    auto inputs = input.as_bundle();
    inputs.field("designation").bind_output(pair->view(MIN_ST));
    inputs.field("observed").bind_output(pair->view(MIN_ST));
    view.start(MIN_ST);
    REQUIRE(view.evaluate(MIN_ST));
    auto now = MIN_ST;
    if (retarget) {
        now += TimeDelta{1};
        view.output(now).bind_forwarding_target(second.view(now));
        sink = &second;
        REQUIRE(view.evaluate(now));
    }
    REQUIRE(sink->view(now).valid());
    REQUIRE_FALSE(sink->view(now).value().checked_as<TimeSeriesReference>().is_empty());

    pair.reset();
    const auto expired = now + TimeDelta{1};
    REQUIRE(view.evaluate(expired));
    CHECK(sink->view(expired).last_modified_time() == expired);
    CHECK(sink->view(expired).value().checked_as<TimeSeriesReference>() ==
          TimeSeriesReference::empty(leaf_schema));
    REQUIRE(view.evaluate(expired + TimeDelta{1}));
    CHECK(sink->view().last_modified_time() == expired);
    view.stop(expired + TimeDelta{1});
}

TEST_CASE("REF storage publishes an expired peer's withdrawal once",
          "[reference][publication][expiry][hgraph#2072]") {
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *leaf = registry.ts(registry.register_scalar<std::int32_t>("int32"));
    const auto *list = registry.tsl(leaf, 2);
    const bool moving = GENERATE(false, true);
    TSOutput output{*registry.ref(list)};
    TSOutput survivor{*leaf};
    std::optional<TSOutput> peer{std::in_place, *leaf};
    std::optional<TSOutput> whole{std::in_place, *list};
    const auto publish = [&](const TimeSeriesReference &reference, DateTime time) {
        Value value{reference};
        auto mutation = output.view(time).begin_mutation(time);
        return moving ? mutation.move_value_from(std::move(value)) : mutation.copy_value_from(value.view());
    };
    TimeSeriesReference designation;
    TimeSeriesReference withdrawn;
    SECTION("peered") {
        designation = TimeSeriesReference{whole->view()};
        withdrawn = TimeSeriesReference::empty(list);
    }
    SECTION("nested in a composite") {
        designation = TimeSeriesReference::non_peered(
            list, {TimeSeriesReference{peer->view()}, TimeSeriesReference{survivor.view()}});
        withdrawn = TimeSeriesReference::non_peered(
            list, {TimeSeriesReference::empty(leaf), TimeSeriesReference{survivor.view()}});
    }
    REQUIRE(publish(designation, MIN_ST));
    peer.reset();
    whole.reset();
    const auto next = MIN_ST + TimeDelta{1};
    // The saved token still carries the expired peer. Publishing it, or the
    // empty token it equals (TS-16), records the withdrawal exactly once.
    REQUIRE(publish(designation, next));
    CHECK(output.view(next).last_modified_time() == next);
    CHECK(output.view(next).value().checked_as<TimeSeriesReference>() == withdrawn);
    const auto later = next + TimeDelta{1};
    CHECK_FALSE(publish(designation, later));
    CHECK_FALSE(publish(withdrawn, later));
    CHECK(output.view(later).last_modified_time() == next);
}

TEST_CASE("ordinary scalar SIGNAL aliases clear metadata when an if branch becomes empty",
          "[reference][signal][empty][wiring]") {
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();
    const auto select = values<Bool>(true, std::nullopt, false, true, false, std::nullopt, true, std::nullopt, false);
    const auto source = values<Int>(7, 8, 9, std::nullopt, 10);
    const auto clock = values<Int>(1, 1, 1, 1, 1, 1, 1, 1, 1);
    empty_scalar_observation_locks = 0;
    empty_scalar_metadata_errors = 0;
    // Bit 1 records validity; bit 0 records modification. A SIGNAL offered the
    // REF follows the selected scalar exactly as the ordinary views below do
    // (TS-18): an empty designation leaves nothing valid or modified.
    CHECK(eval_node<ConditionalSignalMetadataGraph<false>>(select, source, clock) ==
          values<Int>(3, 3, 0, 3, 0, 0, 3, 2, 0));
    const auto observed = eval_node<ConditionalSignalMetadataGraph<true>>(select, source, clock);
    const auto scalar_observed = eval_node<ConditionalSignalMetadataGraph<true, false>>(select, source, clock);
    const std::array<Int, 9> expected{3, 3, 0, 3, 0, 0, 3, 2, 0};
    REQUIRE(observed.size() == expected.size());
    REQUIRE(scalar_observed.size() == expected.size());
    for (std::size_t cycle = 0; cycle < expected.size(); ++cycle) {
        INFO("cycle " << cycle);
        REQUIRE(observed[cycle].has_value());
        CHECK(*observed[cycle] == expected[cycle]);
        REQUIRE(scalar_observed[cycle].has_value());
        CHECK(*scalar_observed[cycle] == expected[cycle]);
    }
    CHECK(empty_scalar_observation_locks == 0);
    CHECK(empty_scalar_metadata_errors == 0);
}

TEST_CASE("TimeSeriesReference: fixed-empty interior REF list binds, mirrors lifecycle, and tears down cleanly",
          "[reference][empty][tsl][asan]")
{
    using namespace hgraph;
    auto       &registry   = TypeRegistry::instance();
    const auto *int_meta   = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int     = registry.ts(int_meta);
    const auto *ref_int    = registry.ref(ts_int);
    const auto *ref_list   = registry.tsl(ref_int, 0);
    const auto *value_list = registry.tsl(ts_int, 0);

    enum class Route { Direct, Forwarded };
    const auto route = GENERATE(Route::Direct, Route::Forwarded);
    CAPTURE(route);

    const auto [t1, t2, t3, t4] = sequential_times<4>();

    {
        TSOutput refs{*ref_list};
        TSOutput forwarding{TSEndpointSchema::peered(ref_list)};
        if (route == Route::Forwarded) { forwarding.view(t1).bind_forwarding_target(refs.view(t1)); }
        TSOutput &source = route == Route::Direct ? refs : forwarding;

        auto handle = source.view(t1).binding_for(*value_list);
        REQUIRE(handle.bound());
        CHECK(time_series_schema_equivalent(handle.schema(), value_list));

        {
            auto initial = handle.view(t1);
            CHECK_FALSE(initial.valid());
            CHECK_FALSE(initial.modified());
            CHECK(initial.as_list().size() == 0);
        }

        TSInput consumer{TSInputBuilderFactory::checked_builder_for(*value_list, TSEndpointSchema::peered(value_list))};
        consumer.view(nullptr, t1).bind_output(handle.view(t1));
        CHECK_FALSE(consumer.view(nullptr, t1).valid());
        CHECK_FALSE(consumer.view(nullptr, t1).modified());

        // Publish empty delta at t1.
        refs.data_view().begin_mutation(t1).mark_empty_delta();
        {
            auto v = handle.view(t1);
            CHECK(v.valid());
            CHECK(v.all_valid());
            CHECK(v.modified());
            CHECK(v.last_modified_time() == t1);
            CHECK(v.as_list().size() == 0);
            const auto val = v.value();
            REQUIRE(val.has_value());
            CHECK(val.as_indexed_view().size() == 0);
            const Value owned_val{val};
            CHECK(owned_val.view().as_indexed_view().size() == 0);
            const auto delta = v.delta_value();
            REQUIRE(delta.has_value());
            const Value owned_delta{delta};
            CHECK(owned_delta.has_value());

            auto cv = consumer.view(nullptr, t1);
            CHECK(cv.valid());
            CHECK(cv.modified());
            CHECK(cv.as_list().size() == 0);
        }

        // Quiet at t2.
        {
            auto v = handle.view(t2);
            CHECK(v.valid());
            CHECK_FALSE(v.modified());
            CHECK_FALSE(v.delta_value().has_value());

            auto cv = consumer.view(nullptr, t2);
            CHECK(cv.valid());
            CHECK_FALSE(cv.modified());
        }

        // Invalidate at t3.
        REQUIRE(refs.data_view().begin_mutation(t3).invalidate());
        {
            auto v = handle.view(t3);
            CHECK_FALSE(v.valid());
            CHECK_FALSE(v.modified());
            CHECK(v.last_modified_time() == MIN_DT);

            auto cv = consumer.view(nullptr, t3);
            CHECK_FALSE(cv.valid());
            CHECK_FALSE(cv.modified());
        }

        // Re-publish at t4.
        refs.data_view().begin_mutation(t4).mark_empty_delta();
        {
            auto v = handle.view(t4);
            CHECK(v.valid());
            CHECK(v.modified());
            CHECK(v.last_modified_time() == t4);

            auto cv = consumer.view(nullptr, t4);
            CHECK(cv.valid());
            CHECK(cv.modified());
        }
    }

    // Exercise source destroyed before consumer (ASan checks observer teardown).
    {
        TSInput consumer{TSInputBuilderFactory::checked_builder_for(*value_list, TSEndpointSchema::peered(value_list))};
        {
            TSOutput refs{*ref_list};
            auto     handle = refs.view(t1).binding_for(*value_list);
            consumer.view(nullptr, t1).bind_output(handle.view(t1));
            refs.data_view().begin_mutation(t1).mark_empty_delta();
            CHECK(consumer.view(nullptr, t1).valid());
        }
        CHECK_FALSE(consumer.view(nullptr, t2).valid());
    }
}

TEST_CASE("TimeSeriesReference: fixed-empty interior REF list nested in TSB, TSL, TSD, and REF",
          "[reference][empty][tsl][nested][asan]")
{
    using namespace hgraph;
    auto       &registry   = TypeRegistry::instance();
    const auto *int_meta   = registry.register_scalar<std::int32_t>("int32");
    const auto *str_meta   = registry.register_scalar<Str>("str");
    const auto *ts_int     = registry.ts(int_meta);
    const auto *ref_int    = registry.ref(ts_int);
    const auto *ref_empty  = registry.tsl(ref_int, 0);
    const auto *val_empty  = registry.tsl(ts_int, 0);
    const auto [t1, t2, t3] = sequential_times<3>();

    SECTION("nested in TSB with sibling REF")
    {
        const auto *src_bundle =
            registry.tsb("NestedEmptyRefSrcBundle", {{"a", ref_int}, {"empty", ref_empty}});
        const auto *dst_bundle =
            registry.tsb("NestedEmptyRefDstBundle", {{"a", ts_int}, {"empty", val_empty}});

        TSOutput target{*ts_int};
        TSOutput src{*src_bundle};
        set_output_value(target, 11, t1);
        auto src_data = src.data_view();
        auto src_b    = src_data.as_bundle();
        {
            Value ref_val{TimeSeriesReference{target.view(t1)}};
            REQUIRE(src_b.field("a").begin_mutation(t1).copy_value_from(ref_val.view()));
        }

        auto handle = src.view(t1).binding_for(*dst_bundle);
        {
            auto view = handle.view(t1);
            auto b    = view.as_bundle();
            REQUIRE(b.field("a").valid());
            CHECK(b.field("a").value().checked_as<std::int32_t>() == 11);
            CHECK_FALSE(b.field("empty").valid());
        }

        // Write sibling "a" first, then publish "empty" later in the same cycle t2.
        set_output_value(target, 22, t2);
        src_b.field("empty").begin_mutation(t2).mark_empty_delta();
        {
            auto view = handle.view(t2);
            auto b    = view.as_bundle();
            CHECK(b.field("a").value().checked_as<std::int32_t>() == 22);
            CHECK(b.field("empty").valid());
            CHECK(b.field("empty").modified());
        }

        REQUIRE(src_b.field("empty").begin_mutation(t3).invalidate());
        {
            auto view = handle.view(t3);
            auto b    = view.as_bundle();
            CHECK(b.field("a").valid());
            CHECK_FALSE(b.field("empty").valid());
        }
    }

    SECTION("nested in fixed TSL of size 2")
    {
        const auto *src_list = registry.tsl(ref_empty, 2);
        const auto *dst_list = registry.tsl(val_empty, 2);

        TSOutput src{*src_list};
        auto     handle = src.view(t1).binding_for(*dst_list);
        auto     src_d  = src.data_view();
        auto     src_l  = src_d.as_list();
        src_l.at(0).begin_mutation(t1).mark_empty_delta();
        {
            auto view = handle.view(t1);
            auto list = view.as_list();
            CHECK(list[0].valid());
            CHECK(list[0].modified());
            CHECK_FALSE(list[1].valid());
        }
        REQUIRE(src_l.at(0).begin_mutation(t2).invalidate());
        {
            auto view = handle.view(t2);
            auto list = view.as_list();
            CHECK_FALSE(list[0].valid());
            CHECK_FALSE(list[1].valid());
        }
    }

    SECTION("nested in TSD")
    {
        const auto *src_dict = registry.tsd(str_meta, ref_empty);
        const auto *dst_dict = registry.tsd(str_meta, val_empty);

        TSOutput src{*src_dict};
        auto     handle = src.view(t1).binding_for(*dst_dict);
        const Value key{Str{"k"}};
        {
            auto sd       = src.data_view();
            auto d        = sd.as_dict();
            auto mutation = d.begin_mutation(t1);
            auto elem     = mutation.at(key.view());
            elem.begin_mutation(t1).mark_empty_delta();
        }
        {
            auto view = handle.view(t1);
            auto dict = view.as_dict();
            REQUIRE(dict.contains(key.view()));
            auto elem = dict.at(key.view());
            CHECK(elem.valid());
            CHECK(elem.modified());
            CHECK(elem.as_list().size() == 0);
        }
        {
            auto sd = src.data_view();
            auto d  = sd.as_dict();
            REQUIRE(d.at(key.view()).begin_mutation(t2).invalidate());
        }
        {
            auto view = handle.view(t2);
            auto dict = view.as_dict();
            REQUIRE(dict.contains(key.view()));
            CHECK_FALSE(dict.at(key.view()).valid());
        }
        {
            auto sd       = src.data_view();
            auto d        = sd.as_dict();
            auto mutation = d.begin_mutation(t3);
            REQUIRE(mutation.erase(key.view()));
        }
        {
            auto view = handle.view(t3);
            auto dict = view.as_dict();
            CHECK_FALSE(dict.contains(key.view()));
        }
    }

    SECTION("behind top-level REF")
    {
        const auto *ref_to_ref_empty = registry.ref(ref_empty);
        TSOutput    empty_out{*ref_empty};
        TSOutput    ref_out{*ref_to_ref_empty};

        set_output_reference(ref_out, TimeSeriesReference{empty_out.view(t1)}, t1);
        auto handle = ref_out.view(t1).binding_for(*val_empty);
        CHECK_FALSE(handle.view(t1).valid());

        empty_out.data_view().begin_mutation(t1).mark_empty_delta();
        CHECK(handle.view(t1).valid());
        CHECK(handle.view(t1).modified());

        REQUIRE(empty_out.data_view().begin_mutation(t2).invalidate());
        CHECK_FALSE(handle.view(t2).valid());

        empty_out.data_view().begin_mutation(t3).mark_empty_delta();
        CHECK(handle.view(t3).valid());
        set_output_reference(ref_out, TimeSeriesReference::empty(), t3);
        CHECK_FALSE(handle.view(t3).valid());
    }
}

TEST_CASE("TimeSeriesReference: interior from-REF construction failure rolls back source and leaf subscriptions",
          "[reference][exception][asan]")
{
    using namespace hgraph;
    auto       &registry   = TypeRegistry::instance();
    const auto *int_meta   = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int     = registry.ts(int_meta);
    const auto *ref_int    = registry.ref(ts_int);
    const auto *ref_list   = registry.tsl(ref_int, 1);
    const auto *value_list = registry.tsl(ts_int, 1);
    const auto [t1, t2]    = sequential_times<2>();

    TSOutput refs{*ref_list};
    // Write a non-peered reference into a peered scalar REF leaf so that
    // InteriorFromRefAlternativeState subscribes to root and leaf, then throws
    // during initial apply.
    const auto bad_ref = TimeSeriesReference::non_peered(ts_int, {TimeSeriesReference::empty()});
    set_list_child_reference(refs, 0, bad_ref, t1);

    REQUIRE_THROWS_AS(static_cast<void>(refs.view(t1).binding_for(*value_list)), std::invalid_argument);
    CHECK(refs.data_view().tracking().observers.empty());
    {
        auto rd = refs.data_view();
        auto rl = rd.as_list();
        CHECK(rl.at(0).tracking().observers.empty());
    }

    // Subsequent mutations and destruction of refs must not touch any freed observer.
    set_list_child_reference(refs, 0, TimeSeriesReference::empty(), t2);
}

TEST_CASE("peered reference over a non-output-role handle hashes without the checked output role",
          "[reference][identity]")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *scalar = registry.ts(registry.register_scalar<std::int32_t>("int32"));
    const auto *list = registry.tsl(scalar, 2);
    const auto data_type = TSDataPlanFactory::instance().data_type_for(scalar);

    // A handle may wrap storage tagged with another role. Its checked
    // output-role accessor throws; identity (same_as) and hash must not
    // depend on it.
    TSOutput owner{scalar}, other_owner{scalar};
    TSData data{data_type}, other_data{data_type};
    REQUIRE(data.type_ref().role() == TypeRole::Data);
    const TSOutputHandle handle{&owner, data.view()};
    const TSOutputHandle same_handle{&owner, data.view()};
    const TSOutputHandle other_handle{&other_owner, other_data.view()};
    REQUIRE(handle.storage_type().role() == TypeRole::Data);
    REQUIRE_THROWS_AS(handle.type_ref(), std::invalid_argument);
    REQUIRE(handle.same_as(same_handle));
    REQUIRE_FALSE(handle.same_as(other_handle));

    const auto first = TimeSeriesReference::peered(handle);
    const auto same = TimeSeriesReference::peered(same_handle);
    const auto other = TimeSeriesReference::peered(other_handle);
    STATIC_REQUIRE(noexcept(first.hash()));
    REQUIRE(first.kind() == TimeSeriesReference::Kind::PEERED);

    // hash() is noexcept, so the checked accessor terminates the process here.
    CHECK(first == same);
    CHECK(first.hash() == same.hash());
    CHECK_FALSE(first == other);

    const auto composite_a = TimeSeriesReference::non_peered(list, {first, other});
    const auto composite_b = TimeSeriesReference::non_peered(list, {same, other});
    CHECK(composite_a == composite_b);
    CHECK(composite_a.hash() == composite_b.hash());
}

namespace
{
    template <int Tag>
    struct FailingMutableTrackingOps
    {
        static inline const hgraph::TSDataOps *wrapped{nullptr};
        static inline std::size_t              failures_remaining{0};

        static hgraph::TSDataTracking *mutable_tracking(const void *context, void *memory)
        {
            if (failures_remaining > 0)
            {
                --failures_remaining;
                throw std::runtime_error("injected subscribe tracking failure");
            }
            return wrapped->mutable_tracking_impl(context, memory);
        }
    };
}  // namespace

// hgraph#2054: RefLinkAlternativeState stores source / reference_sources handles
// only after subscribe() succeeds, unwinds partial subscriptions on error, and
// deduplicates reference-source handles sharing the main source tracking record.
TEST_CASE("RefLinkAlternativeState keeps handles consistent on subscribe failure and deduplicates source",
          "[reference][exception][asan]")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *scalar   = registry.ts(registry.register_scalar<std::int32_t>("int32"));
    const auto *pair     = registry.tsl(scalar, 2);
    const auto *ref_pair = registry.ref(pair);
    const auto *ref_int  = registry.ref(scalar);
    const auto [t1, t2, t3] = sequential_times<3>();

    const auto base_fwd = TSOutput{TSEndpointSchema::peered(scalar)}.type_ref();
    static auto failing_fwd_ops = [&] {
        FailingMutableTrackingOps<0>::wrapped = base_fwd.ops();
        TSDataOps ops = base_fwd.ops_ref();
        ops.mutable_tracking_impl = &FailingMutableTrackingOps<0>::mutable_tracking;
        return ops;
    }();
    const auto failing_fwd_type = TSOutputTypeRef::checked(intern_ts_type(
        *scalar, TypeRole::Output, base_fwd.checked_plan(), failing_fwd_ops, "test.g2054.failing_fwd"));

    SECTION("partial reference-source subscription failure rolls back prior peers")
    {
        FailingMutableTrackingOps<0>::failures_remaining = 0;
        TSOutput value{scalar};
        TSOutput fwd_first{TSEndpointSchema::peered(scalar)};
        std::optional<TSOutput> fwd_failing{std::in_place, failing_fwd_type};
        TSOutput selected{ref_pair};

        set_output_value(value, 10, t1);
        fwd_first.view(t1).bind_forwarding_target(value.view(t1));
        fwd_failing->view(t1).bind_forwarding_target(value.view(t1));

        // Establish a cached RefLinkAlternativeState before triggering failure.
        set_output_reference(selected, TimeSeriesReference::empty(pair), t1);
        const auto projected = selected.view(t1).binding_for(*pair);
        CHECK_FALSE(projected.view(t1).valid());

        // Refreshing with {fwd_first, fwd_failing} subscribes fwd_first then
        // fails while subscribing fwd_failing. fwd_first must roll back so no
        // unregistered handle remains in reference_sources when fwd_failing dies.
        FailingMutableTrackingOps<0>::failures_remaining = 1;
        REQUIRE_THROWS_AS(
            set_output_reference(selected,
                                 TimeSeriesReference::non_peered(
                                     pair, {TimeSeriesReference{fwd_first.view(t2)},
                                            TimeSeriesReference{fwd_failing->view(t2)}}),
                                 t2),
            std::runtime_error);
        FailingMutableTrackingOps<0>::failures_remaining = 0;
        CHECK(fwd_first.data_view().observer_count() == 0);
        CHECK(fwd_failing->data_view().observer_count() == 0);

        fwd_failing.reset();
        set_output_reference(
            selected,
            TimeSeriesReference::non_peered(pair, {TimeSeriesReference{fwd_first.view(t3)}, {}}),
            t3);
        REQUIRE(projected.view(t3).indexed_child_at(0).valid());
        CHECK(projected.view(t3).indexed_child_at(0).value().checked_as<int>() == 10);
        // Peer notifier (1) + TargetLink at projected[0] (1).
        CHECK(fwd_first.data_view().observer_count() == 2);
    }

    SECTION("initial source subscribe failure leaves source observer empty")
    {
        const auto base_ref = TSOutput{TSEndpointSchema::peered(ref_int)}.type_ref();
        static auto failing_ref_ops = [&] {
            FailingMutableTrackingOps<1>::wrapped = base_ref.ops();
            TSDataOps ops = base_ref.ops_ref();
            ops.mutable_tracking_impl = &FailingMutableTrackingOps<1>::mutable_tracking;
            return ops;
        }();
        const auto failing_ref_type = TSOutputTypeRef::checked(intern_ts_type(
            *ref_int, TypeRole::Output, base_ref.checked_plan(), failing_ref_ops, "test.g2054.failing_ref"));

        FailingMutableTrackingOps<1>::failures_remaining = 0;
        std::optional<TSOutput> source{std::in_place, failing_ref_type};
        FailingMutableTrackingOps<1>::failures_remaining = 1;
        REQUIRE_THROWS_AS(static_cast<void>(source->view(t1).binding_for(*scalar)), std::runtime_error);
        FailingMutableTrackingOps<1>::failures_remaining = 0;
        CHECK(source->data_view().observer_count() == 0);
        source.reset();
    }

    SECTION("self-referential forwarding REF deduplicates against the main source record")
    {
        TSOutput inner{ref_int};
        TSOutput other{scalar};
        TSOutput forwarding{TSEndpointSchema::peered(ref_int)};
        set_output_value(other, 42, t2);
        forwarding.view(t1).bind_forwarding_target(inner.view(t1));

        const auto alias_type = TSOutputTypeRef::checked(intern_ts_type(
            *scalar, TypeRole::Output, forwarding.type_ref().checked_plan(), base_fwd.ops_ref(),
            "test.g2054.alias_fwd"));
        const TSOutputHandle alias_handle{
            forwarding.data_view().valid() ? forwarding.view(t1).output() : nullptr,
            TSDataView{alias_type.as_role(), forwarding.data_view().data()}};
        set_output_reference(inner, TimeSeriesReference::peered(alias_handle), t1);

        const auto projected = forwarding.view(t1).binding_for(*registry.signal());
        // Source notifier + TargetLink (for SIGNAL), never a duplicate peer notifier.
        CHECK(forwarding.data_view().observer_count() == 2);

        set_output_reference(inner, TimeSeriesReference{other.view(t2)}, t2);
        CHECK(projected.view(t2).valid());
        CHECK(projected.view(t2).modified());
        CHECK(forwarding.data_view().observer_count() == 1);
    }
}

// hgraph#2055: InteriorFromRefAlternativeState observes forwarding peers named by
// its REF leaves, checks source validity (valid()) rather than cached value
// presence, and owns TimeSeriesReference by value across rebind callbacks.
TEST_CASE("TimeSeriesReference: interior from-REF observes leaf forwarding peers across retarget and expiry",
          "[reference][expiry][asan]")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *scalar   = registry.ts(int_meta);
    const auto *pair     = registry.tsl(scalar, 2);

    SECTION("scalar REF leaf recovers after forwarding peer retargets")
    {
        const auto [t1, t2, t3, t4, t5] = sequential_times<5>();
        TSOutput values{registry.tsd(int_meta, scalar)};
        TSOutput sibling{scalar};
        TSOutput forwarding{TSEndpointSchema::peered(scalar)};
        TSOutput selected{registry.tsl(registry.ref(scalar), 2)};
        const Value k1{1}, k2{2};

        set_dict_value(values, 1, 10, t1);
        set_dict_value(values, 2, 20, t1);
        set_output_value(sibling, 30, t1);
        {
            auto values_t1      = values.view(t1);
            auto values_t1_dict = values_t1.as_dict();
            forwarding.view(t1).bind_forwarding_target(values_t1_dict.at(k1.view()));
        }
        set_list_child_reference(selected, 0, TimeSeriesReference{forwarding.view(t1)}, t1);

        const auto projected = selected.view(t1).binding_for(*pair);
        REQUIRE(projected.view(t1).indexed_child_at(0).valid());
        CHECK(projected.view(t1).indexed_child_at(0).value().checked_as<int>() == 10);

        // Removing key 1 at t2 expires the peer's target at t3 (TS-23); a sibling
        // write at t3 re-applies leaf 0 and unbinds it while keeping the peer observed.
        {
            auto values_data = values.data_view();
            REQUIRE(values_data.as_dict().begin_mutation(t2).erase(k1.view()));
        }
        set_list_child_reference(selected, 1, TimeSeriesReference{sibling.view(t3)}, t3);
        CHECK_FALSE(projected.view(t3).indexed_child_at(0).valid());

        // Retargeting the forwarding peer at t4 without touching `selected` recovers leaf 0.
        {
            auto values_t4      = values.view(t4);
            auto values_t4_dict = values_t4.as_dict();
            forwarding.view(t4).bind_forwarding_target_sampled(values_t4_dict.at(k2.view()));
        }
        const auto recovered = projected.view(t4).indexed_child_at(0);
        REQUIRE(recovered.valid());
        CHECK(recovered.value().checked_as<int>() == 20);

        // Clearing the leaf detaches the peer observer.
        set_list_child_reference(selected, 0, TimeSeriesReference::empty(scalar), t5);
        CHECK(forwarding.data_view().observer_count() == 0);
    }

    SECTION("container REF leaf binds, retargets, and detaches on forwarding peer expiry")
    {
        const auto [t1, t2, t3, t4] = sequential_times<4>();
        const auto *ref_pair = registry.ref(pair);
        const auto *source_schema = registry.tsl(ref_pair, 1);
        const auto *requested_schema = registry.tsl(pair, 1);

        TSOutput list_a{*pair}, list_b{*pair};
        set_indexed_child_value(list_a, 0, 11, t1);
        set_indexed_child_value(list_a, 1, 12, t1);
        set_indexed_child_value(list_b, 0, 21, t1);
        set_indexed_child_value(list_b, 1, 22, t1);

        TSOutput fwd_list{TSEndpointSchema::peered(pair)};
        TSOutput selected{source_schema};
        set_list_child_reference(selected, 0, TimeSeriesReference{fwd_list.view(t1)}, t1);

        const auto projected = selected.view(t1).binding_for(*requested_schema);
        CHECK_FALSE(projected.view(t1).indexed_child_at(0).indexed_child_at(0).valid());

        // Binding the previously unbound forwarding container wakes the interior leaf.
        fwd_list.view(t2).bind_forwarding_target_sampled(list_a.view(t2));
        REQUIRE(projected.view(t2).indexed_child_at(0).indexed_child_at(0).valid());
        CHECK(projected.view(t2).indexed_child_at(0).indexed_child_at(0).value().checked_as<int>() == 11);
        CHECK(projected.view(t2).indexed_child_at(0).indexed_child_at(1).value().checked_as<int>() == 12);

        // Retargeting the forwarding container rebinds the expanded child links.
        fwd_list.view(t3).bind_forwarding_target_sampled(list_b.view(t3));
        CHECK(projected.view(t3).indexed_child_at(0).indexed_child_at(0).value().checked_as<int>() == 21);
        CHECK(projected.view(t3).indexed_child_at(0).indexed_child_at(1).value().checked_as<int>() == 22);

        // Invalidating the forwarding container detaches the expanded child links
        // even though list_b remains alive.
        ExpandedPeerNotifications relayed;
        projected.view(t3).indexed_child_at(0).indexed_child_at(0).data_view().subscribe(&relayed);
        detail::invalidate_owned_ts_data_tree(fwd_list.data_view().borrowed_ref());
        CHECK(fwd_list.data_view().tracking().observers.empty());

        set_indexed_child_value(list_b, 0, 99, t4);
        CHECK(relayed.count == 0);
        CHECK_FALSE(projected.view(t4).indexed_child_at(0).indexed_child_at(0).valid());
        CHECK_FALSE(projected.view(t4).indexed_child_at(0).indexed_child_at(1).valid());
        projected.view(t4).indexed_child_at(0).indexed_child_at(0).data_view().unsubscribe(&relayed);
    }

    SECTION("forwarding REF leaf checks source validity rather than cached value presence")
    {
        const auto [t1, t2, t3] = sequential_times<3>();
        const auto *ref_int = registry.ref(scalar);
        const auto *ref_list = registry.tsl(ref_int, 2);
        const auto endpoint = TSEndpointSchema::non_peered(
            ref_list, {TSEndpointSchema::peered(ref_int), TSEndpointSchema::peered(ref_int)});

        TSOutput x{scalar}, y{scalar};
        set_output_value(x, 10, t1);
        set_output_value(y, 20, t1);

        TSOutput ref_dict{registry.tsd(int_meta, ref_int)};
        TSOutput y_ref{ref_int};
        const Value k1{1};
        {
            Value xr{TimeSeriesReference{x.view(t1)}};
            auto  ref_dict_data = ref_dict.data_view();
            REQUIRE(ref_dict_data.as_dict().begin_mutation(t1).at(k1.view()).begin_mutation(t1).copy_value_from(
                xr.view()));
        }
        set_output_reference(y_ref, TimeSeriesReference{y.view(t1)}, t1);

        TSOutput container{endpoint};
        {
            auto ref_dict_t1      = ref_dict.view(t1);
            auto ref_dict_t1_dict = ref_dict_t1.as_dict();
            fixed_output_child(container, false, 0, t1).bind_forwarding_target(ref_dict_t1_dict.at(k1.view()));
        }
        fixed_output_child(container, false, 1, t1).bind_forwarding_target(y_ref.view(t1));

        const auto projected = container.view(t1).binding_for(*pair);
        REQUIRE(projected.view(t1).indexed_child_at(0).valid());
        CHECK(projected.view(t1).indexed_child_at(0).value().checked_as<int>() == 10);

        // Removing key 1 at t2 leaves the retained dict slot's cached value intact
        // while its forwarding view becomes !valid() at t3 (TS-23).
        {
            auto ref_dict_data = ref_dict.data_view();
            REQUIRE(ref_dict_data.as_dict().begin_mutation(t2).erase(k1.view()));
        }
        set_output_reference(y_ref, TimeSeriesReference::empty(scalar), t3);
        CHECK_FALSE(projected.view(t3).indexed_child_at(0).valid());
    }

    SECTION("interior REF leaf owns NON_PEERED reference across synchronous rebind callbacks")
    {
        const auto [t1, t2] = sequential_times<2>();
        const auto *ref_pair = registry.ref(pair);
        const auto *source_schema = registry.tsl(ref_pair, 1);
        const auto *requested_schema = registry.tsl(pair, 1);

        TSOutput a{scalar}, b{scalar}, c{scalar}, d{scalar};
        set_output_value(a, 1, t1);
        set_output_value(b, 2, t1);
        set_output_value(c, 3, t2);
        set_output_value(d, 4, t2);

        TSOutput selected{source_schema};
        set_list_child_reference(
            selected, 0,
            TimeSeriesReference::non_peered(pair, {TimeSeriesReference{a.view(t1)}, TimeSeriesReference{b.view(t1)}}),
            t1);
        const auto projected = selected.view(t1).binding_for(*requested_schema);

        struct OverwriteLeaf final : Notifiable
        {
            OverwriteLeaf(TSOutput &selected, const TSValueTypeMetaData *pair_schema, DateTime t)
                : selected{selected}, pair_schema{pair_schema}, time{t}
            {
            }
            void notify(DateTime) override
            {
                if (armed)
                {
                    armed = false;
                    // Same-cycle overwrite returns false for first-for-time while
                    // replacing the stored Value and destroying the old items vector.
                    Value stored{TimeSeriesReference::empty(pair_schema)};
                    auto  data = selected.data_view();
                    auto  list = data.as_list();
                    static_cast<void>(list.at(0).begin_mutation(time).copy_value_from(stored.view()));
                }
            }
            TSOutput                  &selected;
            const TSValueTypeMetaData *pair_schema;
            DateTime                   time;
            bool                       armed{true};
        } overwrite{selected, pair, t2};

        auto child0 = projected.view(t1).indexed_child_at(0).indexed_child_at(0);
        child0.data_view().subscribe(&overwrite);
        set_list_child_reference(
            selected, 0,
            TimeSeriesReference::non_peered(pair, {TimeSeriesReference{c.view(t2)}, TimeSeriesReference{d.view(t2)}}),
            t2);
        child0.data_view().unsubscribe(&overwrite);
        CHECK_FALSE(overwrite.armed);
    }
}

namespace
{
    // hgraph#2357: a forwarding output type that counts writes to its record's
    // observers (each subscribe and unsubscribe asks for the mutable record).
    struct CountingForwarding
    {
        static inline const hgraph::TSDataOps *wrapped{nullptr};
        static inline std::size_t              calls{0};

        static hgraph::TSDataTracking *mutable_tracking(const void *context, void *memory)
        {
            ++calls;
            return wrapped->mutable_tracking_impl(context, memory);
        }
        static hgraph::TSOutputTypeRef type(const hgraph::TSValueTypeMetaData *schema)
        {
            using namespace hgraph;
            const auto  base = TSOutput{TSEndpointSchema::peered(schema)}.type_ref();
            static auto ops  = [&] {
                wrapped       = base.ops();
                TSDataOps ops = base.ops_ref();
                ops.mutable_tracking_impl = &mutable_tracking;
                return ops;
            }();
            return TSOutputTypeRef::checked(intern_ts_type(
                *schema, TypeRole::Output, base.checked_plan(), ops, "test.g2357.counting_fwd"));
        }
    };
}  // namespace

// A reference over n forwarding outputs re-applied and resubscribed all n of
// them whenever one ticked, so n ticks cost n^2 or more.
TEST_CASE("A forwarding output's tick leaves the other outputs its reference names alone", "[reference]")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *scalar   = registry.ts(registry.register_scalar<std::int32_t>("int32"));
    const auto *triple   = registry.tsl(scalar, 3);
    const bool  interior = GENERATE(false, true);
    CAPTURE(interior);
    const auto *source_schema    = interior ? registry.tsl(registry.ref(triple), 1) : registry.ref(triple);
    const auto *requested_schema = interior ? registry.tsl(triple, 1) : triple;
    const auto [t1, t2, t3, t4]  = sequential_times<4>();

    TSOutput first{scalar}, second{scalar}, other{scalar};
    TSOutput moving{TSEndpointSchema::peered(scalar)};
    std::optional<TSOutput> sibling{std::in_place, CountingForwarding::type(scalar)};
    set_output_value(first, 1, t1);
    set_output_value(second, 2, t1);
    set_output_value(other, 3, t1);
    moving.view(t1).bind_forwarding_target(first.view(t1));
    sibling->view(t1).bind_forwarding_target(other.view(t1));

    TSOutput selected{source_schema};
    // The sibling is named at two positions.
    const auto reference = TimeSeriesReference::non_peered(
        triple, {TimeSeriesReference{moving.view(t1)}, TimeSeriesReference{sibling->view(t1)},
                 TimeSeriesReference{sibling->view(t1)}});
    if (interior) { set_list_child_reference(selected, 0, reference, t1); }
    else { set_output_reference(selected, reference, t1); }
    const auto handle    = selected.view(t1).binding_for(*requested_schema);
    const auto projected = [&](std::size_t index, DateTime time) {
        auto view = handle.view(time);
        if (interior) { view = view.indexed_child_at(0); }
        return view.indexed_child_at(index);
    };
    REQUIRE(projected(0, t1).value().checked_as<int>() == 1);
    REQUIRE(projected(2, t1).value().checked_as<int>() == 3);

    CountingForwarding::calls = 0;
    set_output_value(first, 10, t2);
    CHECK(CountingForwarding::calls == 0);
    CHECK(projected(0, t2).value().checked_as<int>() == 10);
    CHECK(projected(0, t2).modified());
    CHECK_FALSE(projected(1, t2).modified());

    // A move is followed, still without touching the sibling.
    moving.view(t3).bind_forwarding_target_sampled(second.view(t3));
    CHECK(CountingForwarding::calls == 0);
    CHECK(projected(0, t3).value().checked_as<int>() == 2);
    CHECK(projected(0, t3).modified());

    // Both of the sibling's positions end with it; the other output stays.
    sibling.reset();
    set_output_value(other, 30, t4);
    set_output_value(second, 20, t4);
    CHECK_FALSE(projected(1, t4).valid());
    CHECK_FALSE(projected(2, t4).valid());
    CHECK(projected(0, t4).value().checked_as<int>() == 20);
}

// Guardrail (iv): the per-element figure must stay flat as n doubles.
TEST_CASE("A reference over n forwarding outputs scales linearly", "[.][reference-peer-scaling]")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *scalar   = registry.ts(registry.register_scalar<std::int32_t>("int32"));
    for (const std::size_t size : {64, 128, 256, 512})
    {
        const auto *list = registry.tsl(scalar, size);
        std::vector<std::unique_ptr<TSOutput>> producers, forwarding;
        std::vector<TimeSeriesReference>       items;
        auto now = MIN_ST;
        for (std::size_t index = 0; index < size; ++index)
        {
            producers.push_back(std::make_unique<TSOutput>(scalar));
            set_output_value(*producers.back(), 0, now);
            forwarding.push_back(std::make_unique<TSOutput>(TSEndpointSchema::peered(scalar)));
            forwarding.back()->view(now).bind_forwarding_target(producers.back()->view(now));
            items.emplace_back(forwarding.back()->view(now));
        }
        TSOutput selected{registry.ref(list)};
        set_output_reference(selected, TimeSeriesReference::non_peered(list, items), now);
        const auto handle = selected.view(now).binding_for(*list);
        const auto time_ticks = [&](std::size_t count) {
            const auto start = std::chrono::steady_clock::now();
            for (int cycle = 1; cycle <= 3; ++cycle)
            {
                now += MIN_TD;
                for (std::size_t index = 0; index < count; ++index) { set_output_value(*producers[index], cycle, now); }
            }
            return std::chrono::duration<double, std::micro>(std::chrono::steady_clock::now() - start).count() / 3.0;
        };
        const auto one = time_ticks(1);
        const auto all = time_ticks(size);
        std::cout << "reference_peers n=" << size << " one_tick_us=" << one
                  << " all_tick_us_per_element=" << all / static_cast<double>(size) << '\n';
        REQUIRE(handle.view(now).indexed_child_at(size - 1).value().checked_as<int>() == 3);
    }
}
