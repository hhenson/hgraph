#include <hgraph/types/metadata/ts_data_plan_factory_detail.h>

#include <hgraph/types/time_series/ts_data/impl/current_state_ops.h>
#include <hgraph/types/time_series/ts_data/impl/checkpoint.h>
#include <hgraph/types/utils/intern_table.h>
#include <hgraph/types/value/value.h>

#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/python_ops.h>
#include <hgraph/types/time_series_reference.h>

#include "detail/ts_data_seams.h"

#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <type_traits>

namespace hgraph::ts_data_plan_factory_detail
{
    struct AtomicTSDataOpsEntry
    {
        TSDataLayout layout{};
        TSDataOps    ops{};
        ValueStorageVariant storage{ValueStorageVariant::Native};
        std::size_t python_value_offset{ValueStorageSelection::no_offset};

        AtomicTSDataOpsEntry(TSTypeKind kind, const ValueTypeRef &value_binding,
                             const ValueTypeRef &delta_binding,
                             std::size_t value_offset, std::size_t tracking_offset,
                             ValueStorageVariant value_storage,
                             std::size_t python_offset)
            : storage(value_storage),
              python_value_offset(python_offset)
        {
            layout = TSDataLayout{
                .value_binding            = value_binding,
                .delta_binding            = delta_binding,
                .canonical_delta_binding  = value_owning_type(delta_binding),
                .value_offset             = value_offset,
                .tracking_offset          = tracking_offset,
            };

            ops = TSDataOps{
                .context                   = &layout,
                .kind                      = kind,
                .allows_mutation           = true,
                .direct_native_value       = value_storage == ValueStorageVariant::Native,
                .current_state_ops         = &ts_current_state_detail::current_state_ops_for(kind),
                .checkpoint_ops = value_storage == ValueStorageVariant::PythonOnly
                    ? &ts_checkpoint_detail::unsupported_checkpoint_ops()
                    : kind == TSTypeKind::REF ? &ts_checkpoint_detail::reference_checkpoint_ops()
                                            : &ts_checkpoint_detail::atomic_checkpoint_ops(),
                .layout_impl               = &atomic_layout,
                .tracking_impl             = &atomic_tracking,
                .mutable_tracking_impl     = &atomic_mutable_tracking,
                .has_current_value_impl    = &atomic_has_current_value,
                .all_valid_impl            = &atomic_has_current_value,
                .dynamic_storage_metrics_impl = &atomic_dynamic_storage_metrics,
                .current_delta_view_impl   = kind == TSTypeKind::SIGNAL ? &current_signal : &current_atomic,
                .value_memory_impl         = &atomic_value_memory,
                .mutable_value_memory_impl = &atomic_mutable_value_memory,
                .delta_memory_impl         = &atomic_delta_memory,
                .mutable_delta_memory_impl = &atomic_mutable_delta_memory,
                .copy_value_from_impl =
                    kind == TSTypeKind::REF
                        ? (value_storage == ValueStorageVariant::NativeWithPythonCache
                               ? &atomic_copy_value_from<true, true> : &atomic_copy_value_from<false, true>)
                        : value_storage ==
                            ValueStorageVariant::NativeWithPythonCache
                        ? &atomic_copy_value_from<true>
                        : &atomic_copy_value_from<false>,
                .move_value_from_impl =
                    kind == TSTypeKind::REF
                        ? (value_storage == ValueStorageVariant::NativeWithPythonCache
                               ? &atomic_move_value_from<true, true> : &atomic_move_value_from<false, true>)
                        : value_storage ==
                            ValueStorageVariant::NativeWithPythonCache
                        ? &atomic_move_value_from<true>
                        : &atomic_move_value_from<false>,
                // REF data is whole-value like TS: the delta IS the carried
                // reference value (the opaque-reference ruling - map_ over
                // REF-returning functions forwards elements through these).
                .empty_delta_impl          = &ts_data_detail::empty_delta_atomic,
                .capture_delta_impl        = kind == TSTypeKind::SIGNAL ? &ts_data_detail::capture_delta_signal
                                                                        : &ts_data_detail::capture_delta_ts,
                .delta_has_effect_impl     = &ts_data_detail::delta_has_effect_atomic,
                .apply_delta_impl          = &ts_data_detail::apply_delta_atomic,
                // Python conversion resolves through the registered provider
                // (RFC 0035); the storage variant selects the entry here, once.
                .python_family = kind == TSTypeKind::REF ? PythonTSDataFamily::ref : PythonTSDataFamily::atomic,
                .from_python_impl =
                    value_storage == ValueStorageVariant::PythonOnly ? &python_ops_detail::forwarder<&PythonOps::TSData::atomic_python_only_from_python>::call
                    : value_storage == ValueStorageVariant::NativeWithPythonCache
                        ? &python_ops_detail::forwarder<&PythonOps::TSData::atomic_cached_from_python>::call
                        : &python_ops_detail::forwarder<&PythonOps::TSData::atomic_native_from_python>::call,
                .to_python_impl =
                    value_storage == ValueStorageVariant::PythonOnly ? &python_ops_detail::forwarder<&PythonOps::TSData::atomic_python_only_to_python>::call
                    : value_storage == ValueStorageVariant::NativeWithPythonCache
                        ? &python_ops_detail::forwarder<&PythonOps::TSData::atomic_cached_to_python>::call
                        : &python_ops_detail::forwarder<&PythonOps::TSData::atomic_native_to_python>::call,
                .delta_to_python_impl =
                    value_storage == ValueStorageVariant::PythonOnly ? &python_ops_detail::forwarder<&PythonOps::TSData::atomic_python_only_delta_to_python>::call
                    : value_storage == ValueStorageVariant::NativeWithPythonCache
                        ? &python_ops_detail::forwarder<&PythonOps::TSData::atomic_cached_delta_to_python>::call
                        : &python_ops_detail::forwarder<&PythonOps::TSData::atomic_native_delta_to_python>::call,
                // RFC 0050: only native storage holds a value whose value
                // and delta forms differ, an Optional. The other variants
                // keep the Python object, which is one form for both.
                .value_as_delta_to_python_impl =
                    value_storage == ValueStorageVariant::Native
                        ? &python_ops_detail::forwarder<&PythonOps::TSData::atomic_native_value_as_delta_to_python>::call
                        : nullptr,
            };
        }

        AtomicTSDataOpsEntry(const AtomicTSDataOpsEntry &other) : layout(other.layout), ops(other.ops)
        {
            storage = other.storage;
            python_value_offset = other.python_value_offset;
            ops.context = &layout;
        }

        AtomicTSDataOpsEntry(AtomicTSDataOpsEntry &&other) noexcept : layout(other.layout), ops(other.ops)
        {
            storage = other.storage;
            python_value_offset = other.python_value_offset;
            ops.context = &layout;
        }

        [[nodiscard]] static const TSDataLayout *atomic_layout(const void *context) noexcept
        {
            return static_cast<const TSDataLayout *>(context);
        }

        [[nodiscard]] static const AtomicTSDataOpsEntry &entry(
            const void *context) noexcept
        {
            // ``layout`` is the first member of this standard-layout cache
            // entry, so its address is pointer-interconvertible with the
            // enclosing entry. Native operations continue to receive the
            // exact TSDataLayout context used before Python-aware storage.
            return *reinterpret_cast<const AtomicTSDataOpsEntry *>(context);
        }

        [[nodiscard]] static const void *advance(const void *memory, std::size_t offset) noexcept
        {
            return static_cast<const std::byte *>(memory) + offset;
        }

        [[nodiscard]] static void *advance(void *memory, std::size_t offset) noexcept
        {
            return static_cast<std::byte *>(memory) + offset;
        }

        [[nodiscard]] static const TSDataTracking *atomic_tracking(const void *context, const void *memory) noexcept
        {
            const auto *layout = atomic_layout(context);
            return MemoryUtils::cast<TSDataTracking>(advance(memory, layout->tracking_offset));
        }

        [[nodiscard]] static TSDataTracking *atomic_mutable_tracking(const void *context, void *memory) noexcept
        {
            const auto *layout = atomic_layout(context);
            return MemoryUtils::cast<TSDataTracking>(advance(memory, layout->tracking_offset));
        }

        [[nodiscard]] static bool atomic_has_current_value(const void *context, const void *memory) noexcept
        {
            return atomic_tracking(context, memory)->last_modified_time != MIN_DT;
        }

        static ValueView current_atomic(const void *context, const void *memory)
        {
            return {atomic_layout(context)->value_binding, memory ? atomic_value_memory(context, memory) : nullptr};
        }

        static ValueView current_signal(const void *context, const void *memory)
        {
            static constexpr bool tick = true;
            return {atomic_layout(context)->canonical_delta_binding, memory ? &tick : nullptr};
        }

        [[nodiscard]] static const void *atomic_value_memory(const void *context, const void *memory) noexcept
        {
            const auto *layout = atomic_layout(context);
            return advance(memory, layout->value_offset);
        }

        [[nodiscard]] static void *atomic_mutable_value_memory(const void *context, void *memory) noexcept
        {
            const auto *layout = atomic_layout(context);
            return advance(memory, layout->value_offset);
        }

        [[nodiscard]] static const void *atomic_delta_memory(const void *context, const void *memory) noexcept
        {
            return atomic_value_memory(context, memory);
        }

        /** The retained-object holder of a NativeWithPythonCache output, or
            null: offset arithmetic only; the bridge owns the holder's type. */
        [[nodiscard]] static void *retained_holder(const void *context, void *memory) noexcept
        {
            const auto &self = entry(context);
            if (self.python_value_offset == ValueStorageSelection::no_offset) { return nullptr; }
            return advance(memory, self.python_value_offset);
        }

        /** A native write drops the cached Python object (RFC 0035: the
            provider releases the reference; nothing here names Python). */
        static void invalidate_python_value(const void *context, void *memory) noexcept
        {
            const auto &self = entry(context);
            if (self.storage != ValueStorageVariant::NativeWithPythonCache) { return; }
            python_ops_detail::invalidate_retained(retained_holder(context, memory));
        }

        [[nodiscard]] static void *atomic_mutable_delta_memory(const void *context, void *memory) noexcept
        {
            return atomic_mutable_value_memory(context, memory);
        }

        [[nodiscard]] static DynamicStorageMetrics atomic_dynamic_storage_metrics(
            const void *context, const void *memory) noexcept
        {
            const auto *layout = atomic_layout(context);
            return layout->value_binding.ops_ref().dynamic_storage_metrics(
                atomic_value_memory(context, memory));
        }

        /** Same binding, or distinct schema identities over ONE layout
            (variadic tuple vs list: the PLAN is the layout contract; the ops
            may be per-binding variants, e.g. tuple-shaped python read-back). */
        [[nodiscard]] static bool atomic_value_binding_compatible(ValueTypeRef source,
                                                                  ValueTypeRef bound) noexcept
        {
            if (source == bound) { return true; }
            if (source == nullptr || bound == nullptr) { return false; }
            if (bound.ops_ref().accepts_source(bound, source)) { return true; }
            return source.plan() == bound.plan();
        }

        /** REF storage only. True when the release found an expired peer. */
        static bool release_expired_designation_peers(const void *context, void *memory) noexcept
        {
            return static_cast<TimeSeriesReference *>(atomic_mutable_value_memory(context, memory))
                ->release_expired_peers();
        }

        /** REF storage only: the retained designation already is ``source``
            (TS-16). A retained peer that has expired since its publication
            compares as empty, but writing over it is still a change. */
        [[nodiscard]] static bool repeats_designation(const void *context, void *memory, const void *source)
        {
            return !release_expired_designation_peers(context, memory) &&
                   atomic_layout(context)->value_binding.ops_ref().equals(
                       atomic_value_memory(context, memory), source);
        }

        /** The value behind an ``Owned`` source of a plain bound value, or an
            invalid view. The owner is how the source is stored, not its type,
            so a node may write an element of its ``tuple[Owned[B], ...]`` input
            to its ``TS[B]`` output (hgraph#2444). */
        [[nodiscard]] static ValueView owned_source_value(const ValueView &source, ValueTypeRef bound)
        {
            const auto *schema = source.schema();
            if (schema == nullptr || !schema->is_owned() || bound.schema() == nullptr || bound.schema()->is_indirect())
            {
                return ValueView{};
            }
            ValueView value = source.concrete();
            return value.has_value() && value.binding() != source.binding() ? std::move(value) : ValueView{};
        }

        template <bool InvalidatePythonCache, bool SuppressEqualDesignation = false>
        [[nodiscard]] static bool atomic_copy_value_from(
            const void *context, void *memory, const ValueView &source,
            DateTime modified_time)
        {
            if (memory == nullptr)
            {
                throw std::logic_error("TSData atomic copy requires live TSData memory");
            }
            if (!source.has_value())
            {
                throw std::invalid_argument("TSData atomic copy requires a live source value");
            }
            if (modified_time == MIN_DT)
            {
                throw std::invalid_argument("TSData atomic copy requires a concrete evaluation time");
            }

            const auto *layout = atomic_layout(context);
            if (!atomic_value_binding_compatible(source.binding(), layout->value_binding))
            {
                if (const ValueView owned = owned_source_value(source, layout->value_binding); owned.has_value())
                {
                    return atomic_copy_value_from<InvalidatePythonCache, SuppressEqualDesignation>(
                        context, memory, owned, modified_time);
                }
                throw std::invalid_argument(
                    "TSData atomic copy cannot assign source '" +
                    std::string{source.schema() != nullptr ? source.schema()->name() : "<unbound>"} +
                    "' to bound value '" +
                    std::string{layout->value_binding.schema() != nullptr
                                    ? layout->value_binding.schema()->name()
                                    : "<unbound>"} + "'");
            }

            const auto *tracking       = atomic_tracking(context, memory);
            const bool  first_for_time = tracking->last_modified_time != modified_time;

            if constexpr (SuppressEqualDesignation)
            {
                if (tracking->last_modified_time != MIN_DT &&
                    repeats_designation(context, memory, source.data())) { return false; }
            }

            if constexpr (InvalidatePythonCache)
            {
                invalidate_python_value(context, memory);
            }
            layout->value_binding.ops_ref().copy_assign_from(
                layout->value_binding,
                atomic_mutable_value_memory(context, memory),
                source.binding(),
                source.data());
            if constexpr (SuppressEqualDesignation) { release_expired_designation_peers(context, memory); }
            return first_for_time;
        }

        template <bool InvalidatePythonCache, bool SuppressEqualDesignation = false>
        [[nodiscard]] static bool atomic_move_value_from(
            const void *context, void *memory, ValueView source,
            DateTime modified_time)
        {
            if (memory == nullptr)
            {
                throw std::logic_error("TSData atomic move requires live TSData memory");
            }
            if (!source.has_value())
            {
                throw std::invalid_argument("TSData atomic move requires a live source value");
            }
            if (!source.writable_payload())
            {
                throw std::invalid_argument("TSData atomic move requires writable source storage");
            }
            if (modified_time == MIN_DT)
            {
                throw std::invalid_argument("TSData atomic move requires a concrete evaluation time");
            }

            const auto *layout = atomic_layout(context);
            if (!atomic_value_binding_compatible(source.binding(), layout->value_binding))
            {
                if (const ValueView owned = owned_source_value(source, layout->value_binding); owned.has_value())
                {
                    return atomic_copy_value_from<InvalidatePythonCache, SuppressEqualDesignation>(
                        context, memory, owned, modified_time);
                }
                throw std::invalid_argument("TSData atomic move requires the bound value schema and plan");
            }

            const auto *tracking       = atomic_tracking(context, memory);
            const bool  first_for_time = tracking->last_modified_time != modified_time;

            if constexpr (SuppressEqualDesignation)
            {
                if (tracking->last_modified_time != MIN_DT &&
                    repeats_designation(context, memory, source.data())) { return false; }
            }

            if constexpr (InvalidatePythonCache)
            {
                invalidate_python_value(context, memory);
            }
            layout->value_binding.ops_ref().move_assign_from(
                layout->value_binding,
                atomic_mutable_value_memory(context, memory),
                source.binding(),
                const_cast<void *>(source.data()));
            if constexpr (SuppressEqualDesignation) { release_expired_designation_peers(context, memory); }
            return first_for_time;
        }

    };

    static_assert(std::is_standard_layout_v<AtomicTSDataOpsEntry>);
    static_assert(offsetof(AtomicTSDataOpsEntry, layout) == 0);

    struct AtomicTSDataOpsKey
    {
        ValueTypeRef value_binding{nullptr};
        ValueTypeRef delta_binding{nullptr};
        const MemoryUtils::StoragePlan *plan{nullptr};
        TSTypeKind                      kind{TSTypeKind::TS};
        std::size_t                     value_offset{0};
        std::size_t                     tracking_offset{0};
        ValueStorageVariant             storage{ValueStorageVariant::Native};
        std::size_t python_value_offset{ValueStorageSelection::no_offset};

        [[nodiscard]] bool operator==(const AtomicTSDataOpsKey &) const noexcept = default;
    };

    struct AtomicTSDataOpsKeyHash
    {
        [[nodiscard]] std::size_t operator()(const AtomicTSDataOpsKey &key) const noexcept
        {
            std::size_t seed = std::hash<ValueTypeRef>{}(key.value_binding);
            seed ^= std::hash<ValueTypeRef>{}(key.delta_binding) + 0x9e3779b97f4a7c15ULL + (seed << 6U) +
                    (seed >> 2U);
            seed ^= std::hash<const MemoryUtils::StoragePlan *>{}(key.plan) + 0x9e3779b97f4a7c15ULL + (seed << 6U) +
                    (seed >> 2U);
            seed ^= std::hash<std::uint8_t>{}(static_cast<std::uint8_t>(key.kind)) + 0x9e3779b97f4a7c15ULL +
                    (seed << 6U) + (seed >> 2U);
            seed ^= std::hash<std::size_t>{}(key.value_offset) + 0x9e3779b97f4a7c15ULL + (seed << 6U) + (seed >> 2U);
            seed ^= std::hash<std::size_t>{}(key.tracking_offset) + 0x9e3779b97f4a7c15ULL + (seed << 6U) + (seed >> 2U);
            seed ^= std::hash<std::uint8_t>{}(static_cast<std::uint8_t>(key.storage)) +
                    0x9e3779b97f4a7c15ULL + (seed << 6U) + (seed >> 2U);
            seed ^= std::hash<std::size_t>{}(key.python_value_offset) +
                    0x9e3779b97f4a7c15ULL + (seed << 6U) + (seed >> 2U);
            return seed;
        }
    };

    [[nodiscard]] InternTable<AtomicTSDataOpsKey, AtomicTSDataOpsEntry, AtomicTSDataOpsKeyHash> &
    atomic_ts_data_ops_cache() noexcept
    {
        static InternTable<AtomicTSDataOpsKey, AtomicTSDataOpsEntry, AtomicTSDataOpsKeyHash> cache;
        return cache;
    }

    [[nodiscard]] const TSDataOps &atomic_ts_data_ops(TSTypeKind                     kind,
                                                      const ValueTypeRef         &value_binding,
                                                      const ValueTypeRef         &delta_binding,
                                                      const MemoryUtils::StoragePlan &plan, std::size_t value_offset,
                                                      std::size_t tracking_offset,
                                                      ValueStorageVariant storage,
                                                      std::size_t python_value_offset)
    {
        return atomic_ts_data_ops_cache()
            .emplace(AtomicTSDataOpsKey{value_binding, delta_binding, &plan, kind,
                                       value_offset, tracking_offset, storage,
                                       python_value_offset},
                     kind, value_binding, delta_binding, value_offset,
                     tracking_offset, storage, python_value_offset)
            .ops;
    }

    void clear_atomic_ts_data_ops() noexcept
    {
        atomic_ts_data_ops_cache().clear();
    }
} // namespace hgraph::ts_data_plan_factory_detail

// -- RFC 0035 seams: the atomic strategy for ts_data_family_conversions.cpp ----
namespace hgraph::ts_data_seams
{
    using ts_data_plan_factory_detail::AtomicTSDataOpsEntry;

    const TSDataLayout &atomic_layout(const void *context) noexcept
    {
        return *AtomicTSDataOpsEntry::atomic_layout(context);
    }

    const TSDataTracking &atomic_tracking(const void *context, const void *memory) noexcept
    {
        return *AtomicTSDataOpsEntry::atomic_tracking(context, memory);
    }

    const void *atomic_value_memory(const void *context, const void *memory) noexcept
    {
        return AtomicTSDataOpsEntry::atomic_value_memory(context, memory);
    }

    void *atomic_mutable_value_memory(const void *context, void *memory) noexcept
    {
        return AtomicTSDataOpsEntry::atomic_mutable_value_memory(context, memory);
    }

    const void *atomic_delta_memory(const void *context, const void *memory) noexcept
    {
        return AtomicTSDataOpsEntry::atomic_delta_memory(context, memory);
    }

    void *atomic_retained_holder(const void *context, void *memory) noexcept
    {
        return AtomicTSDataOpsEntry::retained_holder(context, memory);
    }
}  // namespace hgraph::ts_data_seams
