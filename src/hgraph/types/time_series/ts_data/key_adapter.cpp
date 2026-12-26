#include <hgraph/types/time_series/ts_data/key_adapter.h>
#include <hgraph/types/time_series/ts_data/map_key_set_projection.h>
#include <hgraph/types/time_series/ts_data/ts_labels.h>

#include <hgraph/types/python_ops.h>

#include "../../metadata/detail/current_delta_projection.h"
#include "../../metadata/detail/realized_value_seams.h"
#include "../../metadata/detail/ts_data_seams.h"
#include "../../utils/slot_insert.h"
#include "collection_materialization.h"
#include "ownership.h"

#include <hgraph/types/time_series/ts_input/target_link.h>

#include <hgraph/types/metadata/ts_data_plan_factory.h>
#include <hgraph/types/metadata/ts_data_plan_factory_detail.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/time_series/ts_data/impl/current_state_ops.h>
#include <hgraph/types/utils/counted_mutex.h>
#include <hgraph/types/value/specialized_views.h>
#include <hgraph/types/value/value_builder.h>
#include <hgraph/util/scope.h>

#include <fmt/format.h>

#include <algorithm>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <unordered_map>
#include <utility>

namespace hgraph
{
    namespace
    {
        [[nodiscard]] std::size_t combine_hash(std::size_t seed, std::size_t value) noexcept
        {
            seed ^= value + 0x9e3779b97f4a7c15ULL + (seed << 6U) + (seed >> 2U);
            return seed;
        }

        [[nodiscard]] bool same_value_representation(const ValueTypeRef &lhs, const ValueTypeRef &rhs) noexcept
        {
            return lhs == rhs ||
                   (lhs && rhs && lhs.schema() == rhs.schema() && lhs.plan() == rhs.plan() && lhs.ops() == rhs.ops() &&
                    lhs.record()->ops_abi_version == rhs.record()->ops_abi_version);
        }

        [[nodiscard]] const ValueTypeMetaData *tss_element_schema(const TSValueTypeMetaData *schema) noexcept
        {
            if (schema == nullptr || schema->kind != TSTypeKind::TSS) { return nullptr; }
            const auto *set_schema = value_schema_without_storage(schema->value_type);
            if (set_schema == nullptr || set_schema->try_value_kind() != ValueTypeKind::Set) { return nullptr; }
            return set_schema->element_type;
        }

    }  // namespace

    bool key_schema_accepted(const ValueTypeMetaData *candidate, const ValueTypeMetaData *declared) noexcept
    {
        const auto *key = value_schema_without_storage(candidate);
        const auto *base = value_schema_without_storage(declared);
        return key != nullptr && base != nullptr && (key == base || TypeRegistry::instance().value_is_a(key, base));
    }

    bool try_convert_key_for_lookup(ConvertedKeyView &out, ValueTypeRef target_binding, const ValueView &key)
    {
        out.view = {};
        out.owned.reset();
        if (!target_binding || !key.has_value()) { return false; }

        if (same_value_representation(key.binding(), target_binding))
        {
            out.view = ValueView{target_binding, key.data()};
            return true;
        }
        if (!key_schema_accepted(key.schema(), target_binding.schema()))
        {
            return false;
        }

        const ValueView concrete = key.concrete();
        if (!concrete.has_value() || concrete.schema() == nullptr)
        {
            return false;
        }

        const bool target_indirect = target_binding.schema()->is_indirect();
        if (concrete.schema()->is_indirect())
        {
            // Unset indirect handle: never invent a plain default key.
            if (!target_indirect) { return false; }
            out.owned.emplace(*target_binding.record());
            out.view = ValueView{target_binding, std::as_const(*out.owned).data()};
            return true;
        }

        if (!target_indirect && same_value_representation(concrete.binding(), target_binding))
        {
            // Populated wrapped -> plain: borrow concrete payload bytes in place.
            out.view = ValueView{target_binding, concrete.data()};
            return true;
        }

        // Value may choose a different owning representation. A lookup
        // against raw storage needs the store's exact binding instead.
        out.owned.emplace(*target_binding.record());
        target_binding.ops_ref().copy_assign_from(
            target_binding, out.owned->data(), concrete.binding(), concrete.data());
        out.view = ValueView{target_binding, std::as_const(*out.owned).data()};
        return true;
    }

    Value materialize_key_as(ValueTypeRef target_binding, const ValueView &key, const char *what)
    {
        if (!target_binding || !key.has_value())
        {
            throw std::invalid_argument(fmt::format("{}: key binding and source key must be live", what));
        }
        if (same_value_representation(key.binding(), target_binding))
        {
            return Value{target_binding, key};
        }
        if (!key_schema_accepted(key.schema(), target_binding.schema()))
        {
            throw std::invalid_argument(fmt::format("{}: incompatible key schemas '{}' and '{}'",
                                                    what,
                                                    key.schema() != nullptr ? key.schema()->name() : "<null>",
                                                    target_binding.schema() != nullptr ? target_binding.schema()->name()
                                                                                       : "<null>"));
        }

        const ValueView concrete = key.concrete();
        if (!concrete.has_value() || concrete.schema() == nullptr)
        {
            throw std::invalid_argument(fmt::format("{}: key has no concrete representation", what));
        }

        const bool target_indirect = target_binding.schema()->is_indirect();
        if (concrete.schema()->is_indirect())
        {
            if (!target_indirect)
            {
                throw std::invalid_argument(
                    fmt::format("{}: cannot materialize unset indirect key '{}' as plain key '{}'",
                                what,
                                key.schema()->name(),
                                target_binding.schema()->name()));
            }
            return Value{target_binding};
        }

        return Value{target_binding, concrete};
    }

    // -- SlotKeyAdapter ----------------------------------------------------------------------

    void SlotKeyAdapter::bind(ValueTypeRef source_key_binding,
                              ValueTypeRef target_key_binding,
                              std::size_t  slot_capacity)
    {
        source_binding_ = source_key_binding;
        target_binding_ = target_key_binding;
        cache_.reset();

        if (!source_binding_ || !target_binding_)
        {
            mode_ = Mode::Identity;
            return;
        }
        if (same_value_representation(source_binding_, target_binding_))
        {
            mode_ = Mode::Identity;
            return;
        }
        if (!key_schemas_storage_equivalent(source_binding_.schema(), target_binding_.schema()))
        {
            throw std::invalid_argument("SlotKeyAdapter requires storage-equivalent key schemas");
        }
        if (source_binding_.schema()->is_indirect() && !target_binding_.schema()->is_indirect())
        {
            mode_ = Mode::BorrowConcrete;
        }
        else
        {
            mode_ = Mode::MaterializeSlot;
            cache_ = std::make_unique<ValueSlotStore>(target_binding_.checked_plan());
            reserve(slot_capacity);
        }
    }

    void SlotKeyAdapter::reset() noexcept
    {
        mode_           = Mode::Identity;
        source_binding_ = {};
        target_binding_ = {};
        cache_.reset();
    }

    void SlotKeyAdapter::reserve(std::size_t capacity)
    {
        if (cache_ && capacity > cache_->slot_capacity()) { cache_->reserve_to(capacity); }
    }

    void SlotKeyAdapter::invalidate_slot(std::size_t slot) noexcept
    {
        if (cache_) { cache_->destroy_at(slot); }
    }

    void SlotKeyAdapter::clear() noexcept
    {
        if (cache_) { cache_->destroy_all(); }
    }

    ValueView SlotKeyAdapter::project_slot(std::size_t slot, const ValueView &source_key) const
    {
        if (mode_ == Mode::Identity) { return ValueView{source_key.binding(), source_key.data()}; }

        if (mode_ == Mode::BorrowConcrete)
        {
            const ValueView concrete = source_key.concrete();
            if (!concrete.has_value() || concrete.schema() == nullptr || concrete.schema()->is_indirect())
            {
                throw std::invalid_argument(fmt::format(
                    "SlotKeyAdapter: cannot project unset indirect key '{}' as plain key '{}'",
                    source_key.schema() != nullptr ? source_key.schema()->name() : "<null>",
                    target_binding_.schema() != nullptr ? target_binding_.schema()->name() : "<null>"));
            }
            if (same_value_representation(concrete.binding(), target_binding_))
            {
                return ValueView{target_binding_, concrete.data()};
            }
        }

        if (!cache_) { cache_ = std::make_unique<ValueSlotStore>(target_binding_.checked_plan()); }
        if (slot >= cache_->slot_capacity()) { cache_->reserve_to(slot + 1); }
        if (!cache_->has_slot(slot))
        {
            const auto concrete = source_key.concrete();
            cache_->construct_at(slot);
            auto rollback = make_scope_exit([&]() noexcept { cache_->destroy_at(slot); });
            // Unset indirect handles already have their default representation.
            if (!concrete.schema()->is_indirect())
            {
                target_binding_.ops_ref().copy_assign_from(
                    target_binding_, cache_->value_memory(slot), concrete.binding(), concrete.data());
            }
            rollback.release();
        }
        return ValueView{target_binding_, std::as_const(*cache_).value_memory(slot)};
    }

    bool SlotKeyAdapter::convert_lookup(ConvertedKeyView &out, const ValueView &lookup_key) const
    {
        return try_convert_key_for_lookup(out, source_binding_, lookup_key);
    }

    bool SlotKeyAdapter::convert_notification(ConvertedKeyView &out, const ValueView &source_key) const
    {
        if (mode_ == Mode::Identity)
        {
            out.owned.reset();
            out.view = ValueView{source_key.binding(), source_key.data()};
            return source_key.has_value();
        }
        return try_convert_key_for_lookup(out, target_binding_, source_key);
    }

    DynamicStorageMetrics SlotKeyAdapter::dynamic_storage_metrics() const noexcept
    {
        if (!cache_) { return {}; }
        auto result = cache_->dynamic_storage_metrics();
        result.live_bytes += sizeof(ValueSlotStore);
        result.reserved_bytes += sizeof(ValueSlotStore);
        for (std::size_t i = 0; i < cache_->slot_capacity(); ++i)
        {
            if (cache_->has_slot(i))
            {
                result += target_binding_.ops_ref().dynamic_storage_metrics(cache_->value_memory(i));
            }
        }
        return result;
    }

    // -- KeyAdaptingTSS & KeyAdaptingTSD contexts --------------------------------------------

    namespace
    {
        enum class AdapterSetSurface
        {
            Live,
            Added,
            Removed,
        };

        enum class AdapterMapSurface
        {
            Live,
            Modified,
        };

        [[nodiscard]] KeyAdaptingTSS &tss_adapter_storage(void *memory)
        {
            if (memory != nullptr) { return *static_cast<KeyAdaptingTSS *>(memory); }
            throw std::logic_error("KeyAdaptingTSS requires live storage");
        }

        [[nodiscard]] const KeyAdaptingTSS &tss_adapter_storage(const void *memory)
        {
            if (memory != nullptr) { return *static_cast<const KeyAdaptingTSS *>(memory); }
            throw std::logic_error("KeyAdaptingTSS requires live storage");
        }

        [[nodiscard]] KeyAdaptingTSD &tsd_adapter_storage(void *memory)
        {
            if (memory != nullptr) { return *static_cast<KeyAdaptingTSD *>(memory); }
            throw std::logic_error("KeyAdaptingTSD requires live storage");
        }

        [[nodiscard]] const KeyAdaptingTSD &tsd_adapter_storage(const void *memory)
        {
            if (memory != nullptr) { return *static_cast<const KeyAdaptingTSD *>(memory); }
            throw std::logic_error("KeyAdaptingTSD requires live storage");
        }

        template <typename Adapter>
        const detail::TSDataOwnershipOps adapter_ownership{
            .lifetime_parent = [](const void *, const void *memory) noexcept -> TSParentLink {
                const auto &adapter = *static_cast<const Adapter *>(memory);
                if (!adapter.source_available()) { return {}; }
                // Visit the source itself. A forwarding source has its own
                // enclosing slots and a producer that can expire independently.
                const auto source = [&] {
                    if constexpr (std::is_same_v<Adapter, KeyAdaptingTSS>) { return adapter.source_set().base(); }
                    else { return adapter.source_dict().base(); }
                }();
                return {source.storage_type(), source.data(), TS_DATA_NO_CHILD_ID};
            },
        };

        // ---- KeyAdaptingTSS context --------------------------------------------------------

        struct TSSKeyAdapterContextKey
        {
            const TSValueTypeMetaData *schema{nullptr};
            ValueTypeRef               key_binding{};
            TypeRole                   role{TypeRole::Invalid};

            [[nodiscard]] bool operator==(const TSSKeyAdapterContextKey &) const noexcept = default;
        };

        struct TSSKeyAdapterContextKeyHash
        {
            [[nodiscard]] std::size_t operator()(const TSSKeyAdapterContextKey &key) const noexcept
            {
                std::size_t seed = std::hash<const void *>{}(key.schema);
                seed             = combine_hash(seed, std::hash<ValueTypeRef>{}(key.key_binding));
                seed             = combine_hash(seed, static_cast<std::size_t>(key.role));
                return seed;
            }
        };

        struct TSSKeyAdapterContext
        {
            const TSValueTypeMetaData      *schema{nullptr};
            const MemoryUtils::StoragePlan *plan{nullptr};
            ts_data_detail::CurrentDeltaProjection current_delta{};
            TSSDataLayout                   layout{};
            TSSDataOps                      set_ops{};
            SetValueOps                     live_set_ops{};
            SetValueOps                     added_set_ops{};
            SetValueOps                     removed_set_ops{};
            IndexedValueOps                 delta_bundle_ops{};
            ValueTypeRef                    added_set_binding{};
            ValueTypeRef                    removed_set_binding{};
            ValueTypeRef                    live_key_owning_binding{};
            ValueTypeRef                    live_set_owning_binding{};
            TypeRole                        role{TypeRole::Invalid};

            TSSKeyAdapterContext(const TSValueTypeMetaData &schema_, ValueTypeRef key_binding_, TypeRole role_)
                : schema(&schema_), plan(&MemoryUtils::plan_for<KeyAdaptingTSS>()), role(role_)
            {
                const auto *elem_schema = tss_element_schema(schema);
                if (elem_schema == nullptr)
                {
                    throw std::logic_error("KeyAdaptingTSS context requires a TSS schema");
                }
                if (!key_binding_ || key_binding_.schema() != elem_schema)
                {
                    throw std::logic_error("KeyAdaptingTSS key binding does not match TSS element schema");
                }
                if (schema->value_schema == nullptr || schema->delta_value_schema == nullptr ||
                    schema->delta_value_schema->value_kind() != ValueTypeKind::Bundle ||
                    schema->delta_value_schema->field_count != 2)
                {
                    throw std::logic_error("KeyAdaptingTSS schemas are not populated");
                }

                layout.key_binding             = key_binding_;
                layout.tracking_offset         = 0;
                layout.canonical_delta_binding = ts_data_detail::canonical_delta_binding_for(*schema);
                live_key_owning_binding        = value_owning_type(key_binding_);
                live_set_owning_binding        = compact_set_type(live_key_owning_binding);

                live_set_ops    = make_set_value_ops<AdapterSetSurface::Live>();
                added_set_ops   = make_set_value_ops<AdapterSetSurface::Added>();
                removed_set_ops = make_set_value_ops<AdapterSetSurface::Removed>();

                delta_bundle_ops = IndexedValueOps{
                    {ValueOpsKind::Indexed, this, false, &delta_hash, &delta_equals, &delta_compare, &delta_to_string,
                     &python_ops_detail::forwarder<&PythonOps::TSData::key_adapter_set_delta_bundle_to_python>::call},
                    &delta_size,
                    &delta_element_at,
                    &delta_element_binding,
                    &delta_range,
                    nullptr,
                };
                delta_bundle_ops.owning_type_impl         = &canonical_delta_value_binding;
                delta_bundle_ops.copy_construct_view_impl = &delta_copy_construct_view;
                delta_bundle_ops.copy_assign_view_impl    = &delta_copy_assign_view;

                layout.value_binding = intern_value_type(*schema->value_schema, *plan, live_set_ops);
                added_set_binding =
                    intern_value_type(*schema->delta_value_schema->fields[0].type, *plan, added_set_ops);
                removed_set_binding =
                    intern_value_type(*schema->delta_value_schema->fields[1].type, *plan, removed_set_ops);
                layout.delta_binding = intern_value_type(*schema->delta_value_schema, *plan, delta_bundle_ops);

                set_ops = TSSDataOps{};
                TSDataOps &base = set_ops;
                base = TSDataOps{
                    .context                      = this,
                    .kind                         = TSTypeKind::TSS,
                    .allows_mutation              = false,
                    .ownership_ops                = &adapter_ownership<KeyAdaptingTSS>,
                    .current_state_ops            = &ts_current_state_detail::current_state_ops_for(*schema),
                    .layout_impl                  = &ts_layout,
                    .tracking_impl                = &tracking,
                    .mutable_tracking_impl        = &mutable_tracking,
                    .has_current_value_impl       = &has_current_value,
                    .all_valid_impl               = &has_current_value,
                    .dynamic_storage_metrics_impl = &dynamic_storage_metrics,
                    .current_delta_view_impl      = [](const void *c, const void *m) { return ctx(c)->current_delta.view(m); },
                    .value_memory_impl            = &identity_const_memory,
                    .mutable_value_memory_impl    = &identity_mutable_memory,
                    .delta_memory_impl            = &identity_const_memory,
                    .mutable_delta_memory_impl    = &identity_mutable_memory,
                    .empty_delta_impl             = &ts_data_detail::empty_delta_tss,
                    .capture_delta_impl           = &ts_data_detail::capture_delta_tss,
                    .delta_has_effect_impl        = &ts_data_detail::delta_has_effect_tss,
                    .apply_delta_impl             = &ts_data_detail::apply_delta_tss,
                    .to_python_impl =
                        &python_ops_detail::forwarder<&PythonOps::TSData::key_adapter_set_to_python>::call,
                    .delta_to_python_impl =
                        &python_ops_detail::forwarder<&PythonOps::TSData::key_adapter_set_delta_to_python>::call,
                    .value_as_delta_to_python_impl =
                        &python_ops_detail::forwarder<&PythonOps::TSData::key_adapter_set_value_as_delta_to_python>::call,
                    .moved_delta_to_python_impl =
                        &python_ops_detail::forwarder<&PythonOps::TSData::moved_set_delta_to_python>::call,
                };
                set_ops.size_impl                      = &size;
                set_ops.slot_capacity_impl             = &slot_capacity;
                set_ops.slot_occupied_impl             = &slot_occupied;
                set_ops.slot_live_impl                 = &slot_live;
                set_ops.slot_added_impl                = &slot_added;
                set_ops.slot_removed_impl              = &slot_removed;
                set_ops.next_added_slot_impl           = &next_added_slot;
                set_ops.next_removed_slot_impl         = &next_removed_slot;
                set_ops.key_at_slot_impl               = &key_at_slot;
                set_ops.contains_impl                  = &contains;
                set_ops.find_slot_impl                 = &find_slot;
                set_ops.find_stored_slot_impl          = &find_stored_slot;
                set_ops.make_values_range_impl         = &set_range<AdapterSetSurface::Live>;
                set_ops.make_added_values_range_impl   = &set_range<AdapterSetSurface::Added>;
                set_ops.make_removed_values_range_impl = &set_range<AdapterSetSurface::Removed>;
                set_ops.subscribe_slot_observer_impl   = &subscribe_slot_observer;
                set_ops.unsubscribe_slot_observer_impl = &unsubscribe_slot_observer;
                current_delta.bind_set(intern_ts_type(*schema, role, *plan, set_ops,
                    role == TypeRole::Data ? "ts.tss.key_adapter.data" : "ts.tss.key_adapter.output"));
            }

            [[nodiscard]] static const TSSKeyAdapterContext *ctx(const void *context) noexcept
            {
                return static_cast<const TSSKeyAdapterContext *>(context);
            }

            [[nodiscard]] static const TSDataLayout *ts_layout(const void *context) noexcept
            {
                return &ctx(context)->layout;
            }

            [[nodiscard]] static const TSDataTracking *tracking(const void *, const void *memory) noexcept
            {
                return &tss_adapter_storage(memory).tracking();
            }

            [[nodiscard]] static TSDataTracking *mutable_tracking(const void *, void *memory) noexcept
            {
                return &tss_adapter_storage(memory).tracking();
            }

            [[nodiscard]] static bool has_current_value(const void *, const void *memory) noexcept
            {
                if (memory == nullptr) { return false; }
                const auto &adapter = tss_adapter_storage(memory);
                return adapter.source_available() && adapter.source_set().base().has_current_value();
            }

            [[nodiscard]] static DynamicStorageMetrics dynamic_storage_metrics(const void *,
                                                                               const void *memory) noexcept
            {
                return memory != nullptr ? tss_adapter_storage(memory).dynamic_storage_metrics()
                                         : DynamicStorageMetrics{};
            }

            [[nodiscard]] static const void *identity_const_memory(const void *, const void *memory) noexcept
            {
                return memory;
            }

            [[nodiscard]] static void *identity_mutable_memory(const void *, void *memory) noexcept
            {
                return memory;
            }

            [[nodiscard]] static std::size_t size(const void *, const void *memory) noexcept
            {
                return fallback_on_exception<std::size_t>(0, [&] {
                    const auto &adapter = tss_adapter_storage(memory);
                    return adapter.source_available() ? adapter.source_set().size() : 0;
                });
            }

            [[nodiscard]] static std::size_t slot_capacity(const void *, const void *memory) noexcept
            {
                return fallback_on_exception<std::size_t>(0, [&] {
                    const auto &adapter = tss_adapter_storage(memory);
                    return adapter.source_available() ? adapter.source_set().slot_capacity() : 0;
                });
            }

            [[nodiscard]] static bool slot_occupied(const void *, const void *memory, std::size_t slot)
            {
                const auto &adapter = tss_adapter_storage(memory);
                return adapter.source_available() && adapter.source_set().slot_occupied(slot);
            }

            [[nodiscard]] static bool slot_live(const void *, const void *memory, std::size_t slot)
            {
                const auto &adapter = tss_adapter_storage(memory);
                return adapter.source_available() && adapter.source_set().slot_live(slot);
            }

            [[nodiscard]] static bool slot_added(const void *, const void *memory, std::size_t slot)
            {
                const auto &adapter = tss_adapter_storage(memory);
                return adapter.source_available() && adapter.source_set().slot_added(slot);
            }

            [[nodiscard]] static bool slot_removed(const void *, const void *memory, std::size_t slot)
            {
                const auto &adapter = tss_adapter_storage(memory);
                return adapter.source_available() && adapter.source_set().slot_removed(slot);
            }

            [[nodiscard]] static std::size_t next_added_slot(const void *, const void *memory, std::size_t previous)
            {
                const auto &adapter = tss_adapter_storage(memory);
                return adapter.source_available() ? adapter.source_set().next_added_slot(previous)
                                                  : TS_DATA_NO_CHILD_ID;
            }

            [[nodiscard]] static std::size_t next_removed_slot(const void *, const void *memory, std::size_t previous)
            {
                const auto &adapter = tss_adapter_storage(memory);
                return adapter.source_available() ? adapter.source_set().next_removed_slot(previous)
                                                  : TS_DATA_NO_CHILD_ID;
            }

            [[nodiscard]] static ValueView key_at_slot(const void *, const void *memory, std::size_t slot)
            {
                const auto &adapter = tss_adapter_storage(memory);
                if (!adapter.source_available())
                {
                    throw std::logic_error("KeyAdaptingTSS source is unavailable");
                }
                return adapter.key_adapter().project_slot(slot, adapter.source_set().at_slot(slot));
            }

            [[nodiscard]] static bool contains(const void *, const void *memory, const ValueView &key)
            {
                const auto &adapter = tss_adapter_storage(memory);
                if (!adapter.source_available()) { return false; }
                ConvertedKeyView converted;
                if (!adapter.key_adapter().convert_lookup(converted, key)) { return false; }
                return adapter.source_set().contains(converted.view);
            }

            [[nodiscard]] static std::size_t find_slot(const void *, const void *memory, const ValueView &key)
            {
                const auto &adapter = tss_adapter_storage(memory);
                if (!adapter.source_available()) { return TS_DATA_NO_CHILD_ID; }
                ConvertedKeyView converted;
                if (!adapter.key_adapter().convert_lookup(converted, key)) { return TS_DATA_NO_CHILD_ID; }
                return adapter.source_set().find_slot(converted.view);
            }

            [[nodiscard]] static std::size_t find_stored_slot(const void *, const void *memory, const ValueView &key)
            {
                const auto &adapter = tss_adapter_storage(memory);
                if (!adapter.source_available()) { return TS_DATA_NO_CHILD_ID; }
                ConvertedKeyView converted;
                if (!adapter.key_adapter().convert_lookup(converted, key)) { return TS_DATA_NO_CHILD_ID; }
                return adapter.source_set().find_stored_slot(converted.view);
            }

            static void subscribe_slot_observer(const void *, void *memory, SlotObserver *observer)
            {
                tss_adapter_storage(memory).subscribe_slot_observer(observer);
            }

            static void unsubscribe_slot_observer(const void *, void *memory, SlotObserver *observer)
            {
                tss_adapter_storage(memory).unsubscribe_slot_observer(observer);
            }

            template <AdapterSetSurface Surface>
            [[nodiscard]] static bool slot_in_surface(const void *, const void *memory, std::size_t slot)
            {
                if constexpr (Surface == AdapterSetSurface::Live) { return slot_live(nullptr, memory, slot); }
                else if constexpr (Surface == AdapterSetSurface::Added) { return slot_added(nullptr, memory, slot); }
                else { return slot_removed(nullptr, memory, slot); }
            }

            template <AdapterSetSurface Surface>
            [[nodiscard]] static std::size_t set_seek(const void *, const void *memory, std::size_t first)
            {
                const auto previous = first == 0 ? TS_DATA_NO_CHILD_ID : first - 1;
                if constexpr (Surface == AdapterSetSurface::Added) { return next_added_slot(nullptr, memory, previous); }
                else if constexpr (Surface == AdapterSetSurface::Removed)
                {
                    return next_removed_slot(nullptr, memory, previous);
                }
                else { return first; }
            }

            template <AdapterSetSurface Surface>
            [[nodiscard]] static Range<ValueView> set_range(const void *context, const void *memory)
            {
                return Range<ValueView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = slot_capacity(context, memory),
                    .predicate = &slot_in_surface<Surface>,
                    .projector = &key_at_slot,
                    .seek      = &set_seek<Surface>,
                };
            }

            template <AdapterSetSurface Surface>
            [[nodiscard]] static std::size_t set_size(const void *context, const void *memory) noexcept
            {
                return fallback_on_exception<std::size_t>(0, [&] {
                    if constexpr (Surface == AdapterSetSurface::Live) { return size(context, memory); }
                    else
                    {
                        std::size_t count = 0;
                        for (auto slot = set_seek<Surface>(context, memory, 0); slot < slot_capacity(context, memory);
                             slot      = set_seek<Surface>(context, memory, slot + 1))
                        {
                            ++count;
                        }
                        return count;
                    }
                });
            }

            template <AdapterSetSurface Surface>
            [[nodiscard]] static const void *set_element_at(const void *context, const void *memory, std::size_t index)
            {
                std::size_t seen = 0;
                for (std::size_t slot = 0; slot < slot_capacity(context, memory); ++slot)
                {
                    if (!slot_in_surface<Surface>(context, memory, slot)) { continue; }
                    if (seen++ == index) { return key_at_slot(context, memory, slot).data(); }
                }
                throw std::out_of_range("KeyAdaptingTSS set element index out of range");
            }

            [[nodiscard]] static ValueTypeRef set_element_binding(const void *context, const void *, std::size_t) noexcept
            {
                return ctx(context)->layout.key_binding;
            }

            template <AdapterSetSurface Surface>
            [[nodiscard]] static bool set_contains_raw(const void *context, const void *memory, const void *key)
            {
                const auto slot = find_stored_slot(context, memory, ValueView{ctx(context)->layout.key_binding, key});
                return slot != TS_DATA_NO_CHILD_ID && slot_in_surface<Surface>(context, memory, slot);
            }

            template <AdapterSetSurface Surface>
            [[nodiscard]] static std::size_t set_hash(const void *context, const void *memory)
            {
                const auto &key_ops = ctx(context)->layout.key_binding.ops_ref();
                std::size_t result  = 0;
                for (const auto key : set_range<Surface>(context, memory)) { result ^= key_ops.hash(key.data()); }
                return result;
            }

            template <AdapterSetSurface Surface>
            [[nodiscard]] static bool set_equals(const void *context, const void *lhs, const void *rhs) noexcept
            {
                if (lhs == nullptr || rhs == nullptr) { return lhs == rhs; }
                return fallback_on_exception(false, [&] {
                    if (set_size<Surface>(context, lhs) != set_size<Surface>(context, rhs)) { return false; }
                    for (const auto key : set_range<Surface>(context, lhs))
                    {
                        if (!set_contains_raw<Surface>(context, rhs, key.data())) { return false; }
                    }
                    return true;
                });
            }

            template <AdapterSetSurface Surface>
            [[nodiscard]] static std::partial_ordering set_compare(const void *context,
                                                                   const void *lhs,
                                                                   const void *rhs) noexcept
            {
                if (const auto order = value_ops_detail::null_order(lhs, rhs)) { return *order; }
                const auto lhs_size = set_size<Surface>(context, lhs);
                const auto rhs_size = set_size<Surface>(context, rhs);
                if (lhs_size < rhs_size) { return std::partial_ordering::less; }
                if (lhs_size > rhs_size) { return std::partial_ordering::greater; }
                return set_equals<Surface>(context, lhs, rhs) ? std::partial_ordering::equivalent
                                                              : std::partial_ordering::unordered;
            }

            template <AdapterSetSurface Surface>
            [[nodiscard]] static std::string set_to_string(const void *context, const void *memory)
            {
                const auto &key_ops = ctx(context)->layout.key_binding.ops_ref();
                fmt::memory_buffer out;
                fmt::format_to(std::back_inserter(out), "{{");
                bool first = true;
                for (const auto key : set_range<Surface>(context, memory))
                {
                    if (!first) { fmt::format_to(std::back_inserter(out), ", "); }
                    first = false;
                    fmt::format_to(std::back_inserter(out), "{}", key_ops.to_string(key.data()));
                }
                fmt::format_to(std::back_inserter(out), "}}");
                return fmt::to_string(out);
            }

            [[nodiscard]] static ValueTypeRef canonical_set_owning_binding(const void *context,
                                                                           ValueTypeRef) noexcept
            {
                return ctx(context)->live_set_owning_binding;
            }

            [[nodiscard]] static ValueTypeRef canonical_delta_value_binding(const void *context,
                                                                            ValueTypeRef) noexcept
            {
                return ctx(context)->layout.canonical_delta_binding;
            }

            template <AdapterSetSurface Surface>
            [[nodiscard]] static SetStorage build_set_storage(const void *context,
                                                              const ValueTypeRef &binding,
                                                              const void *memory)
            {
                const auto key_binding = compact_element_binding(binding);
                SetBuilder builder{key_binding};
                for (const auto key : set_range<Surface>(context, memory))
                {
                    detail::insert_projected_key(builder, key_binding, key);
                }
                return builder.build_storage();
            }

            template <AdapterSetSurface Surface>
            static void set_copy_construct_view(const void *context,
                                                const ValueTypeRef &binding,
                                                void *dst,
                                                const void *memory)
            {
                auto storage = build_set_storage<Surface>(context, binding, memory);
                std::construct_at(static_cast<SetStorage *>(dst), std::move(storage));
            }

            template <AdapterSetSurface Surface>
            static void set_copy_assign_view(const void *context,
                                             const ValueTypeRef &binding,
                                             void *dst,
                                             const void *memory)
            {
                *static_cast<SetStorage *>(dst) = build_set_storage<Surface>(context, binding, memory);
            }

            template <AdapterSetSurface Surface>
            [[nodiscard]] SetValueOps make_set_value_ops() noexcept
            {
                SetValueOps ops{
                    IndexedValueOps{
                        {ValueOpsKind::Set, this, false, &set_hash<Surface>, &set_equals<Surface>,
                         &set_compare<Surface>, &set_to_string<Surface>,
                         Surface == AdapterSetSurface::Live
                             ? &python_ops_detail::forwarder<&PythonOps::TSData::key_adapter_set_live_to_python>::call
                             : Surface == AdapterSetSurface::Added
                                   ? &python_ops_detail::forwarder<
                                         &PythonOps::TSData::key_adapter_set_added_to_python>::call
                                   : &python_ops_detail::forwarder<
                                         &PythonOps::TSData::key_adapter_set_removed_to_python>::call},
                        &set_size<Surface>,
                        &set_element_at<Surface>,
                        &set_element_binding,
                        &set_range<Surface>,
                        nullptr,
                    },
                    &set_contains_raw<Surface>,
                };
                ops.owning_type_impl         = &canonical_set_owning_binding;
                ops.copy_construct_view_impl = &set_copy_construct_view<Surface>;
                ops.copy_assign_view_impl    = &set_copy_assign_view<Surface>;
                return ops;
            }

            [[nodiscard]] static std::size_t delta_size(const void *, const void *) noexcept { return 2; }

            [[nodiscard]] static const void *delta_element_at(const void *, const void *memory, std::size_t index)
            {
                if (index >= 2) { throw std::out_of_range("KeyAdaptingTSS delta field index out of range"); }
                return memory;
            }

            [[nodiscard]] static ValueTypeRef delta_element_binding(const void *context,
                                                                    const void *,
                                                                    std::size_t index) noexcept
            {
                const auto *state = ctx(context);
                if (index == 0) { return state->added_set_binding; }
                if (index == 1) { return state->removed_set_binding; }
                return {};
            }

            [[nodiscard]] static ValueView delta_projector(const void *context, const void *memory, std::size_t index)
            {
                return ValueView{delta_element_binding(context, memory, index),
                                 delta_element_at(context, memory, index)};
            }

            [[nodiscard]] static Range<ValueView> delta_range(const void *context, const void *memory)
            {
                return Range<ValueView>{
                    .context = context, .memory = memory, .limit = 2, .predicate = nullptr, .projector = &delta_projector};
            }

            [[nodiscard]] static std::size_t delta_hash(const void *context, const void *memory)
            {
                return container_ops_detail::composite_hash(set_hash<AdapterSetSurface::Added>(context, memory),
                                                            set_hash<AdapterSetSurface::Removed>(context, memory));
            }

            [[nodiscard]] static bool delta_equals(const void *context, const void *lhs, const void *rhs) noexcept
            {
                return set_equals<AdapterSetSurface::Added>(context, lhs, rhs) &&
                       set_equals<AdapterSetSurface::Removed>(context, lhs, rhs);
            }

            [[nodiscard]] static std::partial_ordering delta_compare(const void *context,
                                                                     const void *lhs,
                                                                     const void *rhs) noexcept
            {
                if (const auto order = value_ops_detail::null_order(lhs, rhs)) { return *order; }
                if (const auto added_order = set_compare<AdapterSetSurface::Added>(context, lhs, rhs);
                    added_order != 0)
                {
                    return added_order;
                }
                return set_compare<AdapterSetSurface::Removed>(context, lhs, rhs);
            }

            [[nodiscard]] static std::string delta_to_string(const void *context, const void *memory)
            {
                return fmt::format("{{'added': {}, 'removed': {}}}",
                                   set_to_string<AdapterSetSurface::Added>(context, memory),
                                   set_to_string<AdapterSetSurface::Removed>(context, memory));
            }

            static void delta_copy_construct_view(const void *context,
                                                  const ValueTypeRef &binding,
                                                  void *dst,
                                                  const void *memory)
            {
                const auto &plan = binding.checked_plan();
                auto added       = Value{ValueView{delta_element_binding(context, memory, 0), memory}};
                auto removed     = Value{ValueView{delta_element_binding(context, memory, 1), memory}};
                BundleBuilder builder{binding};
                builder.set(0, added.view());
                builder.set(1, removed.view());
                Value bundle = builder.build();
                plan.copy_construct(dst, bundle.view().data());
            }

            static void delta_copy_assign_view(const void *context,
                                               const ValueTypeRef &binding,
                                               void *dst,
                                               const void *memory)
            {
                const auto &plan = binding.checked_plan();
                auto added       = Value{ValueView{delta_element_binding(context, memory, 0), memory}};
                auto removed     = Value{ValueView{delta_element_binding(context, memory, 1), memory}};
                BundleBuilder builder{binding};
                builder.set(0, added.view());
                builder.set(1, removed.view());
                Value bundle = builder.build();
                plan.copy_assign(dst, bundle.view().data());
            }
        };

        // ---- KeyAdaptingTSD context --------------------------------------------------------

        struct TSDKeyAdapterContextKey
        {
            const TSValueTypeMetaData *schema{nullptr};
            ValueTypeRef               key_binding{};
            TSRoleTypeRef              element_type{};
            TypeRole                   role{TypeRole::Invalid};

            [[nodiscard]] bool operator==(const TSDKeyAdapterContextKey &) const noexcept = default;
        };

        struct TSDKeyAdapterContextKeyHash
        {
            [[nodiscard]] std::size_t operator()(const TSDKeyAdapterContextKey &key) const noexcept
            {
                std::size_t seed = std::hash<const void *>{}(key.schema);
                seed             = combine_hash(seed, std::hash<ValueTypeRef>{}(key.key_binding));
                seed             = combine_hash(seed, std::hash<const TypeRecord *>{}(key.element_type.record()));
                seed             = combine_hash(seed, static_cast<std::size_t>(key.role));
                return seed;
            }
        };

        struct TSDKeyAdapterContext
        {
            const TSValueTypeMetaData      *schema{nullptr};
            const MemoryUtils::StoragePlan *plan{nullptr};
            ts_data_detail::CurrentDeltaProjection current_delta{}, current_keys{};
            TSDDataLayout                   layout{};
            TSSDataLayout                   key_set_layout{};
            TSDDataOps                      dict_ops{};
            TSSDataOps                      key_set_ts_ops{};
            SetValueOps                     key_set_value_ops{};
            SetValueOps                     added_set_value_ops{};
            SetValueOps                     removed_set_value_ops{};
            SetValueOps                     key_set_removed_set_value_ops{};
            IndexedValueOps                 key_set_delta_bundle_ops{};
            MapValueOps                     value_map_ops{};
            MapValueOps                     modified_map_ops{};
            /** The key set of the modified map: the modified keys ``keys()`` yields. */
            MapKeySetProjection             modified_key_set{modified_map_ops};
            IndexedValueOps                 delta_bundle_ops{};
            TSRoleTypeRef                   element_type{};
            TSRoleTypeRef                   key_set_type{};
            TypeRole                        role{TypeRole::Invalid};
            ValueTypeRef                    key_set_value_binding{};
            ValueTypeRef                    modified_key_set_binding{};
            ValueTypeRef                    added_set_binding{};
            ValueTypeRef                    removed_set_binding{};
            ValueTypeRef                    key_set_removed_set_binding{};
            ValueTypeRef                    modified_map_binding{};
            ValueTypeRef                    live_key_owning_binding{};
            ValueTypeRef                    live_set_owning_binding{};
            ValueTypeRef                    live_element_owning_binding{};
            ValueTypeRef                    live_map_owning_binding{};

            TSDKeyAdapterContext(const TSValueTypeMetaData &schema_,
                                 ValueTypeRef               key_binding_,
                                 TSRoleTypeRef              element_type_,
                                 TypeRole                   role_)
                : schema(&schema_),
                  plan(&MemoryUtils::plan_for<KeyAdaptingTSD>()),
                  element_type(ts_data_plan_factory_detail::tsd_value_projection_type(element_type_, role_)),
                  role(role_)
            {
                if (schema->kind != TSTypeKind::TSD || schema->key_type() == nullptr ||
                    schema->element_ts() == nullptr)
                {
                    throw std::logic_error("KeyAdaptingTSD context requires a complete TSD schema");
                }
                if (!key_binding_ || key_binding_.schema() != schema->key_type())
                {
                    throw std::logic_error("KeyAdaptingTSD key binding does not match TSD key schema");
                }
                if (!element_type || !time_series_schema_equivalent(element_type.schema(), schema->element_ts()))
                {
                    throw std::logic_error("KeyAdaptingTSD element binding does not match TSD element schema");
                }

                const auto &element_ops    = element_type.ops_ref();
                const auto *element_layout = element_ops.layout_impl(element_ops.context);
                if (element_layout == nullptr)
                {
                    throw std::logic_error("KeyAdaptingTSD element layout is not resolved");
                }

                layout.key_binding           = key_binding_;
                layout.element_type          = element_type;
                layout.element_layout        = element_layout;
                layout.element_value_binding = element_layout->value_binding;
                layout.element_delta_binding = element_layout->delta_binding;
                layout.tracking_offset       = 0;

                live_key_owning_binding     = value_owning_type(key_binding_);
                live_set_owning_binding     = compact_set_type(live_key_owning_binding);
                // Use the consumer TS layout for detached values. Its fixed
                // lists can have unpublished positions, unlike dense arrays
                // planned from the list's scalar schema alone.
                if (element_type.schema() == schema->element_ts())
                    live_element_owning_binding = value_owning_type(element_layout->value_binding);
                else if (schema->element_ts()->kind == TSTypeKind::TS)
                    live_element_owning_binding = value_owning_type(value_type_for_active_realization(schema->value_schema->element_type));
                else
                {
                    const auto consumer = TSDataPlanFactory::instance().data_type_for(schema->element_ts()).as_role();
                    const auto &ops = consumer.ops_ref();
                    live_element_owning_binding = value_owning_type(ops.layout_impl(ops.context)->value_binding);
                }
                live_map_owning_binding     = compact_map_type(live_key_owning_binding, live_element_owning_binding);

                key_set_value_ops             = make_set_value_ops<AdapterSetSurface::Live, true>();
                added_set_value_ops           = make_set_value_ops<AdapterSetSurface::Added, true>();
                removed_set_value_ops         = make_set_value_ops<AdapterSetSurface::Removed, false>();
                key_set_removed_set_value_ops = make_set_value_ops<AdapterSetSurface::Removed, true>();
                value_map_ops                 = make_map_value_ops<AdapterMapSurface::Live>();
                modified_map_ops              = make_map_value_ops<AdapterMapSurface::Modified>();

                key_set_delta_bundle_ops = IndexedValueOps{
                    {ValueOpsKind::Indexed, this, false, &key_set_delta_hash, &key_set_delta_equals,
                     &key_set_delta_compare, &key_set_delta_to_string,
                     &python_ops_detail::forwarder<&PythonOps::TSData::key_adapter_dict_key_set_delta_bundle_to_python>::call},
                    &delta_size,
                    &key_set_delta_element_at,
                    &key_set_delta_element_binding,
                    &key_set_delta_range,
                    nullptr,
                };
                key_set_delta_bundle_ops.owning_type_impl         = &canonical_key_set_delta_binding;
                key_set_delta_bundle_ops.copy_construct_view_impl = &key_set_delta_copy_construct_view;
                key_set_delta_bundle_ops.copy_assign_view_impl    = &key_set_delta_copy_assign_view;

                delta_bundle_ops = IndexedValueOps{
                    {ValueOpsKind::Indexed, this, false, &delta_hash, &delta_equals, &delta_compare, &delta_to_string,
                     &python_ops_detail::forwarder<&PythonOps::TSData::key_adapter_dict_delta_bundle_to_python>::call},
                    &delta_size,
                    &delta_element_at,
                    &delta_element_binding,
                    &delta_range,
                    nullptr,
                };
                delta_bundle_ops.owning_type_impl         = &canonical_delta_value_binding;
                delta_bundle_ops.copy_construct_view_impl = &delta_copy_construct_view;
                delta_bundle_ops.copy_assign_view_impl    = &delta_copy_assign_view;

                const auto *set_schema        = TypeRegistry::instance().set(schema->key_type());
                const auto *key_set_ts_schema = TypeRegistry::instance().tss(schema->key_type());
                if (schema->value_schema == nullptr || schema->delta_value_schema == nullptr ||
                    set_schema == nullptr || key_set_ts_schema == nullptr)
                {
                    throw std::logic_error("KeyAdaptingTSD schemas are not populated");
                }

                layout.value_binding = intern_value_type(*schema->value_schema, *plan, value_map_ops);
                removed_set_binding =
                    intern_value_type(*schema->delta_value_schema->fields[0].type, *plan, removed_set_value_ops);
                modified_map_binding =
                    intern_value_type(*schema->delta_value_schema->fields[1].type, *plan, modified_map_ops);
                added_set_binding             = intern_value_type(*set_schema, *plan, added_set_value_ops);
                key_set_removed_set_binding   = intern_value_type(*set_schema, *plan, key_set_removed_set_value_ops);
                layout.delta_binding          = intern_value_type(*schema->delta_value_schema, *plan, delta_bundle_ops);
                layout.canonical_delta_binding = ts_data_detail::canonical_delta_binding_for(*schema);

                key_set_value_binding              = intern_value_type(*set_schema, *plan, key_set_value_ops);
                modified_key_set_binding           = intern_value_type(*set_schema, *plan, modified_key_set.set_ops());
                key_set_layout.key_binding         = layout.key_binding;
                key_set_layout.value_binding       = key_set_value_binding;
                key_set_layout.delta_binding       =
                    intern_value_type(*key_set_ts_schema->delta_value_schema, *plan, key_set_delta_bundle_ops);
                key_set_layout.tracking_offset         = 0;
                key_set_layout.canonical_delta_binding = ts_data_detail::canonical_delta_binding_for(*key_set_ts_schema);

                key_set_ts_ops = TSSDataOps{};
                TSDataOps &ks_base = key_set_ts_ops;
                ks_base = TSDataOps{
                    .context                      = this,
                    .kind                         = TSTypeKind::TSS,
                    .allows_mutation              = false,
                    .ownership_ops                = &adapter_ownership<KeyAdaptingTSD>,
                    .current_state_ops            = &ts_current_state_detail::current_state_ops_for(TSTypeKind::TSS),
                    .layout_impl                  = &key_set_ts_layout,
                    .tracking_impl                = &key_set_tracking,
                    .mutable_tracking_impl        = &mutable_key_set_tracking,
                    .has_current_value_impl       = &key_set_has_current_value,
                    .all_valid_impl               = &key_set_has_current_value,
                    .dynamic_storage_metrics_impl = &dynamic_storage_metrics,
                    .current_delta_view_impl      = [](const void *c, const void *m) { return ctx(c)->current_keys.view(m); },
                    .value_memory_impl            = &identity_const_memory,
                    .mutable_value_memory_impl    = &identity_mutable_memory,
                    .delta_memory_impl            = &identity_const_memory,
                    .mutable_delta_memory_impl    = &identity_mutable_memory,
                    .empty_delta_impl             = &ts_data_detail::empty_delta_tss,
                    .capture_delta_impl           = &ts_data_detail::capture_delta_tss,
                    .delta_has_effect_impl        = &ts_data_detail::delta_has_effect_tss,
                    .apply_delta_impl             = &ts_data_detail::apply_delta_tss,
                    .to_python_impl =
                        &python_ops_detail::forwarder<&PythonOps::TSData::key_adapter_dict_key_set_to_python>::call,
                    .delta_to_python_impl =
                        &python_ops_detail::forwarder<&PythonOps::TSData::key_adapter_dict_key_set_delta_to_python>::call,
                    .value_as_delta_to_python_impl = &python_ops_detail::forwarder<
                        &PythonOps::TSData::key_adapter_dict_key_set_value_as_delta_to_python>::call,
                    .moved_delta_to_python_impl =
                        &python_ops_detail::forwarder<&PythonOps::TSData::moved_set_delta_to_python>::call,
                };
                key_set_ts_ops.size_impl                      = &size;
                key_set_ts_ops.slot_capacity_impl             = &slot_capacity;
                key_set_ts_ops.slot_occupied_impl             = &slot_occupied;
                key_set_ts_ops.slot_live_impl                 = &slot_live;
                key_set_ts_ops.slot_added_impl                = &membership_added;
                key_set_ts_ops.slot_removed_impl              = &membership_removed;
                key_set_ts_ops.next_added_slot_impl           = &next_membership_added;
                key_set_ts_ops.next_removed_slot_impl         = &next_membership_removed;
                key_set_ts_ops.key_at_slot_impl               = &key_at_slot;
                key_set_ts_ops.contains_impl                  = &contains;
                key_set_ts_ops.find_slot_impl                 = &find_slot;
                key_set_ts_ops.find_stored_slot_impl          = &find_stored_slot;
                key_set_ts_ops.make_values_range_impl         = &set_range<AdapterSetSurface::Live>;
                key_set_ts_ops.make_added_values_range_impl   = &membership_set_range<AdapterSetSurface::Added>;
                key_set_ts_ops.make_removed_values_range_impl = &membership_set_range<AdapterSetSurface::Removed>;
                key_set_ts_ops.subscribe_slot_observer_impl   = &subscribe_slot_observer;
                key_set_ts_ops.unsubscribe_slot_observer_impl = &unsubscribe_slot_observer;

                key_set_type = TSRoleTypeRef{
                    intern_ts_type(*key_set_ts_schema, role, *plan, key_set_ts_ops, ts_labels::tsd_key_set_label(role))};
                layout.key_set_type = key_set_type;

                dict_ops = TSDDataOps{};
                TSSDataOps &dict_set = dict_ops;
                dict_set             = key_set_ts_ops;
                dict_set.slot_added_impl                = &slot_added;
                dict_set.slot_removed_impl              = &slot_removed;
                dict_set.next_added_slot_impl           = &next_added_slot;
                dict_set.next_removed_slot_impl         = &next_removed_slot;
                dict_set.make_added_values_range_impl   = &set_range<AdapterSetSurface::Added>;
                dict_set.make_removed_values_range_impl = &set_range<AdapterSetSurface::Removed>;

                TSDataOps &dict_base = dict_ops;
                dict_base.kind       = TSTypeKind::TSD;
                dict_base.ownership_ops = &adapter_ownership<KeyAdaptingTSD>;
                dict_base.context    = this;
                dict_base.layout_impl                  = &ts_layout;
                dict_base.tracking_impl                = &tracking;
                dict_base.mutable_tracking_impl        = &mutable_tracking;
                dict_base.has_current_value_impl       = &has_current_value;
                dict_base.all_valid_impl               = &all_valid;
                dict_base.current_delta_view_impl = [](const void *c, const void *m) {
                    return ctx(c)->current_delta.view(m);
                };
                dict_base.current_state_ops            = &ts_current_state_detail::current_state_ops_for(*schema);
                dict_base.empty_delta_impl             = &ts_data_detail::empty_delta_tsd;
                dict_base.capture_delta_impl           = &ts_data_detail::capture_delta_tsd;
                dict_base.delta_has_effect_impl        = &ts_data_detail::delta_has_effect_tsd;
                dict_base.apply_delta_impl             = &ts_data_detail::apply_delta_tsd;
                dict_base.to_python_impl =
                    &python_ops_detail::forwarder<&PythonOps::TSData::key_adapter_dict_to_python>::call;
                dict_base.delta_to_python_impl =
                    &python_ops_detail::forwarder<&PythonOps::TSData::key_adapter_dict_delta_to_python>::call;
                dict_base.value_as_delta_to_python_impl =
                    &python_ops_detail::forwarder<&PythonOps::TSData::key_adapter_dict_value_as_delta_to_python>::call;
                dict_base.moved_delta_to_python_impl =
                    &python_ops_detail::forwarder<&PythonOps::TSData::moved_dict_delta_to_python>::call;

                dict_ops.structural_delta_current_impl   = &structural_delta_current;
                dict_ops.slot_published_impl             = &slot_published;
                dict_ops.child_binding_at_slot_impl      = &child_binding_at_slot;
                dict_ops.child_at_slot_impl              = &child_at_slot;
                dict_ops.slot_modified_impl              = &slot_modified;
                dict_ops.next_modified_slot_impl         = &next_modified_slot;
                dict_ops.membership_slot_added_impl      = &membership_added;
                dict_ops.membership_slot_removed_impl    = &membership_removed;
                dict_ops.next_membership_added_slot_impl = &next_membership_added;
                dict_ops.next_membership_removed_slot_impl = &next_membership_removed;
                dict_ops.make_ts_values_range_impl       = &ts_value_range<0>;
                dict_ops.make_valid_keys_range_impl      = &valid_keys_range;
                dict_ops.make_valid_ts_values_range_impl = &ts_value_range<1>;
                dict_ops.make_modified_keys_range_impl   = &modified_keys_range;
                dict_ops.make_modified_ts_values_range_impl = &ts_value_range<2>;
                dict_ops.make_added_ts_values_range_impl = &ts_value_range<3>;
                dict_ops.make_removed_ts_values_range_impl = &ts_value_range<4>;
                dict_ops.make_ts_kv_range_impl           = &ts_kv_range<0>;
                dict_ops.make_valid_ts_kv_range_impl     = &ts_kv_range<1>;
                dict_ops.make_modified_ts_kv_range_impl  = &ts_kv_range<2>;
                dict_ops.make_added_ts_kv_range_impl     = &ts_kv_range<3>;
                dict_ops.make_removed_ts_kv_range_impl   = &ts_kv_range<4>;
                current_keys.bind_set(key_set_type);
                current_delta.bind_dict(intern_ts_type(*schema, role, *plan, dict_ops,
                    role == TypeRole::Data ? "ts.tsd.key_adapter.data" : "ts.tsd.key_adapter.output"));
            }

            [[nodiscard]] static const TSDKeyAdapterContext *ctx(const void *context) noexcept
            {
                return static_cast<const TSDKeyAdapterContext *>(context);
            }

            [[nodiscard]] static const TSDataLayout *ts_layout(const void *context) noexcept
            {
                return &ctx(context)->layout;
            }

            [[nodiscard]] static const TSDataLayout *key_set_ts_layout(const void *context) noexcept
            {
                return &ctx(context)->key_set_layout;
            }

            [[nodiscard]] static const TSDataTracking *tracking(const void *, const void *memory) noexcept
            {
                return &tsd_adapter_storage(memory).tracking();
            }

            [[nodiscard]] static TSDataTracking *mutable_tracking(const void *, void *memory) noexcept
            {
                return &tsd_adapter_storage(memory).tracking();
            }

            [[nodiscard]] static const TSDataTracking *key_set_tracking(const void *, const void *memory) noexcept
            {
                return &tsd_adapter_storage(memory).key_set_tracking();
            }

            [[nodiscard]] static TSDataTracking *mutable_key_set_tracking(const void *, void *memory) noexcept
            {
                return &tsd_adapter_storage(memory).key_set_tracking();
            }

            [[nodiscard]] static bool has_current_value(const void *, const void *memory) noexcept
            {
                if (memory == nullptr) { return false; }
                const auto &adapter = tsd_adapter_storage(memory);
                return adapter.source_available() && adapter.source_dict().base().has_current_value();
            }

            [[nodiscard]] static bool key_set_has_current_value(const void *, const void *memory) noexcept
            {
                if (memory == nullptr) { return false; }
                const auto &adapter = tsd_adapter_storage(memory);
                return adapter.source_available() && adapter.source_dict().key_set().base().has_current_value();
            }

            [[nodiscard]] static bool all_valid(const void *, const void *memory)
            {
                if (memory == nullptr) { return false; }
                const auto &adapter = tsd_adapter_storage(memory);
                return adapter.source_available() && adapter.source_dict().base().all_valid();
            }

            [[nodiscard]] static DynamicStorageMetrics dynamic_storage_metrics(const void *,
                                                                               const void *memory) noexcept
            {
                return memory != nullptr ? tsd_adapter_storage(memory).dynamic_storage_metrics()
                                         : DynamicStorageMetrics{};
            }

            [[nodiscard]] static const void *identity_const_memory(const void *, const void *memory) noexcept
            {
                return memory;
            }

            [[nodiscard]] static void *identity_mutable_memory(const void *, void *memory) noexcept
            {
                return memory;
            }

            [[nodiscard]] static std::size_t size(const void *, const void *memory) noexcept
            {
                return fallback_on_exception<std::size_t>(0, [&] {
                    const auto &adapter = tsd_adapter_storage(memory);
                    return adapter.source_available() ? adapter.source_dict().size() : 0;
                });
            }

            [[nodiscard]] static std::size_t slot_capacity(const void *, const void *memory) noexcept
            {
                return fallback_on_exception<std::size_t>(0, [&] {
                    const auto &adapter = tsd_adapter_storage(memory);
                    return adapter.source_available() ? adapter.source_dict().slot_capacity() : 0;
                });
            }

            [[nodiscard]] static bool slot_occupied(const void *, const void *memory, std::size_t slot)
            {
                const auto &adapter = tsd_adapter_storage(memory);
                return adapter.source_available() && adapter.source_dict().slot_occupied(slot);
            }

            [[nodiscard]] static bool slot_live(const void *, const void *memory, std::size_t slot)
            {
                const auto &adapter = tsd_adapter_storage(memory);
                return adapter.source_available() && adapter.source_dict().slot_live(slot);
            }

            [[nodiscard]] static bool slot_added(const void *, const void *memory, std::size_t slot)
            {
                const auto &adapter = tsd_adapter_storage(memory);
                return adapter.source_available() && adapter.source_dict().slot_added(slot);
            }

            [[nodiscard]] static bool slot_removed(const void *, const void *memory, std::size_t slot)
            {
                const auto &adapter = tsd_adapter_storage(memory);
                return adapter.source_available() && adapter.source_dict().slot_removed(slot);
            }

            [[nodiscard]] static bool slot_published(const void *, const void *memory, std::size_t slot)
            {
                const auto &adapter = tsd_adapter_storage(memory);
                return adapter.source_available() && adapter.source_dict().slot_published(slot);
            }

            [[nodiscard]] static std::size_t next_added_slot(const void *, const void *memory, std::size_t previous)
            {
                const auto &adapter = tsd_adapter_storage(memory);
                return adapter.source_available() ? adapter.source_dict().next_added_slot(previous)
                                                  : TS_DATA_NO_CHILD_ID;
            }

            [[nodiscard]] static std::size_t next_removed_slot(const void *, const void *memory, std::size_t previous)
            {
                const auto &adapter = tsd_adapter_storage(memory);
                return adapter.source_available() ? adapter.source_dict().next_removed_slot(previous)
                                                  : TS_DATA_NO_CHILD_ID;
            }

            [[nodiscard]] static bool membership_added(const void *, const void *memory, std::size_t slot)
            {
                const auto &adapter = tsd_adapter_storage(memory);
                return adapter.source_available() && adapter.source_dict().membership_slot_added(slot);
            }

            [[nodiscard]] static bool membership_removed(const void *, const void *memory, std::size_t slot)
            {
                const auto &adapter = tsd_adapter_storage(memory);
                return adapter.source_available() && adapter.source_dict().membership_slot_removed(slot);
            }

            [[nodiscard]] static std::size_t next_membership_added(const void *,
                                                                   const void *memory,
                                                                   std::size_t previous)
            {
                const auto &adapter = tsd_adapter_storage(memory);
                return adapter.source_available() ? adapter.source_dict().next_membership_added_slot(previous)
                                                  : TS_DATA_NO_CHILD_ID;
            }

            [[nodiscard]] static std::size_t next_membership_removed(const void *,
                                                                     const void *memory,
                                                                     std::size_t previous)
            {
                const auto &adapter = tsd_adapter_storage(memory);
                return adapter.source_available() ? adapter.source_dict().next_membership_removed_slot(previous)
                                                  : TS_DATA_NO_CHILD_ID;
            }

            [[nodiscard]] static bool slot_modified(const void *, const void *memory, std::size_t slot)
            {
                const auto &adapter = tsd_adapter_storage(memory);
                return adapter.source_available() && adapter.source_dict().slot_modified(slot);
            }

            [[nodiscard]] static std::size_t next_modified_slot(const void *,
                                                                const void *memory,
                                                                std::size_t previous,
                                                                std::size_t limit)
            {
                const auto &adapter = tsd_adapter_storage(memory);
                return adapter.source_available() ? adapter.source_dict().next_modified_slot(previous, limit)
                                                  : TS_DATA_NO_CHILD_ID;
            }

            [[nodiscard]] static bool structural_delta_current(const void *,
                                                               const void *memory,
                                                               DateTime    evaluation_time)
            {
                const auto &adapter = tsd_adapter_storage(memory);
                return adapter.source_available() &&
                       adapter.source_dict().structural_delta_current(evaluation_time);
            }

            [[nodiscard]] static TSRoleTypeRef child_binding_at_slot(const void *, const void *memory, std::size_t slot)
            {
                return tsd_adapter_storage(memory).source_dict().at_slot(slot).storage_type();
            }

            [[nodiscard]] static const void *child_at_slot(const void *, const void *memory, std::size_t slot)
            {
                return tsd_adapter_storage(memory).source_dict().at_slot(slot).data();
            }

            [[nodiscard]] static ValueView key_at_slot(const void *, const void *memory, std::size_t slot)
            {
                const auto &adapter = tsd_adapter_storage(memory);
                if (!adapter.source_available())
                {
                    throw std::logic_error("KeyAdaptingTSD source is unavailable");
                }
                return adapter.key_adapter().project_slot(slot, adapter.source_dict().key_at_slot(slot));
            }

            [[nodiscard]] static bool contains(const void *, const void *memory, const ValueView &key)
            {
                const auto &adapter = tsd_adapter_storage(memory);
                if (!adapter.source_available()) { return false; }
                ConvertedKeyView converted;
                if (!adapter.key_adapter().convert_lookup(converted, key)) { return false; }
                return adapter.source_dict().contains(converted.view);
            }

            [[nodiscard]] static std::size_t find_slot(const void *, const void *memory, const ValueView &key)
            {
                const auto &adapter = tsd_adapter_storage(memory);
                if (!adapter.source_available()) { return TS_DATA_NO_CHILD_ID; }
                ConvertedKeyView converted;
                if (!adapter.key_adapter().convert_lookup(converted, key)) { return TS_DATA_NO_CHILD_ID; }
                return adapter.source_dict().find_slot(converted.view);
            }

            [[nodiscard]] static std::size_t find_stored_slot(const void *, const void *memory, const ValueView &key)
            {
                const auto &adapter = tsd_adapter_storage(memory);
                if (!adapter.source_available()) { return TS_DATA_NO_CHILD_ID; }
                ConvertedKeyView converted;
                if (!adapter.key_adapter().convert_lookup(converted, key)) { return TS_DATA_NO_CHILD_ID; }
                return adapter.source_dict().find_stored_slot(converted.view);
            }

            static void subscribe_slot_observer(const void *, void *memory, SlotObserver *observer)
            {
                tsd_adapter_storage(memory).subscribe_slot_observer(observer);
            }

            static void unsubscribe_slot_observer(const void *, void *memory, SlotObserver *observer)
            {
                tsd_adapter_storage(memory).unsubscribe_slot_observer(observer);
            }

            // 0 = Live, 1 = Valid, 2 = Modified, 3 = Added, 4 = Removed
            template <int Kind>
            [[nodiscard]] static bool dict_slot_matches(const void *, const void *memory, std::size_t slot)
            {
                const auto &adapter = tsd_adapter_storage(memory);
                if (!adapter.source_available()) { return false; }
                const auto dict = adapter.source_dict();
                if constexpr (Kind == 0) { return dict.slot_live(slot); }
                else if constexpr (Kind == 1) { return dict.slot_live(slot) && dict.at_slot(slot).has_current_value(); }
                else if constexpr (Kind == 2) { return dict.slot_live(slot) && dict.slot_modified(slot); }
                else if constexpr (Kind == 3) { return dict.slot_added(slot); }
                else { return dict.slot_removed(slot); }
            }

            template <int Kind>
            [[nodiscard]] static std::size_t dict_slot_seek(const void *, const void *memory, std::size_t first)
            {
                const auto previous = first == 0 ? TS_DATA_NO_CHILD_ID : first - 1;
                if constexpr (Kind == 2) { return next_modified_slot(nullptr, memory, previous, TS_DATA_NO_CHILD_ID); }
                else if constexpr (Kind == 3) { return next_added_slot(nullptr, memory, previous); }
                else if constexpr (Kind == 4) { return next_removed_slot(nullptr, memory, previous); }
                else { return first; }
            }

            [[nodiscard]] static TSDataView ts_value_projector(const void *, const void *memory, std::size_t slot)
            {
                return tsd_adapter_storage(memory).source_dict().at_slot(slot);
            }

            [[nodiscard]] static std::pair<ValueView, TSDataView> ts_kv_projector(const void *context,
                                                                                  const void *memory,
                                                                                  std::size_t slot)
            {
                return {key_at_slot(context, memory, slot), ts_value_projector(context, memory, slot)};
            }

            template <int Kind>
            [[nodiscard]] static Range<TSDataView> ts_value_range(const void *context, const void *memory)
            {
                return Range<TSDataView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = slot_capacity(context, memory),
                    .predicate = &dict_slot_matches<Kind>,
                    .projector = &ts_value_projector,
                    .seek      = &dict_slot_seek<Kind>,
                };
            }

            template <int Kind>
            [[nodiscard]] static KeyValueRange<ValueView, TSDataView> ts_kv_range(const void *context,
                                                                                  const void *memory)
            {
                return KeyValueRange<ValueView, TSDataView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = slot_capacity(context, memory),
                    .predicate = &dict_slot_matches<Kind>,
                    .projector = &ts_kv_projector,
                    .seek      = &dict_slot_seek<Kind>,
                };
            }

            [[nodiscard]] static Range<ValueView> valid_keys_range(const void *context, const void *memory)
            {
                return Range<ValueView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = slot_capacity(context, memory),
                    .predicate = &dict_slot_matches<1>,
                    .projector = &key_at_slot,
                };
            }

            [[nodiscard]] static Range<ValueView> modified_keys_range(const void *context, const void *memory)
            {
                return Range<ValueView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = slot_capacity(context, memory),
                    .predicate = &dict_slot_matches<2>,
                    .projector = &key_at_slot,
                    .seek      = &dict_slot_seek<2>,
                };
            }

            template <AdapterSetSurface Surface, bool Membership = false>
            [[nodiscard]] static bool slot_in_set_surface(const void *, const void *memory, std::size_t slot)
            {
                if constexpr (Surface == AdapterSetSurface::Live) { return slot_live(nullptr, memory, slot); }
                else if constexpr (Membership)
                {
                    if constexpr (Surface == AdapterSetSurface::Added) { return membership_added(nullptr, memory, slot); }
                    else { return membership_removed(nullptr, memory, slot); }
                }
                else if constexpr (Surface == AdapterSetSurface::Added) { return slot_added(nullptr, memory, slot); }
                else { return slot_removed(nullptr, memory, slot); }
            }

            template <AdapterSetSurface Surface, bool Membership = false>
            [[nodiscard]] static std::size_t set_seek(const void *, const void *memory, std::size_t first)
            {
                const auto previous = first == 0 ? TS_DATA_NO_CHILD_ID : first - 1;
                if constexpr (Membership)
                {
                    if constexpr (Surface == AdapterSetSurface::Added)
                    {
                        return next_membership_added(nullptr, memory, previous);
                    }
                    else if constexpr (Surface == AdapterSetSurface::Removed)
                    {
                        return next_membership_removed(nullptr, memory, previous);
                    }
                    else { return first; }
                }
                else
                {
                    if constexpr (Surface == AdapterSetSurface::Added) { return next_added_slot(nullptr, memory, previous); }
                    else if constexpr (Surface == AdapterSetSurface::Removed)
                    {
                        return next_removed_slot(nullptr, memory, previous);
                    }
                    else { return first; }
                }
            }

            template <AdapterSetSurface Surface, bool Membership = false>
            [[nodiscard]] static Range<ValueView> set_range(const void *context, const void *memory)
            {
                return Range<ValueView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = slot_capacity(context, memory),
                    .predicate = &slot_in_set_surface<Surface, Membership>,
                    .projector = &key_at_slot,
                    .seek      = &set_seek<Surface, Membership>,
                };
            }

            template <AdapterSetSurface Surface>
            [[nodiscard]] static Range<ValueView> membership_set_range(const void *context, const void *memory)
            {
                return set_range<Surface, true>(context, memory);
            }

            template <AdapterSetSurface Surface, bool Membership = false>
            [[nodiscard]] static std::size_t set_size(const void *context, const void *memory) noexcept
            {
                return fallback_on_exception<std::size_t>(0, [&] {
                    if constexpr (Surface == AdapterSetSurface::Live) { return size(context, memory); }
                    else
                    {
                        std::size_t count = 0;
                        for (auto slot = set_seek<Surface, Membership>(context, memory, 0);
                             slot < slot_capacity(context, memory);
                             slot = set_seek<Surface, Membership>(context, memory, slot + 1))
                        {
                            ++count;
                        }
                        return count;
                    }
                });
            }

            template <AdapterSetSurface Surface, bool Membership = false>
            [[nodiscard]] static const void *set_element_at(const void *context, const void *memory, std::size_t index)
            {
                std::size_t seen = 0;
                for (std::size_t slot = 0; slot < slot_capacity(context, memory); ++slot)
                {
                    if (!slot_in_set_surface<Surface, Membership>(context, memory, slot)) { continue; }
                    if (seen++ == index) { return key_at_slot(context, memory, slot).data(); }
                }
                throw std::out_of_range("KeyAdaptingTSD set element index out of range");
            }

            [[nodiscard]] static ValueTypeRef set_element_binding(const void *context, const void *, std::size_t) noexcept
            {
                return ctx(context)->layout.key_binding;
            }

            template <AdapterSetSurface Surface, bool Membership = false>
            [[nodiscard]] static bool set_contains_raw(const void *context, const void *memory, const void *key)
            {
                const auto slot = find_stored_slot(context, memory, ValueView{ctx(context)->layout.key_binding, key});
                return slot != TS_DATA_NO_CHILD_ID && slot_in_set_surface<Surface, Membership>(context, memory, slot);
            }

            template <AdapterSetSurface Surface, bool Membership = false>
            [[nodiscard]] static std::size_t set_hash(const void *context, const void *memory)
            {
                const auto &key_ops = ctx(context)->layout.key_binding.ops_ref();
                std::size_t result  = 0;
                for (const auto key : set_range<Surface, Membership>(context, memory))
                {
                    result ^= key_ops.hash(key.data());
                }
                return result;
            }

            template <AdapterSetSurface Surface, bool Membership = false>
            [[nodiscard]] static bool set_equals(const void *context, const void *lhs, const void *rhs) noexcept
            {
                if (lhs == nullptr || rhs == nullptr) { return lhs == rhs; }
                return fallback_on_exception(false, [&] {
                    if (set_size<Surface, Membership>(context, lhs) != set_size<Surface, Membership>(context, rhs))
                    {
                        return false;
                    }
                    for (const auto key : set_range<Surface, Membership>(context, lhs))
                    {
                        if (!set_contains_raw<Surface, Membership>(context, rhs, key.data())) { return false; }
                    }
                    return true;
                });
            }

            template <AdapterSetSurface Surface, bool Membership = false>
            [[nodiscard]] static std::partial_ordering set_compare(const void *context,
                                                                   const void *lhs,
                                                                   const void *rhs) noexcept
            {
                if (const auto order = value_ops_detail::null_order(lhs, rhs)) { return *order; }
                const auto lhs_size = set_size<Surface, Membership>(context, lhs);
                const auto rhs_size = set_size<Surface, Membership>(context, rhs);
                if (lhs_size < rhs_size) { return std::partial_ordering::less; }
                if (lhs_size > rhs_size) { return std::partial_ordering::greater; }
                return set_equals<Surface, Membership>(context, lhs, rhs) ? std::partial_ordering::equivalent
                                                                          : std::partial_ordering::unordered;
            }

            template <AdapterSetSurface Surface, bool Membership = false>
            [[nodiscard]] static std::string set_to_string(const void *context, const void *memory)
            {
                const auto &key_ops = ctx(context)->layout.key_binding.ops_ref();
                fmt::memory_buffer out;
                fmt::format_to(std::back_inserter(out), "{{");
                bool first = true;
                for (const auto key : set_range<Surface, Membership>(context, memory))
                {
                    if (!first) { fmt::format_to(std::back_inserter(out), ", "); }
                    first = false;
                    fmt::format_to(std::back_inserter(out), "{}", key_ops.to_string(key.data()));
                }
                fmt::format_to(std::back_inserter(out), "}}");
                return fmt::to_string(out);
            }

            [[nodiscard]] static ValueTypeRef canonical_set_owning_binding(const void *context,
                                                                           ValueTypeRef) noexcept
            {
                return ctx(context)->live_set_owning_binding;
            }

            [[nodiscard]] static ValueTypeRef canonical_map_owning_binding(const void *context,
                                                                           ValueTypeRef) noexcept
            {
                return ctx(context)->live_map_owning_binding;
            }

            [[nodiscard]] static ValueTypeRef canonical_key_set_delta_binding(const void *context,
                                                                              ValueTypeRef) noexcept
            {
                return ctx(context)->key_set_layout.canonical_delta_binding;
            }

            [[nodiscard]] static ValueTypeRef canonical_delta_value_binding(const void *context,
                                                                            ValueTypeRef) noexcept
            {
                return ctx(context)->layout.canonical_delta_binding;
            }

            template <AdapterSetSurface Surface, bool Membership = false>
            [[nodiscard]] static SetStorage build_set_storage(const void *context,
                                                              const ValueTypeRef &binding,
                                                              const void *memory)
            {
                const auto key_binding = compact_element_binding(binding);
                SetBuilder builder{key_binding};
                for (const auto key : set_range<Surface, Membership>(context, memory))
                {
                    detail::insert_projected_key(builder, key_binding, key);
                }
                return builder.build_storage();
            }

            template <AdapterSetSurface Surface, bool Membership = false>
            static void set_copy_construct_view(const void *context,
                                                const ValueTypeRef &binding,
                                                void *dst,
                                                const void *memory)
            {
                auto storage = build_set_storage<Surface, Membership>(context, binding, memory);
                std::construct_at(static_cast<SetStorage *>(dst), std::move(storage));
            }

            template <AdapterSetSurface Surface, bool Membership = false>
            static void set_copy_assign_view(const void *context,
                                             const ValueTypeRef &binding,
                                             void *dst,
                                             const void *memory)
            {
                *static_cast<SetStorage *>(dst) = build_set_storage<Surface, Membership>(context, binding, memory);
            }

            template <AdapterSetSurface Surface, bool Membership = false>
            [[nodiscard]] SetValueOps make_set_value_ops() noexcept
            {
                SetValueOps ops{
                    IndexedValueOps{
                        {ValueOpsKind::Set, this, false, &set_hash<Surface, Membership>,
                         &set_equals<Surface, Membership>, &set_compare<Surface, Membership>,
                         &set_to_string<Surface, Membership>,
                         Surface == AdapterSetSurface::Live
                             ? &python_ops_detail::forwarder<&PythonOps::TSData::key_adapter_dict_set_live_to_python>::call
                             : Surface == AdapterSetSurface::Added
                                   ? &python_ops_detail::forwarder<
                                         &PythonOps::TSData::key_adapter_dict_set_added_to_python>::call
                                   : Membership
                                         ? &python_ops_detail::forwarder<
                                               &PythonOps::TSData::key_adapter_dict_key_set_removed_to_python>::call
                                         : &python_ops_detail::forwarder<
                                               &PythonOps::TSData::key_adapter_dict_set_removed_to_python>::call},
                        &set_size<Surface, Membership>,
                        &set_element_at<Surface, Membership>,
                        &set_element_binding,
                        &set_range<Surface, Membership>,
                        nullptr,
                    },
                    &set_contains_raw<Surface, Membership>,
                };
                ops.owning_type_impl         = &canonical_set_owning_binding;
                ops.copy_construct_view_impl = &set_copy_construct_view<Surface, Membership>;
                ops.copy_assign_view_impl    = &set_copy_assign_view<Surface, Membership>;
                return ops;
            }

            template <AdapterMapSurface Surface>
            [[nodiscard]] static bool map_slot_in_surface(const void *context, const void *memory, std::size_t slot)
            {
                if constexpr (Surface == AdapterMapSurface::Live) { return dict_slot_matches<0>(nullptr, memory, slot); }
                else
                {
                    if (!dict_slot_matches<2>(nullptr, memory, slot)) { return false; }
                    if (ctx(context)->layout.element_type.ops_ref().kind != TSTypeKind::TSW) { return true; }
                    // Date the change by the adapter's own clock, as the slot store
                    // and the proxy do (hgraph#2240).
                    const auto &adapter = tsd_adapter_storage(memory);
                    return detail::dictionary_child_has_public_delta(adapter.source_dict().at_slot(slot),
                                                                    adapter.tracking().last_modified_time);
                }
            }

            template <AdapterMapSurface Surface>
            [[nodiscard]] static std::size_t map_seek(const void *, const void *memory, std::size_t first)
            {
                if constexpr (Surface == AdapterMapSurface::Modified) { return dict_slot_seek<2>(nullptr, memory, first); }
                else { return first; }
            }

            template <AdapterMapSurface Surface>
            [[nodiscard]] static std::size_t map_size(const void *context, const void *memory) noexcept
            {
                return fallback_on_exception<std::size_t>(0, [&] {
                    if constexpr (Surface == AdapterMapSurface::Live) { return size(context, memory); }
                    else
                    {
                        std::size_t count = 0;
                        for (auto slot = map_seek<Surface>(context, memory, 0); slot < slot_capacity(context, memory);
                             slot      = map_seek<Surface>(context, memory, slot + 1))
                        {
                            if (map_slot_in_surface<Surface>(context, memory, slot)) { ++count; }
                        }
                        return count;
                    }
                });
            }

            template <AdapterMapSurface Surface>
            [[nodiscard]] static ValueView map_value_view_at_slot(const void *,
                                                                  const void *memory,
                                                                  std::size_t slot)
            {
                const auto child = tsd_adapter_storage(memory).source_dict().at_slot(slot);
                return detail::dictionary_child_view<Surface == AdapterMapSurface::Live>(child);
            }

            template <AdapterMapSurface Surface>
            [[nodiscard]] static const void *map_key_at_index(const void *context,
                                                              const void *memory,
                                                              std::size_t index)
            {
                std::size_t seen = 0;
                for (std::size_t slot = 0; slot < slot_capacity(context, memory); ++slot)
                {
                    if (!map_slot_in_surface<Surface>(context, memory, slot)) { continue; }
                    if (seen++ == index) { return key_at_slot(context, memory, slot).data(); }
                }
                throw std::out_of_range("KeyAdaptingTSD map key index out of range");
            }

            template <AdapterMapSurface Surface>
            [[nodiscard]] static const void *map_value_at_index(const void *context,
                                                                const void *memory,
                                                                std::size_t index)
            {
                std::size_t seen = 0;
                for (std::size_t slot = 0; slot < slot_capacity(context, memory); ++slot)
                {
                    if (!map_slot_in_surface<Surface>(context, memory, slot)) { continue; }
                    if (seen++ == index) { return map_value_view_at_slot<Surface>(context, memory, slot).data(); }
                }
                throw std::out_of_range("KeyAdaptingTSD map value index out of range");
            }

            template <AdapterMapSurface Surface>
            [[nodiscard]] static ValueTypeRef map_value_binding(const void *context, const void *memory) noexcept
            {
                // A forwarding endpoint advertises its declared child type
                // even after rebinding to a producer with another layout.
                // Raw MapValueOps access must follow the same producer as at_slot.
                const auto *layout = &ctx(context)->layout;
                if (memory != nullptr && tsd_adapter_storage(memory).source_available())
                {
                    auto source = tsd_adapter_storage(memory).source_dict().base();
                    while (source.valid())
                    {
                        if (const auto *link = detail::target_link_storage(source))
                        {
                            source = link->producer_view();
                        }
                        else if (source.ops().ownership_ops == &adapter_ownership<KeyAdaptingTSD>)
                        {
                            const auto &adapter = tsd_adapter_storage(source.data());
                            if (!adapter.source_available()) { break; }
                            source = adapter.source_dict().base();
                        }
                        else { break; }
                    }
                    if (source.valid()) { layout = &static_cast<const TSDDataLayout &>(source.layout()); }
                }
                if constexpr (Surface == AdapterMapSurface::Live) { return layout->element_value_binding; }
                else { return layout->element_delta_binding; }
            }

            template <AdapterMapSurface Surface>
            [[nodiscard]] static bool map_contains_raw(const void *context, const void *memory, const void *key)
            {
                const auto slot = find_stored_slot(context, memory, ValueView{ctx(context)->layout.key_binding, key});
                return slot != TS_DATA_NO_CHILD_ID && map_slot_in_surface<Surface>(context, memory, slot);
            }

            template <AdapterMapSurface Surface>
            [[nodiscard]] static ValueView map_value_view_at(const void *context, const void *memory, const void *key)
            {
                const ValueView key_view{ctx(context)->layout.key_binding, key};
                const auto slot = Surface == AdapterMapSurface::Live ? find_slot(context, memory, key_view)
                                                                     : find_stored_slot(context, memory, key_view);
                if (slot == TS_DATA_NO_CHILD_ID || !map_slot_in_surface<Surface>(context, memory, slot))
                {
                    return {};
                }
                return map_value_view_at_slot<Surface>(context, memory, slot);
            }

            template <AdapterMapSurface Surface>
            [[nodiscard]] static const void *map_value_at(const void *context, const void *memory, const void *key)
            {
                return map_value_view_at<Surface>(context, memory, key).data();
            }

            template <AdapterMapSurface Surface>
            [[nodiscard]] static ValueView map_value_projector(const void *context,
                                                               const void *memory,
                                                               std::size_t slot)
            {
                return map_value_view_at_slot<Surface>(context, memory, slot);
            }

            template <AdapterMapSurface Surface>
            [[nodiscard]] static std::pair<ValueView, ValueView> map_kv_projector(const void *context,
                                                                                  const void *memory,
                                                                                  std::size_t slot)
            {
                return {key_at_slot(context, memory, slot), map_value_view_at_slot<Surface>(context, memory, slot)};
            }

            template <AdapterMapSurface Surface>
            [[nodiscard]] static Range<ValueView> map_keys_range(const void *context, const void *memory)
            {
                return Range<ValueView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = slot_capacity(context, memory),
                    .predicate = &map_slot_in_surface<Surface>,
                    .projector = &key_at_slot,
                    .seek      = &map_seek<Surface>,
                };
            }

            template <AdapterMapSurface Surface>
            [[nodiscard]] static Range<ValueView> map_values_range(const void *context, const void *memory)
            {
                return Range<ValueView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = slot_capacity(context, memory),
                    .predicate = &map_slot_in_surface<Surface>,
                    .projector = &map_value_projector<Surface>,
                    .seek      = &map_seek<Surface>,
                };
            }

            template <AdapterMapSurface Surface>
            [[nodiscard]] static KeyValueRange<ValueView, ValueView> map_kv_range(const void *context,
                                                                                  const void *memory)
            {
                return KeyValueRange<ValueView, ValueView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = slot_capacity(context, memory),
                    .predicate = &map_slot_in_surface<Surface>,
                    .projector = &map_kv_projector<Surface>,
                    .seek      = &map_seek<Surface>,
                };
            }

            /** The set of the surface's own keys: ``key_set()`` holds what ``keys()`` yields. */
            template <AdapterMapSurface Surface>
            [[nodiscard]] static SetView map_key_set(const void *context, ValueTypeRef, const void *memory)
            {
                const auto *state = ctx(context);
                return ValueView{Surface == AdapterMapSurface::Live ? state->key_set_value_binding
                                                                    : state->modified_key_set_binding,
                                 memory}.as_set();
            }

            template <AdapterMapSurface Surface>
            [[nodiscard]] static ValueTypeRef mapped_type(const void *context)
            {
                const auto *state = ctx(context);
                return Surface == AdapterMapSurface::Live
                    ? state->live_element_owning_binding : state->current_delta.mapped_type();
            }

            template <AdapterMapSurface Surface>
            [[nodiscard]] static std::size_t map_hash(const void *context, const void *memory)
            {
                const auto target = mapped_type<Surface>(context);
                std::size_t result = 0;
                for (const auto &[key, value] : map_kv_range<Surface>(context, memory))
                {
                    result ^= combine_hash(key.hash(), realized_detail::mapped_value_hash(target, value));
                }
                return result;
            }

            template <AdapterMapSurface Surface>
            [[nodiscard]] static bool map_equals(const void *context, const void *lhs, const void *rhs) noexcept
            {
                if (lhs == nullptr || rhs == nullptr) { return lhs == rhs; }
                return fallback_on_exception(false, [&] {
                    if (map_size<Surface>(context, lhs) != map_size<Surface>(context, rhs)) { return false; }
                    const auto *target = mapped_type<Surface>(context).schema();
                    for (const auto &[key, value] : map_kv_range<Surface>(context, lhs))
                    {
                        const auto slot = find_stored_slot(context, rhs, key);
                        if (slot == TS_DATA_NO_CHILD_ID || !map_slot_in_surface<Surface>(context, rhs, slot))
                        {
                            return false;
                        }
                        const auto other = map_value_view_at_slot<Surface>(context, rhs, slot);
                        if (!realized_detail::mapped_value_equals(target, value, other)) { return false; }
                    }
                    return true;
                });
            }

            template <AdapterMapSurface Surface>
            [[nodiscard]] static std::partial_ordering map_compare(const void *context,
                                                                   const void *lhs,
                                                                   const void *rhs) noexcept
            {
                if (const auto order = value_ops_detail::null_order(lhs, rhs)) { return *order; }
                return map_equals<Surface>(context, lhs, rhs) ? std::partial_ordering::equivalent
                                                              : std::partial_ordering::unordered;
            }

            template <AdapterMapSurface Surface>
            [[nodiscard]] static std::string map_to_string(const void *context, const void *memory)
            {
                fmt::memory_buffer out;
                fmt::format_to(std::back_inserter(out), "{{");
                bool first = true;
                for (const auto &[key, value] : map_kv_range<Surface>(context, memory))
                {
                    if (!first) { fmt::format_to(std::back_inserter(out), ", "); }
                    first = false;
                    fmt::format_to(std::back_inserter(out), "{}: {}", key.to_string(),
                                   value.has_value() ? value.to_string() : std::string{"None"});
                }
                fmt::format_to(std::back_inserter(out), "}}");
                return fmt::to_string(out);
            }

            template <AdapterMapSurface Surface>
            [[nodiscard]] static MapStorage build_map_storage(const void *context,
                                                              const ValueTypeRef &binding,
                                                              const void *memory)
            {
                const auto [key_binding, value_binding] = compact_map_bindings(binding);
                MapBuilder builder{key_binding, value_binding};
                for (const auto &[key, value] : map_kv_range<Surface>(context, memory))
                {
                    detail::set_projected_item(builder, key_binding, value_binding, key, value,
                                               ctx(context)->schema->element_ts());
                }
                return builder.build_storage();
            }

            template <AdapterMapSurface Surface>
            static void map_copy_construct_view(const void *context,
                                                const ValueTypeRef &binding,
                                                void *dst,
                                                const void *memory)
            {
                auto storage = build_map_storage<Surface>(context, binding, memory);
                std::construct_at(static_cast<MapStorage *>(dst), std::move(storage));
            }

            template <AdapterMapSurface Surface>
            static void map_copy_assign_view(const void *context,
                                             const ValueTypeRef &binding,
                                             void *dst,
                                             const void *memory)
            {
                *static_cast<MapStorage *>(dst) = build_map_storage<Surface>(context, binding, memory);
            }

            template <AdapterMapSurface Surface>
            [[nodiscard]] MapValueOps make_map_value_ops() noexcept
            {
                MapValueOps ops{
                    IndexedValueOps{
                        {ValueOpsKind::Map, this, false, &map_hash<Surface>, &map_equals<Surface>,
                         &map_compare<Surface>, &map_to_string<Surface>,
                         Surface == AdapterMapSurface::Live
                             ? &python_ops_detail::forwarder<&PythonOps::TSData::key_adapter_dict_map_live_to_python>::call
                             : &python_ops_detail::forwarder<
                                   &PythonOps::TSData::key_adapter_dict_map_modified_to_python>::call},
                        &map_size<Surface>,
                        &map_key_at_index<Surface>,
                        &set_element_binding,
                        &map_keys_range<Surface>,
                        nullptr,
                    },
                    &map_contains_raw<Surface>,
                    &map_value_at<Surface>,
                    &map_value_at_index<Surface>,
                    &map_value_binding<Surface>,
                    &map_keys_range<Surface>,
                    &map_values_range<Surface>,
                    &map_kv_range<Surface>,
                    &map_key_set<Surface>,
                    &map_value_view_at<Surface>,
                };
                if constexpr (Surface == AdapterMapSurface::Live)
                {
                    ops.owning_type_impl = &canonical_map_owning_binding;
                }
                else
                {
                    ops.owning_type_impl = [](const void *, ValueTypeRef view) {
                        return value_type_for_active_realization(view.schema());
                    };
                }
                ops.copy_construct_view_impl = &map_copy_construct_view<Surface>;
                ops.copy_assign_view_impl    = &map_copy_assign_view<Surface>;
                return ops;
            }

            [[nodiscard]] static std::size_t delta_size(const void *, const void *) noexcept { return 2; }

            [[nodiscard]] static const void *delta_element_at(const void *, const void *memory, std::size_t index)
            {
                if (index >= 2) { throw std::out_of_range("KeyAdaptingTSD delta field index out of range"); }
                return memory;
            }

            [[nodiscard]] static ValueTypeRef delta_element_binding(const void *context,
                                                                    const void *,
                                                                    std::size_t index) noexcept
            {
                const auto *state = ctx(context);
                if (index == 0) { return state->removed_set_binding; }
                if (index == 1) { return state->modified_map_binding; }
                return {};
            }

            [[nodiscard]] static ValueView delta_projector(const void *context, const void *memory, std::size_t index)
            {
                return ValueView{delta_element_binding(context, memory, index),
                                 delta_element_at(context, memory, index)};
            }

            [[nodiscard]] static Range<ValueView> delta_range(const void *context, const void *memory)
            {
                return Range<ValueView>{
                    .context = context, .memory = memory, .limit = 2, .predicate = nullptr, .projector = &delta_projector};
            }

            [[nodiscard]] static std::size_t delta_hash(const void *context, const void *memory)
            {
                return container_ops_detail::composite_hash(set_hash<AdapterSetSurface::Removed>(context, memory),
                                                            map_hash<AdapterMapSurface::Modified>(context, memory));
            }

            [[nodiscard]] static bool delta_equals(const void *context, const void *lhs, const void *rhs) noexcept
            {
                return set_equals<AdapterSetSurface::Removed>(context, lhs, rhs) &&
                       map_equals<AdapterMapSurface::Modified>(context, lhs, rhs);
            }

            [[nodiscard]] static std::partial_ordering delta_compare(const void *context,
                                                                     const void *lhs,
                                                                     const void *rhs) noexcept
            {
                if (const auto order = value_ops_detail::null_order(lhs, rhs)) { return *order; }
                if (const auto removed_order = set_compare<AdapterSetSurface::Removed>(context, lhs, rhs);
                    removed_order != 0)
                {
                    return removed_order;
                }
                return map_compare<AdapterMapSurface::Modified>(context, lhs, rhs);
            }

            [[nodiscard]] static std::string delta_to_string(const void *context, const void *memory)
            {
                return fmt::format("{{'removed': {}, 'modified': {}}}",
                                   set_to_string<AdapterSetSurface::Removed>(context, memory),
                                   map_to_string<AdapterMapSurface::Modified>(context, memory));
            }

            static void delta_copy_construct_view(const void *context,
                                                  const ValueTypeRef &binding,
                                                  void *dst,
                                                  const void *memory)
            {
                const auto &plan = binding.checked_plan();
                auto removed     = Value{ValueView{delta_element_binding(context, memory, 0), memory}};
                auto modified    = Value{ValueView{delta_element_binding(context, memory, 1), memory}};
                BundleBuilder builder{binding};
                builder.set(0, removed.view());
                builder.set(1, modified.view());
                Value bundle = builder.build();
                plan.copy_construct(dst, bundle.view().data());
            }

            static void delta_copy_assign_view(const void *context,
                                               const ValueTypeRef &binding,
                                               void *dst,
                                               const void *memory)
            {
                const auto &plan = binding.checked_plan();
                auto removed     = Value{ValueView{delta_element_binding(context, memory, 0), memory}};
                auto modified    = Value{ValueView{delta_element_binding(context, memory, 1), memory}};
                BundleBuilder builder{binding};
                builder.set(0, removed.view());
                builder.set(1, modified.view());
                Value bundle = builder.build();
                plan.copy_assign(dst, bundle.view().data());
            }

            // Key-set delta bundle {added, removed}
            [[nodiscard]] static const void *key_set_delta_element_at(const void *, const void *memory, std::size_t i)
            {
                if (i >= 2) { throw std::out_of_range("KeyAdaptingTSD key-set delta field index out of range"); }
                return memory;
            }

            [[nodiscard]] static ValueTypeRef key_set_delta_element_binding(const void *context,
                                                                            const void *,
                                                                            std::size_t index) noexcept
            {
                const auto *state = ctx(context);
                if (index == 0) { return state->added_set_binding; }
                if (index == 1) { return state->key_set_removed_set_binding; }
                return {};
            }

            [[nodiscard]] static ValueView key_set_delta_projector(const void *context,
                                                                   const void *memory,
                                                                   std::size_t index)
            {
                return ValueView{key_set_delta_element_binding(context, memory, index),
                                 key_set_delta_element_at(context, memory, index)};
            }

            [[nodiscard]] static Range<ValueView> key_set_delta_range(const void *context, const void *memory)
            {
                return Range<ValueView>{.context   = context,
                                        .memory    = memory,
                                        .limit     = 2,
                                        .predicate = nullptr,
                                        .projector = &key_set_delta_projector};
            }

            [[nodiscard]] static std::size_t key_set_delta_hash(const void *context, const void *memory)
            {
                return container_ops_detail::composite_hash(
                    set_hash<AdapterSetSurface::Added, true>(context, memory),
                    set_hash<AdapterSetSurface::Removed, true>(context, memory));
            }

            [[nodiscard]] static bool key_set_delta_equals(const void *context,
                                                           const void *lhs,
                                                           const void *rhs) noexcept
            {
                return set_equals<AdapterSetSurface::Added, true>(context, lhs, rhs) &&
                       set_equals<AdapterSetSurface::Removed, true>(context, lhs, rhs);
            }

            [[nodiscard]] static std::partial_ordering key_set_delta_compare(const void *context,
                                                                             const void *lhs,
                                                                             const void *rhs) noexcept
            {
                if (const auto order = value_ops_detail::null_order(lhs, rhs)) { return *order; }
                if (const auto added_order = set_compare<AdapterSetSurface::Added, true>(context, lhs, rhs);
                    added_order != 0)
                {
                    return added_order;
                }
                return set_compare<AdapterSetSurface::Removed, true>(context, lhs, rhs);
            }

            [[nodiscard]] static std::string key_set_delta_to_string(const void *context, const void *memory)
            {
                return fmt::format("{{'added': {}, 'removed': {}}}",
                                   set_to_string<AdapterSetSurface::Added, true>(context, memory),
                                   set_to_string<AdapterSetSurface::Removed, true>(context, memory));
            }

            static void key_set_delta_copy_construct_view(const void *context,
                                                          const ValueTypeRef &binding,
                                                          void *dst,
                                                          const void *memory)
            {
                const auto &plan = binding.checked_plan();
                auto added       = Value{ValueView{key_set_delta_element_binding(context, memory, 0), memory}};
                auto removed     = Value{ValueView{key_set_delta_element_binding(context, memory, 1), memory}};
                BundleBuilder builder{binding};
                builder.set(0, added.view());
                builder.set(1, removed.view());
                Value bundle = builder.build();
                plan.copy_construct(dst, bundle.view().data());
            }

            static void key_set_delta_copy_assign_view(const void *context,
                                                       const ValueTypeRef &binding,
                                                       void *dst,
                                                       const void *memory)
            {
                const auto &plan = binding.checked_plan();
                auto added       = Value{ValueView{key_set_delta_element_binding(context, memory, 0), memory}};
                auto removed     = Value{ValueView{key_set_delta_element_binding(context, memory, 1), memory}};
                BundleBuilder builder{binding};
                builder.set(0, added.view());
                builder.set(1, removed.view());
                Value bundle = builder.build();
                plan.copy_assign(dst, bundle.view().data());
            }
        };

        [[nodiscard]] TypeSystemRecursiveMutex &key_adapter_context_mutex() noexcept
        {
            static TypeSystemRecursiveMutex mutex;
            return mutex;
        }

        [[nodiscard]] std::unordered_map<TSSKeyAdapterContextKey,
                                         std::unique_ptr<TSSKeyAdapterContext>,
                                         TSSKeyAdapterContextKeyHash> &
        tss_key_adapter_contexts()
        {
            static std::unordered_map<TSSKeyAdapterContextKey, std::unique_ptr<TSSKeyAdapterContext>,
                                      TSSKeyAdapterContextKeyHash>
                contexts;
            return contexts;
        }

        [[nodiscard]] std::unordered_map<TSDKeyAdapterContextKey,
                                         std::unique_ptr<TSDKeyAdapterContext>,
                                         TSDKeyAdapterContextKeyHash> &
        tsd_key_adapter_contexts()
        {
            static std::unordered_map<TSDKeyAdapterContextKey, std::unique_ptr<TSDKeyAdapterContext>,
                                      TSDKeyAdapterContextKeyHash>
                contexts;
            return contexts;
        }

        [[nodiscard]] const TSSKeyAdapterContext &tss_key_adapter_context_for(const TSValueTypeMetaData &schema,
                                                                              ValueTypeRef               key_binding,
                                                                              TypeRole                   role)
        {
            std::lock_guard lock(key_adapter_context_mutex());
            const TSSKeyAdapterContextKey key{&schema, key_binding, role};
            auto &contexts = tss_key_adapter_contexts();
            if (const auto it = contexts.find(key); it != contexts.end()) { return *it->second; }
            auto [it, inserted] = contexts.emplace(key, std::make_unique<TSSKeyAdapterContext>(schema, key_binding, role));
            return *it->second;
        }

        [[nodiscard]] const TSDKeyAdapterContext &tsd_key_adapter_context_for(const TSValueTypeMetaData &schema,
                                                                              TSRoleTypeRef              element_type,
                                                                              ValueTypeRef               key_binding,
                                                                              TypeRole                   role)
        {
            std::lock_guard lock(key_adapter_context_mutex());
            const TSDKeyAdapterContextKey key{&schema, key_binding, element_type, role};
            auto &contexts = tsd_key_adapter_contexts();
            if (const auto it = contexts.find(key); it != contexts.end()) { return *it->second; }
            auto [it, inserted] = contexts.emplace(
                key, std::make_unique<TSDKeyAdapterContext>(schema, key_binding, element_type, role));
            return *it->second;
        }
    }  // namespace

    // -- KeyAdaptingTSS methods --------------------------------------------------------------

    void KeyAdaptingTSS::SyncObserver::on_capacity(std::size_t old_capacity, std::size_t new_capacity)
    {
        owner_->key_adapter_.reserve(new_capacity);
        owner_->slot_observers_.notify_capacity(old_capacity, new_capacity);
    }

    void KeyAdaptingTSS::SyncObserver::on_insert(std::size_t slot)
    {
        owner_->key_adapter_.invalidate_slot(slot);
        detail::SlotInsertDispatch::forward(owner_->slot_observers_, this, slot);
    }

    void KeyAdaptingTSS::SyncObserver::on_remove(std::size_t slot)
    {
        owner_->slot_observers_.notify_remove(slot);
    }

    void KeyAdaptingTSS::SyncObserver::on_erase(std::size_t slot)
    {
        owner_->slot_observers_.notify_erase(slot);
        owner_->key_adapter_.invalidate_slot(slot);
    }

    void KeyAdaptingTSS::SyncObserver::on_clear()
    {
        owner_->slot_observers_.notify_clear();
        owner_->key_adapter_.clear();
    }

    void KeyAdaptingTSS::SyncObserver::notify(DateTime modified_time)
    {
        // The source already coalesced this notification. A read may have
        // mirrored its clock before this observer runs.
        if (modified_time != MIN_DT)
        {
            owner_->tracking_.last_modified_time = modified_time;
            owner_->tracking_.observers.notify(modified_time);
        }
    }

    void KeyAdaptingTSS::SyncObserver::keys_replaced(DateTime modified_time)
    {
        if (modified_time != MIN_DT) { owner_->tracking_.observers.notify_keys(modified_time); }
    }

    void KeyAdaptingTSS::SyncObserver::key_modified(const ValueView &key, DateTime modified_time)
    {
        if (modified_time == MIN_DT) { return; }
        ConvertedKeyView converted;
        if (owner_->key_adapter_.convert_notification(converted, key))
        {
            owner_->tracking_.observers.notify_key(converted.view, modified_time);
        }
    }

    void KeyAdaptingTSS::SyncObserver::source_invalidated(const TSDataTracking *source) noexcept
    {
        owner_->on_source_invalidated(source);
    }

    KeyAdaptingTSS::KeyAdaptingTSS() noexcept : sync_(*this) {}

    // Restores and cancelled key changes can reset clocks without publishing.
    // Mirror the source on reads, keeping the adapter's own observers and parent.
    static void mirror_clock(TSDataTracking &target, const TSDataTracking &source) noexcept
    {
        target.last_modified_time = source.last_modified_time;
        target.last_empty_delta_time = source.last_empty_delta_time;
    }

    const TSDataTracking &KeyAdaptingTSS::tracking() const noexcept
    {
        if (source_available()) { mirror_clock(tracking_, source_set().base().tracking()); }
        return tracking_;
    }

    const TSDataTracking &KeyAdaptingTSD::tracking() const noexcept
    {
        if (source_available()) { mirror_clock(tracking_, source_dict().base().tracking()); }
        return tracking_;
    }

    const TSDataTracking &KeyAdaptingTSD::key_set_tracking() const noexcept
    {
        if (source_available()) { mirror_clock(key_set_tracking_, source_dict().key_set().base().tracking()); }
        return key_set_tracking_;
    }

    KeyAdaptingTSS::~KeyAdaptingTSS()
    {
        stop();
    }

    void KeyAdaptingTSS::bind(TSRoleTypeRef self_type, const TSSDataView &source)
    {
        if (!self_type || source.schema() == nullptr || source.schema()->kind != TSTypeKind::TSS)
        {
            throw std::invalid_argument("KeyAdaptingTSS::bind requires a TSS source view");
        }
        const bool same_source = self_type_ == self_type &&
                                 source_storage_.storage_type() == source.base().storage_type() &&
                                 source_storage_.data() == source.base().data();
        if (same_source && subscribed_) { return; }

        unsubscribe_source(false);
        self_type_      = self_type;
        source_storage_ = TSSDataStorageRef{source.base().storage_ref(), TSTypeKind::TSS};
        const auto *self_layout = static_cast<const TSSDataLayout *>(
            self_type.ops_ref().layout_impl(self_type.ops_ref().context));
        key_adapter_.bind(source.layout().key_binding, self_layout->key_binding, source.slot_capacity());

        auto rollback = make_scope_exit([&]() noexcept {
            unsubscribe_source(false);
            source_storage_.reset();
            key_adapter_.reset();
        });
        subscribe_source();
        tracking_.last_modified_time = source.last_modified_time();
        rollback.release();
    }

    void KeyAdaptingTSS::subscribe_source()
    {
        if (subscribed_ || !source_storage_.valid()) { return; }
        auto source = source_set();
        source.subscribe_slot_observer(&sync_);
        auto undo_slots = make_scope_exit([&]() noexcept { source.unsubscribe_slot_observer(&sync_); });
        source.base().subscribe_key_relay(&sync_);
        auto undo_keys = make_scope_exit([&]() noexcept { source.base().unsubscribe_key_relay(&sync_); });
        source.subscribe(&sync_);
        undo_keys.release();
        undo_slots.release();
        subscribed_ = true;
    }

    void KeyAdaptingTSS::unsubscribe_source(bool strict) noexcept
    {
        if (!subscribed_) { return; }
        subscribed_ = false;
        if (!source_storage_.valid()) { return; }
        static_cast<void>(fallback_on_exception(false, [&] {
            auto source = source_set();
            if (strict || source.base().tracking().observers.contains(&sync_)) { source.unsubscribe(&sync_); }
            source.base().unsubscribe_key_relay(&sync_);
            source.unsubscribe_slot_observer(&sync_);
            return true;
        }));
    }

    void KeyAdaptingTSS::on_source_invalidated(const TSDataTracking *source) noexcept
    {
        if (!source_storage_.valid()) { return; }
        const auto current = source_set();
        if (source != nullptr && &current.base().tracking() != source) { return; }
        subscribed_ = false;
        static_cast<void>(fallback_on_exception(false, [&] {
            current.base().unsubscribe_key_relay(&sync_);
            current.unsubscribe_slot_observer(&sync_);
            return true;
        }));
        source_storage_.reset();
        key_adapter_.clear();
        tracking_.observers.invalidate(&tracking_);
        tracking_.last_modified_time    = MIN_DT;
        tracking_.last_empty_delta_time = MIN_DT;
    }

    void KeyAdaptingTSS::stop() noexcept
    {
        unsubscribe_source(false);
        source_storage_.reset();
        key_adapter_.reset();
    }

    TSSDataView KeyAdaptingTSS::source_set() const
    {
        if (!source_storage_.valid()) { throw std::logic_error("KeyAdaptingTSS is not bound"); }
        TSDataView view{source_storage_.storage_ref()};
        return view.as_set();
    }

    void KeyAdaptingTSS::subscribe_slot_observer(SlotObserver *observer)
    {
        slot_observers_.add(observer);
    }

    void KeyAdaptingTSS::unsubscribe_slot_observer(SlotObserver *observer)
    {
        slot_observers_.remove(observer);
    }

    DynamicStorageMetrics KeyAdaptingTSS::dynamic_storage_metrics() const noexcept
    {
        return key_adapter_.dynamic_storage_metrics() + slot_observers_.dynamic_storage_metrics();
    }

    // -- KeyAdaptingTSD methods --------------------------------------------------------------

    void KeyAdaptingTSD::RootObserver::notify(DateTime modified_time)
    {
        // The source already coalesced this notification. A read may have
        // mirrored its clock before this observer runs.
        if (modified_time != MIN_DT)
        {
            owner_->tracking_.last_modified_time = modified_time;
            owner_->tracking_.observers.notify(modified_time);
        }
    }

    void KeyAdaptingTSD::RootObserver::source_invalidated(const TSDataTracking *source) noexcept
    {
        owner_->on_source_invalidated(source);
    }

    void KeyAdaptingTSD::KeySetObserver::on_capacity(std::size_t old_capacity, std::size_t new_capacity)
    {
        owner_->key_adapter_.reserve(new_capacity);
        owner_->slot_observers_.notify_capacity(old_capacity, new_capacity);
    }

    void KeyAdaptingTSD::KeySetObserver::on_insert(std::size_t slot)
    {
        owner_->key_adapter_.invalidate_slot(slot);
        detail::SlotInsertDispatch::forward(owner_->slot_observers_, this, slot);
    }

    void KeyAdaptingTSD::KeySetObserver::on_remove(std::size_t slot)
    {
        owner_->slot_observers_.notify_remove(slot);
    }

    void KeyAdaptingTSD::KeySetObserver::on_erase(std::size_t slot)
    {
        owner_->slot_observers_.notify_erase(slot);
        owner_->key_adapter_.invalidate_slot(slot);
    }

    void KeyAdaptingTSD::KeySetObserver::on_clear()
    {
        owner_->slot_observers_.notify_clear();
        owner_->key_adapter_.clear();
    }

    void KeyAdaptingTSD::KeySetObserver::notify(DateTime modified_time)
    {
        // The source already coalesced this notification. A read may have
        // mirrored its clock before this observer runs.
        if (modified_time != MIN_DT)
        {
            owner_->key_set_tracking_.last_modified_time = modified_time;
            owner_->key_set_tracking_.observers.notify(modified_time);
        }
    }

    void KeyAdaptingTSD::KeySetObserver::keys_replaced(DateTime modified_time)
    {
        if (modified_time != MIN_DT) { owner_->key_set_tracking_.observers.notify_keys(modified_time); }
    }

    void KeyAdaptingTSD::KeySetObserver::key_modified(const ValueView &key, DateTime modified_time)
    {
        if (modified_time == MIN_DT) { return; }
        ConvertedKeyView converted;
        if (owner_->key_adapter_.convert_notification(converted, key))
        {
            owner_->key_set_tracking_.observers.notify_key(converted.view, modified_time);
        }
    }

    void KeyAdaptingTSD::KeySetObserver::source_invalidated(const TSDataTracking *source) noexcept
    {
        owner_->on_source_invalidated(source);
    }

    KeyAdaptingTSD::KeyAdaptingTSD() noexcept : root_sync_(*this), key_set_sync_(*this) {}

    KeyAdaptingTSD::~KeyAdaptingTSD()
    {
        stop();
    }

    void KeyAdaptingTSD::bind(TSRoleTypeRef self_type, const TSDDataView &source)
    {
        if (!self_type || source.schema() == nullptr || source.schema()->kind != TSTypeKind::TSD)
        {
            throw std::invalid_argument("KeyAdaptingTSD::bind requires a TSD source view");
        }
        const bool same_source = self_type_ == self_type &&
                                 source_storage_.storage_type() == source.base().storage_type() &&
                                 source_storage_.data() == source.base().data();
        if (same_source && subscribed_) { return; }

        unsubscribe_source(false);
        self_type_      = self_type;
        source_storage_ = TSDDataStorageRef{source.base().storage_ref(), TSTypeKind::TSD};
        const auto *self_layout = static_cast<const TSDDataLayout *>(
            self_type.ops_ref().layout_impl(self_type.ops_ref().context));
        key_adapter_.bind(source.layout().key_binding, self_layout->key_binding, source.slot_capacity());

        auto rollback = make_scope_exit([&]() noexcept {
            unsubscribe_source(false);
            source_storage_.reset();
            key_adapter_.reset();
        });
        subscribe_source();
        tracking_.last_modified_time         = source.last_modified_time();
        key_set_tracking_.last_modified_time = source.key_set().last_modified_time();
        rollback.release();
    }

    void KeyAdaptingTSD::subscribe_source()
    {
        if (subscribed_ || !source_storage_.valid()) { return; }
        auto dict = source_dict();
        auto ks   = dict.key_set();
        ks.subscribe_slot_observer(&key_set_sync_);
        auto undo_slots = make_scope_exit([&]() noexcept { ks.unsubscribe_slot_observer(&key_set_sync_); });
        ks.base().subscribe_key_relay(&key_set_sync_);
        auto undo_keys = make_scope_exit([&]() noexcept { ks.base().unsubscribe_key_relay(&key_set_sync_); });
        ks.subscribe(&key_set_sync_);
        auto undo_ks = make_scope_exit([&]() noexcept { ks.unsubscribe(&key_set_sync_); });
        dict.subscribe(&root_sync_);
        undo_ks.release();
        undo_keys.release();
        undo_slots.release();
        subscribed_ = true;
    }

    void KeyAdaptingTSD::unsubscribe_source(bool strict) noexcept
    {
        if (!subscribed_) { return; }
        subscribed_ = false;
        if (!source_storage_.valid()) { return; }
        static_cast<void>(fallback_on_exception(false, [&] {
            auto dict = source_dict();
            auto ks   = dict.key_set();
            if (strict || dict.base().tracking().observers.contains(&root_sync_)) { dict.unsubscribe(&root_sync_); }
            if (strict || ks.base().tracking().observers.contains(&key_set_sync_)) { ks.unsubscribe(&key_set_sync_); }
            ks.base().unsubscribe_key_relay(&key_set_sync_);
            ks.unsubscribe_slot_observer(&key_set_sync_);
            return true;
        }));
    }

    void KeyAdaptingTSD::on_source_invalidated(const TSDataTracking *source) noexcept
    {
        if (!source_storage_.valid()) { return; }
        const auto dict = source_dict();
        const auto ks   = dict.key_set();
        const bool from_root    = source == nullptr || &dict.base().tracking() == source;
        const bool from_key_set = source != nullptr && &ks.base().tracking() == source;
        if (!from_root && !from_key_set) { return; }
        subscribed_ = false;
        static_cast<void>(fallback_on_exception(false, [&] {
            if (!from_root && dict.base().tracking().observers.contains(&root_sync_)) { dict.unsubscribe(&root_sync_); }
            if (!from_key_set && ks.base().tracking().observers.contains(&key_set_sync_))
            {
                ks.unsubscribe(&key_set_sync_);
            }
            ks.base().unsubscribe_key_relay(&key_set_sync_);
            ks.unsubscribe_slot_observer(&key_set_sync_);
            return true;
        }));
        source_storage_.reset();
        key_adapter_.clear();
        tracking_.observers.invalidate(&tracking_);
        key_set_tracking_.observers.invalidate(&key_set_tracking_);
        for (auto *record : {&tracking_, &key_set_tracking_})
        {
            record->last_modified_time    = MIN_DT;
            record->last_empty_delta_time = MIN_DT;
        }
    }

    void KeyAdaptingTSD::stop() noexcept
    {
        unsubscribe_source(false);
        source_storage_.reset();
        key_adapter_.reset();
    }

    TSDDataView KeyAdaptingTSD::source_dict() const
    {
        if (!source_storage_.valid()) { throw std::logic_error("KeyAdaptingTSD is not bound"); }
        TSDataView view{source_storage_.storage_ref()};
        return view.as_dict();
    }

    void KeyAdaptingTSD::subscribe_slot_observer(SlotObserver *observer)
    {
        slot_observers_.add(observer);
    }

    void KeyAdaptingTSD::unsubscribe_slot_observer(SlotObserver *observer)
    {
        slot_observers_.remove(observer);
    }

    DynamicStorageMetrics KeyAdaptingTSD::dynamic_storage_metrics() const noexcept
    {
        return key_adapter_.dynamic_storage_metrics() + slot_observers_.dynamic_storage_metrics();
    }

    // -- Public factories & binders ----------------------------------------------------------

    TSDataTypeRef tss_key_adapter_data_type_for(const TSValueTypeMetaData &schema, ValueTypeRef key_binding)
    {
        const auto &context = tss_key_adapter_context_for(schema, key_binding, TypeRole::Data);
        return TSDataTypeRef::checked(
            intern_ts_type(schema, TypeRole::Data, *context.plan, context.set_ops, "ts.tss.key_adapter.data"));
    }

    TSOutputTypeRef tss_key_adapter_output_type_for(const TSValueTypeMetaData &schema, ValueTypeRef key_binding)
    {
        const auto &context = tss_key_adapter_context_for(schema, key_binding, TypeRole::Output);
        return TSOutputTypeRef::checked(
            intern_ts_type(schema, TypeRole::Output, *context.plan, context.set_ops, "ts.tss.key_adapter.output"));
    }

    void bind_tss_key_adapter(const TSDataView &adapter, const TSSDataView &source)
    {
        if (!adapter.valid() || adapter.schema() == nullptr || adapter.schema()->kind != TSTypeKind::TSS)
        {
            throw std::invalid_argument("bind_tss_key_adapter requires a live TSS key adapter view");
        }
        if (adapter.storage_type().plan() != &MemoryUtils::plan_for<KeyAdaptingTSS>())
        {
            throw std::invalid_argument("bind_tss_key_adapter requires storage backed by KeyAdaptingTSS");
        }
        if (!key_schemas_storage_equivalent(tss_element_schema(source.schema()), tss_element_schema(adapter.schema())))
        {
            throw std::invalid_argument("bind_tss_key_adapter requires storage-equivalent TSS element schemas");
        }
        tss_adapter_storage(const_cast<void *>(adapter.data())).bind(adapter.storage_type(), source);
    }

    TSDataTypeRef tsd_key_adapter_data_type_for(const TSValueTypeMetaData &schema,
                                                TSRoleTypeRef              element_type,
                                                ValueTypeRef               key_binding)
    {
        const auto &context = tsd_key_adapter_context_for(schema, element_type, key_binding, TypeRole::Data);
        return TSDataTypeRef::checked(
            intern_ts_type(schema, TypeRole::Data, *context.plan, context.dict_ops, "ts.tsd.key_adapter.data"));
    }

    TSOutputTypeRef tsd_key_adapter_output_type_for(const TSValueTypeMetaData &schema,
                                                    TSRoleTypeRef              element_type,
                                                    ValueTypeRef               key_binding)
    {
        const auto &context = tsd_key_adapter_context_for(schema, element_type, key_binding, TypeRole::Output);
        return TSOutputTypeRef::checked(
            intern_ts_type(schema, TypeRole::Output, *context.plan, context.dict_ops, "ts.tsd.key_adapter.output"));
    }

    void bind_tsd_key_adapter(const TSDataView &adapter, const TSDDataView &source)
    {
        if (!adapter.valid() || adapter.schema() == nullptr || adapter.schema()->kind != TSTypeKind::TSD)
        {
            throw std::invalid_argument("bind_tsd_key_adapter requires a live TSD key adapter view");
        }
        if (adapter.storage_type().plan() != &MemoryUtils::plan_for<KeyAdaptingTSD>())
        {
            throw std::invalid_argument("bind_tsd_key_adapter requires storage backed by KeyAdaptingTSD");
        }
        if (source.schema() == nullptr || source.schema()->kind != TSTypeKind::TSD ||
            !key_schemas_storage_equivalent(source.schema()->key_type(), adapter.schema()->key_type()))
        {
            throw std::invalid_argument("bind_tsd_key_adapter requires storage-equivalent TSD key schemas");
        }
        tsd_adapter_storage(const_cast<void *>(adapter.data())).bind(adapter.storage_type(), source);
    }

    void clear_key_adapter_contexts() noexcept
    {
        std::lock_guard lock(key_adapter_context_mutex());
        tss_key_adapter_contexts().clear();
        tsd_key_adapter_contexts().clear();
    }

    // -- RFC 0035 seams for ts_data_structured_conversions.cpp -------------------------------
    namespace ts_data_seams
    {
        const TSSDataLayout &key_adapter_set_layout(const void *context) noexcept
        {
            return static_cast<const TSSKeyAdapterContext *>(context)->layout;
        }

        const TSDataTracking &key_adapter_set_tracking(const void *memory) noexcept
        {
            return tss_adapter_storage(memory).tracking();
        }

        ValueTypeRef key_adapter_set_added_binding(const void *context) noexcept
        {
            return static_cast<const TSSKeyAdapterContext *>(context)->added_set_binding;
        }

        ValueTypeRef key_adapter_set_removed_binding(const void *context) noexcept
        {
            return static_cast<const TSSKeyAdapterContext *>(context)->removed_set_binding;
        }

        template <SetSurface Surface>
        Range<ValueView> key_adapter_set_keys(const void *context, const void *memory)
        {
            if constexpr (Surface == SetSurface::live)
            {
                return TSSKeyAdapterContext::set_range<AdapterSetSurface::Live>(context, memory);
            }
            else if constexpr (Surface == SetSurface::added)
            {
                return TSSKeyAdapterContext::set_range<AdapterSetSurface::Added>(context, memory);
            }
            else
            {
                return TSSKeyAdapterContext::set_range<AdapterSetSurface::Removed>(context, memory);
            }
        }

        template Range<ValueView> key_adapter_set_keys<SetSurface::live>(const void *, const void *);
        template Range<ValueView> key_adapter_set_keys<SetSurface::added>(const void *, const void *);
        template Range<ValueView> key_adapter_set_keys<SetSurface::removed>(const void *, const void *);

        const TSDDataLayout &key_adapter_dict_layout(const void *context) noexcept
        {
            return static_cast<const TSDKeyAdapterContext *>(context)->layout;
        }

        const TSDataTracking &key_adapter_dict_tracking(const void *memory) noexcept
        {
            return tsd_adapter_storage(memory).tracking();
        }

        const TSDataTracking &key_adapter_dict_key_set_tracking(const void *memory) noexcept
        {
            return tsd_adapter_storage(memory).key_set_tracking();
        }

        ValueTypeRef key_adapter_dict_removed_binding(const void *context) noexcept
        {
            return static_cast<const TSDKeyAdapterContext *>(context)->removed_set_binding;
        }

        ValueTypeRef key_adapter_dict_modified_binding(const void *context) noexcept
        {
            return static_cast<const TSDKeyAdapterContext *>(context)->modified_map_binding;
        }

        std::size_t key_adapter_dict_slot_capacity(const void *memory)
        {
            return TSDKeyAdapterContext::slot_capacity(nullptr, memory);
        }

        bool key_adapter_dict_slot_live(const void *memory, std::size_t slot)
        {
            return TSDKeyAdapterContext::slot_live(nullptr, memory, slot);
        }

        bool key_adapter_dict_slot_in_modified_map(const void *context, const void *memory, std::size_t slot)
        {
            return TSDKeyAdapterContext::map_slot_in_surface<AdapterMapSurface::Modified>(context, memory, slot);
        }

        ValueView key_adapter_dict_key_at_slot(const void *context, const void *memory, std::size_t slot)
        {
            return TSDKeyAdapterContext::key_at_slot(context, memory, slot);
        }

        TSDataView key_adapter_dict_child_at_slot(const void *memory, std::size_t slot)
        {
            return tsd_adapter_storage(memory).source_dict().at_slot(slot);
        }

        template <SetSurface Surface>
        Range<ValueView> key_adapter_dict_keys(const void *context, const void *memory)
        {
            if constexpr (Surface == SetSurface::live)
            {
                return TSDKeyAdapterContext::set_range<AdapterSetSurface::Live>(context, memory);
            }
            else if constexpr (Surface == SetSurface::added)
            {
                return TSDKeyAdapterContext::set_range<AdapterSetSurface::Added>(context, memory);
            }
            else
            {
                return TSDKeyAdapterContext::set_range<AdapterSetSurface::Removed>(context, memory);
            }
        }

        template Range<ValueView> key_adapter_dict_keys<SetSurface::live>(const void *, const void *);
        template Range<ValueView> key_adapter_dict_keys<SetSurface::added>(const void *, const void *);
        template Range<ValueView> key_adapter_dict_keys<SetSurface::removed>(const void *, const void *);

        template <SetSurface Surface>
        Range<ValueView> key_adapter_dict_membership_keys(const void *context, const void *memory)
        {
            if constexpr (Surface == SetSurface::live)
            {
                return TSDKeyAdapterContext::set_range<AdapterSetSurface::Live, true>(context, memory);
            }
            else if constexpr (Surface == SetSurface::added)
            {
                return TSDKeyAdapterContext::set_range<AdapterSetSurface::Added, true>(context, memory);
            }
            else
            {
                return TSDKeyAdapterContext::set_range<AdapterSetSurface::Removed, true>(context, memory);
            }
        }

        template Range<ValueView> key_adapter_dict_membership_keys<SetSurface::live>(const void *, const void *);
        template Range<ValueView> key_adapter_dict_membership_keys<SetSurface::added>(const void *, const void *);
        template Range<ValueView> key_adapter_dict_membership_keys<SetSurface::removed>(const void *, const void *);

        template <MapSurface Surface>
        KeyValueRange<ValueView, ValueView> key_adapter_dict_map_entries(const void *context, const void *memory)
        {
            if constexpr (Surface == MapSurface::live)
            {
                return TSDKeyAdapterContext::map_kv_range<AdapterMapSurface::Live>(context, memory);
            }
            else
            {
                return TSDKeyAdapterContext::map_kv_range<AdapterMapSurface::Modified>(context, memory);
            }
        }

        template KeyValueRange<ValueView, ValueView> key_adapter_dict_map_entries<MapSurface::live>(const void *,
                                                                                                    const void *);
        template KeyValueRange<ValueView, ValueView> key_adapter_dict_map_entries<MapSurface::modified>(const void *,
                                                                                                        const void *);
    }  // namespace ts_data_seams
}  // namespace hgraph
