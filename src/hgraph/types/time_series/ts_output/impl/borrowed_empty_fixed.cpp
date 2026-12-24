#include "../borrowed_empty_fixed.h"

#include "../../../metadata/detail/list_delta_projection.h"
#include "../../../metadata/detail/current_delta_projection.h"

#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/time_series/ts_data/base_view.h>
#include <hgraph/types/time_series/ts_data/impl/current_state_ops.h>
#include <hgraph/types/value/value.h>

#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <unordered_map>

namespace hgraph::detail
{
    namespace
    {
        [[nodiscard]] bool is_empty_fixed_schema(const TSValueTypeMetaData *schema) noexcept
        {
            if (schema == nullptr) { return false; }
            if (schema->kind == TSTypeKind::TSB) { return schema->field_count() == 0; }
            return schema->kind == TSTypeKind::TSL && !schema->is_unbounded_tsl() && schema->fixed_size() == 0;
        }

        [[nodiscard]] PyNewRef empty_owning_value_to_python(ValueTypeRef owning)
        {
            const Value empty{owning};
            const auto &table = empty.binding().ops_ref();
            if (table.to_python_impl == nullptr)
            {
                throw std::logic_error("empty fixed value has no Python conversion");
            }
            return table.to_python_impl(table.context, empty.view().data());
        }

        void copy_assign_empty_value(const ValueTypeRef &binding, void *dst)
        {
            const Value empty{binding};
            binding.ops_ref().copy_assign_from(binding, dst, empty.view().binding(), empty.view().data());
        }

        // Immutable representation selected at binding time. The adapted
        // fixed-empty TSL or zero-field TSB borrows the original TSData
        // address, sharing its clock and observer set without allocating
        // payload storage or subscribing an adapter observer.
        struct BorrowedEmptyFixedType
        {
            TSRoleTypeRef              source;
            const TSValueTypeMetaData *requested_schema{nullptr};
            bool                       bundle{false};
            MemoryUtils::StoragePlan   plan{};
            ValueTypeRef               owning_value;
            ValueTypeRef               owning_delta;
            IndexedValueOps            value_ops{};
            ValueTypeRef               value_type;
            IndexedValueOps            delta_bundle_ops{};
            ValueTypeRef               ordinal_key_binding;
            ValueTypeRef               delta_map_value_binding;
            ValueTypeRef               delta_map_owning_binding;
            ValueTypeRef               removed_owned_binding;
            SetValueOps                delta_key_set_ops{};
            ValueTypeRef               delta_key_set_binding;
            MapValueOps                delta_map_ops{};
            ValueTypeRef               modified_map_binding;
            SetValueOps                removed_set_ops{};
            ValueTypeRef               removed_set_binding;
            IndexedValueOps            list_delta_bundle_ops{};
            ValueTypeRef               delta_type;
            FixedTSBDataLayout         bundle_layout{};
            FixedTSLDataLayout         list_layout{};
            IndexedTSDataOps           ops{};
            ts_data_detail::CurrentDeltaProjection current_delta{};
            TSRoleTypeRef              type;

            static const BorrowedEmptyFixedType &self(const void *context) noexcept
            {
                return *static_cast<const BorrowedEmptyFixedType *>(context);
            }

            TSDataView source_view(const void *memory) const noexcept { return TSDataView{source, memory}; }

            // ListDeltaProjection layout contract (always empty).
            [[nodiscard]] std::size_t candidate_count(const void *) const noexcept { return 0; }
            [[nodiscard]] std::size_t candidate(const void *, std::size_t) const noexcept { return 0; }
            [[nodiscard]] bool        is_removed(const void *, std::size_t) const noexcept { return false; }
            [[nodiscard]] const std::int64_t &index_key(const void *, std::size_t) const noexcept
            {
                static constexpr std::int64_t zero = 0;
                return zero;
            }
            [[nodiscard]] const void *changed_size(const void *) const noexcept { return nullptr; }
            [[nodiscard]] ValueTypeRef canonical_delta() const noexcept { return owning_delta; }

            static void configure_empty_indexed_ops(IndexedValueOps &target,
                                                    const BorrowedEmptyFixedType *context,
                                                    ValueTypeRef (*owning_fn)(const void *, ValueTypeRef))
            {
                target.kind            = ValueOpsKind::Indexed;
                target.context         = context;
                target.allows_mutation = false;
                target.size            = [](const void *, const void *) noexcept { return std::size_t{0}; };
                target.element_at      = [](const void *, const void *, std::size_t) -> const void * {
                    throw std::out_of_range("empty fixed value index out of range");
                };
                target.element_binding = [](const void *, const void *, std::size_t) noexcept -> ValueTypeRef {
                    return {};
                };
                target.make_range = [](const void *c, const void *m) {
                    return Range<ValueView>{.context = c, .memory = m, .limit = 0, .predicate = nullptr,
                                            .projector = nullptr};
                };
                target.hash_impl   = [](const void *, const void *) noexcept { return std::size_t{0}; };
                target.equals_impl = [](const void *, const void *lhs, const void *rhs) noexcept {
                    return lhs == rhs || (lhs != nullptr && rhs != nullptr);
                };
                target.compare_impl = [](const void *, const void *lhs, const void *rhs) noexcept {
                    return (lhs == rhs || (lhs != nullptr && rhs != nullptr))
                               ? std::partial_ordering::equivalent
                               : std::partial_ordering::unordered;
                };
                target.owning_type_impl = owning_fn;
                target.to_string_impl   = [](const void *c, const void *) {
                    const Value empty{self(c).owning_value};
                    return empty.to_string();
                };
                target.to_python_impl = [](const void *c, const void *) {
                    return empty_owning_value_to_python(self(c).owning_value);
                };
                target.copy_construct_view_impl = [](const void *, const ValueTypeRef &binding, void *dst,
                                                     const void *) {
                    binding.default_construct_at(dst);
                };
                target.copy_assign_view_impl = [](const void *, const ValueTypeRef &binding, void *dst,
                                                  const void *) {
                    copy_assign_empty_value(binding, dst);
                };
            }

            BorrowedEmptyFixedType(TSRoleTypeRef source_type, const TSValueTypeMetaData &requested,
                                   ValueTypeRef owning_val, ValueTypeRef owning_del)
                : source{source_type}, requested_schema{&requested}, bundle{requested.kind == TSTypeKind::TSB},
                  owning_value{owning_val}, owning_delta{owning_del}
            {
                plan.layout = source.checked_plan().layout;

                configure_empty_indexed_ops(
                    value_ops, this, [](const void *c, ValueTypeRef) { return self(c).owning_value; });
                value_type = intern_value_type(*requested.value_schema, plan, value_ops);
                register_value_owning_type(value_type, owning_value);

                if (bundle)
                {
                    configure_empty_indexed_ops(
                        delta_bundle_ops, this, [](const void *c, ValueTypeRef) { return self(c).owning_delta; });
                    delta_bundle_ops.to_string_impl = [](const void *c, const void *) {
                        const Value empty{self(c).owning_delta};
                        return empty.to_string();
                    };
                    delta_bundle_ops.to_python_impl = [](const void *c, const void *) {
                        return empty_owning_value_to_python(self(c).owning_delta);
                    };
                    delta_type = intern_value_type(*requested.delta_value_schema, plan, delta_bundle_ops);
                    register_value_owning_type(delta_type, owning_delta);
                }
                else
                {
                    const auto *removed_schema = requested.delta_value_schema->fields[0].type;
                    const auto *map_schema     = requested.delta_value_schema->fields[1].type;
                    ordinal_key_binding        = ValuePlanFactory::instance().type_for(map_schema->key_type);
                    delta_map_value_binding    = ValuePlanFactory::instance().type_for(map_schema->element_type);
                    delta_map_owning_binding   = ts_data_detail::canonical_value_binding_for(map_schema);
                    removed_owned_binding      = ValuePlanFactory::instance().type_for(removed_schema);

                    delta_key_set_ops.kind            = ValueOpsKind::Set;
                    delta_key_set_ops.context         = this;
                    delta_key_set_ops.allows_mutation = false;
                    delta_key_set_ops.size            = [](const void *, const void *) noexcept { return std::size_t{0}; };
                    delta_key_set_ops.element_at      = [](const void *, const void *, std::size_t) -> const void * {
                        throw std::out_of_range("empty list delta key set index out of range");
                    };
                    delta_key_set_ops.element_binding = [](const void *c, const void *, std::size_t) noexcept {
                        return self(c).ordinal_key_binding;
                    };
                    delta_key_set_ops.make_range = [](const void *c, const void *m) {
                        return Range<ValueView>{.context = c, .memory = m, .limit = 0, .predicate = nullptr,
                                                .projector = nullptr};
                    };
                    delta_key_set_ops.contains     = [](const void *, const void *, const void *) noexcept { return false; };
                    delta_key_set_ops.hash_impl    = [](const void *, const void *) noexcept { return std::size_t{0}; };
                    delta_key_set_ops.equals_impl  = [](const void *, const void *lhs, const void *rhs) noexcept {
                        return lhs == rhs || (lhs != nullptr && rhs != nullptr);
                    };
                    delta_key_set_ops.compare_impl = [](const void *, const void *lhs, const void *rhs) noexcept {
                        return (lhs == rhs || (lhs != nullptr && rhs != nullptr))
                                   ? std::partial_ordering::equivalent
                                   : std::partial_ordering::unordered;
                    };
                    delta_key_set_ops.to_string_impl = [](const void *, const void *) { return std::string{"{}"}; };
                    delta_key_set_ops.to_python_impl = [](const void *c, const void *) {
                        return empty_owning_value_to_python(self(c).removed_owned_binding);
                    };
                    delta_key_set_ops.owning_type_impl = [](const void *c, ValueTypeRef) {
                        return self(c).removed_owned_binding;
                    };
                    delta_key_set_ops.copy_construct_view_impl = [](const void *, const ValueTypeRef &binding,
                                                                    void *dst, const void *) {
                        binding.default_construct_at(dst);
                    };
                    delta_key_set_ops.copy_assign_view_impl = [](const void *, const ValueTypeRef &binding,
                                                                 void *dst, const void *) {
                        copy_assign_empty_value(binding, dst);
                    };
                    const auto *key_set_schema = TypeRegistry::instance().set(map_schema->key_type);
                    delta_key_set_binding      = intern_value_type(*key_set_schema, plan, delta_key_set_ops);
                    register_value_owning_type(delta_key_set_binding, removed_owned_binding);

                    delta_map_ops.kind            = ValueOpsKind::Map;
                    delta_map_ops.context         = this;
                    delta_map_ops.allows_mutation = false;
                    delta_map_ops.size            = [](const void *, const void *) noexcept { return std::size_t{0}; };
                    delta_map_ops.element_at      = [](const void *, const void *, std::size_t) -> const void * {
                        throw std::out_of_range("empty list delta map index out of range");
                    };
                    delta_map_ops.element_binding = [](const void *c, const void *, std::size_t) noexcept {
                        return self(c).ordinal_key_binding;
                    };
                    delta_map_ops.make_range = [](const void *c, const void *m) {
                        return Range<ValueView>{.context = c, .memory = m, .limit = 0, .predicate = nullptr,
                                                .projector = nullptr};
                    };
                    delta_map_ops.contains       = [](const void *, const void *, const void *) noexcept { return false; };
                    delta_map_ops.value_at       = [](const void *, const void *, const void *) noexcept -> const void * {
                        return nullptr;
                    };
                    delta_map_ops.value_at_index = [](const void *, const void *, std::size_t) -> const void * {
                        throw std::out_of_range("empty list delta map value index out of range");
                    };
                    delta_map_ops.value_binding = [](const void *c, const void *) noexcept {
                        return self(c).delta_map_value_binding;
                    };
                    delta_map_ops.make_keys_range = [](const void *c, const void *m) {
                        return Range<ValueView>{.context = c, .memory = m, .limit = 0, .predicate = nullptr,
                                                .projector = nullptr};
                    };
                    delta_map_ops.make_values_range = [](const void *c, const void *m) {
                        return Range<ValueView>{.context = c, .memory = m, .limit = 0, .predicate = nullptr,
                                                .projector = nullptr};
                    };
                    delta_map_ops.make_kv_range = [](const void *, const void *) {
                        return KeyValueRange<ValueView, ValueView>{};
                    };
                    delta_map_ops.key_set = [](const void *c, ValueTypeRef, const void *m) {
                        return SetView{ValueView{self(c).delta_key_set_binding, m}};
                    };
                    delta_map_ops.hash_impl   = [](const void *, const void *) noexcept { return std::size_t{0}; };
                    delta_map_ops.equals_impl = [](const void *, const void *lhs, const void *rhs) noexcept {
                        return lhs == rhs || (lhs != nullptr && rhs != nullptr);
                    };
                    delta_map_ops.compare_impl = [](const void *, const void *lhs, const void *rhs) noexcept {
                        return (lhs == rhs || (lhs != nullptr && rhs != nullptr))
                                   ? std::partial_ordering::equivalent
                                   : std::partial_ordering::unordered;
                    };
                    delta_map_ops.to_string_impl = [](const void *, const void *) { return std::string{"{}"}; };
                    delta_map_ops.to_python_impl = [](const void *c, const void *) {
                        return empty_owning_value_to_python(self(c).delta_map_owning_binding);
                    };
                    delta_map_ops.owning_type_impl = [](const void *c, ValueTypeRef) {
                        return self(c).delta_map_owning_binding;
                    };
                    delta_map_ops.copy_construct_view_impl = [](const void *, const ValueTypeRef &binding, void *dst,
                                                                const void *) {
                        binding.default_construct_at(dst);
                    };
                    delta_map_ops.copy_assign_view_impl = [](const void *, const ValueTypeRef &binding, void *dst,
                                                             const void *) {
                        copy_assign_empty_value(binding, dst);
                    };
                    modified_map_binding = intern_value_type(*map_schema, plan, delta_map_ops);
                    register_value_owning_type(modified_map_binding, delta_map_owning_binding);

                    ts_data_plan_factory_detail::ListDeltaProjection<BorrowedEmptyFixedType>::configure(*this);
                    removed_set_binding = intern_value_type(*removed_schema, plan, removed_set_ops);
                    register_value_owning_type(removed_set_binding, removed_owned_binding);
                    delta_type = intern_value_type(*requested.delta_value_schema, plan, list_delta_bundle_ops);
                    register_value_owning_type(delta_type, owning_delta);
                }

                const auto tracking_offset =
                    source.ops_ref().layout_impl(source.ops_ref().context)->tracking_offset;
                auto &active_layout = bundle ? static_cast<TSDataLayout &>(bundle_layout)
                                             : static_cast<TSDataLayout &>(list_layout);
                active_layout.value_binding           = value_type;
                active_layout.delta_binding           = delta_type;
                active_layout.canonical_delta_binding = ts_data_detail::canonical_delta_binding_for(requested);
                active_layout.tracking_offset         = tracking_offset;
                list_layout.element_count             = 0;

                ops.context           = this;
                ops.kind              = requested.kind;
                ops.allows_mutation   = false;
                ops.inspection_ops    = &ts_data_detail::empty_inspection_ops();
                ops.current_state_ops = &ts_current_state_detail::current_state_ops_for(requested);
                ops.layout_impl       = [](const void *c) -> const TSDataLayout * {
                    const auto &state = self(c);
                    return state.bundle ? static_cast<const TSDataLayout *>(&state.bundle_layout)
                                        : static_cast<const TSDataLayout *>(&state.list_layout);
                };
                ops.tracking_impl = [](const void *c, const void *m) {
                    return &self(c).source_view(m).tracking();
                };
                // Subscriptions share the producer's observer set. Mutation of
                // values remains forbidden by allows_mutation=false.
                ops.mutable_tracking_impl = [](const void *c, void *m) {
                    const auto &source_ops = self(c).source.ops_ref();
                    return source_ops.mutable_tracking_impl(source_ops.context, m);
                };
                ops.has_current_value_impl = [](const void *c, const void *m) {
                    return self(c).source_view(m).has_current_value();
                };
                ops.all_valid_impl = [](const void *c, const void *m) {
                    return self(c).source_view(m).all_valid();
                };
                ops.value_view_impl = [](const void *c, const void *m) {
                    const auto &state = self(c);
                    return ValueView{state.value_type,
                                     state.source_view(m).has_current_value() ? m : nullptr};
                };
                ops.current_delta_view_impl = [](const void *c, const void *m) {
                    return self(c).current_delta.view(m);
                };
                ops.delta_view_impl = [](const void *c, const void *m, DateTime time) {
                    const auto &state = self(c);
                    const auto  sv    = state.source_view(m);
                    return ValueView{state.delta_type,
                                     sv.has_current_value() && sv.modified(time) ? m : nullptr};
                };
                ops.empty_delta_impl   = bundle ? &ts_data_detail::empty_delta_tsb : &ts_data_detail::empty_delta_tsl;
                ops.capture_delta_impl = bundle ? &ts_data_detail::capture_delta_tsb : &ts_data_detail::capture_delta_tsl;
                ops.indexed_child_count_impl = [](const void *, const void *) noexcept { return std::size_t{0}; };
                ops.indexed_child_binding_impl = [](const void *, const void *, std::size_t) -> TSRoleTypeRef {
                    throw std::out_of_range("empty fixed TSData child index out of range");
                };
                ops.indexed_child_memory_impl = [](const void *, const void *, std::size_t) -> const void * {
                    throw std::out_of_range("empty fixed TSData child index out of range");
                };
                ops.mutable_indexed_child_memory_impl = [](const void *, void *, std::size_t) -> void * {
                    throw std::out_of_range("empty fixed TSData child index out of range");
                };
                ops.size_impl            = [](const void *, const void *) noexcept { return std::size_t{0}; };
                ops.element_binding_impl = [](const void *, const void *, std::size_t) -> TSRoleTypeRef {
                    throw std::out_of_range("empty fixed TSData element index out of range");
                };
                ops.element_memory_impl = [](const void *, const void *, std::size_t) -> const void * {
                    throw std::out_of_range("empty fixed TSData element index out of range");
                };
                ops.mutable_element_memory_impl = [](const void *, void *, std::size_t) -> void * {
                    throw std::out_of_range("empty fixed TSData element index out of range");
                };
                if (!bundle)
                {
                    ops.removed_positions_impl =
                        &ts_data_plan_factory_detail::ListDeltaProjection<BorrowedEmptyFixedType>::removed_indices;
                }
                ops.python_family = bundle ? PythonTSDataFamily::bundle : PythonTSDataFamily::list;
                ops.to_python_impl = [](const void *c, const void *m) {
                    const auto &state = self(c);
                    if (state.bundle && state.requested_schema->value_schema != nullptr &&
                        state.requested_schema->value_schema->is_named_bundle() &&
                        state.source_view(m).has_current_value())
                    {
                        return empty_owning_value_to_python(state.owning_value);
                    }
                    const auto &source_ops = state.source.ops_ref();
                    return source_ops.to_python_impl(source_ops.context, m);
                };
                ops.delta_to_python_impl = [](const void *c, const void *m, DateTime time) {
                    const auto &source_ops = self(c).source.ops_ref();
                    return source_ops.delta_to_python_impl(source_ops.context, m, time);
                };
                ops.value_as_delta_to_python_impl = [](const void *c, const void *m) {
                    const auto &state = self(c);
                    if (state.bundle && state.requested_schema->value_schema != nullptr &&
                        state.requested_schema->value_schema->is_named_bundle() &&
                        state.source_view(m).has_current_value())
                    {
                        return empty_owning_value_to_python(state.owning_value);
                    }
                    const auto &source_ops = state.source.ops_ref();
                    return source_ops.value_as_delta_to_python_impl != nullptr
                               ? source_ops.value_as_delta_to_python_impl(source_ops.context, m)
                               : source_ops.to_python_impl(source_ops.context, m);
                };
                ops.moved_delta_to_python_impl =
                    bundle ? &python_ops_detail::forwarder<&PythonOps::TSData::moved_bundle_delta_to_python>::call
                           : &python_ops_detail::forwarder<&PythonOps::TSData::moved_list_delta_to_python>::call;
                if (bundle)
                {
                    ops.to_string_impl = [](const TSDataView &) { return std::string{"{}"}; };
                }

                type = intern_ts_type(requested, TypeRole::Output, plan, ops, "ts.borrowed-empty-fixed",
                                      TS_DATA_OPS_ABI_VERSION, source);
                if (bundle) current_delta.bind_bundle(type);
                else current_delta.bind_list(type, nullptr);
            }
        };

        struct BorrowedEmptyFixedKey
        {
            const TypeRecord          *source_record{nullptr};
            const TSValueTypeMetaData *requested{nullptr};
            const TypeRecord          *owning_value{nullptr};
            const TypeRecord          *owning_delta{nullptr};

            [[nodiscard]] bool operator==(const BorrowedEmptyFixedKey &) const noexcept = default;
        };

        struct BorrowedEmptyFixedKeyHash
        {
            [[nodiscard]] std::size_t operator()(const BorrowedEmptyFixedKey &key) const noexcept
            {
                auto combine = [](std::size_t seed, std::size_t h) noexcept {
                    return seed ^ (h + 0x9e3779b97f4a7c15ULL + (seed << 6U) + (seed >> 2U));
                };
                std::size_t seed = 0;
                seed = combine(seed, std::hash<const void *>{}(key.source_record));
                seed = combine(seed, std::hash<const void *>{}(key.requested));
                seed = combine(seed, std::hash<const void *>{}(key.owning_value));
                seed = combine(seed, std::hash<const void *>{}(key.owning_delta));
                return seed;
            }
        };

        struct BorrowedEmptyFixedTypes
        {
            std::mutex mutex;
            std::unordered_map<BorrowedEmptyFixedKey, std::unique_ptr<BorrowedEmptyFixedType>,
                               BorrowedEmptyFixedKeyHash>
                entries;
        };

        BorrowedEmptyFixedTypes &borrowed_empty_fixed_types()
        {
            static BorrowedEmptyFixedTypes cache;
            return cache;
        }
    }

    void clear_borrowed_empty_fixed_types() noexcept
    {
        auto           &cache = borrowed_empty_fixed_types();
        std::lock_guard lock(cache.mutex);
        cache.entries.clear();
    }

    TSRoleTypeRef borrowed_empty_fixed_type_for(TSRoleTypeRef source, const TSValueTypeMetaData &requested)
    {
        if (!source || !is_empty_fixed_schema(source.schema()) || !is_empty_fixed_schema(&requested) ||
            source.schema()->kind != requested.kind)
        {
            throw std::invalid_argument(
                "borrowed empty fixed binding requires matching fixed-empty TSL or zero-field TSB schemas");
        }
        const auto owning_value = ts_data_detail::canonical_value_binding_for(requested.value_schema);
        const auto owning_delta = ts_data_detail::canonical_value_binding_for(requested.delta_value_schema);
        auto      &cache        = borrowed_empty_fixed_types();
        std::lock_guard lock(cache.mutex);
        const BorrowedEmptyFixedKey key{
            .source_record = source.record(),
            .requested     = &requested,
            .owning_value  = owning_value.record(),
            .owning_delta  = owning_delta.record(),
        };
        auto &entry = cache.entries[key];
        if (!entry)
        {
            entry = std::make_unique<BorrowedEmptyFixedType>(source, requested, owning_value, owning_delta);
        }
        return entry->type;
    }
}
