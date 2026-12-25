#include <hgraph/types/time_series/ts_data/proxy.h>
#include <hgraph/types/time_series/ts_data/map_key_set_projection.h>
#include <hgraph/types/time_series/ts_data/ts_labels.h>

#include "collection_materialization.h"
#include "ownership.h"

#include <hgraph/types/python_ops.h>

#include "../../metadata/detail/current_delta_projection.h"
#include "../../metadata/detail/realized_value_seams.h"
#include "../../metadata/detail/ts_data_seams.h"
#include "../../utils/slot_insert.h"

#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/ts_data_plan_factory_detail.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/time_series/ts_data/impl/current_state_ops.h>
#include <hgraph/types/utils/value_slot_store.h>
#include <hgraph/types/value/specialized_views.h>
#include <hgraph/types/value/value.h>
#include <hgraph/types/value/value_builder.h>
#include <hgraph/util/scope.h>

#include <fmt/format.h>

#include <algorithm>
#include <bit>
#include <memory>
#include <mutex>

#include <hgraph/types/utils/counted_mutex.h>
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

        enum class TSDProxySetSurface
        {
            Live,
            Added,
            Removed,
        };

        enum class TSDProxyMapSurface
        {
            Live,
            Valid,
            Added,
            Removed,
            Modified,
            ModifiedChildren,
        };

        [[nodiscard]] TSDProxy &proxy_storage(void *memory)
        {
            if (memory != nullptr) { return *static_cast<TSDProxy *>(memory); }
            throw std::logic_error("TSDProxy requires live storage");
        }

        [[nodiscard]] const TSDProxy &proxy_storage(const void *memory)
        {
            if (memory != nullptr) { return *static_cast<const TSDProxy *>(memory); }
            throw std::logic_error("TSDProxy requires live storage");
        }

        [[nodiscard]] bool pending_announced(DateTime stamp) noexcept
        {
            return stamp == MIN_DT;
        }

        [[nodiscard]] bool pending_owed(DateTime stamp) noexcept
        {
            return stamp == MAX_DT;
        }

        [[nodiscard]] bool built(DateTime stamp) noexcept
        {
            if (pending_announced(stamp) || pending_owed(stamp)) { return false; }
            return stamp >= MIN_ST && stamp <= MAX_ET;
        }

        void require_concrete_build_time(DateTime modified_time)
        {
            if (!built(modified_time))
            {
                throw std::invalid_argument("TSDProxy build time must be in [MIN_ST, MAX_ET]");
            }
        }

        [[nodiscard]] std::size_t next_updated_slot(const SlotBitmap &slots, std::size_t previous) noexcept
        {
            const auto first = previous == TS_DATA_NO_CHILD_ID ? 0 : previous + 1;
            if (first >= slots.size()) { return TS_DATA_NO_CHILD_ID; }
            auto index = first / SlotBitmap::bits_per_word;
            auto word = slots.words[index] & (~std::uint64_t{0} << (first % SlotBitmap::bits_per_word));
            for (;;)
            {
                if (word != 0) { return index * SlotBitmap::bits_per_word + std::countr_zero(word); }
                if (++index == slots.word_count()) { return TS_DATA_NO_CHILD_ID; }
                word = slots.words[index];
            }
        }

        struct TSDProxyContextKey
        {
            const TSValueTypeMetaData *schema{nullptr};
            ValueTypeRef                key_binding{};
            TSRoleTypeRef               element_type{};
            TypeRole                    role{TypeRole::Invalid};

            [[nodiscard]] bool operator==(const TSDProxyContextKey &) const noexcept = default;
        };

        struct TSDProxyContextKeyHash
        {
            [[nodiscard]] std::size_t operator()(const TSDProxyContextKey &key) const noexcept
            {
                std::size_t seed = std::hash<const void *>{}(key.schema);
                seed = combine_hash(seed, std::hash<ValueTypeRef>{}(key.key_binding));
                const auto h = std::hash<const TypeRecord *>{}(key.element_type.record());
                seed ^= h + 0x9e3779b97f4a7c15ULL + (seed << 6U) + (seed >> 2U);
                return combine_hash(seed, static_cast<std::size_t>(key.role));
            }
        };

        struct TSDProxyContext
        {
            const TSValueTypeMetaData      *schema{nullptr};
            const MemoryUtils::StoragePlan *plan{nullptr};
            ts_data_detail::CurrentDeltaProjection current_delta{}, current_keys{};
            TSDDataLayout                   layout{};
            /** The key-set projection's own layout: the key set captures and
                empties as a TSS, so its canonical delta is the key set's. */
            TSSDataLayout                   key_set_layout{};
            TSDDataOps                      dict_ops{};
            TSSDataOps                      key_set_ts_ops{};
            SetValueOps                     key_set_value_ops{};
            SetValueOps                     added_set_value_ops{};
            SetValueOps                     removed_set_value_ops{};
            MapValueOps                     value_map_ops{};
            MapValueOps                     modified_map_ops{};
            /** The key set of the modified map: the modified keys ``keys()`` yields. */
            MapKeySetProjection             modified_key_set{modified_map_ops};
            IndexedValueOps                 delta_bundle_ops{};
            TSRoleTypeRef                 element_type{};
            TSRoleTypeRef                 key_set_type{};
            TypeRole                         role{TypeRole::Invalid};
            ValueTypeRef key_set_value_binding{nullptr};
            ValueTypeRef modified_key_set_binding{nullptr};
            ValueTypeRef added_set_binding{nullptr};
            ValueTypeRef removed_set_binding{nullptr};
            ValueTypeRef modified_map_binding{nullptr};
            ValueTypeRef live_map_owning_binding{nullptr};
            ValueTypeRef live_key_owning_binding{nullptr};
            ValueTypeRef live_element_owning_binding{nullptr};

            TSDProxyContext(const TSValueTypeMetaData &schema_, ValueTypeRef key_binding_,
                            TSRoleTypeRef element_type_, TypeRole role_)
                : schema(&schema_),
                  plan(&MemoryUtils::plan_for<TSDProxy>()),
                  element_type(ts_data_plan_factory_detail::tsd_value_projection_type(element_type_, role_)),
                  role(role_)
            {
                if (schema->kind != TSTypeKind::TSD)
                {
                    throw std::logic_error("TSDProxy context requires a TSD schema");
                }
                if (schema->key_type() == nullptr || schema->element_ts() == nullptr)
                {
                    throw std::logic_error("TSDProxy schema is incomplete");
                }
                if (element_type.schema() != schema->element_ts())
                {
                    throw std::logic_error("TSDProxy element binding does not match the TSD element schema");
                }
                if (!key_binding_ || key_binding_.schema() != schema->key_type())
                {
                    throw std::logic_error("TSDProxy key binding does not match the TSD key schema");
                }

                const auto &element_ops    = element_type.ops_ref();
                const auto *element_layout = element_ops.layout_impl(element_ops.context);
                if (element_layout == nullptr)
                {
                    throw std::logic_error("TSDProxy element layout is not resolved");
                }

                layout.key_binding           = key_binding_;
                layout.element_type          = element_type;
                layout.element_layout        = element_layout;
                layout.element_value_binding = element_layout->value_binding;
                live_element_owning_binding = value_owning_type(element_layout->value_binding);
                live_key_owning_binding = value_owning_type(key_binding_);
                live_map_owning_binding = compact_map_type(live_key_owning_binding, live_element_owning_binding);
                layout.element_delta_binding = element_layout->delta_binding;
                layout.tracking_offset       = 0;
                if (layout.key_binding == nullptr || layout.element_value_binding == nullptr ||
                    layout.element_delta_binding == nullptr)
                {
                    throw std::logic_error("TSDProxy value bindings are not resolved");
                }

                configure_value_ops();
                configure_ts_ops();
                bind_surfaces();
            }

          private:
            void configure_value_ops()
            {
                key_set_value_ops     = set_value_ops_for<TSDProxySetSurface::Live>();
                added_set_value_ops   = set_value_ops_for<TSDProxySetSurface::Added>();
                removed_set_value_ops = set_value_ops_for<TSDProxySetSurface::Removed>();
                value_map_ops         = map_value_ops_for<TSDProxyMapSurface::Live>();
                modified_map_ops      = map_value_ops_for<TSDProxyMapSurface::Modified>();
                delta_bundle_ops      = IndexedValueOps{
                    {ValueOpsKind::Indexed, this, false, &delta_hash, &delta_equals, &delta_compare,
                     &delta_to_string
                     ,
                     &python_ops_detail::forwarder<&PythonOps::TSData::proxy_delta_projection_to_python>::call
                    },
                    &delta_size,
                    &delta_element_at,
                    &delta_element_binding,
                    &delta_range,
                    nullptr,
                };
                delta_bundle_ops.owning_type_impl      = &canonical_value_binding;
                delta_bundle_ops.copy_construct_view_impl = &delta_copy_construct_view;
                delta_bundle_ops.copy_assign_view_impl    = &delta_copy_assign_view;
            }

            void configure_ts_ops()
            {
                key_set_ts_ops = TSSDataOps{};
                TSDataOps &set_base = key_set_ts_ops;
                set_base = TSDataOps{
                    .context                   = this,
                    .kind                      = TSTypeKind::TSS,
                    .allows_mutation           = false,
                    .current_state_ops =
                        &ts_current_state_detail::current_state_ops_for(TSTypeKind::TSS),
                    .layout_impl               = &key_set_ts_layout,
                    .tracking_impl             = &key_set_tracking,
                    .mutable_tracking_impl     = &mutable_key_set_tracking,
                    .has_current_value_impl    = &key_set_has_current_value,
                    .all_valid_impl            = &key_set_has_current_value,
                    .current_delta_view_impl   = [](const void *c, const void *m) { return ctx(c)->current_keys.view(m); },
                    .value_memory_impl         = &value_memory,
                    .mutable_value_memory_impl = &mutable_value_memory,
                    .delta_memory_impl         = &delta_memory,
                    .mutable_delta_memory_impl = &mutable_delta_memory,
                    .record_child_modified_impl = &record_child_modified,
                    .empty_delta_impl          = &ts_data_detail::empty_delta_tss,
                    .capture_delta_impl        = &ts_data_detail::capture_delta_tss,
                    .delta_has_effect_impl     = &ts_data_detail::delta_has_effect_tss,
                    .apply_delta_impl          = &ts_data_detail::apply_delta_tss,
                    .to_python_impl            = &python_ops_detail::forwarder<&PythonOps::TSData::proxy_key_set_to_python>::call,
                    .delta_to_python_impl      = &python_ops_detail::forwarder<&PythonOps::TSData::proxy_key_set_delta_to_python>::call,
                    .value_as_delta_to_python_impl =
                        &python_ops_detail::forwarder<&PythonOps::TSData::proxy_key_set_value_as_delta_to_python>::call,
                    .moved_delta_to_python_impl =
                        &python_ops_detail::forwarder<&PythonOps::TSData::moved_set_delta_to_python>::call,
                };
                key_set_ts_ops.size_impl                      = &set_size<TSDProxySetSurface::Live>;
                key_set_ts_ops.slot_capacity_impl             = &slot_capacity;
                key_set_ts_ops.slot_occupied_impl             = &slot_occupied;
                key_set_ts_ops.slot_live_impl                 = &slot_live;
                key_set_ts_ops.slot_added_impl                = &membership_added;
                key_set_ts_ops.slot_removed_impl              = &membership_removed;
                key_set_ts_ops.next_added_slot_impl           = &next_membership_added;
                key_set_ts_ops.next_removed_slot_impl         = &next_membership_removed;
                key_set_ts_ops.key_at_slot_impl               = &key_at_slot;
                key_set_ts_ops.contains_impl                  = &set_contains;
                key_set_ts_ops.find_slot_impl                 = &find_slot;
                key_set_ts_ops.find_stored_slot_impl          = &find_stored_slot;
                key_set_ts_ops.make_values_range_impl         = &set_range<TSDProxySetSurface::Live>;
                key_set_ts_ops.make_added_values_range_impl   = &map_key_range<TSDProxyMapSurface::Added>;
                key_set_ts_ops.make_removed_values_range_impl = &map_key_range<TSDProxyMapSurface::Removed>;
                key_set_ts_ops.subscribe_slot_observer_impl   = &subscribe_slot_observer;
                key_set_ts_ops.unsubscribe_slot_observer_impl = &unsubscribe_slot_observer;

                dict_ops = TSDDataOps{};
                TSSDataOps &dict_set = dict_ops;
                dict_set = key_set_ts_ops;
                // The dictionary's own added and removed keys are the publication ones.
                dict_set.slot_added_impl                = &slot_added;
                dict_set.slot_removed_impl              = &slot_removed;
                dict_set.next_added_slot_impl           = &next_added_slot;
                dict_set.next_removed_slot_impl         = &next_removed_slot;
                dict_set.make_added_values_range_impl   = &set_range<TSDProxySetSurface::Added>;
                dict_set.make_removed_values_range_impl = &set_range<TSDProxySetSurface::Removed>;
                TSDataOps &dict_base = dict_ops;
                dict_base.kind = TSTypeKind::TSD;
                dict_base.current_delta_view_impl = [](const void *c, const void *m) {
                    return ctx(c)->current_delta.view(m);
                };
                dict_base.context = this;
                dict_base.layout_impl = &ts_layout;
                dict_base.tracking_impl = &tracking;
                dict_base.mutable_tracking_impl = &mutable_tracking;
                dict_base.has_current_value_impl = &has_current_value;
                dict_base.all_valid_impl = &all_valid;
                dict_base.ownership_ops = &ownership_ops();
                dict_base.current_state_ops =
                    &ts_current_state_detail::current_state_ops_for(*schema);
                dict_base.empty_delta_impl = &ts_data_detail::empty_delta_tsd;
                dict_base.capture_delta_impl = &ts_data_detail::capture_delta_tsd;
                dict_base.delta_has_effect_impl = &ts_data_detail::delta_has_effect_tsd;
                dict_base.apply_delta_impl = &ts_data_detail::apply_delta_tsd;
                dict_base.to_python_impl       = &python_ops_detail::forwarder<&PythonOps::TSData::proxy_dict_to_python>::call;
                dict_base.delta_to_python_impl = &python_ops_detail::forwarder<&PythonOps::TSData::proxy_dict_delta_to_python>::call;
                dict_base.value_as_delta_to_python_impl =
                    &python_ops_detail::forwarder<&PythonOps::TSData::proxy_dict_value_as_delta_to_python>::call;
                dict_base.moved_delta_to_python_impl =
                    &python_ops_detail::forwarder<&PythonOps::TSData::moved_dict_delta_to_python>::call;
                dict_ops.structural_delta_current_impl = &structural_delta_current;
                dict_ops.slot_published_impl = &slot_published;
                dict_ops.child_at_slot_impl = &tsd_child_at_slot;
                dict_ops.slot_modified_impl = &slot_modified;
                dict_ops.next_modified_slot_impl = &next_modified_slot;
                dict_ops.membership_slot_added_impl = &membership_added;
                dict_ops.membership_slot_removed_impl = &membership_removed;
                dict_ops.next_membership_added_slot_impl = &next_membership_added;
                dict_ops.next_membership_removed_slot_impl = &next_membership_removed;
                dict_ops.make_ts_values_range_impl = &ts_value_range<TSDProxyMapSurface::Live>;
                dict_ops.make_valid_keys_range_impl = &map_key_range<TSDProxyMapSurface::Valid>;
                dict_ops.make_valid_ts_values_range_impl = &ts_value_range<TSDProxyMapSurface::Valid>;
                dict_ops.make_modified_keys_range_impl = &map_key_range<TSDProxyMapSurface::ModifiedChildren>;
                dict_ops.make_modified_ts_values_range_impl = &ts_value_range<TSDProxyMapSurface::ModifiedChildren>;
                dict_ops.make_added_ts_values_range_impl = &ts_value_range<TSDProxyMapSurface::Added>;
                dict_ops.make_removed_ts_values_range_impl = &ts_value_range<TSDProxyMapSurface::Removed>;
                dict_ops.make_ts_kv_range_impl = &ts_kv_range<TSDProxyMapSurface::Live>;
                dict_ops.make_valid_ts_kv_range_impl = &ts_kv_range<TSDProxyMapSurface::Valid>;
                dict_ops.make_modified_ts_kv_range_impl = &ts_kv_range<TSDProxyMapSurface::ModifiedChildren>;
                dict_ops.make_added_ts_kv_range_impl = &ts_kv_range<TSDProxyMapSurface::Added>;
                dict_ops.make_removed_ts_kv_range_impl = &ts_kv_range<TSDProxyMapSurface::Removed>;
            }

            void bind_surfaces()
            {
                const auto *set_schema        = TypeRegistry::instance().set(schema->key_type());
                const auto *key_set_ts_schema = TypeRegistry::instance().tss(schema->key_type());
                if (schema->value_schema == nullptr || schema->delta_value_schema == nullptr ||
                    set_schema == nullptr || key_set_ts_schema == nullptr)
                {
                    throw std::logic_error("TSDProxy schemas are not populated");
                }

                layout.value_binding = intern_value_type(*schema->value_schema, *plan, value_map_ops);

                if (schema->delta_value_schema->value_kind() != ValueTypeKind::Bundle ||
                    schema->delta_value_schema->field_count != 2)
                {
                    throw std::logic_error("TSDProxy delta schema must be Bundle{removed, modified}");
                }
                removed_set_binding = intern_value_type(*schema->delta_value_schema->fields[0].type,
                                                                *plan,
                                                                removed_set_value_ops);
                modified_map_binding = intern_value_type(*schema->delta_value_schema->fields[1].type,
                                                                 *plan,
                                                                 modified_map_ops);
                added_set_binding = intern_value_type(*set_schema, *plan, added_set_value_ops);
                layout.delta_binding = intern_value_type(*schema->delta_value_schema, *plan, delta_bundle_ops);
                layout.canonical_delta_binding = ts_data_detail::canonical_delta_binding_for(*schema);

                key_set_value_binding = intern_value_type(*set_schema, *plan, key_set_value_ops);
                modified_key_set_binding = intern_value_type(*set_schema, *plan, modified_key_set.set_ops());
                key_set_layout.key_binding             = layout.key_binding;
                key_set_layout.value_binding           = key_set_value_binding;
                key_set_layout.value_offset            = layout.value_offset;
                key_set_layout.tracking_offset         = layout.tracking_offset;
                key_set_layout.canonical_delta_binding = ts_data_detail::canonical_delta_binding_for(*key_set_ts_schema);
                const auto label = ts_labels::tsd_key_set_label(role);
                key_set_type = TSRoleTypeRef{intern_ts_type(
                    *key_set_ts_schema, role, *plan, key_set_ts_ops, label)};
                layout.key_set_type = key_set_type;
                current_keys.bind_set(key_set_type);
                current_delta.bind_dict(intern_ts_type(*schema, role, *plan, dict_ops,
                    role == TypeRole::Data ? "ts.tsd.proxy.data" : "ts.tsd.proxy.output"));
            }

            template <TSDProxySetSurface Surface>
            [[nodiscard]] SetValueOps set_value_ops_for()
            {
                SetValueOps ops{
                    {{ValueOpsKind::Set, this, false, &set_hash<Surface>, &set_equals<Surface>,
                      &set_compare<Surface>, &set_to_string<Surface>
                      ,
                      Surface == TSDProxySetSurface::Live    ? &python_ops_detail::forwarder<&PythonOps::TSData::proxy_set_live_to_python>::call
                      : Surface == TSDProxySetSurface::Added ? &python_ops_detail::forwarder<&PythonOps::TSData::proxy_set_added_to_python>::call
                                                             : &python_ops_detail::forwarder<&PythonOps::TSData::proxy_set_removed_to_python>::call,
                      nullptr
                     },
                     &set_size<Surface>,
                     &set_element_at<Surface>,
                     &set_element_binding,
                     &set_range<Surface>,
                     nullptr},
                    &set_contains_raw<Surface>,
                };
                ops.owning_type_impl      = &canonical_value_binding;
                ops.copy_construct_view_impl = &set_copy_construct_view<Surface>;
                ops.copy_assign_view_impl    = &set_copy_assign_view<Surface>;
                return ops;
            }

            template <TSDProxyMapSurface Surface>
            [[nodiscard]] MapValueOps map_value_ops_for()
            {
                MapValueOps ops{
                    {{ValueOpsKind::Map, this, false, &map_hash<Surface>, &map_equals<Surface>,
                      &map_compare<Surface>, &map_to_string<Surface>
                      ,
                      Surface == TSDProxyMapSurface::Live      ? &python_ops_detail::forwarder<&PythonOps::TSData::proxy_map_live_to_python>::call
                      : Surface == TSDProxyMapSurface::Added   ? &python_ops_detail::forwarder<&PythonOps::TSData::proxy_map_added_to_python>::call
                      : Surface == TSDProxyMapSurface::Removed ? &python_ops_detail::forwarder<&PythonOps::TSData::proxy_map_removed_to_python>::call
                                                               : &python_ops_detail::forwarder<&PythonOps::TSData::proxy_map_modified_to_python>::call,
                      nullptr
                     },
                     &map_size<Surface>,
                     &map_key_at_index<Surface>,
                     &set_element_binding,
                     &map_key_range<Surface>,
                     nullptr},
                    &map_contains_raw<Surface>,
                    &map_value_at<Surface>,
                    &map_value_at_index<Surface>,
                    &map_value_binding<Surface>,
                    &map_key_range<Surface>,
                    &map_value_range<Surface>,
                    &map_kv_range<Surface>,
                    &map_key_set<Surface>,
                    &map_value_view_at<Surface>,
                };
                ops.owning_type_impl      = &canonical_value_binding;
                ops.copy_construct_view_impl = &map_copy_construct_view<Surface>;
                if constexpr (Surface == TSDProxyMapSurface::Live) { ops.owning_type_impl = &live_map_owner; }
                ops.copy_assign_view_impl    = &map_copy_assign_view<Surface>;
                return ops;
            }

            [[nodiscard]] static const TSDProxyContext *ctx(const void *context) noexcept
            {
                return static_cast<const TSDProxyContext *>(context);
            }

            [[nodiscard]] static ValueTypeRef
            live_map_owner(const void *context, ValueTypeRef)
            {
                return ctx(context)->live_map_owning_binding;
            }

            [[nodiscard]] static ValueTypeRef
            canonical_value_binding(const void *, ValueTypeRef view_binding)
            {
                const auto binding = ValuePlanFactory::instance().type_for(view_binding.schema());
                if (binding == nullptr)
                {
                    throw std::logic_error("TSDProxy value surface has no canonical owning binding");
                }
                return binding;
            }


            static void delta_copy_construct_view(const void *context,
                                                  const ValueTypeRef &binding,
                                                  void *dst,
                                                  const void *memory)
            {
                const auto &plan = binding.checked_plan();
                plan.default_construct(dst);
                auto rollback = make_scope_exit([&]() noexcept { plan.destroy(dst); });
                delta_copy_assign_view(context, binding, dst, memory);
                rollback.release();
            }

            static void delta_copy_assign_view(const void *context,
                                               const ValueTypeRef &binding,
                                               void *dst,
                                               const void *memory)
            {
                if (binding.schema() == nullptr || binding.schema()->value_kind() != ValueTypeKind::Bundle ||
                    binding.schema()->field_count != 2)
                {
                    throw std::logic_error(
                        "TSDProxy delta copy requires canonical Bundle{removed, modified}");
                }

                const auto &plan = binding.checked_plan();
                if (!plan.is_composite() || plan.component_count() < 2)
                {
                    throw std::logic_error("TSDProxy delta copy requires a two-field structured plan");
                }

                auto removed  = Value{ValueView{delta_element_binding(context, memory, 0),
                                                delta_element_at(context, memory, 0)}};
                auto modified = Value{ValueView{delta_element_binding(context, memory, 1),
                                                delta_element_at(context, memory, 1)}};
                BundleBuilder builder{binding};
                builder.set(0, removed.view());
                builder.set(1, modified.view());
                Value bundle = builder.build();
                plan.copy_assign(dst, bundle.view().data());
            }

            template <TSDProxySetSurface Surface>
            static void set_copy_construct_view(const void *context,
                                                const ValueTypeRef &binding,
                                                void *dst,
                                                const void *memory)
            {
                auto storage = build_set_storage<Surface>(context, binding, memory);
                std::construct_at(static_cast<SetStorage *>(dst), std::move(storage));
            }

            template <TSDProxySetSurface Surface>
            static void set_copy_assign_view(const void *context,
                                             const ValueTypeRef &binding,
                                             void *dst,
                                             const void *memory)
            {
                *static_cast<SetStorage *>(dst) = build_set_storage<Surface>(context, binding, memory);
            }

            template <TSDProxySetSurface Surface>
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

            template <TSDProxyMapSurface Surface>
            static void map_copy_construct_view(const void *context,
                                                const ValueTypeRef &binding,
                                                void *dst,
                                                const void *memory)
            {
                auto storage = build_map_storage<Surface>(context, binding, memory);
                std::construct_at(static_cast<MapStorage *>(dst), std::move(storage));
            }

            template <TSDProxyMapSurface Surface>
            static void map_copy_assign_view(const void *context,
                                             const ValueTypeRef &binding,
                                             void *dst,
                                             const void *memory)
            {
                *static_cast<MapStorage *>(dst) = build_map_storage<Surface>(context, binding, memory);
            }

            template <TSDProxyMapSurface Surface>
            [[nodiscard]] static MapStorage build_map_storage(const void *context,
                                                              const ValueTypeRef &binding,
                                                              const void *memory)
            {
                const auto [key_binding, value_binding] = compact_map_bindings(binding);
                MapBuilder builder{key_binding, value_binding};
                for (const auto [key, value] : map_kv_range<Surface>(context, memory))
                {
                    detail::set_projected_item(builder, key_binding, value_binding, key, value,
                                               ctx(context)->schema->element_ts());
                }
                return builder.build_storage();
            }

          public:
            [[nodiscard]] static const detail::TSDataOwnershipOps &ownership_ops() noexcept
            {
                static const detail::TSDataOwnershipOps ops{
                    .child_count = [](const void *, const void *memory) noexcept {
                        if (memory == nullptr) return std::size_t{0};
                        const auto &proxy = proxy_storage(memory);
                        // Ordinal 0 is the key set; ordinal n + 1 is slot n.
                        return proxy.child_capacity() + 1;
                    },
                    .child_at = [](const void *context, void *memory, std::size_t index) noexcept {
                        if (context == nullptr || memory == nullptr) return detail::TSDataOwnedChild{};
                        const auto *state = static_cast<const TSDProxyContext *>(context);
                        if (index == 0)
                            return detail::TSDataOwnedChild{
                                .type = state->key_set_type,
                                .data = memory,
                                .attach_parent = false,
                            };
                        auto &proxy = proxy_storage(memory);
                        const auto slot = index - 1;
                        if (slot >= proxy.child_capacity() || !proxy.has_child(slot))
                            return detail::TSDataOwnedChild{};
                        return detail::TSDataOwnedChild{
                            .type = proxy.element_type(),
                            .data = proxy.owned_child_memory(slot),
                            .parent_child_id = slot,
                        };
                    },
                    .stop = [](const void *, void *memory) noexcept {
                        if (memory != nullptr) proxy_storage(memory).stop();
                    },
                    .child_alive_at = [](const void *, const void *memory, std::size_t slot, DateTime time) noexcept {
                        const auto &proxy = proxy_storage(memory);
                        if (!proxy.source_available() || !proxy.has_child(slot)) { return false; }
                        const auto source = proxy.source_dict();
                        // Stop retains the child for removal-cycle observations;
                        // later reads must not wait for the source's lazy erase.
                        return source.slot_live(slot) ||
                               (source.slot_occupied(slot) && source.structural_delta_current(time));
                    },
                };
                return ops;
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
                return &proxy_storage(memory).tracking();
            }

            [[nodiscard]] static TSDataTracking *mutable_tracking(const void *, void *memory) noexcept
            {
                return &proxy_storage(memory).tracking();
            }

            [[nodiscard]] static const TSDataTracking *key_set_tracking(const void *,
                                                                         const void *memory) noexcept
            {
                return &proxy_storage(memory).key_set_tracking();
            }

            [[nodiscard]] static TSDataTracking *mutable_key_set_tracking(const void *, void *memory) noexcept
            {
                return &proxy_storage(memory).key_set_tracking();
            }

            [[nodiscard]] static bool has_current_value(const void *, const void *memory) noexcept
            {
                const auto &proxy = proxy_storage(memory);
                return proxy.source_available() && proxy.tracking().last_modified_time != MIN_DT;
            }

            [[nodiscard]] static bool key_set_has_current_value(const void *, const void *memory) noexcept
            {
                const auto &proxy = proxy_storage(memory);
                return proxy.source_available() && proxy.key_set_tracking().last_modified_time != MIN_DT;
            }

            // The projected children, not the source dictionary's values,
            // determine validity. Never ask a child for its own all_valid.
            [[nodiscard]] static bool all_valid(const void *context, const void *memory)
            {
                if (!has_current_value(context, memory)) { return false; }
                const auto &store = proxy_storage(memory);
                const auto source = source_dict(memory);
                const auto &ops = ctx(context)->element_type.ops_ref();
                for (std::size_t slot = 0; slot < source.slot_capacity(); ++slot)
                {
                    if (!source.slot_live(slot)) { continue; }
                    if (!store.has_child(slot) ||
                        !ops.has_current_value_impl(ops.context, store.child_at_slot(slot))) { return false; }
                }
                return true;
            }

            [[nodiscard]] static const void *value_memory(const void *, const void *memory) noexcept
            {
                return memory;
            }

            [[nodiscard]] static void *mutable_value_memory(const void *, void *memory) noexcept
            {
                return memory;
            }

            [[nodiscard]] static const void *delta_memory(const void *, const void *memory) noexcept
            {
                return memory;
            }

            [[nodiscard]] static void *mutable_delta_memory(const void *, void *memory) noexcept
            {
                return memory;
            }

            static void record_child_modified(const void *, void *memory, std::size_t child_id,
                                              DateTime modified_time)
            {
                proxy_storage(memory).record_child_modified(child_id, modified_time);
            }

            [[nodiscard]] static bool structural_delta_current(const void *, const void *memory,
                                                                DateTime evaluation_time)
            {
                if (!source_available(memory) || evaluation_time == MIN_DT) { return false; }
                const auto &store = proxy_storage(memory);
                return store.key_set_tracking().last_modified_time == evaluation_time ||
                       source_dict(memory).structural_delta_current(evaluation_time);
            }

            static void subscribe_slot_observer(const void *, void *memory, SlotObserver *observer)
            {
                proxy_storage(memory).subscribe_slot_observer(observer);
            }

            static void unsubscribe_slot_observer(const void *, void *memory, SlotObserver *observer)
            {
                proxy_storage(memory).unsubscribe_slot_observer(observer);
            }

            [[nodiscard]] static TSDDataView source_dict(const void *memory)
            {
                return proxy_storage(memory).source_dict();
            }

            [[nodiscard]] static bool source_available(const void *memory) noexcept
            {
                return memory != nullptr && proxy_storage(memory).source_available();
            }

            [[nodiscard]] static std::size_t retiring_slot(const void *memory) noexcept
            {
                return memory != nullptr ? proxy_storage(memory).retiring_slot() : TS_DATA_NO_CHILD_ID;
            }

            // The slot ``key`` resolves to. While a slot is being retired its
            // snapshot key owns it: that key resolves to it, and any other
            // key found there is a later occupant, not yet visible.
            template <typename Find>
            [[nodiscard]] static std::size_t resolve_slot(const void *memory, const ValueView &key, Find find)
            {
                const auto &store = proxy_storage(memory);
                ConvertedKeyView converted;
                const auto source = store.source_dict();
                if (!try_convert_key_for_lookup(converted, source.layout().key_binding, key))
                {
                    return TS_DATA_NO_CHILD_ID;
                }
                const auto retiring = store.retiring_slot();
                if (retiring != TS_DATA_NO_CHILD_ID)
                {
                    const auto *snapshot = store.retiring_key(retiring);
                    if (snapshot != nullptr && snapshot->view().equals(converted.view)) { return retiring; }
                    const auto slot = find(source, converted.view);
                    return slot == retiring ? TS_DATA_NO_CHILD_ID : slot;
                }
                return find(source, converted.view);
            }

            // Live lookup: the retiring slot is not live, so it never resolves.
            [[nodiscard]] static std::size_t resolve_live_slot(const void *memory, const ValueView &key)
            {
                const auto slot = resolve_slot(memory, key, [](const TSDDataView &d, const ValueView &k) {
                    return d.find_slot(k);
                });
                return slot == retiring_slot(memory) ? TS_DATA_NO_CHILD_ID : slot;
            }

            // Lookup that also finds keys removed and awaiting erase.
            [[nodiscard]] static std::size_t resolve_stored_slot(const void *memory, const ValueView &key)
            {
                return resolve_slot(memory, key, [](const TSDDataView &d, const ValueView &k) {
                    return d.find_stored_slot(k);
                });
            }

            // Next slot after ``previous`` on a delta surface: the source's
            // sequence, with the retiring slot excluded (``Removed`` false)
            // or merged in at its position (``Removed`` true).
            template <bool Removed, typename Next>
            [[nodiscard]] static std::size_t next_with_retiring(const void *memory, std::size_t previous, Next next)
            {
                const auto retiring = retiring_slot(memory);
                for (;;)
                {
                    const auto found = next(source_dict(memory), previous);
                    if constexpr (Removed)
                    {
                        if (retiring != TS_DATA_NO_CHILD_ID &&
                            (previous == TS_DATA_NO_CHILD_ID || retiring > previous) &&
                            (found == TS_DATA_NO_CHILD_ID || retiring <= found))
                            return retiring;
                        return found;
                    }
                    else
                    {
                        if (found == TS_DATA_NO_CHILD_ID || found != retiring) { return found; }
                        previous = found;
                    }
                }
            }

            template <TSDProxySetSurface Surface>
            [[nodiscard]] static bool slot_in_set_surface(const void *, const void *memory, std::size_t slot)
            {
                if (!source_available(memory)) { return false; }
                if (proxy_storage(memory).retiring_key(slot) != nullptr)
                    return Surface == TSDProxySetSurface::Removed;
                auto dict = source_dict(memory);
                if constexpr (Surface == TSDProxySetSurface::Live) { return dict.slot_live(slot); }
                else if constexpr (Surface == TSDProxySetSurface::Added) { return dict.slot_added(slot); }
                else { return dict.slot_removed(slot); }
            }

            [[nodiscard]] static bool slot_modified(const void *context, const void *memory, std::size_t slot)
            {
                const auto &store = proxy_storage(memory);
                // The retiring slot is removed, not modified, whatever its
                // source occupant or old child recorded (as in next_modified_slot).
                if (!source_available(memory) || store.retiring_slot() == slot || !store.has_child(slot) ||
                    !source_dict(memory).slot_live(slot))
                    return false;
                if (store.child_updated(slot)) { return true; }
                const auto source = source_dict(memory);
                if (source.last_modified_time() < store.tracking().last_modified_time ||
                    !source.slot_modified(slot))
                    return false;
                const auto *state          = ctx(context);
                const auto &ops            = state->element_type.ops_ref();
                const auto *child_tracking = ops.tracking_impl(ops.context, store.child_at_slot(slot));
                return child_tracking != nullptr &&
                       child_tracking->last_modified_time == store.tracking().last_modified_time;
            }

            [[nodiscard]] static bool membership_removed(const void *, const void *memory, std::size_t slot)
            {
                if (retiring_slot(memory) == slot) { return true; }
                return source_available(memory) && source_dict(memory).membership_slot_removed(slot);
            }
            [[nodiscard]] static bool membership_added(const void *, const void *memory, std::size_t slot)
            {
                if (retiring_slot(memory) == slot) { return false; }
                return source_available(memory) && source_dict(memory).membership_slot_added(slot);
            }
            [[nodiscard]] static std::size_t next_membership_added(const void *, const void *memory, std::size_t previous)
            {
                if (!source_available(memory)) { return TS_DATA_NO_CHILD_ID; }
                return next_with_retiring<false>(memory, previous, [](const TSDDataView &d, std::size_t p) {
                    return d.next_membership_added_slot(p);
                });
            }
            [[nodiscard]] static std::size_t next_membership_removed(const void *, const void *memory, std::size_t previous)
            {
                if (!source_available(memory)) { return TS_DATA_NO_CHILD_ID; }
                return next_with_retiring<true>(memory, previous, [](const TSDDataView &d, std::size_t p) {
                    return d.next_membership_removed_slot(p);
                });
            }

            [[nodiscard]] static std::size_t next_modified_slot(const void *,
                                                                const void *memory,
                                                                std::size_t previous, std::size_t limit)
            {
                if (!source_available(memory)) { return TS_DATA_NO_CHILD_ID; }
                // The retiring slot is removed, not modified, whatever its
                // source occupant or old child recorded.
                const auto retiring = retiring_slot(memory);
                for (;;)
                {
                    const auto found = proxy_storage(memory).next_modified_child(previous, limit);
                    if (found == TS_DATA_NO_CHILD_ID || found != retiring) { return found; }
                    previous = found;
                }
            }

            [[nodiscard]] static const void *tsd_child_at_slot(const void *, const void *memory, std::size_t slot)
            {
                return proxy_storage(memory).child_at_slot(slot);
            }

            [[nodiscard]] static bool slot_occupied(const void *, const void *memory, std::size_t slot)
            {
                if (memory != nullptr && proxy_storage(memory).retiring_key(slot) != nullptr) { return true; }
                return source_available(memory) && source_dict(memory).slot_occupied(slot);
            }

            [[nodiscard]] static bool slot_live(const void *, const void *memory, std::size_t slot)
            {
                if (memory != nullptr && proxy_storage(memory).retiring_key(slot) != nullptr) { return false; }
                return source_available(memory) && source_dict(memory).slot_live(slot);
            }

            [[nodiscard]] static bool slot_added(const void *, const void *memory, std::size_t slot)
            {
                if (retiring_slot(memory) == slot) { return false; }
                return source_available(memory) && source_dict(memory).slot_added(slot);
            }

            [[nodiscard]] static bool slot_removed(const void *, const void *memory, std::size_t slot)
            {
                if (memory != nullptr && proxy_storage(memory).retiring_key(slot) != nullptr) { return true; }
                return source_available(memory) && source_dict(memory).slot_removed(slot);
            }

            [[nodiscard]] static bool slot_published(const void *, const void *memory, std::size_t slot)
            {
                return proxy_storage(memory).slot_published(slot);
            }

            [[nodiscard]] static std::size_t next_added_slot(const void *, const void *memory,
                                                             std::size_t previous)
            {
                if (!source_available(memory)) { return TS_DATA_NO_CHILD_ID; }
                return next_with_retiring<false>(memory, previous, [](const TSDDataView &d, std::size_t p) {
                    return d.next_added_slot(p);
                });
            }

            [[nodiscard]] static std::size_t next_removed_slot(const void *, const void *memory,
                                                               std::size_t previous)
            {
                if (!source_available(memory)) { return TS_DATA_NO_CHILD_ID; }
                return next_with_retiring<true>(memory, previous, [](const TSDDataView &d, std::size_t p) {
                    return d.next_removed_slot(p);
                });
            }

            [[nodiscard]] static std::size_t slot_capacity(const void *, const void *memory)
            {
                if (!source_available(memory)) { return 0; }
                const auto retiring = retiring_slot(memory);
                const auto capacity = source_dict(memory).slot_capacity();
                return retiring != TS_DATA_NO_CHILD_ID && retiring >= capacity ? retiring + 1 : capacity;
            }

            // Live entries as the proxy currently shows them: the retiring
            // slot's occupant in the source is not visible yet.
            [[nodiscard]] static std::size_t live_size(const void *memory)
            {
                const auto dict = source_dict(memory);
                const auto retiring = retiring_slot(memory);
                const bool hidden = retiring != TS_DATA_NO_CHILD_ID && retiring < dict.slot_capacity() &&
                                    dict.slot_live(retiring);
                return dict.size() - (hidden ? 1 : 0);
            }

            template <TSDProxySetSurface Surface>
            [[nodiscard]] static std::size_t set_seek(const void *context, const void *memory, std::size_t first)
            {
                const auto previous = first == 0 ? TS_DATA_NO_CHILD_ID : first - 1;
                if constexpr (Surface == TSDProxySetSurface::Added) { return next_added_slot(context, memory, previous); }
                else if constexpr (Surface == TSDProxySetSurface::Removed) { return next_removed_slot(context, memory, previous); }
                else { return first; }
            }

            template <TSDProxySetSurface Surface>
            [[nodiscard]] static std::size_t set_size(const void *context, const void *memory) noexcept
            {
                return fallback_on_exception<std::size_t>(0, [&] {
                    if constexpr (Surface == TSDProxySetSurface::Live) { return live_size(memory); }
                    else
                    {
                        std::size_t count = 0;
                        for (auto slot = set_seek<Surface>(context, memory, 0); slot < slot_capacity(context, memory);
                             slot = set_seek<Surface>(context, memory, slot + 1)) { ++count; }
                        return count;
                    }
                });
            }

            [[nodiscard]] static ValueView key_at_slot(const void *, const void *memory,
                                                       std::size_t slot)
            {
                if (!source_available(memory))
                    throw std::logic_error("TSDProxy source is unavailable");
                const auto &store = proxy_storage(memory);
                if (const auto *retiring = store.retiring_key(slot)) { return store.adapt_slot_key(slot, retiring->view()); }
                return store.adapt_slot_key(slot, source_dict(memory).key_at_slot(slot));
            }

            [[nodiscard]] static bool set_contains(const void *context, const void *memory, const ValueView &key)
            {
                if (!key_schema_accepted(key.schema(), ctx(context)->layout.key_binding.schema()))
                {
                    return false;
                }
                if (!source_available(memory)) { return false; }
                const auto slot = resolve_live_slot(memory, key);
                return slot != TS_DATA_NO_CHILD_ID && slot_in_set_surface<TSDProxySetSurface::Live>(context, memory, slot);
            }

            template <TSDProxySetSurface Surface>
            [[nodiscard]] static bool set_contains_raw(const void *context, const void *memory, const void *key)
            {
                if (!source_available(memory)) { return false; }
                const auto slot = resolve_stored_slot(memory, ValueView{ctx(context)->layout.key_binding, key});
                return slot != TS_DATA_NO_CHILD_ID && slot_in_set_surface<Surface>(context, memory, slot);
            }

            [[nodiscard]] static std::size_t find_slot(const void *context, const void *memory, const ValueView &key)
            {
                if (!key_schema_accepted(key.schema(), ctx(context)->layout.key_binding.schema()))
                {
                    return TS_DATA_NO_CHILD_ID;
                }
                return source_available(memory) ? resolve_live_slot(memory, key) : TS_DATA_NO_CHILD_ID;
            }

            [[nodiscard]] static std::size_t find_stored_slot(const void *context, const void *memory,
                                                              const ValueView &key)
            {
                if (!key_schema_accepted(key.schema(), ctx(context)->layout.key_binding.schema()))
                {
                    return TS_DATA_NO_CHILD_ID;
                }
                return source_available(memory) ? resolve_stored_slot(memory, key) : TS_DATA_NO_CHILD_ID;
            }

            template <TSDProxySetSurface Surface>
            [[nodiscard]] static const void *set_element_at(const void *context, const void *memory, std::size_t index)
            {
                std::size_t seen = 0;
                for (std::size_t slot = 0; slot < slot_capacity(context, memory); ++slot)
                {
                    if (!slot_in_set_surface<Surface>(context, memory, slot)) { continue; }
                    if (seen++ == index) { return key_at_slot(context, memory, slot).data(); }
                }
                throw std::out_of_range("TSDProxy set element index out of range");
            }

            [[nodiscard]] static ValueTypeRef set_element_binding(const void *context,
                                                                             const void *,
                                                                             std::size_t) noexcept
            {
                return ctx(context)->layout.key_binding;
            }

            [[nodiscard]] static ValueView key_projector(const void *context, const void *memory, std::size_t slot)
            {
                return key_at_slot(context, memory, slot);
            }

            template <TSDProxySetSurface Surface>
            [[nodiscard]] static Range<ValueView> set_range(const void *context, const void *memory)
            {
                return Range<ValueView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = slot_capacity(context, memory),
                    .predicate = &slot_in_set_surface<Surface>,
                    .projector = &key_projector,
                    .seek = &set_seek<Surface>,
                };
            }

            template <TSDProxySetSurface Surface>
            [[nodiscard]] static std::size_t set_hash(const void *context, const void *memory)
            {
                const auto &key_ops = ctx(context)->layout.key_binding.ops_ref();
                std::size_t result = 0;
                for (const auto key : set_range<Surface>(context, memory))
                {
                    result ^= key_ops.hash(key.data());
                }
                return result;
            }

            template <TSDProxySetSurface Surface>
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

            template <TSDProxySetSurface Surface>
            [[nodiscard]] static std::partial_ordering set_compare(const void *context, const void *lhs,
                                                                    const void *rhs) noexcept
            {
                if (const auto order = value_ops_detail::null_order(static_cast<const void *>(lhs),
                                                                     static_cast<const void *>(rhs)))
                {
                    return *order;
                }
                const auto lhs_size = set_size<Surface>(context, lhs);
                const auto rhs_size = set_size<Surface>(context, rhs);
                if (lhs_size < rhs_size) { return std::partial_ordering::less; }
                if (lhs_size > rhs_size) { return std::partial_ordering::greater; }
                return set_equals<Surface>(context, lhs, rhs) ? std::partial_ordering::equivalent
                                                              : std::partial_ordering::unordered;
            }

            template <TSDProxySetSurface Surface>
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

            template <TSDProxyMapSurface Surface>
            [[nodiscard]] static bool map_slot_in_surface(const void *context, const void *memory, std::size_t slot)
            {
                if (!source_available(memory)) { return false; }
                if (retiring_slot(memory) == slot) { return Surface == TSDProxyMapSurface::Removed; }
                if constexpr (Surface == TSDProxyMapSurface::Live)
                {
                    return source_dict(memory).slot_live(slot);
                }
                else if constexpr (Surface == TSDProxyMapSurface::Added)
                {
                    return membership_added(context, memory, slot);
                }
                else if constexpr (Surface == TSDProxyMapSurface::Removed)
                {
                    return membership_removed(context, memory, slot);
                }
                else if constexpr (Surface == TSDProxyMapSurface::Valid)
                {
                    return source_dict(memory).slot_live(slot) && proxy_storage(memory).has_child(slot) &&
                           ts_value_projector(context, memory, slot).has_current_value();
                }
                else
                {
                    if (!slot_modified(context, memory, slot)) { return false; }
                    if constexpr (Surface == TSDProxyMapSurface::ModifiedChildren) { return true; }
                    if (ctx(context)->layout.element_type.ops_ref().kind != TSTypeKind::TSW) { return true; }
                    return detail::dictionary_child_has_public_delta(ts_value_projector(context, memory, slot),
                                                                    proxy_storage(memory).tracking().last_modified_time);
                }
            }

            template <TSDProxyMapSurface Surface>
            [[nodiscard]] static std::size_t map_seek(const void *context, const void *memory, std::size_t first)
            {
                const auto previous = first == 0 ? TS_DATA_NO_CHILD_ID : first - 1;
                if constexpr (Surface == TSDProxyMapSurface::Added) { return next_membership_added(context, memory, previous); }
                else if constexpr (Surface == TSDProxyMapSurface::Removed) { return next_membership_removed(context, memory, previous); }
                else if constexpr (Surface == TSDProxyMapSurface::Modified ||
                                   Surface == TSDProxyMapSurface::ModifiedChildren)
                {
                    return next_modified_slot(context, memory, previous, TS_DATA_NO_CHILD_ID);
                }
                else { return first; }
            }

            template <TSDProxyMapSurface Surface>
            [[nodiscard]] static std::size_t map_size(const void *context, const void *memory) noexcept
            {
                return fallback_on_exception<std::size_t>(0, [&] {
                    if constexpr (Surface == TSDProxyMapSurface::Live) { return live_size(memory); }
                    else
                    {
                        std::size_t count = 0;
                        for (auto slot = map_seek<Surface>(context, memory, 0); slot < slot_capacity(context, memory);
                             slot = map_seek<Surface>(context, memory, slot + 1))
                        {
                            if (map_slot_in_surface<Surface>(context, memory, slot)) { ++count; }
                        }
                        return count;
                    }
                });
            }

            template <TSDProxyMapSurface Surface>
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
                throw std::out_of_range("TSDProxy map key index out of range");
            }

            template <TSDProxyMapSurface Surface>
            [[nodiscard]] static bool map_contains_raw(const void *context, const void *memory, const void *key)
            {
                if (!source_available(memory)) { return false; }
                const auto slot = resolve_stored_slot(memory, ValueView{ctx(context)->layout.key_binding, key});
                return slot != TS_DATA_NO_CHILD_ID && map_slot_in_surface<Surface>(context, memory, slot);
            }


            template <TSDProxyMapSurface Surface>
            [[nodiscard]] static ValueView map_value_at_slot(const void *context,
                                                             const void *memory,
                                                             std::size_t slot)
            {
                return detail::dictionary_child_view<Surface == TSDProxyMapSurface::Live>(
                    ts_value_projector(context, memory, slot));
            }

            template <TSDProxyMapSurface Surface>
            [[nodiscard]] static ValueView map_value_view_at(const void *context, const void *memory, const void *key)
            {
                if (!source_available(memory)) { return {}; }
                // A removed key is no longer live: only the live surface may
                // use the live lookup. Surface membership filters the rest.
                const ValueView key_view{ctx(context)->layout.key_binding, key};
                const auto slot = Surface == TSDProxyMapSurface::Live ? resolve_live_slot(memory, key_view)
                                                                      : resolve_stored_slot(memory, key_view);
                if (slot == TS_DATA_NO_CHILD_ID || !map_slot_in_surface<Surface>(context, memory, slot))
                {
                    return {};
                }
                return map_value_at_slot<Surface>(context, memory, slot);
            }

            template <TSDProxyMapSurface Surface>
            [[nodiscard]] static const void *map_value_at(const void *context, const void *memory, const void *key)
            {
                return map_value_view_at<Surface>(context, memory, key).data();
            }

            template <TSDProxyMapSurface Surface>
            [[nodiscard]] static const void *map_value_at_index(const void *context,
                                                                const void *memory,
                                                                std::size_t index)
            {
                std::size_t seen = 0;
                for (std::size_t slot = 0; slot < slot_capacity(context, memory); ++slot)
                {
                    if (!map_slot_in_surface<Surface>(context, memory, slot)) { continue; }
                    if (seen++ == index) { return map_value_at_slot<Surface>(context, memory, slot).data(); }
                }
                throw std::out_of_range("TSDProxy map value index out of range");
            }

            template <TSDProxyMapSurface Surface>
            [[nodiscard]] static ValueTypeRef map_value_binding(const void *context, const void *) noexcept
            {
                if constexpr (Surface == TSDProxyMapSurface::Live)
                {
                    return ctx(context)->layout.element_value_binding;
                }
                else
                {
                    return ctx(context)->layout.element_delta_binding;
                }
            }

            template <TSDProxyMapSurface Surface>
            [[nodiscard]] static std::pair<ValueView, ValueView> map_kv_projector(const void *context,
                                                                                  const void *memory,
                                                                                  std::size_t slot)
            {
                return {key_projector(context, memory, slot),
                        map_value_at_slot<Surface>(context, memory, slot)};
            }

            [[nodiscard]] static TSDataView ts_value_projector(const void *context,
                                                               const void *memory,
                                                               std::size_t slot)
            {
                return TSDataView{ctx(context)->layout.element_type, proxy_storage(memory).child_at_slot(slot)};
            }

            [[nodiscard]] static std::pair<ValueView, TSDataView> ts_kv_projector(const void *context,
                                                                                  const void *memory,
                                                                                  std::size_t slot)
            {
                return {key_projector(context, memory, slot), ts_value_projector(context, memory, slot)};
            }

            template <TSDProxyMapSurface Surface>
            [[nodiscard]] static Range<ValueView> map_key_range(const void *context, const void *memory)
            {
                return Range<ValueView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = slot_capacity(context, memory),
                    .predicate = &map_slot_in_surface<Surface>,
                    .projector = &key_projector,
                    .seek = &map_seek<Surface>,
                };
            }

            template <TSDProxyMapSurface Surface>
            [[nodiscard]] static Range<ValueView> map_value_range(const void *context, const void *memory)
            {
                return Range<ValueView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = slot_capacity(context, memory),
                    .predicate = &map_slot_in_surface<Surface>,
                    .projector = &map_value_at_slot<Surface>,
                    .seek = &map_seek<Surface>,
                };
            }

            template <TSDProxyMapSurface Surface>
            [[nodiscard]] static KeyValueRange<ValueView, ValueView> map_kv_range(const void *context,
                                                                                  const void *memory)
            {
                return KeyValueRange<ValueView, ValueView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = slot_capacity(context, memory),
                    .predicate = &map_slot_in_surface<Surface>,
                    .projector = &map_kv_projector<Surface>,
                    .seek = &map_seek<Surface>,
                };
            }

            template <TSDProxyMapSurface Surface>
            [[nodiscard]] static ValueTypeRef mapped_type(const void *context)
            {
                const auto *state = ctx(context);
                return Surface == TSDProxyMapSurface::Live
                    ? state->live_element_owning_binding : state->current_delta.mapped_type();
            }

            template <TSDProxyMapSurface Surface>
            [[nodiscard]] static std::size_t map_hash(const void *context, const void *memory)
            {
                const auto *state = ctx(context);
                const auto &key_ops = state->layout.key_binding.ops_ref();
                const auto target = mapped_type<Surface>(context);
                std::size_t result = 0;
                for (const auto [key, value] : map_kv_range<Surface>(context, memory))
                {
                    const auto value_hash = realized_detail::mapped_value_hash(target, value);
                    result ^= combine_hash(key_ops.hash(key.data()), value_hash);
                }
                return result;
            }

            template <TSDProxyMapSurface Surface>
            [[nodiscard]] static bool map_equals(const void *context, const void *lhs, const void *rhs) noexcept
            {
                if (lhs == nullptr || rhs == nullptr) { return lhs == rhs; }
                return fallback_on_exception(false, [&] {
                    if (map_size<Surface>(context, lhs) != map_size<Surface>(context, rhs)) { return false; }
                    const auto *target = mapped_type<Surface>(context).schema();
                    for (const auto [key, value] : map_kv_range<Surface>(context, lhs))
                    {
                        if (!map_contains_raw<Surface>(context, rhs, key.data())) { return false; }
                        const auto rhs_value = map_value_view_at<Surface>(context, rhs, key.data());
                        if (!realized_detail::mapped_value_equals(target, value, rhs_value)) { return false; }
                    }
                    return true;
                });
            }

            template <TSDProxyMapSurface Surface>
            [[nodiscard]] static std::partial_ordering map_compare(const void *context, const void *lhs,
                                                                    const void *rhs) noexcept
            {
                if (const auto order = value_ops_detail::null_order(static_cast<const void *>(lhs),
                                                                     static_cast<const void *>(rhs)))
                {
                    return *order;
                }
                return map_equals<Surface>(context, lhs, rhs) ? std::partial_ordering::equivalent
                                                              : std::partial_ordering::unordered;
            }

            template <TSDProxyMapSurface Surface>
            [[nodiscard]] static std::string map_to_string(const void *context, const void *memory)
            {
                const auto *state = ctx(context);
                const auto &key_ops = state->layout.key_binding.ops_ref();
                fmt::memory_buffer out;
                fmt::format_to(std::back_inserter(out), "{{");
                bool first = true;
                for (const auto [key, value] : map_kv_range<Surface>(context, memory))
                {
                    if (!first) { fmt::format_to(std::back_inserter(out), ", "); }
                    first = false;
                    fmt::format_to(std::back_inserter(out), "{}: {}",
                                   key_ops.to_string(key.data()),
                                   value.has_value() ? value.to_string() : std::string{"None"});
                }
                fmt::format_to(std::back_inserter(out), "}}");
                return fmt::to_string(out);
            }

            template <TSDProxyMapSurface Surface>
            [[nodiscard]] static Range<TSDataView> ts_value_range(const void *context, const void *memory)
            {
                return Range<TSDataView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = slot_capacity(context, memory),
                    .predicate = &map_slot_in_surface<Surface>,
                    .projector = &ts_value_projector,
                    .seek = &map_seek<Surface>,
                };
            }

            template <TSDProxyMapSurface Surface>
            [[nodiscard]] static KeyValueRange<ValueView, TSDataView> ts_kv_range(const void *context,
                                                                                  const void *memory)
            {
                return KeyValueRange<ValueView, TSDataView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = slot_capacity(context, memory),
                    .predicate = &map_slot_in_surface<Surface>,
                    .projector = &ts_kv_projector,
                    .seek = &map_seek<Surface>,
                };
            }

            /** The set of the surface's own keys: ``key_set()`` holds what ``keys()`` yields.
                Only the live and modified maps are bound as value types. */
            template <TSDProxyMapSurface Surface>
            [[nodiscard]] static SetView map_key_set(const void *context, ValueTypeRef, const void *memory)
            {
                static_assert(Surface == TSDProxyMapSurface::Live || Surface == TSDProxyMapSurface::Modified,
                              "TSDProxy binds only the live and modified maps as value types");
                const auto *state = ctx(context);
                return ValueView{Surface == TSDProxyMapSurface::Live ? state->key_set_value_binding
                                                                     : state->modified_key_set_binding,
                                 memory}.as_set();
            }

            [[nodiscard]] static std::size_t delta_size(const void *, const void *) noexcept
            {
                return 2;
            }

            [[nodiscard]] static const void *delta_element_at(const void *context, const void *memory,
                                                              std::size_t index)
            {
                (void)context;
                if (index == 0 || index == 1) { return memory; }
                throw std::out_of_range("TSDProxy delta element index out of range");
            }

            [[nodiscard]] static ValueTypeRef delta_element_binding(const void *context,
                                                                               const void *,
                                                                               std::size_t index) noexcept
            {
                if (index == 0) { return ctx(context)->removed_set_binding; }
                if (index == 1) { return ctx(context)->modified_map_binding; }
                return nullptr;
            }

            [[nodiscard]] static Range<ValueView> delta_range(const void *context, const void *memory)
            {
                return Range<ValueView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = 2,
                    .predicate = nullptr,
                    .projector = &delta_projector,
                };
            }

            [[nodiscard]] static ValueView delta_projector(const void *context,
                                                           const void *memory,
                                                           std::size_t index)
            {
                return ValueView{delta_element_binding(context, memory, index),
                                 delta_element_at(context, memory, index)};
            }

            [[nodiscard]] static std::size_t delta_hash(const void *context, const void *memory)
            {
                const auto *state = ctx(context);
                return container_ops_detail::composite_hash(state->removed_set_binding.ops_ref().hash(memory),
                                                            state->modified_map_binding.ops_ref().hash(memory));
            }

            [[nodiscard]] static bool delta_equals(const void *context, const void *lhs, const void *rhs) noexcept
            {
                if (lhs == nullptr || rhs == nullptr) { return lhs == rhs; }
                return fallback_on_exception(false, [&] {
                    const auto *state = ctx(context);
                    return state->removed_set_binding.ops_ref().equals(lhs, rhs) &&
                           state->modified_map_binding.ops_ref().equals(lhs, rhs);
                });
            }

            [[nodiscard]] static std::partial_ordering delta_compare(const void *context, const void *lhs,
                                                                      const void *rhs) noexcept
            {
                if (const auto order = value_ops_detail::null_order(static_cast<const void *>(lhs),
                                                                     static_cast<const void *>(rhs)))
                {
                    return *order;
                }
                return fallback_on_exception(std::partial_ordering::unordered, [&] {
                    const auto *state = ctx(context);
                    const auto removed_order = state->removed_set_binding.ops_ref().compare(lhs, rhs);
                    if (removed_order != 0) { return removed_order; }
                    return state->modified_map_binding.ops_ref().compare(lhs, rhs);
                });
            }

            [[nodiscard]] static std::string delta_to_string(const void *context, const void *memory)
            {
                const auto *state = ctx(context);
                return fmt::format("{{'removed': {}, 'modified': {}}}",
                                   state->removed_set_binding.ops_ref().to_string(memory),
                                   state->modified_map_binding.ops_ref().to_string(memory));
            }
        };

        [[nodiscard]] std::unordered_map<TSDProxyContextKey,
                                         std::unique_ptr<TSDProxyContext>,
                                         TSDProxyContextKeyHash> &
        tsd_proxy_contexts() noexcept
        {
            static std::unordered_map<TSDProxyContextKey,
                                      std::unique_ptr<TSDProxyContext>,
                                      TSDProxyContextKeyHash> contexts;
            return contexts;
        }

        [[nodiscard]] TypeSystemRecursiveMutex &tsd_proxy_context_mutex() noexcept
        {
            static TypeSystemRecursiveMutex mutex;
            return mutex;
        }

        [[nodiscard]] const TSDProxyContext &tsd_proxy_context_for(
            const TSValueTypeMetaData &schema, TSRoleTypeRef element_type,
            TypeRole role, ValueTypeRef key_binding)
        {
            std::lock_guard lock(tsd_proxy_context_mutex());
            auto &contexts = tsd_proxy_contexts();
            const TSDProxyContextKey key{&schema, key_binding, element_type, role};
            if (const auto it = contexts.find(key); it != contexts.end()) { return *it->second; }

            auto context = std::make_unique<TSDProxyContext>(
                schema, key_binding, element_type, role);
            const auto *result = context.get();
            contexts.emplace(key, std::move(context));
            return *result;
        }
    }  // namespace

    TSDProxySlotSync::TSDProxySlotSync(TSDProxy &owner) noexcept
        : owner_(&owner)
    {
    }

    TSDProxySlotSync::~TSDProxySlotSync() = default;

    void TSDProxySlotSync::on_capacity(std::size_t old_capacity, std::size_t new_capacity)
    {
        owner_->on_slot_capacity(old_capacity, new_capacity);
    }

    void TSDProxySlotSync::on_insert(std::size_t slot)
    {
        owner_->on_slot_inserted(slot);
    }

    void TSDProxySlotSync::on_remove(std::size_t slot)
    {
        owner_->on_slot_removed(slot);
    }

    void TSDProxySlotSync::on_erase(std::size_t slot)
    {
        owner_->on_slot_erased(slot);
    }

    void TSDProxySlotSync::on_clear()
    {
        owner_->on_slots_cleared();
    }

    void TSDProxySlotSync::keys_replaced(DateTime modified_time)
    {
        if (owner_->source_suspended_) { return; }
        // Settle this proxy before relaying: a relayed observer may read it,
        // and may release it, so nothing touches the owner afterwards.
        owner_->settle_awaiting_inserts(modified_time);
        owner_->key_set_tracking().observers.notify_keys(modified_time);
    }

    void TSDProxySlotSync::key_modified(const ValueView &key, DateTime modified_time)
    {
        if (owner_->source_suspended_) { return; }
        owner_->settle_awaiting_inserts(modified_time);
        owner_->notify_key(key, modified_time);
    }

    void TSDProxySlotSync::notify(DateTime modified_time)
    {
        owner_->on_source_modified(modified_time);
    }

    void TSDProxySlotSync::source_invalidated(const TSDataTracking *source) noexcept
    {
        owner_->on_source_invalidated(source);
    }

    // A root notification is coalesced before later sibling writes. Observe
    // source children individually only for proxies that follow references.
    struct TSDProxy::SourceChildNotifier final : Notifiable
    {
        SourceChildNotifier(TSDProxy &owner_, std::size_t slot_, const TSDataView &source)
            : owner(owner_), slot(slot_), observed(source.storage_ref())
        {
            source.subscribe(this);
        }
        ~SourceChildNotifier() override
        {
            if (alive != nullptr) { *alive = false; }
            if (observed.has_value()) { TSDataView{observed}.unsubscribe(this); }
        }
        void notify(DateTime time) override
        {
            if (!owner.subscribed_ || owner.source_suspended_) { return; }
            // An observer can remove this slot or release the proxy; only the
            // stack record then says whether this notifier survived.
            bool  survived = true;
            auto *outer    = std::exchange(alive, &survived);
            auto  restore  = make_scope_exit([&]() noexcept {
                if (survived) { alive = outer; }
                else if (outer != nullptr) { *outer = false; }
            });
            // Wake the lookups for this reference position.
            owner.notify_key(owner.source_dict().key_at_slot(slot), time);
            // The root pass of this time binds this write, unless it already
            // ran: map_ inserts a key before its branch publishes the
            // reference. Bind the new target here then, because an input that
            // never reads the child would never hear from it (hgraph#2619).
            if (survived && owner.subscribed_ && !owner.source_suspended_ && owner.source_time_ == time)
            {
                owner.refresh_stale_child(slot);
            }
        }
        void source_invalidated(const TSDataTracking *) noexcept override { observed.reset(); }
        TSDProxy &owner;
        std::size_t slot;
        TSDataStorageRef<> observed;
        /// The running notify's survival flag, when one is running.
        bool *alive{nullptr};
    };

    void TSDProxy::subscribe_source_child(std::size_t slot)
    {
        if (child_refresh_ != TSDProxyChildRefresh::OnChildTick || source_suspended_ || !source_storage_.valid())
            return;
        if (source_children_.size() > slot && source_children_[slot]) { return; }
        // Reading the child can run observers that suspend, stop or rebind this
        // proxy; subscribe only to the source it was read from.
        const auto *expected_source = source_storage_.data();
        const auto source_child = source_child_at_slot(slot);
        if (source_suspended_ || !source_storage_.valid() || source_storage_.data() != expected_source) { return; }
        subscribe_source_child(slot, source_child);
    }

    void TSDProxy::subscribe_source_child(std::size_t slot, const TSDataView &source_child)
    {
        if (child_refresh_ != TSDProxyChildRefresh::OnChildTick || source_suspended_ || !source_storage_.valid())
            return;
        if (source_children_.size() <= slot) { source_children_.resize(slot + 1); }
        if (!source_children_[slot])
            source_children_[slot] = std::make_unique<SourceChildNotifier>(*this, slot, source_child);
    }

    TSDProxy::TSDProxy() noexcept
        : source_sync_(*this)
    {
    }

    TSDProxy::~TSDProxy()
    {
        for (auto *dispatch = insert_dispatch_; dispatch != nullptr; dispatch = dispatch->outer)
            dispatch->alive = false;
        unsubscribe_source(false);
    }

    void TSDProxy::bind(TSRoleTypeRef     self_type,
                        TSRoleTypeRef     element_type,
                        const TSDDataView   &source,
                        const TSDProxyValueOps *value_ops,
                        const void          *builder_context,
                        DateTime        modified_time,
                        TSDProxyChildRefresh child_refresh)
    {
        if (child_refresh_ == TSDProxyChildRefresh::Invalidating)
        {
            throw std::logic_error("TSDProxy cannot bind while source invalidation is in progress");
        }
        if (child_refresh == TSDProxyChildRefresh::Invalidating)
        {
            throw std::invalid_argument("TSDProxy Invalidating refresh policy is internal");
        }
        require_concrete_build_time(modified_time);
        if (source.schema() == nullptr || source.schema()->kind != TSTypeKind::TSD)
        {
            throw std::invalid_argument("TSDProxy requires a TSD source view");
        }
        if (value_ops == nullptr || value_ops->build == nullptr)
        {
            throw std::invalid_argument("TSDProxy requires value ops with a build function");
        }
        if ((child_refresh == TSDProxyChildRefresh::StructureOnly) !=
            (value_ops->source_identity_matches == nullptr))
        {
            throw std::invalid_argument("TSDProxy refresh policy and identity matcher do not agree");
        }

        const bool was_suspended = source_suspended_;
        updated_search_begin_ = TS_DATA_NO_CHILD_ID;
        child_refresh_ = child_refresh;
        source_suspended_ = false;
        const auto &element_plan = element_type.checked_plan();
        const bool reconfigure =
            self_type_ != self_type ||
            element_type_ != element_type ||
            source_storage_.storage_type() != source.base().storage_type() ||
            source_storage_.data() != source.base().data() ||
            value_ops_ != value_ops ||
            value_builder_context_ != builder_context;

        if (reconfigure)
        {
            unsubscribe_source();
            if (element_type_ && has_constructed_children()) on_slots_cleared();
            else values_.destroy_all();
            clear_all_pending();
            self_type_             = self_type;
            element_type_          = element_type;
            source_storage_        = TSDDataStorageRef{source.base().storage_ref(), TSTypeKind::TSD};
            value_ops_             = value_ops;
            value_builder_context_ = builder_context;
            values_.bind_plan(element_plan);
        }
        else
        {
            source_storage_ = TSDDataStorageRef{source.base().storage_ref(), TSTypeKind::TSD};
        }
        const auto *self_layout = static_cast<const TSDDataLayout *>(
            self_type_.ops_ref().layout_impl(self_type_.ops_ref().context));
        if (source.layout().key_binding == self_layout->key_binding)
        {
            if (reconfigure) { key_state_.reset(); }
        }
        else
        {
            auto &adapter = ensure_key_state().adapter;
            if (reconfigure || adapter.source_binding() != source.layout().key_binding ||
                adapter.target_binding() != self_layout->key_binding)
            {
                adapter.bind(source.layout().key_binding, self_layout->key_binding, source.slot_capacity());
            }
            else
            {
                adapter.reserve(source.slot_capacity());
            }
        }

        // A bind that does not complete leaves an initial, reconfiguring or
        // resuming bind suspended, so the retry is a resume: the snapshot
        // keeps slot generations, and the retry replays what changed and
        // restores the child observers. An already active proxy stays active
        // (hgraph#2068).
        const bool suspend_on_failure = was_suspended || !subscribed_;

        // Register before the first sync: the retained handle must carry the
        // root registration that delivers the source's invalidation, and the
        // slot registration that records physical erases while suspended. A
        // registration that cannot be made releases the handle instead.
        // A resumed proxy kept its source registrations while suspended.
        {
            auto release_source = make_scope_exit([&]() noexcept { unsubscribe_source(false); });
            subscribe_source();
            release_source.release();
        }
        bool reconciled = !(was_suspended && !reconfigure);
        auto suspend_failed = make_scope_exit([&]() noexcept {
            if (suspend_on_failure) { suspend_after_failed_bind(!reconciled); }
        });

        if (!reconciled)
        {
            for (std::size_t slot = 0; slot < values_.slot_capacity(); ++slot)
            {
                if (!values_.has_slot(slot)) { continue; }
                auto child = TSDataView{element_type_, values_.value_memory(slot)};
                child.mutable_tracking().parent = TSParentLink{self_type_, this, slot};
                detail::attach_owned_ts_data_parents(child.borrowed_ref());
            }
            // Slots may have been removed, replaced or added while no slot
            // notifications were delivered: reconcile before the full sync.
            reconcile_suspended_slots(modified_time);
            reconciled = true;
        }
        // A same-source bind from a replay callback is already active.
        // Only the outer resume owns the snapshot and its outstanding steps.
        if (was_suspended)
        {
            suspended_slots_.clear();
            subscribe_source_children();
        }

        // The initial sync only FORCES a modified mark when the source has
        // actually ticked - binding over a never-ticked source must not
        // fabricate an empty first tick for the alternative's consumers.
        sync_from_source(modified_time, source_view().has_current_value());
        if (modified_time != MIN_DT) { key_set_tracking_.observers.notify_keys(modified_time); }
        suspend_failed.release();
    }

    void TSDProxy::on_slot_capacity(std::size_t old_capacity, std::size_t new_capacity)
    {
        if (source_suspended_)
        {
            if (suspended_slots_.size() < new_capacity) { suspended_slots_.resize(new_capacity); }
            return;
        }
        values_.reserve_to(new_capacity);
        if (key_state_) { key_state_->adapter.reserve(new_capacity); }
        if (built_times_.size() < new_capacity) { built_times_.resize(new_capacity, MIN_DT); }
        slot_observers_.notify_capacity(old_capacity, new_capacity);
    }

    void TSDProxy::on_slot_inserted(std::size_t slot, bool replay)
    {
        if (source_suspended_) { return; }
        if (key_state_) { key_state_->adapter.invalidate_slot(slot); }
        structure_pending_ = true;
        pending_slots_[slot] |= BuildPending;
        subscribe_source_child(slot);
        if (has_child(slot))
        {
            const auto state = slot < built_times_.size() ? built_times_[slot] : MIN_DT;
            if (!pending_owed(state))
            {
                throw std::logic_error("TSDProxy retained insertion requires insert-owed state");
            }
            const auto modified_time = current_lifecycle_time(slot);
            // The retained reference can be rewritten after this eager build,
            // with the source's once-per-time wake already consumed by removal.
            detail::stop_owned_ts_data_tree(TSDataView{element_type_, values_.value_memory(slot)});
            if (child_refresh_ == TSDProxyChildRefresh::OnChildTick) { pending_slots_[slot] |= RecheckPending; }
            static_cast<void>(retry_pending_child_at_slot(slot, modified_time, true));
            mark_modified(modified_time);
            return;
        }

        construct_child_at_slot(slot);
        if (slot < built_times_.size()) { built_times_[slot] = MIN_DT; }
        if (replay)
        {
            // Resume replays an insert the source timed while this proxy was
            // suspended; the resume time is current and settled on entry.
            detail::SlotInsertDispatch::notify(slot_observers_, slot, true);
            return;
        }
        // The source announces a slot before it records the mutation time, so
        // no clock here is known to be current: the first key has none, and a
        // later one may still show the previous cycle. Reads expose the unbuilt
        // child until the source delivers a time (hgraph#2172).
        mark_awaiting(slot);

        // An observer may release this proxy (hgraph#2069): only the stack
        // record says whether it survived. A throw ends the source insert
        // before its key relay, so a surviving proxy stops awaiting the time
        // it would have carried; a same-time retry then builds on read.
        InsertDispatch dispatch{.alive = true, .outer = insert_dispatch_};
        insert_dispatch_ = &dispatch;
        annotate_on_exception([&] { detail::SlotInsertDispatch::forward(slot_observers_, &source_sync_, slot); }, [&]() noexcept {
            if (!dispatch.alive) { return; }
            insert_dispatch_ = dispatch.outer;
            clear_pending(slot, AwaitingSourceTime);
        });
        if (dispatch.alive) { insert_dispatch_ = dispatch.outer; }
    }

    void TSDProxy::on_slot_removed(std::size_t slot)
    {
        if (source_suspended_) { return; }
        if (slot < source_children_.size()) { source_children_[slot].reset(); }
        structure_pending_ = true;
        erase_pending(slot);
        if (has_child(slot))
        {
            if (slot >= built_times_.size()) { built_times_.resize(slot + 1, MIN_DT); }
            built_times_[slot] = MAX_DT;
        }
        else if (slot < built_times_.size()) { built_times_[slot] = MIN_DT; }
        slot_observers_.notify_remove(slot);
    }

    void TSDProxy::on_slot_erased(std::size_t slot)
    {
        if (source_suspended_)
        {
            // A physical erase ends the slot's payload generation: resume must
            // not treat a later occupant, even with an equal key, as the same.
            if (slot < suspended_slots_.size()) { suspended_slots_[slot].erased = true; }
            return;
        }
        erase_pending(slot);
        if (slot < source_children_.size()) { source_children_[slot].reset(); }
        if (values_.has_slot(slot))
        {
            detail::stop_owned_ts_data_tree(TSDataView{element_type_, values_.value_memory(slot)});
            detail::invalidate_owned_ts_data_tree(TSDataView{element_type_, values_.value_memory(slot)});
        }
        if (slot < built_times_.size()) { built_times_[slot] = MIN_DT; }
        slot_observers_.notify_erase(slot);
        if (key_state_) { key_state_->adapter.invalidate_slot(slot); }
        values_.destroy_at(slot);
        updated_search_begin_ = TS_DATA_NO_CHILD_ID;
    }

    void TSDProxy::on_slots_cleared()
    {
        if (source_suspended_)
        {
            for (auto &entry : suspended_slots_) { entry.erased = true; }
            return;
        }
        clear_all_pending();
        source_children_.clear();
        for (std::size_t slot = 0; slot < values_.slot_capacity(); ++slot)
        {
            if (values_.has_slot(slot))
            {
                detail::stop_owned_ts_data_tree(TSDataView{element_type_, values_.value_memory(slot)});
                detail::invalidate_owned_ts_data_tree(TSDataView{element_type_, values_.value_memory(slot)});
            }
        }
        built_times_.assign(built_times_.size(), MIN_DT);
        slot_observers_.notify_clear();
        if (key_state_) { key_state_->adapter.clear(); }
        values_.destroy_all();
        updated_search_begin_ = TS_DATA_NO_CHILD_ID;
    }

    std::uint8_t &TSDProxy::PendingSlots::operator[](std::size_t slot) {
        if (!entries) { entries = std::make_unique<Map>(); }
        return (*entries)[slot];
    }

    TSDProxy::PendingSlots::Map::value_container_type TSDProxy::PendingSlots::snapshot() const {
        if (!entries) { return {}; }
        return entries->values();
    }

    bool TSDProxy::has_pending(std::size_t slot, PendingSlot flag) const noexcept
    {
        const auto &entries = pending_slots_.entries;
        if (!entries) { return false; }
        const auto entry = entries->find(slot);
        return entry != entries->end() && (entry->second & flag) != 0;
    }

    void TSDProxy::clear_pending(std::size_t slot, std::uint8_t flags) noexcept
    {
        auto &entries = pending_slots_.entries;
        if (!entries) { return; }
        const auto entry = entries->find(slot);
        if (entry == entries->end()) { return; }
        if ((entry->second & flags & AwaitingSourceTime) != 0) { --awaiting_count_; }
        entry->second = static_cast<std::uint8_t>(entry->second & ~flags);
        if (entry->second == 0) { entries->erase(entry); }
    }

    void TSDProxy::erase_pending(std::size_t slot) noexcept
    {
        clear_pending(slot, 0xFF);
        // A cancelled insert leaves its list entry behind; keep the stale
        // entries no more numerous than the outstanding marks.
        compact_awaiting();
    }

    void TSDProxy::clear_all_pending() noexcept
    {
        if (pending_slots_.entries) { pending_slots_.entries->clear(); }
        awaiting_slots_.clear();
        awaiting_count_ = 0;
    }

    void TSDProxy::mark_awaiting(std::size_t slot)
    {
        auto &flags = pending_slots_[slot];
        if ((flags & AwaitingSourceTime) != 0) { return; }  // already listed
        compact_awaiting();
        awaiting_slots_.push_back(slot);
        flags |= AwaitingSourceTime;
        ++awaiting_count_;
    }

    void TSDProxy::compact_awaiting() noexcept
    {
        // Amortised O(1) per mark: a compaction removes at least half of the
        // entries it scans. AwaitingListed drops repeated entries of a slot
        // that was cancelled and announced again.
        if (awaiting_slots_.size() <= 2 * awaiting_count_ + 8) { return; }
        std::size_t kept = 0;
        for (const auto slot : awaiting_slots_)
        {
            const auto entry = pending_slots_.entries->find(slot);
            if (entry == pending_slots_.entries->end() || (entry->second & AwaitingSourceTime) == 0 ||
                (entry->second & AwaitingListed) != 0)
                continue;
            entry->second = static_cast<std::uint8_t>(entry->second | AwaitingListed);
            awaiting_slots_[kept++] = slot;
        }
        awaiting_slots_.resize(kept);
        for (const auto slot : awaiting_slots_) { clear_pending(slot, AwaitingListed); }
    }

    void TSDProxy::adopt_source_time(DateTime modified_time) noexcept
    {
        if (built(modified_time) && modified_time > source_time_) { source_time_ = modified_time; }
    }

    void TSDProxy::settle_awaiting_inserts(DateTime modified_time)
    {
        if (!built(modified_time)) { return; }
        adopt_source_time(modified_time);
        // Deliveries carry the current mutation time and none precedes the
        // cycle it times, so one delivery times every insert announced before
        // it - including a sibling whose own key relay is still queued in a
        // deferred flush. The list holds each marked slot, so clearing the
        // listed slots clears every mark.
        for (const auto slot : awaiting_slots_) { clear_pending(slot, AwaitingSourceTime); }
        awaiting_slots_.clear();
        awaiting_count_ = 0;
    }

    void TSDProxy::on_source_modified(DateTime modified_time)
    {
        if (!source_storage_.valid() || value_ops_ == nullptr) { return; }
        // Suspended: the root registration only serves invalidation; resume reconciles.
        if (source_suspended_) { return; }
        require_concrete_build_time(modified_time);
        settle_awaiting_inserts(modified_time);

        auto dict = source_dict();
        bool touched = dict.next_removed_slot() != TS_DATA_NO_CHILD_ID;
        if (!touched && structure_pending_)
        {
            // A key can leave without its value ever being published. Only the
            // key set's range reports that for every source: a link has no
            // membership removals by slot (P8).
            const auto keys    = dict.key_set();
            const auto removed = keys.removed_values();
            touched            = removed.begin() != removed.end();
        }
        // Retry only lifecycle debt. Copy the small pending table because a
        // successful build erases itself and observers may re-enter lifecycle hooks.
        const auto pending = pending_slots_.snapshot();
        for (const auto &[slot, flags] : pending)
        {
            if ((flags & BuildPending) != 0 && has_pending(slot, BuildPending) && dict.slot_live(slot))
            {
                if (!has_child(slot))
                {
                    construct_child_at_slot(slot);
                    built_times_[slot] = MAX_DT;
                }
                if (built(built_times_[slot]))
                {
                    refresh_stale_child(slot);
                    clear_pending(slot, BuildPending);
                }
                else if (!retry_pending_child_at_slot(slot, modified_time)) { continue; }
                touched = true;
            }
        }
        const auto rechecks = pending_slots_.snapshot();
        for (const auto &[slot, flags] : rechecks)
        {
            if ((flags & RecheckPending) != 0 && has_pending(slot, RecheckPending) && dict.slot_live(slot) && has_child(slot))
            {
                refresh_stale_child(slot);
                clear_pending(slot, RecheckPending);
            }
        }
        for (auto slot = dict.next_modified_slot(); slot != TS_DATA_NO_CHILD_ID;
             slot = dict.next_modified_slot(slot))
        {
            const bool live = dict.slot_live(slot);
            if (dict.slot_removed(slot))
            {
                touched = true;
                continue;
            }
            if (!live) { continue; }

            if (!has_child(slot))
            {
                construct_child_at_slot(slot);
                if (slot >= built_times_.size()) { built_times_.resize(slot + 1, MIN_DT); }
                built_times_[slot] = MAX_DT;
                static_cast<void>(retry_pending_child_at_slot(slot, modified_time));
                touched = true;
                continue;
            }

            const auto state = slot < built_times_.size() ? built_times_[slot] : MIN_DT;
            if (pending_announced(state) || pending_owed(state))
            {
                if (retry_pending_child_at_slot(slot, modified_time)) { touched = true; }
                continue;
            }
            if (!built(state)) { throw std::logic_error("TSDProxy child has an invalid build stamp"); }
            if (dict.slot_added(slot)) { touched = true; }

            // OnChildTick proxies (from-REF): a LIVE slot whose source child
            // ticked re-runs the builder so links rebind on a retarget. The
            // proxy only marks itself modified when the child actually
            // recorded at this time, so same-reference re-publication stays
            // silent. StructureOnly proxies (to-REF) never rebuild on value
            // ticks - the materialised identity did not change.
            if (child_refresh_ == TSDProxyChildRefresh::OnChildTick)
            {
                refresh_stale_child(slot);
                auto child = TSDataView{element_type_, values_.value_memory(slot)};
                if (child.tracking().last_modified_time == modified_time) { touched = true; }
            }
        }

        // With no live slots, a source-root notification cannot have come
        // from a child value. It is therefore an explicit sample of the empty
        // collection and must remain visible through the proxy. Non-empty
        // sources retain the identity-sensitive suppression above.
        if (touched || dict.size() == 0) { mark_modified(modified_time); }
        // A key added and removed in one evaluation leaves the flag set, but
        // the source's key set did not change (hgraph#2371).
        if (std::exchange(structure_pending_, false) &&
            dict.key_set().base().last_modified_time() == modified_time)
        {
            mark_structure_modified(modified_time);
        }
    }

    TSDataView TSDProxy::source_view() const noexcept
    {
        return TSDataView{source_storage_.storage_ref()};
    }

    TSDDataView TSDProxy::source_dict() const
    {
        if (!source_storage_.valid()) { throw std::logic_error("TSDProxy is not bound to a source"); }
        auto source = source_view();
        return source.as_dict();
    }

    TSDataView TSDProxy::source_child_at_slot(std::size_t slot) const
    {
        return source_dict().at_slot(slot);
    }

    TSDataTracking &TSDProxy::tracking() noexcept
    {
        return tracking_;
    }

    const TSDataTracking &TSDProxy::tracking() const noexcept
    {
        return tracking_;
    }

    TSDataTracking &TSDProxy::key_set_tracking() noexcept
    {
        return key_set_tracking_;
    }

    const TSDataTracking &TSDProxy::key_set_tracking() const noexcept
    {
        return key_set_tracking_;
    }

    bool TSDProxy::has_child(std::size_t slot) const noexcept
    {
        return values_.has_slot(slot);
    }

    bool TSDProxy::child_updated(std::size_t slot) const noexcept
    {
        // TIME-ANCHORED: updated bits belong to the window they were marked
        // in (updated_window_). A reader in a LATER window (the proxy has
        // recorded since) must not see them - the lazy roll clears them on
        // the next record, but reads can arrive first (iteration order).
        return values_.slot_updated(slot) && updated_window_ == tracking_.last_modified_time;
    }

    std::size_t TSDProxy::next_updated_child(std::size_t previous) const noexcept
    {
        const auto first = previous == TS_DATA_NO_CHILD_ID ? 0 : previous + 1;
        if (first < updated_search_begin_ || first > updated_search_next_)
        {
            updated_search_begin_ = first;
            updated_search_next_ = next_updated_slot(values_.updated, previous);
        }
        return updated_search_next_;
    }

    std::size_t TSDProxy::next_modified_child(std::size_t previous, std::size_t limit) const
    {
        if (!source_available()) { return TS_DATA_NO_CHILD_ID; }
        auto dict = source_dict();
        for (;;)
        {
            // A reference may retarget after the source's once-per-time wake;
            // reconcile those slots lazily. Referenced values also tick without
            // a reference write, so include this proxy's own updated slots.
            const auto updated_slot = updated_window_ == tracking_.last_modified_time
                                          ? next_updated_child(previous) : TS_DATA_NO_CHILD_ID;
            auto source_slot = TS_DATA_NO_CHILD_ID;
            if (child_refresh_ == TSDProxyChildRefresh::OnChildTick &&
                dict.last_modified_time() >= tracking_.last_modified_time)
            {
                source_slot = dict.next_modified_slot(previous, std::min(limit, updated_slot));
            }
            const auto slot = std::min(source_slot, updated_slot);
            if (slot >= limit) { return TS_DATA_NO_CHILD_ID; }
            // Lazy reconciliation can mark this candidate updated. It is
            // already consumed: retain the known-empty interval after it
            // instead of making the next call search that interval again.
            if (updated_window_ == tracking_.last_modified_time)
                updated_search_begin_ = slot + 1;
            if (dict.slot_live(slot) && has_child(slot))
            {
                if (child_updated(slot)) { return slot; }
                const auto child = TSDataView{element_type_, child_at_slot(slot)};
                if (child.tracking().last_modified_time == tracking_.last_modified_time) { return slot; }
            }
            previous = slot;
        }
    }

    bool TSDProxy::slot_published(std::size_t slot) const
    {
        if (source_suspended_)
        {
            return slot < suspended_slots_.size() && suspended_slots_[slot].published;
        }
        if (!source_available()) { return false; }
        auto dict = source_dict();
        if (dict.slot_removed(slot)) { return true; }
        return dict.slot_live(slot) && has_child(slot) &&
               TSDataView{element_type_, values_.value_memory(slot)}.has_current_value();
    }

    const void *TSDProxy::child_at_slot(std::size_t slot) const
    {
        if (!has_child(slot)) { throw std::out_of_range("TSDProxy child slot is not constructed"); }
        refresh_stale_child(slot);
        return values_.value_memory(slot);
    }

    void *TSDProxy::child_at_slot(std::size_t slot)
    {
        if (!has_child(slot)) { throw std::out_of_range("TSDProxy child slot is not constructed"); }
        refresh_stale_child(slot);
        return values_.value_memory(slot);
    }

    void TSDProxy::subscribe_source()
    {
        if (subscribed_ || !source_storage_.valid()) { return; }
        source_dict().key_set().subscribe_slot_observer(&source_sync_);
        auto rollback_slot_observer = make_scope_exit<true>([&] {
            source_dict().key_set().unsubscribe_slot_observer(&source_sync_);
        });
        source_view().subscribe(&source_sync_);
        auto rollback_source = make_scope_exit<true>([&] { source_view().unsubscribe(&source_sync_); });
        source_dict().key_set().base().subscribe_key_relay(&source_sync_);
        auto rollback_key_relay = make_scope_exit<true>([&] {
            source_dict().key_set().base().unsubscribe_key_relay(&source_sync_);
            source_children_.clear();
        });
        subscribe_source_children();
        rollback_key_relay.release();
        rollback_source.release();
        rollback_slot_observer.release();
        subscribed_ = true;
    }

    void TSDProxy::subscribe_source_children()
    {
        if (child_refresh_ != TSDProxyChildRefresh::OnChildTick) { return; }
        auto dict = source_dict();
        for (std::size_t slot = 0; slot < dict.slot_capacity(); ++slot)
            if (dict.slot_live(slot)) { subscribe_source_child(slot); }
    }

    void TSDProxy::unsubscribe_source(bool strict) noexcept
    {
        source_children_.clear();
        if (!source_storage_.valid())
        {
            subscribed_ = false;
            return;
        }
        auto source = source_view();
        if (subscribed_)
        {
            FirstExceptionRecorder cleanup_errors;
            if (strict || (source.valid() && source.tracking().observers.contains(&source_sync_)))
                cleanup_errors.capture([&] { source.unsubscribe(&source_sync_); });
            cleanup_errors.capture([&] {
                source.as_dict().key_set().base().unsubscribe_key_relay(&source_sync_);
                source.as_dict().key_set().unsubscribe_slot_observer(&source_sync_);
            });
        }
        subscribed_ = false;
        source_storage_ = {};
    }

    void TSDProxy::on_source_invalidated(const TSDataTracking *source) noexcept
    {
        if (!subscribed_ || source == nullptr || !source_storage_.valid()) { return; }
        auto current = source_view();
        if (!current.valid() || &current.tracking() != source) { return; }

        source_children_.clear();
        const auto prior_refresh = child_refresh_;
        child_refresh_ = TSDProxyChildRefresh::Invalidating;
        auto restore_refresh = make_scope_exit([&]() noexcept { child_refresh_ = prior_refresh; });
        subscribed_ = false;
        static_cast<void>(fallback_on_exception(false, [&] {
            current.as_dict().key_set().base().unsubscribe_key_relay(&source_sync_);
            current.as_dict().key_set().unsubscribe_slot_observer(&source_sync_);
            return true;
        }));
        source_storage_ = {};

        for (std::size_t slot = 0; slot < values_.slot_capacity(); ++slot)
        {
            if (!values_.has_slot(slot)) { continue; }
            detail::stop_owned_ts_data_tree(TSDataView{element_type_, values_.value_memory(slot)});
        }
        for (std::size_t slot = 0; slot < values_.slot_capacity(); ++slot)
        {
            if (!values_.has_slot(slot)) { continue; }
            detail::invalidate_owned_ts_data_tree(TSDataView{element_type_, values_.value_memory(slot)});
        }
        tracking_.observers.invalidate(&tracking_);
        key_set_tracking_.observers.invalidate(&key_set_tracking_);
        // Nothing of the old source's times survives into a later bind: a
        // rebind over a source that never ticked shows no value (hgraph#2068).
        for (auto *record : {&tracking_, &key_set_tracking_})
        {
            record->last_modified_time = MIN_DT;
            record->last_empty_delta_time = MIN_DT;
        }
        static_cast<void>(fallback_on_exception(false, [&] {
            slot_observers_.notify_clear();
            return true;
        }));
        values_.destroy_all();
        std::ranges::fill(built_times_, MIN_DT);
        clear_all_pending();
        suspended_slots_.clear();
        source_suspended_ = false;
        updated_window_ = MIN_DT;
        source_time_ = MIN_DT;
        updated_search_begin_ = TS_DATA_NO_CHILD_ID;
        structure_pending_ = false;
    }

    void TSDProxy::sync_from_source(DateTime modified_time, bool force_modified)
    {
        updated_search_begin_ = TS_DATA_NO_CHILD_ID;
        if (!element_type_ || !source_storage_.valid() || value_ops_ == nullptr)
        {
            return;
        }

        auto dict = source_dict();
        values_.reserve_to(dict.slot_capacity());
        if (built_times_.size() < dict.slot_capacity()) { built_times_.resize(dict.slot_capacity(), MIN_DT); }

        bool changed = force_modified;
        bool structure_changed = dict.key_set().base().has_current_value() &&
                                 key_set_tracking_.last_modified_time == MIN_DT;
        const auto limit = std::max(dict.slot_capacity(), values_.slot_capacity());
        for (std::size_t slot = 0; slot < limit; ++slot)
        {
            if (slot < dict.slot_capacity() && dict.slot_live(slot))
            {
                if (!has_child(slot))
                {
                    construct_child_at_slot(slot);
                    structure_changed = true;
                    if (slot >= built_times_.size()) { built_times_.resize(slot + 1, MIN_DT); }
                    built_times_[slot] = MAX_DT;
                }

                const auto state = slot < built_times_.size() ? built_times_[slot] : MIN_DT;
                if (pending_announced(state) || pending_owed(state))
                {
                    if (retry_pending_child_at_slot(slot, modified_time)) { changed = true; }
                }
                else if (!built(state)) { throw std::logic_error("TSDProxy child has an invalid build stamp"); }
                continue;
            }

            // Pending removal retains constructed, stopped storage at its
            // stable address. The source's physical erase callback owns its
            // eventual invalidation and destruction.
            erase_pending(slot);
            if (slot < dict.slot_capacity() && dict.slot_occupied(slot)) { continue; }

            if (has_child(slot))
            {
                detail::invalidate_owned_ts_data_tree(
                    TSDataView{element_type_, values_.value_memory(slot)});
                if (slot < built_times_.size()) { built_times_[slot] = MIN_DT; }
                slot_observers_.notify_erase(slot);
                values_.destroy_at(slot);
                updated_search_begin_ = TS_DATA_NO_CHILD_ID;
                changed = true;
                structure_changed = true;
            }
        }

        if (changed) { mark_modified(modified_time); }
        if (structure_changed) { mark_structure_modified(modified_time); }
        structure_pending_ = false;
    }

    void TSDProxy::construct_child_at_slot(std::size_t slot)
    {
        if (!self_type_ || !element_type_)
        {
            throw std::logic_error("TSDProxy is not initialised");
        }

        if (values_.has_slot(slot)) { return; }

        values_.construct_at(slot);
        updated_search_begin_ = TS_DATA_NO_CHILD_ID;
        auto target = TSDataView{element_type_, values_.value_memory(slot)};
        target.mutable_tracking().parent = TSParentLink{self_type_, this, slot};
        detail::attach_owned_ts_data_parents(target.borrowed_ref());
    }

    bool TSDProxy::retry_pending_child_at_slot(std::size_t slot, DateTime modified_time, bool from_insert)
    {
        if (!has_child(slot) || value_ops_ == nullptr || !source_available())
        {
            throw std::logic_error("TSDProxy pending build requires a live child and source");
        }
        auto dict = source_dict();
        if (!dict.slot_live(slot)) { throw std::logic_error("TSDProxy cannot build a non-live source slot"); }

        const auto state = slot < built_times_.size() ? built_times_[slot] : MIN_DT;
        const bool owes_insert = pending_owed(state);
        if (!pending_announced(state) && !owes_insert)
        {
            if (built(state)) { return false; }
            throw std::logic_error("TSDProxy child has an invalid pending build stamp");
        }

        if (owes_insert && !from_insert)
        {
            // Reads, root ticks and same-source sync may retry a missed or
            // failed insert. Only the slot callback can take a replay step
            // still owed here or upstream in this slot-aligned proxy chain.
            const auto *proxy = this;
            while (true)
            {
                if (proxy->has_pending(slot, BuildingInsert) ||
                    (slot < proxy->suspended_slots_.size() &&
                     proxy->suspended_slots_[slot].state == SuspendedSlot::State::Removed))
                    return false;
                // Once a proxy has announced this child, earlier links in
                // the chain cannot still owe us its insert.
                if (slot >= proxy->built_times_.size() || !pending_owed(proxy->built_times_[slot])) { break; }
                if (detail::SlotInsertDispatch::queued(&proxy->source_sync_, slot)) { return false; }
                // Key adapters preserve the slot id and relay the insert.
                // Its turn may still be queued on either side of the relay.
                const auto *source = &proxy->source_storage_;
                while (source->valid() && source->storage_type().plan() == &MemoryUtils::plan_for<KeyAdaptingTSD>())
                {
                    const auto &adapter = *static_cast<const KeyAdaptingTSD *>(source->data());
                    if (detail::SlotInsertDispatch::queued(&adapter.key_set_sync_, slot)) { return false; }
                    source = &adapter.source_storage_;
                }
                if (!source->valid() || source->storage_type().plan() != &MemoryUtils::plan_for<TSDProxy>()) { break; }
                proxy = &proxy_storage(source->data());
            }
        }

        require_concrete_build_time(modified_time);
        auto &flags = pending_slots_[slot];
        flags |= BuildPending;
        if (owes_insert) { flags |= BuildingInsert; }
        // Reading the source can retry its failed build and synchronously
        // deliver our insert. That callback commits our stamp and delivery.
        const auto *expected_source = source_storage_.data();
        auto source_child = annotate_on_exception([&] { return source_child_at_slot(slot); },
                                                  [&] { clear_pending(slot, BuildingInsert); });
        if (owes_insert && !pending_owed(built_times_[slot])) { return false; }
        // The read can run observers that suspend, stop or rebind this proxy.
        if (source_suspended_ || !source_storage_.valid() || source_storage_.data() != expected_source ||
            !has_child(slot) || !source_dict().slot_live(slot))
        {
            clear_pending(slot, BuildingInsert);
            return false;
        }
        // Removal drops the per-child subscription and the insert callback
        // restores it. A recovered insert never saw that callback, so restore
        // it here from the child just read; it is a no-op where the callback
        // already did (hgraph#2181). A throw clears the insert window like
        // the read does.
        annotate_on_exception([&] { subscribe_source_child(slot, source_child); },
                              [&] { clear_pending(slot, BuildingInsert); });
        refresh_child_at_slot(slot, modified_time, source_child);
        if (owes_insert)
        {
            if (slot < suspended_slots_.size() && suspended_slots_[slot].state == SuspendedSlot::State::Removed)
                detail::SlotInsertDispatch::notify(slot_observers_, slot, true);
            else if (from_insert)
                detail::SlotInsertDispatch::forward(slot_observers_, &source_sync_, slot);
            else
                slot_observers_.notify_insert(slot);
        }
        return true;
    }

    DateTime TSDProxy::current_lifecycle_time(std::size_t slot) const
    {
        // The newest concrete clock is the current cycle. A source written
        // inside a node evaluation defers its notifications, so a
        // resurrection callback can arrive while this proxy still carries an
        // earlier cycle's time; the source records the cycle before deferring.
        // Every clock is monotonic and none runs ahead of the evaluation.
        auto lifecycle_time = MIN_DT;
        const auto adopt = [&lifecycle_time](DateTime candidate) noexcept {
            if (built(candidate) && candidate > lifecycle_time) { lifecycle_time = candidate; }
        };
        adopt(tracking_.last_modified_time);
        adopt(source_time_);
        if (source_available())
        {
            auto dict = source_dict();
            if (dict.slot_live(slot)) { adopt(dict.at_slot(slot).tracking().last_modified_time); }
            adopt(source_view().tracking().last_modified_time);
        }
        if (lifecycle_time == MIN_DT)
            throw std::logic_error("TSDProxy pending build requires a concrete lifecycle time");
        return lifecycle_time;
    }

    void TSDProxy::refresh_child_at_slot(std::size_t slot, DateTime modified_time, const TSDataView &source_child)
    {
        if (!element_type_ || value_ops_ == nullptr)
        {
            throw std::logic_error("TSDProxy is not initialised");
        }
        auto target = TSDataView{element_type_, values_.value_memory(slot)};
        annotate_on_exception([&] {
            value_ops_->build(*this, slot, target, source_child, modified_time, value_builder_context_);
        }, [&] {
            clear_pending(slot, BuildingInsert);
            pending_slots_[slot] |= BuildPending;
        });
        stamp_built(slot, modified_time);
    }

    void TSDProxy::stamp_built(std::size_t slot, DateTime modified_time)
    {
        require_concrete_build_time(modified_time);
        // Capacity is managed by the slot-observer callbacks (aligned with
        // ``values_`` and the source keyset); sync_from_source pre-reserves
        // for the initial bind, so this only defends against a stale call.
        if (built_times_.size() <= slot) { built_times_.resize(slot + 1, MIN_DT); }
        built_times_[slot] = modified_time;
        clear_pending(slot, BuildPending | AwaitingSourceTime | BuildingInsert);
    }

    bool TSDProxy::has_constructed_children() const noexcept
    {
        for (std::size_t slot = 0; slot < values_.slot_capacity(); ++slot)
        {
            if (values_.has_slot(slot)) { return true; }
        }
        return false;
    }

    bool TSDProxy::observes_source(const TSDataView &source) const noexcept
    {
        return subscribed_ && !source_suspended_ &&
               source_storage_.storage_type() == source.storage_type() &&
               source_storage_.data() == source.data();
    }

    bool TSDProxy::refresh_observed_source(const TSDataView &source, DateTime modified_time)
    {
        if (!observes_source(source)) { return false; }
        require_concrete_build_time(modified_time);
        if (source.has_current_value()) { mark_modified(modified_time); }
        return true;
    }

    bool TSDProxy::source_identities_match() const
    {
        if (!source_available() || value_ops_ == nullptr) { return false; }
        if (value_ops_->source_identity_matches == nullptr)
            return child_refresh_ == TSDProxyChildRefresh::StructureOnly;

        auto dict = source_dict();
        for (std::size_t slot = 0; slot < dict.slot_capacity(); ++slot)
        {
            if (!dict.slot_live(slot)) { continue; }
            if (!has_child(slot)) { return false; }
            const auto state = slot < built_times_.size() ? built_times_[slot] : MIN_DT;
            if (!built(state)) { return false; }
            const auto target = TSDataView{element_type_, values_.value_memory(slot)};
            if (!value_ops_->source_identity_matches(*this, slot, target, dict.at_slot(slot),
                                                     value_builder_context_))
                return false;
        }
        return true;
    }

    void TSDProxy::refresh_stale_child(std::size_t slot) const
    {
        if (source_suspended_ || !has_child(slot) || value_ops_ == nullptr || !source_storage_.valid()) { return; }
        // A retiring child is read as retained: the source slot may already
        // hold a later occupant, which must not rebuild it (hgraph#2067).
        if (slot == retiring_slot()) { return; }
        // The snapshot stays Removed until replay finishes this insert.
        // A sibling callback or the builder's own downstream wake can read
        // the retained child before then. Only the replay may rebuild it.
        if (slot < suspended_slots_.size() && suspended_slots_[slot].state == SuspendedSlot::State::Removed)
            return;
        auto dict = source_dict();
        if (!dict.slot_live(slot)) { return; }
        auto source_child = dict.at_slot(slot);
        if (!source_child.valid()) { return; }
        auto *self = const_cast<TSDProxy *>(this);
        auto built_time = slot < built_times_.size() ? built_times_[slot] : MIN_DT;
        if (pending_announced(built_time) && has_pending(slot, AwaitingSourceTime)) { return; }
        if (pending_announced(built_time) || pending_owed(built_time))
        {
            if (!self->retry_pending_child_at_slot(slot, current_lifecycle_time(slot))) { return; }
            built_time = built_times_[slot];
        }
        if (!built(built_time)) { throw std::logic_error("TSDProxy child has an invalid build stamp"); }

        const auto source_time = source_child.tracking().last_modified_time;
        if (pending_owed(source_time))
        {
            throw std::logic_error("TSDProxy source child has an invalid modified time");
        }
        if (pending_announced(source_time)) { return; }
        if (!built(source_time)) { throw std::logic_error("TSDProxy source child time is out of range"); }
        if (source_time < built_time) { return; }
        if (source_time > built_time)
        {
            self->refresh_child_at_slot(slot, source_time, source_child);
            return;
        }

        if (child_refresh_ == TSDProxyChildRefresh::StructureOnly) { return; }
        if (child_refresh_ != TSDProxyChildRefresh::OnChildTick ||
            value_ops_->source_identity_matches == nullptr)
            throw std::logic_error("TSDProxy identity reconciliation requires a matcher");

        const auto target = TSDataView{element_type_, values_.value_memory(slot)};
        if (value_ops_->source_identity_matches(*this, slot, target, source_child,
                                                value_builder_context_))
            return;

        self->refresh_child_at_slot(slot, source_time, source_child);
    }

    void TSDProxy::mark_modified(DateTime modified_time)
    {
        if (tracking_.record_modified(modified_time)) { tracking_.parent.notify_child_modified(modified_time); }
    }

    void TSDProxy::mark_structure_modified(DateTime modified_time)
    {
        static_cast<void>(key_set_tracking_.record_modified(modified_time));
    }

    void TSDProxy::record_child_modified(std::size_t slot, DateTime modified_time)
    {
        if (source_suspended_ || !has_child(slot) || !source_available()) { return; }
        // LAZY delta-window roll: updated bits describe the CURRENT window
        // only - a record at a NEWER time clears the previous window's bits
        // (they otherwise over-report the Modified surface forever). Older
        // times (replayed source history on a fresh bind) join the current
        // window instead of rebasing it.
        if (modified_time != MIN_DT && modified_time > updated_window_)
        {
            values_.updated.reset();
            updated_search_begin_ = TS_DATA_NO_CHILD_ID;
            updated_window_ = modified_time;
        }
        auto dict = source_dict();
        if (dict.slot_live(slot))
        {
            values_.mark_updated(slot);
            if (slot >= updated_search_begin_ && slot < updated_search_next_)
                updated_search_next_ = slot;
        }
    }

    TSDProxy::KeyState &TSDProxy::ensure_key_state()
    {
        if (!key_state_) { key_state_ = std::make_unique<KeyState>(); }
        return *key_state_;
    }

    void TSDProxy::notify_key(const ValueView &source_key, DateTime modified_time)
    {
        if (!key_state_)
        {
            key_set_tracking_.observers.notify_key(source_key, modified_time);
            return;
        }
        ConvertedKeyView converted;
        if (key_state_->adapter.convert_notification(converted, source_key))
        {
            key_set_tracking_.observers.notify_key(converted.view, modified_time);
        }
    }

    std::size_t TSDProxy::retiring_slot() const noexcept
    {
        return key_state_ ? key_state_->retiring_slot : TS_DATA_NO_CHILD_ID;
    }

    const Value *TSDProxy::retiring_key(std::size_t slot) const noexcept
    {
        return slot == retiring_slot() && slot < suspended_slots_.size() ? &suspended_slots_[slot].key : nullptr;
    }

    ValueView TSDProxy::adapt_slot_key(std::size_t slot, const ValueView &source_key) const
    {
        if (key_state_) { return key_state_->adapter.project_slot(slot, source_key); }
        return ValueView{source_key.binding(), source_key.data()};
    }

    void TSDProxy::subscribe_slot_observer(SlotObserver *observer)
    {
        slot_observers_.add(observer);
    }

    void TSDProxy::unsubscribe_slot_observer(SlotObserver *observer)
    {
        slot_observers_.remove(observer);
    }

    void TSDProxy::suspend_source()
    {
        if (!source_storage_.valid() || source_suspended_) { return; }
        snapshot_suspended_slots();
        source_suspended_ = true;
        for (std::size_t slot = 0; slot < values_.slot_capacity(); ++slot)
        {
            if (!values_.has_slot(slot)) { continue; }
            TSDataView{element_type_, values_.value_memory(slot)}.mutable_tracking().parent = {};
        }
        // The source registrations stay: the root one delivers invalidation
        // (the retained handle must not outlive the source), the slot one
        // records physical erases so resume can tell a reused slot from the
        // original. Everything else is ignored while suspended.
        source_children_.clear();
    }

    void TSDProxy::suspend_after_failed_bind(bool keep_snapshot) noexcept
    {
        if (!subscribed_ || !source_storage_.valid() || source_suspended_) { return; }
        const bool snapshot_taken = fallback_on_exception(false, [&] {
            // Drop unannounced initial builds. A removed snapshot child was
            // already published and must remain readable until its replay.
            auto dict = source_dict();
            for (std::size_t slot = 0; slot < values_.slot_capacity(); ++slot)
            {
                if (!values_.has_slot(slot) || slot >= dict.slot_capacity() || !dict.slot_live(slot) ||
                    slot >= built_times_.size() || !pending_owed(built_times_[slot]))
                    continue;
                if (keep_snapshot && slot < suspended_slots_.size() &&
                    suspended_slots_[slot].state == SuspendedSlot::State::Removed)
                    continue;
                detail::invalidate_owned_ts_data_tree(TSDataView{element_type_, values_.value_memory(slot)});
                values_.destroy_at(slot);
                built_times_[slot] = MIN_DT;
                erase_pending(slot);
            }
            updated_search_begin_ = TS_DATA_NO_CHILD_ID;
            // An interrupted resume keeps its snapshot: reconciliation records
            // each completed step in it. Refreshing would run the builder.
            if (!keep_snapshot) { snapshot_suspended_slots(false); }
            return true;
        });
        if (!snapshot_taken)
        {
            // Without a snapshot a resume cannot tell generations apart:
            // release the source so the next bind reconfigures.
            suspended_slots_.clear();
            unsubscribe_source(false);
            return;
        }
        source_suspended_ = true;
        for (std::size_t slot = 0; slot < values_.slot_capacity(); ++slot)
        {
            if (!values_.has_slot(slot)) { continue; }
            TSDataView{element_type_, values_.value_memory(slot)}.mutable_tracking().parent = {};
        }
        source_children_.clear();
    }

    void TSDProxy::snapshot_suspended_slots(bool refresh)
    {
        auto dict = source_dict();
        suspended_slots_.clear();
        suspended_slots_.resize(dict.slot_capacity());
        for (std::size_t slot = 0; slot < suspended_slots_.size(); ++slot)
        {
            if (!dict.slot_occupied(slot)) { continue; }
            const bool live = dict.slot_live(slot);
            if (refresh && live && has_child(slot)) { refresh_stale_child(slot); }
            auto &entry = suspended_slots_[slot];
            entry.published = dict.slot_removed(slot) ||
                              (live && has_child(slot) &&
                               TSDataView{element_type_, values_.value_memory(slot)}.has_current_value());
            if (!has_child(slot)) { continue; }
            entry.state = live ? SuspendedSlot::State::Live : SuspendedSlot::State::Removed;
            entry.key = Value{dict.key_at_slot(slot)};
        }
    }

    void TSDProxy::reconcile_suspended_slots(DateTime modified_time)
    {
        if (!source_storage_.valid()) { return; }
        auto dict = source_dict();
        // The source timed every insert announced before the resume no later
        // than the resume time, which is concrete and current: settle them
        // so no slot awaits a delivery during the resume, and a replayed
        // insert sets no mark.
        settle_awaiting_inserts(modified_time);
        const auto old_capacity = values_.slot_capacity();
        if (dict.slot_capacity() > old_capacity)
        {
            on_slot_capacity(old_capacity, dict.slot_capacity());
        }

        // Every callback sees the proxy as it was before the resume: the
        // modification is recorded once, after the last one. A
        // reconciliation interrupted by a throwing builder or observer still
        // records what it published.
        bool changed = false;
        const auto mark_changed = [&] {
            if (!changed) { return; }
            mark_modified(modified_time);
            mark_structure_modified(modified_time);
        };
        auto mark_on_failure = make_scope_exit<true>(mark_changed);
        const auto limit = std::max(dict.slot_capacity(), values_.slot_capacity());
        for (std::size_t slot = 0; slot < limit; ++slot)
        {
            using State = SuspendedSlot::State;
            const auto state = slot < suspended_slots_.size() ? suspended_slots_[slot].state : State::None;
            const bool occupied = slot < dict.slot_capacity() && dict.slot_occupied(slot);
            const bool live = occupied && dict.slot_live(slot);

            if (state != State::None && has_child(slot))
            {
                // Each completed step is recorded in the entry, so a resume
                // interrupted by a throwing builder or observer can be
                // retried without replaying it.
                auto &entry = suspended_slots_[slot];
                if (entry.erased || !occupied)
                {
                    // The slot's payload generation ended (and possibly another
                    // key, or the same key, took the slot): retire the old child
                    // exactly as the live protocol would, with the retiring
                    // key and removed state readable by the callbacks.
                    auto &retiring = ensure_key_state().retiring_slot;
                    retiring = slot;
                    auto clear_retiring = make_scope_exit([&]() noexcept { retiring = TS_DATA_NO_CHILD_ID; });
                    if (state == State::Live)
                    {
                        on_slot_removed(slot);
                        entry.state = State::Removed;
                    }
                    on_slot_erased(slot);
                    // Retired: a later occupant is announced below as new.
                    entry = SuspendedSlot{};
                    changed = true;
                }
                else if (state == State::Live && !live)
                {
                    auto &retiring = ensure_key_state().retiring_slot;
                    retiring = slot;
                    auto clear_retiring = make_scope_exit([&]() noexcept { retiring = TS_DATA_NO_CHILD_ID; });
                    on_slot_removed(slot);
                    entry.state = State::Removed;
                    changed = true;
                    continue;
                }
                else if (state == State::Removed && live)
                {
                    // The stamp commits the build before dispatch. A throwing
                    // observer owns its retry; never announce our insert again.
                    auto record_insert = make_scope_exit([&]() noexcept {
                        if (slot >= built_times_.size() || !built(built_times_[slot])) { return; }
                        entry.state = State::Live;
                        changed = true;
                    });
                    on_slot_inserted(slot, true);
                    continue;
                }
                else { continue; }
            }
            if (live && !has_child(slot))
            {
                // Record the generation before announcing it: if a later step
                // throws, the kept snapshot must let the retry retire this
                // child should its slot be erased while suspended.
                if (suspended_slots_.size() <= slot) { suspended_slots_.resize(slot + 1); }
                suspended_slots_[slot] = SuspendedSlot{
                    .state = SuspendedSlot::State::Live, .key = Value{dict.key_at_slot(slot)}};
                on_slot_inserted(slot, true);
                changed = true;
            }
        }
        mark_on_failure.release();
        mark_changed();
    }

    void TSDProxy::stop() noexcept
    {
        unsubscribe_source(false);
        source_suspended_ = false;
        suspended_slots_.clear();
    }

    TSDataTypeRef tsd_proxy_data_type_for(const TSValueTypeMetaData &schema,
                                          TSRoleTypeRef element_type,
                                          ValueTypeRef key_binding)
    {
        const auto &context = tsd_proxy_context_for(
            schema, element_type, TypeRole::Data, key_binding);
        return TSDataTypeRef::checked(intern_ts_type(
            schema, TypeRole::Data, *context.plan, context.dict_ops, "ts.tsd.proxy.data"));
    }

    TSOutputTypeRef tsd_proxy_output_type_for(const TSValueTypeMetaData &schema,
                                              TSRoleTypeRef element_type,
                                              ValueTypeRef key_binding)
    {
        const auto &context = tsd_proxy_context_for(
            schema, element_type, TypeRole::Output, key_binding);
        return TSOutputTypeRef::checked(intern_ts_type(
            schema, TypeRole::Output, *context.plan, context.dict_ops, "ts.tsd.proxy.output"));
    }

    void clear_tsd_proxy_contexts() noexcept
    {
        std::lock_guard lock(tsd_proxy_context_mutex());
        tsd_proxy_contexts().clear();
    }

    void bind_tsd_proxy(const TSDataView       &proxy,
                        const TSDDataView      &source,
                        const TSDProxyValueOps *value_ops,
                        const void             *builder_context,
                        DateTime modified_time,
                        TSDProxyChildRefresh child_refresh)
    {
        if (!proxy.valid()) { throw std::invalid_argument("bind_tsd_proxy requires a live proxy view"); }
        if (proxy.schema() == nullptr || proxy.schema()->kind != TSTypeKind::TSD)
        {
            throw std::invalid_argument("bind_tsd_proxy requires a TSD proxy schema");
        }
        if (proxy.storage_type().plan() != &MemoryUtils::plan_for<TSDProxy>())
        {
            throw std::invalid_argument("bind_tsd_proxy requires storage backed by TSDProxy");
        }
        if (source.schema() == nullptr || source.schema()->kind != TSTypeKind::TSD ||
            !key_schemas_storage_equivalent(source.schema()->key_type(), proxy.schema()->key_type()))
        {
            throw std::invalid_argument("bind_tsd_proxy requires a source TSD with a storage-equivalent key schema");
        }

        const auto &dict   = proxy.as_dict();
        const auto &layout = dict.layout();
        if (!layout.element_type)
        {
            throw std::logic_error("bind_tsd_proxy requires an element binding");
        }

        auto &storage = proxy_storage(const_cast<void *>(proxy.data()));
        storage.bind(proxy.storage_type(), layout.element_type, source, value_ops,
                     builder_context, modified_time, child_refresh);
    }

    // -- RFC 0035 seams: the TSD proxy for ts_data_structured_conversions.cpp -
    namespace ts_data_seams
    {
        namespace
        {
            [[nodiscard]] const TSDProxyContext &proxy(const void *context) noexcept
            {
                return *static_cast<const TSDProxyContext *>(context);
            }

            template <SetSurface Surface>
            constexpr TSDProxySetSurface set_surface_of()
            {
                if constexpr (Surface == SetSurface::added) { return TSDProxySetSurface::Added; }
                else if constexpr (Surface == SetSurface::removed) { return TSDProxySetSurface::Removed; }
                else { return TSDProxySetSurface::Live; }
            }

            template <ProxyMapSurface Surface>
            constexpr TSDProxyMapSurface map_surface_of()
            {
                if constexpr (Surface == ProxyMapSurface::added) { return TSDProxyMapSurface::Added; }
                else if constexpr (Surface == ProxyMapSurface::removed) { return TSDProxyMapSurface::Removed; }
                else if constexpr (Surface == ProxyMapSurface::modified) { return TSDProxyMapSurface::Modified; }
                else { return TSDProxyMapSurface::Live; }
            }
        }  // namespace

        const TSDDataLayout &proxy_layout(const void *context) noexcept { return proxy(context).layout; }

        const TSDataTracking &proxy_tracking(const void *memory) noexcept { return proxy_storage(memory).tracking(); }

        const TSDataTracking &proxy_key_set_tracking(const void *memory) noexcept
        {
            return proxy_storage(memory).key_set_tracking();
        }

        std::size_t proxy_slot_capacity(const void *memory)
        {
            return TSDProxyContext::slot_capacity(nullptr, memory);
        }

        bool proxy_slot_live(const void *memory, std::size_t slot)
        {
            return TSDProxyContext::slot_live(nullptr, memory, slot);
        }

        bool proxy_has_child(const void *memory, std::size_t slot) noexcept { return proxy_storage(memory).has_child(slot); }

        const void *proxy_child_at_slot(const void *memory, std::size_t slot)
        {
            return proxy_storage(memory).child_at_slot(slot);
        }

        ValueView proxy_key_at_slot(const void *memory, std::size_t slot)
        {
            return TSDProxyContext::key_at_slot(nullptr, memory, slot);
        }

        template <SetSurface Surface>
        Range<ValueView> proxy_keys(const void *context, const void *memory)
        {
            return TSDProxyContext::set_range<set_surface_of<Surface>()>(context, memory);
        }

        template <SetSurface Surface>
        Range<ValueView> proxy_membership_keys(const void *context, const void *memory)
        {
            if constexpr (Surface == SetSurface::live) { return proxy_keys<SetSurface::live>(context, memory); }
            else if constexpr (Surface == SetSurface::added)
            {
                return TSDProxyContext::map_key_range<TSDProxyMapSurface::Added>(context, memory);
            }
            else { return TSDProxyContext::map_key_range<TSDProxyMapSurface::Removed>(context, memory); }
        }

        template <SetSurface Surface>
        bool proxy_slot_in_set_surface(const void *context, const void *memory, std::size_t slot)
        {
            return TSDProxyContext::slot_in_set_surface<set_surface_of<Surface>()>(context, memory, slot);
        }

        template <ProxyMapSurface Surface>
        std::size_t proxy_next_map_slot(const void *context, const void *memory, std::size_t first)
        {
            return TSDProxyContext::map_seek<map_surface_of<Surface>()>(context, memory, first);
        }

        template <ProxyMapSurface Surface>
        bool proxy_slot_in_map_surface(const void *context, const void *memory, std::size_t slot)
        {
            return TSDProxyContext::map_slot_in_surface<map_surface_of<Surface>()>(context, memory, slot);
        }

        template <ProxyMapSurface Surface>
        ValueView proxy_map_value_at_slot(const void *context, const void *memory, std::size_t slot)
        {
            return TSDProxyContext::map_value_at_slot<map_surface_of<Surface>()>(context, memory, slot);
        }

        template std::size_t proxy_next_map_slot<ProxyMapSurface::live>(const void *, const void *, std::size_t);
        template std::size_t proxy_next_map_slot<ProxyMapSurface::added>(const void *, const void *, std::size_t);
        template std::size_t proxy_next_map_slot<ProxyMapSurface::removed>(const void *, const void *, std::size_t);
        template std::size_t proxy_next_map_slot<ProxyMapSurface::modified>(const void *, const void *, std::size_t);

        // One instantiation per surface: the bridge calls the selected one.
        template Range<ValueView> proxy_keys<SetSurface::live>(const void *, const void *);
        template Range<ValueView> proxy_keys<SetSurface::added>(const void *, const void *);
        template Range<ValueView> proxy_keys<SetSurface::removed>(const void *, const void *);
        template Range<ValueView> proxy_membership_keys<SetSurface::live>(const void *, const void *);
        template Range<ValueView> proxy_membership_keys<SetSurface::added>(const void *, const void *);
        template Range<ValueView> proxy_membership_keys<SetSurface::removed>(const void *, const void *);
        template bool proxy_slot_in_set_surface<SetSurface::live>(const void *, const void *, std::size_t);
        template bool proxy_slot_in_set_surface<SetSurface::added>(const void *, const void *, std::size_t);
        template bool proxy_slot_in_set_surface<SetSurface::removed>(const void *, const void *, std::size_t);
        template bool proxy_slot_in_map_surface<ProxyMapSurface::live>(const void *, const void *, std::size_t);
        template bool proxy_slot_in_map_surface<ProxyMapSurface::added>(const void *, const void *, std::size_t);
        template bool proxy_slot_in_map_surface<ProxyMapSurface::removed>(const void *, const void *, std::size_t);
        template bool proxy_slot_in_map_surface<ProxyMapSurface::modified>(const void *, const void *, std::size_t);
        template ValueView proxy_map_value_at_slot<ProxyMapSurface::live>(const void *, const void *, std::size_t);
        template ValueView proxy_map_value_at_slot<ProxyMapSurface::added>(const void *, const void *, std::size_t);
        template ValueView proxy_map_value_at_slot<ProxyMapSurface::removed>(const void *, const void *, std::size_t);
        template ValueView proxy_map_value_at_slot<ProxyMapSurface::modified>(const void *, const void *, std::size_t);
    }  // namespace ts_data_seams
}  // namespace hgraph
