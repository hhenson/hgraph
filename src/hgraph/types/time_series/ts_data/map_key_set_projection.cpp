#include <hgraph/types/time_series/ts_data/map_key_set_projection.h>

#include "collection_materialization.h"

#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/python_ops.h>
#include <hgraph/types/value/compact_container_ops.h>
#include <hgraph/types/value/specialized_views.h>
#include <hgraph/types/value/value_builder.h>
#include <hgraph/util/scope.h>

#include <fmt/format.h>

#include <compare>
#include <iterator>
#include <memory>
#include <stdexcept>
#include <string>

namespace hgraph
{
    namespace
    {
        struct Ops
        {
            [[nodiscard]] static const MapValueOps &map(const void *context) noexcept
            {
                return static_cast<const MapKeySetProjection *>(context)->map_ops();
            }

            [[nodiscard]] static std::size_t size(const void *context, const void *memory) noexcept
            {
                const auto &m = map(context);
                return m.size(m.context, memory);
            }

            [[nodiscard]] static const void *element_at(const void *context, const void *memory, std::size_t index)
            {
                const auto &m = map(context);
                return m.element_at(m.context, memory, index);
            }

            [[nodiscard]] static ValueTypeRef element_binding(const void *context, const void *memory,
                                                              std::size_t index) noexcept
            {
                const auto &m = map(context);
                return m.element_binding(m.context, memory, index);
            }

            [[nodiscard]] static Range<ValueView> range(const void *context, const void *memory)
            {
                const auto &m = map(context);
                return m.make_keys_range(m.context, memory);
            }

            [[nodiscard]] static bool contains(const void *context, const void *memory, const void *key)
            {
                const auto &m = map(context);
                return m.contains(m.context, memory, key);
            }

            [[nodiscard]] static std::size_t hash(const void *context, const void *memory)
            {
                std::size_t result = 0;
                for (const auto key : range(context, memory)) { result ^= key.hash(); }
                return result;
            }

            [[nodiscard]] static bool equals(const void *context, const void *lhs, const void *rhs) noexcept
            {
                if (lhs == nullptr || rhs == nullptr) { return lhs == rhs; }
                return fallback_on_exception(false, [&] {
                    if (size(context, lhs) != size(context, rhs)) { return false; }
                    for (const auto key : range(context, lhs))
                    {
                        if (!contains(context, rhs, key.data())) { return false; }
                    }
                    return true;
                });
            }

            [[nodiscard]] static std::partial_ordering compare(const void *context, const void *lhs,
                                                               const void *rhs) noexcept
            {
                if (const auto order = value_ops_detail::null_order(lhs, rhs)) { return *order; }
                const auto lhs_size = size(context, lhs);
                const auto rhs_size = size(context, rhs);
                if (lhs_size < rhs_size) { return std::partial_ordering::less; }
                if (lhs_size > rhs_size) { return std::partial_ordering::greater; }
                return equals(context, lhs, rhs) ? std::partial_ordering::equivalent
                                                 : std::partial_ordering::unordered;
            }

            [[nodiscard]] static std::string to_string(const void *context, const void *memory)
            {
                fmt::memory_buffer out;
                fmt::format_to(std::back_inserter(out), "{{");
                bool first = true;
                for (const auto key : range(context, memory))
                {
                    if (!first) { fmt::format_to(std::back_inserter(out), ", "); }
                    first = false;
                    fmt::format_to(std::back_inserter(out), "{}", key.to_string());
                }
                fmt::format_to(std::back_inserter(out), "}}");
                return fmt::to_string(out);
            }

            [[nodiscard]] static SetStorage build_storage(const void *context, const ValueTypeRef &binding,
                                                          const void *memory)
            {
                if (binding.schema() == nullptr || binding.schema()->value_kind() != ValueTypeKind::Set)
                {
                    throw std::logic_error("map key-set copy requires a canonical set binding");
                }
                // The element plan the target set was interned with, not the ambient realization:
                // the copy must match the SetStorage layout its owning binding reads.
                const auto key_binding = compact_element_binding(binding);
                if (!key_binding) { throw std::logic_error("map key-set copy key binding is not resolved"); }
                SetBuilder builder{key_binding};
                for (const auto key : range(context, memory)) { detail::insert_projected_key(builder, key_binding, key); }
                return builder.build_storage();
            }

            static void copy_construct_view(const void *context, const ValueTypeRef &binding, void *dst,
                                            const void *memory)
            {
                auto storage = build_storage(context, binding, memory);
                std::construct_at(static_cast<SetStorage *>(dst), std::move(storage));
            }

            static void copy_assign_view(const void *context, const ValueTypeRef &binding, void *dst,
                                         const void *memory)
            {
                *static_cast<SetStorage *>(dst) = build_storage(context, binding, memory);
            }

            [[nodiscard]] static ValueTypeRef owning_type(const void *context, ValueTypeRef view_binding)
            {
                // Like the live key set's owning binding: a compact set over the map's own key
                // binding's owning type, so a detached Value never holds a graph-local binding.
                // A map whose key binding needs live memory falls back to the realization of the schema.
                const auto &m   = map(context);
                const auto  key = m.element_binding(m.context, nullptr, 0);
                if (key) { return compact_set_type(value_owning_type(key)); }
                const auto binding = value_owning_type(value_type_for_active_realization(view_binding.schema()));
                if (binding == nullptr) { throw std::logic_error("map key set has no canonical owning binding"); }
                return binding;
            }
        };
    }  // namespace

    MapKeySetProjection::MapKeySetProjection(const MapValueOps &map)
        : map_{&map}
    {
        set_ops_ = SetValueOps{
            {{ValueOpsKind::Set, this, false, &Ops::hash, &Ops::equals, &Ops::compare, &Ops::to_string,
              &python_ops_detail::forwarder<&PythonOps::TSData::map_key_set_projection_to_python>::call},
             &Ops::size,
             &Ops::element_at,
             &Ops::element_binding,
             &Ops::range,
             nullptr},
            &Ops::contains,
        };
        set_ops_.owning_type_impl         = &Ops::owning_type;
        set_ops_.copy_construct_view_impl = &Ops::copy_construct_view;
        set_ops_.copy_assign_view_impl    = &Ops::copy_assign_view;
    }
}  // namespace hgraph
