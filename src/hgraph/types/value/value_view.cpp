#include <hgraph/types/value/specialized_views.h>

#include "../metadata/detail/realized_value_seams.h"
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/value/compact_container_ops.h>
#include <hgraph/types/value/value.h>
#include <hgraph/types/value/value_hash.h>
#include <hgraph/util/scope.h>

#include <algorithm>
#include <compare>
#include <cstddef>
#include <fmt/format.h>
#include <optional>
#include <stdexcept>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <utility>

namespace hgraph
{
    namespace
    {
        [[nodiscard]] const char *schema_name(const ValueTypeMetaData *schema) noexcept
        {
            if (schema == nullptr || schema->header.label == nullptr) { return "<unnamed>"; }
            return schema->header.label;
        }

        [[nodiscard]] const ValueTypeMetaData *structural_schema(const ValueTypeMetaData *schema) noexcept
        {
            if (schema != nullptr && schema->try_value_kind() == ValueTypeKind::Bundle &&
                schema->wrapped_un_named != nullptr)
            {
                return schema->wrapped_un_named;
            }
            return schema;
        }

        [[nodiscard]] bool value_schema_equivalent(const ValueTypeMetaData *lhs,
                                                   const ValueTypeMetaData *rhs) noexcept
        {
            if (lhs == rhs) { return true; }
            if (lhs == nullptr || rhs == nullptr) { return false; }
            // Owned[T] borrows Bundle-shaped indexed operations, but is an
            // indirection schema rather than T's structural twin.
            if (lhs->is_indirect() || rhs->is_indirect()) { return false; }
            // A named bundle is structurally compatible with its anonymous
            // twin, but two different named bundles retain nominal identity.
            if (lhs->try_value_kind() == ValueTypeKind::Bundle &&
                rhs->try_value_kind() == ValueTypeKind::Bundle)
            {
                if (lhs->is_named_bundle() && rhs->is_named_bundle()) { return false; }
                if (lhs->is_named_bundle()) { lhs = lhs->wrapped_un_named; }
                if (rhs->is_named_bundle()) { rhs = rhs->wrapped_un_named; }
                if (lhs == rhs) { return true; }
            }

            const auto lhs_kind = lhs->try_value_kind();
            const auto rhs_kind = rhs->try_value_kind();
            if (!lhs_kind.has_value() || lhs_kind != rhs_kind) { return false; }

            switch (*lhs_kind)
            {
                case ValueTypeKind::Atomic:
                    return false;

                case ValueTypeKind::Tuple:
                case ValueTypeKind::Bundle:
                    if (lhs->field_count != rhs->field_count) { return false; }
                    for (std::size_t index = 0; index < lhs->field_count; ++index)
                    {
                        const std::string_view lhs_name = lhs->fields[index].name != nullptr
                                                              ? std::string_view{lhs->fields[index].name}
                                                              : std::string_view{};
                        const std::string_view rhs_name = rhs->fields[index].name != nullptr
                                                              ? std::string_view{rhs->fields[index].name}
                                                              : std::string_view{};
                        if (lhs_name != rhs_name) { return false; }
                        if (!value_schema_equivalent(lhs->fields[index].type, rhs->fields[index].type))
                        {
                            return false;
                        }
                    }
                    return true;

                case ValueTypeKind::List:
                case ValueTypeKind::Set:
                case ValueTypeKind::CyclicBuffer:
                case ValueTypeKind::Queue:
                case ValueTypeKind::Optional:  // as its payload is (RFC 0050)
                    return value_schema_equivalent(lhs->element_type, rhs->element_type);

                case ValueTypeKind::Map:
                    return value_schema_equivalent(lhs->key_type, rhs->key_type) &&
                           value_schema_equivalent(lhs->element_type, rhs->element_type);

                case ValueTypeKind::Any:
                    // Unconstrained and singleton: any two Any schemas are equivalent.
                    return true;
            }

            return false;
        }

        [[nodiscard]] bool ordered_indexed_kind(ValueTypeKind kind) noexcept
        {
            return kind == ValueTypeKind::Tuple || kind == ValueTypeKind::Bundle ||
                   kind == ValueTypeKind::List || kind == ValueTypeKind::CyclicBuffer ||
                   kind == ValueTypeKind::Queue;
        }

        [[nodiscard]] bool semantic_indexed_equals(const ValueView &lhs, const ValueView &rhs)
        {
            const auto a    = lhs.as_indexed_view();
            const auto b    = rhs.as_indexed_view();
            const auto size = a.size();
            if (size != b.size()) { return false; }
            for (std::size_t index = 0; index < size; ++index)
            {
                if (!a.at(index).equals(b.at(index))) { return false; }
            }
            return true;
        }

        [[nodiscard]] std::partial_ordering semantic_indexed_compare(const ValueView &lhs, const ValueView &rhs)
        {
            const auto a    = lhs.as_indexed_view();
            const auto b    = rhs.as_indexed_view();
            const auto size = std::min(a.size(), b.size());
            for (std::size_t index = 0; index < size; ++index)
            {
                const auto child_order = a.at(index).compare(b.at(index));
                if (child_order != 0) { return child_order; }
            }
            if (a.size() < b.size()) { return std::partial_ordering::less; }
            if (a.size() > b.size()) { return std::partial_ordering::greater; }
            return std::partial_ordering::equivalent;
        }

        [[nodiscard]] ValueTypeRef first_indexed_element_binding(const ValueView &view)
        {
            const auto indexed = view.as_indexed_view();
            return indexed.size() == 0 ? nullptr : indexed.at(0).binding();
        }

        [[nodiscard]] const ValueView &key_of(const ValueView &element) noexcept { return element; }
        [[nodiscard]] const ValueView &key_of(const std::pair<ValueView, ValueView> &entry) noexcept { return entry.first; }

        // One schema has several memory layouts: that of a graph, that of its
        // owning representation, and one for each generation of a class
        // hierarchy (hgraph#2665). Raw lookup is only valid for matching
        // bindings, so compare the borrowed entries directly when the layouts
        // differ, without allocating a converted key.
        template <typename View, typename Equal>
        [[nodiscard]] bool equal_across_key_layouts(const View &a, const View &b, ValueTypeRef left,
                                                    ValueTypeRef right, Equal equal)
        {
            // Keys of two schemas are not equal, whatever their fields hold.
            if (left.schema() != right.schema()) { return false; }
            // Captures preserve iteration order. Only search by content
            // when a separately constructed collection orders keys differently,
            // and then through one index, so that the comparison stays linear.
            using Position = std::remove_cvref_t<decltype(b.begin())>;
            std::optional<std::unordered_map<ValueView, Position, ValueHash, ValueEqual>> by_key;
            auto pos = b.begin();
            for (const auto &entry : a)
            {
                if (!equal(entry, *pos))
                {
                    if (!by_key.has_value())
                    {
                        by_key.emplace(b.size());
                        for (auto other = b.begin(); other != b.end(); ++other)
                        {
                            const auto  entry_of_b = *other;
                            const auto &key        = key_of(entry_of_b);
                            by_key->emplace(ValueView{key.binding(), key.data()}, other);
                        }
                    }
                    const auto match = by_key->find(key_of(entry));
                    if (match == by_key->end() || !equal(entry, *match->second)) { return false; }
                }
                ++pos;
            }
            return true;
        }

        [[nodiscard]] bool semantic_set_equals(const ValueView &lhs, const ValueView &rhs)
        {
            const auto a = lhs.as_set();
            const auto b = rhs.as_set();
            if (a.size() != b.size()) { return false; }
            if (a.size() == 0) { return true; }
            const auto left = first_indexed_element_binding(lhs);
            const auto right = first_indexed_element_binding(rhs);
            if (left != right)
            {
                return equal_across_key_layouts(a, b, left, right, [](const auto &x, const auto &y) {
                    return x.equals(y);
                });
            }

            for (const auto key : a)
            {
                if (!b.contains(key)) { return false; }
            }
            return true;
        }

        [[nodiscard]] std::partial_ordering semantic_set_compare(const ValueView &lhs, const ValueView &rhs)
        {
            const auto a = lhs.as_set();
            const auto b = rhs.as_set();
            if (a.size() < b.size()) { return std::partial_ordering::less; }
            if (a.size() > b.size()) { return std::partial_ordering::greater; }
            return semantic_set_equals(lhs, rhs) ? std::partial_ordering::equivalent
                                                 : std::partial_ordering::unordered;
        }

        [[nodiscard]] bool semantic_map_equals(const ValueTypeMetaData *element, const ValueView &lhs, const ValueView &rhs);

        [[nodiscard]] bool empty_handle(const ValueView &value)
        {
            if (!value.has_value() || !value.schema()->is_indirect()) return false;
            const auto payload = value.concrete();
            return !payload.has_value() || payload.schema()->is_indirect();
        }
    }  // namespace

    namespace realized_detail
    {
        // The maps already agree on their declared element schema. A
        // projection can borrow an entry with different physical wrappers
        // inside it. Compare those entries through their own child views,
        // keeping the ordinary scalar and indirect-handle rules at leaves.
        [[nodiscard]] bool mapped_value_equals(const ValueTypeMetaData *target, const ValueView &lhs, const ValueView &rhs)
        {
            const auto *left = lhs.schema();
            const auto *right = rhs.schema();
            if (!target || !left || !right || (left == target && right == target)) return lhs.equals(rhs);
            // Only the declared destination decides whether an empty handle
            // becomes a hole. Either borrowed operand can have a plain layout.
            const bool left_empty = empty_handle(lhs);
            const bool right_empty = empty_handle(rhs);
            if (left_empty || right_empty)
            {
                if (target->is_indirect()) return left_empty && right_empty;
                return (left_empty || !lhs.has_value()) && (right_empty || !rhs.has_value());
            }
            if (!lhs.has_value() || !rhs.has_value()) return lhs.has_value() == rhs.has_value();
            const auto kind = target->try_value_kind();
            if (target->is_indirect() || left->is_indirect() || right->is_indirect() ||
                // Only a named target compares by nominal type. An unnamed one
                // takes the fields of either operand (hgraph#2165), as
                // mapped_value_hash and assign_projected_value do.
                (target->is_named_bundle() && left->is_named_bundle() && right->is_named_bundle()) ||
                left->try_value_kind() != kind || right->try_value_kind() != kind)
                return lhs.equals(rhs);
            if (kind == ValueTypeKind::Map) return semantic_map_equals(target->element_type, lhs, rhs);
            const bool list = kind == ValueTypeKind::List;
            if (!list && kind != ValueTypeKind::Tuple && kind != ValueTypeKind::Bundle) return lhs.equals(rhs);
            const auto a = lhs.as_indexed_view();
            const auto b = rhs.as_indexed_view();
            if (a.size() != b.size() || (!list && a.size() != target->field_count)) return false;
            for (std::size_t i = 0; i < a.size(); ++i)
            {
                const auto *child = list ? target->element_type : target->fields[i].type;
                if (!mapped_value_equals(child, a.at(i), b.at(i))) return false;
            }
            return true;
        }
    }  // namespace realized_detail

    namespace
    {
        [[nodiscard]] bool semantic_map_equals(const ValueTypeMetaData *element, const ValueView &lhs, const ValueView &rhs)
        {
            const auto a = lhs.as_map();
            const auto b = rhs.as_map();
            if (a.size() != b.size()) { return false; }
            if (a.size() == 0) { return true; }
            const auto left = first_indexed_element_binding(lhs);
            const auto right = first_indexed_element_binding(rhs);
            if (left != right)
            {
                return equal_across_key_layouts(a, b, left, right, [element](const auto &x, const auto &y) {
                    return x.first.equals(y.first) && realized_detail::mapped_value_equals(element, x.second, y.second);
                });
            }

            for (const auto entry : a)
            {
                const auto &key   = entry.first;
                const auto &value = entry.second;
                if (!b.contains(key)) { return false; }
                if (!realized_detail::mapped_value_equals(element, value, b.at(key))) { return false; }
            }
            return true;
        }

        // Optional[T] (RFC 0050), across two realizations of one schema:
        // nothing equals nothing and orders before a held payload, and two
        // held payloads compare as the payloads do.
        [[nodiscard]] bool semantic_optional_equals(const ValueView &lhs, const ValueView &rhs)
        {
            const auto a = lhs.as_optional();
            const auto b = rhs.as_optional();
            if (!a.has_value() || !b.has_value()) { return a.has_value() == b.has_value(); }
            return a.value().equals(b.value());
        }

        [[nodiscard]] std::partial_ordering semantic_optional_compare(const ValueView &lhs, const ValueView &rhs)
        {
            const auto a = lhs.as_optional();
            const auto b = rhs.as_optional();
            if (!a.has_value() || !b.has_value())
            {
                if (a.has_value() == b.has_value()) { return std::partial_ordering::equivalent; }
                return a.has_value() ? std::partial_ordering::greater : std::partial_ordering::less;
            }
            return a.value().compare(b.value());
        }

        [[nodiscard]] bool semantic_equals(const ValueView &lhs, const ValueView &rhs)
        {
            const auto *schema = structural_schema(lhs.schema());
            if (schema == nullptr) { return false; }

            if (schema->value_kind() == ValueTypeKind::Optional) { return semantic_optional_equals(lhs, rhs); }
            if (ordered_indexed_kind(schema->value_kind())) { return semantic_indexed_equals(lhs, rhs); }
            if (schema->value_kind() == ValueTypeKind::Set) { return semantic_set_equals(lhs, rhs); }
            if (schema->value_kind() == ValueTypeKind::Map) { return semantic_map_equals(schema->element_type, lhs, rhs); }
            return false;
        }

        [[nodiscard]] std::partial_ordering semantic_compare(const ValueView &lhs, const ValueView &rhs)
        {
            const auto *schema = structural_schema(lhs.schema());
            if (schema == nullptr) { return std::partial_ordering::unordered; }

            if (schema->value_kind() == ValueTypeKind::Optional) { return semantic_optional_compare(lhs, rhs); }

            if (ordered_indexed_kind(schema->value_kind())) { return semantic_indexed_compare(lhs, rhs); }

            if (schema->value_kind() == ValueTypeKind::Set) { return semantic_set_compare(lhs, rhs); }

            if (schema->value_kind() == ValueTypeKind::Map)
            {
                return semantic_equals(lhs, rhs) ? std::partial_ordering::equivalent
                                                 : std::partial_ordering::unordered;
            }

            return std::partial_ordering::unordered;
        }

        // Two values that keep the Python object of one Bundle schema. Each
        // layout has its own operations, but all of them ask the objects, and
        // so do two values in two layouts: the fields say another thing where
        // the class has an ``__eq__`` of its own or a ``compare=False`` field.
        [[nodiscard]] bool same_python_owned_bundle(ValueTypeRef lhs, ValueTypeRef rhs) noexcept
        {
            if (lhs.schema() != rhs.schema()) { return false; }
            const auto *provider = ValuePlanFactory::python_storage_provider();
            return provider != nullptr && provider->python_bundle_storage != nullptr &&
                   provider->python_bundle_storage(lhs) && provider->python_bundle_storage(rhs);
        }
    }  // namespace

    namespace container_ops_detail
    {
        // A compact member can carry a layout different from its enclosing
        // field's plan. Reconstruct the views from the actual storage.
        bool equal_set_storage(const SetStorage &a, const SetStorage &b)
        {
            return semantic_set_equals(ValueView{compact_set_type(a.element_binding()), &a},
                                       ValueView{compact_set_type(b.element_binding()), &b});
        }

        bool equal_map_storage(const MapStorage &a, const MapStorage &b)
        {
            const ValueView lhs{compact_map_type(a.key_binding(), a.value_binding()), &a};
            const ValueView rhs{compact_map_type(b.key_binding(), b.value_binding()), &b};
            return a.value_binding().schema() == b.value_binding().schema() &&
                   semantic_map_equals(a.value_binding().schema(), lhs, rhs);
        }

        bool equal_map_key_storage(const MapStorage &a, const MapStorage &b)
        {
            return semantic_set_equals(ValueView{compact_map_key_set_type(a.key_binding(), a.value_binding()), &a},
                                       ValueView{compact_map_key_set_type(b.key_binding(), b.value_binding()), &b});
        }
    }  // namespace container_ops_detail

    std::size_t realized_detail::mapped_value_hash(ValueTypeRef target, const ValueView &value)
    {
        using container_ops_detail::combine_hash;
        constexpr std::size_t missing = 0x9e3779b97f4a7c15ULL;
        if (!value.has_value()) return missing;
        const auto *schema = target.schema();
        if (schema == value.schema()) return value.hash();
        if (empty_handle(value)) return schema->is_indirect() ? unset_mapped_value(target).hash() : missing;
        if (schema->is_indirect() || value.schema()->is_indirect() ||
            schema->try_value_kind() != value.schema()->try_value_kind() ||
            (schema->is_named_bundle() && value.schema()->is_named_bundle())) return value.hash();

        // Match the compact owner's hash without allocating a detached copy.
        std::size_t seed = 0;
        if (schema->value_kind() == ValueTypeKind::Map)
        {
            const auto child = compact_map_bindings(target).second;
            for (const auto &[key, item] : value.as_map())
                seed ^= combine_hash(key.hash(), mapped_value_hash(child, item));
            return seed;
        }
        if (schema->value_kind() == ValueTypeKind::List && !target.checked_plan().is_array())
        {
            const auto child = compact_element_binding(target);
            const auto items = value.as_list();
            for (std::size_t i = 0; i < items.size(); ++i)
                seed = combine_hash(seed, mapped_value_hash(child, items.at(i)));
            return seed;
        }
        if (schema->value_kind() == ValueTypeKind::Tuple || schema->value_kind() == ValueTypeKind::Bundle ||
            schema->value_kind() == ValueTypeKind::List)
        {
            const auto items = value.as_indexed_view();
            const auto *ops = checked_value_ops<IndexedValueOps>(target, "mapped value hash");
            for (std::size_t i = 0; i < items.size(); ++i)
                seed = combine_hash(seed, mapped_value_hash(ops->element_binding(ops->context, nullptr, i), items.at(i)));
            return seed;
        }
        return value.hash();
    }

    Value ValueView::clone() const
    {
        if (!binding()) { throw std::logic_error("ValueView::clone requires a bound view"); }
        return Value{*this};
    }

    void ValueView::copy_from(const ValueView &other)
    {
        if (!has_value() || !other.has_value())
        {
            throw std::runtime_error("ValueView::copy_from requires non-empty views");
        }
        if (!mutable_payload()) { throw std::logic_error("ValueView::copy_from requires a mutable destination"); }
        if (data() == other.data()) { return; }
        if (schema() != other.schema())
        {
            throw std::invalid_argument(fmt::format("ValueView::copy_from requires matching schemas: {} != {}",
                                                    schema_name(schema()),
                                                    schema_name(other.schema())));
        }
        const auto bound       = binding();
        const auto other_bound = other.binding();
        if (!bound || !other_bound)
        {
            throw std::invalid_argument("ValueView::copy_from requires matching storage plans");
        }

        const auto &other_ops = other_bound.ops_ref();
        const auto copy_type = other_ops.owning_type(other_bound);
        if (bound.plan() != copy_type.plan())
        {
            throw std::invalid_argument("ValueView::copy_from requires matching storage plans");
        }

        other_ops.copy_assign_view(bound, mutable_data(), other.data());
    }

    bool ValueView::try_copy_from(const ValueView &other)
    {
        if (!has_value() || !other.has_value()) { return false; }
        if (!mutable_payload()) { return false; }
        if (data() == other.data()) { return true; }
        if (schema() != other.schema()) { return false; }
        const auto bound       = binding();
        const auto other_bound = other.binding();
        if (!bound || !other_bound)
        {
            return false;
        }

        const auto &other_ops = other_bound.ops_ref();
        const auto copy_type = other_ops.owning_type(other_bound);
        if (bound.plan() != copy_type.plan()) { return false; }
        other_ops.copy_assign_view(bound, mutable_data(), other.data());
        return true;
    }

    bool ValueView::equals(const ValueView &other) const
    {
        const auto bound       = binding();
        const auto other_bound = other.binding();
        if (!bound || !other_bound)
        {
            return !bound && !other_bound && data() == other.data();
        }
        if (data() == nullptr || other.data() == nullptr)
        {
            if (data() != other.data()) { return false; }
            return bound == other_bound || value_schema_equivalent(schema(), other.schema());
        }

        // Capability restrictions and private format labels do not change the
        // payload representation. The same schema/plan/ops can compare directly
        // even when the immutable binding records carry different promises.
        if (bound == other_bound ||
            (bound.schema() == other_bound.schema() && bound.plan() == other_bound.plan() && bound.ops() == other_bound.ops())) {
            return bound.ops_ref().equals(data(), other.data());
        }
        // Before the concrete values: each of the two can be of a subclass, and
        // Python's ``==`` decides on those as well.
        if (same_python_owned_bundle(bound, other_bound)) { return bound.ops_ref().equals(data(), other.data()); }

        auto lhs_concrete = concrete();
        auto rhs_concrete = other.concrete();
        if (lhs_concrete.binding() != bound || rhs_concrete.binding() != other_bound)
        {
            return lhs_concrete.equals(rhs_concrete);
        }
        if (!value_schema_equivalent(schema(), other.schema())) { return false; }
        return semantic_equals(*this, other);
    }

    std::partial_ordering ValueView::compare(const ValueView &other) const noexcept
    {
        const auto bound       = binding();
        const auto other_bound = other.binding();
        if (const auto order = value_ops_detail::null_order(bound, other_bound)) { return *order; }
        if (data() == nullptr || other.data() == nullptr)
        {
            if (data() != other.data()) { return data() == nullptr ? std::partial_ordering::less
                                                                  : std::partial_ordering::greater; }
            if (bound == other_bound || value_schema_equivalent(schema(), other.schema()))
            {
                return std::partial_ordering::equivalent;
            }
            return std::partial_ordering::unordered;
        }

        return fallback_on_exception(std::partial_ordering::unordered, [&]() {
            if (bound == other_bound || (bound.schema() == other_bound.schema() && bound.plan() == other_bound.plan() &&
                                         bound.ops() == other_bound.ops())) {
                return bound.ops_ref().compare(data(), other.data());
            }
            if (same_python_owned_bundle(bound, other_bound))
            {
                return bound.ops_ref().compare(data(), other.data());
            }
            // As in ``equals``: values of two classes have no order, in one
            // layout or in two.
            const auto lhs_concrete = concrete();
            const auto rhs_concrete = other.concrete();
            if (lhs_concrete.binding() != bound || rhs_concrete.binding() != other_bound)
            {
                return lhs_concrete.compare(rhs_concrete);
            }
            if (!value_schema_equivalent(schema(), other.schema())) { return std::partial_ordering::unordered; }
            return semantic_compare(*this, other);
        });
    }


    // -- AnyView / MutableAnyView ----------------------------------------------
    // Defined here (not inline) because they reach into the embedded owning
    // ``Value`` that backs an ``Any`` value, and ``Value`` is complete here.

    bool AnyView::has_value() const noexcept
    {
        return static_cast<const Value *>(data())->has_value();
    }

    ValueView AnyView::get() const
    {
        if (writable_payload())
        {
            // The Any box is in writable storage, so the value it contains is too:
            // hand back a writable view. The contained value's own ops still gate
            // ``begin_mutation`` (an immutable value stays immutable; a mutable one
            // — e.g. a mutable List/Map — can be mutated in place).
            return const_cast<Value *>(static_cast<const Value *>(data()))->view();
        }
        return static_cast<const Value *>(data())->view();
    }

    const ValueTypeMetaData *AnyView::value_schema() const noexcept
    {
        return static_cast<const Value *>(data())->schema();
    }

    MutableAnyView AnyView::begin_mutation() const
    {
        return MutableAnyView{ValueView::begin_mutation()};
    }

    void MutableAnyView::set(const ValueView &value) const
    {
        *static_cast<Value *>(mutable_data()) = Value{value};
    }

    void MutableAnyView::set(const Value &value) const
    {
        *static_cast<Value *>(mutable_data()) = value;
    }

    void MutableAnyView::set(Value &&value) const
    {
        *static_cast<Value *>(mutable_data()) = std::move(value);
    }

    void MutableAnyView::clear() const
    {
        static_cast<Value *>(mutable_data())->reset();
    }
}  // namespace hgraph
