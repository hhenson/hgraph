#include "detail/current_delta_projection.h"
#include "detail/realized_value_seams.h"

#include <hgraph/types/metadata/ts_value_type_meta_data.h>
#include <hgraph/types/time_series/ts_data.h>
#include <hgraph/types/time_series/ts_delta.h>
#include <hgraph/types/value/bundle_builder.h>
#include <hgraph/types/value/compact_container_ops.h>
#include <hgraph/types/value/value_builder.h>
#include <hgraph/util/scope.h>

#include <utility>

namespace hgraph::ts_data_detail
{
    ValueTypeRef CurrentDeltaProjection::mapped_type() const
    {
        return compact_map_bindings(map_owner).second;
    }

    struct CurrentDeltaOps
    {
        using Projection = CurrentDeltaProjection;
        enum class Surface { Bundle, Map, Keys, Removed };

        static const Projection &self(const void *c) { return *static_cast<const Projection *>(c); }

        static ValueView bundle_field(const void *c, const void *m, std::size_t i)
        {
            return indexed_child(c, m, i).current_delta_value();
        }

        static ValueView set_field(const void *c, const void *m, std::size_t i)
        {
            const auto &p = self(c);
            if (i == 0)
            {
                const auto &ops = p.producer_type.ops_ref();
                if (!m) return {ops.layout_impl(ops.context)->value_binding, nullptr};
                return TSDataView{p.producer_type, m}.value();
            }
            return {p.removed_binding, m};
        }

        static ValueView map_field(const void *c, const void *m, std::size_t i)
        {
            const auto &p = self(c);
            if (i == 0) return {p.removed_binding, m};
            if (i == 1) return {p.map_binding, m};
            return {p.key_type, m && p.list_size ? p.list_size(m) : nullptr};
        }

        static std::size_t field_count(const void *c, const void *) noexcept
        {
            return self(c).owner.schema()->field_count;
        }

        static Range<ValueView> fields(const void *c, const void *m)
        {
            return self(c).bundle_ops.make_range(c, m);
        }

        // Lists use their stored ordinal keys and dictionaries use their
        // original slots. Never retain an iterator into a temporary TS view.
        template <bool List> static std::size_t limit(const void *c, const void *m)
        {
            const TSDataView data{self(c).producer_type, m};
            if constexpr (List) return data.as_list().size();
            else return data.as_dict().slot_capacity();
        }

        static TSDataView indexed_child(const void *c, const void *m, std::size_t i)
        {
            // Borrow directly. Mutable child access would re-stamp its parent.
            const auto &ops = self(c).producer_type.ops_ref();
            return TSDataView{ops.indexed_child_binding_impl(ops.context, m, i),
                              m ? ops.indexed_child_memory_impl(ops.context, m, i) : nullptr};
        }

        template <bool List> static TSDataView child(const void *c, const void *m, std::size_t i)
        {
            if constexpr (List) return indexed_child(c, m, i);
            else
            {
                const TSDataView data{self(c).producer_type, m};
                const auto items = data.as_dict().valid_items();
                return items.projector(items.context, items.memory, i).second;
            }
        }

        template <bool List> static bool present(const void *c, const void *m, std::size_t i)
        {
            if constexpr (!List)
            {
                const TSDataView data{self(c).producer_type, m};
                const auto items = data.as_dict().valid_items();
                if (i >= items.limit || (items.predicate && !items.predicate(items.context, items.memory, i)))
                    return false;
            }
            const auto item = child<List>(c, m, i);
            return item.valid() && item.has_current_value();
        }

        template <bool List> static ValueView key(const void *c, const void *m, std::size_t i)
        {
            const auto &p = self(c);
            if constexpr (List) return {p.key_type, &p.index_key(p.producer_type.ops_ref().context, m, i)};
            else
            {
                const TSDataView data{p.producer_type, m};
                return data.as_dict().key_at_slot(i);
            }
        }

        template <bool List> static ValueView value(const void *c, const void *m, std::size_t i)
        {
            auto live = child<List>(c, m, i).current_delta_value();
            if constexpr (!List)
            {
                // Match dictionary capture when the physical child has an
                // unset handle and the requested map uses a different layout.
                const auto &unset = self(c).unset_value;
                if (live.has_value() && live.schema() != unset.schema() && live.schema()->is_indirect())
                {
                    const auto concrete = live.concrete();
                    if (!concrete.has_value() || concrete.schema()->is_indirect()) return {unset.binding(), unset.data()};
                }
            }
            return live;
        }

        template <bool List> static std::size_t find(const void *c, const void *m, const void *raw)
        {
            std::size_t i;
            if constexpr (List)
            {
                const auto index = *static_cast<const std::int64_t *>(raw);
                if (!std::in_range<std::size_t>(index)) return TS_DATA_NO_CHILD_ID;
                i = static_cast<std::size_t>(index);
                if (i >= limit<List>(c, m)) return TS_DATA_NO_CHILD_ID;
            }
            else
            {
                const auto &p = self(c);
                const TSDataView data{p.producer_type, m};
                i = data.as_dict().find_slot(ValueView{p.live_key_type, raw});
                if (i == TS_DATA_NO_CHILD_ID) return i;
            }
            return present<List>(c, m, i) ? i : TS_DATA_NO_CHILD_ID;
        }

        static Range<ValueView> keys(const void *c, const void *m)
        {
            return self(c).map_ops.make_keys_range(c, m);
        }

        static std::size_t slot(const void *c, const void *m, std::size_t ordinal)
        {
            auto range = keys(c, m);
            for (auto it = range.begin(); it != range.end(); ++it)
                if (ordinal-- == 0) return it.index;
            throw std::out_of_range("current delta ordinal out of range");
        }

        template <Surface S> static bool equals(const void *c, const void *a, const void *b)
        {
            // Even a value compared to itself may contain a non-reflexive leaf.
            if (!a || !b) return a == b;
            if constexpr (S == Surface::Bundle)
            {
                auto right = fields(c, b).begin();
                for (const auto &field : fields(c, a))
                {
                    if (!field.equals(*right)) return false;
                    ++right;
                }
            }
            else if constexpr (S != Surface::Removed)
            {
                const auto &p = self(c);
                if (p.map_ops.size(c, a) != p.map_ops.size(c, b)) return false;
                if constexpr (S == Surface::Keys)
                {
                    for (const auto &k : keys(c, a))
                        if (!p.map_ops.contains(c, b, k.data())) return false;
                }
                else
                {
                    const auto *target = p.mapped_type().schema();
                    const auto right = ValueView{p.map_binding, b}.as_map();
                    for (const auto &[k, v] : p.map_ops.make_kv_range(c, a))
                        if (!right.contains(k) || !realized_detail::mapped_value_equals(target, v, right.at(k))) return false;
                }
            }
            return true;
        }

        template <Surface S> static std::partial_ordering compare(const void *c, const void *a, const void *b)
        {
            if (const auto order = value_ops_detail::null_order(a, b)) return *order;
            if constexpr (S == Surface::Bundle)
            {
                auto right = fields(c, b).begin();
                for (const auto &field : fields(c, a))
                {
                    if (const auto order = field.compare(*right); order != 0) return order;
                    ++right;
                }
                return std::partial_ordering::equivalent;
            }
            else
            {
                if constexpr (S == Surface::Keys)
                {
                    const auto &ops = self(c).keys_ops;
                    if (const auto order = ops.size(c, a) <=> ops.size(c, b); order != 0) return order;
                }
                return equals<S>(c, a, b) ? std::partial_ordering::equivalent : std::partial_ordering::unordered;
            }
        }

        template <Surface S> static std::size_t hash(const void *c, const void *m)
        {
            using container_ops_detail::combine_hash;
            std::size_t seed = 0;
            if constexpr (S == Surface::Bundle)
            {
                for (const auto &field : fields(c, m))
                    seed = combine_hash(seed, field.has_value() ? field.hash() : 0x9e3779b97f4a7c15ULL);
            }
            else if constexpr (S == Surface::Map)
            {
                const auto target = self(c).mapped_type();
                for (const auto &[k, v] : self(c).map_ops.make_kv_range(c, m))
                    seed ^= combine_hash(k.hash(), realized_detail::mapped_value_hash(target, v));
            }
            else if constexpr (S == Surface::Keys)
            {
                for (const auto &k : keys(c, m)) seed ^= k.hash();
            }
            return seed;
        }

        template <Surface S> static Value own(const void *c, const void *m)
        {
            const auto &p = self(c);
            if constexpr (S == Surface::Keys || S == Surface::Removed)
            {
                SetBuilder out{p.key_type};
                if constexpr (S == Surface::Keys)
                    for (const auto &k : keys(c, m)) static_cast<void>(out.insert(k));
                auto storage = out.build_storage();
                return Value{p.keys_owner, &storage, Value::AdoptStorage{}};
            }
            else
            {
                const TSDataView data{p.producer_type, m};
                auto captured = detail::capture_current_delta(data, data.last_modified_time());
                if constexpr (S == Surface::Map) return Value{captured.view().as_bundle().at(1)};
                else return captured;
            }
        }

        template <Surface S> static ValueTypeRef owner(const Projection &p)
        {
            if constexpr (S == Surface::Bundle) return p.owner;
            else if constexpr (S == Surface::Map) return p.map_owner;
            else return p.keys_owner;
        }

        template <Surface S> static void configure(ValueOps &ops, Projection &p)
        {
            ops.context = &p;
            ops.owning_type_impl = [](const void *c, ValueTypeRef) { return owner<S>(self(c)); };
            ops.hash_impl = owner<S>(p).schema()->is_hashable() ? &hash<S> : nullptr;
            ops.equals_impl = &equals<S>;
            ops.compare_impl = [](const void *c, const void *a, const void *b) noexcept {
                return fallback_on_exception(std::partial_ordering::unordered, [&] {
                    return compare<S>(c, a, b);
                });
            };
            ops.to_string_impl = [](const void *c, const void *m) {
                return m ? own<S>(c, m).to_string() : std::string{};
            };
            ops.to_python_impl = [](const void *c, const void *m) {
                if (!m) return PyNewRef{};
                const auto v = own<S>(c, m);
                const auto &table = v.binding().ops_ref();
                return table.to_python_impl(table.context, v.view().data());
            };
            ops.copy_construct_view_impl = [](const void *c, const ValueTypeRef &dest, void *dst, const void *m) {
                auto v = own<S>(c, m);
                dest.default_construct_at(dst);
                auto cleanup = make_scope_exit([&]() noexcept { dest.destroy_at(dst); });
                dest.ops_ref().move_assign_from(dest, dst, v.binding(), const_cast<void *>(v.view().data()));
                cleanup.release();
            };
            ops.copy_assign_view_impl = [](const void *c, const ValueTypeRef &dest, void *dst, const void *m) {
                auto v = own<S>(c, m);
                dest.ops_ref().move_assign_from(dest, dst, v.binding(), const_cast<void *>(v.view().data()));
            };
        }

        template <auto Field> static void bind(Projection &p, TSRoleTypeRef producer)
        {
            p.producer_type = producer;
            const auto &ops = producer.ops_ref();
            p.owner = ops.layout_impl(ops.context)->canonical_delta_binding;
            auto &bundle = p.bundle_ops;
            bundle.kind = ValueOpsKind::Indexed;
            configure<Surface::Bundle>(bundle, p);
            bundle.size = &field_count;
            bundle.element_at = [](const void *c, const void *m, std::size_t i) { return Field(c, m, i).data(); };
            bundle.element_binding = [](const void *c, const void *m, std::size_t i) noexcept {
                return fallback_on_exception(ValueTypeRef{}, [&] { return Field(c, m, i).binding(); });
            };
            bundle.make_range = [](const void *c, const void *m) {
                return Range<ValueView>{c, m, field_count(c, m), nullptr, Field};
            };
            p.binding = intern_value_type(*p.owner.schema(), producer.checked_plan(), bundle);
        }

        static void bind_removed(Projection &p)
        {
            p.key_type = compact_element_binding(p.keys_owner);
            auto &set = p.removed_ops;
            set.kind = ValueOpsKind::Set;
            configure<Surface::Removed>(set, p);
            set.size = [](const void *, const void *) noexcept { return std::size_t{0}; };
            set.element_binding = [](const void *c, const void *, std::size_t) noexcept { return self(c).key_type; };
            set.element_at = [](const void *, const void *, std::size_t) -> const void * {
                throw std::out_of_range("current delta has no removals");
            };
            set.contains = [](const void *, const void *, const void *) { return false; };
            set.make_range = [](const void *, const void *) { return Range<ValueView>{}; };
            p.removed_binding = intern_value_type(*p.keys_owner.schema(), p.producer_type.checked_plan(), set);
        }

        template <bool List> static void bind_map(Projection &p, TSRoleTypeRef producer)
        {
            bind<&map_field>(p, producer);
            const BundleBuilder bundle{p.owner};
            p.keys_owner = bundle.field_binding(0);
            p.map_owner = bundle.field_binding(1);
            bind_removed(p);
            // Stored dictionary keys may have a graph-local representation.
            // Only detached keys and the empty removals use the owning layout.
            if constexpr (List) p.live_key_type = p.key_type;
            else
            {
                const auto &ops = producer.ops_ref();
                p.live_key_type = static_cast<const TSDDataLayout *>(ops.layout_impl(ops.context))->key_binding;
                p.unset_value = realized_detail::unset_mapped_value(p.mapped_type());
            }
            auto &set = p.keys_ops;
            set.kind = ValueOpsKind::Set;
            configure<Surface::Keys>(set, p);
            set.size = [](const void *c, const void *m) noexcept {
                const auto range = keys(c, m);
                return static_cast<std::size_t>(std::distance(range.begin(), range.end()));
            };
            set.element_binding = [](const void *c, const void *, std::size_t) noexcept { return self(c).live_key_type; };
            set.element_at = [](const void *c, const void *m, std::size_t n) {
                return key<List>(c, m, slot(c, m, n)).data();
            };
            set.contains = [](const void *c, const void *m, const void *k) {
                return find<List>(c, m, k) != TS_DATA_NO_CHILD_ID;
            };
            set.make_range = [](const void *c, const void *m) {
                return Range<ValueView>{c, m, limit<List>(c, m), &present<List>, &key<List>};
            };
            p.keys_binding = intern_value_type(*p.keys_owner.schema(), producer.checked_plan(), set);

            auto &map = p.map_ops;
            map.kind = ValueOpsKind::Map;
            configure<Surface::Map>(map, p);
            map.size = set.size;
            map.element_at = set.element_at;
            map.element_binding = set.element_binding;
            map.make_range = map.make_keys_range = set.make_range;
            map.contains = set.contains;
            map.value_view_at = [](const void *c, const void *m, const void *k) {
                const auto i = find<List>(c, m, k);
                return i == TS_DATA_NO_CHILD_ID ? ValueView{} : value<List>(c, m, i);
            };
            map.value_view_at_index = [](const void *c, const void *m, std::size_t n) {
                return value<List>(c, m, slot(c, m, n));
            };
            map.make_values_range = [](const void *c, const void *m) {
                return Range<ValueView>{c, m, limit<List>(c, m), &present<List>, &value<List>};
            };
            map.make_kv_range = [](const void *c, const void *m) {
                return KeyValueRange<ValueView, ValueView>{c, m, limit<List>(c, m), &present<List>,
                    [](const void *ctx, const void *mem, std::size_t i) {
                        return std::pair{key<List>(ctx, mem, i), value<List>(ctx, mem, i)};
                    }};
            };
            map.key_set = [](const void *c, ValueTypeRef, const void *m) {
                return SetView{ValueView{self(c).keys_binding, m}};
            };
            p.map_binding = intern_value_type(*p.map_owner.schema(), producer.checked_plan(), map);
        }
    };

    void CurrentDeltaProjection::bind_bundle(TSRoleTypeRef producer)
    {
        CurrentDeltaOps::bind<&CurrentDeltaOps::bundle_field>(*this, producer);
    }

    void CurrentDeltaProjection::bind_set(TSRoleTypeRef producer)
    {
        CurrentDeltaOps::bind<&CurrentDeltaOps::set_field>(*this, producer);
        keys_owner = BundleBuilder{owner}.field_binding(1);
        CurrentDeltaOps::bind_removed(*this);
    }

    void CurrentDeltaProjection::bind_dict(TSRoleTypeRef producer)
    {
        CurrentDeltaOps::bind_map<false>(*this, producer);
    }

    void CurrentDeltaProjection::bind_list(TSRoleTypeRef producer, IndexKey key, ListSize size)
    {
        index_key = key;
        list_size = size;
        CurrentDeltaOps::bind_map<true>(*this, producer);
    }
}
