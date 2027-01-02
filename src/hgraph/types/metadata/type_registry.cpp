#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/python_ops.h>

#include <hgraph/lib/std/standard_types.h>
#include <hgraph/types/temporal.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/time_series_reference.h>
#include <hgraph/types/value_callable.h>
#include <hgraph/types/type_carrier.h>

#include <cstdint>
#include <ostream>
#include <mutex>
#include <algorithm>
#include <ranges>
#include <stdexcept>
#include <limits>
#include <functional>
#include <unordered_map>
#include <unordered_set>
#include <utility>

namespace hgraph
{
#define HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(Type)                                                 \
    template HGRAPH_EXPORT const MemoryUtils::StoragePlan &MemoryUtils::plan_for<Type>() noexcept; \
    template HGRAPH_EXPORT const ValueOps &ops_for<Type>() noexcept

    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(Bool);
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(Int);
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(Float);
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(Date);
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(DateTime);
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(TimeDelta);
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(Time);
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(Str);
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(Bytes);
#ifndef HGRAPH_NO_ARROW
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(Frame);
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(Series);
#endif
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(std::int8_t);
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(std::int16_t);
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(std::int32_t);
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(std::uint8_t);
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(std::uint16_t);
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(std::uint32_t);
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(std::uint64_t);
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(float);
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(TimeSeriesReference);
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(ValueCallable);
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(WiredFn);
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(TypeCarrier);

    // The carrier's rendering belongs with its scalar binding: ops_for<TypeCarrier>
    // (this library) reaches it through to_string, so it cannot live in the
    // wiring library above. A type's text is its name (RFC 0042).
    std::ostream &operator<<(std::ostream &out, const TypeCarrier &carrier)
    {
        switch (carrier.kind())
        {
            case ResolutionKind::TimeSeries:
                return out << (carrier.ts() != nullptr ? carrier.ts()->name() : std::string_view{"<null>"});
            case ResolutionKind::Scalar:
                return out << (carrier.scalar() != nullptr ? carrier.scalar()->name() : std::string_view{"<null>"});
            default:
                // The unbounded sentinel is written as Python writes it, Size[-1].
                if (*carrier.size() == unbounded_tsl_size) { return out << "Size[-1]"; }
                return out << "Size[" << *carrier.size() << ']';
        }
    }

    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(Period);
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(Tenor);
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(CivilDateTime);
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(ZoneId);
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(ZonedDateTime);
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(ZonedTime);
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(InstantRange);
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(CivilDateRange);
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(InstantRangeSet);
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(CivilDateRangeSet);
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(MonthEndPolicy);
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(AmbiguousTimePolicy);
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(NonexistentTimePolicy);
    HGRAPH_DEFINE_STANDARD_SCALAR_BINDING(Boundary);

#undef HGRAPH_DEFINE_STANDARD_SCALAR_BINDING

    std::string qualified_bundle_name(std::string_view bundle_namespace, std::string_view local_name)
    {
        if (local_name.empty()) { throw std::invalid_argument("bundle local name must not be empty"); }
        if (bundle_namespace.empty()) { return std::string{local_name}; }
        return std::string{bundle_namespace} + "::" + std::string{local_name};
    }

    namespace
    {
        constexpr ValueTypeFlags kCompositeSeedFlags = ValueTypeFlags::TriviallyConstructible |
                                                       ValueTypeFlags::TriviallyDestructible |
                                                       ValueTypeFlags::TriviallyCopyable | ValueTypeFlags::Hashable |
                                                       ValueTypeFlags::Equatable | ValueTypeFlags::Comparable |
                                                       ValueTypeFlags::BufferCompatible;

        [[nodiscard]] ValueTypeFlags intersect_with(ValueTypeFlags flags, const ValueTypeMetaData *meta) noexcept
        {
            if (!meta)
            {
                return flags;
            }

            if (!meta->is_trivially_constructible())
            {
                flags = flags & ~ValueTypeFlags::TriviallyConstructible;
            }
            if (!meta->is_trivially_destructible())
            {
                flags = flags & ~ValueTypeFlags::TriviallyDestructible;
            }
            if (!meta->is_trivially_copyable())
            {
                flags = flags & ~ValueTypeFlags::TriviallyCopyable;
            }
            if (!meta->is_hashable())
            {
                flags = flags & ~ValueTypeFlags::Hashable;
            }
            if (!meta->is_equatable())
            {
                flags = flags & ~ValueTypeFlags::Equatable;
            }
            if (!meta->is_comparable())
            {
                flags = flags & ~ValueTypeFlags::Comparable;
            }
            if (!meta->is_buffer_compatible())
            {
                flags = flags & ~ValueTypeFlags::BufferCompatible;
            }

            return flags;
        }

        [[nodiscard]] ValueTypeFlags compute_composite_flags(const std::vector<const ValueTypeMetaData *> &element_types)
        {
            ValueTypeFlags flags = kCompositeSeedFlags;
            for (const ValueTypeMetaData *meta : element_types)
            {
                flags = intersect_with(flags, meta);
            }
            return flags;
        }

        [[nodiscard]] ValueTypeFlags
        compute_bundle_flags(const std::vector<std::pair<std::string, const ValueTypeMetaData *>> &fields)
        {
            ValueTypeFlags flags = kCompositeSeedFlags;
            for (const auto &[_, type] : fields)
            {
                flags = intersect_with(flags, type);
            }
            return flags;
        }

        [[nodiscard]] ValueTypeFlags list_flags(const ValueTypeMetaData *element_type,
                                                size_t fixed_size,
                                                bool variadic_tuple,
                                                bool fixed_extent) noexcept
        {
            ValueTypeFlags flags = variadic_tuple ? ValueTypeFlags::VariadicTuple : ValueTypeFlags::None;
            if (fixed_extent && fixed_size == 0) { flags |= ValueTypeFlags::FixedEmpty; }
            if (!element_type)
            {
                return flags;
            }

            if (fixed_extent)
            {
                if (element_type->is_trivially_constructible())
                {
                    flags |= ValueTypeFlags::TriviallyConstructible;
                }
                if (element_type->is_trivially_destructible())
                {
                    flags |= ValueTypeFlags::TriviallyDestructible;
                }
                if (element_type->is_trivially_copyable())
                {
                    flags |= ValueTypeFlags::TriviallyCopyable;
                }
                if (element_type->is_buffer_compatible())
                {
                    flags |= ValueTypeFlags::BufferCompatible;
                }
            }
            if (element_type->is_hashable())
            {
                flags |= ValueTypeFlags::Hashable;
            }
            if (element_type->is_equatable())
            {
                flags |= ValueTypeFlags::Equatable;
            }
            if (element_type->is_comparable())
            {
                flags |= ValueTypeFlags::Comparable;
            }

            return flags;
        }

        [[nodiscard]] ValueTypeFlags set_flags(const ValueTypeMetaData *element_type) noexcept
        {
            if (!element_type)
            {
                return ValueTypeFlags::None;
            }

            ValueTypeFlags flags = ValueTypeFlags::None;
            if (element_type->is_hashable() && element_type->is_equatable())
            {
                flags |= ValueTypeFlags::Hashable | ValueTypeFlags::Equatable;
            }
            return flags;
        }

        [[nodiscard]] ValueTypeFlags map_flags(const ValueTypeMetaData *key_type, const ValueTypeMetaData *value_type) noexcept
        {
            ValueTypeFlags flags = ValueTypeFlags::None;
            if (key_type && value_type && key_type->is_hashable() && key_type->is_equatable())
            {
                flags |= ValueTypeFlags::Equatable;
                if (value_type->is_hashable() && value_type->is_equatable())
                {
                    flags |= ValueTypeFlags::Hashable;
                }
            }
            return flags;
        }

        [[nodiscard]] ValueTypeFlags ordered_container_flags(const ValueTypeMetaData *element_type) noexcept
        {
            if (!element_type)
            {
                return ValueTypeFlags::None;
            }

            ValueTypeFlags flags = ValueTypeFlags::None;
            if (element_type->is_hashable())
            {
                flags |= ValueTypeFlags::Hashable;
            }
            if (element_type->is_equatable())
            {
                flags |= ValueTypeFlags::Equatable;
            }
            if (element_type->is_comparable())
            {
                flags |= ValueTypeFlags::Comparable;
            }
            if (element_type->is_buffer_compatible())
            {
                flags |= ValueTypeFlags::BufferCompatible;
            }
            return flags;
        }

        [[nodiscard]] std::string value_label(const ValueTypeMetaData *meta)
        {
            return meta == nullptr || meta->name().empty() ? std::string{"<unresolved>"} : std::string{meta->name()};
        }

        [[nodiscard]] std::string ts_label(const TSValueTypeMetaData *meta)
        {
            return meta == nullptr || meta->name().empty() ? std::string{"<unresolved>"} : std::string{meta->name()};
        }

        [[nodiscard]] std::string ts_unary_label(std::string_view family, const TSValueTypeMetaData *element)
        {
            std::string label{family};
            label.push_back('[');
            label.append(ts_label(element));
            label.push_back(']');
            return label;
        }

        [[nodiscard]] std::string unary_label(std::string_view family, const ValueTypeMetaData *element_type)
        {
            std::string label{family};
            label.push_back('[');
            label.append(value_label(element_type));
            label.push_back(']');
            return label;
        }

        [[nodiscard]] std::string sized_label(std::string_view family,
                                              const ValueTypeMetaData *element_type,
                                              size_t size,
                                              bool show_zero = false)
        {
            std::string label{family};
            label.push_back('[');
            label.append(value_label(element_type));
            if (size != 0 || show_zero)
            {
                label.push_back(',');
                label.append(std::to_string(size));
            }
            label.push_back(']');
            return label;
        }

        [[nodiscard]] std::string map_label(std::string_view family,
                                            const ValueTypeMetaData *key_type,
                                            const ValueTypeMetaData *value_type)
        {
            std::string label{family};
            label.push_back('[');
            label.append(value_label(key_type));
            label.push_back(',');
            label.append(value_label(value_type));
            label.push_back(']');
            return label;
        }
    }  // namespace

    TypeRegistry &TypeRegistry::instance()
    {
        // Immortal (see OperatorRegistry::instance): metas must outlive every
        // consumer, including static-teardown Value destructors.
        static TypeRegistry *registry_ptr = new TypeRegistry();
        static TypeRegistry &registry     = *registry_ptr;
        static const bool    seeded       = [] {
            (void)stdlib::register_standard_types(registry);
            return true;
        }();
        static_cast<void>(seeded);
        return registry;
    }

    const ValueTypeMetaData *TypeRegistry::value_type(std::string_view name) const
    {
        const std::lock_guard lock(mutex_);
        const std::string key{name};
        if (const auto it = value_name_cache_.find(key); it != value_name_cache_.end()) { return it->second; }
        if (probing_unlocked())
        {
            if (const auto it = probe_value_names_.find(key); it != probe_value_names_.end()) { return it->second; }
        }
        return nullptr;
    }

    const TSValueTypeMetaData *TypeRegistry::time_series_type(std::string_view name) const
    {
        const std::lock_guard lock(mutex_);
        const std::string key{name};
        if (const auto it = ts_name_cache_.find(key); it != ts_name_cache_.end()) { return it->second; }
        if (probing_unlocked())
        {
            if (const auto it = probe_ts_names_.find(key); it != probe_ts_names_.end()) { return it->second; }
        }
        return nullptr;
    }

    void TypeRegistry::register_value_type_alias(std::string_view name, const ValueTypeMetaData *meta)
    {
        const std::lock_guard lock(mutex_);
        register_value_alias(name, meta);
    }

    void TypeRegistry::register_time_series_type_alias(std::string_view name, const TSValueTypeMetaData *meta)
    {
        const std::lock_guard lock(mutex_);
        register_ts_alias(name, meta);
    }

    const ValueTypeMetaData *TypeRegistry::named_bundle(std::string_view name) const
    {
        const std::lock_guard lock(mutex_);
        const ValueTypeMetaData *meta = value_type(name);
        return (meta != nullptr && meta->is_named_bundle()) ? meta : nullptr;
    }

    const ValueTypeMetaData *TypeRegistry::named_bundle(std::string_view bundle_namespace,
                                                         std::string_view local_name) const
    {
        return named_bundle(qualified_bundle_name(bundle_namespace, local_name));
    }

    namespace
    {
        // Nominal parent links are fixed when a schema is registered
        // (BundleHierarchyMetaData: only the child list grows later), and the
        // transitive ancestry is fixed with them, so the predicates below are
        // one linear scan of an immutable vector: no registry lock, no visited
        // set, no recursion. That keeps the per-tick dispatch and
        // accepts_source paths allocation-free and bounds a query by the
        // hierarchy's vertex count even through layered diamonds.
        void fix_nominal_ancestry(BundleHierarchyMetaData &hierarchy)
        {
            auto &ancestors = hierarchy.ancestors;
            ancestors.clear();
            const auto record = [&](const ValueTypeMetaData *ancestor, std::size_t distance) {
                for (auto &[known, known_distance] : ancestors)
                {
                    if (known == ancestor)
                    {
                        known_distance = std::min(known_distance, distance);
                        return;
                    }
                }
                ancestors.emplace_back(ancestor, distance);
            };
            for (const ValueTypeMetaData *parent : hierarchy.parents)
            {
                if (parent == nullptr) { continue; }
                record(parent, 1);
                if (parent->bundle_hierarchy == nullptr) { continue; }
                for (const auto &[ancestor, distance] : parent->bundle_hierarchy->ancestors)
                {
                    record(ancestor, distance + 1);
                }
            }
            std::ranges::stable_sort(ancestors, {}, [](const auto &entry) { return entry.second; });
        }

        bool nominal_is_a(const ValueTypeMetaData *candidate, const ValueTypeMetaData *base) noexcept
        {
            if (candidate == base) { return candidate != nullptr; }
            if (candidate == nullptr || base == nullptr) { return false; }
            // A named bundle and its canonical structural twin are the SAME
            // type, in both directions: the fields drive correctness and the
            // schema name is presentation. This is the same strategy the
            // un-named bundle already encodes -- the structural form is the
            // key, named variants are references to it -- reached here so that
            // frame[AB] and frame[Bundle{a:int,b:int}] agree once covariant_pair
            // has descended to their rows.
            //
            // Deliberately only a bundle against ITS OWN twin: two DIFFERENT
            // named bundles keep nominal identity, exactly as
            // value_schema_equivalent has it.
            if (candidate->is_named_bundle() && candidate->wrapped_un_named == base) { return true; }
            if (base->is_named_bundle() && base->wrapped_un_named == candidate) { return true; }
            if (candidate->bundle_hierarchy == nullptr) { return false; }
            for (const auto &[ancestor, distance] : candidate->bundle_hierarchy->ancestors)
            {
                if (ancestor == base) { return true; }
            }
            return false;
        }

        std::optional<std::size_t> nominal_distance(const ValueTypeMetaData *candidate,
                                                    const ValueTypeMetaData *base) noexcept
        {
            if (candidate == nullptr || base == nullptr) { return std::nullopt; }
            if (candidate == base) { return 0; }
            // Mirrors nominal_is_a: a named bundle and its structural twin are
            // the SAME type, so the distance is zero, not merely "related".
            // value_is_a(c, b) holds exactly when this has a value, and the two
            // must agree or overload ranking sees a match it cannot rank.
            if (candidate->is_named_bundle() && candidate->wrapped_un_named == base) { return 0; }
            if (base->is_named_bundle() && base->wrapped_un_named == candidate) { return 0; }
            if (candidate->bundle_hierarchy == nullptr) { return std::nullopt; }
            for (const auto &[ancestor, distance] : candidate->bundle_hierarchy->ancestors)
            {
                if (ancestor == base) { return distance; }
            }
            return std::nullopt;
        }

        // Descend the covariant containers both schemas share - a Frame row
        // and variadic-tuple elements - to the nominal pair underneath. One
        // descent serves acceptance (value_is_a) and ranking
        // (value_inheritance_distance), so the two can never disagree.
        bool covariant_pair(const ValueTypeMetaData *&candidate, const ValueTypeMetaData *&base) noexcept
        {
            if (candidate->has(ValueTypeFlags::Frame) && base->has(ValueTypeFlags::Frame))
            {
                if (candidate->element_type == nullptr || base->element_type == nullptr ||
                    candidate->key_type != base->key_type)
                {
                    return false;
                }
                candidate = candidate->element_type;
                base      = base->element_type;
            }
            // try_value_kind: a malformed compact kind must not throw out of a
            // noexcept walk (test_value.cpp pins that predicates reject it quietly).
            while (candidate != base && candidate->try_value_kind() == ValueTypeKind::List &&
                   base->try_value_kind() == ValueTypeKind::List &&
                   candidate->has(ValueTypeFlags::VariadicTuple) && base->has(ValueTypeFlags::VariadicTuple))
            {
                candidate = candidate->element_type;
                base      = base->element_type;
                if (candidate == nullptr || base == nullptr) { return false; }
            }
            return true;
        }
    }  // namespace

    bool TypeRegistry::value_is_a(const ValueTypeMetaData *candidate,
                                  const ValueTypeMetaData *base) const noexcept
    {
        if (candidate == base) { return candidate != nullptr; }
        if (candidate == nullptr || base == nullptr) { return false; }
        // The un-typed ``frame`` is the TOP of the frame family: declaring it
        // accepts any frame, the way ``TS[object]`` accepts any payload.
        // Deliberately one-directional -- a TYPED declaration is not satisfied
        // by a frame whose row schema is unspecified.
        if (candidate->has(ValueTypeFlags::Frame) &&
            base == frame_base_.load(std::memory_order_relaxed))
        {
            return true;
        }
        if (!covariant_pair(candidate, base)) { return false; }
        return nominal_is_a(candidate, base);
    }

    std::optional<std::size_t> TypeRegistry::value_inheritance_distance(
        const ValueTypeMetaData *candidate,
        const ValueTypeMetaData *base) const noexcept
    {
        if (candidate == nullptr || base == nullptr) { return std::nullopt; }
        if (candidate == base) { return 0; }
        // Mirrors the un-typed-frame acceptance in value_is_a. ONE step, not
        // zero: the bare frame is the top of the family, so a fallback
        // TS<Frame> overload must rank WORSE than an exact TS<FrameOf<Row>>
        // one. Lower rank wins, so an exact match keeps its 0 and the fallback
        // no longer ties it.
        if (candidate->has(ValueTypeFlags::Frame) &&
            base == frame_base_.load(std::memory_order_relaxed))
        {
            return 1;
        }
        if (!covariant_pair(candidate, base)) { return std::nullopt; }
        return nominal_distance(candidate, base);
    }

    std::vector<const ValueTypeMetaData *> TypeRegistry::bundle_descendants(
        const ValueTypeMetaData *base,
        bool include_base,
        bool include_abstract) const
    {
        const std::lock_guard lock(mutex_);
        if (base == nullptr || !base->is_named_bundle())
        {
            throw std::invalid_argument("bundle_descendants requires a named Bundle schema");
        }

        std::vector<const ValueTypeMetaData *> result;
        result.reserve(bundle_hierarchy_storage_.size());
        for (const auto &entry : bundle_hierarchy_storage_)
        {
            if (entry == nullptr) { continue; }
            const ValueTypeMetaData *candidate = named_bundle(
                entry->namespace_name != nullptr ? std::string_view{entry->namespace_name} : std::string_view{},
                entry->local_name != nullptr ? std::string_view{entry->local_name} : std::string_view{});
            if (candidate == nullptr) { continue; }
            if (candidate == base && !include_base) { continue; }
            if (!value_is_a(candidate, base)) { continue; }
            if (!include_abstract && candidate->is_abstract_bundle()) { continue; }
            result.push_back(candidate);
        }
        for (const auto *candidate : projected_bundle_schemas_)
        {
            if (candidate == base && !include_base) { continue; }
            if (!value_is_a(candidate, base)) { continue; }
            if (!include_abstract && candidate->is_abstract_bundle()) { continue; }
            result.push_back(candidate);
        }
        return result;
    }

    bool TypeRegistry::bundles_share_leaf(const ValueTypeMetaData *lhs, const ValueTypeMetaData *rhs) const
    {
        if (value_is_a(lhs, rhs) || value_is_a(rhs, lhs)) { return true; }
        if (lhs == nullptr || rhs == nullptr || !lhs->is_named_bundle() || !rhs->is_named_bundle()) { return false; }
        return std::ranges::any_of(bundle_descendants(lhs),
                                   [&](const ValueTypeMetaData *leaf) { return value_is_a(leaf, rhs); });
    }

    std::vector<const ValueTypeMetaData *> TypeRegistry::named_bundles() const
    {
        const std::lock_guard lock(mutex_);
        std::vector<const ValueTypeMetaData *> result;
        result.reserve(bundle_hierarchy_storage_.size());
        for (const auto &entry : bundle_hierarchy_storage_)
        {
            if (entry == nullptr) { continue; }
            if (const auto *bundle = named_bundle(
                    entry->namespace_name != nullptr ? std::string_view{entry->namespace_name} : std::string_view{},
                    entry->local_name != nullptr ? std::string_view{entry->local_name} : std::string_view{}))
            {
                result.push_back(bundle);
            }
        }
        result.insert(result.end(), projected_bundle_schemas_.begin(), projected_bundle_schemas_.end());
        return result;
    }

    std::uint64_t TypeRegistry::bundle_hierarchy_generation() const noexcept
    {
        const std::lock_guard lock(mutex_);
        return bundle_hierarchy_generation_;
    }

    std::uint64_t TypeRegistry::bundle_first_child_generation(const ValueTypeMetaData *schema) const noexcept
    {
        const std::lock_guard lock(mutex_);
        if (schema == nullptr || schema->bundle_hierarchy == nullptr) { return 0; }
        return schema->bundle_hierarchy->first_child_generation;
    }

    std::uint64_t TypeRegistry::reset_generation() const noexcept
    {
        return reset_generation_.load(std::memory_order_acquire);
    }

    BundleHierarchySnapshot TypeRegistry::bundle_hierarchy_snapshot() const
    {
        const std::lock_guard lock(mutex_);
        BundleHierarchySnapshot result;
        result.generation = bundle_hierarchy_generation_;
        result.entries.reserve(bundle_hierarchy_storage_.size());
        for (const auto &hierarchy : bundle_hierarchy_storage_)
        {
            if (hierarchy == nullptr) { continue; }
            const auto qualified_name = qualified_bundle_name(
                hierarchy->namespace_name != nullptr
                    ? std::string_view{hierarchy->namespace_name}
                    : std::string_view{},
                hierarchy->local_name != nullptr
                    ? std::string_view{hierarchy->local_name}
                    : std::string_view{});
            const auto found = value_name_cache_.find(qualified_name);
            if (found == value_name_cache_.end() || !found->second->is_named_bundle()) { continue; }
            result.entries.push_back(BundleHierarchySnapshot::Entry{
                .schema = found->second,
                .parents = hierarchy->parents,
                .is_abstract = hierarchy->is_abstract,
                .has_children = !hierarchy->children.empty(),
            });
        }
        for (const auto *schema : projected_bundle_schemas_)
        {
            const auto *hierarchy = schema->bundle_hierarchy;
            result.entries.push_back(BundleHierarchySnapshot::Entry{
                .schema = schema,
                .parents = hierarchy->parents,
                .is_abstract = hierarchy->is_abstract,
                .has_children = !hierarchy->children.empty(),
            });
        }
        return result;
    }

    namespace
    {
        /** Per-enum ValueOps: Int ops with member-aware rendering and the
            python conversion hooks; ``context`` = the enum meta. Cleared on
            registry reset (metas are re-interned, pointers reuse). */
        InternTable<const ValueTypeMetaData *, ValueOps> &enum_ops_store()
        {
            static auto *store = new InternTable<const ValueTypeMetaData *, ValueOps>{};
            return *store;
        }

        std::string enum_to_string(const void *context, const void *memory)
        {
            const auto *meta  = static_cast<const ValueTypeMetaData *>(context);
            const auto  value = *static_cast<const Int *>(memory);
            for (size_t index = 0; index < meta->field_count; ++index)
            {
                if (meta->fields[index].enum_value == value) { return std::string{meta->fields[index].name}; }
            }
            return std::to_string(value);
        }


        const ValueOps &enum_ops_for(const ValueTypeMetaData *meta)
        {
            return enum_ops_store().intern(meta, [meta] {
                ValueOps ops       = ops_for<Int>();
                ops.context        = meta;
                ops.to_string_impl = &enum_to_string;
                // Python conversion resolves through the registered provider
                // (RFC 0035): the module owns the enum-class registry.
                ops.to_python_impl        = &python_ops_detail::forwarder<&PythonOps::Enums::to_python>::call;
                ops.from_python_impl      = &python_ops_detail::forwarder<&PythonOps::Enums::from_python>::call;
                ops.to_python_buffer_impl = nullptr;
                return ops;
            });
        }

        void clear_enum_ops() noexcept { enum_ops_store().clear(); }
    }  // namespace


    const ValueTypeMetaData *TypeRegistry::named_enum(std::string_view name) const
    {
        const std::lock_guard lock(mutex_);
        const ValueTypeMetaData *meta = value_type(name);
        return (meta != nullptr && meta->is_enum()) ? meta : nullptr;
    }

    const ValueTypeMetaData *
    TypeRegistry::enum_type(std::string_view name, const std::vector<std::pair<std::string, long long>> &members)
    {
        const std::lock_guard lock(mutex_);
        if (name.empty()) { throw std::invalid_argument("enum_type requires a non-empty name"); }
        if (members.empty()) { throw std::invalid_argument("enum_type requires at least one member"); }

        if (const ValueTypeMetaData *existing = named_enum(name); existing != nullptr)
        {
            bool same = existing->field_count == members.size();
            for (size_t index = 0; same && index < members.size(); ++index)
            {
                same = members[index].first == existing->fields[index].name &&
                       members[index].second == existing->fields[index].enum_value;
            }
            if (!same)
            {
                throw std::invalid_argument(std::string("enum '") + std::string(name) +
                                            "' is already registered with a different member table");
            }
            return existing;
        }

        refuse_unstaged("an enum");
        const ValueTypeMetaData &meta = named_enum_cache_.intern(std::string{name}, [&]() {
            auto stored = std::make_unique<ValueFieldMetaData[]>(members.size());
            for (size_t index = 0; index < members.size(); ++index)
            {
                stored[index].name       = store_name_interned(members[index].first);
                stored[index].index      = index;
                stored[index].enum_value = members[index].second;
                stored[index].type       = nullptr;
            }
            ValueFieldMetaData *fields_ptr = store_value_fields(std::move(stored));

            ValueTypeMetaData m(ValueTypeKind::Atomic,
                                ValueTypeFlags::Enum | ValueTypeFlags::Hashable | ValueTypeFlags::Equatable |
                                    ValueTypeFlags::Comparable | ValueTypeFlags::TriviallyConstructible |
                                    ValueTypeFlags::TriviallyDestructible | ValueTypeFlags::TriviallyCopyable,
                                store_name_interned(name));
            m.fields      = fields_ptr;
            m.field_count = members.size();
            return m;
        });
        register_value_alias(name, &meta);

        // Pair with the Int plan + this enum's ops so Value/TS machinery
        // resolves uniformly (the register_scalar pattern for a nominal type).
        const auto &plan = MemoryUtils::plan_for<Int>();
        ValuePlanFactory::instance().register_atomic(&meta, &plan, &enum_ops_for(&meta),
                                                     DebugAtomicKind::SignedInteger);
        return &meta;
    }

    const TSValueTypeMetaData *TypeRegistry::named_tsb(std::string_view name) const
    {
        const std::lock_guard lock(mutex_);
        const TSValueTypeMetaData *meta = time_series_type(name);
        return (meta != nullptr && meta->is_named_tsb()) ? meta : nullptr;
    }

    void TypeRegistry::declare_released_name(std::string_view name, std::string_view released)
    {
        if (name.empty() || released.empty()) { throw std::invalid_argument("a released name must not be empty"); }
        const std::lock_guard lock(mutex_);
        const auto [entry, added] = released_names_.try_emplace(std::string{name}, released);
        if (!added)
        {
            if (entry->second == released) { return; }
            throw std::invalid_argument("bundle '" + std::string{name} + "' already has the released name '" +
                                        entry->second + "'");
        }
        names_by_released_[std::string{released}].emplace_back(name);
    }

    std::string TypeRegistry::released_name(std::string_view name) const
    {
        const std::lock_guard lock(mutex_);
        if (released_names_.empty()) { return std::string{name}; }
        if (const auto found = released_names_.find(std::string{name}); found != released_names_.end())
        {
            return found->second;
        }
        // ``dereference`` names the bundle of the values after the bundle.
        if (constexpr std::string_view suffix{"_deref"}; name.ends_with(suffix))
        {
            return released_name(name.substr(0, name.size() - suffix.size())).append(suffix);
        }
        // ``Family[a,b]`` or ``Family{f: a, g:b}``: the arguments are what the
        // last bracket closes. The family can hold brackets of its own, as in
        // ``results::[TS[int]]::Result``, which is why it is found from the end.
        if (name.empty() || (name.back() != ']' && name.back() != '}')) { return std::string{name}; }
        const bool   fields = name.back() == '}';
        std::size_t  open = name.size();
        std::int64_t depth = 0;
        while (open-- > 0)
        {
            if (name[open] == ']' || name[open] == '}') { ++depth; }
            else if ((name[open] == '[' || name[open] == '{') && --depth == 0) { break; }
        }
        if (depth != 0) { return std::string{name}; }

        std::string composed{name.substr(0, open + 1)};
        std::size_t start = open + 1;
        bool        named = !fields;  // past the ``f:`` of a field
        for (std::size_t index = start; index < name.size(); ++index)
        {
            const char c = name[index];
            if (c == '[' || c == '{') { ++depth; continue; }
            const bool last = index + 1 == name.size();
            if ((c == ']' || c == '}') && !last) { --depth; continue; }
            if (depth != 0) { continue; }
            if (!named && c == ':')
            {
                if (name[index + 1] == ' ') { ++index; }
                composed.append(name.substr(start, index + 1 - start));
                start = index + 1;
                named = true;
            }
            else if (last || c == ',')
            {
                composed.append(released_name(name.substr(start, index - start)));
                composed.push_back(c);
                start = index + 1;
                named = !fields;
            }
        }
        return composed;
    }

    void TypeRegistry::declare_composed_released_name(const std::string &name)
    {
        if (released_names_.empty() || released_names_.contains(name)) { return; }
        if (const std::string released = released_name(name); released != name) { declare_released_name(name, released); }
    }

    std::vector<std::string> TypeRegistry::names_released_as(std::string_view released) const
    {
        const std::lock_guard lock(mutex_);
        const auto found = names_by_released_.find(std::string{released});
        return found == names_by_released_.end() ? std::vector<std::string>{} : found->second;
    }

    void TypeRegistry::reset() noexcept
    {
        const std::lock_guard lock(mutex_);
        // Drop every interned identity cache.
        scalar_cache_.clear();
        synthetic_scalar_cache_.clear();
        tuple_cache_.clear();
        bundle_cache_.clear();
        projected_bundle_cache_.clear();
        projected_bundle_hierarchy_storage_.clear();
        probe_hierarchy_storage_.clear();
        projected_bundle_schemas_.clear();
        owned_cache_.clear();
        shared_cache_.clear();
        named_bundle_cache_.clear();
        named_enum_cache_.clear();
        opaque_python_cache_.clear();
        clear_enum_ops();
        list_cache_.clear();
        array_cache_.clear();
        set_cache_.clear();
        mutable_list_cache_.clear();
        nullable_tuple_cache_.clear();
        optional_cache_.clear();
        series_cache_.clear();
        frame_cache_.clear();
        mutable_set_cache_.clear();
        map_cache_.clear();
        mutable_map_cache_.clear();
        cyclic_buffer_cache_.clear();
        queue_cache_.clear();
        any_cache_.clear();
        ts_cache_.clear();
        tss_cache_.clear();
        tsd_cache_.clear();
        tsl_cache_.clear();
        tsw_cache_.clear();
        tsb_cache_.clear();
        named_tsb_cache_.clear();
        probe_tsb_cache_.clear();
        probe_bundle_cache_.clear();
        probe_projected_bundle_cache_.clear();
        exact_tsb_cache_.clear();
        ref_cache_.clear();

        // Drop the alias maps and the dereference cache.
        value_name_cache_.clear();
        ts_name_cache_.clear();
        released_names_.clear();
        names_by_released_.clear();
        probe_value_names_.clear();
        probe_ts_names_.clear();
        probe_deref_cache_.clear();
        probe_projected_bundles_.clear();
        probe_journal_.clear();
        deref_cache_.clear();

        // Drop auxiliary storage referenced by metadata.
        name_index_.clear();
        name_storage_.clear();
        value_field_storage_.clear();
        ts_field_storage_.clear();
        recursive_bundle_storage_.clear();
        bundle_hierarchy_storage_.clear();
        bundle_hierarchy_generation_ = 0;
        // Every schema this registry owns has just been freed, so any cache
        // interning by schema pointer now holds keys that a later interning
        // can reuse. Caches above stdlib in the link order cannot be cleared
        // from reset_all_registries(); they compare this instead.
        reset_generation_.fetch_add(1, std::memory_order_acq_rel);

        // Reset singletons that don't fit any of the keyed caches.
        signal_meta_.reset();
        time_series_reference_meta_ = nullptr;

        // Restore the standard scalar / TS / TSS vocabulary so the registry is always left
        // in its default-seeded state — the documented "automatically seeded" contract, and
        // the same seed applied on first construction (see ``instance()``).
        // ``register_standard_types`` is idempotent; like the construction seed, an
        // allocation failure here is unrecoverable.
        (void)stdlib::register_standard_types(*this);
    }

    const char *TypeRegistry::store_name(std::string_view name)
    {
        auto stored = std::make_unique<std::string>(name);
        const char *ptr = stored->c_str();
        name_index_.try_emplace(std::string_view{*stored}, ptr);
        name_storage_.push_back(std::move(stored));
        return ptr;
    }

    const char *TypeRegistry::store_name_interned(std::string_view name)
    {
        if (name.empty())
        {
            return nullptr;
        }

        if (const auto found = name_index_.find(name); found != name_index_.end())
        {
            return found->second;
        }
        return store_name(name);
    }

    ValueFieldMetaData *TypeRegistry::store_value_fields(std::unique_ptr<ValueFieldMetaData[]> fields)
    {
        ValueFieldMetaData *ptr = fields.get();
        value_field_storage_.push_back(std::move(fields));
        return ptr;
    }

    TSFieldMetaData *TypeRegistry::store_ts_fields(std::unique_ptr<TSFieldMetaData[]> fields)
    {
        TSFieldMetaData *ptr = fields.get();
        ts_field_storage_.push_back(std::move(fields));
        return ptr;
    }

    void TypeRegistry::register_value_alias(std::string_view name, const ValueTypeMetaData *meta,
                                            AliasPublication publication)
    {
        if (name.empty() || !meta)
        {
            return;
        }

        std::string key{name};
        if (const auto it = value_name_cache_.find(key); it != value_name_cache_.end())
        {
            if (it->second != meta)
            {
                throw std::invalid_argument("value type alias '" + key + "' is already registered for a different schema");
            }
            return;
        }
        if (probing_unlocked() && publication == AliasPublication::Always)
        {
            // Published, but a name this probe staged for another schema
            // still conflicts, as it would at wiring.
            if (const auto it = probe_value_names_.find(key); it != probe_value_names_.end() && it->second != meta)
            {
                throw std::invalid_argument("value type alias '" + key + "' is already registered for a different schema");
            }
        }
        else if (probing_unlocked())
        {
            // A probe stages the name for its own remaining lookups only.
            const auto [it, inserted] = probe_value_names_.try_emplace(key, meta);
            if (!inserted && it->second != meta)
            {
                throw std::invalid_argument("value type alias '" + key + "' is already registered for a different schema");
            }
            if (inserted)
            {
                probe_journal_.push_back(ProbeEntry{.kind = ProbeEntry::Kind::ValueName, .name = std::move(key)});
            }
            return;
        }

        declare_composed_released_name(key);
        value_name_cache_.emplace(std::move(key), meta);
    }

    void TypeRegistry::register_ts_alias(std::string_view name, const TSValueTypeMetaData *meta,
                                         AliasPublication publication)
    {
        if (name.empty() || !meta)
        {
            return;
        }

        std::string key{name};
        if (const auto it = ts_name_cache_.find(key); it != ts_name_cache_.end())
        {
            if (it->second != meta)
            {
                throw std::invalid_argument("time-series type alias '" + key +
                                            "' is already registered for a different schema");
            }
            return;
        }
        if (probing_unlocked() && publication == AliasPublication::Always)
        {
            if (const auto it = probe_ts_names_.find(key); it != probe_ts_names_.end() && it->second != meta)
            {
                throw std::invalid_argument("time-series type alias '" + key +
                                            "' is already registered for a different schema");
            }
        }
        else if (probing_unlocked())
        {
            const auto [it, inserted] = probe_ts_names_.try_emplace(key, meta);
            if (!inserted && it->second != meta)
            {
                throw std::invalid_argument("time-series type alias '" + key +
                                            "' is already registered for a different schema");
            }
            if (inserted)
            {
                probe_journal_.push_back(ProbeEntry{.kind = ProbeEntry::Kind::TimeSeriesName, .name = std::move(key)});
            }
            return;
        }

        declare_composed_released_name(key);
        ts_name_cache_.emplace(std::move(key), meta);
    }

    std::size_t TypeRegistry::begin_probe() noexcept
    {
        ++probe_depth_;
        return probe_journal_.size();
    }

    void TypeRegistry::end_probe(std::size_t mark) noexcept
    {
        while (probe_journal_.size() > mark)
        {
            const ProbeEntry &staged = probe_journal_.back();
            switch (staged.kind)
            {
                case ProbeEntry::Kind::ValueName: probe_value_names_.erase(staged.name); break;
                case ProbeEntry::Kind::TimeSeriesName: probe_ts_names_.erase(staged.name); break;
                case ProbeEntry::Kind::Dereference: probe_deref_cache_.erase(staged.deref_key); break;
                case ProbeEntry::Kind::Projection: probe_projected_bundles_.erase(staged.projection); break;
            }
            probe_journal_.pop_back();
        }
        if (probe_depth_ != 0) { --probe_depth_; }
    }

    void TypeRegistry::refuse_unstaged(std::string_view what) const
    {
        if (probing_unlocked())
        {
            throw RegistrationProbeUnsupported("TypeRegistry::probe cannot stage " + std::string{what} +
                                               " without publishing it");
        }
    }

    const ValueTypeMetaData *TypeRegistry::register_scalar_impl(std::string_view type_key,
                                                                std::string_view name,
                                                                ValueTypeFlags flags,
                                                                const MemoryUtils::StoragePlan *canonical_plan)
    {
        (void)canonical_plan;
        const ValueTypeMetaData &meta = scalar_cache_.intern(std::string{type_key}, [&]() {
            return ValueTypeMetaData(ValueTypeKind::Atomic, flags, store_name_interned(name));
        });
        // A scalar is its C++ type's identity, with its plan bound as it is
        // registered, so its name is published even inside a probe.
        register_value_alias(name, &meta, AliasPublication::Always);
        return &meta;
    }

    const ValueTypeMetaData *TypeRegistry::synthetic_atomic(std::string_view name, ValueTypeFlags flags)
    {
        const ValueTypeMetaData &meta = synthetic_scalar_cache_.intern(std::string(name), [&]() {
            return ValueTypeMetaData(ValueTypeKind::Atomic, flags, store_name_interned(name));
        });
        register_value_alias(name, &meta, AliasPublication::Always);
        return &meta;
    }

    const ValueTypeMetaData *TypeRegistry::tuple(const std::vector<const ValueTypeMetaData *> &element_types)
    {
        const std::lock_guard lock(mutex_);
        TupleKey key{element_types};
        const ValueTypeMetaData &meta = tuple_cache_.intern(std::move(key), [&]() {
            std::unique_ptr<ValueFieldMetaData[]> fields =
                element_types.empty() ? nullptr : std::make_unique<ValueFieldMetaData[]>(element_types.size());
            for (size_t index = 0; index < element_types.size(); ++index)
            {
                fields[index].name = nullptr;
                fields[index].index = index;
                fields[index].type = element_types[index];
            }
            ValueFieldMetaData *fields_ptr = fields ? store_value_fields(std::move(fields)) : nullptr;

            std::string label{"Tuple["};
            for (size_t index = 0; index < element_types.size(); ++index)
            {
                if (index != 0) { label.push_back(','); }
                label.append(value_label(element_types[index]));
            }
            label.push_back(']');
            ValueTypeMetaData m(ValueTypeKind::Tuple,
                                compute_composite_flags(element_types),
                                store_name_interned(label));
            m.fields = fields_ptr;
            m.field_count = element_types.size();
            return m;
        });
        return &meta;
    }

    const ValueTypeMetaData *
    TypeRegistry::un_named_bundle(const std::vector<std::pair<std::string, const ValueTypeMetaData *>> &fields)
    {
        const std::lock_guard lock(mutex_);
        BundleKey key;
        key.fields.reserve(fields.size());
        for (const auto &[field_name, field_type] : fields)
        {
            key.fields.push_back(BundleKey::Field{field_name, field_type});
        }
        const ValueTypeMetaData &meta = bundle_cache_.intern(std::move(key), [&]() {
            std::unique_ptr<ValueFieldMetaData[]> stored_fields =
                fields.empty() ? nullptr : std::make_unique<ValueFieldMetaData[]>(fields.size());
            for (size_t index = 0; index < fields.size(); ++index)
            {
                const auto &[field_name, field_type] = fields[index];
                stored_fields[index].name = store_name_interned(field_name);
                stored_fields[index].index = index;
                stored_fields[index].type = field_type;
            }
            ValueFieldMetaData *fields_ptr = stored_fields ? store_value_fields(std::move(stored_fields)) : nullptr;

            std::string label{"Bundle{"};
            for (size_t index = 0; index < fields.size(); ++index)
            {
                if (index != 0) { label.push_back(','); }
                label.append(fields[index].first);
                label.push_back(':');
                label.append(value_label(fields[index].second));
            }
            label.push_back('}');
            ValueTypeMetaData m(ValueTypeKind::Bundle,
                                compute_bundle_flags(fields),
                                store_name_interned(label));
            m.fields = fields_ptr;
            m.field_count = fields.size();
            return m;
        });
        return &meta;
    }

    const ValueTypeMetaData *TypeRegistry::owned(const ValueTypeMetaData *target)
    {
        const std::lock_guard lock(mutex_);
        if (target == nullptr) { throw std::invalid_argument("owned requires a target value schema"); }
        const ValueTypeMetaData &meta = owned_cache_.intern(target, [&]() {
            ValueTypeFlags flags = target->flags | ValueTypeFlags::Owned;
            flags = flags & ~(ValueTypeFlags::TriviallyConstructible |
                              ValueTypeFlags::TriviallyDestructible |
                              ValueTypeFlags::TriviallyCopyable |
                              ValueTypeFlags::BufferCompatible);
            ValueTypeMetaData result(
                ValueTypeKind::Bundle, flags,
                store_name_interned("Owned[" + std::string{target->name()} + "]"));
            result.element_type = target;
            result.fields = target->fields;
            result.field_count = target->field_count;
            return result;
        });
        return &meta;
    }

    const ValueTypeMetaData *TypeRegistry::shared(const ValueTypeMetaData *target)
    {
        const std::lock_guard lock(mutex_);
        if (target == nullptr)
        {
            throw std::invalid_argument("shared requires a target value schema");
        }
        if (target->try_value_kind() != ValueTypeKind::Bundle || target->is_indirect())
        {
            throw std::invalid_argument(
                "shared requires a direct Bundle target value schema");
        }
        const ValueTypeMetaData &meta = shared_cache_.intern(target, [&]() {
            ValueTypeFlags flags = target->flags | ValueTypeFlags::Shared;
            flags = flags & ~(ValueTypeFlags::TriviallyConstructible |
                              ValueTypeFlags::TriviallyDestructible |
                              ValueTypeFlags::TriviallyCopyable |
                              ValueTypeFlags::BufferCompatible |
                              ValueTypeFlags::Mutable);
            ValueTypeMetaData result(
                ValueTypeKind::Bundle, flags,
                store_name_interned("Shared[" + std::string{target->name()} + "]"));
            result.element_type = target;
            result.fields = target->fields;
            result.field_count = target->field_count;
            return result;
        });
        return &meta;
    }

    const ValueTypeMetaData *TypeRegistry::recursive_bundle(
        std::string_view bundle_namespace,
        std::string_view local_name,
        const std::vector<std::pair<std::string, const ValueTypeMetaData *>> &fields,
        const std::vector<const ValueTypeMetaData *> &parents,
        bool is_abstract,
        std::string_view discriminator,
        const std::vector<const ValueTypeMetaData *> &generic_arguments,
        std::string_view discriminator_value)
    {
        RecursiveBundleDefinition definition;
        definition.bundle_namespace = bundle_namespace;
        definition.local_name = local_name;
        definition.parents = parents;
        definition.is_abstract = is_abstract;
        definition.discriminator = discriminator;
        definition.generic_arguments = generic_arguments;
        definition.discriminator_value = discriminator_value;
        definition.fields.reserve(fields.size());
        for (const auto &[field_name, field_type] : fields)
        {
            definition.fields.push_back(RecursiveBundleFieldDefinition{
                .name = field_name,
                .type = field_type,
                .owned_target = field_type == nullptr
                                    ? std::optional<std::size_t>{0}
                                    : std::nullopt,
            });
        }
        return recursive_bundles({definition}).front();
    }

    std::vector<const ValueTypeMetaData *> TypeRegistry::recursive_bundles(
        const std::vector<RecursiveBundleDefinition> &definitions)
    {
        const std::lock_guard lock(mutex_);
        if (definitions.empty())
        {
            throw std::invalid_argument("recursive_bundles requires at least one definition");
        }

        std::vector<std::string> qualified_names;
        qualified_names.reserve(definitions.size());
        // Names and field names are checked through hash sets: a scan per
        // definition or per field would be quadratic in the batch.
        std::unordered_set<std::string_view> batch_names;
        batch_names.reserve(definitions.size());
        std::unordered_map<std::string_view, const RecursiveBundleFieldDefinition *> field_by_name;
        for (const auto &definition : definitions)
        {
            const std::string qualified_name =
                qualified_bundle_name(definition.bundle_namespace, definition.local_name);
            if (definition.local_name.empty())
            {
                throw std::invalid_argument("recursive bundle requires a non-empty local name");
            }
            if (value_type(qualified_name) != nullptr || batch_names.contains(qualified_name))
            {
                throw std::invalid_argument(
                    "recursive bundle '" + qualified_name + "' is already registered");
            }
            if (definition.discriminator.empty())
            {
                throw std::invalid_argument("bundle discriminator must not be empty");
            }
            for (const auto &field : definition.fields)
            {
                if (field.name.empty())
                {
                    throw std::invalid_argument(
                        "recursive bundle fields must have non-empty names");
                }
                if ((field.type == nullptr) == !field.owned_target.has_value())
                {
                    throw std::invalid_argument(
                        "recursive bundle field requires exactly one direct type or owned target");
                }
                if (field.owned_target.has_value() &&
                    *field.owned_target >= definitions.size())
                {
                    throw std::invalid_argument(
                        "recursive bundle owned target is outside the declaration batch");
                }
            }
            field_by_name.clear();
            for (const auto &field : definition.fields)
            {
                if (!field_by_name.emplace(field.name, &field).second)
                {
                    throw std::invalid_argument(
                        "recursive bundle fields must have unique names");
                }
            }
            for (const ValueTypeMetaData *parent : definition.parents)
            {
                if (parent == nullptr || !parent->is_named_bundle() ||
                    parent->bundle_hierarchy == nullptr)
                {
                    throw std::invalid_argument(
                        "recursive bundle parents must be named Bundle schemas");
                }
                if (std::ranges::count(definition.parents, parent) != 1)
                {
                    throw std::invalid_argument(
                        "recursive bundle parents must not contain duplicates");
                }
                for (std::size_t field_index = 0;
                     field_index < parent->field_count; ++field_index)
                {
                    const auto &parent_field = parent->fields[field_index];
                    const auto found = parent_field.name == nullptr
                                           ? field_by_name.end()
                                           : field_by_name.find(parent_field.name);
                    if (found == field_by_name.end() ||
                        found->second->owned_target.has_value() ||
                        found->second->type != parent_field.type)
                    {
                        throw std::invalid_argument(
                            "recursive bundle '" + qualified_name +
                            "' must preserve inherited fields");
                    }
                }
            }
            qualified_names.push_back(qualified_name);
            batch_names.insert(qualified_names.back());
        }

        refuse_unstaged("a batch of recursive Bundles");
        // Hashing, equality and ordering of a member run through its owned
        // edges into the batch, so a member's capabilities depend on its own.
        // Seed every member with them, as the greatest fixed point starts, so
        // an owned edge interned below does not remove one by itself.
        constexpr ValueTypeFlags capabilities =
            ValueTypeFlags::Hashable | ValueTypeFlags::Equatable | ValueTypeFlags::Comparable;
        std::vector<ValueTypeMetaData *> named;
        named.reserve(definitions.size());
        for (std::size_t index = 0; index < definitions.size(); ++index)
        {
            const auto &definition = definitions[index];
            auto record = std::make_unique<ValueTypeMetaData>(
                ValueTypeKind::Bundle, capabilities,
                store_name_interned(qualified_names[index]));
            auto hierarchy = std::make_unique<BundleHierarchyMetaData>();
            hierarchy->namespace_name =
                store_name_interned(definition.bundle_namespace);
            hierarchy->local_name = store_name_interned(definition.local_name);
            hierarchy->parents = definition.parents;
            fix_nominal_ancestry(*hierarchy);
            hierarchy->generic_arguments = definition.generic_arguments;
            hierarchy->is_abstract = definition.is_abstract;
            hierarchy->discriminator =
                store_name_interned(definition.discriminator);
            hierarchy->discriminator_value = store_name_interned(
                definition.discriminator_value.empty()
                    ? qualified_names[index]
                    : definition.discriminator_value);
            hierarchy->generation = ++bundle_hierarchy_generation_;
            record->bundle_hierarchy = hierarchy.get();
            named.push_back(record.get());
            recursive_bundle_storage_.push_back(std::move(record));
            bundle_hierarchy_storage_.push_back(std::move(hierarchy));
        }

        for (std::size_t index = 0; index < definitions.size(); ++index)
        {
            const auto &definition = definitions[index];
            std::vector<std::pair<std::string, const ValueTypeMetaData *>>
                resolved_fields;
            resolved_fields.reserve(definition.fields.size());
            for (const auto &field : definition.fields)
            {
                const ValueTypeMetaData *field_type = field.type;
                if (field.owned_target.has_value())
                {
                    field_type = owned(named[*field.owned_target]);
                }
                resolved_fields.emplace_back(field.name, field_type);
            }
            const ValueTypeMetaData *un_named =
                un_named_bundle(resolved_fields);
            named[index]->flags = un_named->flags;
            named[index]->fields = un_named->fields;
            named[index]->field_count = un_named->field_count;
            named[index]->wrapped_un_named = un_named;
        }

        // The fixed point: a member keeps a capability while every field that
        // is not an owned edge into the batch has it and every member it owns
        // keeps it. Each loss travels back along owned edges once per
        // capability, so this is linear in the batch's fields.
        std::vector<ValueTypeFlags> held(definitions.size(), capabilities);
        std::vector<std::vector<std::size_t>> owners(definitions.size());
        std::vector<bool> owns(definitions.size(), false);
        for (std::size_t index = 0; index < definitions.size(); ++index)
        {
            for (const auto &field : definitions[index].fields)
            {
                if (field.owned_target.has_value())
                {
                    owners[*field.owned_target].push_back(index);
                    owns[index] = true;
                }
                else
                {
                    held[index] = intersect_with(held[index], field.type) & capabilities;
                }
            }
        }
        std::vector<std::size_t> losses;
        for (std::size_t index = 0; index < definitions.size(); ++index)
        {
            if (held[index] != capabilities) { losses.push_back(index); }
        }
        while (!losses.empty())
        {
            const std::size_t member = losses.back();
            losses.pop_back();
            for (const std::size_t owner : owners[member])
            {
                const ValueTypeFlags reduced = held[owner] & held[member];
                if (reduced == held[owner]) { continue; }
                held[owner] = reduced;
                losses.push_back(owner);
            }
        }
        for (std::size_t index = 0; index < definitions.size(); ++index)
        {
            named[index]->flags = (named[index]->flags & ~capabilities) | held[index];
            // A member with an owned edge has an un-named shape of its own,
            // since the edge's owner schema is new; one without keeps the
            // shared shape, whose capabilities its direct fields already set.
            if (owns[index])
            {
                auto *shape = const_cast<ValueTypeMetaData *>(named[index]->wrapped_un_named);
                shape->flags = named[index]->flags;
            }
        }

        for (std::size_t index = 0; index < definitions.size(); ++index)
        {
            auto *owned_meta =
                const_cast<ValueTypeMetaData *>(owned(named[index]));
            owned_meta->flags =
                (named[index]->flags | ValueTypeFlags::Owned) &
                ~(ValueTypeFlags::TriviallyConstructible |
                  ValueTypeFlags::TriviallyDestructible |
                  ValueTypeFlags::TriviallyCopyable |
                  ValueTypeFlags::BufferCompatible);
            owned_meta->fields = named[index]->fields;
            owned_meta->field_count = named[index]->field_count;

            for (const ValueTypeMetaData *parent :
                 definitions[index].parents)
            {
                parent->bundle_hierarchy->children.push_back(named[index]);
                parent->bundle_hierarchy->generation =
                    ++bundle_hierarchy_generation_;
                if (parent->bundle_hierarchy->first_child_generation == 0)
                {
                    parent->bundle_hierarchy->first_child_generation =
                        parent->bundle_hierarchy->generation;
                }
            }
            register_value_alias(qualified_names[index], named[index]);
        }
        return {named.begin(), named.end()};
    }

    const ValueTypeMetaData *TypeRegistry::recursive_bundle_closure(std::string_view root,
                                                                    const RecursiveBundleDescriber &describe)
    {
        if (const ValueTypeMetaData *existing = value_type(root)) { return existing; }

        constexpr std::uint32_t unvisited = std::numeric_limits<std::uint32_t>::max();
        struct Node
        {
            std::string            name{};
            RecursiveBundleRequest request{};
            std::uint32_t          order{unvisited};
            std::uint32_t          low{unvisited};
            bool                   on_stack{false};
        };
        std::vector<Node>                                           nodes;
        std::unordered_map<std::string, std::uint32_t>              index;
        std::unordered_map<std::string, const ValueTypeMetaData *>  done;
        std::vector<std::uint32_t>                                  stack;
        std::vector<std::pair<std::uint32_t, std::size_t>>          frames;  // node, next edge
        std::uint32_t                                               next_order = 0;

        // Registered earlier, by another caller, or by a component this call closed.
        const auto registered = [&](const std::string &name) -> const ValueTypeMetaData * {
            if (const auto found = done.find(name); found != done.end()) { return found->second; }
            return value_type(name);
        };
        const auto enter = [&](std::string name) {
            RecursiveBundleRequest request = describe(name);
            const RecursiveBundleDefinition &definition = request.definition;
            const std::string qualified = qualified_bundle_name(definition.bundle_namespace, definition.local_name);
            if (qualified != name)
            {
                throw std::invalid_argument("recursive bundle closure asked for '" + name + "' and was described '" +
                                            qualified + "'");
            }
            std::vector<bool> edge(definition.fields.size(), false);
            for (const auto &[position, target] : request.edges)
            {
                if (position >= definition.fields.size() || edge[position] || target.empty())
                {
                    throw std::invalid_argument("recursive bundle '" + name + "' names an invalid edge");
                }
                edge[position] = true;
            }
            for (std::size_t position = 0; position < definition.fields.size(); ++position)
            {
                const auto &field = definition.fields[position];
                if (field.owned_target.has_value() || (field.type == nullptr) != edge[position])
                {
                    throw std::invalid_argument("recursive bundle '" + name + "' field '" + field.name +
                                                "' needs exactly one direct type or edge");
                }
            }
            const auto id = static_cast<std::uint32_t>(nodes.size());
            index.emplace(name, id);
            nodes.push_back(Node{.name = std::move(name), .request = std::move(request), .order = next_order,
                                 .low = next_order, .on_stack = true});
            ++next_order;
            stack.push_back(id);
            frames.emplace_back(id, 0U);
        };
        // Registers one closed component, members in discovery order.
        const auto close = [&](std::vector<std::uint32_t> members) {
            // The recheck below and the registration that follows it are one
            // step. Two callers first realizing the same cyclic closure would
            // otherwise both pass the recheck, and the loser's
            // recursive_bundles() refuses a name the winner has just
            // registered. mutex_ is recursive, so the registry calls made here
            // re-enter it, and close() never runs the describer, so no caller
            // code is held under the lock.
            const std::lock_guard lock(mutex_);
            std::ranges::sort(members);
            std::unordered_map<std::string_view, std::size_t> position;
            for (std::size_t member = 0; member < members.size(); ++member)
            {
                position.emplace(nodes[members[member]].name, member);
            }
            const Node &first  = nodes[members.front()];
            const bool  cyclic = members.size() > 1U || std::ranges::any_of(first.request.edges, [&](const auto &edge) {
                                    return edge.second == first.name;
                                });
            // A concurrent caller may have registered the component meanwhile.
            if (const ValueTypeMetaData *existing = value_type(first.name))
            {
                for (const std::uint32_t member : members)
                {
                    const ValueTypeMetaData *meta = value_type(nodes[member].name);
                    if (meta == nullptr)
                    {
                        throw std::logic_error("recursive bundle '" + nodes[member].name +
                                               "' was registered without its batch");
                    }
                    done.emplace(nodes[member].name, meta);
                }
                (void)existing;
                return;
            }
            if (!cyclic)
            {
                const RecursiveBundleDefinition &definition = first.request.definition;
                std::vector<std::pair<std::string, const ValueTypeMetaData *>> fields;
                fields.reserve(definition.fields.size());
                for (const auto &field : definition.fields) { fields.emplace_back(field.name, field.type); }
                for (const auto &[field, target] : first.request.edges) { fields[field].second = owned(registered(target)); }
                done.emplace(first.name, bundle(definition.bundle_namespace, definition.local_name, fields,
                                                definition.parents, definition.is_abstract, definition.discriminator,
                                                definition.generic_arguments, definition.discriminator_value));
                return;
            }
            std::vector<RecursiveBundleDefinition> definitions;
            definitions.reserve(members.size());
            for (const std::uint32_t member : members)
            {
                RecursiveBundleDefinition definition = nodes[member].request.definition;
                for (const auto &[field, target] : nodes[member].request.edges)
                {
                    if (const auto inside = position.find(target); inside != position.end())
                    {
                        definition.fields[field].owned_target = inside->second;
                    }
                    else
                    {
                        definition.fields[field].type = owned(registered(target));
                    }
                }
                definitions.push_back(std::move(definition));
            }
            const std::vector<const ValueTypeMetaData *> metas = recursive_bundles(definitions);
            for (std::size_t member = 0; member < members.size(); ++member)
            {
                done.emplace(nodes[members[member]].name, metas[member]);
            }
        };

        enter(std::string{root});
        while (!frames.empty())
        {
            const std::uint32_t node = frames.back().first;
            if (const std::size_t next = frames.back().second++; next < nodes[node].request.edges.size())
            {
                const std::string target = nodes[node].request.edges[next].second;
                if (const auto found = index.find(target); found != index.end())
                {
                    if (nodes[found->second].on_stack)
                    {
                        nodes[node].low = std::min(nodes[node].low, nodes[found->second].order);
                    }
                    continue;
                }
                if (registered(target) != nullptr) { continue; }
                enter(target);
                continue;
            }
            frames.pop_back();
            if (!frames.empty())
            {
                const std::uint32_t parent = frames.back().first;
                nodes[parent].low          = std::min(nodes[parent].low, nodes[node].low);
            }
            if (nodes[node].low != nodes[node].order) { continue; }
            std::vector<std::uint32_t> members;
            std::uint32_t              member = unvisited;
            while (member != node)
            {
                member = stack.back();
                stack.pop_back();
                nodes[member].on_stack = false;
                members.push_back(member);
            }
            close(std::move(members));
        }
        return registered(std::string{root});
    }

    const ValueTypeMetaData *
    TypeRegistry::bundle(std::string_view name,
                         const std::vector<std::pair<std::string, const ValueTypeMetaData *>> &fields)
    {
        if (const auto separator = name.rfind("::"); separator != std::string_view::npos)
        {
            return bundle(name.substr(0, separator), name.substr(separator + 2), fields);
        }
        return bundle({}, name, fields);
    }

    ValueTypeMetaData TypeRegistry::make_named_bundle(std::string_view bundle_namespace, std::string_view local_name,
                                                      std::string_view qualified_name,
                                                      const ValueTypeMetaData *un_named,
                                                      const std::vector<const ValueTypeMetaData *> &parents,
                                                      bool is_abstract, std::string_view discriminator,
                                                      std::string_view discriminator_value,
                                                      const std::vector<const ValueTypeMetaData *> &generic_arguments,
                                                      bool publish)
    {
        // Named bundle wraps the un-named: shares the same field array (no
        // duplication), records its own name, and sets wrapped_un_named so
        // consumers can navigate to the structural twin.
        ValueTypeMetaData m(ValueTypeKind::Bundle, un_named->flags, store_name_interned(qualified_name));
        m.fields           = un_named->fields;
        m.field_count      = un_named->field_count;
        m.wrapped_un_named = un_named;
        auto hierarchy                 = std::make_unique<BundleHierarchyMetaData>();
        hierarchy->namespace_name      = store_name_interned(bundle_namespace);
        hierarchy->local_name          = store_name_interned(local_name);
        hierarchy->parents             = parents;
        fix_nominal_ancestry(*hierarchy);
        hierarchy->generic_arguments   = generic_arguments;
        hierarchy->is_abstract         = is_abstract;
        hierarchy->discriminator       = store_name_interned(discriminator);
        hierarchy->discriminator_value = store_name_interned(discriminator_value);
        // A staged Bundle changes no published hierarchy, so the generation
        // realization snapshots key on is not advanced for it.
        hierarchy->generation = publish ? ++bundle_hierarchy_generation_ : bundle_hierarchy_generation_;
        m.bundle_hierarchy    = hierarchy.get();
        (publish ? bundle_hierarchy_storage_ : probe_hierarchy_storage_).push_back(std::move(hierarchy));
        return m;
    }

    const ValueTypeMetaData *
    TypeRegistry::bundle(std::string_view bundle_namespace,
                         std::string_view local_name,
                         const std::vector<std::pair<std::string, const ValueTypeMetaData *>> &fields,
                         const std::vector<const ValueTypeMetaData *> &parents,
                         bool is_abstract,
                         std::string_view discriminator,
                         const std::vector<const ValueTypeMetaData *> &generic_arguments,
                         std::string_view discriminator_value)
    {
        const std::lock_guard lock(mutex_);
        if (local_name.empty())
        {
            throw std::invalid_argument("bundle requires a non-empty name; use un_named_bundle for the structural form");
        }
        const std::string qualified_name = qualified_bundle_name(bundle_namespace, local_name);
        if (discriminator.empty()) { throw std::invalid_argument("bundle discriminator must not be empty"); }
        const std::string_view effective_discriminator_value =
            discriminator_value.empty() ? std::string_view{qualified_name}
                                        : discriminator_value;
        if (const ValueTypeMetaData *existing = value_type(qualified_name);
            existing != nullptr && !existing->is_named_bundle())
        {
            throw std::invalid_argument(
                "bundle name '" + qualified_name + "' is already registered for another value type");
        }
        const ValueTypeMetaData *un_named = un_named_bundle(fields);

        // Inherited fields are found by name, not by a scan per parent field.
        std::unordered_map<std::string_view, const ValueTypeMetaData *> field_types;
        if (!parents.empty())
        {
            field_types.reserve(fields.size());
            for (const auto &[field_name, field_type] : fields) { field_types.try_emplace(field_name, field_type); }
        }
        for (const ValueTypeMetaData *parent : parents)
        {
            if (parent == nullptr || !parent->is_named_bundle() || parent->bundle_hierarchy == nullptr)
            {
                throw std::invalid_argument("bundle parents must be named Bundle schemas");
            }
            if (std::ranges::count(parents, parent) != 1)
            {
                throw std::invalid_argument("bundle parents must not contain duplicates");
            }
            if (parent->name() == qualified_name)
            {
                throw std::invalid_argument("bundle cannot inherit from itself");
            }
            for (std::size_t index = 0; index < parent->field_count; ++index)
            {
                const auto &parent_field = parent->fields[index];
                const auto child_field =
                    parent_field.name == nullptr ? field_types.end() : field_types.find(parent_field.name);
                if (child_field == field_types.end())
                {
                    throw std::invalid_argument(
                        "bundle '" + qualified_name + "' must preserve inherited field '" +
                        std::string{parent_field.name != nullptr ? parent_field.name : ""} + "'");
                }
                if (!value_is_a(child_field->second, parent_field.type))
                {
                    throw std::invalid_argument(
                        "bundle '" + qualified_name + "' field '" +
                        std::string{parent_field.name != nullptr ? parent_field.name : ""} + "' "
                        "of type '" + std::string{child_field->second->name()} + "' " +
                        "must be covariant with parent type '" +
                        std::string{parent_field.type->name()} + "'");
                }
            }
        }

        // Bundle name namespace must be unique: a name already in use by a
        // named bundle with a different field list is a conflict, not a
        // re-registration. Same name + same fields is idempotent and falls
        // through to the regular intern path below.
        if (const ValueTypeMetaData *existing = named_bundle(qualified_name);
            existing != nullptr && existing->wrapped_un_named != un_named)
        {
            throw std::invalid_argument(
                std::string("named bundle '") + qualified_name +
                "' is already registered with a different schema");
        }

        NamedBundleKey key{std::string{bundle_namespace}, std::string{local_name}, un_named};
        bool created = false;
        const ValueTypeMetaData *staged = nullptr;
        if (probing_unlocked())
        {
            // A probe answers a registered Bundle with itself, a Bundle it
            // already staged under this name with that one (as intern
            // would), and otherwise stages one built from the whole request.
            staged = named_bundle_cache_.find(key);
            if (staged == nullptr)
            {
                if (const auto it = probe_value_names_.find(qualified_name);
                    it != probe_value_names_.end() && it->second->is_named_bundle() &&
                    it->second->wrapped_un_named == un_named)
                {
                    staged = it->second;
                }
            }
            if (staged == nullptr)
            {
                ProbeBundleKey probe_key{std::string{bundle_namespace}, std::string{local_name}, un_named, parents,
                                         is_abstract, std::string{discriminator},
                                         std::string{effective_discriminator_value}, generic_arguments};
                staged = &probe_bundle_cache_.intern(std::move(probe_key), [&]() {
                    return make_named_bundle(bundle_namespace, local_name, qualified_name, un_named, parents,
                                             is_abstract, discriminator, effective_discriminator_value,
                                             generic_arguments, false);
                });
            }
        }
        const ValueTypeMetaData &meta = staged != nullptr
            ? *staged
            : named_bundle_cache_.intern(std::move(key), [&]() {
                  created = true;
                  return make_named_bundle(bundle_namespace, local_name, qualified_name, un_named, parents,
                                           is_abstract, discriminator, effective_discriminator_value,
                                           generic_arguments, true);
              });

        auto *hierarchy = meta.bundle_hierarchy;
        if (hierarchy == nullptr) { throw std::logic_error("named bundle is missing hierarchy metadata"); }
        if (hierarchy->parents != parents || hierarchy->is_abstract != is_abstract ||
            std::string_view{hierarchy->discriminator} != discriminator ||
            std::string_view{hierarchy->discriminator_value} !=
                effective_discriminator_value ||
            hierarchy->generic_arguments != generic_arguments)
        {
            throw std::invalid_argument("named bundle '" + qualified_name +
                                        "' is already registered with different hierarchy metadata");
        }
        // A re-registration finds its parents already listing it; only the
        // registration that created the bundle adds it, without a search.
        if (created)
        {
            for (const ValueTypeMetaData *parent : parents)
            {
                parent->bundle_hierarchy->children.push_back(&meta);
                parent->bundle_hierarchy->generation = ++bundle_hierarchy_generation_;
                if (parent->bundle_hierarchy->first_child_generation == 0)
                {
                    parent->bundle_hierarchy->first_child_generation =
                        parent->bundle_hierarchy->generation;
                }
            }
        }
        register_value_alias(qualified_name, &meta);
        return &meta;
    }

    const ValueTypeMetaData *TypeRegistry::projected_bundle(
        const ValueTypeMetaData *origin,
        const std::vector<std::pair<std::string, const ValueTypeMetaData *>> &fields,
        const std::vector<const ValueTypeMetaData *> &parents)
    {
        const std::lock_guard lock(mutex_);
        if (origin == nullptr || !origin->is_named_bundle() || origin->bundle_hierarchy == nullptr ||
            origin->bundle_hierarchy->ordinary_origin != nullptr)
        {
            throw std::invalid_argument("projected_bundle requires an ordinary nominal origin");
        }
        const auto &source_hierarchy = *origin->bundle_hierarchy;
        if (fields.size() != origin->field_count || parents.size() != source_hierarchy.parents.size())
            throw std::invalid_argument("projected_bundle requires exact source field and parent counts");

        // Validate the source/held relation once for the entire field DAG.
        // Atomic and owner boundaries preserve their exact metadata and stop
        // descent; named child projections already validated their own fields.
        std::vector<std::pair<const ValueTypeMetaData *, const ValueTypeMetaData *>> pending;
        for (std::size_t index = 0; index < fields.size(); ++index)
        {
            if (fields[index].first != origin->fields[index].name || fields[index].second == nullptr)
                throw std::invalid_argument("projected_bundle fields must preserve source names and order");
            pending.emplace_back(origin->fields[index].type, fields[index].second);
        }
        const auto pair_hash = [](const auto &pair) {
            return combine(std::hash<const ValueTypeMetaData *>{}(pair.first),
                           std::hash<const ValueTypeMetaData *>{}(pair.second));
        };
        std::unordered_set<std::pair<const ValueTypeMetaData *, const ValueTypeMetaData *>, decltype(pair_hash)> seen{0, pair_hash};
        while (!pending.empty())
        {
            const auto pair = pending.back();
            pending.pop_back();
            const auto [source, held] = pair;
            if (source == held) { continue; }
            if (source == nullptr || held == nullptr || !seen.insert(pair).second)
            {
                if (source != nullptr && held != nullptr) { continue; }
                throw std::invalid_argument("projected_bundle field has no exact source schema");
            }
            const auto source_kind = source->try_value_kind();
            const auto held_kind = held->try_value_kind();
            if (source_kind == ValueTypeKind::Tuple && held->is_un_named_bundle() && source->field_count == held->field_count)
            {
                for (std::size_t index = 0; index < source->field_count; ++index)
                {
                    if (std::string_view{held->fields[index].name} != std::to_string(index))
                        throw std::invalid_argument("projected_bundle tuple fields must preserve positions");
                    pending.emplace_back(source->fields[index].type, held->fields[index].type);
                }
            }
            else if (source_kind == ValueTypeKind::List && held_kind == source_kind &&
                     source->flags == held->flags && source->fixed_size == held->fixed_size)
            {
                pending.emplace_back(source->element_type, held->element_type);
            }
            else if (source_kind == ValueTypeKind::Map && held_kind == source_kind &&
                     source->flags == held->flags && source->key_type == held->key_type)
            {
                pending.emplace_back(source->element_type, held->element_type);
            }
            else if (source->is_named_bundle() && held->is_named_bundle() && held->bundle_hierarchy != nullptr &&
                     held->bundle_hierarchy->ordinary_origin == source)
            {
                // The child's factory owns its recursive projection proof.
            }
            else { throw std::invalid_argument("projected_bundle field is not an exact held projection"); }
        }
        std::unordered_map<std::string_view, const ValueTypeMetaData *> field_types;
        if (!parents.empty()) { for (const auto &[name, type] : fields) { field_types.emplace(name, type); } }
        for (std::size_t index = 0; index < parents.size(); ++index)
        {
            const auto *parent = parents[index];
            const auto *parent_origin = parent != nullptr && parent->bundle_hierarchy != nullptr
                ? parent->bundle_hierarchy->ordinary_origin : nullptr;
            if (parent_origin != source_hierarchy.parents[index])
                throw std::invalid_argument("projected_bundle parent must preserve its exact ordinary origin");
            for (std::size_t field = 0; field < parent->field_count; ++field)
            {
                const auto found = field_types.find(parent->fields[field].name);
                if (found == field_types.end() || !value_is_a(found->second, parent->fields[field].type))
                    throw std::invalid_argument("projected_bundle must preserve inherited held fields");
            }
        }
        const auto *structural = un_named_bundle(fields);
        const ProjectedBundleKey key{origin, structural};
        const auto make = [&](bool publish) {
            ValueTypeMetaData result{ValueTypeKind::Bundle, structural->flags, origin->header.label};
            result.fields = structural->fields;
            result.field_count = structural->field_count;
            result.wrapped_un_named = structural;
            auto hierarchy = std::make_unique<BundleHierarchyMetaData>(BundleHierarchyMetaData{
                .ordinary_origin = origin,
                .namespace_name = source_hierarchy.namespace_name,
                .local_name = source_hierarchy.local_name,
                .parents = parents,
                .generic_arguments = source_hierarchy.generic_arguments,
                .is_abstract = source_hierarchy.is_abstract,
                .discriminator = source_hierarchy.discriminator,
                .discriminator_value = source_hierarchy.discriminator_value,
                // A staged projection changes no published hierarchy.
                .generation = publish ? ++bundle_hierarchy_generation_ : bundle_hierarchy_generation_,
            });
            fix_nominal_ancestry(*hierarchy);
            result.bundle_hierarchy = hierarchy.get();
            (publish ? projected_bundle_hierarchy_storage_ : probe_hierarchy_storage_).push_back(std::move(hierarchy));
            return result;
        };
        if (probing_unlocked())
        {
            // A probe answers a registered projection with itself, one this
            // probe already staged for the same origin and held fields with
            // that one (as intern would, so other held parents conflict),
            // and otherwise stages one, keyed by its held parents too; it
            // is neither enumerated nor linked under its parents.
            const ValueTypeMetaData *staged = projected_bundle_cache_.find(key);
            if (staged == nullptr)
            {
                if (const auto it = probe_projected_bundles_.find(key); it != probe_projected_bundles_.end())
                {
                    staged = it->second;
                }
            }
            if (staged == nullptr)
            {
                staged = &probe_projected_bundle_cache_.intern(ProbeProjectedBundleKey{origin, structural, parents},
                                                               [&]() { return make(false); });
                probe_projected_bundles_.emplace(key, staged);
                probe_journal_.push_back(ProbeEntry{.kind = ProbeEntry::Kind::Projection, .projection = key});
            }
            if (staged->bundle_hierarchy->parents != parents)
                throw std::invalid_argument("projected_bundle is already registered with different held parents");
            return staged;
        }
        bool created = false;
        const ValueTypeMetaData &meta = projected_bundle_cache_.intern(key, [&]() {
            created = true;
            return make(true);
        });
        if (meta.bundle_hierarchy->parents != parents)
            throw std::invalid_argument("projected_bundle is already registered with different held parents");
        if (created)
        {
            projected_bundle_schemas_.push_back(&meta);
            for (const auto *parent : parents)
            {
                parent->bundle_hierarchy->children.push_back(&meta);
                parent->bundle_hierarchy->generation = ++bundle_hierarchy_generation_;
                if (parent->bundle_hierarchy->first_child_generation == 0)
                {
                    parent->bundle_hierarchy->first_child_generation =
                        parent->bundle_hierarchy->generation;
                }
            }
        }
        return &meta;
    }

    const ValueTypeMetaData *
    TypeRegistry::list(const ValueTypeMetaData *element_type, size_t fixed_size, bool variadic_tuple)
    {
        return list_impl(element_type, fixed_size, variadic_tuple, fixed_size > 0);
    }

    const ValueTypeMetaData *TypeRegistry::fixed_list(const ValueTypeMetaData *element_type, size_t fixed_size)
    {
        return list_impl(element_type, fixed_size, false, true);
    }

    const ValueTypeMetaData *
    TypeRegistry::list_impl(const ValueTypeMetaData *element_type,
                            size_t fixed_size,
                            bool variadic_tuple,
                            bool fixed_extent)
    {
        const std::lock_guard lock(mutex_);
        const ListKey key{element_type, fixed_size, variadic_tuple, fixed_extent};
        const ValueTypeMetaData &meta = list_cache_.intern(key, [&]() {
            const std::string label = variadic_tuple ? unary_label("VariadicTuple", element_type)
                                                     : sized_label("List", element_type, fixed_size, fixed_extent);
            ValueTypeMetaData m(ValueTypeKind::List,
                                list_flags(element_type, fixed_size, variadic_tuple, fixed_extent),
                                store_name_interned(label));
            m.element_type = element_type;
            m.fixed_size = fixed_size;
            return m;
        });
        return &meta;
    }

    const ValueTypeMetaData *TypeRegistry::array(const ValueTypeMetaData *element_type,
                                                  size_t size)
    {
        if (element_type == nullptr)
        {
            throw std::invalid_argument("array requires an element type");
        }
        const std::lock_guard lock(mutex_);
        const SizedKey key{element_type, size};
        const ValueTypeMetaData &meta = array_cache_.intern(key, [&]() {
            std::string label{"Array["};
            label.append(element_type->name());
            label.push_back(',');
            label.append(size == 0 ? "*" : std::to_string(size));
            label.push_back(']');
            ValueTypeMetaData value(ValueTypeKind::List,
                                    list_flags(element_type, size, false, size > 0) |
                                        ValueTypeFlags::ShapedArray,
                                    store_name_interned(label));
            value.element_type = element_type;
            value.fixed_size = size;
            return value;
        });
        return &meta;
    }

    const ValueTypeMetaData *TypeRegistry::array(
        const ValueTypeMetaData *element_type, std::span<const size_t> dimensions)
    {
        if (dimensions.empty()) { return array(element_type, 0); }
        const ValueTypeMetaData *result = element_type;
        for (auto dimension = dimensions.rbegin(); dimension != dimensions.rend(); ++dimension)
        {
            result = array(result, *dimension);
        }
        return result;
    }

    bool TypeRegistry::is_array(const ValueTypeMetaData *meta) noexcept
    {
        return meta != nullptr && meta->is_shaped_array();
    }

    const ValueTypeMetaData *TypeRegistry::array_element(const ValueTypeMetaData *meta) noexcept
    {
        if (!is_array(meta)) { return nullptr; }
        while (is_array(meta)) { meta = meta->element_type; }
        return meta;
    }

    std::vector<size_t> TypeRegistry::array_dimensions(const ValueTypeMetaData *meta)
    {
        std::vector<size_t> result;
        while (is_array(meta))
        {
            result.push_back(meta->fixed_size);
            meta = meta->element_type;
        }
        return result;
    }

    const ValueTypeMetaData *TypeRegistry::mutable_list(const ValueTypeMetaData *element_type)
    {
        const std::lock_guard lock(mutex_);
        const ValueTypeMetaData &meta = mutable_list_cache_.intern(element_type, [&]() {
            ValueTypeMetaData m(ValueTypeKind::List,
                                list_flags(element_type, /*fixed_size=*/0, /*variadic_tuple=*/false,
                                           /*fixed_extent=*/false) |
                                    ValueTypeFlags::Mutable,
                                store_name_interned(unary_label("MutableList", element_type)));
            m.element_type = element_type;
            return m;
        });
        return &meta;
    }

    const ValueTypeMetaData *TypeRegistry::series(const ValueTypeMetaData *element_type)
    {
        const std::lock_guard lock(mutex_);
        const ValueTypeMetaData *base = value_type("series");
        if (base == nullptr) { throw std::logic_error("series scalar is not registered"); }
        if (element_type == nullptr) { return base; }

        const ValueTypeMetaData &meta = series_cache_.intern(element_type, [&]() {
            ValueTypeMetaData m(ValueTypeKind::Atomic,
                                base->flags,
                                store_name_interned(unary_label(base->name(), element_type)));
            m.element_type = element_type;
            return m;
        });
        // Share the base series storage plan + ops (arrow conversion is
        // element-agnostic). Re-registered every call so it self-heals across
        // a registry reset (the meta is interned once; the plan/binding caches
        // clear on reset).
        const auto base_type = ValuePlanFactory::instance().type_for(base);
        ValuePlanFactory::instance().register_atomic(&meta, base_type.plan(), base_type.ops());
        return &meta;
    }

    bool TypeRegistry::is_series(const ValueTypeMetaData *meta) const
    {
        const std::lock_guard lock(mutex_);
        if (meta == nullptr) { return false; }
        const auto base = value_name_cache_.find("series");
        if (base != value_name_cache_.end() && meta == base->second) { return true; }
        return meta->element_type != nullptr && series_cache_.find(meta->element_type) == meta;
    }

    const ValueTypeMetaData *TypeRegistry::frame(const ValueTypeMetaData *column_schema,
                                                 const ValueTypeMetaData *metadata_schema)
    {
        const std::lock_guard lock(mutex_);
        const ValueTypeMetaData *base = value_type("frame");
        if (base == nullptr) { throw std::logic_error("frame scalar is not registered"); }
        frame_base_.store(base, std::memory_order_relaxed);
        if (column_schema == nullptr)
        {
            if (metadata_schema != nullptr)
            {
                throw std::invalid_argument("frame metadata requires a row schema");
            }
            return base;
        }
        if (metadata_schema != nullptr && !metadata_schema->is_named_bundle())
        {
            throw std::invalid_argument(
                "frame metadata must use a named Bundle schema");
        }

        const MapKey key{metadata_schema, column_schema};
        const ValueTypeMetaData &meta = frame_cache_.intern(key, [&]() {
            const std::string label = metadata_schema == nullptr
                                          ? unary_label(base->name(), column_schema)
                                          : std::string{base->name()} + "[" +
                                                std::string{column_schema->name()} + ", " +
                                                std::string{metadata_schema->name()} + "]";
            ValueTypeMetaData m(ValueTypeKind::Atomic,
                                base->flags | ValueTypeFlags::Frame,
                                store_name_interned(label));
            m.element_type = column_schema;
            m.key_type = metadata_schema;
            return m;
        });
        // Share the base frame storage plan + ops (arrow conversion is
        // schema-agnostic); re-registered every call so it self-heals across
        // a registry reset (the series() pattern).
        const auto base_type = ValuePlanFactory::instance().type_for(base);
        ValuePlanFactory::instance().register_atomic(&meta, base_type.plan(), base_type.ops());
        return &meta;
    }

    bool TypeRegistry::is_frame(const ValueTypeMetaData *meta) const
    {
        const std::lock_guard lock(mutex_);
        if (meta == nullptr) { return false; }
        const auto base = value_name_cache_.find("frame");
        if (base != value_name_cache_.end() && meta == base->second) { return true; }
        return meta->element_type != nullptr &&
               frame_cache_.find(MapKey{meta->key_type, meta->element_type}) == meta;
    }

    const ValueTypeMetaData *TypeRegistry::nullable_tuple(const ValueTypeMetaData *element_type)
    {
        const std::lock_guard lock(mutex_);
        const ValueTypeMetaData &meta = nullable_tuple_cache_.intern(element_type, [&]() {
            ValueTypeMetaData m(ValueTypeKind::List,
                                list_flags(element_type, /*fixed_size=*/0, /*variadic_tuple=*/true,
                                           /*fixed_extent=*/false) |
                                    ValueTypeFlags::Nullable,
                                store_name_interned(unary_label("NullableTuple", element_type)));
            m.element_type = element_type;
            return m;
        });
        return &meta;
    }

    const ValueTypeMetaData *TypeRegistry::optional(const ValueTypeMetaData *payload)
    {
        const std::lock_guard lock(mutex_);
        if (payload == nullptr) { throw std::invalid_argument("optional requires a payload value schema"); }
        if (payload->try_value_kind() == ValueTypeKind::Any)
        {
            throw std::invalid_argument("optional: an any already holds nil and takes no Optional");
        }
        if (payload->is_optional()) { throw std::invalid_argument("optional: the payload is already an Optional"); }
        const ValueTypeMetaData &meta = optional_cache_.intern(payload, [&]() {
            auto fields       = std::make_unique<ValueFieldMetaData[]>(1);
            fields[0].name    = nullptr;
            fields[0].index   = 0;
            fields[0].type    = payload;
            ValueFieldMetaData *fields_ptr = store_value_fields(std::move(fields));
            ValueTypeMetaData   m(ValueTypeKind::Optional, compute_composite_flags({payload}),
                                  store_name_interned(unary_label("Optional", payload)));
            m.element_type = payload;
            // The storage is the payload and an engaged bit, which is what a
            // composite of one field has: the payload is listed as that
            // field so that the composite plan and ops are the Optional's.
            m.fields      = fields_ptr;
            m.field_count = 1;
            return m;
        });
        return &meta;
    }

    const ValueTypeMetaData *TypeRegistry::set(const ValueTypeMetaData *element_type)
    {
        const std::lock_guard lock(mutex_);
        const ValueTypeMetaData &meta = set_cache_.intern(element_type, [&]() {
            ValueTypeMetaData m(ValueTypeKind::Set,
                                set_flags(element_type),
                                store_name_interned(unary_label("Set", element_type)));
            m.element_type = element_type;
            return m;
        });
        return &meta;
    }

    const ValueTypeMetaData *TypeRegistry::mutable_set(const ValueTypeMetaData *element_type)
    {
        const std::lock_guard lock(mutex_);
        const ValueTypeMetaData &meta = mutable_set_cache_.intern(element_type, [&]() {
            ValueTypeMetaData m(ValueTypeKind::Set,
                                set_flags(element_type) | ValueTypeFlags::Mutable,
                                store_name_interned(unary_label("MutableSet", element_type)));
            m.element_type = element_type;
            return m;
        });
        return &meta;
    }

    const ValueTypeMetaData *TypeRegistry::map(const ValueTypeMetaData *key_type, const ValueTypeMetaData *value_type)
    {
        const std::lock_guard lock(mutex_);
        const MapKey key{key_type, value_type};
        const ValueTypeMetaData &meta = map_cache_.intern(key, [&]() {
            ValueTypeMetaData m(ValueTypeKind::Map,
                                map_flags(key_type, value_type),
                                store_name_interned(map_label("Map", key_type, value_type)));
            m.key_type = key_type;
            m.element_type = value_type;
            return m;
        });
        return &meta;
    }

    const ValueTypeMetaData *TypeRegistry::json()
    {
        const std::lock_guard lock(mutex_);
        // JSON = a distinct schema identity over Any STORAGE: the boxed value
        // is one of Bool | Int | Float | Str | List<JSON> | Map<Str, JSON>;
        // an EMPTY box is JSON null.
        const ValueTypeMetaData &meta = any_cache_.intern(1, [&]() {
            return ValueTypeMetaData(ValueTypeKind::Any,
                                     ValueTypeFlags::Hashable | ValueTypeFlags::Equatable |
                                         ValueTypeFlags::Comparable,
                                     store_name_interned("JSON"));
        });
        if (value_name_cache_.find("JSON") == value_name_cache_.end())
        {
            // A singleton, like a scalar: published even inside a probe.
            const_cast<TypeRegistry *>(this)->register_value_alias("JSON", &meta, AliasPublication::Always);
        }
        return &meta;
    }

    const ValueTypeMetaData *TypeRegistry::any()
    {
        const std::lock_guard lock(mutex_);
        // Unconstrained, singleton: no element/key/fields. Hashable / equatable /
        // comparable because the Any ops delegate to the embedded value (which may
        // itself throw if the contained value lacks the capability).
        const ValueTypeMetaData &meta = any_cache_.intern(0, [&]() {
            return ValueTypeMetaData(ValueTypeKind::Any,
                                     ValueTypeFlags::Hashable | ValueTypeFlags::Equatable |
                                         ValueTypeFlags::Comparable,
                                     store_name_interned("Any"));
        });
        return &meta;
    }

    const ValueTypeMetaData *TypeRegistry::named_opaque_python(std::string_view name) const
    {
        const std::lock_guard lock(mutex_);
        return opaque_python_cache_.find(std::string{name});
    }

    const ValueTypeMetaData *TypeRegistry::opaque_python(
        std::string_view name,
        const std::vector<const ValueTypeMetaData *> &parents)
    {
        if (name.empty()) { throw std::invalid_argument("opaque Python type name must not be empty"); }
        const std::lock_guard lock(mutex_);
        for (const ValueTypeMetaData *parent : parents)
        {
            if (parent == nullptr ||
                (parent != any() && !parent->is_opaque_python()))
            {
                throw std::invalid_argument(
                    "opaque Python type parents must be object or opaque Python types");
            }
        }

        const std::string key{name};
        if (opaque_python_cache_.find(key) == nullptr) { refuse_unstaged("an opaque Python type"); }
        bool created = false;
        const ValueTypeMetaData &meta = opaque_python_cache_.intern(key, [&]() {
            created = true;
            ValueTypeMetaData m(
                ValueTypeKind::Any,
                ValueTypeFlags::Hashable | ValueTypeFlags::Equatable |
                    ValueTypeFlags::Comparable,
                store_name_interned(name));
            auto hierarchy = std::make_unique<BundleHierarchyMetaData>();
            hierarchy->local_name = store_name_interned(name);
            hierarchy->parents = parents;
            fix_nominal_ancestry(*hierarchy);
            hierarchy->generation = ++bundle_hierarchy_generation_;
            m.bundle_hierarchy = hierarchy.get();
            bundle_hierarchy_storage_.push_back(std::move(hierarchy));
            return m;
        });
        if (meta.bundle_hierarchy == nullptr ||
            meta.bundle_hierarchy->parents != parents)
        {
            throw std::invalid_argument(
                "opaque Python type is already registered with different parents");
        }
        for (const ValueTypeMetaData *parent : parents)
        {
            if (!created || parent->bundle_hierarchy == nullptr) { continue; }
            parent->bundle_hierarchy->children.push_back(&meta);
            parent->bundle_hierarchy->generation = ++bundle_hierarchy_generation_;
            if (parent->bundle_hierarchy->first_child_generation == 0)
            {
                parent->bundle_hierarchy->first_child_generation =
                    parent->bundle_hierarchy->generation;
            }
        }
        return &meta;
    }

    const ValueTypeMetaData *TypeRegistry::mutable_map(const ValueTypeMetaData *key_type,
                                                       const ValueTypeMetaData *value_type)
    {
        const std::lock_guard lock(mutex_);
        const MapKey key{key_type, value_type};
        const ValueTypeMetaData &meta = mutable_map_cache_.intern(key, [&]() {
            ValueTypeMetaData m(ValueTypeKind::Map,
                                map_flags(key_type, value_type) | ValueTypeFlags::Mutable,
                                store_name_interned(map_label("MutableMap", key_type, value_type)));
            m.key_type     = key_type;
            m.element_type = value_type;
            return m;
        });
        return &meta;
    }

    const ValueTypeMetaData *TypeRegistry::cyclic_buffer(const ValueTypeMetaData *element_type, size_t capacity)
    {
        const std::lock_guard lock(mutex_);
        const SizedKey key{element_type, capacity};
        const ValueTypeMetaData &meta = cyclic_buffer_cache_.intern(key, [&]() {
            ValueTypeMetaData m(ValueTypeKind::CyclicBuffer,
                                ordered_container_flags(element_type),
                                store_name_interned(sized_label("CyclicBuffer", element_type, capacity)));
            m.element_type = element_type;
            m.fixed_size = capacity;
            return m;
        });
        return &meta;
    }

    const ValueTypeMetaData *TypeRegistry::queue(const ValueTypeMetaData *element_type, size_t max_capacity)
    {
        const std::lock_guard lock(mutex_);
        const SizedKey key{element_type, max_capacity};
        const ValueTypeMetaData &meta = queue_cache_.intern(key, [&]() {
            ValueTypeMetaData m(ValueTypeKind::Queue,
                                ordered_container_flags(element_type),
                                store_name_interned(sized_label("Queue", element_type, max_capacity)));
            m.element_type = element_type;
            m.fixed_size = max_capacity;
            return m;
        });
        return &meta;
    }

    const TSValueTypeMetaData *TypeRegistry::signal()
    {
        const std::lock_guard lock(mutex_);
        if (!signal_meta_)
        {
            signal_meta_ = std::make_unique<TSValueTypeMetaData>(
                TSTypeKind::SIGNAL, register_scalar<bool>("bool"), store_name_interned("SIGNAL"));
            populate_ts_schemas(*signal_meta_);
            // Memoized: a name staged in a probe would never be registered
            // again, so the singleton's name is published even there.
            register_ts_alias("SIGNAL", signal_meta_.get(), AliasPublication::Always);
        }
        return signal_meta_.get();
    }

    const TSValueTypeMetaData *TypeRegistry::ts(const ValueTypeMetaData *value_type)
    {
        const std::lock_guard lock(mutex_);
        const TSValueTypeMetaData &meta = ts_cache_.intern(value_type, [&]() {
            TSValueTypeMetaData m(TSTypeKind::TS, value_type,
                                  store_name_interned(unary_label("TS", value_type)));
            populate_ts_schemas(m);
            return m;
        });
        return &meta;
    }

    const TSValueTypeMetaData *TypeRegistry::tss(const ValueTypeMetaData *element_type)
    {
        if (element_type != nullptr && (!element_type->is_hashable() || !element_type->is_equatable()))
        {
            throw std::invalid_argument("TSS element type must be hashable and equatable");
        }
        const std::lock_guard lock(mutex_);
        const TSValueTypeMetaData &meta = tss_cache_.intern(element_type, [&]() {
            TSValueTypeMetaData m(TSTypeKind::TSS, element_type ? set(element_type) : nullptr,
                                  store_name_interned(unary_label("TSS", element_type)));
            populate_ts_schemas(m);
            return m;
        });
        return &meta;
    }

    const TSValueTypeMetaData *TypeRegistry::tsd(const ValueTypeMetaData *key_type, const TSValueTypeMetaData *value_ts)
    {
        if (key_type != nullptr && (!key_type->is_hashable() || !key_type->is_equatable()))
        {
            throw std::invalid_argument("TSD key type must be hashable and equatable");
        }
        const std::lock_guard lock(mutex_);
        const TSDictKey key{key_type, value_ts};
        const TSValueTypeMetaData &meta = tsd_cache_.intern(key, [&]() {
            std::string label{"TSD["};
            label.append(value_label(key_type));
            label.push_back(',');
            label.append(ts_label(value_ts));
            label.push_back(']');
            TSValueTypeMetaData m(TSTypeKind::TSD,
                                  key_type && value_ts ? map(key_type, value_ts->value_schema) : nullptr,
                                  store_name_interned(label));
            m.set_tsd(key_type, value_ts);
            populate_ts_schemas(m);
            return m;
        });
        return &meta;
    }

    const TSValueTypeMetaData *TypeRegistry::tsl(const TSValueTypeMetaData *element_ts, size_t fixed_size)
    {
        const std::lock_guard lock(mutex_);
        const TSListKey key{element_ts, fixed_size};
        const TSValueTypeMetaData &meta = tsl_cache_.intern(key, [&]() {
            std::string label{"TSL["};
            label.append(ts_label(element_ts));
            if (fixed_size != unbounded_tsl_size)
            {
                label.push_back(',');
                label.append(std::to_string(fixed_size));
            }
            label.push_back(']');
            TSValueTypeMetaData m(TSTypeKind::TSL,
                                  element_ts && element_ts->value_schema
                                      ? (fixed_size == unbounded_tsl_size
                                             ? list(element_ts->value_schema)
                                             : fixed_list(element_ts->value_schema, fixed_size))
                                                                         : nullptr,
                                  store_name_interned(label));
            m.set_tsl(element_ts, fixed_size);
            populate_ts_schemas(m);
            return m;
        });
        return &meta;
    }

    const TSValueTypeMetaData *TypeRegistry::tsw(const ValueTypeMetaData *value_type, size_t period, size_t min_period)
    {
        const std::lock_guard lock(mutex_);
        const TSWindowKey key{value_type, false, static_cast<std::int64_t>(period), static_cast<std::int64_t>(min_period)};
        const TSValueTypeMetaData &meta = tsw_cache_.intern(key, [&]() {
            std::string label{"TSW["};
            label.append(value_label(value_type));
            label.push_back(',');
            label.append(std::to_string(period));
            label.push_back(',');
            label.append(std::to_string(min_period));
            label.push_back(']');
            TSValueTypeMetaData m(TSTypeKind::TSW, value_type, store_name_interned(label));
            m.set_tsw_tick(period, min_period);
            populate_ts_schemas(m);
            return m;
        });
        return &meta;
    }

    const TSValueTypeMetaData *TypeRegistry::tsw_duration(const ValueTypeMetaData *value_type,
                                                          TimeDelta time_range,
                                                          TimeDelta min_time_range)
    {
        const std::lock_guard lock(mutex_);
        const TSWindowKey key{value_type, true, time_range.count(), min_time_range.count()};
        const TSValueTypeMetaData &meta = tsw_cache_.intern(key, [&]() {
            std::string label{"TSW["};
            label.append(value_label(value_type));
            label.append(",duration=");
            label.append(std::to_string(time_range.count()));
            label.append(",min=");
            label.append(std::to_string(min_time_range.count()));
            label.push_back(']');
            TSValueTypeMetaData m(TSTypeKind::TSW, value_type, store_name_interned(label));
            m.set_tsw_duration(time_range, min_time_range);
            populate_ts_schemas(m);
            return m;
        });
        return &meta;
    }

    const TSValueTypeMetaData *
    TypeRegistry::un_named_tsb(const std::vector<std::pair<std::string, const TSValueTypeMetaData *>> &fields)
    {
        const std::lock_guard lock(mutex_);
        TSBundleKey ts_key;
        ts_key.fields.reserve(fields.size());
        for (const auto &[field_name, field_type] : fields)
        {
            ts_key.fields.push_back(TSBundleKey::Field{field_name, field_type});
        }
        const TSValueTypeMetaData &meta = tsb_cache_.intern(std::move(ts_key), [&]() {
            std::vector<std::pair<std::string, const ValueTypeMetaData *>> value_fields;
            value_fields.reserve(fields.size());
            for (const auto &[field_name, ts_type] : fields)
            {
                value_fields.emplace_back(field_name, ts_type ? ts_type->value_schema : nullptr);
            }

            std::unique_ptr<TSFieldMetaData[]> stored_fields =
                fields.empty() ? nullptr : std::make_unique<TSFieldMetaData[]>(fields.size());
            for (size_t index = 0; index < fields.size(); ++index)
            {
                stored_fields[index].name = store_name_interned(fields[index].first);
                stored_fields[index].index = index;
                stored_fields[index].type = fields[index].second;
            }
            TSFieldMetaData *fields_ptr = stored_fields ? store_ts_fields(std::move(stored_fields)) : nullptr;

            // Un-named TSB: value-side bundle is the matching un-named Bundle.
            std::string label{"TSB{"};
            for (std::size_t index = 0; index < fields.size(); ++index)
            {
                if (index != 0) { label.append(", "); }
                label.append(fields[index].first);
                label.append(": ");
                label.append(ts_label(fields[index].second));
            }
            label.push_back('}');
            TSValueTypeMetaData m(TSTypeKind::TSB, un_named_bundle(value_fields), store_name_interned(label));
            m.set_tsb(fields_ptr, fields.size(), nullptr, /*wrapped_un_named=*/nullptr);
            populate_ts_schemas(m);
            return m;
        });
        return &meta;
    }

    const TSValueTypeMetaData *
    TypeRegistry::tsb(std::string_view name,
                      const std::vector<std::pair<std::string, const TSValueTypeMetaData *>> &fields)
    {
        const std::lock_guard lock(mutex_);
        if (name.empty())
        {
            throw std::invalid_argument("tsb requires a non-empty name; use un_named_tsb for the structural form");
        }
        const TSValueTypeMetaData *un_named = un_named_tsb(fields);

        // TSB name namespace must be unique: same name with a different
        // field list is a conflict.
        if (const TSValueTypeMetaData *existing = named_tsb(name);
            existing != nullptr && existing->wrapped_un_named_tsb() != un_named)
        {
            throw std::invalid_argument(
                std::string("named tsb '") + std::string(name) +
                "' is already registered with a different schema");
        }

        NamedTSBundleKey key{std::string{name}, un_named};
        if (probing_unlocked())
        {
            // A probe answers a registered TSB with itself, a TSB it already
            // staged under this name with that one, and otherwise stages one
            // over the value Bundle tsb() would choose now, keyed by it.
            const TSValueTypeMetaData *staged = named_tsb_cache_.find(key);
            if (staged == nullptr)
            {
                if (const auto it = probe_ts_names_.find(key.name);
                    it != probe_ts_names_.end() && it->second->is_named_tsb() &&
                    it->second->wrapped_un_named_tsb() == un_named)
                {
                    staged = it->second;
                }
            }
            if (staged == nullptr)
            {
                const ValueTypeMetaData *value = named_tsb_value(name, fields, un_named);
                staged = &probe_tsb_cache_.intern(ProbeTSBundleKey{std::string{name}, value, un_named},
                                                  [&]() { return make_named_tsb(name, value, un_named); });
            }
            register_ts_alias(name, staged);
            return staged;
        }
        const TSValueTypeMetaData &meta = named_tsb_cache_.intern(std::move(key), [&]() {
            return make_named_tsb(name, named_tsb_value(name, fields, un_named), un_named);
        });
        register_ts_alias(name, &meta);
        return &meta;
    }

    const ValueTypeMetaData *
    TypeRegistry::named_tsb_value(std::string_view name,
                                  const std::vector<std::pair<std::string, const TSValueTypeMetaData *>> &fields,
                                  const TSValueTypeMetaData *un_named)
    {
        // The matching named value-side bundle, so the named TSB's value
        // pointer carries the same nominal identity.
        if (const ValueTypeMetaData *named_value_bundle = named_bundle(name); named_value_bundle != nullptr)
        {
            if (named_value_bundle->wrapped_un_named != un_named->value_schema)
            {
                throw std::invalid_argument("named tsb '" + std::string{name} +
                                            "' does not match its existing Bundle value schema");
            }
            return named_value_bundle;
        }
        std::vector<std::pair<std::string, const ValueTypeMetaData *>> value_fields;
        value_fields.reserve(fields.size());
        for (const auto &[field_name, ts_type] : fields)
        {
            value_fields.emplace_back(field_name, ts_type ? ts_type->value_schema : nullptr);
        }
        return bundle(name, value_fields);
    }

    TSValueTypeMetaData TypeRegistry::make_named_tsb(std::string_view name, const ValueTypeMetaData *value,
                                                     const TSValueTypeMetaData *un_named)
    {
        const char *interned_name = store_name_interned(name);
        TSValueTypeMetaData m(TSTypeKind::TSB, value, interned_name);
        // Field array is shared with the un-named twin (no duplication).
        m.set_tsb(un_named->fields(), un_named->field_count(), interned_name, un_named);
        populate_ts_schemas(m);
        return m;
    }

    const TSValueTypeMetaData *TypeRegistry::tsb(const ValueTypeMetaData *bundle_value)
    {
        if (bundle_value == nullptr ||
            bundle_value->try_value_kind() != ValueTypeKind::Bundle ||
            (!bundle_value->is_named_bundle() && !bundle_value->is_un_named_bundle()))
        {
            throw std::invalid_argument(
                "tsb(Bundle) requires a named or structural Bundle value schema");
        }

        std::vector<std::pair<std::string, const TSValueTypeMetaData *>> fields;
        fields.reserve(bundle_value->field_count);
        for (std::size_t index = 0; index < bundle_value->field_count; ++index)
        {
            const ValueFieldMetaData &field = bundle_value->fields[index];
            if (field.name == nullptr || field.type == nullptr)
            {
                throw std::invalid_argument(
                    "tsb(Bundle) requires named fields with concrete scalar schemas");
            }
            fields.emplace_back(field.name, ts(field.type));
        }

        return bundle_value->is_named_bundle() ? tsb(bundle_value->name(), fields)
                                               : un_named_tsb(fields);
    }

    const TSValueTypeMetaData *TypeRegistry::tsb(
        const ValueTypeMetaData *value,
        const std::vector<std::pair<std::string, const TSValueTypeMetaData *>> &fields)
    {
        const std::lock_guard lock(mutex_);
        if (value == nullptr || !value->is_named_bundle())
            throw std::invalid_argument("tsb(Bundle, fields) requires an exact named Bundle schema");
        const auto *structural = un_named_tsb(fields);
        if (structural->value_schema != value->wrapped_un_named)
            throw std::invalid_argument("tsb(Bundle, fields) temporal children do not match exact held fields");
        if (value->bundle_hierarchy == nullptr || value->bundle_hierarchy->ordinary_origin == nullptr)
            return tsb(value->name(), fields);
        const ExactTSBundleKey key{value, structural};
        const TSValueTypeMetaData &meta = exact_tsb_cache_.intern(key, [&]() {
            TSValueTypeMetaData result{TSTypeKind::TSB, value, value->header.label};
            result.set_tsb(structural->fields(), structural->field_count(), value->header.label, structural);
            populate_ts_schemas(result);
            return result;
        });
        return &meta;
    }

    const TSValueTypeMetaData *TypeRegistry::ref(const TSValueTypeMetaData *referenced_ts)
    {
        const std::lock_guard lock(mutex_);
        if (referenced_ts == nullptr)
        {
            throw std::invalid_argument("TypeRegistry::ref requires a referenced time-series schema");
        }
        if (referenced_ts->kind == TSTypeKind::REF)
        {
            return referenced_ts;
        }

        const TSValueTypeMetaData &meta = ref_cache_.intern(referenced_ts, [&]() {
            if (!time_series_reference_meta_)
            {
                // Register the real C++ TimeSeriesReference type so the
                // schema is paired with a proper StoragePlan via
                // ValuePlanFactory. Every REF schema's value_schema /
                // delta_value_schema points at this canonical metadata.
                time_series_reference_meta_ = register_scalar<TimeSeriesReference>("TimeSeriesReference");
            }
            TSValueTypeMetaData m(TSTypeKind::REF, time_series_reference_meta_,
                                  store_name_interned(ts_unary_label("REF", referenced_ts)));
            m.set_ref(referenced_ts);
            populate_ts_schemas(m);
            return m;
        });
        return &meta;
    }

    void TypeRegistry::populate_ts_schemas(TSValueTypeMetaData &meta)
    {
        switch (meta.kind)
        {
            case TSTypeKind::TS:
            case TSTypeKind::SIGNAL:
            case TSTypeKind::REF:
                // REF is conceptually TS<TimeSeriesReference>: the reference
                // token itself is the value. ``value_type`` was set during
                // construction (T for TS, ``bool`` for SIGNAL, the synthetic
                // ``TimeSeriesReference`` atomic for REF).
                meta.value_schema       = meta.value_type;
                meta.delta_value_schema = meta.value_type;
                break;

            case TSTypeKind::TSW:
            {
                // A window's value is its live samples, oldest to newest:
                // a count window holds between zero and ``period`` of them
                // and a duration window as many as its range covers. Both
                // therefore take the dynamic list as value schema, so the
                // borrowed window value and its detached copy have the same
                // extent, equality and hash (hgraph#2163). The period stays
                // on the time-series schema.
                meta.value_schema = list(meta.value_type);
                const auto *removed_sample = un_named_bundle({
                    {"value", meta.value_type}, {"time", register_scalar<DateTime>("datetime")}});
                meta.delta_value_schema = un_named_bundle({
                    {"cleared", register_scalar<bool>("bool")},
                    {"added", list(meta.value_type)}, {"removed", list(removed_sample)},
                    {"replacement", list(removed_sample)}});
                meta.authored_delta_schema = meta.value_type;
                break;
            }

            case TSTypeKind::TSS:
            {
                meta.value_schema = meta.value_type;
                if (meta.value_type != nullptr)
                {
                    const ValueTypeMetaData *element  = meta.value_type->element_type;
                    const ValueTypeMetaData *set_of_t = set(element);
                    meta.delta_value_schema = un_named_bundle({{"added", set_of_t}, {"removed", set_of_t}});
                }
                break;
            }

            case TSTypeKind::TSD:
            {
                meta.value_schema = meta.value_type;
                const ValueTypeMetaData *key = meta.key_type();
                if (const TSValueTypeMetaData *value_ts = meta.element_ts(); key != nullptr && value_ts != nullptr)
                {
                    const ValueTypeMetaData *value_delta = value_ts->delta_value_schema;
                    const ValueTypeMetaData *delta_map   = map(key, value_delta);
                    const ValueTypeMetaData *removed_set = set(key);
                    // An OBSERVED delta is {removed, modified}. "removed" is
                    // a statement of FACT - those keys were removed, so by
                    // definition they were present - and "modified" carries
                    // both new and updated entries. Applying that fact to some
                    // other target is nonetheless lenient: the target need not
                    // hold the key. This is what capture produces and what
                    // replication, replay and the wire codec (RFC 0017) carry.
                    meta.delta_value_schema =
                        un_named_bundle({{"removed", removed_set}, {"modified", delta_map}});
                    // An AUTHORED delta may additionally assert intent about
                    // the target: "removed_strict" carries user-authored
                    // REMOVE keys, which must raise when absent (hgraph's
                    // REMOVE vs REMOVE_IF_EXISTS contract). It exists only for
                    // a user RETURNING a delta, never for reading one: an
                    // observation cannot be strict, because a key it reports as
                    // removed was there by definition. Only the Python dict
                    // conversion produces it.
                    // Authored deltas nest: `{k1: {k2: REMOVE}}` is legal, so
                    // the modified map carries the child's AUTHORED shape.
                    const ValueTypeMetaData *authored_map =
                        map(key, value_ts->authored_delta_schema != nullptr
                                     ? value_ts->authored_delta_schema
                                     : value_delta);
                    meta.authored_delta_schema = un_named_bundle(
                        {{"removed", removed_set}, {"modified", authored_map},
                         {"removed_strict", removed_set}});
                }
                break;
            }

            case TSTypeKind::TSL:
            {
                meta.value_schema = meta.value_type;
                if (const TSValueTypeMetaData *element_ts = meta.element_ts(); element_ts != nullptr)
                {
                    const ValueTypeMetaData *index_type    = register_scalar<Int>("int");
                    const ValueTypeMetaData *element_delta = element_ts->delta_value_schema;
                    const ValueTypeMetaData *element_authored =
                        element_ts->authored_delta_schema != nullptr ? element_ts->authored_delta_schema
                                                                     : element_delta;
                    const ValueTypeMetaData *delta_map = map(index_type, element_delta);
                    const auto *removed = set(index_type);
                    meta.delta_value_schema = un_named_bundle(
                        {{"removed", removed}, {"modified", delta_map}, {"size_modified", index_type}});
                    meta.authored_delta_schema = un_named_bundle(
                        {{"removed", removed}, {"modified", map(index_type, element_authored)},
                         {"size_modified", index_type}});
                }
                break;
            }

            case TSTypeKind::TSB:
            {
                meta.value_schema = meta.value_type;

                std::vector<std::pair<std::string, const ValueTypeMetaData *>> delta_fields;
                delta_fields.reserve(meta.field_count());
                for (size_t i = 0; i < meta.field_count(); ++i)
                {
                    const TSFieldMetaData &field = meta.fields()[i];
                    delta_fields.emplace_back(field.name ? std::string(field.name) : std::string{},
                                              field.type ? field.type->delta_value_schema : nullptr);
                }
                meta.delta_value_schema = un_named_bundle(delta_fields);

                std::vector<std::pair<std::string, const ValueTypeMetaData *>> authored_fields;
                authored_fields.reserve(meta.field_count());
                bool authored_differs = false;
                for (size_t i = 0; i < meta.field_count(); ++i)
                {
                    const TSFieldMetaData   &field    = meta.fields()[i];
                    const ValueTypeMetaData *authored =
                        field.type != nullptr ? field.type->authored_delta_schema : nullptr;
                    if (authored == nullptr) { authored = delta_fields[i].second; }
                    if (authored != delta_fields[i].second) { authored_differs = true; }
                    authored_fields.emplace_back(delta_fields[i].first, authored);
                }
                if (authored_differs) { meta.authored_delta_schema = un_named_bundle(authored_fields); }
                break;
            }

        }

        // Reuse the observed schema when this kind has no separate authored form.
        if (meta.authored_delta_schema == nullptr) { meta.authored_delta_schema = meta.delta_value_schema; }
    }

    bool TypeRegistry::contains_ref(const TSValueTypeMetaData *meta)
    {
        TypeRegistry &registry = instance();
        const std::lock_guard lock(registry.mutex_);
        return contains_ref_unlocked(meta);
    }

    bool TypeRegistry::contains_ref_unlocked(const TSValueTypeMetaData *meta)
    {
        if (!meta)
        {
            return false;
        }

        switch (meta->kind)
        {
            case TSTypeKind::REF: return true;
            case TSTypeKind::TSB:
                for (size_t index = 0; index < meta->field_count(); ++index)
                {
                    if (contains_ref_unlocked(meta->fields()[index].type))
                    {
                        return true;
                    }
                }
                return false;
            case TSTypeKind::TSD:
            case TSTypeKind::TSL: return contains_ref_unlocked(meta->element_ts());
            default: return false;
        }
    }

    const TSValueTypeMetaData *TypeRegistry::value_element_ts(const TSValueTypeMetaData *collection)
    {
        // dereference follows the collection's own reference and recurses into
        // its element, so the dereferenced collection's element is the element
        // with every reference followed.
        const auto *value = dereference(collection);
        if (value == nullptr || (value->kind != TSTypeKind::TSD && value->kind != TSTypeKind::TSL))
        {
            std::string message{"TypeRegistry::value_element_ts requires a TSD or TSL schema"};
            if (collection != nullptr)
            {
                message += ": ";
                message += collection->name();
            }
            throw std::invalid_argument(message);
        }
        const auto *element = value->element_ts();
        if (element == nullptr)
        {
            std::string message{"TypeRegistry::value_element_ts: collection schema has no element"};
            message += ": ";
            message += value->name();
            throw std::invalid_argument(message);
        }
        return element;
    }

    const TSValueTypeMetaData *TypeRegistry::dereference(const TSValueTypeMetaData *meta)
    {
        const std::lock_guard lock(mutex_);
        if (!meta)
        {
            return nullptr;
        }

        if (const auto it = deref_cache_.find(meta); it != deref_cache_.end())
        {
            return it->second;
        }
        if (probing_unlocked())
        {
            // A result computed inside a probe can be staged (a "<name>_deref"
            // TSB), so it is kept for the probe only, never in deref_cache_.
            if (const auto it = probe_deref_cache_.find(meta); it != probe_deref_cache_.end())
            {
                return it->second;
            }
        }

        const TSValueTypeMetaData *result = meta;
        switch (meta->kind)
        {
            case TSTypeKind::REF:
                result = dereference(meta->referenced_ts());
                break;

            case TSTypeKind::TSB:
            {
                if (!contains_ref_unlocked(meta))
                {
                    result = meta;
                    break;
                }

                std::vector<std::pair<std::string, const TSValueTypeMetaData *>> deref_fields;
                deref_fields.reserve(meta->field_count());
                for (size_t index = 0; index < meta->field_count(); ++index)
                {
                    deref_fields.emplace_back(meta->fields()[index].name, dereference(meta->fields()[index].type));
                }

                if (meta->is_un_named_tsb())
                {
                    result = un_named_tsb(deref_fields);
                }
                else
                {
                    std::string deref_name = std::string(meta->bundle_name()) + "_deref";
                    result = tsb(deref_name, deref_fields);
                }
                break;
            }

            case TSTypeKind::TSL:
            {
                const TSValueTypeMetaData *element = dereference(meta->element_ts());
                result = element == meta->element_ts() ? meta : tsl(element, meta->fixed_size());
                break;
            }

            case TSTypeKind::TSD:
            {
                const TSValueTypeMetaData *value_ts = dereference(meta->element_ts());
                result = value_ts == meta->element_ts() ? meta : tsd(meta->key_type(), value_ts);
                break;
            }

            default:
                result = meta;
                break;
        }

        if (probing_unlocked())
        {
            probe_deref_cache_.emplace(meta, result);
            probe_journal_.push_back(ProbeEntry{.kind = ProbeEntry::Kind::Dereference, .deref_key = meta});
            return result;
        }
        deref_cache_[meta] = result;
        return result;
    }
}  // namespace hgraph
