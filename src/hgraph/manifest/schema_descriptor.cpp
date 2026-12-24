#include <hgraph/manifest/released_forms.h>
#include <hgraph/manifest/schema_descriptor.h>

#include <hgraph/types/metadata/ts_value_type_meta_data.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/value_type_meta_data.h>
#include <hgraph/types/static_schema.h>
#include <hgraph/types/temporal.h>
#include <hgraph/types/value/specialized_views.h>
#include <hgraph/types/value/visitor.h>
#include <hgraph/types/wired_fn.h>
#include <hgraph/util/date_time.h>
#include <hgraph/util/scope.h>

#include <fmt/format.h>

#include <algorithm>
#include <cstring>
#include <optional>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace hgraph::manifest
{
    namespace
    {
        // Stable wire enumeration for atomic scalar identity. The numeric
        // values are part of the canonical format — append-only.
        enum class WireAtomic : std::uint8_t
        {
            Unknown = 0,
            Bool = 1,
            Int = 2,
            Float = 3,
            Str = 4,
            Date = 5,
            DateTime = 6,
            TimeDelta = 7,
            Time = 8,
            CivilDateTime = 9,
            Period = 10,
            ZoneId = 11,
            ZonedDateTime = 12,
            InstantRange = 13,
            CivilDateRange = 14,
            InstantRangeSet = 15,
            CivilDateRangeSet = 16,
            ZonedTime = 17,
            Tenor = 18,
        };

        WireAtomic wire_atomic_for(const ValueTypeMetaData *meta)
        {
            if (meta == scalar_descriptor<Bool>::value_meta()) { return WireAtomic::Bool; }
            if (meta == scalar_descriptor<Int>::value_meta()) { return WireAtomic::Int; }
            if (meta == scalar_descriptor<Float>::value_meta()) { return WireAtomic::Float; }
            if (meta == scalar_descriptor<Str>::value_meta()) { return WireAtomic::Str; }
            if (meta == scalar_descriptor<Date>::value_meta()) { return WireAtomic::Date; }
            if (meta == scalar_descriptor<DateTime>::value_meta()) { return WireAtomic::DateTime; }
            if (meta == scalar_descriptor<TimeDelta>::value_meta()) { return WireAtomic::TimeDelta; }
            if (meta == scalar_descriptor<Time>::value_meta()) { return WireAtomic::Time; }
            if (meta == scalar_descriptor<CivilDateTime>::value_meta())
            {
                return WireAtomic::CivilDateTime;
            }
            if (meta == scalar_descriptor<Period>::value_meta()) { return WireAtomic::Period; }
            if (meta == scalar_descriptor<Tenor>::value_meta()) { return WireAtomic::Tenor; }
            if (meta == scalar_descriptor<ZoneId>::value_meta()) { return WireAtomic::ZoneId; }
            if (meta == scalar_descriptor<ZonedTime>::value_meta()) { return WireAtomic::ZonedTime; }
            if (meta == scalar_descriptor<ZonedDateTime>::value_meta())
            {
                return WireAtomic::ZonedDateTime;
            }
            if (meta == scalar_descriptor<InstantRange>::value_meta())
            {
                return WireAtomic::InstantRange;
            }
            if (meta == scalar_descriptor<CivilDateRange>::value_meta())
            {
                return WireAtomic::CivilDateRange;
            }
            if (meta == scalar_descriptor<InstantRangeSet>::value_meta())
            {
                return WireAtomic::InstantRangeSet;
            }
            if (meta == scalar_descriptor<CivilDateRangeSet>::value_meta())
            {
                return WireAtomic::CivilDateRangeSet;
            }
            return WireAtomic::Unknown;
        }

        // Descriptor field tags (value scope).
        constexpr std::uint32_t k_tag_kind = 1;
        constexpr std::uint32_t k_tag_flags = 2;
        constexpr std::uint32_t k_tag_atomic = 3;
        constexpr std::uint32_t k_tag_atomic_name = 4;  // registered scalar without a wire tag
        constexpr std::uint32_t k_tag_element = 5;
        constexpr std::uint32_t k_tag_key = 6;
        constexpr std::uint32_t k_tag_fixed_size = 7;
        constexpr std::uint32_t k_tag_fields = 8;
        constexpr std::uint32_t k_tag_nominal = 9;
        constexpr std::uint32_t k_tag_described = 10;  // alone in its scope: a back-reference

        // Nominal (named-bundle) scope tags.
        constexpr std::uint32_t k_tag_namespace = 1;
        constexpr std::uint32_t k_tag_local_name = 2;
        constexpr std::uint32_t k_tag_generic_arguments = 3;
        constexpr std::uint32_t k_tag_abstract = 4;
        constexpr std::uint32_t k_tag_discriminator = 5;
        constexpr std::uint32_t k_tag_discriminator_value = 6;

        // Field scope tags.
        constexpr std::uint32_t k_tag_field_name = 1;
        constexpr std::uint32_t k_tag_field_enum_value = 2;
        constexpr std::uint32_t k_tag_field_type = 3;

        // Time-series scope tags.
        constexpr std::uint32_t k_ts_tag_kind = 1;
        constexpr std::uint32_t k_ts_tag_value = 2;
        constexpr std::uint32_t k_ts_tag_element = 3;
        constexpr std::uint32_t k_ts_tag_key = 4;
        constexpr std::uint32_t k_ts_tag_fixed_size = 5;
        constexpr std::uint32_t k_ts_tag_fields = 6;
        constexpr std::uint32_t k_ts_tag_bundle_name = 7;
        constexpr std::uint32_t k_ts_tag_window_duration = 8;
        constexpr std::uint32_t k_ts_tag_window_a = 9;
        constexpr std::uint32_t k_ts_tag_window_b = 10;

        void append_string(CanonicalWriter &writer, std::uint32_t tag, const char *text)
        {
            writer.tag(tag);
            writer.string_field(text == nullptr ? std::string_view{} : std::string_view{text});
        }

        // Whether ``owner`` can be reached from the schemas it is built from.
        bool refers_to_itself(const ValueTypeMetaData *owner)
        {
            std::unordered_set<const ValueTypeMetaData *> seen;
            std::vector<const ValueTypeMetaData *>        pending{owner};
            while (!pending.empty())
            {
                const auto *meta = pending.back();
                pending.pop_back();
                const auto visit = [&](const ValueTypeMetaData *next) {
                    if (next != nullptr && seen.insert(next).second) { pending.push_back(next); }
                };
                visit(meta->element_type);
                visit(meta->key_type);
                if (meta->value_kind() != ValueTypeKind::Atomic && meta->fields != nullptr)
                {
                    for (std::size_t i = 0; i < meta->field_count; ++i) { visit(meta->fields[i].type); }
                }
                if (meta->is_named_bundle() && meta->bundle_hierarchy != nullptr)
                {
                    for (const auto *argument : meta->bundle_hierarchy->generic_arguments) { visit(argument); }
                }
                if (seen.contains(owner)) { return true; }
            }
            return false;
        }

        // The self-referring ``Owned`` schemas one descriptor has written, by
        // their order in it. Every recursive edge is an ``Owned`` schema
        // (``TypeRegistry::recursive_bundles``), so writing each of these once
        // ends the walk, and a schema without one keeps its bytes.
        class DescribedOwners
        {
          public:
            // The position ``meta`` was written at, or nothing on its first visit.
            [[nodiscard]] std::optional<std::size_t> written(const ValueTypeMetaData *meta)
            {
                if (!meta->is_owned()) { return std::nullopt; }
                if (const auto found = positions_.find(meta); found != positions_.end()) { return found->second; }
                const bool recursive = refers_to_itself(meta);
                positions_.emplace(meta, recursive ? std::optional{count_++} : std::nullopt);
                return std::nullopt;
            }

          private:
            std::unordered_map<const ValueTypeMetaData *, std::optional<std::size_t>> positions_{};
            std::size_t                                                               count_{0};
        };

        void append_value(CanonicalWriter &writer, const ValueTypeMetaData *meta, DescribedOwners &described)
        {
            CanonicalWriter scope;
            if (meta == nullptr)
            {
                writer.scope(scope);  // empty scope = absent schema
                return;
            }
            if (const auto position = described.written(meta))
            {
                scope.tag(k_tag_described);
                scope.varint(*position);
                writer.scope(scope);
                return;
            }

            const auto kind = meta->value_kind();
            scope.tag(k_tag_kind);
            scope.varint(static_cast<std::uint64_t>(kind));
            scope.tag(k_tag_flags);
            scope.varint(descriptor_flags(meta->flags));

            if (kind == ValueTypeKind::Atomic)
            {
                const auto atomic = wire_atomic_for(meta);
                scope.tag(k_tag_atomic);
                scope.varint(static_cast<std::uint64_t>(atomic));
                if (atomic == WireAtomic::Unknown)
                {
                    // Registered (extension/python) scalar: nominal identity by
                    // registered name, following the named-bundle rule.
                    append_string(scope, k_tag_atomic_name, meta->header.label);
                }
                if (has_flag(meta->flags, ValueTypeFlags::Enum) && meta->fields != nullptr)
                {
                    scope.tag(k_tag_fields);
                    scope.varint(meta->field_count);
                    for (std::size_t i = 0; i < meta->field_count; ++i)
                    {
                        const auto &field = meta->fields[i];
                        CanonicalWriter field_scope;
                        append_string(field_scope, k_tag_field_name, field.name);
                        field_scope.tag(k_tag_field_enum_value);
                        field_scope.svarint(field.enum_value);
                        scope.scope(field_scope);
                    }
                }
            }

            if (meta->element_type != nullptr)
            {
                scope.tag(k_tag_element);
                append_value(scope, meta->element_type, described);
            }
            if (meta->key_type != nullptr)
            {
                scope.tag(k_tag_key);
                append_value(scope, meta->key_type, described);
            }
            // A typed frame has no fixed size, and its descriptor writes one of
            // zero: while ``Frame`` shared ``FixedEmpty``'s bit a frame read here
            // as a fixed empty List, and stored descriptors hold that. See
            // ``descriptor_flags``.
            if (meta->is_fixed_size() || has_flag(meta->flags, ValueTypeFlags::Frame))
            {
                scope.tag(k_tag_fixed_size);
                scope.varint(meta->fixed_size);
            }
            if (kind != ValueTypeKind::Atomic && meta->fields != nullptr && meta->field_count != 0)
            {
                scope.tag(k_tag_fields);
                scope.varint(meta->field_count);
                for (std::size_t i = 0; i < meta->field_count; ++i)
                {
                    const auto &field = meta->fields[i];
                    CanonicalWriter field_scope;
                    if (field.name != nullptr)
                    {
                        append_string(field_scope, k_tag_field_name, field.name);
                    }
                    field_scope.tag(k_tag_field_type);
                    append_value(field_scope, field.type, described);
                    scope.scope(field_scope);
                }
            }
            if (meta->is_named_bundle() && meta->bundle_hierarchy != nullptr)
            {
                const auto &nominal = *meta->bundle_hierarchy;
                CanonicalWriter nominal_scope;
                const std::string released = TypeRegistry::instance().released_name(meta->name());
                if (released == meta->name())
                {
                    append_string(nominal_scope, k_tag_namespace, nominal.namespace_name);
                    append_string(nominal_scope, k_tag_local_name, nominal.local_name);
                }
                else
                {
                    // Split as ``TypeRegistry::bundle(name, fields)`` split it.
                    const auto separator = released.rfind("::");
                    const bool qualified = separator != std::string::npos;
                    append_string(nominal_scope, k_tag_namespace,
                                  qualified ? released.substr(0, separator).c_str() : nullptr);
                    append_string(nominal_scope, k_tag_local_name,
                                  qualified ? released.c_str() + separator + 2 : released.c_str());
                }
                if (!nominal.generic_arguments.empty())
                {
                    nominal_scope.tag(k_tag_generic_arguments);
                    nominal_scope.varint(nominal.generic_arguments.size());
                    for (const auto *argument : nominal.generic_arguments)
                    {
                        append_value(nominal_scope, argument, described);
                    }
                }
                if (nominal.is_abstract)
                {
                    nominal_scope.tag(k_tag_abstract);
                    nominal_scope.varint(1);
                }
                append_string(nominal_scope, k_tag_discriminator, nominal.discriminator);
                if (nominal.discriminator_value != nullptr)
                {
                    // By default this is the registered name, so it is renamed with it.
                    append_string(nominal_scope, k_tag_discriminator_value,
                                  meta->name() == nominal.discriminator_value ? released.c_str()
                                                                              : nominal.discriminator_value);
                }
                scope.tag(k_tag_nominal);
                scope.scope(nominal_scope);
            }

            writer.scope(scope);
        }
    }  // namespace

    void append_value_descriptor(CanonicalWriter &writer, const ValueTypeMetaData *meta)
    {
        DescribedOwners described;
        append_value(writer, meta, described);
    }

    void append_ts_descriptor(CanonicalWriter &writer, const TSValueTypeMetaData *meta)
    {
        CanonicalWriter scope;
        if (meta == nullptr)
        {
            writer.scope(scope);
            return;
        }

        scope.tag(k_ts_tag_kind);
        scope.varint(static_cast<std::uint64_t>(meta->kind));

        switch (meta->kind)
        {
        case TSTypeKind::TS:
        case TSTypeKind::TSS:
            scope.tag(k_ts_tag_value);
            append_value_descriptor(scope, meta->value_type);
            break;
        case TSTypeKind::TSD:
            scope.tag(k_ts_tag_key);
            append_value_descriptor(scope, meta->data.tsd.key_type);
            scope.tag(k_ts_tag_element);
            append_ts_descriptor(scope, meta->data.tsd.value_ts);
            break;
        case TSTypeKind::TSL:
            scope.tag(k_ts_tag_element);
            append_ts_descriptor(scope, meta->data.tsl.element_ts);
            if (meta->data.tsl.fixed_size != unbounded_tsl_size)
            {
                scope.tag(k_ts_tag_fixed_size);
                scope.varint(meta->data.tsl.fixed_size);
            }
            break;
        case TSTypeKind::TSW: {
            scope.tag(k_ts_tag_value);
            append_value_descriptor(scope, meta->value_type);
            const auto &window = meta->data.tsw;
            scope.tag(k_ts_tag_window_duration);
            scope.varint(window.is_duration_based ? 1u : 0u);
            scope.tag(k_ts_tag_window_a);
            if (window.is_duration_based)
            {
                scope.svarint(window.window.duration.time_range.count());
            }
            else
            {
                scope.varint(window.window.tick.period);
            }
            scope.tag(k_ts_tag_window_b);
            if (window.is_duration_based)
            {
                scope.svarint(window.window.duration.min_time_range.count());
            }
            else
            {
                scope.varint(window.window.tick.min_period);
            }
            break;
        }
        case TSTypeKind::TSB: {
            const auto &bundle = meta->data.tsb;
            if (bundle.bundle_name != nullptr)
            {
                // The name earlier releases signed, where it has changed since.
                append_string(scope, k_ts_tag_bundle_name,
                              TypeRegistry::instance().released_name(bundle.bundle_name).c_str());
            }
            scope.tag(k_ts_tag_fields);
            scope.varint(bundle.field_count);
            for (std::size_t i = 0; i < bundle.field_count; ++i)
            {
                const auto &field = bundle.fields[i];
                CanonicalWriter field_scope;
                append_string(field_scope, k_tag_field_name, field.name);
                field_scope.tag(k_tag_field_type);
                append_ts_descriptor(field_scope, field.type);
                scope.scope(field_scope);
            }
            break;
        }
        case TSTypeKind::REF:
            scope.tag(k_ts_tag_element);
            append_ts_descriptor(scope, meta->data.ref.referenced_ts);
            break;
        case TSTypeKind::SIGNAL:
            break;
        }

        writer.scope(scope);
    }

    std::vector<std::byte> value_descriptor(const ValueTypeMetaData *meta)
    {
        CanonicalWriter writer;
        append_value_descriptor(writer, meta);
        return writer.take();
    }

    std::vector<std::byte> ts_descriptor(const TSValueTypeMetaData *meta)
    {
        CanonicalWriter writer;
        append_ts_descriptor(writer, meta);
        return writer.take();
    }

    namespace
    {
        bool scalar_encodable(const ValueTypeMetaData *meta, std::string *reason,
                              std::unordered_set<const ValueTypeMetaData *> &visited)
        {
            if (meta == nullptr)
            {
                if (reason != nullptr) { *reason = "value has no schema"; }
                return false;
            }
            // An ``Owned`` schema already being checked adds nothing of its own.
            if (meta->is_owned() && !visited.insert(meta).second) { return true; }
            const auto kind = meta->try_value_kind();
            if (!kind.has_value())
            {
                if (reason != nullptr) { *reason = "value kind is not a manifest value kind"; }
                return false;
            }
            switch (*kind)
            {
            case ValueTypeKind::Atomic: {
                if (has_flag(meta->flags, ValueTypeFlags::Enum)) { return true; }
                if (wire_atomic_for(meta) != WireAtomic::Unknown) { return true; }
                // Wired callables encode as registered identity; anonymous ones
                // are refused per VALUE at encode time (the schema alone cannot
                // tell).
                if (meta == scalar_descriptor<WiredFn>::value_meta()) { return true; }
                if (reason != nullptr)
                {
                    *reason = fmt::format(
                        "scalar type '{}' has no canonical manifest encoding",
                        meta->name());
                }
                return false;
            }
            case ValueTypeKind::Tuple:
            case ValueTypeKind::Bundle: {
                for (std::size_t i = 0; i < meta->field_count; ++i)
                {
                    if (!scalar_encodable(meta->fields[i].type, reason, visited)) { return false; }
                }
                return true;
            }
            case ValueTypeKind::List:
            case ValueTypeKind::Set:
            case ValueTypeKind::Optional:  // as its payload is (RFC 0050)
                return scalar_encodable(meta->element_type, reason, visited);
            case ValueTypeKind::Map:
                return scalar_encodable(meta->key_type, reason, visited) &&
                       scalar_encodable(meta->element_type, reason, visited);
            case ValueTypeKind::CyclicBuffer:
            case ValueTypeKind::Queue:
            case ValueTypeKind::Any:
                if (reason != nullptr)
                {
                    *reason = fmt::format(
                        "value kind of '{}' has no canonical manifest encoding (runtime container)",
                        meta->name());
                }
                return false;
            }
            return false;
        }
    }  // namespace

    bool manifest_scalar_encodable(const ValueTypeMetaData *meta, std::string *reason)
    {
        std::unordered_set<const ValueTypeMetaData *> visited;
        return scalar_encodable(meta, reason, visited);
    }

    namespace
    {
        // Explicitly bounded byte-wise ordering. The defaulted vector<byte>
        // three-way compare trips gcc-14's -Wstringop-overread (a memcmp
        // bound it cannot prove below PTRDIFF_MAX); the min() bound here is
        // provable and the ordering is identical.
        bool canonical_bytes_less(const std::vector<std::byte> &lhs,
                                  const std::vector<std::byte> &rhs)
        {
            const std::size_t common = std::min(lhs.size(), rhs.size());
            const int compared =
                common == 0 ? 0 : std::memcmp(lhs.data(), rhs.data(), common);
            if (compared != 0) { return compared < 0; }
            return lhs.size() < rhs.size();
        }

        void encode_instant_bound(CanonicalWriter &writer, const Instant &value)
        {
            writer.svarint(value.time_since_epoch().count());
        }

        void encode_civil_date_bound(CanonicalWriter &writer, const CivilDate &value)
        {
            writer.svarint(
                static_cast<std::int64_t>(std::chrono::sys_days{value}.time_since_epoch().count()));
        }

        // Canonical range form: one state byte derived from the public
        // predicates, then the bounds that exist.
        template <typename T, typename BoundEncoder>
        void encode_range(CanonicalWriter &writer, const TimeRange<T> &range,
                          BoundEncoder &&encode_bound)
        {
            std::uint64_t state = 0;
            if (range.empty()) { state |= 1u << 0; }
            if (range.lower_unbounded()) { state |= 1u << 1; }
            if (range.upper_unbounded()) { state |= 1u << 2; }
            if (range.lower_boundary() == Boundary::Closed) { state |= 1u << 3; }
            if (range.upper_boundary() == Boundary::Closed) { state |= 1u << 4; }
            writer.varint(state);
            if (const auto start = range.start(); start.has_value())
            {
                encode_bound(writer, *start);
            }
            if (const auto end = range.end(); end.has_value()) { encode_bound(writer, *end); }
        }

        void encode_atomic(CanonicalWriter &writer, const ValueView &value,
                           const ValueTypeMetaData *meta)
        {
            if (has_flag(meta->flags, ValueTypeFlags::Enum))
            {
                writer.svarint(value.checked_as<Int>());
                return;
            }
            if (meta == scalar_descriptor<WiredFn>::value_meta())
            {
                // A wired callable is an implementation reference, not a
                // value: its manifest form is the REGISTERED identity it was
                // derived from. An anonymous callable has none and makes the
                // graph non-manifestable (RFC 0022: core does not infer
                // identity from a function address or RTTI name); NodeManifestOps
                // (stage 2) supersedes this with authored descriptors.
                const auto &fn = value.checked_as<WiredFn>();
                if (fn.lifted != nullptr && fn.lifted->name != nullptr)
                {
                    writer.varint(1);
                    writer.string_field(fn.lifted->name);
                    return;
                }
                if (!fn.operator_name.empty())
                {
                    writer.varint(2);
                    writer.string_field(fn.operator_name);
                    return;
                }
                throw UnsupportedManifestValue(
                    "anonymous wired callable has no registered implementation identity");
            }
            switch (wire_atomic_for(meta))
            {
            case WireAtomic::Bool: writer.varint(value.checked_as<Bool>() ? 1u : 0u); return;
            case WireAtomic::Int: writer.svarint(value.checked_as<Int>()); return;
            case WireAtomic::Float: writer.fixed_double(value.checked_as<Float>()); return;
            case WireAtomic::Str: writer.string_field(value.checked_as<Str>()); return;
            case WireAtomic::Date: {
                const auto date = value.checked_as<Date>();
                writer.svarint(static_cast<std::int64_t>(
                    std::chrono::sys_days{date}.time_since_epoch().count()));
                return;
            }
            case WireAtomic::DateTime:
                writer.svarint(value.checked_as<DateTime>().time_since_epoch().count());
                return;
            case WireAtomic::TimeDelta:
                writer.svarint(value.checked_as<TimeDelta>().count());
                return;
            case WireAtomic::Time:
                writer.svarint(value.checked_as<Time>().microseconds);
                return;
            case WireAtomic::CivilDateTime:
                writer.svarint(value.checked_as<CivilDateTime>().epoch_microseconds());
                return;
            case WireAtomic::Period: {
                const auto &period = value.checked_as<Period>();
                writer.svarint(period.total_months());
                writer.svarint(period.days());
                return;
            }
            case WireAtomic::Tenor: {
                const auto &tenor = value.checked_as<Tenor>();
                writer.varint(tenor.is_business() ? 1 : 0);
                if (tenor.is_business()) { writer.svarint(tenor.business()); }
                else { writer.svarint(tenor.months()); writer.svarint(tenor.days()); }
                return;
            }
            case WireAtomic::ZoneId: {
                // Identity by IANA name; the slot/generation payload is
                // process-local. An invalid/default zone encodes empty.
                const auto &zone = value.checked_as<ZoneId>();
                writer.string_field(zone.valid() ? zone.name() : std::string_view{});
                return;
            }
            case WireAtomic::ZonedTime: {
                const auto &zoned = value.checked_as<ZonedTime>();
                writer.svarint(zoned.time().microseconds);
                writer.string_field(zoned.zone().valid() ? zoned.zone().name() : std::string_view{});
                return;
            }
            case WireAtomic::ZonedDateTime: {
                const auto &zoned = value.checked_as<ZonedDateTime>();
                writer.svarint(zoned.instant().time_since_epoch().count());
                writer.string_field(zoned.zone().valid() ? zoned.zone().name()
                                                         : std::string_view{});
                writer.svarint(zoned.offset_seconds());
                return;
            }
            case WireAtomic::InstantRange:
                encode_range(writer, value.checked_as<InstantRange>(), encode_instant_bound);
                return;
            case WireAtomic::CivilDateRange:
                encode_range(writer, value.checked_as<CivilDateRange>(), encode_civil_date_bound);
                return;
            case WireAtomic::InstantRangeSet: {
                const auto &ranges = value.checked_as<InstantRangeSet>();
                writer.varint(ranges.size());
                for (const auto &range : ranges)
                {
                    encode_range(writer, range, encode_instant_bound);
                }
                return;
            }
            case WireAtomic::CivilDateRangeSet: {
                const auto &ranges = value.checked_as<CivilDateRangeSet>();
                writer.varint(ranges.size());
                for (const auto &range : ranges)
                {
                    encode_range(writer, range, encode_civil_date_bound);
                }
                return;
            }
            default:
                throw UnsupportedManifestValue(fmt::format(
                    "scalar type '{}' has no canonical manifest encoding", meta->name()));
            }
        }

        // Written before the size of a tuple, bundle or list with an unset
        // part. No size reaches it, so a complete value keeps the bytes it was
        // written with before unset parts had an encoding.
        constexpr std::uint64_t k_unset_parts_follow = ~std::uint64_t{0};

        void encode_indexed(CanonicalWriter &writer, const IndexedValueView &value)
        {
            const std::size_t size = value.size();
            std::vector<std::byte> present((size + 7) / 8);
            bool complete = true;
            for (std::size_t i = 0; i < size; ++i)
            {
                if (value.at(i).valid()) { present[i / 8] |= std::byte{1} << (i % 8); }
                else { complete = false; }
            }
            if (!complete) { writer.varint(k_unset_parts_follow); }
            writer.varint(size);
            if (!complete) { writer.bytes_field(present); }
            for (std::size_t i = 0; i < size; ++i)
            {
                if (const auto part = value.at(i); part.valid()) { encode_manifest_scalar(writer, part); }
            }
        }

        thread_local const ReleasedFormsScope *g_released_forms = nullptr;
        thread_local ReleasedSigningScope     *g_signing = nullptr;

        [[nodiscard]] std::string released_form_key(const ValueTypeMetaData *schema, std::string_view present)
        {
            std::string key{reinterpret_cast<const char *>(&schema), sizeof(schema)};
            return key.append(present);
        }

        [[nodiscard]] std::string signed_bytes(const ValueView &value)
        {
            CanonicalWriter writer;
            encode_manifest_scalar(writer, value);
            return {reinterpret_cast<const char *>(writer.bytes().data()), writer.size()};
        }
    }  // namespace

    void ReleasedForms::add(const ValueView &present, const ValueView &released)
    {
        add(present.schema(), signed_form(present), signed_form(released));
    }

    void ReleasedForms::add(const ValueTypeMetaData *schema, const std::optional<std::string> &present,
                            const std::optional<std::string> &released)
    {
        if (!present.has_value() || !released.has_value()) { return; }
        forms_.try_emplace(released_form_key(schema, *present), *released);
        schemas_.insert(schema);
    }

    std::optional<std::string> ReleasedForms::signed_form(const ValueView &value)
    {
        return fallback_on_exception(std::optional<std::string>{}, [&] { return std::optional{signed_bytes(value)}; });
    }

    void ReleasedForms::add_duration(std::int64_t present, std::int64_t released)
    {
        durations_.emplace_back(present, released);
        const Value now{TimeDelta{present}};
        const Value before{TimeDelta{released}};
        add(now.view(), before.view());
    }

    void ReleasedForms::merge(const ReleasedForms &other)
    {
        for (const auto &[key, form] : other.forms_) { forms_.try_emplace(key, form); }
        schemas_.insert(other.schemas_.begin(), other.schemas_.end());
        durations_.insert(durations_.end(), other.durations_.begin(), other.durations_.end());
    }

    const std::string *ReleasedForms::find(const ValueTypeMetaData *schema, std::string_view present) const
    {
        const auto form = forms_.find(released_form_key(schema, present));
        return form == forms_.end() ? nullptr : &form->second;
    }

    ReleasedFormsScope::ReleasedFormsScope(const ReleasedForms &forms) noexcept
        : forms_(forms), enclosing_(g_released_forms)
    {
        if (!forms.empty()) { g_released_forms = this; }
    }

    ReleasedFormsScope::~ReleasedFormsScope() { g_released_forms = enclosing_; }

    const ReleasedFormsScope *active_released_forms() noexcept { return g_released_forms; }

    ReleasedSigningScope::ReleasedSigningScope(bool released) noexcept
        : enclosing_(std::exchange(g_signing, this)), released_(released)
    {
    }

    ReleasedSigningScope::~ReleasedSigningScope() { g_signing = enclosing_; }

    bool sign_as_released() noexcept
    {
        if (g_signing == nullptr) { return false; }
        g_signing->differs_ = true;
        return g_signing->released_;
    }

    void encode_manifest_scalar(CanonicalWriter &writer, const ValueView &value)
    {
        if (g_signing != nullptr && g_signing->released())
        {
            std::optional<std::string> present;
            for (const auto *scope = g_released_forms; scope != nullptr; scope = scope->enclosing())
            {
                const auto &forms = scope->forms();
                if (!forms.covers(value.schema())) { continue; }
                if (!present.has_value())
                {
                    auto      *signing = std::exchange(g_signing, nullptr);
                    const auto resume = make_scope_exit([&]() noexcept { g_signing = signing; });
                    present = signed_bytes(value);
                }
                if (const auto *form = forms.find(value.schema(), *present); form != nullptr)
                {
                    if (*form == *present)
                    {
                        // It was read alike here, which says nothing of the
                        // call around this one: that may have read it first.
                        const auto *innermost = std::exchange(g_released_forms, scope->enclosing());
                        const auto  restore = make_scope_exit([&]() noexcept { g_released_forms = innermost; });
                        encode_manifest_scalar(writer, value);
                        return;
                    }
                    writer.append(std::as_bytes(std::span{form->data(), form->size()}));
                    return;
                }
            }
        }
        visit(
            value,
            [&](const AtomicView &atomic) { encode_atomic(writer, atomic, atomic.schema()); },
            [&](const TupleView &tuple) { encode_indexed(writer, tuple); },
            [&](const BundleView &bundle) { encode_indexed(writer, bundle); },
            [&](const ListView &list) { encode_indexed(writer, list); },
            [&](const SetView &set) {
                std::vector<std::vector<std::byte>> encoded;
                encoded.reserve(set.size());
                for (const auto element : set.elements())
                {
                    CanonicalWriter element_writer;
                    encode_manifest_scalar(element_writer, element);
                    encoded.push_back(element_writer.take());
                }
                std::sort(encoded.begin(), encoded.end(), canonical_bytes_less);
                writer.varint(encoded.size());
                for (const auto &bytes : encoded) { writer.bytes_field(bytes); }
            },
            [&](const MapView &map) {
                std::vector<std::pair<std::vector<std::byte>, std::vector<std::byte>>> encoded;
                encoded.reserve(map.size());
                for (const auto &[key, mapped] : map.entries())
                {
                    CanonicalWriter key_writer;
                    encode_manifest_scalar(key_writer, key);
                    // An unset value is an empty field; no value encodes to
                    // nothing.
                    CanonicalWriter value_writer;
                    if (mapped.valid()) { encode_manifest_scalar(value_writer, mapped); }
                    encoded.emplace_back(key_writer.take(), value_writer.take());
                }
                std::sort(encoded.begin(), encoded.end(),
                          [](const auto &lhs, const auto &rhs) {
                              return canonical_bytes_less(lhs.first, rhs.first);
                          });
                writer.varint(encoded.size());
                for (const auto &[key_bytes, value_bytes] : encoded)
                {
                    writer.bytes_field(key_bytes);
                    writer.bytes_field(value_bytes);
                }
            },
            // An Optional (RFC 0050): whether it holds a payload, and then
            // the payload's own encoding when it does.
            [&](const OptionalView &optional) {
                writer.varint(optional.has_value() ? 1 : 0);
                if (optional.has_value()) { encode_manifest_scalar(writer, optional.value()); }
            },
            [&](const CyclicBufferView &) -> void {
                throw UnsupportedManifestValue(
                    "cyclic-buffer values have no canonical manifest encoding");
            },
            [&](const QueueView &) -> void {
                throw UnsupportedManifestValue(
                    "queue values have no canonical manifest encoding");
            });
    }
}  // namespace hgraph::manifest
