#include <hgraph/types/time_series/endpoint_schema.h>

#include "../detail/field_pairing.h"

#include <ankerl/unordered_dense.h>
#include <algorithm>
#include <optional>
#include <string_view>

#include <hgraph/types/metadata/type_registry.h>

#include <stdexcept>
#include <string_view>
#include <utility>

namespace hgraph
{
    namespace
    {
        [[nodiscard]] const TSValueTypeMetaData *child_schema_at(const TSValueTypeMetaData &schema,
                                                                 std::size_t                index)
        {
            switch (schema.kind)
            {
                case TSTypeKind::TSB:
                    if (index >= schema.field_count())
                    {
                        throw std::out_of_range("TSEndpointSchema child index is out of range for TSB");
                    }
                    return schema.fields()[index].type;

                case TSTypeKind::TSL:
                    if (schema.is_unbounded_tsl())
                    {
                        if (index != 0)
                        {
                            throw std::out_of_range(
                                "TSEndpointSchema child index is out of range for dynamic TSL");
                        }
                        return schema.element_ts();
                    }
                    if (index >= schema.fixed_size())
                    {
                        throw std::out_of_range("TSEndpointSchema child index is out of range for TSL");
                    }
                    return schema.element_ts();

                case TSTypeKind::TSD:
                    if (index != 0)
                    {
                        throw std::out_of_range("TSEndpointSchema child index is out of range for TSD");
                    }
                    return schema.element_ts();

                default:
                    throw std::invalid_argument(
                        "TSEndpointSchema non-peered annotations require TSB, fixed TSL, or TSD");
            }
        }

        [[nodiscard]] std::size_t non_peered_child_count(const TSValueTypeMetaData &schema)
        {
            switch (schema.kind)
            {
                case TSTypeKind::TSB:
                    return schema.field_count();

                case TSTypeKind::TSL:
                    return schema.is_unbounded_tsl() ? 1 : schema.fixed_size();

                case TSTypeKind::TSD:
                    return 1;

                default:
                    throw std::invalid_argument(
                        "TSEndpointSchema non-peered annotations require TSB, fixed TSL, or TSD");
            }
        }

        void validate_schema(const TSValueTypeMetaData *schema, const char *what)
        {
            if (schema == nullptr) { throw std::invalid_argument(what); }
        }

        void validate_non_peered_children(const TSValueTypeMetaData           &schema,
                                          const std::vector<TSEndpointSchema> &children)
        {
            const auto expected = non_peered_child_count(schema);
            if (children.size() != expected)
            {
                throw std::invalid_argument("TSEndpointSchema non-peered annotation has the wrong child count");
            }

            for (std::size_t index = 0; index < children.size(); ++index)
            {
                const auto *expected_schema = child_schema_at(schema, index);
                const auto *actual_schema   = children[index].schema();
                if (!time_series_schema_equivalent(expected_schema, actual_schema))
                {
                    throw std::invalid_argument(
                        "TSEndpointSchema child annotation schema does not match the parent schema");
                }
            }
        }
    }  // namespace

    const ValueTypeMetaData *value_schema_without_storage(const ValueTypeMetaData *schema) noexcept
    {
        // A loop, not one unwrap: a storage category may sit over another, and
        // every layer is invisible to the type system.
        while (schema != nullptr && schema->is_indirect() && schema->element_type != nullptr)
        {
            schema = schema->element_type;
        }
        return schema;
    }

    bool value_schema_is_shared(const ValueTypeMetaData *schema) noexcept
    {
        for (; schema != nullptr && schema->is_indirect(); schema = schema->element_type)
        {
            if (schema->is_shared()) { return true; }
        }
        return false;
    }

    bool value_schemas_match_without_owners(const ValueTypeMetaData *lhs, const ValueTypeMetaData *rhs) noexcept
    {
        const auto strip_owners = [](const ValueTypeMetaData *schema) {
            while (schema != nullptr && schema->is_owned() && schema->element_type != nullptr)
            {
                schema = schema->element_type;
            }
            return schema;
        };
        lhs = strip_owners(lhs);
        rhs = strip_owners(rhs);
        if (lhs == rhs) { return lhs != nullptr; }
        if (lhs == nullptr || rhs == nullptr || lhs->is_shared() || rhs->is_shared()) { return false; }

        // The flags that say which container it is. The others (hashable,
        // trivially copyable, ...) follow from the elements.
        constexpr ValueTypeFlags shape_flags[] = {
            ValueTypeFlags::VariadicTuple, ValueTypeFlags::Mutable,    ValueTypeFlags::Nullable,
            ValueTypeFlags::ShapedArray,   ValueTypeFlags::FixedEmpty, ValueTypeFlags::Frame,
        };
        const auto kind = lhs->try_value_kind();
        if (kind != rhs->try_value_kind() || lhs->fixed_size != rhs->fixed_size ||
            lhs->field_count != rhs->field_count ||
            !std::ranges::all_of(shape_flags, [&](ValueTypeFlags flag) { return lhs->has(flag) == rhs->has(flag); }))
        {
            return false;
        }

        if (kind == ValueTypeKind::List || kind == ValueTypeKind::Set)
        {
            return value_schemas_match_without_owners(lhs->element_type, rhs->element_type);
        }
        if (kind == ValueTypeKind::Map)
        {
            return value_schemas_match_without_owners(lhs->key_type, rhs->key_type) &&
                   value_schemas_match_without_owners(lhs->element_type, rhs->element_type);
        }
        if (kind == ValueTypeKind::Bundle && lhs->is_named_bundle() && rhs->is_named_bundle())
        {
            // Two instances of one generic bundle. The arguments decide the
            // fields, and a recursive bundle's fields lead back to itself.
            const auto origin = [](const ValueTypeMetaData *schema) {
                const std::string_view name = schema->name();
                return name.substr(0, name.find('['));
            };
            const auto &lhs_arguments = lhs->bundle_generic_arguments();
            const auto &rhs_arguments = rhs->bundle_generic_arguments();
            return !lhs_arguments.empty() && origin(lhs) == origin(rhs) &&
                   lhs->bundle_hierarchy->ordinary_origin == nullptr &&
                   rhs->bundle_hierarchy->ordinary_origin == nullptr &&
                   std::ranges::equal(lhs_arguments, rhs_arguments, value_schemas_match_without_owners);
        }
        if (kind == ValueTypeKind::Tuple || (kind == ValueTypeKind::Bundle && lhs->is_un_named_bundle() &&
                                             rhs->is_un_named_bundle()))
        {
            for (std::size_t index = 0; index < lhs->field_count; ++index)
            {
                const auto &l = lhs->fields[index];
                const auto &r = rhs->fields[index];
                const std::string_view lname = l.name != nullptr ? std::string_view{l.name} : std::string_view{};
                const std::string_view rname = r.name != nullptr ? std::string_view{r.name} : std::string_view{};
                if (lname != rname || !value_schemas_match_without_owners(l.type, r.type)) { return false; }
            }
            return true;
        }
        return false;
    }

    bool time_series_value_equivalent(const TSValueTypeMetaData *lhs, const TSValueTypeMetaData *rhs)
    {
        auto &registry = TypeRegistry::instance();
        return time_series_schema_equivalent(registry.dereference(lhs), registry.dereference(rhs));
    }

    bool time_series_bundle_names_conflict(const TSValueTypeMetaData *lhs, const TSValueTypeMetaData *rhs)
    {
        const auto strip = [](const TSValueTypeMetaData *schema) {
            return TypeRegistry::instance().dereference(schema);
        };
        lhs = strip(lhs);
        rhs = strip(rhs);
        if (lhs == nullptr || rhs == nullptr || lhs == rhs || lhs->kind != rhs->kind) { return false; }
        switch (lhs->kind)
        {
            case TSTypeKind::TSB:
            {
                if (lhs->is_named_tsb() && rhs->is_named_tsb())
                {
                    const std::string_view lname = lhs->bundle_name() != nullptr ? lhs->bundle_name() : "";
                    const std::string_view rname = rhs->bundle_name() != nullptr ? rhs->bundle_name() : "";
                    if (lname != rname) { return true; }
                }
                // Fields pair by name: at the same index when the order agrees,
                // else through a name index built once (never a scan per field).
                const auto field_name = [](const TSFieldMetaData &field) {
                    return std::string_view{field.name != nullptr ? field.name : ""};
                };
                std::optional<ankerl::unordered_dense::map<std::string_view, std::size_t>> by_name;
                for (std::size_t i = 0; i < lhs->field_count(); ++i)
                {
                    const TSFieldMetaData &field = lhs->fields()[i];
                    const TSFieldMetaData *other = nullptr;
                    if (i < rhs->field_count() && field_name(rhs->fields()[i]) == field_name(field))
                    {
                        other = &rhs->fields()[i];
                    }
                    else
                    {
                        if (!by_name)
                        {
                            by_name.emplace();
                            for (std::size_t j = 0; j < rhs->field_count(); ++j) { by_name->emplace(field_name(rhs->fields()[j]), j); }
                        }
                        if (const auto found = by_name->find(field_name(field)); found != by_name->end())
                        {
                            other = &rhs->fields()[found->second];
                        }
                    }
                    if (other != nullptr && time_series_bundle_names_conflict(field.type, other->type)) { return true; }
                }
                return false;
            }
            case TSTypeKind::TSL:
            case TSTypeKind::TSD:
                return time_series_bundle_names_conflict(lhs->element_ts(), rhs->element_ts());
            default: return false;
        }
    }

    bool time_series_reorders_bundle_fields(const TSValueTypeMetaData *source,
                                            const TSValueTypeMetaData *declared) noexcept
    {
        const auto follow = [](const TSValueTypeMetaData *schema) noexcept {
            while (schema != nullptr && schema->kind == TSTypeKind::REF) { schema = schema->referenced_ts(); }
            return schema;
        };
        source   = follow(source);
        declared = follow(declared);
        if (source == declared || source == nullptr || declared == nullptr || source->kind != declared->kind)
        {
            return false;
        }
        switch (source->kind)
        {
            case TSTypeKind::TSB:
                for (std::size_t index = 0; index < std::min(source->field_count(), declared->field_count()); ++index)
                {
                    if (detail::tsb_field_name(*source, index) != detail::tsb_field_name(*declared, index) ||
                        time_series_reorders_bundle_fields(source->fields()[index].type, declared->fields()[index].type))
                    {
                        return true;
                    }
                }
                return false;
            case TSTypeKind::TSL:
            case TSTypeKind::TSD:
                return time_series_reorders_bundle_fields(source->element_ts(), declared->element_ts());
            default: return false;
        }
    }

    bool time_series_schema_equivalent(const TSValueTypeMetaData *lhs,
                                       const TSValueTypeMetaData *rhs) noexcept
    {
        if (lhs == rhs) { return true; }
        if (lhs == nullptr || rhs == nullptr || lhs->kind != rhs->kind) { return false; }

        switch (lhs->kind)
        {
            case TSTypeKind::TS:
                // One atomic payload, read through its own layout: an owner
                // inside a container is as invisible as one around it.
                return value_schema_without_storage(lhs->value_type) ==
                           value_schema_without_storage(rhs->value_type) ||
                       value_schemas_match_without_owners(lhs->value_type, rhs->value_type);

            case TSTypeKind::TSW:
            case TSTypeKind::SIGNAL:
                return value_schema_without_storage(lhs->value_type) ==
                           value_schema_without_storage(rhs->value_type) &&
                       lhs->is_duration_based() == rhs->is_duration_based() &&
                       lhs->period() == rhs->period() &&
                       lhs->min_period() == rhs->min_period() &&
                       lhs->time_range() == rhs->time_range() &&
                       lhs->min_time_range() == rhs->min_time_range();

            case TSTypeKind::TSS:
            {
                const auto *lhs_set = value_schema_without_storage(lhs->value_type);
                const auto *rhs_set = value_schema_without_storage(rhs->value_type);
                if (lhs_set == rhs_set) { return true; }
                if (lhs_set == nullptr || rhs_set == nullptr) { return false; }
                return lhs_set->try_value_kind() == ValueTypeKind::Set &&
                       rhs_set->try_value_kind() == ValueTypeKind::Set &&
                       value_schema_without_storage(lhs_set->element_type) ==
                           value_schema_without_storage(rhs_set->element_type);
            }

            case TSTypeKind::TSD:
                return value_schema_without_storage(lhs->key_type()) ==
                           value_schema_without_storage(rhs->key_type()) &&
                       time_series_schema_equivalent(lhs->element_ts(), rhs->element_ts());

            case TSTypeKind::TSL:
                return lhs->fixed_size() == rhs->fixed_size() &&
                       time_series_schema_equivalent(lhs->element_ts(), rhs->element_ts());

            case TSTypeKind::TSB:
                // A bundle's name counts only when both bundles are named;
                // otherwise the fields alone decide (runtime spec WIR-15).
                if (lhs->is_named_tsb() && rhs->is_named_tsb())
                {
                    const std::string_view lname = lhs->bundle_name() != nullptr ? lhs->bundle_name() : "";
                    const std::string_view rname = rhs->bundle_name() != nullptr ? rhs->bundle_name() : "";
                    if (lname != rname) { return false; }
                }
                if (lhs->field_count() != rhs->field_count()) { return false; }
                for (std::size_t index = 0; index < lhs->field_count(); ++index)
                {
                    const auto &l = lhs->fields()[index];
                    const auto &r = rhs->fields()[index];
                    const std::string_view lname = l.name != nullptr ? std::string_view{l.name} : std::string_view{};
                    const std::string_view rname = r.name != nullptr ? std::string_view{r.name} : std::string_view{};
                    if (lname != rname || !time_series_schema_equivalent(l.type, r.type)) { return false; }
                }
                return true;

            case TSTypeKind::REF:
                return time_series_schema_equivalent(lhs->element_ts(), rhs->element_ts());
        }
        return false;
    }

    bool time_series_key_layouts_match(const TSValueTypeMetaData *lhs,
                                       const TSValueTypeMetaData *rhs) noexcept
    {
        if (lhs == rhs) { return true; }
        if (lhs == nullptr || rhs == nullptr || lhs->kind != rhs->kind) { return false; }

        switch (lhs->kind)
        {
            case TSTypeKind::TS:
            case TSTypeKind::TSW:
            case TSTypeKind::SIGNAL:
            case TSTypeKind::REF:
                return true;

            case TSTypeKind::TSS:
            {
                const auto *lhs_set = value_schema_without_storage(lhs->value_type);
                const auto *rhs_set = value_schema_without_storage(rhs->value_type);
                if (lhs_set == rhs_set) { return true; }
                if (lhs_set == nullptr || rhs_set == nullptr) { return false; }
                return lhs_set->try_value_kind() == ValueTypeKind::Set &&
                       rhs_set->try_value_kind() == ValueTypeKind::Set &&
                       lhs_set->element_type == rhs_set->element_type;
            }

            case TSTypeKind::TSD:
                return lhs->key_type() == rhs->key_type() &&
                       time_series_key_layouts_match(lhs->element_ts(), rhs->element_ts());

            case TSTypeKind::TSL:
                return time_series_key_layouts_match(lhs->element_ts(), rhs->element_ts());

            case TSTypeKind::TSB:
                if (lhs->field_count() != rhs->field_count()) { return false; }
                for (std::size_t index = 0; index < lhs->field_count(); ++index)
                {
                    if (!time_series_key_layouts_match(lhs->fields()[index].type, rhs->fields()[index].type))
                    {
                        return false;
                    }
                }
                return true;
        }
        return false;
    }

    TSEndpointSchema::TSEndpointSchema() noexcept = default;

    TSEndpointSchema::TSEndpointSchema(TSEndpointRole             role,
                                       const TSValueTypeMetaData *schema,
                                       std::vector<TSEndpointSchema> children)
        : role_(role),
          schema_(schema),
          children_(std::move(children))
    {
    }

    TSEndpointSchema TSEndpointSchema::peered(const TSValueTypeMetaData *schema)
    {
        validate_schema(schema, "TSEndpointSchema::peered requires a schema");
        return TSEndpointSchema{TSEndpointRole::Peered, schema, {}};
    }

    TSEndpointSchema TSEndpointSchema::local(const TSValueTypeMetaData *schema)
    {
        validate_schema(schema, "TSEndpointSchema::owned requires a schema");
        return TSEndpointSchema{TSEndpointRole::Local, schema, {}};
    }

    TSEndpointSchema TSEndpointSchema::non_peered(
        const TSValueTypeMetaData     *schema,
        std::vector<TSEndpointSchema> children)
    {
        validate_schema(schema, "TSEndpointSchema::non_peered requires a schema");
        validate_non_peered_children(*schema, children);
        return TSEndpointSchema{TSEndpointRole::NonPeered, schema, std::move(children)};
    }

    TSEndpointSchema TSEndpointSchema::non_peered_list(
        const TSValueTypeMetaData *schema,
        const TSEndpointSchema    &element)
    {
        validate_schema(schema, "TSEndpointSchema::non_peered_list requires a schema");
        if (schema->kind != TSTypeKind::TSL)
        {
            throw std::invalid_argument("TSEndpointSchema::non_peered_list requires a TSL schema");
        }
        const auto size = non_peered_child_count(*schema);
        if (!time_series_schema_equivalent(schema->element_ts(), element.schema()))
        {
            throw std::invalid_argument("TSEndpointSchema list element annotation schema does not match the TSL element");
        }
        return non_peered(schema, std::vector<TSEndpointSchema>(size, element));
    }

    TSEndpointSchema TSEndpointSchema::non_peered_dict(
        const TSValueTypeMetaData *schema,
        const TSEndpointSchema    &element)
    {
        validate_schema(schema, "TSEndpointSchema::non_peered_dict requires a schema");
        if (schema->kind != TSTypeKind::TSD)
        {
            throw std::invalid_argument("TSEndpointSchema::non_peered_dict requires a TSD schema");
        }
        if (!time_series_schema_equivalent(schema->element_ts(), element.schema()))
        {
            throw std::invalid_argument("TSEndpointSchema dict element annotation schema does not match the TSD element");
        }
        return non_peered(schema, std::vector<TSEndpointSchema>{element});
    }

    bool TSEndpointSchema::empty() const noexcept
    {
        return schema_ == nullptr;
    }

    TSEndpointRole TSEndpointSchema::role() const noexcept
    {
        return role_;
    }

    const TSValueTypeMetaData *TSEndpointSchema::schema() const noexcept
    {
        return schema_;
    }

    bool TSEndpointSchema::is_peered() const noexcept
    {
        return role_ == TSEndpointRole::Peered && schema_ != nullptr;
    }

    bool TSEndpointSchema::is_non_peered() const noexcept
    {
        return role_ == TSEndpointRole::NonPeered && schema_ != nullptr;
    }

    bool TSEndpointSchema::is_local() const noexcept
    {
        return role_ == TSEndpointRole::Local && schema_ != nullptr;
    }

    std::size_t TSEndpointSchema::child_count() const noexcept
    {
        return children_.size();
    }

    const TSEndpointSchema &TSEndpointSchema::child(std::size_t index) const
    {
        return children_.at(index);
    }

    const std::vector<TSEndpointSchema> &TSEndpointSchema::children() const noexcept
    {
        return children_;
    }
}  // namespace hgraph
