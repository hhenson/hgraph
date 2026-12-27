#include <hgraph/types/value/key_conversion.h>

#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/time_series/endpoint_schema.h>
#include <hgraph/types/value/value.h>

#include <type_traits>
#include <utility>

namespace hgraph
{
    static_assert(std::is_same_v<ConvertedKeyView::Owner, Value::storage_type>);

    namespace
    {
        [[nodiscard]] bool same_value_representation(const ValueTypeRef &lhs, const ValueTypeRef &rhs) noexcept
        {
            return lhs == rhs ||
                   (lhs && rhs && lhs.schema() == rhs.schema() && lhs.plan() == rhs.plan() && lhs.ops() == rhs.ops() &&
                    lhs.record()->ops_abi_version == rhs.record()->ops_abi_version);
        }
    }  // namespace

    bool key_schema_accepted(const ValueTypeMetaData *candidate, const ValueTypeMetaData *declared) noexcept
    {
        const auto *key = value_schema_without_storage(candidate);
        const auto *base = value_schema_without_storage(declared);
        return key != nullptr && base != nullptr && (key == base || TypeRegistry::instance().value_is_a(key, base));
    }

    bool convert_key(ConvertedKeyView &out, ValueTypeRef target_binding, const ValueView &key)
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

    bool try_convert_key_for_lookup(ConvertedKeyView &out, ValueTypeRef target_binding, const ValueView &key)
    {
        try
        {
            return convert_key(out, target_binding, key);
        }
        catch (const UnrepresentableValue &)
        {
            out.view = {};
            out.owned.reset();
            return false;
        }
    }
}  // namespace hgraph
