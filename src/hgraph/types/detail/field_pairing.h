#ifndef HGRAPH_SRC_TYPES_DETAIL_FIELD_PAIRING_H
#define HGRAPH_SRC_TYPES_DETAIL_FIELD_PAIRING_H

#include <hgraph/types/metadata/ts_value_type_meta_data.h>
#include <hgraph/types/metadata/value_type_meta_data.h>

#include <ankerl/unordered_dense.h>

#include <cstddef>
#include <optional>
#include <string_view>

namespace hgraph::detail
{
    /**
     * Bundle fields pair by name, in any order (runtime spec WIR-15). Calls
     * ``pair(index, other)`` for each of ``count`` fields in their own order,
     * so type variables bind in the order the pattern declares them. False
     * when a field has no partner or ``pair`` refuses one. The field at the
     * same index is tried first; a name index is built once when the order
     * differs, never a scan per field.
     */
    template <typename NameOf, typename OtherNameOf, typename Pair>
    [[nodiscard]] bool pair_fields_by_name(std::size_t count, NameOf &&name_of,
                                           std::size_t other_count, OtherNameOf &&other_name_of, Pair &&pair)
    {
        std::optional<ankerl::unordered_dense::map<std::string_view, std::size_t>> by_name;
        for (std::size_t index = 0; index < count; ++index)
        {
            const std::string_view name = name_of(index);
            std::size_t other = index;
            if (index >= other_count || other_name_of(index) != name)
            {
                if (!by_name)
                {
                    by_name.emplace();
                    for (std::size_t j = 0; j < other_count; ++j) { by_name->emplace(other_name_of(j), j); }
                }
                const auto found = by_name->find(name);
                if (found == by_name->end()) { return false; }
                other = found->second;
            }
            if (!pair(index, other)) { return false; }
        }
        return true;
    }

    [[nodiscard]] inline std::string_view tsb_field_name(const TSValueTypeMetaData &schema, std::size_t index)
    {
        const char *name = schema.fields()[index].name;
        return name != nullptr ? std::string_view{name} : std::string_view{};
    }

    [[nodiscard]] inline std::string_view bundle_field_name(const ValueTypeMetaData &schema, std::size_t index)
    {
        const char *name = schema.fields[index].name;
        return name != nullptr ? std::string_view{name} : std::string_view{};
    }
}  // namespace hgraph::detail

#endif  // HGRAPH_SRC_TYPES_DETAIL_FIELD_PAIRING_H
