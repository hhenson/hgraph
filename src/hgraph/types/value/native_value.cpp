#include <hgraph/types/value/native_value_impl.h>
#include <hgraph/types/value/value_builder.h>

#include <stdexcept>

namespace hgraph::native_value_detail
{
    namespace
    {
        /** Adopt a builder's storage as its compact source type, then
            materialise it in the canonical binding when that differs. */
        template <typename Storage>
        [[nodiscard]] Value publish(const resolved_type &type, Storage &storage)
        {
            Value built{type.source, &storage, Value::AdoptStorage{}};
            if (type.source == type.binding) { return built; }
            return Value{type.binding, built.view()};
        }
    }

    ValueTypeRef list_source_type(ValueTypeRef element, const ValueTypeMetaData &schema)
    {
        return compact_list_type(element, schema);
    }

    ValueTypeRef set_source_type(ValueTypeRef element) { return compact_set_type(element); }

    ValueTypeRef map_source_type(ValueTypeRef key, ValueTypeRef value) { return compact_map_type(key, value); }

    Value build_list(const resolved_type &type, std::span<const ValueView> elements)
    {
        ListBuilder builder{type.element, *type.schema};
        for (const ValueView &element : elements) { builder.push_back(element); }
        ListStorage storage = builder.build_storage();
        return publish(type, storage);
    }

    Value build_tuple(const resolved_type &type, std::span<const ValueView> elements)
    {
        BundleBuilder builder{type.binding};
        for (std::size_t index = 0; index < elements.size(); ++index) { builder.set(index, elements[index]); }
        return builder.build();
    }

    Value build_set(const resolved_type &type, std::span<const ValueView> elements)
    {
        SetBuilder builder{type.element};
        for (const ValueView &element : elements) { static_cast<void>(builder.insert(element)); }
        SetStorage storage = builder.build_storage();
        return publish(type, storage);
    }

    Value build_map(const resolved_type &type, std::span<const ValueView> keys, std::span<const ValueView> values)
    {
        if (keys.size() != values.size()) { throw std::invalid_argument("build_map requires one value per key"); }
        MapBuilder builder{type.element, type.value};
        for (std::size_t index = 0; index < keys.size(); ++index) { builder.set_item(keys[index], values[index]); }
        MapStorage storage = builder.build_storage();
        return publish(type, storage);
    }
}
