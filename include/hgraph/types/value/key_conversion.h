#ifndef HGRAPH_CPP_ROOT_VALUE_KEY_CONVERSION_H
#define HGRAPH_CPP_ROOT_VALUE_KEY_CONVERSION_H

#include <hgraph/hgraph_export.h>
#include <hgraph/types/utils/memory_utils.h>
#include <hgraph/types/value/value_type_ref.h>
#include <hgraph/types/value/value_view.h>

#include <optional>

namespace hgraph
{
    /** A concrete key may also be a nominal descendant of the declared key.
     * This directional test is for values, never for wiring two collections. */
    [[nodiscard]] HGRAPH_EXPORT bool key_schema_accepted(const ValueTypeMetaData *candidate,
                                                         const ValueTypeMetaData *declared) noexcept;

    /** Stack-local holder for a borrowed or converted lookup key.
     *  Non-copyable and non-movable so ``view`` may safely borrow ``owned``. */
    struct ConvertedKeyView
    {
        /** ``Value::storage_type``, which is not complete here. */
        using Owner = MemoryUtils::ErasedOwner<MemoryUtils::InlineStoragePolicy<>, TypeRecord>;

        ValueView            view{};
        std::optional<Owner> owned{};

        ConvertedKeyView() = default;
        ConvertedKeyView(const ConvertedKeyView &) = delete;
        ConvertedKeyView &operator=(const ConvertedKeyView &) = delete;
        ConvertedKeyView(ConvertedKeyView &&) = delete;
        ConvertedKeyView &operator=(ConvertedKeyView &&) = delete;

        [[nodiscard]] explicit operator bool() const noexcept { return view.has_value(); }
    };

    /**
     * Convert ``key`` into the layout ``target_binding`` without inventing a
     * plain default key for unset indirect handles.
     *
     * Returns false when ``key`` is absent, has an unrelated schema, or is an
     * unset indirect handle queried against a plain (non-indirect) target.
     * Borrows layout-compatible bytes (including populated wrapped -> plain
     * concrete payloads) without copying or allocating. Throws
     * ``UnrepresentableValue`` where the target layout cannot hold the key.
     */
    [[nodiscard]] HGRAPH_EXPORT bool convert_key(ConvertedKeyView &out, ValueTypeRef target_binding,
                                                 const ValueView &key);

    /**
     * ``convert_key`` for a lookup in a collection that stores
     * ``target_binding``. A key that this layout cannot hold, such as a value of
     * a subclass that was registered later, is in no such collection, so it is
     * absent: false. Any other failure is thrown.
     */
    [[nodiscard]] HGRAPH_EXPORT bool try_convert_key_for_lookup(ConvertedKeyView &out,
                                                                ValueTypeRef      target_binding,
                                                                const ValueView  &key);
}  // namespace hgraph

#endif  // HGRAPH_CPP_ROOT_VALUE_KEY_CONVERSION_H
