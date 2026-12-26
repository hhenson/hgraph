#pragma once

#include <hgraph/types/time_series/ts_data.h>

namespace hgraph::detail
{
    /** Same binding, or distinct schema identities over ONE layout (variadic
        tuple vs list: the PLAN is the layout contract; the ops may be
        per-binding variants, e.g. tuple-shaped python read-back). */
    [[nodiscard]] inline bool atomic_value_binding_compatible(ValueTypeRef source, ValueTypeRef bound) noexcept
    {
        if (source == bound) { return true; }
        if (source == nullptr || bound == nullptr) { return false; }
        if (bound.ops_ref().accepts_source(bound, source)) { return true; }
        return source.plan() == bound.plan();
    }

    /** The value behind an ``Owned`` source of a plain bound value, or an
        invalid view. The owner is how the source is stored, not its type,
        so a node may write an element of its ``tuple[Owned[B], ...]`` input
        to its ``TS[B]`` output (hgraph#2444). */
    [[nodiscard]] inline ValueView owned_source_value(const ValueView &source, ValueTypeRef bound)
    {
        const auto *schema = source.schema();
        if (schema == nullptr || !schema->is_owned() || bound.schema() == nullptr || bound.schema()->is_indirect())
        {
            return ValueView{};
        }
        ValueView value = source.concrete();
        return value.has_value() && value.binding() != source.binding() ? std::move(value) : ValueView{};
    }

    /**
     * The two halves of a whole-value write (``copy_value_from`` and
     * ``move_value_from`` on the mutation views).
     *
     * A write is refused as a whole: ``require_accepted`` walks the source at
     * every depth and throws before anything is written. ``write`` then
     * writes without asking again, so a nested value is checked once.
     */
    struct WholeValueWrite
    {
        enum class Mode { Copy, Move };

        /** Throw when ``target`` cannot take ``source``. */
        static void require_accepted(const TSDataView &target, const ValueView &source, Mode mode);

        /** The check for ``dict.set(key, value)``, before the key is inserted. */
        static void require_entry_accepted(const TSDDataView &dict, const ValueView &key, const ValueView &value);

        /** Write an accepted ``source``, choosing the writer for the target's
            kind. A move takes its payload; the caller owns it as writable. */
        [[nodiscard]] static bool write(TSDataMutationView &target, const ValueView &source, Mode mode);
    };
}  // namespace hgraph::detail
