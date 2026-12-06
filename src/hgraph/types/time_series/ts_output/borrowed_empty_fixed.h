#ifndef HGRAPH_TS_OUTPUT_BORROWED_EMPTY_FIXED_H
#define HGRAPH_TS_OUTPUT_BORROWED_EMPTY_FIXED_H

#include <hgraph/types/time_series/ts_type_ref.h>

namespace hgraph::detail
{
    /** Read-only fixed-empty TSL / zero-field TSB representation borrowing the
        source's tracking and observer set. The returned type is interned; no
        payload, clock, or adapter subscription is allocated. */
    [[nodiscard]] TSRoleTypeRef borrowed_empty_fixed_type_for(
        TSRoleTypeRef source, const TSValueTypeMetaData &requested);
    HGRAPH_EXPORT void clear_borrowed_empty_fixed_types() noexcept;
}

#endif
