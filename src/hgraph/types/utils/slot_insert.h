#ifndef HGRAPH_TYPES_UTILS_SLOT_INSERT_H
#define HGRAPH_TYPES_UTILS_SLOT_INSERT_H

#include <hgraph/types/utils/slot_observer.h>

namespace hgraph::detail
{
    /** Internal delivery rules for synchronous slot inserts. */
    struct SlotInsertDispatch
    {
        /** True only while an insert traversal still owes this observer its turn. */
        [[nodiscard]] static bool queued(const SlotObserver *observer, std::size_t slot) noexcept;
        /** A replayed insert is committed. Finish delivery before rethrowing the first failure. */
        static void notify(const SlotObserverList &observers, std::size_t slot, bool replay);
        /** Preserve the delivery rule when a slot callback forwards the same insert. */
        static void forward(const SlotObserverList &observers, const SlotObserver *relay, std::size_t slot);
    };
}

#endif
