#ifndef HGRAPH_CPP_ROOT_TS_DATA_MAP_KEY_SET_PROJECTION_H
#define HGRAPH_CPP_ROOT_TS_DATA_MAP_KEY_SET_PROJECTION_H

#include <hgraph/hgraph_export.h>
#include <hgraph/types/value/container_ops.h>

namespace hgraph
{
    /**
     * The key set of one surface of a keyed map, built from the map's own keys.
     *
     * ``MapValueOps::key_set`` documents a set-shaped wrapper over the map's
     * memory. For a delta surface (modified, added, removed) that set must hold
     * exactly the keys ``keys()`` yields for the surface, so the projection reads
     * its size, order, membership, hash and copy through the *map's* key ops
     * rather than a parallel walk of the storage. ``keys()`` and ``key_set()``
     * then cannot disagree, whatever the map's layout (slot dictionary,
     * ``TSDProxy``, key projection). Developer guide:
     * ``data_structures/plans_and_ops/erased_types.rst`` (``MapView::key_set``).
     *
     * Not copyable: the set ops carry ``this`` as their context, and ``map``
     * must outlive the projection. It is a member of the owning implementation
     * context, next to the map ops it projects; the context is a stable,
     * registry-lifetime object. Build-time only; nothing here is per-tick state.
     */
    class HGRAPH_CLASS_EXPORT MapKeySetProjection
    {
      public:
        explicit MapKeySetProjection(const MapValueOps &map);
        MapKeySetProjection(const MapKeySetProjection &)            = delete;
        MapKeySetProjection &operator=(const MapKeySetProjection &) = delete;

        /** The set ops to intern a ``Set<Key>`` binding with. */
        [[nodiscard]] const SetValueOps &set_ops() const noexcept { return set_ops_; }

        /** The map surface whose keys this set holds. */
        [[nodiscard]] const MapValueOps &map_ops() const noexcept { return *map_; }

      private:
        const MapValueOps *map_;
        SetValueOps        set_ops_{};
    };
}  // namespace hgraph

#endif  // HGRAPH_CPP_ROOT_TS_DATA_MAP_KEY_SET_PROJECTION_H
