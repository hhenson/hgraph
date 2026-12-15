#ifndef HGRAPH_CPP_TS_DATA_KEY_ADAPTER_H
#define HGRAPH_CPP_TS_DATA_KEY_ADAPTER_H

#include <hgraph/types/notifiable.h>
#include <hgraph/types/time_series/endpoint_schema.h>
#include <hgraph/types/time_series/ts_data/dict_view.h>
#include <hgraph/types/time_series/ts_data/set_view.h>
#include <hgraph/types/utils/slot_observer.h>
#include <hgraph/types/utils/value_slot_store.h>
#include <hgraph/types/value/value.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>

namespace hgraph
{
    /** True when two value schemas denote the same logical key type after
     *  stripping storage categories (``Owned<>`` / ``Shared<>``). */
    [[nodiscard]] inline bool key_schemas_storage_equivalent(const ValueTypeMetaData *lhs,
                                                             const ValueTypeMetaData *rhs) noexcept
    {
        return lhs != nullptr && rhs != nullptr &&
               value_schema_without_storage(lhs) == value_schema_without_storage(rhs);
    }

    /** A concrete key may also be a nominal descendant of the declared key.
     * This directional test is for values, never for wiring two collections. */
    [[nodiscard]] HGRAPH_EXPORT bool key_schema_accepted(const ValueTypeMetaData *candidate,
                                                         const ValueTypeMetaData *declared) noexcept;

    /** Stack-local holder for a borrowed or converted lookup key.
     *  Non-copyable and non-movable so ``view`` may safely borrow ``owned``. */
    struct ConvertedKeyView
    {
        ValueView                          view{};
        std::optional<Value::storage_type> owned{};

        ConvertedKeyView() = default;
        ConvertedKeyView(const ConvertedKeyView &) = delete;
        ConvertedKeyView &operator=(const ConvertedKeyView &) = delete;
        ConvertedKeyView(ConvertedKeyView &&) = delete;
        ConvertedKeyView &operator=(ConvertedKeyView &&) = delete;

        [[nodiscard]] explicit operator bool() const noexcept { return view.has_value(); }
    };

    /**
     * Convert ``key`` into ``target_binding`` for lookup without inventing a
     * plain default key for unset indirect handles.
     *
     * Returns false when ``key`` is absent, has an unrelated schema, or is an
     * unset indirect handle queried against a plain (non-indirect) target.
     * Borrows layout-compatible bytes (including populated wrapped -> plain
     * concrete payloads) without copying or allocating.
     */
    [[nodiscard]] HGRAPH_EXPORT bool try_convert_key_for_lookup(ConvertedKeyView &out,
                                                                ValueTypeRef      target_binding,
                                                                const ValueView  &key);

    /** Test a target key against a source SetView or MapView during whole-value replacement. */
    template <typename Collection>
    [[nodiscard]] bool key_collection_contains(const Collection &source, ValueTypeRef binding, const ValueView &key)
    {
        if (key.binding() == binding) { return source.contains(key); }
        ConvertedKeyView converted;
        return try_convert_key_for_lookup(converted, binding, key) && source.contains(converted.view);
    }

    /**
     * Materialize ``key`` as an owning ``Value`` in ``target_binding``.
     *
     * Throws ``std::invalid_argument`` on unrelated schemas or when attempting
     * to materialize an unset indirect handle as a plain (non-indirect) key.
     */
    [[nodiscard]] HGRAPH_EXPORT Value materialize_key_as(ValueTypeRef     target_binding,
                                                         const ValueView &key,
                                                         const char      *what);

    /**
     * Bind-time planned key adapter for slot-backed keyed collections.
     *
     * Selected once when binding a consumer key representation to a source key
     * representation:
     * - ``Identity``: layouts match; borrow source views directly (zero cost).
     * - ``BorrowConcrete``: indirect source -> plain consumer; borrow populated
     *   ``concrete()`` payloads in place and reject unset handles without
     *   inventing a plain default key.
     * - ``MaterializeSlot``: plain -> indirect or indirect -> different
     *   indirect; cache materialized keys per slot synced with source
     *   slot capacity and erase/clear events so returned ``ValueView``s remain
     *   stable across reads in the same cycle.
     */
    class SlotKeyAdapter final
    {
      public:
        enum class Mode : std::uint8_t
        {
            Identity,
            BorrowConcrete,
            MaterializeSlot,
        };

        void bind(ValueTypeRef source_key_binding, ValueTypeRef target_key_binding, std::size_t slot_capacity);
        void reset() noexcept;

        [[nodiscard]] Mode         mode() const noexcept { return mode_; }
        [[nodiscard]] bool         is_identity() const noexcept { return mode_ == Mode::Identity; }
        [[nodiscard]] ValueTypeRef source_binding() const noexcept { return source_binding_; }
        [[nodiscard]] ValueTypeRef target_binding() const noexcept { return target_binding_; }

        void reserve(std::size_t capacity);
        void invalidate_slot(std::size_t slot) noexcept;
        void clear() noexcept;

        /** Return a view in ``target_binding()`` for ``source_key`` at ``slot``. */
        [[nodiscard]] ValueView project_slot(std::size_t slot, const ValueView &source_key) const;

        /** Convert a consumer-side lookup key into ``source_binding()``. */
        [[nodiscard]] bool convert_lookup(ConvertedKeyView &out, const ValueView &lookup_key) const;

        /** Convert a source-side key notification into ``target_binding()``. */
        [[nodiscard]] bool convert_notification(ConvertedKeyView &out, const ValueView &source_key) const;

        [[nodiscard]] DynamicStorageMetrics dynamic_storage_metrics() const noexcept;

      private:
        Mode                                 mode_{Mode::Identity};
        ValueTypeRef                         source_binding_{};
        ValueTypeRef                         target_binding_{};
        // A Value can hold its bytes inline. Growing a vector of Values
        // would invalidate previously returned views of other live keys.
        mutable std::unique_ptr<ValueSlotStore> cache_{};
    };

    /**
     * Read-only key-layout adapter over a source ``TSS`` whose element storage
     * category differs from the consumer's declared ``TSS`` schema.
     */
    class KeyAdaptingTSS final
    {
      public:
        KeyAdaptingTSS() noexcept;
        KeyAdaptingTSS(const KeyAdaptingTSS &) = delete;
        KeyAdaptingTSS &operator=(const KeyAdaptingTSS &) = delete;
        KeyAdaptingTSS(KeyAdaptingTSS &&) = delete;
        KeyAdaptingTSS &operator=(KeyAdaptingTSS &&) = delete;
        ~KeyAdaptingTSS();

        void bind(TSRoleTypeRef self_type, const TSSDataView &source);
        void stop() noexcept;

        [[nodiscard]] bool                  source_available() const noexcept { return source_storage_.valid(); }
        [[nodiscard]] TSSDataView           source_set() const;
        [[nodiscard]] TSDataTracking       &tracking() noexcept { return tracking_; }
        [[nodiscard]] const TSDataTracking &tracking() const noexcept;
        [[nodiscard]] const SlotKeyAdapter &key_adapter() const noexcept { return key_adapter_; }
        [[nodiscard]] SlotKeyAdapter       &key_adapter() noexcept { return key_adapter_; }
        void                                subscribe_slot_observer(SlotObserver *observer);
        void                                unsubscribe_slot_observer(SlotObserver *observer);
        [[nodiscard]] DynamicStorageMetrics dynamic_storage_metrics() const noexcept;

      private:
        class SyncObserver final : public SlotObserver, public KeyedNotifiable
        {
          public:
            explicit SyncObserver(KeyAdaptingTSS &owner) noexcept : owner_(&owner) {}
            void on_capacity(std::size_t old_capacity, std::size_t new_capacity) override;
            void on_insert(std::size_t slot) override;
            void on_remove(std::size_t slot) override;
            void on_erase(std::size_t slot) override;
            void on_clear() override;
            void notify(DateTime modified_time) override;
            void keys_replaced(DateTime modified_time) override;
            void key_modified(const ValueView &key, DateTime modified_time) override;
            void source_invalidated(const TSDataTracking *source) noexcept override;

          private:
            KeyAdaptingTSS *owner_{nullptr};
        };

        void subscribe_source();
        void unsubscribe_source(bool strict = true) noexcept;
        void on_source_invalidated(const TSDataTracking *source) noexcept;

        TSRoleTypeRef     self_type_{};
        TSSDataStorageRef source_storage_{};
        SyncObserver      sync_;
        bool              subscribed_{false};
        mutable TSDataTracking tracking_{};
        SlotObserverList  slot_observers_{};
        SlotKeyAdapter    key_adapter_{};
    };

    /**
     * Read-only key-layout adapter over a source ``TSD`` whose key storage
     * category differs from the consumer's declared ``TSD`` schema while its
     * value slots share compatible layouts (no child duplication).
     */
    class KeyAdaptingTSD final
    {
      public:
        KeyAdaptingTSD() noexcept;
        KeyAdaptingTSD(const KeyAdaptingTSD &) = delete;
        KeyAdaptingTSD &operator=(const KeyAdaptingTSD &) = delete;
        KeyAdaptingTSD(KeyAdaptingTSD &&) = delete;
        KeyAdaptingTSD &operator=(KeyAdaptingTSD &&) = delete;
        ~KeyAdaptingTSD();

        void bind(TSRoleTypeRef self_type, const TSDDataView &source);
        void stop() noexcept;

        [[nodiscard]] bool                  source_available() const noexcept { return source_storage_.valid(); }
        [[nodiscard]] TSDDataView           source_dict() const;
        [[nodiscard]] TSDataTracking       &tracking() noexcept { return tracking_; }
        [[nodiscard]] const TSDataTracking &tracking() const noexcept;
        [[nodiscard]] TSDataTracking       &key_set_tracking() noexcept { return key_set_tracking_; }
        [[nodiscard]] const TSDataTracking &key_set_tracking() const noexcept;
        [[nodiscard]] const SlotKeyAdapter &key_adapter() const noexcept { return key_adapter_; }
        [[nodiscard]] SlotKeyAdapter       &key_adapter() noexcept { return key_adapter_; }
        void                                subscribe_slot_observer(SlotObserver *observer);
        void                                unsubscribe_slot_observer(SlotObserver *observer);
        [[nodiscard]] DynamicStorageMetrics dynamic_storage_metrics() const noexcept;

      private:
        // A proxy following this slot-preserving relay checks whether the
        // source still owes the relay its insert callback.
        friend class TSDProxy;

        class RootObserver final : public Notifiable
        {
          public:
            explicit RootObserver(KeyAdaptingTSD &owner) noexcept : owner_(&owner) {}
            void notify(DateTime modified_time) override;
            void source_invalidated(const TSDataTracking *source) noexcept override;

          private:
            KeyAdaptingTSD *owner_{nullptr};
        };

        class KeySetObserver final : public SlotObserver, public KeyedNotifiable
        {
          public:
            explicit KeySetObserver(KeyAdaptingTSD &owner) noexcept : owner_(&owner) {}
            void on_capacity(std::size_t old_capacity, std::size_t new_capacity) override;
            void on_insert(std::size_t slot) override;
            void on_remove(std::size_t slot) override;
            void on_erase(std::size_t slot) override;
            void on_clear() override;
            void notify(DateTime modified_time) override;
            void keys_replaced(DateTime modified_time) override;
            void key_modified(const ValueView &key, DateTime modified_time) override;
            void source_invalidated(const TSDataTracking *source) noexcept override;

          private:
            KeyAdaptingTSD *owner_{nullptr};
        };

        void subscribe_source();
        void unsubscribe_source(bool strict = true) noexcept;
        void on_source_invalidated(const TSDataTracking *source) noexcept;

        TSRoleTypeRef     self_type_{};
        TSDDataStorageRef source_storage_{};
        RootObserver      root_sync_;
        KeySetObserver    key_set_sync_;
        bool              subscribed_{false};
        mutable TSDataTracking tracking_{};
        mutable TSDataTracking key_set_tracking_{};
        SlotObserverList  slot_observers_{};
        SlotKeyAdapter    key_adapter_{};
    };

    [[nodiscard]] TSDataTypeRef   tss_key_adapter_data_type_for(const TSValueTypeMetaData &schema,
                                                                ValueTypeRef               key_binding);
    [[nodiscard]] TSOutputTypeRef tss_key_adapter_output_type_for(const TSValueTypeMetaData &schema,
                                                                  ValueTypeRef               key_binding);
    void                          bind_tss_key_adapter(const TSDataView &adapter, const TSSDataView &source);

    [[nodiscard]] TSDataTypeRef   tsd_key_adapter_data_type_for(const TSValueTypeMetaData &schema,
                                                                TSRoleTypeRef              element_type,
                                                                ValueTypeRef               key_binding);
    [[nodiscard]] TSOutputTypeRef tsd_key_adapter_output_type_for(const TSValueTypeMetaData &schema,
                                                                  TSRoleTypeRef              element_type,
                                                                  ValueTypeRef               key_binding);
    void                          bind_tsd_key_adapter(const TSDataView &adapter, const TSDDataView &source);

    void clear_key_adapter_contexts() noexcept;
}  // namespace hgraph

#endif  // HGRAPH_CPP_TS_DATA_KEY_ADAPTER_H
