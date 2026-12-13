#ifndef HGRAPH_CPP_TS_INPUT_IMPL_TARGET_LINK_FORWARDING_STORAGE_H
#define HGRAPH_CPP_TS_INPUT_IMPL_TARGET_LINK_FORWARDING_STORAGE_H

#include <hgraph/types/time_series/ts_input/target_link.h>

#include <memory>

namespace hgraph::detail
{
    /**
     * Concrete non-keyed representation (P1-P7, P11): the producer this link
     * shows, the endpoint it follows, the links that follow it, and the
     * cycle-boundary move record. Selected by the storage plan for the
     * scalar, window, reference, signal, list and bundle kinds.
     */
    struct TSInputTargetLinkForwardingStorage final : TSInputTargetLinkStorage
    {
        /** P4: the producer shown at the start of the cycle and the link's own
            stamp then, anchored at the first move of a cycle. Subscribes to
            the recorded producer so its destruction clears the record. */
        struct MoveRecord final : Notifiable
        {
            ~MoveRecord() override;
            void notify(DateTime time) override;
            void source_invalidated(const TSDataTracking *) noexcept override;

            void begin(const TSOutputHandle &prior, DateTime move_time, DateTime link_time,
                       DateTime sample_time, bool producer_notified) noexcept;
            void release_previous() noexcept;
            void clear() noexcept;

            TSOutputHandle previous_producer{};
            DateTime       prior_link_time{MIN_DT};
            DateTime       prior_sample_time{MIN_DT};
            DateTime       modified_time{MIN_DT};
            bool           sampled_current{false};
            bool           prior_producer_notified{false};
        };

        TSInputTargetLinkForwardingStorage() noexcept;
        TSInputTargetLinkForwardingStorage(const TSInputTargetLinkForwardingStorage &other);
        TSInputTargetLinkForwardingStorage &operator=(const TSInputTargetLinkForwardingStorage &other);
        TSInputTargetLinkForwardingStorage(TSInputTargetLinkForwardingStorage &&other) noexcept;
        TSInputTargetLinkForwardingStorage &operator=(TSInputTargetLinkForwardingStorage &&other) noexcept;
        ~TSInputTargetLinkForwardingStorage() noexcept;

        /** Record the endpoint as followed and adopt its producer (P1). */
        void follow_endpoint();
        /** Stop following the endpoint and drop the producer. */
        void unfollow_endpoint() noexcept;
        void producer_changed(DateTime time);
        void producer_changed(TSInputTargetLinkProducerMove &move);
        /** Take the followed endpoint's current producer as a move of this
            link, and pass it on to this link's followers (P3). */
        void adopt_producer(TSInputTargetLinkProducerMove &move);
        void expire_followers() noexcept;

        TSOutputHandle producer{};
        TSInputTargetLinkStorage *followed{nullptr};
        SlotObserverList followers{};
        TSInputTargetLinkFollower follower{*this};
        std::unique_ptr<MoveRecord> move_record{};
    };

    /** Resolve the producer shown by a proposed non-keyed route. */
    [[nodiscard]] TSOutputHandle forwarding_producer_for(const TSOutputHandle &target);
    /** P5: whether the recorded prior producer had published state. */
    [[nodiscard]] bool forwarding_prior_was_published(const TSInputTargetLinkStorage &owner,
                                                      DateTime time);
    /** Undo a stamp this cycle's move did not earn (P4). */
    void forwarding_suppress_unpublished_withdrawal(TSInputTargetLinkStorage &owner,
                                                    DateTime time);
}  // namespace hgraph::detail

#endif  // HGRAPH_CPP_TS_INPUT_IMPL_TARGET_LINK_FORWARDING_STORAGE_H
