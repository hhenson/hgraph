#include <hgraph/types/time_series/ts_input/base_view.h>
#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/time_series/ts_data/key_adapter.h>
#include <hgraph/types/time_series/ts_input/impl/reference_publication.h>

#include "target_link_ops.h"
#include "../detail/sampled_move.h"

#include <hgraph/runtime/graph.h>
#include "../ts_data/ownership.h"
#include <hgraph/runtime/node.h>
#include <hgraph/types/time_series/ts_input/view_common.h>

#include <algorithm>
#include <stdexcept>
#include <string>
#include <utility>

namespace hgraph
{
    namespace
    {
        /** The link's own sampled transition. Every link records its own
            moves (P3, P4): an upstream retarget (a from-REF alternative that
            moved) re-points this link, which records the sample itself. */
        [[nodiscard]] DateTime structural_sample_time(const detail::TSInputTargetLinkStorage *link) noexcept
        {
            return link != nullptr && link->sampled_structural_transition()
                       ? link->structural_transition_time()
                       : MIN_DT;
        }

        /** True when this link sampled its source at ``time``. */
        [[nodiscard]] bool sampled_through_chain(const detail::TSInputTargetLinkStorage *link,
                                                 DateTime time) noexcept
        {
            return link != nullptr && link->last_sample_time == time;
        }

        /** True when ``stamp`` belongs to the cycle a view reads (hgraph#2057).
            A view without an evaluation time keeps the link's own clock, so
            every stamp applies to it. */
        [[nodiscard]] bool stamped_in_cycle(DateTime stamp, DateTime evaluation_time) noexcept
        {
            return evaluation_time == MIN_DT || stamp == evaluation_time;
        }

        /** The time a target position reads its producer's delta at: the
            link's own stamp (the input's observation clock), but only when
            that stamp is the evaluation cycle the view reads. A link last
            stamped in an earlier cycle answers ``MIN_DT``, at which every
            delta view reads no delta, so an idle evaluation never exposes a
            previous cycle's delta (hgraph#2057). */
        [[nodiscard]] DateTime target_delta_time(DateTime link_stamp, DateTime evaluation_time) noexcept
        {
            return stamped_in_cycle(link_stamp, evaluation_time) ? link_stamp : MIN_DT;
        }

        /** A sampled rebind of this cycle: the link (or a forwarding ancestor)
            moved to an already-valid target after its last tick. A move
            recorded in an earlier cycle is not this cycle's delta. */
        [[nodiscard]] bool sampled_rebind_in_cycle(DateTime link_stamp,
                                                   DateTime ancestor_sample,
                                                   DateTime data_modified,
                                                   DateTime evaluation_time) noexcept
        {
            return (link_stamp > data_modified && stamped_in_cycle(link_stamp, evaluation_time)) ||
                   (ancestor_sample != MIN_DT && ancestor_sample > data_modified &&
                    stamped_in_cycle(ancestor_sample, evaluation_time));
        }

        /** A sampled rebind of this cycle seen through the position's own
            target link. At the target root the link's stamp is the
            position's. A descendant shares the root link, whose stamp every
            sibling's tick advances, so with an evaluation time it needs an
            in-cycle sample of that link or a sampled ancestor transition
            (hgraph#2057). A read without an evaluation time keeps the link
            clock. */
        [[nodiscard]] bool link_rebind_in_cycle(const detail::TSInputTargetLinkStorage &link,
                                                bool target_root,
                                                DateTime ancestor_sample,
                                                DateTime data_modified,
                                                DateTime evaluation_time) noexcept
        {
            if (target_root || evaluation_time == MIN_DT)
            {
                return sampled_rebind_in_cycle(link.tracking.last_modified_time, ancestor_sample, data_modified,
                                               evaluation_time);
            }
            return data_modified < evaluation_time &&
                   (sampled_through_chain(&link, evaluation_time) || ancestor_sample == evaluation_time);
        }

        [[nodiscard]] detail::TSInputTargetActiveNode *target_root_marker() noexcept
        {
            static detail::TSInputTargetActiveNode marker{};
            return &marker;
        }

        /** The latest cycle in which this link sampled. Unlike the transition,
            it survives the link's later ticks. */
        [[nodiscard]] DateTime last_sample_time(const detail::TSInputTargetLinkStorage *link) noexcept
        {
            return link != nullptr ? link->last_sample_time : MIN_DT;
        }

        /** Latest ``time_of`` of the root link and any interior forwarding
            links strictly above ``node`` (e.g. a keyed child of a from-REF
            bundle). */
        [[nodiscard]] DateTime latest_ancestor_time(
            const TSDataView &raw_data,
            const detail::TSInputTargetLinkStorage *root_link,
            const detail::TSInputTargetActiveNode *node,
            DateTime (*time_of)(const detail::TSInputTargetLinkStorage *) noexcept) noexcept
        {
            DateTime best = time_of(root_link);
            if (node == nullptr || node->parent == nullptr || root_link == nullptr) { return best; }
            const auto root_producer = root_link->producer_view();
            if (!detail::has_input_children(root_producer)) { return best; }
            const auto *root_schema = detail::target_link_schema(raw_data);
            if (root_schema == nullptr) { return best; }
            return fallback_on_exception(best, [&] {
                std::vector<const detail::TSInputTargetActiveNode *> path;
                for (const auto *cur = node->parent; cur != nullptr && cur->parent != nullptr; cur = cur->parent)
                {
                    path.push_back(cur);
                }
                if (path.empty()) { return best; }
                TSDataView current = root_producer.borrowed_ref();
                const auto *current_schema = root_schema;
                for (auto it = path.rbegin(); it != path.rend(); ++it)
                {
                    const auto &ops = detail::input_endpoint_ops_for(current_schema);
                    if (ops.target_child == nullptr || ops.child_schema == nullptr) { break; }
                    current = detail::target_child_at_node(current_schema, current, **it);
                    current_schema = ops.child_schema(current_schema, (*it)->slot);
                    if (!current.valid() || current_schema == nullptr) { break; }
                    if (const auto *inner = detail::target_link_storage(current); inner != nullptr)
                    {
                        best = std::max(best, time_of(inner));
                    }
                }
                return best;
            });
        }

        /** Sampled transition time above ``node``: set only while the move is
            the link's latest tick. */
        [[nodiscard]] DateTime ancestor_structural_sample_time(
            const TSDataView &raw_data,
            const detail::TSInputTargetLinkStorage *root_link,
            const detail::TSInputTargetActiveNode *node) noexcept
        {
            return latest_ancestor_time(raw_data, root_link, node, &structural_sample_time);
        }

        /** A position's part of its sampled root dictionary's delta. The root
            link captures a sampled dictionary with no update for a window at
            any depth (TYPE-11, hgraph#2240); a position inside it reads its
            entry, through dictionary keys, list indices and bundle fields.
            Answers an absent view off that surface: a root that is not a
            dictionary, a level that is not a collection, or an entry the
            delta does not carry. */
        [[nodiscard]] ValueView sampled_root_delta_at_path(
            const TSDataView &raw_data,
            const detail::TSInputTargetLinkStorage *root_link,
            const detail::TSInputTargetActiveNode *node,
            DateTime evaluation_time) noexcept
        {
            if (node == nullptr || root_link == nullptr) { return {}; }
            const auto *root_schema = detail::target_link_schema(raw_data);
            if (root_schema == nullptr || root_schema->kind != TSTypeKind::TSD) { return {}; }
            return fallback_on_exception(ValueView{}, [&]() -> ValueView {
                std::vector<const detail::TSInputTargetActiveNode *> path;
                for (const auto *cur = node; cur != nullptr && cur->parent != nullptr; cur = cur->parent)
                {
                    path.push_back(cur);
                }
                if (path.empty()) { return {}; }
                ValueView delta = raw_data.delta_value(
                    target_delta_time(root_link->tracking.last_modified_time, evaluation_time));
                TSDataView current = root_link->producer_view().borrowed_ref();
                const auto *current_schema = root_schema;
                for (auto it = path.rbegin(); it != path.rend(); ++it)
                {
                    const auto &step_node = **it;
                    if (!delta.has_value() || !current.valid() || current_schema == nullptr) { return {}; }
                    const auto step = [&](const ValueView &entry) { delta = ValueView{entry.binding(), entry.data()}; };
                    switch (current_schema->kind)
                    {
                        case TSTypeKind::TSD:
                        {
                            const auto modified = delta.as_bundle().at("modified").as_map();
                            const auto key = detail::target_key_at_node(current, step_node);
                            if (!key.has_value() || !modified.contains(key)) { return {}; }
                            step(modified.at(key));
                            break;
                        }
                        case TSTypeKind::TSL:
                        {
                            const auto modified = delta.as_bundle().at("modified").as_map();
                            const Value index{static_cast<Int>(step_node.slot)};
                            if (!modified.contains(index.view())) { return {}; }
                            step(modified.at(index.view()));
                            break;
                        }
                        case TSTypeKind::TSB:
                            step(delta.as_bundle().at(step_node.slot));
                            break;
                        default:
                            return {};
                    }
                    const auto &ops = detail::input_endpoint_ops_for(current_schema);
                    if (ops.target_child == nullptr || ops.child_schema == nullptr) { return {}; }
                    current = detail::target_child_at_node(current_schema, current, step_node);
                    current_schema = ops.child_schema(current_schema, step_node.slot);
                }
                return delta;
            });
        }

        /** Walk a non-keyed target link's bound endpoint along ``node``'s path,
            preserving interior forwarding endpoints (P1). */
        [[nodiscard]] TSOutputHandle endpoint_at_target_path(
            const detail::TSInputTargetLinkStorage &link,
            const TSValueTypeMetaData &root_schema,
            const detail::TSInputTargetActiveNode *node)
        {
            const TSOutput *owner = link.target_output().output();
            TSDataView current = link.target_view();
            const auto *current_schema = &root_schema;
            std::vector<const detail::TSInputTargetActiveNode *> path;
            for (const auto *cur = node; cur != nullptr && cur->parent != nullptr; cur = cur->parent)
            {
                path.push_back(cur);
            }
            for (auto it = path.rbegin(); it != path.rend(); ++it)
            {
                if (!current.valid() || current_schema == nullptr) { return {}; }
                if (const auto *inner = detail::target_link_storage(current); inner != nullptr)
                {
                    owner = inner->producer_output().output();
                }
                const auto &ops = detail::input_endpoint_ops_for(current_schema);
                if (ops.target_child == nullptr || ops.child_schema == nullptr) { return {}; }
                current = detail::target_child_at_node(current_schema, current, **it);
                current_schema = ops.child_schema(current_schema, (*it)->slot);
            }
            if (!current.valid()) { return {}; }
            return TSOutputHandle{owner, current};
        }
    }

    TSInputView::TSInputView() noexcept = default;

    TSInputView::InputDataCursor::InputDataCursor(TSDataView value_data_,
                                                  TSDataView raw_data_,
                                                  detail::TSInputTargetActiveNode *target_node_,
                                                  Classification classification) noexcept
        : value_data(std::move(value_data_)),
          raw_data(raw_data_.valid() || classification == Classification::PreserveRaw
                       ? std::move(raw_data_) : value_data.borrowed_ref()),
          target_node(target_node_ != nullptr
                          ? target_node_
                          : (classification == Classification::Detect &&
                                     detail::is_target_link_view(raw_data)
                                 ? target_root_marker()
                                 : nullptr))
    {
    }

    TSInputView::InputDataCursor TSInputView::InputDataCursor::borrowed_ref() const noexcept
    {
        InputDataCursor cursor{value_data.borrowed_ref(), raw_data.borrowed_ref(), target_node,
                               Classification::PreserveRaw};
        cursor.route_node   = route_node;
        cursor.link_storage_ = link_storage_;
        return cursor;
    }

    const detail::TSInputTargetLinkStorage *TSInputView::InputDataCursor::link_storage() const noexcept
    {
        if (link_storage_ == nullptr) { link_storage_ = detail::target_link_storage(raw_data); }
        return link_storage_;
    }

    bool TSInputView::InputDataCursor::has_storage() const noexcept
    {
        return value_data.valid() || raw_data.valid();
    }

    bool TSInputView::InputDataCursor::is_target_position() const noexcept
    {
        return target_node != nullptr;
    }

    bool TSInputView::InputDataCursor::is_target_root() const noexcept
    {
        return target_node == target_root_marker();
    }

    detail::TSInputTargetActiveNode *TSInputView::InputDataCursor::target_path_node() const noexcept
    {
        return is_target_root() ? nullptr : target_node;
    }

    bool TSInputView::InputDataCursor::target_bound() const noexcept
    {
        return detail::target_link_bound(raw_data);
    }

    TSRoleTypeRef TSInputView::InputDataCursor::storage_type() const noexcept
    {
        return is_target_position() ? raw_data.storage_type() : value_data.storage_type();
    }

    const TSValueTypeMetaData *TSInputView::InputDataCursor::schema() const noexcept
    {
        if (is_target_position()) { return target_path_schema(); }
        return value_data.schema();
    }

    const TSValueTypeMetaData *TSInputView::InputDataCursor::target_path_schema() const noexcept
    {
        if (!is_target_position()) { return nullptr; }
        return detail::target_path_schema(raw_data, target_path_node());
    }

    TSDataView TSInputView::InputDataCursor::resolved_endpoint_data(DateTime evaluation_time) const noexcept
    {
        if (route_node != nullptr && route_node->trusts_observed())
        {
            auto endpoint = route_node->observed.data_view();
            if (!route_node->resolved.walk_free() &&
                !detail::ts_data_alive_at(endpoint.borrowed_ref(), evaluation_time))
            {
                return {};
            }
            return endpoint;
        }
        TSDataView endpoint = is_target_position() ? detail::target_link_resolve(raw_data, target_path_node())
                                                   : value_data.borrowed_ref();
        if (!detail::ts_data_alive_at(endpoint.borrowed_ref(), evaluation_time)) { return {}; }
        return endpoint;
    }

    const TSDataView &TSInputView::InputDataCursor::resolved_value_data(DateTime evaluation_time) const noexcept
    {
        // Prepared route (RFC 0008 stage 5): the trie node's handle is
        // replaced in place on every topology event, so a TRUSTED handle IS
        // the current target. ``trusts_observed`` states when: locally active,
        // value-kind observation (a runtime ``make_structural_active()`` swaps
        // in a bound STRUCTURAL handle on this same node), bound, and not a
        // keyed path through a forwarding link. Anything else falls through
        // to the full resolution (which also serves rebuilding after source
        // invalidation).
        if (route_node != nullptr && route_node->trusts_observed())
        {
            value_data = route_node->observed.data_view();
            // Stage 6: a walk-free observation (no link hop, no dynamic
            // container above it) is alive by construction; the walk's
            // answer was resolved when ``observed`` was written.
            if (!route_node->resolved.walk_free() &&
                !detail::ts_data_alive_at(value_data.borrowed_ref(), evaluation_time))
            {
                value_data = {};
            }
            return value_data;
        }
        if (is_target_position())
        {
            value_data = detail::target_link_resolve(raw_data, target_path_node());
            if (const auto *fl = detail::target_link_storage(value_data); fl != nullptr)
            {
                value_data = fl->producer_view();
            }
        }
        if (!detail::ts_data_alive_at(value_data.borrowed_ref(), evaluation_time)) { value_data = {}; }
        return value_data;
    }

    bool TSInputView::InputDataCursor::value_live() const noexcept
    {
        return resolved_value_data().valid();
    }

    DateTime TSInputView::InputDataCursor::last_modified_time(DateTime evaluation_time) const
    {
        const auto &data = resolved_value_data(evaluation_time);
        if (is_target_position())
        {
            if (!data.valid() || !data.has_current_value()) { return MIN_DT; }
            // BLEND the link's own tracking (the sampled-runtime contract): a
            // from-REF retarget records on the LINK - the position is modified
            // even though the (already-valid) target did not tick. Applies
            // only to positions with their OWN storage (the target root);
            // descents within a root link tree share the root's tracking,
            // which must not leak into per-child modified state.
            if (is_target_root())
            {
                const auto *link = link_storage();
                if (link != nullptr && !link->tracks_keyed_producer() &&
                    link->structural_transition_active() &&
                    link->structural_transition_time() == evaluation_time &&
                    !link->sampled_structural_transition())
                {
                    return data.last_modified_time();
                }
                return std::max(raw_data.last_modified_time(), data.last_modified_time());
            }
            // A sample modified everything below the link, and stays the
            // latest time here when the link ticks again for another child.
            const DateTime ancestor_sample =
                latest_ancestor_time(raw_data, link_storage(), target_path_node(), &hgraph::last_sample_time);
            const auto endpoint = resolved_endpoint_data(evaluation_time);
            if (const auto *fl = detail::target_link_storage(endpoint); fl != nullptr)
            {
                if (!fl->tracks_keyed_producer() && fl->structural_transition_active() &&
                    fl->structural_transition_time() == evaluation_time && !fl->sampled_structural_transition())
                {
                    return data.last_modified_time();
                }
                return std::max({endpoint.last_modified_time(), data.last_modified_time(), ancestor_sample});
            }
            return std::max(data.last_modified_time(), ancestor_sample);
        }
        return data.last_modified_time();
    }

    bool TSInputView::InputDataCursor::invalidated(const TSDataView &source, DateTime evaluation_time) const
    {
        if (!source.invalidated(evaluation_time)) { return false; }
        const auto *declared = schema();
        return declared != nullptr && declared->kind == TSTypeKind::TS;
    }

    bool TSInputView::InputDataCursor::modified(DateTime evaluation_time) const
    {
        if (evaluation_time == MIN_DT) { return false; }
        // Stage 6: a trusted native route answers from the observed output's
        // tracking (plus the link's own stamp at the target root, the
        // sampled-rebind contract). A native atomic target has no structural
        // transition, so the structural sample time cannot apply. A SIGNAL at
        // the target root reads the endpoint it observes (TS-18): the general
        // path below owns its answer, so the producer-tracking shortcut does
        // not apply to it.
        const auto *declared_schema = schema();
        const bool signal_root = is_target_root() && declared_schema != nullptr &&
                                 declared_schema->kind == TSTypeKind::SIGNAL;
        if (route_node != nullptr && route_node->resolved.native() && route_node->trusts_observed() && !signal_root)
        {
            if (route_node->resolved.tracking->last_modified_time == evaluation_time) { return true; }
            if (!is_target_root() || !raw_data.modified(evaluation_time)) { return false; }
            const auto &source = route_node->observed.data_view();
            if (source.has_current_value()) { return true; }
            // A withdrawal (a move to an unpublished producer) is a wake, not
            // a modification (TS-17, hgraph#1934); only the producer's own
            // invalidation is an event.
            const auto *link = link_storage();
            if (link != nullptr && !link->tracks_keyed_producer() &&
                link->structural_transition_active() &&
                link->structural_transition_time() == evaluation_time &&
                !link->sampled_structural_transition())
            {
                return false;
            }
            return !source.invalidated(evaluation_time);
        }
        const auto &data = resolved_value_data(evaluation_time);
        if (is_target_position())
        {
            // Binding to a vacant owner gives no list publication.
            const auto *link = link_storage();
            if (data.valid() && data.ops().kind == TSTypeKind::TSL && !data.has_current_value()) { return false; }
            // A withdrawal — a move to nothing, or to a producer that has not
            // published — is a wake, not a modification, for every non-keyed
            // kind (TS-17, hgraph#1934): the link's stamp still carries the
            // removal to an assembled parent, but this position reads invalid
            // and unmodified.
            const bool withdrawn_move =
                link != nullptr && !link->tracks_keyed_producer() &&
                link->structural_transition_active() &&
                link->structural_transition_time() == evaluation_time &&
                !link->sampled_structural_transition();
            const auto *forwarding_link = data.valid() ? detail::target_link_storage(data) : nullptr;
            // A forwarding output shows no value when its link is unbound or
            // follows an output that has no value: one that has not published
            // or was invalidated, a dictionary or set included. Only a window
            // cleared in place in this cycle keeps reporting that clear.
            const auto forwards_no_value = [&] {
                if (forwarding_link == nullptr) { return false; }
                if (!forwarding_link->bound()) { return true; }
                auto followed = forwarding_link->target_view();
                if (!followed.valid()) { return true; }
                if (followed.has_current_value()) { return false; }
                // Only a window keeps the clear, and only a window pays for the
                // walk (P10: every other read is one hop). The followed output
                // can itself forward (a nested switch_, a graph parameter, a
                // REF alternative): read the output the whole chain ends at,
                // whose tracking holds the in-place clear. A link's own
                // tracking never records it.
                if (data.ops().kind != TSTypeKind::TSW) { return true; }
                for (const auto *link = detail::target_link_storage(followed); link != nullptr;
                     link = detail::target_link_storage(followed))
                {
                    if (!link->bound()) { return true; }
                    followed = link->target_view();
                    if (!followed.valid()) { return true; }
                }
                return !followed.has_current_value() &&
                       !(followed.ops().kind == TSTypeKind::TSW &&
                         followed.tracking().cleared_at(evaluation_time));
            };
            if (is_target_root() && declared_schema != nullptr && declared_schema->kind == TSTypeKind::SIGNAL &&
                (!data.valid() || forwards_no_value()))
            {
                // TS-18: a SIGNAL is bound to the output it observes and is
                // modified exactly when that output is. A forwarding output
                // that stops showing a value reads unmodified; the link's
                // withdrawal stamp is for dictionary and set followers, which
                // report the removals. An owning output that is cleared keeps
                // its own reading.
                return false;
            }
            if (!is_target_root())
            {
                const auto endpoint = resolved_endpoint_data(evaluation_time);
                if (const auto *fl = detail::target_link_storage(endpoint); fl != nullptr)
                {
                    const DateTime ancestor_sample =
                        ancestor_structural_sample_time(raw_data, link, target_path_node());
                    const bool fl_withdrawn =
                        !fl->tracks_keyed_producer() &&
                        fl->structural_transition_active() &&
                        fl->structural_transition_time() == evaluation_time &&
                        !fl->sampled_structural_transition();
                    if (!data.valid())
                    {
                        if (fl_withdrawn) { return false; }
                        return endpoint.modified(evaluation_time);
                    }
                    if (data.modified(evaluation_time)) { return true; }
                    if (fl_withdrawn && !data.has_current_value()) { return false; }
                    if (endpoint.modified(evaluation_time) || structural_sample_time(fl) == evaluation_time ||
                        ancestor_sample == evaluation_time)
                    {
                        const auto &ops = data.ops();
                        const bool moved = fl->structural_transition_active() &&
                                           fl->structural_transition_time() == evaluation_time;
                        const bool forwarding_observation =
                            !fl->tracks_keyed_producer() &&
                            !fl->target_output().same_as(fl->producer_output());
                        const bool in_place_window_clear =
                            forwarding_observation && ops.kind == TSTypeKind::TSW &&
                            data.tracking().cleared_at(evaluation_time);
                        if (!ops.is_target_link && !in_place_window_clear &&
                            (ops.kind == TSTypeKind::TSS || ops.kind == TSTypeKind::TSD ||
                             ops.kind == TSTypeKind::TSB) &&
                            data.tracking().cleared_at(evaluation_time) && !moved)
                        {
                            return false;
                        }
                        const auto *declared = schema();
                        const bool window_or_dynamic_list =
                            ops.kind == TSTypeKind::TSW ||
                            (ops.kind == TSTypeKind::TSL && declared != nullptr && declared->is_unbounded_tsl());
                        if (window_or_dynamic_list && !data.has_current_value() && !in_place_window_clear)
                        {
                            return false;
                        }
                        return !data.invalidated(evaluation_time) &&
                               (!detail::has_input_children(data) || data.has_current_value());
                    }
                    return false;
                }
            }
            if (!data.valid())
            {
                if (withdrawn_move) { return false; }
                return raw_data.modified(evaluation_time);
            }
            if (is_target_root() && declared_schema != nullptr && declared_schema->kind == TSTypeKind::SIGNAL &&
                link != nullptr && !link->tracks_keyed_producer() &&
                !link->target_output().same_as(link->producer_output()) && !data.has_current_value())
            {
                // hgraph#1936: the resolved observation of a non-keyed link is
                // its ultimate producer (P1), so the producer's own stamp is
                // what the reads below see. A SIGNAL bound to a forwarding
                // output observes that output (TS-18): the endpoint link's
                // own stamp, which re-tracks the producer's ticks (P10), is
                // its modification. Only an in-place window clear keeps
                // reporting through the hops (the window's own stamp does not
                // record the clear); every other loss of value — an
                // invalidation, a withdrawal — reads unmodified.
                const bool in_place_clear = data.valid() && data.ops().kind == TSTypeKind::TSW &&
                                            data.tracking().cleared_at(evaluation_time);
                return in_place_clear ? raw_data.modified(evaluation_time) : false;
            }
            if (data.modified(evaluation_time)) { return true; }
            if (withdrawn_move && !data.has_current_value()) { return false; }
            if ((is_target_root() && raw_data.modified(evaluation_time)) ||
                ancestor_structural_sample_time(raw_data, link, target_path_node()) == evaluation_time)
            {
                // A link can carry the producer's invalidation notification
                // or a sampled rebind. Only the former suppresses modification,
                // and a window is the exception: its invalidation is an
                // in-place clear, which keeps its reading (TS-18, hgraph#1934
                // — only the withdrawal shape reads unmodified).
                const auto &ops = data.ops();
                const bool moved = link != nullptr && link->structural_transition_active() &&
                                   link->structural_transition_time() == evaluation_time;
                // Only a forwarding observation (the link shows another
                // output than its target) reports an in-place window clear;
                // a direct peer reads the output's own modification, which a
                // window's clear does not record.
                const bool forwarding_observation = link != nullptr && !link->tracks_keyed_producer() &&
                                                    !link->target_output().same_as(link->producer_output());
                const bool in_place_window_clear = forwarding_observation && ops.kind == TSTypeKind::TSW &&
                                                   data.tracking().cleared_at(evaluation_time);
                if (!ops.is_target_link && !in_place_window_clear &&
                    (ops.kind == TSTypeKind::TSS || ops.kind == TSTypeKind::TSD ||
                     ops.kind == TSTypeKind::TSB) &&
                    data.tracking().cleared_at(evaluation_time) && !moved)
                {
                    return false;
                }
                // The link's tick on a window or dynamic list with nothing to
                // read is a wake, not a modification: it reads invalid and
                // unmodified (TS-2, TS-7, TS-32; hgraph#1934). Scalars, bundles
                // and fixed lists keep the link's tick as their own. A window
                // cleared in place in this cycle still reports that clear.
                const auto *declared = schema();
                const bool window_or_dynamic_list =
                    ops.kind == TSTypeKind::TSW ||
                    (ops.kind == TSTypeKind::TSL && declared != nullptr && declared->is_unbounded_tsl());
                if (window_or_dynamic_list && !data.has_current_value() && !in_place_window_clear) { return false; }
                return !data.invalidated(evaluation_time) &&
                       (!detail::has_input_children(data) || data.has_current_value());
            }
            return false;
        }
        return data.valid() && data.modified(evaluation_time);
    }

    TSDataView &TSInputView::InputDataCursor::checked_value_data(const char *what) const
    {
        if (value_live()) { return value_data; }
        throw std::logic_error(std::string{what} + " requires a bound peered input view");
    }

    TSInputView::InputDataCursor TSInputView::InputDataCursor::target_child(TSDataView child,
                                                                            std::size_t index,
                                                                            const ValueView *entry_key) const
    {
        auto *child_node = detail::target_link_child_node(raw_data, target_path_node(), index, entry_key);
        return InputDataCursor{std::move(child), raw_data.borrowed_ref(), child_node,
                               Classification::Known};
    }

    void TSInputView::InputDataCursor::bind_target(const TSOutputView &output)
    {
        detail::bind_target_link(raw_data, output);
        value_data = detail::target_link_resolve(raw_data, target_path_node());
    }

    bool TSInputView::InputDataCursor::bind_target_sampled(const TSOutputView &output,
                                                           DateTime modified_time)
    {
        if (!is_target_root())
        {
            throw std::logic_error("Sampled TSInput binding requires a target-link root");
        }
        const bool notify = detail::bind_target_link_sampled(raw_data, output, modified_time);
        value_data = detail::target_link_resolve(raw_data, target_path_node());
        return notify;
    }

    void TSInputView::InputDataCursor::unbind_target(DateTime evaluation_time)
    {
        detail::unbind_target_link(raw_data, evaluation_time);
        value_data = {};
    }

    void TSInputView::InputDataCursor::make_active(TSInput *input,
                                                   Notifiable *scheduling_notifier) const
    {
        if (is_target_position())
        {
            auto observed = resolved_endpoint_data();
            detail::make_target_link_active(raw_data,
                                            target_path_node(),
                                            observed.valid() ? observed.borrowed_ref() : TSDataView{},
                                            detail::TSInputObservationKind::Value,
                                            scheduling_notifier);
        }
        else if (input != nullptr && value_data.valid())
        {
            input->make_active(value_data.path_from_root(), value_data.borrowed_ref(), scheduling_notifier,
                               TSInputActivityMode::Value);
        }
    }

    void TSInputView::InputDataCursor::make_structural_active(
        TSInput *input, Notifiable *scheduling_notifier) const
    {
        TSDataView observed{};
        auto endpoint = is_target_position() ? resolved_endpoint_data() : value_data.borrowed_ref();
        if (endpoint.valid())
        {
            observed = detail::structural_observation_for(endpoint);
        }
        else
        {
            // Unbound target-link positions still accept structural
            // activation so that a later bind can subscribe them.
            const auto &ops = detail::input_endpoint_ops_for(schema());
            if (ops.structural_observation == nullptr)
            {
                throw std::invalid_argument(
                    "Structural input activity is not supported for this time-series shape");
            }
        }

        if (is_target_position())
        {
            detail::make_target_link_active(raw_data, target_path_node(), observed,
                                            detail::TSInputObservationKind::Structural,
                                            scheduling_notifier);
        }
        else if (input != nullptr && observed.valid())
        {
            input->make_active(value_data.path_from_root(), std::move(observed), scheduling_notifier,
                               TSInputActivityMode::Structural);
        }
    }

    void TSInputView::InputDataCursor::make_passive(TSInput *input) const
    {
        if (is_target_position())
        {
            detail::make_target_link_passive(raw_data, target_path_node());
            return;
        }
        if (input != nullptr && value_data.valid()) { input->make_passive(value_data.path_from_root()); }
    }

    bool TSInputView::InputDataCursor::active(const TSInput *input) const
    {
        if (is_target_position()) { return detail::target_link_active(raw_data, target_path_node()); }
        return input != nullptr && value_data.valid() && input->active(value_data.tracking().parent);
    }

    TSInputView::TSInputView(TSInput                  *input,
                             TSDataView               value_data,
                             TSDataView               raw_data,
                             detail::TSInputTargetActiveNode *target_node,
                             Notifiable              *scheduling_notifier,
                             DateTime            evaluation_time,
                             InputDataCursor::Classification classification) noexcept
        : input_(input),
          data_(std::move(value_data), std::move(raw_data), target_node, classification),
          scheduling_notifier_(scheduling_notifier),
          evaluation_time_(evaluation_time)
    {
    }

    TSInputView TSInputView::borrowed_ref() const noexcept
    {
        return borrowed_ref(evaluation_time_);
    }

    TSInputView TSInputView::borrowed_ref(DateTime evaluation_time) const noexcept
    {
        auto cursor = data_.borrowed_ref();
        return TSInputView{input_,
                           std::move(cursor.value_data),
                           std::move(cursor.raw_data),
                           cursor.target_node,
                           scheduling_notifier_,
                           evaluation_time,
                           InputDataCursor::Classification::PreserveRaw};
    }

    namespace detail
    {
        void TSInputViewOps::make_active(TSInputView &view) const
        {
            view.data_.make_active(view.input_, view.scheduling_notifier_);
        }

        void TSInputViewOps::make_structural_active(TSInputView &view) const
        {
            view.data_.make_structural_active(view.input_, view.scheduling_notifier_);
        }

        void TSInputViewOps::make_passive(TSInputView &view) const
        {
            view.data_.make_passive(view.input_);
        }

        bool TSInputViewOps::active(const TSInputView &view) const
        {
            return view.data_.active(view.input_);
        }

        const TSInputViewOps &input_view_ops() noexcept
        {
            static const TSInputViewOps ops{};
            return ops;
        }
    }  // namespace detail

    DateTime TSInputView::evaluation_time() const noexcept
    {
        return evaluation_time_;
    }

    NodeView TSInputView::consumer_node() const
    {
        return input_ != nullptr ? input_->owner_node() : NodeView{};
    }

    GraphView TSInputView::consumer_graph() const
    {
        return input_ != nullptr ? input_->owner_graph() : GraphView{};
    }

    TSEndpointOwnerPort TSInputView::owner_port() const noexcept
    {
        if (input_ == nullptr || !input_->has_value()) { return TSEndpointOwnerPort::Input; }
        const auto owner = input_->data_.view().root_endpoint_owner();
        return owner.node_owned() ? owner.port() : TSEndpointOwnerPort::Input;
    }

    TSInputTypeRef TSInputView::type_ref() const
    {
        const auto type = data_.storage_type();
        // Descents through one peered root share the root TargetLink storage
        // and therefore its root record. That record must not describe a
        // child at a different semantic path; callers fall back through the
        // child's schema until target-path records are introduced.
        if (type && type.schema() != data_.schema()) { return {}; }
        // A migrated composed from-REF alternative is published through its
        // Output record and may be the resolved storage of a non-target input
        // view. Do not reinterpret that record as an Input type.
        if (type && type.role() != TypeRole::Input) { return {}; }
        return type ? TSInputTypeRef::checked(type) : TSInputTypeRef{};
    }

    const TSValueTypeMetaData *TSInputView::schema() const noexcept
    {
        return data_.schema();
    }

    const TSDataView &TSInputView::data_view() const noexcept
    {
        return data_.resolved_value_data(evaluation_time_);
    }

    bool TSInputView::bound() const noexcept
    {
        if (!data_.has_storage()) { return false; }
        if (!is_bindable()) { return true; }
        return data_.target_bound() && data_view().valid();
    }

    bool TSInputView::is_bindable() const noexcept
    {
        return is_target_position();
    }

    TSOutputView TSInputView::bound_output() const
    {
        if (!is_target_position()) { return {}; }

        const auto *schema = detail::target_link_schema(data_.raw_data);
        const auto *link = data_.link_storage();
        if (schema == nullptr || link == nullptr) { return {}; }
        if (data_.is_target_root())
        {
            return link->target_output().view(evaluation_time_);
        }
        // hgraph#1936: the BOUND output names the endpoint this link is
        // bound to, not the producer it shows (P1): the producer is a
        // reading shortcut, and a checkpoint ingress or reference captured
        // from it would resolve back to the producer's storage, which the
        // restore's from-REF projection then re-parents. Keyed links keep
        // their keyed-producer observation.
        if (!link->tracks_keyed_producer())
        {
            return endpoint_at_target_path(*link, *schema, data_.target_path_node()).view(evaluation_time_);
        }
        return link->resolved_target_at_path(*schema, data_.target_path_node()).view(evaluation_time_);
    }

    TSOutputView detail::declared_source_view(
        TSInputView &target, TSOutputView source, const TSValueTypeMetaData *declared_schema)
    {
        if (declared_schema == nullptr) { return source; }
        const auto *link = target.data_.link_storage();
        if (link == nullptr || target.data_.target_path_node() != nullptr)
        {
            throw std::logic_error("Declared source view requires a peered root input binding");
        }
        return link->declared_source_view(source, *declared_schema, *target.schema());
    }

    bool TSInputView::bound_to_source(const TSOutputView &output) const
    {
        if (!is_target_position()) { return false; }

        const auto *schema = detail::target_link_schema(data_.raw_data);
        const auto *link   = data_.link_storage();
        if (schema == nullptr || link == nullptr) { return false; }
        // Only the link root records a bind target; a projected position
        // inside it is reached through that one target.
        if (data_.target_path_node() != nullptr) { return false; }
        return link->bound_to(*schema, output);
    }

    bool TSInputView::bound_target_is_reference() const noexcept
    {
        if (!is_target_position()) { return false; }
        const auto *link = data_.link_storage();
        return link != nullptr && link->bound_target_is_reference();
    }

    bool TSInputView::valid() const
    {
        // Stage 6: a direct native atomic has a current value exactly when
        // its tracking has recorded a modification.
        if (const auto *resolved = prepared_observation(); resolved != nullptr && resolved->native())
        {
            return resolved->tracking->last_modified_time != MIN_DT;
        }
        const auto &data = data_view();
        return data.valid() && data.has_current_value();
    }

    const detail::ResolvedObservation *TSInputView::prepared_observation() const noexcept
    {
        const auto *node = data_.route_node;
        if (node == nullptr || !node->trusts_observed()) { return nullptr; }
        return &node->resolved;
    }

    bool TSInputView::all_valid() const
    {
        const auto &data = data_view();
        return data.valid() && data.all_valid();
    }

    DateTime TSInputView::last_modified_time() const
    {
        return data_.last_modified_time(evaluation_time_);
    }

    bool TSInputView::modified() const
    {
        return data_.modified(evaluation_time_) && !moved_to_vacant_structure();
    }

    bool TSInputView::invalidated() const
    {
        return data_.invalidated(data_view(), evaluation_time_);
    }

    bool TSInputView::has_parent_input() const noexcept
    {
        if (!data_.has_storage()) { return false; }
        if (data_.is_target_position() && !data_.is_target_root())
        {
            return data_.target_path_node() != nullptr;
        }

        const TSDataView &raw = data_.raw_data.valid() ? data_.raw_data
                                                       : data_.value_data;
        if (!raw.valid()) { return false; }
        return fallback_on_exception(false, [&] {
            const auto &parent = raw.parent_link();
            return parent.has_ts_data_parent() &&
                   parent.parent_storage_type().role() == TypeRole::Input;
        });
    }

    TSInputView TSInputView::parent_input() const
    {
        if (!has_parent_input()) { return {}; }

        if (data_.is_target_position() && !data_.is_target_root())
        {
            auto *current = data_.target_path_node();
            auto *parent = current != nullptr ? current->parent : nullptr;
            auto *parent_path = parent != nullptr && parent->parent != nullptr
                                    ? parent
                                    : nullptr;
            TSDataView resolved = detail::target_link_resolve(
                data_.raw_data, parent_path);
            return TSInputView{
                input_, std::move(resolved), data_.raw_data.borrowed_ref(),
                parent_path != nullptr ? parent_path : target_root_marker(),
                scheduling_notifier_, evaluation_time_,
                InputDataCursor::Classification::Known};
        }

        const TSDataView &raw = data_.raw_data.valid() ? data_.raw_data
                                                       : data_.value_data;
        const auto &parent = raw.parent_link();
        TSDataView parent_data{parent.parent_storage_type(), parent.parent_data()};
        return TSInputView{
            input_, std::move(parent_data), TSDataView{}, nullptr,
            scheduling_notifier_, evaluation_time_};
    }

    ValueView TSInputView::value() const
    {
        const auto &data = data_view();
        if (data.valid()) {
            if (is_target_position() && data.ops().kind == TSTypeKind::TSL && !data.has_current_value()) {
                return ValueView{data.layout().value_binding, nullptr};
            }
            return data.value();
        }
        throw std::logic_error("TSInputView::value requires a live input view");
    }

    const void *TSInputView::try_native_value_memory(const void *expected_value_ops) const noexcept
    {
        if (const auto *resolved = prepared_observation();
            resolved != nullptr && resolved->native() && resolved->value_ops() == expected_value_ops)
        {
            return resolved->native_value;
        }
        const auto &data = data_view();
        if (!data.valid()) { return nullptr; }
        return data.try_native_value_memory(expected_value_ops);
    }

    ValueView TSInputView::delta_value() const
    {
        const auto &data = data_view();
        if (!data.valid())
        {
            if (is_target_position() && !data_.is_target_root())
            {
                const auto endpoint = data_.resolved_endpoint_data(evaluation_time_);
                if (const auto *fl = detail::target_link_storage(endpoint); fl != nullptr)
                {
                    if (!fl->tracks_keyed_producer())
                    {
                        const auto *declared = schema();
                        if (declared != nullptr &&
                            (declared->kind == TSTypeKind::TSW ||
                             (declared->kind == TSTypeKind::TSL && declared->is_unbounded_tsl())))
                        {
                            return ValueView{endpoint.layout().delta_binding, nullptr};
                        }
                        return {};
                    }
                    return endpoint.delta_value(
                        target_delta_time(fl->tracking.last_modified_time, evaluation_time_));
                }
            }
            // A follower with nothing to show has no delta (a withdrawal per
            // TS-17/hgraph#1934, or a value that never arrived): a recorder
            // publishes nothing. A window or dynamic list answers with its
            // typed empty delta; every other kind answers with a null view.
            const auto *link = data_.link_storage();
            if (link != nullptr && !link->tracks_keyed_producer())
            {
                const auto *declared = schema();
                if (declared != nullptr &&
                    (declared->kind == TSTypeKind::TSW ||
                     (declared->kind == TSTypeKind::TSL && declared->is_unbounded_tsl())))
                {
                    return ValueView{data_.raw_data.layout().delta_binding, nullptr};
                }
                return {};
            }
            throw std::logic_error("TSInputView::delta_value requires a live input view");
        }
        if (data.valid())
        {
            if (is_target_position())
            {
                // A window in a sampled collection has no delta, even for a
                // value arriving in this cycle (TYPE-11, hgraph#2240). A
                // directly bound window keeps its own rebind read.
                if (sampled_through_ancestor())
                {
                    if (data.ops().kind == TSTypeKind::TSW) { return ValueView{data.layout().delta_binding, nullptr}; }
                    // A dictionary, list or bundle holding windows reads its
                    // part of the sampled root's delta, which omits them at
                    // any depth.
                    const auto *declared = schema();
                    if (declared != nullptr && declared->kind == data.ops().kind &&
                        (declared->kind == TSTypeKind::TSD || declared->kind == TSTypeKind::TSL ||
                         declared->kind == TSTypeKind::TSB) &&
                        declared->contains_window())
                    {
                        auto projected = sampled_root_delta_at_path(data_.raw_data, data_.link_storage(),
                                                                    data_.target_path_node(), evaluation_time_);
                        if (projected.has_value()) { return projected; }
                    }
                }
                if (!data_.is_target_root())
                {
                    const auto endpoint = data_.resolved_endpoint_data(evaluation_time_);
                    if (const auto *fl = detail::target_link_storage(endpoint); fl != nullptr)
                    {
                        if ((data.ops().kind == TSTypeKind::TSL || data.ops().kind == TSTypeKind::TSW) &&
                            !data.has_current_value())
                        {
                            return ValueView{data.layout().delta_binding, nullptr};
                        }
                        const DateTime ancestor_sample =
                            ancestor_structural_sample_time(data_.raw_data, data_.link_storage(),
                                                            data_.target_path_node());
                        if (sampled_rebind_in_cycle(fl->tracking.last_modified_time, ancestor_sample,
                                                    data.last_modified_time(), evaluation_time_) &&
                            data.has_current_value() &&
                            data.ops().kind != TSTypeKind::TSW &&
                            !(data.ops().kind == TSTypeKind::TSL && schema() != nullptr &&
                              schema()->is_unbounded_tsl()))
                        {
                            return data.value();
                        }
                        ValueView delta = endpoint.delta_value(
                            target_delta_time(fl->tracking.last_modified_time, evaluation_time_));
                        if (delta.has_value()) { return delta; }
                        const auto *view_schema = schema();
                        if (view_schema != nullptr && view_schema->kind == TSTypeKind::TS && modified() &&
                            data.has_current_value())
                        {
                            return data.value();
                        }
                        return delta;
                    }
                }
                if ((data.ops().kind == TSTypeKind::TSL || data.ops().kind == TSTypeKind::TSW) && !data.has_current_value()) {
                    return ValueView{data.layout().delta_binding, nullptr};
                }
                const auto *link = data_.link_storage();
                // A sampled dictionary holding windows publishes the link's
                // keyed change: the removed keys, and no update for a window
                // at any depth, whose sample has no delta (TYPE-11,
                // hgraph#2240). Only a
                // dictionary input has that link; a SIGNAL keeps its own read.
                const auto *declared = schema();
                const bool window_dict = data.ops().kind == TSTypeKind::TSD && declared != nullptr &&
                                         declared->kind == TSTypeKind::TSD && declared->element_ts() != nullptr &&
                                         declared->element_ts()->contains_window();
                if (window_dict && link != nullptr && data_.is_target_root() && delta_is_sampled_rebind())
                {
                    auto keyed = data_.raw_data.delta_value(
                        target_delta_time(link->tracking.last_modified_time, evaluation_time_));
                    if (keyed.has_value()) { return keyed; }
                }
                const DateTime ancestor_sample =
                    ancestor_structural_sample_time(data_.raw_data, link, data_.target_path_node());
                // A window or dynamic list never publishes its value as a
                // rebind delta (hgraph#1934): the re-selection reads valid and
                // modified with no delta. Scalars, bundles and fixed lists
                // keep the sampled-rebind value delta.
                if (link != nullptr &&
                    link_rebind_in_cycle(*link, data_.is_target_root(), ancestor_sample,
                                         data.last_modified_time(), evaluation_time_) &&
                    data.has_current_value() &&
                    data.ops().kind != TSTypeKind::TSW && !window_dict &&
                    !(data.ops().kind == TSTypeKind::TSL && schema() != nullptr &&
                      schema()->is_unbounded_tsl()))
                {
                    return data.value();
                }
            }
            // The producer's delta at the link's own stamp: the input's
            // observation time is its own clock, not the evaluation time, so
            // a value that was removed or never sampled reads no delta. A
            // stamp from an earlier cycle reads no delta either (hgraph#2057).
            const auto *stamp_link = data_.link_storage();
            const DateTime delta_time =
                is_target_position() && stamp_link != nullptr
                    ? target_delta_time(stamp_link->tracking.last_modified_time, evaluation_time_)
                    : evaluation_time_;
            ValueView delta = data.delta_value(delta_time);
            if (delta.has_value()) { return delta; }

            // A migrated from-REF alternative can carry the sampled
            // modification on its endpoint facade while resolving reads to
            // an older, already-valid target. Atomic TS deltas are their
            // current value, so preserve the same sampled-rebind contract as
            // a direct TargetLink instead of exposing an empty target delta.
            const auto *view_schema = schema();
            if (view_schema != nullptr && view_schema->kind == TSTypeKind::TS && modified() &&
                data.has_current_value())
            {
                return data.value();
            }
            return delta;
        }
        throw std::logic_error("TSInputView::delta_value requires a live input view");
    }


    bool TSInputView::delta_is_sampled_rebind() const noexcept
    {
        const auto &data = data_view();
        if (!data.valid() || !is_target_position()) { return false; }
        const auto *link = data_.link_storage();
        if (!data_.is_target_root())
        {
            const auto endpoint = data_.resolved_endpoint_data(evaluation_time_);
            if (const auto *fl = detail::target_link_storage(endpoint); fl != nullptr)
            {
                if ((evaluation_time_ != MIN_DT && sampled_through_chain(fl, evaluation_time_)) ||
                    sampled_rebind_in_cycle(fl->tracking.last_modified_time, MIN_DT,
                                            data.last_modified_time(), evaluation_time_) ||
                    (evaluation_time_ != MIN_DT && structural_sample_time(fl) == evaluation_time_))
                {
                    return true;
                }
            }
        }
        // Sampling is an explicit input event even when a child notification
        // stamped the producer at the same evaluation time.
        return link != nullptr &&
               ((evaluation_time_ != MIN_DT && sampled_through_chain(link, evaluation_time_)) ||
                link_rebind_in_cycle(*link, data_.is_target_root(), MIN_DT,
                                     data.last_modified_time(), evaluation_time_) ||
                (evaluation_time_ != MIN_DT &&
                 ancestor_structural_sample_time(data_.raw_data, link, data_.target_path_node()) == evaluation_time_));
    }

    bool TSInputView::sampled_through_ancestor() const noexcept
    {
        // Only a link strictly above the position counts: the root link's
        // own sample, or a sampled transition of a forwarding link between
        // the root and the position. The position's own forwarding link is
        // a per-key sample, which keeps its rebind read (hgraph#2248).
        if (evaluation_time_ == MIN_DT || !data_.is_target_position() || data_.is_target_root()) { return false; }
        const auto *link = data_.link_storage();
        return sampled_through_chain(link, evaluation_time_) ||
               ancestor_structural_sample_time(data_.raw_data, link, data_.target_path_node()) == evaluation_time_;
    }

    bool TSInputView::is_collection_position() const noexcept
    {
        return data_.is_target_position() && !data_.is_target_root();
    }

    DynamicStorageMetrics TSInputView::dynamic_storage_metrics() const noexcept
    {
        return input_ != nullptr ? input_->dynamic_storage_metrics() : DynamicStorageMetrics{};
    }

    TimeSeriesReference TSInputView::reference() const
    {
        const auto *view_schema = schema();
        if (view_schema == nullptr)
        {
            throw std::logic_error("TSInputView::reference requires a typed input view");
        }

        // A REF-typed input's reference IS its VALUE (one dereference level:
        // hgraph's ts.value on a REF input) - an emptied upstream reference
        // reads empty here even while an independent input wakes the consumer.
        if (view_schema->kind == TSTypeKind::REF)
        {
            if (!valid()) { return TimeSeriesReference::empty(view_schema->referenced_ts()); }
            return value().checked_as<TimeSeriesReference>();
        }

        if (is_target_position())
        {
            const auto *target_schema = detail::target_link_schema(data_.raw_data);
            const auto *link = data_.link_storage();
            if (target_schema == nullptr || link == nullptr)
            {
                throw std::logic_error("TSInputView::reference requires target-link storage");
            }

            auto target = [&]() -> TSOutputHandle {
                if (data_.is_target_root()) { return link->target_output(); }
                // hgraph#1936: a reference names the ENDPOINT this link is
                // bound to, not the producer it shows (P1): the producer is a
                // reading shortcut, and a checkpoint captured from it would
                // resolve back to the producer's storage, which the restore's
                // from-REF projection then re-parents. Keyed links keep their
                // keyed-producer observation.
                if (!link->tracks_keyed_producer())
                {
                    auto target = endpoint_at_target_path(*link, *target_schema, data_.target_path_node());
                    if (const auto *inner = target.bound() ? detail::target_link_storage(target.data_view()) : nullptr;
                        inner != nullptr)
                    {
                        return inner->target_output();
                    }
                    return target;
                }
                return link->resolved_target_at_path(*target_schema, data_.target_path_node());
            }();
            if (!target.bound()) { return TimeSeriesReference::empty(view_schema); }
            // A target landing on a from-ref ALTERNATIVE position stays a
            // reference TO that position while the alternative is BOUND (the
            // consumer keeps following its retargets - mesh liveness), but
            // reads as EMPTY when the alternative is UNBOUND (the source
            // reference emptied - race re-races on the observed invalidity).
            {
                auto        target_data = target.data_view();
                const auto *inner       = detail::target_link_storage(target_data);
                if (inner != nullptr && !inner->bound())
                {
                    return TimeSeriesReference::empty(view_schema);
                }
            }
            return TimeSeriesReference{std::move(target)};
        }

        const auto &ops = detail::input_endpoint_ops_for(view_schema);
        if (ops.reference == nullptr) { return TimeSeriesReference::empty(view_schema); }
        return ops.reference(*this);
    }

    PreparedInputReferenceRoute TSInputView::prepare_reference_route() const
    {
        PreparedInputReferenceRoute route;
        const auto *declared = schema();
        if (declared == nullptr) { throw std::logic_error("prepare_reference_route requires a typed input"); }
        route.schema_ = declared;
        route.value_ = data_.value_data.storage_ref();
        if (is_target_position())
        {
            route.link_ = data_.link_storage();
            const auto *root_schema = detail::target_link_schema(data_.raw_data);
            if (route.link_ == nullptr || root_schema == nullptr) {
                throw std::logic_error("prepare_reference_route requires target-link storage");
            }
            std::vector<const detail::TSInputTargetActiveNode *> nodes;
            for (const auto *node = data_.target_path_node(); node != nullptr && node->parent != nullptr; node = node->parent) {
                nodes.push_back(node);
            }
            const auto *parent_schema = root_schema;
            for (auto position = nodes.rbegin(); position != nodes.rend(); ++position) {
                const auto &ops = detail::input_endpoint_ops_for(parent_schema);
                if (ops.target_child == nullptr || ops.child_schema == nullptr) {
                    throw std::logic_error("prepare_reference_route requires a declared child path");
                }
                // The step holds the stable path node, not the slot it showed:
                // a dictionary entry follows its key across a retarget.
                (*position)->held_by_route = true;
                route.path_.push_back({*position, parent_schema});
                parent_schema = ops.child_schema(parent_schema, (*position)->slot);
            }
        }
        if (declared->kind == TSTypeKind::REF)
        {
            route.schema_ = declared->referenced_ts();
            route.read_ = route.link_ != nullptr ? &PreparedInputReferenceRoute::read_link_reference
                                                  : &PreparedInputReferenceRoute::read_reference;
        }
        else if (is_target_position())
        {
            route.read_ = &PreparedInputReferenceRoute::read_target;
        }
        else
        {
            const auto &ops = detail::input_endpoint_ops_for(declared);
            if (ops.reference != nullptr)
            {
                if (ops.child_count == nullptr || (declared->kind == TSTypeKind::TSL && declared->is_unbounded_tsl())) {
                    throw std::logic_error("prepare_reference_route requires a finite non-peered endpoint");
                }
                const auto count = ops.child_count(declared);
                route.children_.reserve(count);
                for (std::size_t index = 0; index < count; ++index)
                {
                    route.children_.push_back(indexed_child_at(index).prepare_reference_route());
                }
                route.read_ = &PreparedInputReferenceRoute::read_children;
            }
        }
        return route;
    }

    TSOutputHandle PreparedInputReferenceRoute::target() const
    {
        if (path_.empty()) { return link_->target_output(); }
        // hgraph#1936: a reference names the ENDPOINT this link is bound to,
        // not the producer it shows (P1). The producer is a reading shortcut;
        // a checkpoint captured from it would resolve back to the producer's
        // storage and the restore's from-REF projection would re-parent it.
        // Keyed links keep their keyed-producer observation.
        const bool keyed = link_->tracks_keyed_producer();
        const TSOutput *owner = keyed ? link_->producer_output().output() : link_->target_output().output();
        TSDataView current = keyed ? link_->producer_view() : link_->target_view();
        for (const auto &step : path_) {
            if (const auto *inner = detail::target_link_storage(current); inner != nullptr) {
                owner = inner->producer_output().output();
            }
            current = detail::target_child_at_node(step.parent_schema, current, *step.node);
            if (!current.valid()) { return {}; }
        }
        if (const auto *inner = detail::target_link_storage(current); inner != nullptr) {
            return inner->target_output();
        }
        return TSOutputHandle{owner, current};
    }

    PreparedInputReferenceRoute::PreparedInputReferenceRoute(PreparedInputReferenceRoute &&other) noexcept
        : read_{std::exchange(other.read_, &read_empty)}, schema_{std::exchange(other.schema_, nullptr)},
          value_{std::exchange(other.value_, {})}, link_{std::exchange(other.link_, nullptr)},
          path_{std::move(other.path_)}, children_{std::move(other.children_)} {}

    PreparedInputReferenceRoute &PreparedInputReferenceRoute::operator=(PreparedInputReferenceRoute &&other) noexcept
    {
        if (this != &other) {
            read_ = std::exchange(other.read_, &read_empty);
            schema_ = std::exchange(other.schema_, nullptr);
            value_ = std::exchange(other.value_, {});
            link_ = std::exchange(other.link_, nullptr);
            path_ = std::move(other.path_);
            children_ = std::move(other.children_);
        }
        return *this;
    }

    TimeSeriesReference PreparedInputReferenceRoute::read(DateTime evaluation_time) const
    {
        return read_(*this, evaluation_time);
    }

    TimeSeriesReference PreparedInputReferenceRoute::read_empty(const PreparedInputReferenceRoute &route, DateTime)
    {
        return TimeSeriesReference::empty(route.schema_);
    }

    TimeSeriesReference PreparedInputReferenceRoute::read_reference(const PreparedInputReferenceRoute &route, DateTime)
    {
        auto value = TSDataView{route.value_}.value();
        if (!value.has_value()) { return TimeSeriesReference::empty(route.schema_); }
        // The REF native binding was established during input construction and
        // selected once in prepare_reference_route; no per-value type test.
        return *static_cast<const TimeSeriesReference *>(value.data());
    }

    TimeSeriesReference PreparedInputReferenceRoute::read_link_reference(const PreparedInputReferenceRoute &route, DateTime)
    {
        auto source = route.target();
        if (!source.bound()) { return TimeSeriesReference::empty(route.schema_); }
        auto value = source.data_view().value();
        if (!value.has_value()) { return TimeSeriesReference::empty(route.schema_); }
        return *static_cast<const TimeSeriesReference *>(value.data());
    }

    TimeSeriesReference PreparedInputReferenceRoute::read_target(const PreparedInputReferenceRoute &route, DateTime)
    {
        auto target = route.target();
        if (!target.bound()) { return TimeSeriesReference::empty(route.schema_); }
        const auto *inner = detail::target_link_storage(target.data_view());
        if (inner != nullptr && !inner->bound()) { return TimeSeriesReference::empty(route.schema_); }
        return TimeSeriesReference{std::move(target)};
    }

    TimeSeriesReference PreparedInputReferenceRoute::read_children(const PreparedInputReferenceRoute &route, DateTime time)
    {
        std::vector<TimeSeriesReference> items;
        items.reserve(route.children_.size());
        for (const auto &child : route.children_) { items.push_back(child.read(time)); }
        return TimeSeriesReference::non_peered(route.schema_, std::move(items));
    }

    namespace detail
    {
        PreparedReferenceAssignment::PreparedReferenceAssignment(const TSValueTypeMetaData *schema)
        {
            ankerl::unordered_dense::set<const TSValueTypeMetaData *> ancestors;
            *this = PreparedReferenceAssignment{schema, ancestors};
        }

        PreparedReferenceAssignment::PreparedReferenceAssignment(
            const TSValueTypeMetaData *schema, ankerl::unordered_dense::set<const TSValueTypeMetaData *> &ancestors)
        {
            if (schema != nullptr && schema->kind == TSTypeKind::REF) { schema = schema->referenced_ts(); }
            if (schema == nullptr || (schema->kind != TSTypeKind::TSB &&
                (schema->kind != TSTypeKind::TSL || schema->is_unbounded_tsl())) || !ancestors.insert(schema).second) { return; }
            const auto count = schema->kind == TSTypeKind::TSB ? schema->field_count() : schema->fixed_size();
            children_.reserve(count);
            spare_.resize(count);
            for (std::size_t index = 0; index < count; ++index) {
                const auto *child = schema->kind == TSTypeKind::TSB ? schema->fields()[index].type : schema->element_ts();
                children_.push_back(PreparedReferenceAssignment{child, ancestors});
            }
            ancestors.erase(schema);
            assign_ = &finite_assign;
            recycle_ = &finite_recycle;
        }

        bool PreparedReferenceAssignment::assign(TimeSeriesReference &destination, const TimeSeriesReference &source) const
        {
            return assign_(*this, destination, source);
        }

        void PreparedReferenceAssignment::recycle(TimeSeriesReference &destination) const
        {
            recycle_(*this, destination);
        }

        bool PreparedReferenceAssignment::opaque_assign(const PreparedReferenceAssignment &cache,
            TimeSeriesReference &destination, const TimeSeriesReference &source)
        {
            if (destination == source) { return false; }
            cache.recycle(destination);
            destination = source;
            return true;
        }

        void PreparedReferenceAssignment::plain_recycle(const PreparedReferenceAssignment &, TimeSeriesReference &destination)
        {
            destination.destroy();
        }

        void PreparedReferenceAssignment::finite_recycle(const PreparedReferenceAssignment &cache, TimeSeriesReference &destination)
        {
            if (destination.kind_ == TimeSeriesReference::Kind::NON_PEERED) {
                auto &items = destination.storage_.items;
                for (std::size_t index = 0; index < items.size(); ++index) {
                    if (index < cache.children_.size()) { cache.children_[index].recycle(items[index]); }
                    else { items[index].destroy(); }
                }
                cache.spare_ = std::move(items);
            }
            destination.destroy();
        }

        bool PreparedReferenceAssignment::finite_assign(const PreparedReferenceAssignment &cache,
            TimeSeriesReference &destination, const TimeSeriesReference &source)
        {
            const auto kind = source.kind();
            if (kind != TimeSeriesReference::Kind::NON_PEERED) {
                if (destination == source) { return false; }
                cache.recycle(destination);
                destination = source;
                return true;
            }
            if (source.storage_.items.size() != cache.children_.size()) {
                // Preserve an opaque/descriptive token verbatim. Its eventual
                // ordinary binding owner still performs malformed-target checks.
                return opaque_assign(cache, destination, source);
            }
            bool changed = destination.kind_ != TimeSeriesReference::Kind::NON_PEERED ||
                           destination.target_schema_ != source.target_schema_;
            if (destination.kind_ != TimeSeriesReference::Kind::NON_PEERED ||
                destination.storage_.items.size() != cache.children_.size()) {
                cache.recycle(destination);
                // A valid declared shape reuses its cold capacity. Resizing
                // only allocates after a malformed descriptive token replaced it.
                cache.spare_.resize(cache.children_.size());
                std::construct_at(&destination.storage_.items, std::move(cache.spare_));
                destination.kind_ = TimeSeriesReference::Kind::NON_PEERED;
            }
            destination.target_schema_ = source.target_schema_;
            for (std::size_t index = 0; index < cache.children_.size(); ++index) {
                changed = cache.children_[index].assign(destination.storage_.items[index], source.storage_.items[index]) || changed;
            }
            return changed;
        }

        PreparedReferencePublication::Update::Update(const PreparedInputReferenceRoute &route)
        {
            if (route.read_ == &PreparedInputReferenceRoute::read_children) {
                apply_ = &children;
                children_.reserve(route.children_.size());
                for (const auto &child : route.children_) { children_.emplace_back(child); }
            } else if (route.read_ == &PreparedInputReferenceRoute::read_target) {
                apply_ = &target;
            } else if (route.read_ == &PreparedInputReferenceRoute::read_reference ||
                       route.read_ == &PreparedInputReferenceRoute::read_link_reference) {
                apply_ = &reference;
                borrow_ = route.read_ == &PreparedInputReferenceRoute::read_reference ? &borrow_value : &borrow_link;
                assignment_ = PreparedReferenceAssignment{route.schema_};
            }
        }

        void PreparedReferencePublication::Update::prime(const PreparedInputReferenceRoute &route,
            TimeSeriesReference &destination, DateTime time) const
        {
            if (apply_ == &children) {
                destination = TimeSeriesReference::non_peered(route.schema_, std::vector<TimeSeriesReference>(children_.size()));
                for (std::size_t index = 0; index < children_.size(); ++index) {
                    children_[index].prime(route.children_[index], destination.storage_.items[index], time);
                }
            } else { static_cast<void>(apply(route, destination, time)); }
        }

        bool PreparedReferencePublication::Update::apply(const PreparedInputReferenceRoute &route,
            TimeSeriesReference &destination, DateTime time) const
        {
            return apply_(*this, route, destination, time);
        }

        bool PreparedReferencePublication::Update::empty(const Update &, const PreparedInputReferenceRoute &route,
            TimeSeriesReference &destination, DateTime)
        {
            const auto missing = TimeSeriesReference::empty(route.schema_);
            if (destination == missing) { return false; }
            destination = missing;
            return true;
        }

        bool PreparedReferencePublication::Update::target(const Update &update, const PreparedInputReferenceRoute &route,
            TimeSeriesReference &destination, DateTime time)
        {
            auto selected = route.target();
            if (!selected.bound()) { return empty(update, route, destination, time); }
            const auto *inner = target_link_storage(selected.data_view());
            if (inner != nullptr && !inner->bound()) { return empty(update, route, destination, time); }
            if (destination.is_peered() && destination.target_schema_ == selected.schema() &&
                destination.target_output().same_as(selected)) { return false; }
            destination = TimeSeriesReference{std::move(selected)};
            return true;
        }

        const TimeSeriesReference *PreparedReferencePublication::Update::borrow_value(const PreparedInputReferenceRoute &route)
        {
            auto value = TSDataView{route.value_}.value();
            return value.has_value() ? static_cast<const TimeSeriesReference *>(value.data()) : nullptr;
        }

        const TimeSeriesReference *PreparedReferencePublication::Update::borrow_link(const PreparedInputReferenceRoute &route)
        {
            auto selected = route.target();
            if (!selected.bound()) { return nullptr; }
            auto value = selected.data_view().value();
            return value.has_value() ? static_cast<const TimeSeriesReference *>(value.data()) : nullptr;
        }

        bool PreparedReferencePublication::Update::reference(const Update &update, const PreparedInputReferenceRoute &route,
            TimeSeriesReference &destination, DateTime)
        {
            const auto *source = update.borrow_(route);
            const auto missing = TimeSeriesReference::empty(route.schema_);
            return update.assignment_.assign(destination, source != nullptr ? *source : missing);
        }

        bool PreparedReferencePublication::Update::children(const Update &update, const PreparedInputReferenceRoute &route,
            TimeSeriesReference &destination, DateTime time)
        {
            bool changed = false;
            for (std::size_t index = 0; index < update.children_.size(); ++index) {
                changed = update.children_[index].apply(route.children_[index], destination.storage_.items[index], time) || changed;
            }
            return changed;
        }

        PreparedReferencePublication::PreparedReferencePublication(const TSInputView &source, const TSOutputView &output, DateTime time)
            : route_{source.prepare_reference_route()}, update_{route_}
        {
            const auto &data = output.data_view();
            const auto &ops = data.ops();
            if (!ops.direct_native_value || ops.value_view_impl != nullptr ||
                ops.layout_impl(ops.context)->value_binding.ops() != &ops_for<TimeSeriesReference>()) {
                throw std::logic_error("structural REF publication requires its prepared native reference output binding");
            }
            destination_ = static_cast<TimeSeriesReference *>(ops.mutable_value_memory_impl(ops.context, data.mutable_data()));
            tracking_ = ops.mutable_tracking_impl(ops.context, data.mutable_data());
            output_context_ = ops.context;
            output_memory_ = data.data();
            current_ = ops.has_current_value_impl;
            update_.prime(route_, primed_, time);
            publish_ = &prepared;
        }

        bool PreparedReferencePublication::publish(DateTime time) const { return publish_(*this, time); }
        PreparedReferencePublication::PreparedReferencePublication(PreparedReferencePublication &&other) noexcept { swap(other); }
        PreparedReferencePublication &PreparedReferencePublication::operator=(PreparedReferencePublication &&other) noexcept
        {
            if (this != &other) {
                PreparedReferencePublication moved{std::move(other)};
                swap(moved);
            }
            return *this;
        }
        void PreparedReferencePublication::swap(PreparedReferencePublication &other) noexcept
        {
            using std::swap;
            swap(publish_, other.publish_);
            swap(route_, other.route_);
            swap(update_, other.update_);
            swap(primed_, other.primed_);
            swap(primed_pending_, other.primed_pending_);
            swap(destination_, other.destination_);
            swap(tracking_, other.tracking_);
            swap(output_context_, other.output_context_);
            swap(output_memory_, other.output_memory_);
            swap(current_, other.current_);
        }
        bool PreparedReferencePublication::noop(const PreparedReferencePublication &, DateTime) { return false; }
        bool PreparedReferencePublication::prepared(const PreparedReferencePublication &publisher, DateTime time)
        {
            // This writes the native token itself, so it does what REF storage
            // does for an expired peer: withdraw it, and only once.
            bool changed = publisher.destination_->release_expired_peers();
            if (publisher.primed_pending_) {
                changed = !(*publisher.destination_ == publisher.primed_) || changed;
                *publisher.destination_ = std::move(publisher.primed_);
                publisher.primed_pending_ = false;
            }
            changed = publisher.update_.apply(publisher.route_, *publisher.destination_, time) || changed;
            if (changed) { publisher.destination_->release_expired_peers(); }
            if (!changed && publisher.current_(publisher.output_context_, publisher.output_memory_)) { return false; }
            if (!publisher.tracking_->record_modified(time)) { return false; }
            publisher.tracking_->parent.notify_child_modified(time);
            return true;
        }
    }

    void TSInputView::bind_output(const TSOutputView &output)
    {
        if (!is_bindable())
        {
            throw std::logic_error("TSInputView::bind_output requires a peered target-link input view");
        }
        // A plain bind establishes a route without sampling it (TS-14).
        data_.bind_target(output);
    }

    void TSInputView::rebind_output_silent(const TSOutputView &output)
    {
        bind_output(output);
    }

    void TSInputView::bind_output_sampled(const TSOutputView &output, DateTime modified_time)
    {
        if (!is_bindable())
        {
            throw std::logic_error(
                "TSInputView::bind_output_sampled requires a peered target-link input view");
        }
        // A running nested boundary can lose its producer altogether. That
        // is a timed withdrawal, distinct from a caller detaching the input.
        if (!output.bound() && modified_time != MIN_DT)
        {
            data_.unbind_target(modified_time);
            return;
        }
        const bool was_active = detail::target_link_has_active_path(data_.link_storage());
        const bool notify = data_.bind_target_sampled(output, modified_time);
        if (notify && was_active && scheduling_notifier_ != nullptr)
        {
            scheduling_notifier_->notify(modified_time);
        }
    }

    bool TSInputView::sample_afresh() const
    {
        return data_.is_target_root() && data_.link_storage() != nullptr &&
               detail::sample_target_link_afresh(data_.raw_data, evaluation_time_);
    }

    void TSInputView::unbind_output()
    {
        if (!is_bindable())
        {
            throw std::logic_error("TSInputView::unbind_output requires a peered target-link input view");
        }
        // Explicit detach is silent except for keyed removals (TS-15).
        const auto *link = data_.link_storage();
        data_.unbind_target(link != nullptr && link->tracks_keyed_producer() ? evaluation_time_ : MIN_DT);
    }

    void TSInputView::make_active()
    {
        detail::input_view_ops().make_active(*this);
    }

    void TSInputView::make_structural_active()
    {
        detail::input_view_ops().make_structural_active(*this);
    }

    void TSInputView::make_key_active(const ValueView &key)
    {
        if (schema() == nullptr || schema()->kind != TSTypeKind::TSD || !key.has_value())
        {
            throw std::invalid_argument("Key activity requires a dictionary and a matching key");
        }
        const auto *declared_key = schema()->key_type();
        ConvertedKeyView converted;
        if (key.schema() != declared_key &&
            !try_convert_key_for_lookup(converted, value_type_for_active_realization(declared_key), key))
        {
            throw std::invalid_argument("Key activity requires a dictionary and a matching key");
        }
        const auto &effective_key = key.schema() == declared_key ? key : converted.view;
        TSDataView observed{};
        auto endpoint = data_.is_target_position() ? data_.resolved_endpoint_data() : data_.value_data.borrowed_ref();
        if (endpoint.valid()) { observed = detail::structural_observation_for(endpoint); }
        if (data_.is_target_position())
        {
            auto *link = detail::mutable_target_link_storage(data_.raw_data);
            link->make_key_active(data_.target_path_node(), observed, effective_key, scheduling_notifier_);
        }
        else if (input_ != nullptr && observed.valid())
        {
            input_->make_key_active(data_.value_data.path_from_root(), std::move(observed), effective_key,
                                    scheduling_notifier_);
        }
    }

    void TSInputView::make_passive()
    {
        detail::input_view_ops().make_passive(*this);
    }

    bool TSInputView::active() const
    {
        return detail::input_view_ops().active(*this);
    }

    TSInputView TSInputView::indexed_child_at(std::size_t index) const
    {
        if (is_target_position())
        {
            const auto &parent = data_view();
            auto child = detail::has_input_children(parent)
                             ? detail::target_child_from_input_storage(parent, index)
                             : parent.indexed_child_at(index);
            // A dictionary child is identified by its key, however it is reached.
            if (const auto *schema = parent.schema();
                schema != nullptr && schema->kind == TSTypeKind::TSD && child.valid())
            {
                const auto dict = parent.as_dict();
                if (dict.slot_occupied(index))
                {
                    const auto key = dict.key_at_slot(index);
                    return child_from_target(std::move(child), index, &key);
                }
            }
            return child_from_target(std::move(child), index);
        }
        return child_from_input(index);
    }

    TSSInputView TSInputView::as_set() &
    {
        return TSSInputView{borrowed_ref()};
    }

    TSSInputView TSInputView::as_set() const &
    {
        return TSSInputView{borrowed_ref()};
    }

    TSDInputView TSInputView::as_dict() &
    {
        return TSDInputView{borrowed_ref()};
    }

    TSDInputView TSInputView::as_dict() const &
    {
        return TSDInputView{borrowed_ref()};
    }

    TSBInputView TSInputView::as_bundle() &
    {
        return TSBInputView{borrowed_ref()};
    }

    TSBInputView TSInputView::as_bundle() const &
    {
        return TSBInputView{borrowed_ref()};
    }

    TSLInputView TSInputView::as_list() &
    {
        return TSLInputView{borrowed_ref()};
    }

    TSLInputView TSInputView::as_list() const &
    {
        return TSLInputView{borrowed_ref()};
    }

    TSWInputView TSInputView::as_window() &
    {
        return TSWInputView{borrowed_ref()};
    }

    TSWInputView TSInputView::as_window() const &
    {
        return TSWInputView{borrowed_ref()};
    }

    bool TSInputView::is_target_position() const noexcept
    {
        return data_.is_target_position();
    }

    bool TSInputView::inherited_sampled_transition() const noexcept
    {
        if (!data_.is_target_position() || data_.is_target_root() || evaluation_time_ == MIN_DT) { return false; }
        return ancestor_structural_sample_time(data_.raw_data, data_.link_storage(), data_.target_path_node()) ==
               evaluation_time_;
    }

    DateTime TSInputView::last_sample_time() const noexcept
    {
        if (!data_.is_target_position()) { return MIN_DT; }
        const auto above = latest_ancestor_time(data_.raw_data, data_.link_storage(), data_.target_path_node(),
                                                &hgraph::last_sample_time);
        if (data_.is_target_root()) { return above; }
        const auto endpoint = data_.resolved_endpoint_data(evaluation_time_);
        return std::max(above, hgraph::last_sample_time(detail::target_link_storage(endpoint)));
    }

    detail::SampledMove TSInputView::sampled_move() const
    {
        detail::SampledMove move{.current = data_view().borrowed_ref(), .prior = {}, .time = evaluation_time_};
        const auto *root_link = data_.link_storage();
        if (!data_.is_target_position() || root_link == nullptr || evaluation_time_ == MIN_DT) { return move; }
        if (data_.is_target_root())
        {
            move.prior = detail::link_move(*root_link, evaluation_time_).prior;
            return move;
        }
        if (!inherited_sampled_transition())
        {
            const auto endpoint = data_.resolved_endpoint_data(evaluation_time_);
            if (const auto *link = detail::target_link_storage(endpoint); link != nullptr)
            {
                move.prior = detail::link_move(*link, evaluation_time_).prior;
            }
            return move;
        }

        // Follow the path from the root link in the data it shows now and in
        // the data it showed before. A dictionary's slot is an ordinal within
        // one producer, and the path node can keep the one of an earlier
        // producer, so both are followed by the node's key.
        const auto *root_schema = detail::target_link_schema(data_.raw_data);
        if (root_schema == nullptr) { return move; }
        std::vector<const detail::TSInputTargetActiveNode *> path;
        for (const auto *node = data_.target_path_node(); node != nullptr && node->parent != nullptr; node = node->parent)
        {
            path.push_back(node);
        }
        detail::SampledMove at{.current = root_link->producer_view(),
                               .prior = detail::shown_before(data_.raw_data, evaluation_time_),
                               .time = evaluation_time_};
        const auto *at_schema = root_schema;
        for (auto step = path.rbegin(); step != path.rend(); ++step)
        {
            const auto &node = **step;
            const auto &ops = detail::input_endpoint_ops_for(at_schema);
            if (!at.current.valid() || ops.target_child == nullptr || ops.child_schema == nullptr) { return move; }
            const bool by_key = at.current.ops().kind == TSTypeKind::TSD;
            // A key that cannot be looked up (NaN) showed nothing before.
            if (by_key && !node.entry_key.has_value()) { return move; }
            const auto child = detail::target_child_at_node(at_schema, at.current, node);
            if (by_key && !child.valid()) { return move; }
            // The link of a forwarded child knows whether that child moved by
            // itself, below an ancestor that did not.
            auto next = by_key ? detail::keyed_child_move(at, node.entry_key.view(), child.borrowed_ref())
                               : detail::indexed_child_move(at, node.slot, child.borrowed_ref());
            at = std::move(next);
            at_schema = ops.child_schema(at_schema, node.slot);
            if (at_schema == nullptr) { return move; }
        }
        move.prior = std::move(at.prior);
        return move;
    }

    bool TSInputView::moved_to_vacant_structure() const
    {
        const auto &data = data_view();
        if ((data.valid() && data.has_current_value()) || !inherited_sampled_transition()) { return false; }
        return detail::vacant_structure(data) || detail::vacant_structure(parent_input().data_view());
    }

    const detail::SampledMove &TSInputView::retained_sampled_move() const
    {
        const auto *link = data_.link_storage();
        if (link == nullptr) { throw std::logic_error("retained_sampled_move requires a target-link position"); }
        auto &cache = link->sampled_delta_;
        if (cache == nullptr) { cache = std::make_unique<detail::TSInputTargetLinkStorage::SampledDeltaCache>(); }
        if (cache->moves_time != evaluation_time_)
        {
            cache->moves.clear();
            cache->moves_time = evaluation_time_;
        }
        auto &entry = cache->moves[data_.target_path_node()];
        entry = sampled_move();
        return entry;
    }

    bool TSInputView::sampled_structural_transition() const noexcept
    {
        if (!data_.is_target_position() || evaluation_time_ == MIN_DT) { return false; }
        if (ancestor_structural_sample_time(data_.raw_data, data_.link_storage(), data_.target_path_node()) ==
            evaluation_time_)
        {
            return true;
        }
        if (!data_.is_target_root())
        {
            const auto endpoint = data_.resolved_endpoint_data(evaluation_time_);
            const auto *fl = detail::target_link_storage(endpoint);
            return fl != nullptr && structural_sample_time(fl) == evaluation_time_;
        }
        return false;
    }

    const TSValueTypeMetaData *TSInputView::target_path_schema() const noexcept
    {
        return data_.target_path_schema();
    }

    TSDataView TSInputView::input_data_view() const noexcept
    {
        // Collection target-link ops carry sampled add/remove semantics. Keep
        // that wrapper for its transition cycle; ordinary reads take the
        // resolved-source fast path and descendants resolve through the path.
        if (data_.is_target_root())
        {
            const auto *link = data_.link_storage();
            if (link != nullptr && link->structural_transition_time() == evaluation_time_)
            {
                return data_.raw_data.borrowed_ref();
            }
        }
        else if (data_.is_target_position())
        {
            auto endpoint = data_.resolved_endpoint_data(evaluation_time_);
            if (const auto *fl = detail::target_link_storage(endpoint); fl != nullptr)
            {
                if (fl->structural_transition_time() == evaluation_time_ || !fl->producer_view().valid())
                {
                    return endpoint;
                }
            }
        }
        const auto &resolved = data_.resolved_value_data(evaluation_time_);
        if (!resolved.valid()) { return data_.raw_data.borrowed_ref(); }
        // The resolved view is the producer's own storage. When it is not
        // laid out as this input declared it (a downcast reference, a
        // differing storage category), the link facade carries the declared
        // layout and its canonical delta binding, which the delta capture
        // validates against.
        // The input's declared schema (its own target-path schema; for a
        // descendant the raw link view is its parent's).
        const auto *raw = schema();
        const auto *seen = resolved.schema();
        if (raw == seen ||
            (raw != nullptr && seen != nullptr &&
             fallback_on_exception(false, [&] { return time_series_schema_equivalent(seen, raw); })))
        {
            return resolved.borrowed_ref();
        }
        return data_.raw_data.borrowed_ref();
    }

    TSDataView TSInputView::resolve_target_data_view() const noexcept
    {
        return data_.resolved_value_data().borrowed_ref();
    }

    bool TSInputView::target_view_live() const noexcept
    {
        return data_.value_live();
    }

    TSDataView &TSInputView::checked_target_data_view(const char *what) const
    {
        return data_.checked_value_data(what);
    }

    TSInputView TSInputView::child_from_target(TSDataView child, std::size_t index,
                                               const ValueView *entry_key) const
    {
        auto cursor = data_.target_child(std::move(child), index, entry_key);
        return TSInputView{input_, std::move(cursor.value_data), std::move(cursor.raw_data), cursor.target_node,
                           scheduling_notifier_, evaluation_time_, InputDataCursor::Classification::Known};
    }

    TSInputView TSInputView::child_from_retained(TSDataView child) const
    {
        // No raw target-link data: `resolved_value_data` must not re-resolve a
        // path that no longer reaches this child.
        return TSInputView{input_, std::move(child), TSDataView{}, nullptr, scheduling_notifier_,
                           evaluation_time_, InputDataCursor::Classification::PreserveRaw};
    }

    TSInputView TSInputView::child_from_input(std::size_t index) const
    {
        auto parent = data_.value_data.borrowed_ref();
        if (is_retained_position()) { return child_from_retained(parent.indexed_child_at(index)); }
        auto projection = detail::input_child_projection(parent, index);
        return child_from_projection(std::move(projection), index);
    }

    TSInputView TSInputView::child_from_projection(detail::TSInputChildProjection projection,
                                                   std::size_t index) const noexcept
    {
        static_cast<void>(index);
        auto *target_node = projection.target_link.valid() ? target_root_marker() : nullptr;
        return TSInputView{input_, std::move(projection.visible), std::move(projection.target_link), target_node,
                           scheduling_notifier_, evaluation_time_, InputDataCursor::Classification::Known};
    }

    detail::PreparedInputSlotRoute TSInputView::prepare_child_route(std::size_t index) const
    {
        detail::PreparedInputSlotRoute route;
        auto parent     = data_.value_data.borrowed_ref();
        auto projection = detail::input_child_projection(parent, index);
        if (projection.target_link.valid())
        {
            route.data   = projection.target_link.storage_ref();
            route.target = true;
            const auto *storage = detail::target_link_storage(projection.target_link);
            const auto *state   = storage != nullptr ? storage->state() : nullptr;
            // The trie root pointer is stable for the storage's lifetime
            // (non-pruning contract); the trust conditions are re-checked at
            // EVERY read, not frozen here, so runtime activity toggles
            // (make_passive / make_active / make_structural_active) keep
            // exact semantics.
            route.route = state != nullptr ? state->active_root() : nullptr;
        }
        else { route.data = projection.visible.storage_ref(); }
        route.input    = input_;
        route.notifier = scheduling_notifier_;
        return route;
    }

    TSInputView TSInputView::routed_child_at(std::size_t index) const
    {
        if (!detail::has_input_children(data_.value_data)) { return indexed_child_at(index); }
        auto route = prepare_child_route(index);
        if (route.ready()) { return child_from_prepared(route); }
        return indexed_child_at(index);
    }

    TSInputView TSInputView::child_from_prepared(const detail::PreparedInputSlotRoute &route) const
    {
        detail::PreparedInputSlotRoute owned = route;
        owned.input    = input_;
        owned.notifier = scheduling_notifier_;
        return from_prepared(owned, evaluation_time_);
    }

    TSInputView TSInputView::from_prepared(const detail::PreparedInputSlotRoute &route, DateTime evaluation_time)
    {
        if (!route.target)
        {
            return TSInputView{route.input, TSDataView{route.data}, TSDataView{}, nullptr,
                               route.notifier, evaluation_time,
                               InputDataCursor::Classification::Known};
        }
        // Empty value seed: every read resolves through the cursor (the
        // prepared route or the full resolution), exactly as the projected
        // slow path does.
        TSInputView view{route.input, TSDataView{}, TSDataView{route.data}, target_root_marker(),
                         route.notifier, evaluation_time,
                         InputDataCursor::Classification::Known};
        view.data_.route_node = route.route;
        return view;
    }

}  // namespace hgraph
