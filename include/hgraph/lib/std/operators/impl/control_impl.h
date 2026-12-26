#ifndef HGRAPH_LIB_STD_OPERATORS_IMPL_CONTROL_IMPL_H
#define HGRAPH_LIB_STD_OPERATORS_IMPL_CONTROL_IMPL_H

#include <hgraph/types/value/value_hash.h>
#include <hgraph/lib/std/operators/control.h>
#include <hgraph/lib/std/operators/impl/higher_order_impl.h>
#include <hgraph/lib/std/operators/impl/collection_impl.h>
#include <hgraph/lib/std/operators/impl/output_elision.h>
#include <hgraph/lib/std/operators/impl/tsb_itemwise_impl.h>
#include <hgraph/types/operator_type_resolution.h>
#include <hgraph/types/subgraph_wiring.h>
#include <hgraph/runtime/race_tsd_node.h>
#include <hgraph/lib/std/operators/conversion.h>
#include <hgraph/lib/std/operators/higher_order.h>
#include <hgraph/types/operator_dispatch.h>
#include <hgraph/types/primitive_types.h>
#include <hgraph/types/static_node.h>
#include <hgraph/types/static_schema.h>
#include <hgraph/types/time_series_reference.h>

#include <algorithm>
#include <limits>
#include <stdexcept>
#include <string_view>
#include <vector>

namespace hgraph::stdlib
{
    using namespace hgraph::operator_type_resolution;

    namespace control_impl_detail
    {
        inline constexpr std::size_t no_race_winner = std::numeric_limits<std::size_t>::max();

        struct RaceState
        {
            std::vector<DateTime> first_valid_times{};
            std::size_t           winner{no_race_winner};
        };

        /** For ``merge``: when each input had last changed as of the checkpoint
            that this node restored, empty when it restored none. */
        struct MergeSources
        {
            std::vector<DateTime> restored_times{};
        };
    }  // namespace control_impl_detail
}  // namespace hgraph::stdlib

namespace hgraph::static_schema_detail
{
    template <>
    struct scalar_name<stdlib::control_impl_detail::MergeSources>
    {
        static constexpr std::string_view value{"stdlib.merge_sources"};
    };
}  // namespace hgraph::static_schema_detail

namespace hgraph::stdlib
{
    namespace control_impl_detail
    {
        inline void ensure_race_state_size(RaceState &state, std::size_t size)
        {
            if (state.first_valid_times.size() == size) { return; }
            state.first_valid_times.assign(size, MAX_DT);
            state.winner = no_race_winner;
        }

        [[nodiscard]] inline bool ref_input_valid(const TSInputView &input)
        {
            if (!input.valid()) { return false; }
            // Borrow — a non-peered reference owns a vector of children, so a
            // by-value bind would deep-copy per candidate per tick. The view
            // is named so the borrow visibly outlives it (GCC's
            // -Wdangling-reference cannot see that checked_as points into the
            // endpoint's storage, not the view handle).
            const auto value = input.value();
            const TimeSeriesReference &ref = value.checked_as<TimeSeriesReference>();
            return ref.is_valid(input.evaluation_time());
        }

        /** Select from original sources in O(N) time and O(1) auxiliary space.
            Folding binary merges loses source ages when an intermediate
            fallback republishes an older value (issue #846).

            An input that is re-pointed changes then, and a restored input does
            not report that time. So a checkpoint holds when each input last
            changed, and the restored node takes the later of that and what the
            input reports (hgraph#2550). An image without the record, such as
            one of 0.9.41, restores with what the inputs report. */
        struct merge_list
        {
            static constexpr auto name = "merge_list";

            static const NodeCheckpointOps &checkpoint_ops() noexcept
            {
                static const NodeCheckpointOps ops{
                    .supported = true, .capture_impl = &capture, .restore_impl = &restore};
                return ops;
            }

            static void start(In<"tsl", TSL<TsVar<"S">, SIZE<"N">>, InputActivity::Passive,
                                 InputValidity::Unchecked> tsl)
            {
                // Observe each original binding directly: root-only list
                // activation receives value ticks but not child unbinding. An
                // argument marked passive() stays passive.
                const auto consumer = tsl.base().consumer_node();
                for (std::size_t index = 0; index < tsl.size(); ++index)
                {
                    auto input = tsl[index];
                    activate_input_position(input.base().borrowed_ref(), *consumer.schema(), {0, index});
                }
            }

            static void stop(In<"tsl", TSL<TsVar<"S">, SIZE<"N">>, InputActivity::Passive,
                                InputValidity::Unchecked> tsl)
            {
                for (std::size_t index = 0; index < tsl.size(); ++index)
                {
                    auto input = tsl[index];
                    input.make_passive();
                }
            }

            static void eval(In<"tsl", TSL<TsVar<"S">, SIZE<"N">>, InputActivity::Passive,
                                InputValidity::Unchecked> tsl,
                             State<MergeSources> sources, Out<TsVar<"S">> out)
            {
                const auto &restored = sources.ref().restored_times;
                std::size_t selected = tsl.size();
                DateTime latest = MIN_DT;
                for (std::size_t index = 0; index < tsl.size(); ++index)
                {
                    const auto input = tsl[index];
                    if (!input.valid()) { continue; }
                    if (input.modified())
                    {
                        // Explicit source writes tick even when equal.
                        out.apply(input.value());
                        return;
                    }
                    const DateTime modified = changed_at(input.base(), restored, index);
                    if (selected == tsl.size() || modified > latest)
                    {
                        selected = index;
                        latest = modified;
                    }
                }
                if (selected != tsl.size())
                {
                    // Fallback is a republication, not an explicit write:
                    // an equal value must remain silent (issue #823).
                    apply_if_changed(out, tsl[selected].value());
                }
            }

          private:
            static constexpr Int image_version = 1;

            [[nodiscard]] static DateTime changed_at(const TSInputView &input, const std::vector<DateTime> &restored,
                                                     std::size_t index)
            {
                const DateTime reported = input.last_modified_time();
                return restored.empty() ? reported : std::max(reported, restored[index]);
            }

            /** The version, then the time of each input, ``MIN_DT`` for one
                without a value. */
            static NodeCheckpointState capture(const NodeView &node, const CaptureGraphCheckpoint &)
            {
                const auto  inputs   = node.input(node.graph().evaluation_time()).indexed_child_at(0);
                const auto &restored = node.state().checked_as<MergeSources>().restored_times;
                ListBuilder fields{TypeRegistry::instance().scalar_type<Int>()};
                fields.push_back(Int{image_version});
                for (std::size_t index = 0; index < inputs.schema()->fixed_size(); ++index)
                {
                    const auto     input = inputs.indexed_child_at(index);
                    const DateTime time  = input.valid() ? changed_at(input, restored, index) : MIN_DT;
                    fields.push_back(static_cast<Int>(time.time_since_epoch().count()));
                }
                NodeCheckpointState image;
                image.payload = fields.build();
                return image;
            }

            static void restore(const NodeView &node, const NodeCheckpointState &image, DateTime start,
                                const RestoreGraphCheckpoint &)
            {
                if (!image.payload.has_value()) { return; }
                const auto fields = image.payload.view().as_list();
                const auto size   = node.input(start).indexed_child_at(0).schema()->fixed_size();
                if (fields.size() != size + 1 || fields.at(0).checked_as<Int>() != image_version)
                {
                    throw std::invalid_argument("component checkpoint: merge image is not one of its inputs");
                }
                MergeSources sources;
                sources.restored_times.reserve(size);
                for (std::size_t index = 0; index < size; ++index)
                {
                    const DateTime time{DateTime::duration{fields.at(index + 1).checked_as<Int>()}};
                    if (time < MIN_DT || time >= start)
                    {
                        throw std::invalid_argument("component checkpoint: merge input time is outside the cut");
                    }
                    sources.restored_times.push_back(time);
                }
                State<MergeSources>{node.state()}.set(std::move(sources));
            }
        };

        /** ``all_(*args)`` over the packed arguments. The list is non-peered,
            so the node is admitted once any argument is valid and publishes
            nothing before (runtime spec OP-2). An invalid argument reads as
            released hgraph's ``None`` in ``all(args.value)``: falsy. */
        struct all_bool_list
        {
            static constexpr auto name = "all_bool_list";
            // Evaluated at start when arguments are already valid -- a branch
            // or map key started after its sources ticked -- and still not
            // admitted while every argument is invalid (the checked list).
            static constexpr bool schedule_on_start = true;

            static void eval(In<"ts", TSL<TS<Bool>, SIZE<"N">>> ts, Out<TS<Bool>> out)
            {
                Bool result = true;
                for (std::size_t i = 0; i < ts.size() && result; ++i)
                {
                    auto child = ts[i];
                    result = child.valid() && child.value();
                }
                out.set(result);
            }
        };

        /** ``any_(*args)``: as ``all_bool_list``, with ``any(args.value)``. */
        struct any_bool_list
        {
            static constexpr auto name = "any_bool_list";
            // Evaluated at start when arguments are already valid -- a branch
            // or map key started after its sources ticked -- and still not
            // admitted while every argument is invalid (the checked list).
            static constexpr bool schedule_on_start = true;

            static void eval(In<"ts", TSL<TS<Bool>, SIZE<"N">>> ts, Out<TS<Bool>> out)
            {
                Bool result = false;
                for (std::size_t i = 0; i < ts.size() && !result; ++i)
                {
                    auto child = ts[i];
                    result = child.valid() && child.value();
                }
                out.set(result);
            }
        };

        [[nodiscard]] inline WiringPortRef pack_bool_arguments(Wiring &w, const VarIn<"args", TS<Bool>> &args)
        {
            auto &registry = TypeRegistry::instance();
            const auto *element = args[0].schema;
            std::vector<WiringPortRef> children;
            children.reserve(args.size());
            for (const WiringPortRef &child : args)
            {
                children.push_back(graph_wiring_detail::adapt_source_for_input(w, element, child));
            }
            return WiringPortRef::structural_source(registry.tsl(element, args.size()), std::move(children));
        }

        [[nodiscard]] inline Port<TS<Bool>> bool_const(Wiring &w, Bool value)
        {
            return wire<const_, TS<Bool>>(w, value);
        }

    }  // namespace control_impl_detail

    namespace control_impl_detail
    {
        /** merge(*tsds, disjoint=True): the LEFTMOST dictionary holding a
            key supplies its element REFERENCE; keys absent from every input
            REMOVE (hgraph's merge_tsd_disjoint as stateless own-output
            reconciliation over the packed inputs). */
        struct merge_tsd_disjoint_node
        {
            static constexpr auto name = "merge_tsd_disjoint";

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                if (output_bound(resolution)) { return; }
                const auto *tsl = fixed_tsl_arg(context, 0);
                if (tsl == nullptr) { return; }
                auto &registry = TypeRegistry::instance();
                const auto *element = time_series_schema_as<AnyTSD>(tsl->element_ts());
                if (element == nullptr) { return; }
                bind_output(
                    resolution, registry.tsd(element->key_type(),
                                             registry.ref(registry.value_element_ts(element))));
            }

            static void eval(In<"tsl", TSL<TSD<ScalarVar<"K">, TsVar<"V">>, SIZE<"N">>,
                                InputValidity::Unchecked> tsl,
                             Out<TsVar<"__out__">> out)
            {
                // Insertion-ordered and keyed, so the leftmost dictionary holding
                // a key wins without searching what has been collected so far --
                // that search made every evaluation quadratic in the live keys.
                ankerl::unordered_dense::map<Value, Value, ValueHash, ValueEqual> pairs;
                const std::size_t size = tsl.size();
                for (std::size_t index = 0; index < size; ++index)
                {
                    TSDInputView dict{tsl[index].base().borrowed_ref()};
                    for (auto &&[key, child] : dict.items())
                    {
                        if (!child.valid() || pairs.contains(key)) { continue; }
                        pairs.emplace(Value{key}, Value{child.reference()});
                    }
                }
                collection_impl_detail::publish_tsd_refs(static_cast<const TSOutputView &>(out), pairs.values());
            }
        };
    }  // namespace control_impl_detail

    /** The graph overload gating merge's ``disjoint=True`` calling shape:
        collect the variadic dictionaries and wire the erased node. */
    struct merge_tsd_disjoint_graph_impl
    {
        static constexpr auto name = "merge_tsd_disjoint_graph";

        static auto defaults() { return std::tuple{arg<"disjoint">(Bool{false})}; }

        [[nodiscard]] static const TSValueTypeMetaData *first_dict_arg(OperatorCallContext context)
        {
            // The VarIn tail normalises AFTER the scalar: scan for the first
            // time-series argument.
            for (std::size_t index = 0; index < context.args.size(); ++index)
            {
                if (const auto *schema = time_series_schema_at_as<AnyTSD>(context, index)) { return schema; }
            }
            return nullptr;
        }

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            const Bool *disjoint = context.scalar_as<Bool>("disjoint");
            if (disjoint == nullptr || !*disjoint) { return false; }
            return first_dict_arg(context) != nullptr;
        }

        static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
        {
            if (output_bound(resolution)) { return; }
            const auto *schema = first_dict_arg(context);
            if (schema == nullptr) { return; }
            auto &registry = TypeRegistry::instance();
            bind_output(
                resolution,
                registry.tsd(schema->key_type(), registry.ref(registry.value_element_ts(schema))));
        }

        static WiringPortRef compose(Wiring &w, VarIn<"tsl", TSD<ScalarVar<"K">, TsVar<"V">>> ts,
                                     Scalar<"disjoint", Bool>)
        {
            if (ts.empty()) { throw std::invalid_argument("merge requires at least one input"); }
            auto &registry = TypeRegistry::instance();
            // A VarIn element is already observed by binding (value_argument).
            const auto *element = ts[0].schema;
            std::vector<WiringPortRef> children;
            children.reserve(ts.size());
            for (const WiringPortRef &child : ts)
            {
                children.push_back(graph_wiring_detail::adapt_source_for_input(w, element, child));
            }
            WiringPortRef packed =
                WiringPortRef::structural_source(registry.tsl(element, ts.size()), std::move(children));
            std::array<WiringArg, 1> args{};
            args[0].kind = WiringArg::Kind::TimeSeries;
            args[0].port = packed;
            auto result = wire_operator(w, "merge_tsd_disjoint", {args.data(), args.size()}, true);
            return result.output.erased();
        }
    };

    /** merge over TSDs is PER-KEY (hgraph's merge_tsd): map_(merge, *tsl)
        recurses the merge into each key's elements. Whole-dict reduce (the
        generic merge below) would take the last-modified dict wholesale. */
    struct merge_tsd_graph_impl
    {
        static constexpr auto name = "merge_tsd";

        static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
        {
            if (output_bound(resolution)) { return; }
            const TSValueTypeMetaData *schema = time_series_schema_at_as<AnyTSD>(context, 0);
            if (schema == nullptr) { return; }
            bind_output(resolution, schema);
        }

        static auto compose(Wiring &w, VarIn<"tsl", TSD<ScalarVar<"K">, TsVar<"V">>> ts)
        {
            if (ts.empty()) { throw std::invalid_argument("merge requires at least one input"); }
            return wire<map_>(w, fn<merge>(), ts);
        }
    };

    /** merge over ONE fixed TSL argument expands its elements as the
        variadic inputs (hgraph's ``*tsl: TSL[...]`` calling shape). */
    struct merge_tsl_graph_impl
    {
        static constexpr auto name = "merge_tsl";

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            if (context.args.size() != 1) { return false; }
            return fixed_tsl_arg(context, 0) != nullptr;
        }

        static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
        {
            if (output_bound(resolution)) { return; }
            const TSValueTypeMetaData *schema = fixed_tsl_arg(context, 0);
            if (schema == nullptr) { return; }
            bind_output(resolution, schema->element_ts());
        }

        static WiringPortRef compose(Wiring &w, NamedPort<"tsl", TsVar<"S">> ts)
        {
            const TSValueTypeMetaData *schema = ts.observed().schema;
            std::vector<WiringPortRef> elements;
            elements.reserve(schema->fixed_size());
            for (std::size_t index = 0; index < schema->fixed_size(); ++index)
            {
                elements.push_back(subgraph_wiring_detail::tsl_element_ref(ts.erased(), index,
                                                                           schema->element_ts()));
            }
            return wire_erased_operator(w, "merge", {elements.data(), elements.size()}, true);
        }
    };

    /** merge over bundles or fixed lists is PER-FIELD / PER-POSITION
        (hgraph's merge_tsb / merge_tsl), as merge over dictionaries is per
        key: each child selects among the original sources' same child, so a
        tick of one field publishes that field only. */
    struct merge_items_graph_impl
    {
        static constexpr auto name = "merge_items";

        [[nodiscard]] static bool applies(OperatorCallContext context)
        {
            return context.args.size() > 1 && (time_series_schema_at_as<AnyTSB>(context, 0) != nullptr ||
                                               fixed_tsl_arg(context, 0) != nullptr);
        }

        static bool requires_(const ResolutionMap &, OperatorCallContext context) { return applies(context); }

        static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
        {
            if (output_bound(resolution)) { return; }
            bind_output_like_arg(resolution, context, 0, "S");
        }

        static WiringPortRef compose(Wiring &w, VarIn<"tsl", TsVar<"S">> ts)
        {
            const TSValueTypeMetaData *schema = ts[0].schema;
            const bool        bundle = schema->kind == TSTypeKind::TSB;
            const std::size_t size   = bundle ? schema->field_count() : schema->fixed_size();
            std::vector<WiringPortRef> children;
            children.reserve(size);
            for (std::size_t index = 0; index < size; ++index)
            {
                std::vector<WiringPortRef> sources;
                sources.reserve(ts.size());
                for (const WiringPortRef &source : ts)
                {
                    WiringPortRef item =
                        bundle ? tsb_itemwise_impl_detail::project_field(w, source, *schema, index)
                               : subgraph_wiring_detail::tsl_element_ref(source, index, schema->element_ts());
                    sources.push_back(item.with_arg_tag(source.arg_tag));
                }
                children.push_back(wire_erased_operator(w, "merge", {sources.data(), sources.size()}, true));
            }
            return WiringPortRef::structural_source(schema, std::move(children));
        }
    };

    /** merge over sets is the UNION of the sources (hgraph's merge_tss): a
        member leaves only when no source holds it, and the output is empty,
        not invalid, once no source is valid. */
    struct merge_tss_graph_impl
    {
        static constexpr auto name = "merge_tss";

        static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
        {
            if (output_bound(resolution)) { return; }
            bind_output_like_arg(resolution, context, 0);
        }

        static auto compose(Wiring &w, VarIn<"tsl", TSS<ScalarVar<"K">>> ts)
        {
            if (ts.empty()) { throw std::invalid_argument("merge requires at least one input"); }
            return wire<union_>(w, ts);
        }
    };

    struct merge_graph_impl
    {
        static constexpr auto name = "merge";

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            // TSD arguments merge PER-KEY (merge_tsd_graph_impl), bundles and
            // fixed TSLs PER-ITEM (merge_items_graph_impl), sets as their
            // UNION (merge_tss_graph_impl); ONE fixed TSL argument is the
            // *tsl collection shape (merge_tsl_graph_impl).
            if (merge_items_graph_impl::applies(context)) { return false; }
            const TSValueTypeMetaData *schema = time_series_schema_at(context, 0);
            if (schema == nullptr) { return true; }
            if (time_series_schema_as<AnyTSD>(schema) != nullptr) { return false; }
            if (time_series_schema_as<AnyTSS>(schema) != nullptr) { return false; }
            const auto *tsl = time_series_schema_as<AnyTSL>(schema);
            return !(context.args.size() == 1 && tsl != nullptr && !tsl->is_unbounded_tsl());
        }

        static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
        {
            if (output_bound(resolution)) { return; }
            bind_output_like_arg(resolution, context, 0, "S");
        }

        static auto compose(Wiring &w, VarIn<"tsl", TsVar<"S">> ts)
        {
            if (ts.empty()) { throw std::invalid_argument("merge requires at least one input"); }
            if (ts.size() == 1) { return ts[0]; }
            auto &registry = TypeRegistry::instance();
            WiringPortRef packed = WiringPortRef::structural_source(
                registry.tsl(ts[0].schema, ts.size()),
                std::vector<WiringPortRef>{ts.begin(), ts.end()});
            // merge_list activates its arguments itself, so wiring cannot
            // tell that none would be left.
            if (packed.is_passive_usage())
            {
                throw std::invalid_argument(
                    "passive would deactivate every input of the node — it could never evaluate");
            }
            return wire<control_impl_detail::merge_list>(
                w, Port<void>{w, std::move(packed)}).erased();
        }
    };

}  // namespace hgraph::stdlib

namespace hgraph::static_schema_detail
{
    template <>
    struct scalar_name<stdlib::control_impl_detail::RaceState>
    {
        static constexpr std::string_view value{"stdlib.race_state"};
    };
}  // namespace hgraph::static_schema_detail

namespace hgraph::stdlib
{
    using namespace hgraph::operator_type_resolution;

    struct all_graph_impl
    {
        static constexpr auto name = "all";

        static Port<TS<Bool>> compose(Wiring &w, VarIn<"args", TS<Bool>> args)
        {
            if (args.empty()) { return control_impl_detail::bool_const(w, true); }
            return Port<TS<Bool>>{w, wire<control_impl_detail::all_bool_list>(
                                        w, Port<void>{w, control_impl_detail::pack_bool_arguments(w, args)})
                                        .erased()};
        }
    };

    struct any_graph_impl
    {
        static constexpr auto name = "any";

        static Port<TS<Bool>> compose(Wiring &w, VarIn<"args", TS<Bool>> args)
        {
            if (args.empty()) { return control_impl_detail::bool_const(w, false); }
            return Port<TS<Bool>>{w, wire<control_impl_detail::any_bool_list>(
                                        w, Port<void>{w, control_impl_detail::pack_bool_arguments(w, args)})
                                        .erased()};
        }
    };

    struct all_tsd_impl
    {
        static constexpr bool schedule_on_start = true;

        // Admitted once the dictionary is valid (runtime spec OP-2).
        static void eval(In<"arg", TSD<ScalarVar<"K">, TS<Bool>>> arg,
                         Out<TS<Bool>> out)
        {
            Bool result = true;
            for (auto child : arg.values())
            {
                if (!child.valid() || !child.value())
                {
                    result = false;
                    break;
                }
            }
            out.set(result);
        }
    };

    struct any_tsd_impl
    {
        static constexpr bool schedule_on_start = true;

        // Admitted once the dictionary is valid (runtime spec OP-2).
        static void eval(In<"arg", TSD<ScalarVar<"K">, TS<Bool>>> arg,
                         Out<TS<Bool>> out)
        {
            Bool result = false;
            for (auto child : arg.values())
            {
                if (child.valid() && child.value())
                {
                    result = true;
                    break;
                }
            }
            out.set(result);
        }
    };

    /**
     * The race node (hgraph semantics, release/0.5 _flow_control.race_default):
     * the winner is the candidate whose TARGET was valid first; a winner
     * that goes invalid triggers a re-race. The ``ts`` input carries the
     * candidate REFERENCES; references alone do not tick when a target
     * becomes valid, so the ``values`` input binds the candidates
     * DEREFERENCED (hgraph's hidden ``_values`` input) - a target validity
     * change wakes the node. hgraph toggles ``_values`` active/passive
     * around winner changes as an optimisation; here it stays active (the
     * output still only ticks on winner change or winner-reference change).
     */
    struct race_ref_impl
    {
        static void eval(In<"ts", TSL<REF<TsVar<"S">>, SIZE<"N">>, InputValidity::Unchecked> ts,
                         In<"values", TSL<TsVar<"S">, SIZE<"N">>, InputValidity::Unchecked> values,
                         State<control_impl_detail::RaceState> state,
                         DateTime now,
                         Out<REF<TsVar<"S">>> out)
        {
            static_cast<void>(values);   // wake-up only; reads go through the references
            auto &current = state.modify();
            control_impl_detail::ensure_race_state_size(current, ts.size());

            for (std::size_t i = 0; i < ts.size(); ++i)
            {
                const auto ref = ts[i];
                if (control_impl_detail::ref_input_valid(ref.base()))
                {
                    if (current.first_valid_times[i] == MAX_DT) { current.first_valid_times[i] = now; }
                }
                else { current.first_valid_times[i] = MAX_DT; }
            }

            std::size_t winner     = control_impl_detail::no_race_winner;
            DateTime    first_time = MAX_DT;
            for (std::size_t i = 0; i < current.first_valid_times.size(); ++i)
            {
                const DateTime candidate = current.first_valid_times[i];
                if (candidate < first_time)
                {
                    first_time = candidate;
                    winner     = i;
                }
            }

            if (winner != control_impl_detail::no_race_winner)
            {
                if (winner != current.winner || ts[winner].modified())
                {
                    // Publish the winner's reference VIEW (the if_/route_
                    // pattern): Out<REF>::set would copy the reference twice
                    // and normalize under two registry locks per change.
                    // Schema compatibility is wiring's guarantee — every
                    // candidate was adapted to the same REF schema.
                    const auto &erased   = static_cast<const TSOutputView &>(out);
                    auto        mutation = erased.begin_mutation(erased.evaluation_time());
                    static_cast<void>(mutation.copy_value_from(ts[winner].base().value()));
                }
                current.winner = winner;
            }
            else { current.winner = control_impl_detail::no_race_winner; }
        }
    };

    struct race_graph_impl
    {
        static constexpr auto name = "race";

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            if (context.args.empty()) { return false; }
            const auto *schema = time_series_schema_at(context, 0);
            if (schema == nullptr) { return false; }
            for (const WiringArg &arg : context.args)
            {
                if (arg.kind != WiringArg::Kind::TimeSeries ||
                    !time_series_schema_equivalent(schema, time_series_schema(arg)))
                {
                    return false;
                }
            }
            return true;
        }

        static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
        {
            if (context.args.empty() || context.args[0].kind != WiringArg::Kind::TimeSeries) { return; }
            auto       &registry = TypeRegistry::instance();
            const auto *schema   = time_series_schema_at(context, 0);
            resolution.bind_ts("S", schema);
            resolution.bind_size("N", context.args.size());
            resolution.bind_ts("__out__", registry.ref(schema));
        }

        static WiringPortRef compose(Wiring &w, VarIn<"ts", TsVar<"S">> ts)
        {
            if (ts.empty()) { throw std::invalid_argument("race requires at least one input"); }

            auto       &registry   = TypeRegistry::instance();
            // A VarIn element is already observed by binding (value_argument).
            const auto *target     = ts[0].schema;
            const auto *ref_schema = registry.ref(target);
            std::vector<WiringPortRef> children;
            children.reserve(ts.size());
            for (const WiringPortRef &port : ts)
            {
                children.push_back(graph_wiring_detail::adapt_source_for_input(w, ref_schema, port));
            }

            WiringPortRef packed = WiringPortRef::structural_source(registry.tsl(ref_schema, ts.size()),
                                                                    std::move(children));
            std::vector<WiringPortRef> value_children{ts.begin(), ts.end()};
            WiringPortRef values = WiringPortRef::structural_source(registry.tsl(target, ts.size()),
                                                                    std::move(value_children));
            return wire<race_ref_impl>(w, Port<void>{w, std::move(packed)}, Port<void>{w, std::move(values)})
                .erased();
        }
    };

    struct race_tsd_graph_impl
    {
        static constexpr auto name = "reduce_tsd_with_race";

        static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
        {
            auto &registry = TypeRegistry::instance();
            for (const WiringArg &arg : context.args)
            {
                const auto *schema = time_series_schema_as<AnyTSD>(arg);
                if (schema == nullptr || schema->element_ts() == nullptr) { continue; }
                const auto *element = schema->element_ts();
                const auto *out     = element->kind == TSTypeKind::REF ? element
                                                                       : registry.ref(registry.value_element_ts(schema));
                higher_order_impl_detail::bind_graph_output(resolution, out, "O");
                return;
            }
        }

        static WiringPortRef compose(Wiring &w, NamedPort<"tsd", TSD<ScalarVar<"K">, REF<TsVar<"S">>>> tsd)
        {
            const WiringPortRef source = tsd.erased();
            if (time_series_schema_as<AnyTSD>(source.schema) == nullptr)
            {
                throw std::invalid_argument("reduce_tsd_with_race requires a TSD<K, REF<OUT>> input");
            }
            NodeBuilder builder = make_race_tsd_node(*source.schema);
            std::array<WiringPortRef, 1> inputs{source};
            return w.add_node(std::type_index(typeid(race_tsd_graph_impl)), std::move(builder),
                              std::span<const WiringPortRef>{inputs.data(), inputs.size()}, Value{});
        }
    };

    struct if_ref_impl
    {
        using output_schema = UnNamedTSB<Field<"true", REF<TsVar<"S">>>, Field<"false", REF<TsVar<"S">>>>;

        static void start(In<"ts", REF<TsVar<"S">>, InputValidity::Unchecked> ts,
                          State<TimeSeriesReference> empty)
        {
            // Built once at start; the per-tick path publishes by
            // copy_value_from — no reference wrapping, no registry lookups
            // (the 2026-07-02 lock-free ruling). Schema compatibility is
            // wiring's guarantee: the ts input and both output fields share
            // one TsVar.
            empty.set(TimeSeriesReference::empty(ts.base().schema()->referenced_ts()));
        }

        static void eval(In<"condition", TS<Bool>> condition,
                         In<"ts", REF<TsVar<"S">>, InputValidity::Unchecked> ts,
                         State<TimeSeriesReference> empty,
                         Out<output_schema> out)
        {
            const auto publish = [](const TSOutputView &field_out, const ValueView &reference) {
                auto mutation = field_out.begin_mutation(field_out.evaluation_time());
                static_cast<void>(mutation.copy_value_from(reference));
            };
            const auto true_out   = out.template field<"true">();
            const auto false_out  = out.template field<"false">();
            const auto &selected   = condition.value() ? true_out : false_out;
            const auto &deselected = condition.value() ? false_out : true_out;
            if (ts.valid()) { publish(selected, ts.base().value()); }
            else { publish(selected, empty.view()); }
            publish(deselected, empty.view());
        }
    };

    struct route_by_index_ref_impl
    {
        static void start(In<"ts", REF<TsVar<"S">>, InputValidity::Unchecked> ts,
                          State<TimeSeriesReference> empty)
        {
            // Same contract as if_ref_impl: state-held empty reference,
            // per-tick copy_value_from only.
            empty.set(TimeSeriesReference::empty(ts.base().schema()->referenced_ts()));
        }

        static void eval(In<"index", TS<Int>> index,
                         In<"ts", REF<TsVar<"S">>, InputValidity::Unchecked> ts,
                         State<TimeSeriesReference> empty,
                         Out<TSL<REF<TsVar<"S">>, SIZE<"N">>> out)
        {
            const Int selected_index = index.value();
            for (std::size_t i = 0; i < out.size(); ++i)
            {
                const bool routed = selected_index >= 0 &&
                                    static_cast<std::size_t>(selected_index) == i && ts.valid();
                const auto element = out[i];
                auto mutation = element.begin_mutation(element.evaluation_time());
                if (routed) { static_cast<void>(mutation.copy_value_from(ts.base().value())); }
                else { static_cast<void>(mutation.copy_value_from(empty.view())); }
            }
        }
    };

    struct if_true_impl
    {
        static void eval(In<"condition", TS<Bool>> condition,
                         Scalar<"tick_once_only", Bool> tick_once_only,
                         State<Bool> ticked,
                         Out<TS<Bool>> out)
        {
            if (!condition.value()) { return; }
            if (!tick_once_only.value() || !ticked.get())
            {
                out.set(true);
                ticked.set(true);
            }
        }

        static auto defaults()
        {
            return std::tuple{arg<"tick_once_only">(Bool{false})};
        }
    };

    struct if_then_else_impl
    {
        /** hgraph parity: REFERENCE-based - publishes the SELECTED branch's
            reference with same-reference dedup. Value ticks flow THROUGH
            the reference; a condition re-tick that selects the same target
            does not re-emit. */
        static void eval(In<"condition", TS<Bool>> condition,
                         In<"true_value", REF<TsVar<"S">>, InputValidity::Unchecked> true_value,
                         In<"false_value", REF<TsVar<"S">>, InputValidity::Unchecked> false_value,
                         Out<REF<TsVar<"S">>> out)
        {
            const TSInputView &selected = condition.value() ? true_value.base() : false_value.base();
            if (!(condition.modified() || selected.modified())) { return; }
            if (!selected.valid()) { return; }
            auto reference = selected.value();
            if (out.valid() &&
                out.value().checked_as<TimeSeriesReference>().repeats(reference.checked_as<TimeSeriesReference>()))
            {
                return;
            }
            const auto &erased = static_cast<const TSOutputView &>(out);
            auto mutation = erased.begin_mutation(erased.evaluation_time());
            static_cast<void>(mutation.copy_value_from(reference));
        }
    };

    struct if_cmp_impl
    {
        /** hgraph parity: REFERENCE-based like if_then_else - publishes the
            selected branch's reference with same-reference dedup. */
        static void eval(In<"cmp", TS<CmpResult>> cmp,
                         In<"lt", REF<TsVar<"O">>, InputValidity::Unchecked> lt,
                         In<"eq", REF<TsVar<"O">>, InputValidity::Unchecked> eq,
                         In<"gt", REF<TsVar<"O">>, InputValidity::Unchecked> gt,
                         Out<REF<TsVar<"O">>> out)
        {
            const TSInputView &selected = cmp.value() == CmpResult::LT ? lt.base()
                                      : cmp.value() == CmpResult::EQ ? eq.base()
                                                                     : gt.base();
            if (!(cmp.modified() || selected.modified())) { return; }
            if (!selected.valid()) { return; }
            auto reference = selected.value();
            if (out.valid() &&
                out.value().checked_as<TimeSeriesReference>().repeats(reference.checked_as<TimeSeriesReference>()))
            {
                return;
            }
            const auto &erased = static_cast<const TSOutputView &>(out);
            auto mutation = erased.begin_mutation(erased.evaluation_time());
            static_cast<void>(mutation.copy_value_from(reference));
        }
    };

    void register_control_operators();
}  // namespace hgraph::stdlib

#endif  // HGRAPH_LIB_STD_OPERATORS_IMPL_CONTROL_IMPL_H
