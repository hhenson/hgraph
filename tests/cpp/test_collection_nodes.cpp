#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/lib/testing/record_replay.h>
#include <hgraph/runtime/runtime.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/static_node.h>
#include <hgraph/types/time_series/ts_delta.h>

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <iostream>
#include <map>

#include <cmath>
#include <cstdint>

#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

namespace
{
    using namespace hgraph;
    using namespace hgraph::testing;
    using namespace std::string_literals;

    using IntDict = TSD<Str, TS<Int>>;
    using IntWindow = TSW<Int, 3, 1>;
    using Quote = TSB<"Quote", Field<"bid", TS<Int>>, Field<"ask", TS<Int>>>;
    using QuoteList = TSL<Quote, 2>;
    using QuoteDict = TSD<Str, Quote>;
    using PartitionedIntDict = TSD<Str, TSD<Int, TS<Int>>>;
    using NestedPartitionedIntDict = TSD<Str, TSD<Str, TSD<Int, TS<Int>>>>;
    using FlattenedIntDict = TSD<Int, TS<Int>>;
    using FlattenedNestedIntDict = TSD<Str, TSD<Int, TS<Int>>>;
    using FlattenedIntRefDict = TSD<Int, REF<TS<Int>>>;
    using FlattenedNestedIntRefDict = TSD<Str, REF<TSD<Int, TS<Int>>>>;

    struct TSDDifferenceSize
    {
        static constexpr auto name = "tsd_difference_size";

        static Port<TS<Int>> compose(Wiring &w, Port<TSD<Int, TS<Int>>> lhs,
                                     Port<TSD<Int, TS<Int>>> rhs)
        {
            auto difference = wire<stdlib::sub_>(w, lhs, rhs).as<TSD<Int, TS<Int>>>();
            auto keys = wire<stdlib::keys_>(w, difference).as<TSS<Int>>();
            return wire<stdlib::len_>(w, keys).as<TS<Int>>();
        }
    };

    struct UnpartitionIntLeaves
    {
        static constexpr auto name = "unpartition_int_leaves";

        static Port<TSD<Int, TS<Int>>> compose(Wiring &w, Port<PartitionedIntDict> ts)
        {
            auto flattened = wire<stdlib::unpartition>(w, ts);
            if (flattened.erased().schema != ts_type<FlattenedIntRefDict>())
            {
                throw std::logic_error("unpartition did not preserve scalar leaves by reference");
            }
            return flattened.as<TSD<Int, TS<Int>>>();
        }
    };

    struct UnpartitionStructuredLeaves
    {
        static constexpr auto name = "unpartition_structured_leaves";

        static Port<FlattenedNestedIntDict> compose(Wiring &w, Port<NestedPartitionedIntDict> ts)
        {
            auto flattened = wire<stdlib::unpartition>(w, ts);
            if (flattened.erased().schema != ts_type<FlattenedNestedIntRefDict>())
            {
                throw std::logic_error("unpartition did not preserve structured leaves by reference");
            }
            return flattened.as<FlattenedNestedIntDict>();
        }
    };

    struct DefaultUnpartitionedLeaves
    {
        static constexpr auto name = "default_unpartitioned_leaves";

        static Port<FlattenedIntDict> compose(Wiring &w, Port<PartitionedIntDict> primary,
                                              Port<FlattenedIntDict> fallback)
        {
            auto flattened = wire<stdlib::unpartition>(w, primary);
            if (flattened.erased().schema != ts_type<FlattenedIntRefDict>())
            {
                throw std::logic_error("unpartition did not expose reference leaves");
            }
            return wire<stdlib::default_>(w, flattened, fallback).as<FlattenedIntDict>();
        }
    };

    struct DictSpread
    {
        static constexpr auto name = "dict_spread";
        static void           eval(In<"in", TS<Int>> in, Out<IntDict> out)
        {
            out["a"s].set(in.value());
            if (in.value() >= 2) { out["b"s].set(in.value() * 10); }
        }
    };

    struct DictTotal
    {
        static constexpr auto name = "dict_total";
        static void           eval(In<"d", IntDict> d, Out<TS<Int>> out)
        {
            Int total = 0;
            for (auto &&[key, child] : d.valid_items())
            {
                static_cast<void>(key);
                total += child.value();
            }
            out.set(total);
        }
    };

    struct DictGraph
    {
        static constexpr auto name = "dict_graph";
        static void           compose(Wiring &w)
        {
            auto src = wire<stdlib::replay_impl, TS<Int>>(w, Str{"in"});
            auto d   = wire<DictSpread>(w, src);
            auto sum = wire<DictTotal>(w, d);
            wire<stdlib::dense_record_impl>(w, sum, Str{"out"});
        }
    };

    struct DictDeltaGraph
    {
        static constexpr auto name = "dict_delta_graph";
        static void           compose(Wiring &w)
        {
            auto src = wire<stdlib::replay_impl, IntDict>(w, Str{"in"});
            wire<stdlib::dense_record_impl>(w, src, Str{"out"});
        }
    };

    struct WindowPush
    {
        static constexpr auto name = "window_push";
        static void           eval(In<"in", TS<Int>> in, Out<IntWindow> out) { out.push(in.value()); }
    };

    struct WindowTotal
    {
        static constexpr auto name = "window_total";
        static void           eval(In<"w", IntWindow> w, Out<TS<Int>> out)
        {
            Int total = 0;
            for (std::size_t i = 0; i < w.size(); ++i) { total += w[i]; }
            out.set(total);
        }
    };

    struct WindowGraph
    {
        static constexpr auto name = "window_graph";
        static void           compose(Wiring &w)
        {
            auto src = wire<stdlib::replay_impl, TS<Int>>(w, Str{"in"});
            auto win = wire<WindowPush>(w, src);
            auto sum = wire<WindowTotal>(w, win);
            wire<stdlib::dense_record_impl>(w, sum, Str{"out"});
        }
    };

    struct WindowDeltaGraph
    {
        static constexpr auto name = "window_delta_graph";
        static void           compose(Wiring &w)
        {
            auto src = wire<stdlib::replay_impl, IntWindow>(w, Str{"in"});
            wire<stdlib::dense_record_impl>(w, src, Str{"out"});
        }
    };

    struct QuoteSpread
    {
        static constexpr auto name = "quote_spread";
        static void           eval(In<"in", TS<Int>> in, Out<Quote> out)
        {
            out.field<"bid">().set(in.value());
            out.field<"ask">().set(in.value() * 10);
        }
    };

    struct QuoteTotal
    {
        static constexpr auto name = "quote_total";
        static void           eval(In<"q", Quote> q, Out<TS<Int>> out)
        {
            out.set(q.field<"bid">().value() + q.field<"ask">().value());
        }
    };

    struct QuoteGraph
    {
        static constexpr auto name = "quote_graph";
        static void           compose(Wiring &w)
        {
            auto src = wire<stdlib::replay_impl, TS<Int>>(w, Str{"in"});
            auto q   = wire<QuoteSpread>(w, src);
            auto sum = wire<QuoteTotal>(w, q);
            wire<stdlib::dense_record_impl>(w, sum, Str{"out"});
        }
    };

    struct QuoteDeltaGraph
    {
        static constexpr auto name = "quote_delta_graph";
        static void           compose(Wiring &w)
        {
            auto src = wire<stdlib::replay_impl, Quote>(w, Str{"in"});
            wire<stdlib::dense_record_impl>(w, src, Str{"out"});
        }
    };

    struct QuoteListDeltaGraph
    {
        static constexpr auto name = "quote_list_delta_graph";
        static void           compose(Wiring &w)
        {
            auto src = wire<stdlib::replay_impl, QuoteList>(w, Str{"in"});
            wire<stdlib::dense_record_impl>(w, src, Str{"out"});
        }
    };

    struct QuoteDictDeltaGraph
    {
        static constexpr auto name = "quote_dict_delta_graph";
        static void           compose(Wiring &w)
        {
            auto src = wire<stdlib::replay_impl, QuoteDict>(w, Str{"in"});
            wire<stdlib::dense_record_impl>(w, src, Str{"out"});
        }
    };

    struct Pulse
    {
        static constexpr auto name = "pulse";
        static void           eval(In<"in", TS<Int>> in, Out<SIGNAL> out)
        {
            static_cast<void>(in);
            out.tick();
        }
    };

    struct CountPulses
    {
        static constexpr auto name = "count_pulses";
        static void           eval(In<"pulse", SIGNAL> pulse, State<Int> count, Out<TS<Int>> out)
        {
            if (pulse.ticked())
            {
                const Int next = count.get() + 1;
                count.set(next);
                out.set(next);
            }
        }
    };

    struct SignalGraph
    {
        static constexpr auto name = "signal_graph";
        static void           compose(Wiring &w)
        {
            auto src = wire<stdlib::replay_impl, TS<Int>>(w, Str{"in"});
            auto sig = wire<Pulse>(w, src);
            auto cnt = wire<CountPulses>(w, sig);
            wire<stdlib::dense_record_impl>(w, cnt, Str{"out"});
        }
    };

    struct SignalFromTsGraph
    {
        static constexpr auto name = "signal_from_ts_graph";
        static void           compose(Wiring &w)
        {
            auto src = wire<stdlib::replay_impl, TS<Int>>(w, Str{"in"});
            auto cnt = wire<CountPulses>(w, src);
            wire<stdlib::dense_record_impl>(w, cnt, Str{"out"});
        }
    };

    struct SignalFromDictGraph
    {
        static constexpr auto name = "signal_from_dict_graph";
        static void           compose(Wiring &w)
        {
            auto src = wire<stdlib::replay_impl, TS<Int>>(w, Str{"in"});
            auto d   = wire<DictSpread>(w, src);
            auto cnt = wire<CountPulses>(w, d);
            wire<stdlib::dense_record_impl>(w, cnt, Str{"out"});
        }
    };

    struct SignalFromWindowGraph
    {
        static constexpr auto name = "signal_from_window_graph";
        static void           compose(Wiring &w)
        {
            auto src = wire<stdlib::replay_impl, TS<Int>>(w, Str{"in"});
            auto win = wire<WindowPush>(w, src);
            auto cnt = wire<CountPulses>(w, win);
            wire<stdlib::dense_record_impl>(w, cnt, Str{"out"});
        }
    };

    struct SignalDeltaToBool
    {
        static constexpr auto name = "signal_delta_to_bool";
        static void           eval(In<"pulse", SIGNAL> pulse, Out<TS<bool>> out)
        {
            Value delta = capture_delta(pulse.base());
            out.set(delta.view().checked_as<bool>());
        }
    };

    struct SignalDeltaFromTsGraph
    {
        static constexpr auto name = "signal_delta_from_ts_graph";
        static void           compose(Wiring &w)
        {
            auto src = wire<stdlib::replay_impl, TS<Int>>(w, Str{"in"});
            auto out = wire<SignalDeltaToBool>(w, src);
            wire<stdlib::dense_record_impl>(w, out, Str{"out"});
        }
    };

    struct MirrorWindowForEvalNode
    {
        static constexpr auto name = "mirror_window_for_eval_node";
        static void           eval(In<"w", IntWindow> w, Out<IntWindow> out)
        {
            if (w.modified()) { out.apply(w.delta()); }
        }
    };

    struct MirrorSignalForEvalNode
    {
        static constexpr auto name = "mirror_signal_for_eval_node";
        static void           eval(In<"pulse", SIGNAL> pulse, Out<SIGNAL> out)
        {
            if (pulse.ticked()) { out.tick(); }
        }
    };
}  // namespace

TEST_CASE("collections: TSD typed output creates keys and typed input iterates child values")
{
    (void)TypeRegistry::instance().register_scalar<Int>("int");
    (void)TypeRegistry::instance().register_scalar<std::string>("string");

    GraphBuilder gb = build_graph<DictGraph>();
    testing::set_replay_values<Int>(gb.global_state(), "in", {1, 2, 3});

    GraphExecutorBuilder eb;
    eb.graph_builder(std::move(gb)).start_time(MIN_ST).end_time(MIN_ST + TimeDelta{10});
    GraphExecutorValue ex = eb.make_executor();
    ex.view().run();

    CHECK_OUTPUT(testing::get_recorded_values<Int>(ex.view().graph().global_state(), "out"), {1, 22, 33});
}

TEST_CASE("collections: TSD replay and record round-trip removed and modified deltas")
{
    (void)TypeRegistry::instance().register_scalar<Int>("int");
    (void)TypeRegistry::instance().register_scalar<std::string>("string");

    const std::vector<std::optional<Value>> deltas{
        dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}}),
        dict_delta<Str, TS<Int>>({{"a"s, 5}}, {"b"s}),
        dict_delta<Str, TS<Int>>({{"b"s, 9}}),
    };

    GraphBuilder gb = build_graph<DictDeltaGraph>();
    testing::set_replay_deltas(gb.global_state(), "in", deltas);

    GraphExecutorBuilder eb;
    eb.graph_builder(std::move(gb)).start_time(MIN_ST).end_time(MIN_ST + TimeDelta{10});
    GraphExecutorValue ex = eb.make_executor();
    ex.view().run();

    CHECK_OUTPUT(testing::get_recorded_deltas(ex.view().graph().global_state(), "out"),
                 {dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}}),
                  dict_delta<Str, TS<Int>>({{"a"s, 5}}, {"b"s}),
                  dict_delta<Str, TS<Int>>({{"b"s, 9}})});
}

TEST_CASE("collections: TSW typed output pushes values and typed input reads the window")
{
    (void)TypeRegistry::instance().register_scalar<Int>("int");

    GraphBuilder gb = build_graph<WindowGraph>();
    testing::set_replay_values<Int>(gb.global_state(), "in", {1, 2, 3, 4});

    GraphExecutorBuilder eb;
    eb.graph_builder(std::move(gb)).start_time(MIN_ST).end_time(MIN_ST + TimeDelta{10});
    GraphExecutorValue ex = eb.make_executor();
    ex.view().run();

    CHECK_OUTPUT(testing::get_recorded_values<Int>(ex.view().graph().global_state(), "out"), {1, 3, 6, 9});
}

TEST_CASE("collections: TSW replay accepts scalar samples and records additions and evictions")
{
    (void)TypeRegistry::instance().register_scalar<Int>("int");

    const std::vector<std::optional<Value>> deltas{Value{Int{1}}, Value{Int{2}}, Value{Int{3}}, Value{Int{4}}};

    GraphBuilder gb = build_graph<WindowDeltaGraph>();
    testing::set_replay_deltas(gb.global_state(), "in", deltas);

    GraphExecutorBuilder eb;
    eb.graph_builder(std::move(gb)).start_time(MIN_ST).end_time(MIN_ST + TimeDelta{10});
    GraphExecutorValue ex = eb.make_executor();
    ex.view().run();

    CHECK_OUTPUT(testing::get_recorded_deltas(ex.view().graph().global_state(), "out"),
                 {window_delta<Int>(1), window_delta<Int>(2), window_delta<Int>(3),
                  window_delta<Int>(4, {{1, MIN_ST}})});
}

TEST_CASE("collections: eval_node accepts scalar window samples and returns canonical deltas")
{
    (void)TypeRegistry::instance().register_scalar<Int>("int");

    CHECK_OUTPUT(testing::eval_node<MirrorWindowForEvalNode>({1, none, 3, 4}),
                 {window_delta<Int>(1), none, window_delta<Int>(3), window_delta<Int>(4)});
}

TEST_CASE("collections: TSB typed field selectors work through node wiring")
{
    (void)TypeRegistry::instance().register_scalar<Int>("int");

    GraphBuilder gb = build_graph<QuoteGraph>();
    testing::set_replay_values<Int>(gb.global_state(), "in", {1, 2, 3});

    GraphExecutorBuilder eb;
    eb.graph_builder(std::move(gb)).start_time(MIN_ST).end_time(MIN_ST + TimeDelta{10});
    GraphExecutorValue ex = eb.make_executor();
    ex.view().run();

    CHECK_OUTPUT(testing::get_recorded_values<Int>(ex.view().graph().global_state(), "out"), {11, 22, 33});
}

TEST_CASE("collections: TSB replay and record round-trip sparse field deltas")
{
    (void)TypeRegistry::instance().register_scalar<Int>("int");

    const std::vector<std::optional<Value>> deltas{
        tsb_delta<Quote>(1, 10),
        tsb_delta<Quote>(std::nullopt, 20),
        tsb_delta<Quote>(3, std::nullopt),
    };

    GraphBuilder gb = build_graph<QuoteDeltaGraph>();
    testing::set_replay_deltas(gb.global_state(), "in", deltas);

    GraphExecutorBuilder eb;
    eb.graph_builder(std::move(gb)).start_time(MIN_ST).end_time(MIN_ST + TimeDelta{10});
    GraphExecutorValue ex = eb.make_executor();
    ex.view().run();

    CHECK_OUTPUT(testing::get_recorded_deltas(ex.view().graph().global_state(), "out"),
                 {tsb_delta<Quote>(1, 10), tsb_delta<Quote>(std::nullopt, 20), tsb_delta<Quote>(3, std::nullopt)});
}

TEST_CASE("collections: TSL and TSD replay and record recurse through TSB children")
{
    (void)TypeRegistry::instance().register_scalar<Int>("int");
    (void)TypeRegistry::instance().register_scalar<std::string>("string");

    {
        const std::vector<std::optional<Value>> deltas{
            list_delta<Quote>({{0, tsb_delta<Quote>(1, 10)}, {1, tsb_delta<Quote>(2, 20)}}),
            list_delta<Quote>({{1, tsb_delta<Quote>(std::nullopt, 30)}}),
            list_delta<Quote>({{0, tsb_delta<Quote>(4, std::nullopt)}}),
        };

        GraphBuilder gb = build_graph<QuoteListDeltaGraph>();
        testing::set_replay_deltas(gb.global_state(), "in", deltas);

        GraphExecutorBuilder eb;
        eb.graph_builder(std::move(gb)).start_time(MIN_ST).end_time(MIN_ST + TimeDelta{10});
        GraphExecutorValue ex = eb.make_executor();
        ex.view().run();

        CHECK_OUTPUT(testing::get_recorded_deltas(ex.view().graph().global_state(), "out"),
                     {list_delta<Quote>({{0, tsb_delta<Quote>(1, 10)}, {1, tsb_delta<Quote>(2, 20)}}),
                      list_delta<Quote>({{1, tsb_delta<Quote>(std::nullopt, 30)}}),
                      list_delta<Quote>({{0, tsb_delta<Quote>(4, std::nullopt)}})});
    }

    {
        const std::vector<std::optional<Value>> deltas{
            dict_delta<Str, Quote>({{"a"s, tsb_delta<Quote>(1, 10)}, {"b"s, tsb_delta<Quote>(2, 20)}}),
            dict_delta<Str, Quote>({{"a"s, tsb_delta<Quote>(std::nullopt, 30)}}, {"b"s}),
            dict_delta<Str, Quote>({{"b"s, tsb_delta<Quote>(4, std::nullopt)}}),
        };

        GraphBuilder gb = build_graph<QuoteDictDeltaGraph>();
        testing::set_replay_deltas(gb.global_state(), "in", deltas);

        GraphExecutorBuilder eb;
        eb.graph_builder(std::move(gb)).start_time(MIN_ST).end_time(MIN_ST + TimeDelta{10});
        GraphExecutorValue ex = eb.make_executor();
        ex.view().run();

        CHECK_OUTPUT(testing::get_recorded_deltas(ex.view().graph().global_state(), "out"),
                     {dict_delta<Str, Quote>({{"a"s, tsb_delta<Quote>(1, 10)}, {"b"s, tsb_delta<Quote>(2, 20)}}),
                      dict_delta<Str, Quote>({{"a"s, tsb_delta<Quote>(std::nullopt, 30)}}, {"b"s}),
                      dict_delta<Str, Quote>({{"b"s, tsb_delta<Quote>(4, std::nullopt)}})});
    }
}

TEST_CASE("collections: SIGNAL typed output ticks and typed input observes the tick")
{
    (void)TypeRegistry::instance().register_scalar<Int>("int");
    (void)TypeRegistry::instance().register_scalar<bool>("bool");

    GraphBuilder gb = build_graph<SignalGraph>();
    testing::set_replay_values<Int>(gb.global_state(), "in", {1, 2, 3});

    GraphExecutorBuilder eb;
    eb.graph_builder(std::move(gb)).start_time(MIN_ST).end_time(MIN_ST + TimeDelta{10});
    GraphExecutorValue ex = eb.make_executor();
    ex.view().run();

    CHECK_OUTPUT(testing::get_recorded_values<Int>(ex.view().graph().global_state(), "out"), {1, 2, 3});
}

TEST_CASE("collections: SIGNAL input binds directly to a scalar TS output")
{
    (void)TypeRegistry::instance().register_scalar<Int>("int");

    GraphBuilder gb = build_graph<SignalFromTsGraph>();
    testing::set_replay_values<Int>(gb.global_state(), "in", {1, none, 3});

    GraphExecutorBuilder eb;
    eb.graph_builder(std::move(gb)).start_time(MIN_ST).end_time(MIN_ST + TimeDelta{10});
    GraphExecutorValue ex = eb.make_executor();
    ex.view().run();

    CHECK_OUTPUT(testing::get_recorded_values<Int>(ex.view().graph().global_state(), "out"), {1, none, 2});
}

TEST_CASE("collections: SIGNAL input binds directly to collection and window outputs")
{
    (void)TypeRegistry::instance().register_scalar<Int>("int");
    (void)TypeRegistry::instance().register_scalar<std::string>("string");

    {
        GraphBuilder gb = build_graph<SignalFromDictGraph>();
        testing::set_replay_values<Int>(gb.global_state(), "in", {1, 2, 3});

        GraphExecutorBuilder eb;
        eb.graph_builder(std::move(gb)).start_time(MIN_ST).end_time(MIN_ST + TimeDelta{10});
        GraphExecutorValue ex = eb.make_executor();
        ex.view().run();

        CHECK_OUTPUT(testing::get_recorded_values<Int>(ex.view().graph().global_state(), "out"), {1, 2, 3});
    }

    {
        GraphBuilder gb = build_graph<SignalFromWindowGraph>();
        testing::set_replay_values<Int>(gb.global_state(), "in", {1, 2, 3});

        GraphExecutorBuilder eb;
        eb.graph_builder(std::move(gb)).start_time(MIN_ST).end_time(MIN_ST + TimeDelta{10});
        GraphExecutorValue ex = eb.make_executor();
        ex.view().run();

        CHECK_OUTPUT(testing::get_recorded_values<Int>(ex.view().graph().global_state(), "out"), {1, 2, 3});
    }
}

TEST_CASE("collections: SIGNAL input bound to TS captures a bool tick delta")
{
    (void)TypeRegistry::instance().register_scalar<Int>("int");
    (void)TypeRegistry::instance().register_scalar<bool>("bool");

    GraphBuilder gb = build_graph<SignalDeltaFromTsGraph>();
    testing::set_replay_values<Int>(gb.global_state(), "in", {1, none, 3});

    GraphExecutorBuilder eb;
    eb.graph_builder(std::move(gb)).start_time(MIN_ST).end_time(MIN_ST + TimeDelta{10});
    GraphExecutorValue ex = eb.make_executor();
    ex.view().run();

    CHECK_OUTPUT(testing::get_recorded_values<bool>(ex.view().graph().global_state(), "out"), {true, none, true});
}

TEST_CASE("collections: eval_node exchanges bool ticks for SIGNAL")
{
    (void)TypeRegistry::instance().register_scalar<bool>("bool");

    CHECK_OUTPUT(testing::eval_node<MirrorSignalForEvalNode>({true, none, true}), {true, none, true});
}

// ---------------------------------------------------------------------------
// keys_ / union operators (operators/collection.h) — the building blocks
// map_ composes for its derived __keys__ lifecycle set.
// ---------------------------------------------------------------------------

TEST_CASE("collections: keys_ mirrors a TSD's key membership as a TSS")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    // The key set is a ZERO-COPY view with DEDICATED modified tracking
    // (stamped only by membership changes): a pure value tick on the dict is
    // silent on the key-set surface.
    CHECK_OUTPUT((eval_node<stdlib::keys_, TSD<Str, TS<Int>>>(
                     values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}}),
                                   dict_delta<Str, TS<Int>>({{"a"s, 9}}),   // value tick: no key change
                                   dict_delta<Str, TS<Int>>({}, {"a"s})))),
                 values<Value>(set_delta<Str>({"a"s, "b"s}, {}),
                               none,
                               set_delta<Str>({}, {"a"s})));
}

TEST_CASE("collections: rekey maps TSD values through scalar key time-series")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::rekey, TSD<Int, TS<Int>>, TSD<Int, TS<Str>>>(
                     values<Value>(none,
                                   dict_delta<Int, TS<Int>>({{1, 1}, {3, 3}}),
                                   dict_delta<Int, TS<Int>>({{2, 2}}),
                                   none,
                                   dict_delta<Int, TS<Int>>({}, {2}),
                                   dict_delta<Int, TS<Int>>({{2, 4}})),
                     values<Value>(dict_delta<Int, TS<Str>>({{1, "a"s}, {2, "b"s}}),
                                   none,
                                   none,
                                   dict_delta<Int, TS<Str>>({{1, "c"s}}),
                                   none,
                                   none))),
                 values<Value>(none,
                               dict_delta<Str, TS<Int>>({{"a"s, 1}}),
                               dict_delta<Str, TS<Int>>({{"b"s, 2}}),
                               dict_delta<Str, TS<Int>>({{"c"s, 1}}, {"a"s}),
                               dict_delta<Str, TS<Int>>({}, {"b"s}),
                               dict_delta<Str, TS<Int>>({{"b"s, 4}})));
}

TEST_CASE("collections: rekey removes output when scalar key mapping is removed")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::rekey, TSD<Int, TS<Int>>, TSD<Int, TS<Str>>>(
                     values<Value>(none,
                                   dict_delta<Int, TS<Int>>({{1, 1}}),
                                   none,
                                   none,
                                   dict_delta<Int, TS<Int>>({{1, 2}})),
                     values<Value>(dict_delta<Int, TS<Str>>({{1, "a"s}}),
                                   none,
                                   dict_delta<Int, TS<Str>>({}, {1}),
                                   none,
                                   none))),
                 values<Value>(none,
                               dict_delta<Str, TS<Int>>({{"a"s, 1}}),
                               dict_delta<Str, TS<Int>>({}, {"a"s}),
                               none,
                               none));
}

TEST_CASE("collections: flip swaps TSD scalar values into keys")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::flip, TSD<Int, TS<Str>>>(
                     values<Value>(dict_delta<Int, TS<Str>>({{1, "a"s}, {2, "b"s}}),
                                   dict_delta<Int, TS<Str>>({{1, "c"s}}),
                                   dict_delta<Int, TS<Str>>({}, {2})))),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}}),
                               dict_delta<Str, TS<Int>>({{"c"s, 1}}, {"a"s}),
                               dict_delta<Str, TS<Int>>({}, {"b"s})));
}

// hgraph#2345: a target one source leaves may be the target another takes.
TEST_CASE("collections: rekey keeps every live entry when target keys swap or shift")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();
    using Source      = TSD<Int, TS<Int>>;
    const auto source = values<Value>(dict_delta<Int, TS<Int>>({{1, 10}, {2, 20}}), none);
    const auto first  = dict_delta<Str, TS<Int>>({{"x"s, 10}, {"y"s, 20}});
    const auto swap   = values<Value>(first, dict_delta<Str, TS<Int>>({{"x"s, 20}, {"y"s, 10}}));
    const auto shift  = values<Value>(first, dict_delta<Str, TS<Int>>({{"y"s, 10}, {"z"s, 20}}, {"x"s}));

    const auto by_key = [&](Value change) {
        return eval_node<stdlib::rekey, Source, TSD<Int, TS<Str>>>(
            source, values<Value>(dict_delta<Int, TS<Str>>({{1, "x"s}, {2, "y"s}}), std::move(change)));
    };
    CHECK_OUTPUT(by_key(dict_delta<Int, TS<Str>>({{1, "y"s}, {2, "x"s}})), swap);
    CHECK_OUTPUT(by_key(dict_delta<Int, TS<Str>>({{1, "y"s}, {2, "z"s}})), shift);

    const auto by_set = [&](Value change) {
        return eval_node<stdlib::rekey, Source, TSD<Int, TSS<Str>>>(
            source, values<Value>(dict_delta<Int, TSS<Str>>({{1, set_delta<Str>({"x"s}, {})},
                                                             {2, set_delta<Str>({"y"s}, {})}}),
                                  std::move(change)));
    };
    CHECK_OUTPUT(by_set(dict_delta<Int, TSS<Str>>({{1, set_delta<Str>({"y"s}, {"x"s})},
                                                   {2, set_delta<Str>({"x"s}, {"y"s})}})),
                 swap);
    CHECK_OUTPUT(by_set(dict_delta<Int, TSS<Str>>({{1, set_delta<Str>({"y"s}, {"x"s})},
                                                   {2, set_delta<Str>({"z"s}, {"y"s})}})),
                 shift);
}

// hgraph#2460: a source outside ts keeps its mapping but not its target.
TEST_CASE("collections: rekey leaves a target alone when a source that gave it up changes its mapping")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();
    using Source = TSD<Int, TS<Int>>;
    using Keys   = TSD<Int, TS<Str>>;
    using Sets   = TSD<Int, TSS<Str>>;
    const auto ticks = [](Int key, Int value) { return dict_delta<Int, TS<Int>>({{key, value}}); };
    const auto out   = [](Str key, Int value) { return dict_delta<Str, TS<Int>>({{key, value}}); };
    const auto gone  = dict_delta<Str, TS<Int>>({}, {"x"s});

    // Source 1 leaves ts, source 2 takes "x", and then the mapping of 1 changes.
    const auto leaves = dict_delta<Int, TS<Int>>({}, {1});
    const auto absent = values<Value>(ticks(1, 10), leaves, ticks(2, 20), none, ticks(1, 12));
    const auto by_key = [&](const auto &source, Value change) {
        return eval_node<stdlib::rekey, Source, Keys>(
            source, values<Value>(dict_delta<Int, TS<Str>>({{1, "x"s}}), none, dict_delta<Int, TS<Str>>({{2, "x"s}}),
                                  std::move(change), none));
    };
    const auto by_set = [&](const auto &source, Value change) {
        return eval_node<stdlib::rekey, Source, Sets>(
            source, values<Value>(dict_delta<Int, TSS<Str>>({{1, set_delta<Str>({"x"s}, {})}}), none,
                                  dict_delta<Int, TSS<Str>>({{2, set_delta<Str>({"x"s}, {})}}), std::move(change), none));
    };
    const auto key_change = dict_delta<Int, TS<Str>>({{1, "y"s}});
    const auto set_change = dict_delta<Int, TSS<Str>>({{1, set_delta<Str>({"y"s}, {"x"s})}});

    // Source 1 is still outside ts; the new mapping applies when it returns.
    const auto changed = values<Value>(out("x"s, 10), gone, out("x"s, 20), none, out("y"s, 12));
    CHECK_OUTPUT(by_key(absent, key_change), changed);
    CHECK_OUTPUT(by_set(absent, set_change), changed);

    const auto removed = values<Value>(out("x"s, 10), gone, out("x"s, 20), none, none);
    CHECK_OUTPUT(by_key(absent, dict_delta<Int, TS<Str>>({}, {1})), removed);
    CHECK_OUTPUT(by_set(absent, dict_delta<Int, TSS<Str>>({}, {1})), removed);

    // Source 1 returns in the cycle that changes its mapping.
    const auto returns  = values<Value>(ticks(1, 10), leaves, ticks(2, 20), ticks(1, 11), ticks(2, 21));
    const auto returned = values<Value>(out("x"s, 10), gone, out("x"s, 20), out("y"s, 11), out("x"s, 21));
    CHECK_OUTPUT(by_key(returns, key_change), returned);
    CHECK_OUTPUT(by_set(returns, set_change), returned);
}

namespace
{
    template <typename Source, typename Keys, typename Target>
    struct RekeyPassiveSourceGraph
    {
        static constexpr auto name = "rekey_passive_source_graph";

        static hgraph::Port<Target> compose(hgraph::Wiring &w, hgraph::Port<Source> ts, hgraph::Port<Keys> keys)
        {
            return hgraph::wire<hgraph::stdlib::rekey>(w, hgraph::passive(ts), keys).template as<Target>();
        }
    };
}  // namespace

// hgraph#2505: a source that leaves a passive ts does so unseen, so its target
// is still in the output when its mapping leaves or changes.
TEST_CASE("collections: rekey drops the target of a source that left a passive input unseen")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();
    using Source = TSD<Int, TS<Int>>;
    using Target = TSD<Str, TS<Int>>;
    using Keys   = TSD<Int, TS<Str>>;
    using Sets   = TSD<Int, TSS<Str>>;

    const auto source = values<Value>(dict_delta<Int, TS<Int>>({{1, 10}, {2, 20}}), dict_delta<Int, TS<Int>>({}, {1}), none);
    const auto first  = dict_delta<Str, TS<Int>>({{"x"s, 10}, {"y"s, 20}});
    const auto by_key = [&](Value change) {
        return eval_node<RekeyPassiveSourceGraph<Source, Keys, Target>>(
            source, values<Value>(dict_delta<Int, TS<Str>>({{1, "x"s}, {2, "y"s}}), none, std::move(change)));
    };
    const auto by_set = [&](Value change) {
        return eval_node<RekeyPassiveSourceGraph<Source, Sets, Target>>(
            source, values<Value>(dict_delta<Int, TSS<Str>>({{1, set_delta<Str>({"x"s}, {})}, {2, set_delta<Str>({"y"s}, {})}}),
                                  none, std::move(change)));
    };
    const auto dropped = values<Value>(first, none, dict_delta<Str, TS<Int>>({}, {"x"s}));
    CHECK_OUTPUT(by_key(dict_delta<Int, TS<Str>>({}, {1})), dropped);
    CHECK_OUTPUT(by_key(dict_delta<Int, TS<Str>>({{1, "z"s}})), dropped);
    CHECK_OUTPUT(by_set(dict_delta<Int, TSS<Str>>({}, {1})), dropped);
    CHECK_OUTPUT(by_set(dict_delta<Int, TSS<Str>>({{1, set_delta<Str>({"z"s}, {"x"s})}})), dropped);

    // Source 2 takes the target in the same cycle: it stays.
    const auto taken = values<Value>(first, none, dict_delta<Str, TS<Int>>({{"x"s, 20}}, {"y"s}));
    CHECK_OUTPUT(by_key(dict_delta<Int, TS<Str>>({{1, "z"s}, {2, "x"s}})), taken);
    CHECK_OUTPUT(by_set(dict_delta<Int, TSS<Str>>(
                     {{1, set_delta<Str>({"z"s}, {"x"s})}, {2, set_delta<Str>({"x"s}, {"y"s})}})),
                 taken);
}

namespace
{
    template <typename Operator, typename Source, typename Keys, typename Target, bool PassiveSource>
    struct PassivePivotGraph
    {
        static constexpr auto name = "passive_pivot_graph";

        static hgraph::Port<Target> compose(hgraph::Wiring &w, hgraph::Port<Source> ts, hgraph::Port<Keys> keys)
        {
            if constexpr (PassiveSource)
            {
                return hgraph::wire<Operator>(w, hgraph::passive(ts), keys).template as<Target>();
            }
            else { return hgraph::wire<Operator>(w, ts, hgraph::passive(keys)).template as<Target>(); }
        }
    };
}  // namespace

// hgraph#2512: a key that joins, leaves or moves in a passive input does so
// unseen; the next evaluation, whatever caused it, takes it into account.
TEST_CASE("collections: rekey and partition see what a passive input did between evaluations")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();
    using Source = TSD<Int, TS<Int>>;
    using Keys   = TSD<Int, TS<Str>>;
    using Sets   = TSD<Int, TSS<Str>>;
    using Target = TSD<Str, TS<Int>>;
    using Parts  = TSD<Str, TSD<Int, TS<Int>>>;

    const auto one = [](std::vector<Str> added, std::vector<Str> removed = {}) {
        return set_delta<Str>(std::move(added), std::move(removed));
    };
    // Source 1 leaves, 3 joins and 2 changes; then only key 4 ticks.
    const auto quiet_source = values<Value>(dict_delta<Int, TS<Int>>({{1, 10}, {2, 20}}),
                                            dict_delta<Int, TS<Int>>({{2, 21}, {3, 30}}, {1}), none);
    const auto keys = values<Value>(dict_delta<Int, TS<Str>>({{1, "a"s}, {2, "b"s}, {3, "c"s}}), none,
                                    dict_delta<Int, TS<Str>>({{4, "d"s}}));
    const auto sets = values<Value>(dict_delta<Int, TSS<Str>>({{1, one({"a"s})}, {2, one({"b"s})}, {3, one({"c"s})}}), none,
                                    dict_delta<Int, TSS<Str>>({{4, one({"d"s})}}));
    const auto rekeyed = values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 10}, {"b"s, 20}}), none,
                                       dict_delta<Str, TS<Int>>({{"b"s, 21}, {"c"s, 30}}, {"a"s}));
    CHECK_OUTPUT((eval_node<PassivePivotGraph<stdlib::rekey, Source, Keys, Target, true>>(quiet_source, keys)), rekeyed);
    CHECK_OUTPUT((eval_node<PassivePivotGraph<stdlib::rekey, Source, Sets, Target, true>>(quiet_source, sets)), rekeyed);
    const auto inner = [](std::initializer_list<std::pair<Int, Int>> items, std::vector<Int> removed = {}) {
        return dict_delta<Int, TS<Int>>(items, std::move(removed));
    };
    CHECK_OUTPUT((eval_node<PassivePivotGraph<stdlib::partition, Source, Keys, Parts, true>>(quiet_source, keys)),
                 values<Value>(dict_delta<Str, Source>({{"a"s, inner({{1, 10}})}, {"b"s, inner({{2, 20}})}}), none,
                               dict_delta<Str, Source>({{"a"s, inner({}, {1})},
                                                        {"b"s, inner({{2, 21}})},
                                                        {"c"s, inner({{3, 30}})}})));

    // The mapping changes unseen: 1 leaves, 2 moves, 3 joins; then only 2 ticks.
    const auto source = values<Value>(dict_delta<Int, TS<Int>>({{1, 10}, {2, 20}, {3, 30}}), none,
                                      dict_delta<Int, TS<Int>>({{2, 21}}));
    const auto quiet_keys = values<Value>(dict_delta<Int, TS<Str>>({{1, "a"s}, {2, "b"s}}),
                                          dict_delta<Int, TS<Str>>({{2, "z"s}, {3, "c"s}}, {1}), none);
    const auto quiet_sets = values<Value>(dict_delta<Int, TSS<Str>>({{1, one({"a"s})}, {2, one({"b"s})}}),
                                          dict_delta<Int, TSS<Str>>({{2, one({"z"s}, {"b"s})}, {3, one({"c"s})}}, {1}), none);
    const auto moved = values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 10}, {"b"s, 20}}), none,
                                     dict_delta<Str, TS<Int>>({{"z"s, 21}, {"c"s, 30}}, {"a"s, "b"s}));
    CHECK_OUTPUT((eval_node<PassivePivotGraph<stdlib::rekey, Source, Keys, Target, false>>(source, quiet_keys)), moved);
    CHECK_OUTPUT((eval_node<PassivePivotGraph<stdlib::rekey, Source, Sets, Target, false>>(source, quiet_sets)), moved);
    CHECK_OUTPUT((eval_node<PassivePivotGraph<stdlib::partition, Source, Keys, Parts, false>>(source, quiet_keys)),
                 values<Value>(dict_delta<Str, Source>({{"a"s, inner({{1, 10}})}, {"b"s, inner({{2, 20}})}}), none,
                               dict_delta<Str, Source>({{"a"s, inner({}, {1})},
                                                        {"b"s, inner({}, {2})},
                                                        {"z"s, inner({{2, 21}})},
                                                        {"c"s, inner({{3, 30}})}})));

    // Two sources share a target: it takes the one that changed last, and the
    // other one when that leaves.
    CHECK_OUTPUT((eval_node<PassivePivotGraph<stdlib::rekey, Source, Keys, Target, true>>(
                     values<Value>(dict_delta<Int, TS<Int>>({{1, 10}}), dict_delta<Int, TS<Int>>({{2, 20}}), none,
                                   dict_delta<Int, TS<Int>>({}, {2}), none),
                     values<Value>(dict_delta<Int, TS<Str>>({{1, "a"s}, {2, "a"s}}), none, dict_delta<Int, TS<Str>>({{4, "d"s}}),
                                   none, dict_delta<Int, TS<Str>>({{5, "e"s}})))),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 10}}), none, dict_delta<Str, TS<Int>>({{"a"s, 20}}), none,
                               dict_delta<Str, TS<Int>>({{"a"s, 10}})));
}

TEST_CASE("collections: rekey swaps targets that hold dictionaries")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();
    using Inner  = TSD<Int, TS<Int>>;
    using Source = TSD<Int, Inner>;
    // Key 5 holds the same value on both sides; 1 and 2 are on one side only.
    const auto a = dict_delta<Int, TS<Int>>({{1, 10}, {5, 50}});
    const auto b = dict_delta<Int, TS<Int>>({{2, 20}, {5, 50}});
    CHECK_OUTPUT((eval_node<stdlib::rekey, Source, TSD<Int, TS<Str>>>(
                     values<Value>(dict_delta<Int, Inner>({{1, a}, {2, b}}), none),
                     values<Value>(dict_delta<Int, TS<Str>>({{1, "x"s}, {2, "y"s}}),
                                   dict_delta<Int, TS<Str>>({{1, "y"s}, {2, "x"s}})))),
                 values<Value>(dict_delta<Str, Inner>({{"x"s, a}, {"y"s, b}}),
                               dict_delta<Str, Inner>({{"x"s, dict_delta<Int, TS<Int>>({{2, 20}}, {1})},
                                                       {"y"s, dict_delta<Int, TS<Int>>({{1, 10}}, {2})}})));
}

TEST_CASE("collections: a rekey target that changes source keeps its unchanged inner keys (hgraph#2448)")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();
    using Inner  = TSD<Int, TS<Int>>;
    using Source = TSD<Int, Inner>;
    const auto one = [](std::vector<Str> added, std::vector<Str> removed = {}) {
        return set_delta<Str>(std::move(added), std::move(removed));
    };
    const auto a = dict_delta<Int, TS<Int>>({{1, 10}, {5, 50}});
    const auto b = dict_delta<Int, TS<Int>>({{2, 20}, {5, 50}});
    const auto a_to_b = dict_delta<Int, TS<Int>>({{2, 20}}, {1});
    const auto b_to_a = dict_delta<Int, TS<Int>>({{1, 10}}, {2});
    const auto sources = dict_delta<Int, Inner>({{1, a}, {2, b}});

    // The set form swaps as the scalar form does.
    CHECK_OUTPUT((eval_node<stdlib::rekey, Source, TSD<Int, TSS<Str>>>(
                     values<Value>(sources, none),
                     values<Value>(dict_delta<Int, TSS<Str>>({{1, one({"x"s})}, {2, one({"y"s})}}),
                                   dict_delta<Int, TSS<Str>>({{1, one({"y"s}, {"x"s})}, {2, one({"x"s}, {"y"s})}})))),
                 values<Value>(dict_delta<Str, Inner>({{"x"s, a}, {"y"s, b}}),
                               dict_delta<Str, Inner>({{"x"s, a_to_b}, {"y"s, b_to_a}})));

    // One target goes to a source that has no value: it leaves.
    CHECK_OUTPUT((eval_node<stdlib::rekey, Source, TSD<Int, TS<Str>>>(
                     values<Value>(sources, none),
                     values<Value>(dict_delta<Int, TS<Str>>({{1, "x"s}, {2, "y"s}}),
                                   dict_delta<Int, TS<Str>>({{1, "y"s}, {3, "x"s}}, {2})))),
                 values<Value>(dict_delta<Str, Inner>({{"x"s, a}, {"y"s, b}}),
                               dict_delta<Str, Inner>({{"y"s, b_to_a}}, {"x"s})));

    // A source leaves and one mapped before to the same target joins. Its own
    // tick is forwarded whole, and nothing of the old source stays.
    CHECK_OUTPUT((eval_node<stdlib::rekey, Source, TSD<Int, TS<Str>>>(
                     values<Value>(dict_delta<Int, Inner>({{1, a}}), dict_delta<Int, Inner>({{2, b}}, {1})),
                     values<Value>(dict_delta<Int, TS<Str>>({{1, "x"s}, {2, "x"s}}), none))),
                 values<Value>(dict_delta<Str, Inner>({{"x"s, a}}),
                               dict_delta<Str, Inner>({{"x"s, dict_delta<Int, TS<Int>>({{2, 20}, {5, 50}}, {1})}})));
}

TEST_CASE("collections: unique flip keeps every live entry when values swap or shift")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();
    const auto flipped = [](Value change) {
        return eval_node<stdlib::flip, TSD<Int, TS<Str>>>(
            values<Value>(dict_delta<Int, TS<Str>>({{1, "a"s}, {2, "b"s}}), std::move(change)));
    };
    const auto first = dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}});
    CHECK_OUTPUT(flipped(dict_delta<Int, TS<Str>>({{1, "b"s}, {2, "a"s}})),
                 values<Value>(first, dict_delta<Str, TS<Int>>({{"a"s, 2}, {"b"s, 1}})));
    CHECK_OUTPUT(flipped(dict_delta<Int, TS<Str>>({{1, "b"s}, {2, "c"s}})),
                 values<Value>(first, dict_delta<Str, TS<Int>>({{"b"s, 1}, {"c"s, 2}}, {"a"s})));
}

TEST_CASE("collections: partition splits a TSD by scalar partition keys")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::partition, TSD<Int, TS<Int>>, TSD<Int, TS<Str>>>(
                     values<Value>(dict_delta<Int, TS<Int>>({{1, 1}, {2, 2}, {3, 3}}),
                                   dict_delta<Int, TS<Int>>({{1, 4}, {2, 5}, {3, 6}}),
                                   dict_delta<Int, TS<Int>>({}, {1}),
                                   none,
                                   none),
                     values<Value>(dict_delta<Int, TS<Str>>({{1, "odd"s}}),
                                   dict_delta<Int, TS<Str>>({{2, "even"s}, {3, "odd"s}}),
                                   none,
                                   dict_delta<Int, TS<Str>>({}, {2}),
                                   dict_delta<Int, TS<Str>>({{3, "prime"s}})))),
                 values<Value>(
                     dict_delta<Str, TSD<Int, TS<Int>>>({{"odd"s, dict_delta<Int, TS<Int>>({{1, 1}})}}),
                     dict_delta<Str, TSD<Int, TS<Int>>>(
                         {{"odd"s, dict_delta<Int, TS<Int>>({{1, 4}, {3, 6}})},
                          {"even"s, dict_delta<Int, TS<Int>>({{2, 5}})}}),
                     dict_delta<Str, TSD<Int, TS<Int>>>({{"odd"s, dict_delta<Int, TS<Int>>({}, {1})}}),
                     dict_delta<Str, TSD<Int, TS<Int>>>({{"even"s, dict_delta<Int, TS<Int>>({}, {2})}}),
                     dict_delta<Str, TSD<Int, TS<Int>>>(
                         {{"prime"s, dict_delta<Int, TS<Int>>({{3, 6}})},
                          {"odd"s, dict_delta<Int, TS<Int>>({}, {3})}})));
}

TEST_CASE("collections: unpartition flattens nested TSD inner deltas")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<UnpartitionIntLeaves>(
                     values<Value>(
                         dict_delta<Str, TSD<Int, TS<Int>>>({{"odd"s, dict_delta<Int, TS<Int>>({{1, 1}})}}),
                         dict_delta<Str, TSD<Int, TS<Int>>>(
                             {{"odd"s, dict_delta<Int, TS<Int>>({{1, 4}, {3, 6}})},
                              {"even"s, dict_delta<Int, TS<Int>>({{2, 5}})}}),
                         dict_delta<Str, TSD<Int, TS<Int>>>({{"odd"s, dict_delta<Int, TS<Int>>({}, {1})}}),
                         dict_delta<Str, TSD<Int, TS<Int>>>({{"even"s, dict_delta<Int, TS<Int>>({}, {2})}}),
                         dict_delta<Str, TSD<Int, TS<Int>>>(
                             {{"prime"s, dict_delta<Int, TS<Int>>({{3, 6}})},
                              {"odd"s, dict_delta<Int, TS<Int>>({}, {3})}})))),
                 values<Value>(dict_delta<Int, TS<Int>>({{1, 1}}),
                               dict_delta<Int, TS<Int>>({{1, 4}, {3, 6}, {2, 5}}),
                               dict_delta<Int, TS<Int>>({}, {1}),
                               dict_delta<Int, TS<Int>>({}, {2}),
                               dict_delta<Int, TS<Int>>({{3, 6}})));
}

namespace
{
    // unpartition over integer partitions (runtime spec OP-12).
    using PartitionedByIntDict = TSD<Int, TSD<Int, TS<Int>>>;

    struct UnpartitionByInt
    {
        static constexpr auto name = "unpartition_by_int";

        static Port<TSD<Int, TS<Int>>> compose(Wiring &w, Port<PartitionedByIntDict> ts)
        {
            return wire<stdlib::unpartition>(w, ts).as<TSD<Int, TS<Int>>>();
        }
    };

    // ``partitions`` partitions, partition p holding keys p*width .. p*width+width-1,
    // each key's value equal to the key.
    hgraph::Value partitions_added(std::size_t partitions, std::size_t width)
    {
        using namespace hgraph;
        std::map<Int, Value> modified;
        for (std::size_t partition = 0; partition < partitions; ++partition)
        {
            std::map<Int, Int> inner;
            for (std::size_t offset = 0; offset < width; ++offset)
            {
                const auto key = static_cast<Int>(partition * width + offset);
                inner.emplace(key, key);
            }
            modified.emplace(static_cast<Int>(partition),
                             static_node_detail::build_dict_delta<Int, TS<Int>>(inner, {}));
        }
        return static_node_detail::build_dict_delta<Int, TSD<Int, TS<Int>>>(modified, {});
    }

    hgraph::Value partitions_removed(const std::vector<hgraph::Int> &partitions)
    {
        using namespace hgraph;
        return static_node_detail::build_dict_delta<Int, TSD<Int, TS<Int>>>({}, partitions);
    }
}  // namespace

TEST_CASE("collections: unpartition removes every key a removed partition owns, many at once (OP-12)")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    constexpr std::size_t partitions = 100;
    constexpr std::size_t width      = 3;
    std::vector<Int>      even;
    std::vector<Int>      even_keys;
    std::map<Int, Int>    all_keys;
    for (std::size_t partition = 0; partition < partitions; ++partition)
    {
        for (std::size_t offset = 0; offset < width; ++offset)
        {
            const auto key = static_cast<Int>(partition * width + offset);
            all_keys.emplace(key, key);
            if (partition % 2 == 0) { even_keys.push_back(key); }
        }
        if (partition % 2 == 0) { even.push_back(static_cast<Int>(partition)); }
    }
    // Removing half the partitions in one tick removes exactly their keys; the
    // odd partitions' keys stay, and removing one of them later removes its own.
    CHECK_OUTPUT((eval_node<UnpartitionByInt>(values<Value>(partitions_added(partitions, width),
                                                            partitions_removed(even),
                                                            partitions_removed({1})))),
                 values<Value>(static_node_detail::build_dict_delta<Int, TS<Int>>(all_keys, {}),
                               static_node_detail::build_dict_delta<Int, TS<Int>>({}, even_keys),
                               static_node_detail::build_dict_delta<Int, TS<Int>>({}, {3, 4, 5})));
}

TEST_CASE("collections: unpartition keeps a key another partition republishes as its partition leaves (OP-12)")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    // y leaves while x takes over b in the same tick: b stays, now x's, and
    // leaves with x. y's ownership is not revived by the move.
    CHECK_OUTPUT((eval_node<UnpartitionIntLeaves>(
                     values<Value>(
                         dict_delta<Str, TSD<Int, TS<Int>>>({{"x"s, dict_delta<Int, TS<Int>>({{1, 1}})},
                                                            {"y"s, dict_delta<Int, TS<Int>>({{2, 2}})}}),
                         dict_delta<Str, TSD<Int, TS<Int>>>({{"x"s, dict_delta<Int, TS<Int>>({{2, 5}})}}, {"y"s}),
                         dict_delta<Str, TSD<Int, TS<Int>>>({{"y"s, dict_delta<Int, TS<Int>>({{3, 3}})}}),
                         dict_delta<Str, TSD<Int, TS<Int>>>({}, {"x"s})))),
                 values<Value>(dict_delta<Int, TS<Int>>({{1, 1}, {2, 2}}),
                               dict_delta<Int, TS<Int>>({{2, 5}}),
                               dict_delta<Int, TS<Int>>({{3, 3}}),
                               dict_delta<Int, TS<Int>>({}, {1, 2})));
}

namespace
{
    // The input moves from a to b.
    template <typename Input>
    Port<Input> selected(Wiring &w, Port<TS<Bool>> first, Port<Input> a, Port<Input> b)
    {
        return wire<stdlib::if_then_else>(w, first, a, b).template as<Input>();
    }

    struct UnpartitionSelected
    {
        static constexpr auto name = "unpartition_selected";
        static Port<TSD<Int, TS<Int>>> compose(Wiring &w, Port<TS<Bool>> first, Port<PartitionedByIntDict> a,
                                               Port<PartitionedByIntDict> b)
        {
            return wire<stdlib::unpartition>(w, selected(w, first, a, b)).as<TSD<Int, TS<Int>>>();
        }
    };

    // Every entry of the collapsed dictionary, as "7.1=10".
    template <typename Key>
    struct CollapsedText
    {
        static constexpr auto name = "collapsed_text";
        static void eval(In<"d", TSD<Key, TS<Int>>> d, Out<TS<Str>> out)
        {
            std::vector<std::string> entries;
            const auto dict = d.base().as_dict();
            for (const auto [key, value] : dict.items())
            {
                std::string text;
                const auto  components = key.as_indexed_view();
                for (std::size_t index = 0; index < components.size(); ++index)
                {
                    text += (index == 0 ? "" : ".") + std::to_string(components.at(index).template checked_as<Int>());
                }
                entries.push_back(text + "=" + std::to_string(value.value().template checked_as<Int>()));
            }
            std::ranges::sort(entries);
            std::string all;
            for (const auto &entry : entries) { all += (all.empty() ? "" : " ") + entry; }
            out.set(all);
        }
    };

    template <typename Input, typename Key>
    struct CollapseSelected
    {
        static constexpr auto name = "collapse_selected";
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Bool>> first, Port<Input> a, Port<Input> b)
        {
            auto flat = wire<stdlib::collapse_keys>(w, selected(w, first, a, b)).template as<TSD<Key, TS<Int>>>();
            return wire<CollapsedText<Key>>(w, flat);
        }
    };
}  // namespace

TEST_CASE("collections: unpartition and collapse_keys drop inner keys that only the old source had (hgraph#2452)")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    using Inner = TSD<Int, TS<Int>>;
    using Outer = TSD<Int, Inner>;
    const auto inner = [](std::initializer_list<std::pair<Int, Int>> changes, std::initializer_list<Int> removed = {}) {
        return dict_delta<Int, TS<Int>>(changes, removed);
    };
    const auto first = values<Bool>(true, none, false, none);

    SECTION("unpartition")
    {
        // Partition 7 is in both. 8 and 9 are in one each, and key 4 moves
        // from 7 to 9. Later ticks of b find the ownership right.
        const auto a = values<Value>(dict_delta<Int, Inner>({{7, inner({{1, 10}, {2, 20}, {4, 40}})}, {8, inner({{5, 50}})}}));
        const auto b = values<Value>(dict_delta<Int, Inner>({{7, inner({{2, 21}, {3, 30}})}, {9, inner({{4, 41}})}}), none,
                                     none, dict_delta<Int, Inner>({{7, inner({}, {3})}}, {9}));
        CHECK_OUTPUT((eval_node<UnpartitionSelected>(first, a, b)),
                     values<Value>(inner({{1, 10}, {2, 20}, {4, 40}, {5, 50}}), none,
                                   inner({{2, 21}, {3, 30}, {4, 41}}, {1, 5}), inner({}, {3, 4})));
    }

    SECTION("collapse_keys, two levels")
    {
        const auto a = values<Value>(dict_delta<Int, Inner>({{7, inner({{1, 10}, {2, 20}})}, {8, inner({{5, 50}})}}));
        const auto b = values<Value>(dict_delta<Int, Inner>({{7, inner({{2, 21}, {3, 30}})}}), none, none,
                                     dict_delta<Int, Inner>({{7, inner({{2, 22}}, {3})}}));
        CHECK_OUTPUT((eval_node<CollapseSelected<Outer, FixedTuple<Int, Int>>>(first, a, b)),
                     values<Str>(Str{"7.1=10 7.2=20 8.5=50"}, none, Str{"7.2=21 7.3=30"}, Str{"7.2=22"}));
    }

    SECTION("collapse_keys, three levels")
    {
        using Deep = TSD<Int, Outer>;
        const auto deep = [&](std::initializer_list<std::pair<Int, Value>> changes) {
            return dict_delta<Int, Outer>({{0, dict_delta<Int, Inner>(changes)}});
        };
        CHECK_OUTPUT((eval_node<CollapseSelected<Deep, FixedTuple<Int, Int, Int>>>(
                         values<Bool>(true, false), values<Value>(deep({{7, inner({{1, 1}, {2, 2}})}, {8, inner({{5, 5}})}})),
                         values<Value>(deep({{7, inner({{2, 2}, {3, 3}})}})))),
                     values<Str>(Str{"0.7.1=1 0.7.2=2 0.8.5=5"}, Str{"0.7.2=2 0.7.3=3"}));
    }
}

// Explicitly selected; normal correctness gates do not run timing work.
//   hgraph_unit_tests '[unpartition-scaling]'
// n partitions of two keys arrive in one tick and all leave in the next. The
// per-key figure must stay flat as n doubles; a rising one is a quadratic
// (guardrail iv): removing a partition must cost its own keys.
TEST_CASE("collections: removing partitions from unpartition scales linearly", "[.][unpartition-scaling]")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();
    constexpr std::size_t width = 2;
    for (const std::size_t partitions : {2000, 4000, 8000, 16000})
    {
        std::vector<Int> all(partitions);
        for (std::size_t partition = 0; partition < partitions; ++partition) { all[partition] = static_cast<Int>(partition); }
        const auto added   = partitions_added(partitions, width);
        const auto removed = partitions_removed(all);
        const auto start   = std::chrono::steady_clock::now();
        const auto result  = eval_node<UnpartitionByInt>(values<Value>(added, removed));
        const auto elapsed_ms =
            std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count();
        REQUIRE(result.size() == 2);
        std::cout << "unpartition_partition_removal partitions=" << partitions << " keys=" << partitions * width
                  << " run_ms=" << elapsed_ms
                  << " us_per_key=" << elapsed_ms * 1000.0 / static_cast<double>(partitions * width) << '\n';
    }
}

TEST_CASE("collections: unpartition preserves structured leaves by reference")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<UnpartitionStructuredLeaves>(
                     values<Value>(
                         dict_delta<Str, TSD<Str, TSD<Int, TS<Int>>>>(
                             {{"outer"s, dict_delta<Str, TSD<Int, TS<Int>>>(
                                             {{"inner"s, dict_delta<Int, TS<Int>>({{1, 2}})}})}}),
                         dict_delta<Str, TSD<Str, TSD<Int, TS<Int>>>>(
                             {{"outer"s, dict_delta<Str, TSD<Int, TS<Int>>>(
                                             {{"inner"s, dict_delta<Int, TS<Int>>({{2, 3}})}})}}),
                         dict_delta<Str, TSD<Str, TSD<Int, TS<Int>>>>({}, {"outer"s})))),
                 values<Value>(
                     dict_delta<Str, TSD<Int, TS<Int>>>(
                         {{"inner"s, dict_delta<Int, TS<Int>>({{1, 2}})}}),
                     dict_delta<Str, TSD<Int, TS<Int>>>(
                         {{"inner"s, dict_delta<Int, TS<Int>>({{2, 3}})}}),
                     dict_delta<Str, TSD<Int, TS<Int>>>({}, {"inner"s})));
}

TEST_CASE("collections: default adapts a non-empty value TSD to unpartition reference leaves")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(
        (eval_node<DefaultUnpartitionedLeaves>(
            values<Value>(none, none),
            values<Value>(dict_delta<Int, TS<Int>>({{7, 70}}),
                          dict_delta<Int, TS<Int>>({{7, 71}, {8, 80}})))),
        values<Value>(dict_delta<Int, TS<Int>>({{7, 70}}),
                      dict_delta<Int, TS<Int>>({{7, 71}, {8, 80}})));
}

TEST_CASE("collections: union removes an element only when no input still holds it")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::union_, TSS<Int>, TSS<Int>>(
                     values<Value>(set_delta<Int>({1, 2}, {}),
                                   set_delta<Int>({}, {2}),   // 2 still in rhs
                                   none),
                     values<Value>(set_delta<Int>({2, 3}, {}),
                                   none,
                                   set_delta<Int>({}, {2})))),  // now gone everywhere
                 values<Value>(set_delta<Int>({1, 2, 3}, {}),
                               none,
                               set_delta<Int>({}, {2})));
}

TEST_CASE("collections: union folds across three inputs")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::union_, TSS<Int>, TSS<Int>, TSS<Int>>(
                     values<Value>(set_delta<Int>({1}, {})),
                     values<Value>(set_delta<Int>({2}, {})),
                     values<Value>(set_delta<Int>({3}, {})))),
                 values<Value>(set_delta<Int>({1, 2, 3}, {})));
}

TEST_CASE("collections: intersection keeps only keys held by every TSS input")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::intersection_, TSS<Int>, TSS<Int>>(
                     values<Value>(set_delta<Int>({1, 2, 3}, {})),
                     values<Value>(set_delta<Int>({3, 4, 5}, {})))),
                 values<Value>(set_delta<Int>({3}, {})));
}

TEST_CASE("collections: difference subtracts rhs keys from lhs")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::difference_, TSS<Int>, TSS<Int>>(
                     values<Value>(set_delta<Int>({1, 2, 3}, {})),
                     values<Value>(set_delta<Int>({3, 4, 5}, {})))),
                 values<Value>(set_delta<Int>({1, 2}, {})));
}

TEST_CASE("collections: symmetric_difference keeps keys held by exactly one side")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::symmetric_difference_, TSS<Int>, TSS<Int>>(
                     values<Value>(set_delta<Int>({1, 2, 3}, {})),
                     values<Value>(set_delta<Int>({3, 4, 5}, {})))),
                 values<Value>(set_delta<Int>({1, 2, 4, 5}, {})));
}

TEST_CASE("collections: symmetric_difference folds across three inputs")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::symmetric_difference_, TSS<Int>, TSS<Int>, TSS<Int>>(
                     values<Value>(set_delta<Int>({1, 2}, {})),
                     values<Value>(set_delta<Int>({2, 3}, {})),
                     values<Value>(set_delta<Int>({3, 4}, {})))),
                 values<Value>(set_delta<Int>({1, 4}, {})));
}

TEST_CASE("collections: TSS bitwise and subtraction operators mirror set algebra")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::bit_or, TSS<Int>, TSS<Int>>(
                     values<Value>(set_delta<Int>({1, 2}, {}),
                                   set_delta<Int>({}, {2}),
                                   none),
                     values<Value>(set_delta<Int>({2, 3}, {}),
                                   none,
                                   set_delta<Int>({}, {2})))),
                 values<Value>(set_delta<Int>({1, 2, 3}, {}),
                               none,
                               set_delta<Int>({}, {2})));

    CHECK_OUTPUT((eval_node<stdlib::bit_and, TSS<Int>, TSS<Int>>(
                     values<Value>(set_delta<Int>({1, 2, 3}, {}),
                                   set_delta<Int>({}, {3}),
                                   none),
                     values<Value>(set_delta<Int>({2, 3, 4}, {}),
                                   none,
                                   set_delta<Int>({1}, {})))),
                 values<Value>(set_delta<Int>({2, 3}, {}),
                               set_delta<Int>({}, {3}),
                               set_delta<Int>({1}, {})));

    CHECK_OUTPUT((eval_node<stdlib::sub_, TSS<Int>, TSS<Int>>(
                     values<Value>(set_delta<Int>({1, 2, 3}, {}),
                                   none,
                                   set_delta<Int>({4}, {})),
                     values<Value>(set_delta<Int>({2}, {}),
                                   set_delta<Int>({3}, {}),
                                   none))),
                 values<Value>(set_delta<Int>({1, 3}, {}),
                               set_delta<Int>({}, {3}),
                               set_delta<Int>({4}, {})));

    CHECK_OUTPUT((eval_node<stdlib::bit_xor, TSS<Int>, TSS<Int>>(
                     values<Value>(set_delta<Int>({1, 2}, {}),
                                   none),
                     values<Value>(set_delta<Int>({2, 3}, {}),
                                   set_delta<Int>({}, {2})))),
                 values<Value>(set_delta<Int>({1, 3}, {}),
                               set_delta<Int>({2}, {})));
}

TEST_CASE("collections: TSD bitwise and subtraction operators mirror set algebra")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    // hgraph gating: BOTH inputs must be valid - lhs-before-rhs emits
    // nothing until rhs arrives, then the withheld keys backfill.
    CHECK_OUTPUT((eval_node<stdlib::sub_, TSD<Int, TS<Int>>, TSD<Int, TS<Int>>>(
                     values<Value>(dict_delta<Int, TS<Int>>({{1, 1}}),
                                   dict_delta<Int, TS<Int>>({{2, 2}})),
                     values<Value>(none,
                                   dict_delta<Int, TS<Int>>({{3, 2}})))),
                 values<Value>(none,
                               dict_delta<Int, TS<Int>>({{1, 1}, {2, 2}})));

    // An evaluated difference has a valid value even when every lhs key is
    // excluded. Its key-set projection must expose the initial empty result.
    CHECK_OUTPUT((eval_node<TSDDifferenceSize>(
                     values<Value>(dict_delta<Int, TS<Int>>({{1, 1}})),
                     values<Value>(dict_delta<Int, TS<Int>>({{1, 2}})))),
                 values<Int>(0));

    CHECK_OUTPUT((eval_node<stdlib::bit_or, TSD<Int, TS<Int>>, TSD<Int, TS<Int>>>(
                     values<Value>(dict_delta<Int, TS<Int>>({{1, 1}}),
                                   dict_delta<Int, TS<Int>>({{2, 2}})),
                     values<Value>(dict_delta<Int, TS<Int>>({{2, 3}}),
                                   dict_delta<Int, TS<Int>>({{3, 2}})))),
                 values<Value>(dict_delta<Int, TS<Int>>({{1, 1}, {2, 3}}),
                               dict_delta<Int, TS<Int>>({{2, 2}, {3, 2}})));

    // A DISJOINT first tick VALIDATES (the empty dict), hgraph parity.
    CHECK_OUTPUT((eval_node<stdlib::bit_and, TSD<Int, TS<Int>>, TSD<Int, TS<Int>>>(
                     values<Value>(dict_delta<Int, TS<Int>>({{1, 1}}),
                                   dict_delta<Int, TS<Int>>({{2, 2}})),
                     values<Value>(dict_delta<Int, TS<Int>>({{2, 3}}),
                                   dict_delta<Int, TS<Int>>({{3, 2}})))),
                 values<Value>(dict_delta<Int, TS<Int>>({}),
                               dict_delta<Int, TS<Int>>({{2, 2}})));

    CHECK_OUTPUT((eval_node<stdlib::bit_xor, TSD<Int, TS<Int>>, TSD<Int, TS<Int>>>(
                     values<Value>(dict_delta<Int, TS<Int>>({{1, 1}}),
                                   dict_delta<Int, TS<Int>>({{2, 2}})),
                     values<Value>(dict_delta<Int, TS<Int>>({{2, 3}}),
                                   dict_delta<Int, TS<Int>>({{3, 2}})))),
                 values<Value>(dict_delta<Int, TS<Int>>({{1, 1}, {2, 3}}),
                               dict_delta<Int, TS<Int>>({{3, 2}}, {2})));
}

TEST_CASE("collections: TSD set operators reselect remaining values after overlap changes")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::bit_or, TSD<Int, TS<Int>>, TSD<Int, TS<Int>>>(
                     values<Value>(dict_delta<Int, TS<Int>>({{1, 10}}),
                                   dict_delta<Int, TS<Int>>({}, {1})),
                     values<Value>(dict_delta<Int, TS<Int>>({{1, 20}}),
                                   none))),
                 values<Value>(dict_delta<Int, TS<Int>>({{1, 10}}),
                               dict_delta<Int, TS<Int>>({{1, 20}})));

    // The first admitted result is empty and still validates (runtime spec
    // OP-5, owner ruling 2026-09-24).
    CHECK_OUTPUT((eval_node<stdlib::bit_xor, TSD<Int, TS<Int>>, TSD<Int, TS<Int>>>(
                     values<Value>(dict_delta<Int, TS<Int>>({{1, 10}}),
                                   dict_delta<Int, TS<Int>>({}, {1})),
                     values<Value>(dict_delta<Int, TS<Int>>({{1, 20}}),
                                   none))),
                 values<Value>(dict_delta<Int, TS<Int>>({}),
                               dict_delta<Int, TS<Int>>({{1, 20}})));
}

TEST_CASE("collections: TSS truthiness and equality mirror Python operators")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::not_, TSS<Int>>(
                     values<Value>(set_delta<Int>({}, {}),
                                   set_delta<Int>({1}, {}),
                                   set_delta<Int>({}, {1})))),
                 values<Bool>(true, false, true));

    CHECK_OUTPUT((eval_node<stdlib::and_, TSS<Int>, TSS<Int>>(
                     values<Value>(set_delta<Int>({}, {}),
                                   set_delta<Int>({1}, {})),
                     values<Value>(set_delta<Int>({1}, {}),
                                   set_delta<Int>({2}, {})))),
                 values<Bool>(false, true));

    CHECK_OUTPUT((eval_node<stdlib::or_, TSS<Int>, TSS<Int>>(
                     values<Value>(set_delta<Int>({}, {}),
                                   set_delta<Int>({1}, {})),
                     values<Value>(set_delta<Int>({1}, {}),
                                   set_delta<Int>({2}, {})))),
                 values<Bool>(true, true));

    CHECK_OUTPUT((eval_node<stdlib::eq_, TSS<Int>, TSS<Int>>(
                     values<Value>(set_delta<Int>({}, {}),
                                   set_delta<Int>({1, 2}, {}),
                                   set_delta<Int>({3}, {})),
                     values<Value>(set_delta<Int>({}, {}),
                                   set_delta<Int>({1}, {}),
                                   set_delta<Int>({2, 3}, {})))),
                 values<Bool>(true, false, true));
}

TEST_CASE("collections: TSD truthiness and equality mirror Python operators")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::not_, TSD<Int, TS<Int>>>(
                     values<Value>(dict_delta<Int, TS<Int>>({}),
                                   dict_delta<Int, TS<Int>>({{1, 1}}),
                                   dict_delta<Int, TS<Int>>({}, {1})))),
                 values<Bool>(true, false, true));

    CHECK_OUTPUT((eval_node<stdlib::eq_, TSD<Int, TS<Int>>, TSD<Int, TS<Int>>>(
                     values<Value>(dict_delta<Int, TS<Int>>({}),
                                   dict_delta<Int, TS<Int>>({{1, 1}}),
                                   dict_delta<Int, TS<Int>>({{2, 2}}),
                                   dict_delta<Int, TS<Int>>({{1, 10}})),
                     values<Value>(dict_delta<Int, TS<Int>>({}),
                                   dict_delta<Int, TS<Int>>({{2, 2}}),
                                   dict_delta<Int, TS<Int>>({{1, 1}}),
                                   none))),
                 values<Bool>(true, false, true, false));
}

TEST_CASE("collections: TSS unary min max and sum reduce current values")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::min_, TSS<Int>>(
                     values<Value>(set_delta<Int>({}, {}),
                                   set_delta<Int>({1, 2, -1, 3}, {}),
                                   set_delta<Int>({}, {-1})))),
                 values<Int>(none, -1, 1));

    CHECK_OUTPUT((eval_node<stdlib::max_, TSS<Int>>(
                     values<Value>(set_delta<Int>({}, {}),
                                   set_delta<Int>({1, 2, -1, 3}, {}),
                                   set_delta<Int>({}, {3})))),
                 values<Int>(none, 3, 2));

    CHECK_OUTPUT((eval_node<stdlib::sum_, TSS<Int>>(
                     values<Value>(set_delta<Int>({}, {}),
                                   set_delta<Int>({1, 2, -1, 3}, {}),
                                   set_delta<Int>({}, {-1})))),
                 values<Int>(0, 5, 6));
}

TEST_CASE("collections: TSS unary mean matches Python aggregation")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    const auto mean_out = eval_node<stdlib::mean, TSS<Int>>(
        values<Value>(set_delta<Int>({}, {}),
                      set_delta<Int>({1}, {}),
                      set_delta<Int>({1, 2, -1, 3}, {}),
                      set_delta<Int>({}, {-1})));
    REQUIRE(mean_out.size() == 4);
    REQUIRE(mean_out[0].has_value());
    CHECK(std::isnan(mean_out[0]->view().checked_as<Float>()));
    REQUIRE(mean_out[1].has_value());
    CHECK(mean_out[1]->view().checked_as<Float>() == 1.0);
    REQUIRE(mean_out[2].has_value());
    CHECK(mean_out[2]->view().checked_as<Float>() == 1.25);
    REQUIRE(mean_out[3].has_value());
    CHECK(mean_out[3]->view().checked_as<Float>() == 2.0);

}

TEST_CASE("collections: TSD unary min max and sum reduce valid child values")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::min_, TSD<Int, TS<Float>>>(
                     values<Value>(dict_delta<Int, TS<Float>>({}),
                                   dict_delta<Int, TS<Float>>({{3, 2.0}, {1, -1.0}}),
                                   dict_delta<Int, TS<Float>>({{1, 4.0}}),
                                   dict_delta<Int, TS<Float>>({}, {3})))),
                 values<Float>(none, -1.0, 2.0, 4.0));

    CHECK_OUTPUT((eval_node<stdlib::max_, TSD<Int, TS<Int>>>(
                     values<Value>(dict_delta<Int, TS<Int>>({}),
                                   dict_delta<Int, TS<Int>>({{3, 2}, {100, -100}}),
                                   dict_delta<Int, TS<Int>>({{100, 5}}),
                                   dict_delta<Int, TS<Int>>({}, {100})))),
                 values<Int>(none, 2, 5, 2));

    CHECK_OUTPUT((eval_node<stdlib::sum_, TSD<Int, TS<Int>>>(
                     values<Value>(none,
                                   dict_delta<Int, TS<Int>>({}),
                                   dict_delta<Int, TS<Int>>({{3, 2}, {1, 100}}),
                                   dict_delta<Int, TS<Int>>({{1, -1}}),
                                   dict_delta<Int, TS<Int>>({}, {3})))),
                 values<Int>(none, 0, 102, 1, -1));
}

TEST_CASE("collections: TSD unary mean reduces valid child values")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    const auto mean_out = eval_node<stdlib::mean, TSD<Int, TS<Int>>>(
        values<Value>(dict_delta<Int, TS<Int>>({}),
                      dict_delta<Int, TS<Int>>({{3, 2}, {1, 10}}),
                      dict_delta<Int, TS<Int>>({{1, -1}}),
                      dict_delta<Int, TS<Int>>({}, {3})));
    REQUIRE(mean_out.size() == 4);
    REQUIRE(mean_out[0].has_value());
    CHECK(std::isnan(mean_out[0]->view().checked_as<Float>()));
    REQUIRE(mean_out[1].has_value());
    CHECK(mean_out[1]->view().checked_as<Float>() == 6.0);
    REQUIRE(mean_out[2].has_value());
    CHECK(mean_out[2]->view().checked_as<Float>() == 0.5);
    REQUIRE(mean_out[3].has_value());
    CHECK(mean_out[3]->view().checked_as<Float>() == -1.0);

}

TEST_CASE("collections: TSL unary min max and sum reduce valid child values")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::min_, TSL<TS<Int>, 5>>(
                     values<Value>(list_delta<TS<Int>>({}),
                                   list_delta<TS<Int>>({3, 5, 2, 8, 10}),
                                   list_delta<TS<Int>>({{2, 20}})))),
                 values<Int>(none, 2, 3));

    CHECK_OUTPUT((eval_node<stdlib::max_, TSL<TS<Float>, 3>>(
                     values<Value>(list_delta<TS<Float>>({}),
                                   list_delta<TS<Float>>({1.5, -2.0, 4.0}),
                                   list_delta<TS<Float>>({{2, 0.0}})))),
                 values<Float>(none, 4.0, 1.5));

    CHECK_OUTPUT((eval_node<stdlib::sum_, TSL<TS<Int>, 5>>(
                     values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 2}}),
                                   list_delta<TS<Int>>({{2, 3}, {3, 4}, {4, 5}}),
                                   list_delta<TS<Int>>({{0, 10}})))),
                 values<Int>(3, 15, 24));
}

TEST_CASE("collections: TSL unary mean matches Python aggregation")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::mean, TSL<TS<Int>, 5>>(
                     values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 2}}),
                                   list_delta<TS<Int>>({{2, 3}, {3, 4}, {4, 5}}),
                                   list_delta<TS<Int>>({{0, 10}})))),
                 values<Float>(0.6, 3.0, 4.8));

}

TEST_CASE("collections: the TSD key-set view is read-only but reports the owner's mutations")
{
    using namespace hgraph;
    (void)TypeRegistry::instance().register_scalar<Int>("int");
    (void)TypeRegistry::instance().register_scalar<std::string>("string");

    const auto *schema = ts_type<TSD<Str, TS<Int>>>();
    TSOutput    output{schema};

    const DateTime t0 = MIN_ST;
    const DateTime t1 = MIN_ST + TimeDelta{1};

    // The owner mutates through the DICT surface; the key set reports it.
    {
        auto view     = output.view(t0);
        auto dict     = view.as_dict();
        auto mutation = dict.begin_mutation(t0);
        mutation.set(Value{Str{"a"}}.view(), Value{Int{1}}.view());
    }
    auto view_t1 = output.view(t1);
    auto dict_t1 = view_t1.as_dict();
    auto keys    = dict_t1.key_set();
    CHECK(keys.as_set().contains(Value{Str{"a"}}.view()));
    CHECK(keys.last_modified_time() == t0);

    // The view itself can never mutate.
    REQUIRE_THROWS_AS(keys.begin_mutation(t1), std::logic_error);
}

namespace
{
    using CopyInner = TSD<Int, TS<Int>>;
    using CopyRow   = TSB<"CollectCopyRow", Field<"a", TS<Int>>, Field<"d", CopyInner>>;

    /** Entry "x" holds {7: ts}; key 8 joins without a value at 2 and gets one at 3. */
    struct DictWithUnsetKey
    {
        static constexpr auto name = "dict_with_unset_key";

        static void eval(In<"ts", TS<Int>> ts, Out<TSD<Str, CopyInner>> out)
        {
            const auto now      = out.base().evaluation_time();
            auto       mutation = out.base().as_dict().begin_mutation(now);
            auto       entry    = mutation.at(Value{Str{"x"}}.view());
            auto       inner    = entry.as_dict().begin_mutation(now);
            inner.set(Value{Int{7}}.view(), Value{ts.value()}.view());
            if (ts.value() == 2) { static_cast<void>(inner.at(Value{Int{8}}.view())); }
            if (ts.value() == 3) { inner.set(Value{Int{8}}.view(), Value{ts.value()}.view()); }
        }
    };

    struct DictOfRows
    {
        static constexpr auto name = "dict_of_rows";

        static void eval(In<"ts", TS<Int>> ts, Out<TSD<Str, CopyRow>> out)
        {
            const auto now      = out.base().evaluation_time();
            auto       mutation = out.base().as_dict().begin_mutation(now);
            auto       entry    = mutation.at(Value{Str{"x"}}.view());
            const Value value{ts.value()};
            static_cast<void>(entry.indexed_child_at(0).begin_mutation(now).copy_value_from(value.view()));
            const auto  inner = entry.indexed_child_at(1);
            inner.as_dict().begin_mutation(now).set(Value{Int{7}}.view(), value.view());
        }
    };

    /** Entry "x" is a growing list {0: ts, 2: ts}; position 1 is set at 2 only. */
    struct DictOfGappedLists
    {
        static constexpr auto name = "dict_of_gapped_lists";

        static void eval(In<"ts", TS<Int>> ts, Out<TSD<Str, TSL<TS<Int>>>> out)
        {
            const auto now      = out.base().evaluation_time();
            auto       mutation = out.base().as_dict().begin_mutation(now);
            auto       entry    = mutation.at(Value{Str{"x"}}.view());
            const Value value{ts.value()};
            entry.as_list().resize(3, now);
            for (const std::size_t index : {0, 2})
            {
                static_cast<void>(entry.indexed_child_at(index).begin_mutation(now).copy_value_from(value.view()));
            }
            auto middle = entry.indexed_child_at(1).begin_mutation(now);
            if (ts.value() == 2) { static_cast<void>(middle.copy_value_from(value.view())); }
            if (ts.value() == 3) { static_cast<void>(middle.invalidate()); }
        }
    };

    template <typename Source, typename Target>
    struct CollectFrom
    {
        static Port<Target> compose(Wiring &w, Port<TS<Int>> ts)
        {
            return wire<stdlib::collect, Target>(w, wire<Source>(w, ts));
        }
    };

    template <typename Source, typename Target>
    struct RekeyFrom
    {
        static Port<Target> compose(Wiring &w, Port<TS<Int>> ts, Port<TSD<Str, TS<Str>>> keys)
        {
            return wire<stdlib::rekey>(w, wire<Source>(w, ts), keys).template as<Target>();
        }
    };

    void check_entries(const std::vector<std::optional<Value>> &actual, const Str &key,
                       const std::vector<Value> &expected)
    {
        REQUIRE(actual.size() == expected.size());
        for (std::size_t index = 0; index < expected.size(); ++index)
        {
            CAPTURE(key, index);
            REQUIRE(actual[index].has_value());
            const auto entry = actual[index]->view().as_bundle().at("modified").as_map().at(Value{key}.view());
            CHECK(entry.equals(expected[index].view()));
        }
    }
}  // namespace

TEST_CASE("collections: collect[TSD] and rekey keep a nested key that has no value (hgraph#2369)")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();
    const auto keys = values<Value>(dict_delta<Str, TS<Str>>({{Str{"x"}, Str{"y"}}}), none, none);

    const auto inner = [] {
        return std::vector<Value>{dict_delta<Int, TS<Int>>({{7, 1}}), dict_delta<Int, TS<Int>>({{7, 2}}),
                                  dict_delta<Int, TS<Int>>({{7, 3}, {8, 3}})};
    };
    using Dicts = TSD<Str, CopyInner>;
    check_entries(eval_node<CollectFrom<DictWithUnsetKey, Dicts>>(values<Int>(1, 2, 3)), "x", inner());
    check_entries(eval_node<RekeyFrom<DictWithUnsetKey, Dicts>>(values<Int>(1, 2, 3), keys), "y", inner());
}

TEST_CASE("collections: collect[TSD] and rekey copy a bundle that holds a dictionary (hgraph#2325)")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();
    const auto keys = values<Value>(dict_delta<Str, TS<Str>>({{Str{"x"}, Str{"y"}}}), none, none);

    const auto rows = [] {
        std::vector<Value> out;
        for (Int value : {1, 2, 3}) { out.push_back(tsb_delta<CopyRow>(value, dict_delta<Int, TS<Int>>({{7, value}}))); }
        return out;
    };
    using Rows = TSD<Str, CopyRow>;
    check_entries(eval_node<CollectFrom<DictOfRows, Rows>>(values<Int>(1, 2, 3)), "x", rows());
    check_entries(eval_node<RekeyFrom<DictOfRows, Rows>>(values<Int>(1, 2, 3), keys), "y", rows());
}

TEST_CASE("collections: collect[TSD] and rekey copy a growing list that has a gap (hgraph#2325)")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();
    const auto keys = values<Value>(dict_delta<Str, TS<Str>>({{Str{"x"}, Str{"y"}}}), none, none);

    // Position 1 is set at 2 and lost at 3; the output keeps it without a tick.
    const auto lists = [] {
        return std::vector<Value>{list_delta<TS<Int>>({{0, 1}, {2, 1}}, {}, 3), list_delta<TS<Int>>({{0, 2}, {1, 2}, {2, 2}}),
                                  list_delta<TS<Int>>({{0, 3}, {2, 3}})};
    };
    using Lists = TSD<Str, TSL<TS<Int>>>;
    check_entries(eval_node<CollectFrom<DictOfGappedLists, Lists>>(values<Int>(1, 2, 3)), "x", lists());
    check_entries(eval_node<RekeyFrom<DictOfGappedLists, Lists>>(values<Int>(1, 2, 3), keys), "y", lists());
}

namespace
{
    using TwoDicts = TSB<"CollectionNodesTwoDicts", Field<"d", IntDict>, Field<"e", IntDict>>;

    struct StrictCombineTwoDicts
    {
        static constexpr auto name = "strict_combine_two_dicts";
        static Port<TwoDicts> compose(Wiring &w, Port<TwoDicts> ts)
        {
            return wire<stdlib::combine, TwoDicts>(w, ts, arg<"__strict__">(Bool{true})).as<TwoDicts>();
        }
    };

    struct ConvertDictToItsOwnType
    {
        static constexpr auto name = "convert_dict_to_its_own_type";
        static Port<IntDict> compose(Wiring &w, Port<IntDict> ts)
        {
            return wire<stdlib::convert, IntDict>(w, ts).as<IntDict>();
        }
    };
}  // namespace

// hgraph#2366: a whole-value write ticks every inner child, so a consumer sees
// changes that did not happen.
TEST_CASE("collections: rekey and partition forward only the inner child that ticked (OP-4)")
{
    stdlib::register_standard_operators();
    const auto source = values<Value>(
        dict_delta<Str, Quote>({{"p"s, tsb_delta<Quote>(1, 10)}, {"q"s, tsb_delta<Quote>(2, 20)}}),
        dict_delta<Str, Quote>({{"p"s, tsb_delta<Quote>(std::nullopt, 11)}}), none);
    // The last cycle moves "p" while its value does not tick.
    const auto keys = values<Value>(dict_delta<Str, TS<Str>>({{"p"s, "x"s}, {"q"s, "y"s}}), none,
                                    dict_delta<Str, TS<Str>>({{"p"s, "z"s}}));

    CHECK_OUTPUT((eval_node<stdlib::rekey, QuoteDict, TSD<Str, TS<Str>>>(source, keys)),
                 values<Value>(
                     dict_delta<Str, Quote>({{"x"s, tsb_delta<Quote>(1, 10)}, {"y"s, tsb_delta<Quote>(2, 20)}}),
                     dict_delta<Str, Quote>({{"x"s, tsb_delta<Quote>(std::nullopt, 11)}}),
                     dict_delta<Str, Quote>({{"z"s, tsb_delta<Quote>(1, 11)}}, {"x"s})));

    const auto key_sets = values<Value>(
        dict_delta<Str, TSS<Str>>({{"p"s, set_delta<Str>({"x"s, "w"s}, {})}}), none,
        dict_delta<Str, TSS<Str>>({{"p"s, set_delta<Str>({"z"s}, {"x"s})}}));
    CHECK_OUTPUT((eval_node<stdlib::rekey, QuoteDict, TSD<Str, TSS<Str>>>(source, key_sets)),
                 values<Value>(
                     dict_delta<Str, Quote>({{"x"s, tsb_delta<Quote>(1, 10)}, {"w"s, tsb_delta<Quote>(1, 10)}}),
                     dict_delta<Str, Quote>({{"x"s, tsb_delta<Quote>(std::nullopt, 11)},
                                             {"w"s, tsb_delta<Quote>(std::nullopt, 11)}}),
                     dict_delta<Str, Quote>({{"z"s, tsb_delta<Quote>(1, 11)}}, {"x"s})));

    CHECK_OUTPUT((eval_node<stdlib::partition, QuoteDict, TSD<Str, TS<Str>>>(source, keys)),
                 values<Value>(
                     dict_delta<Str, QuoteDict>(
                         {{"x"s, dict_delta<Str, Quote>({{"p"s, tsb_delta<Quote>(1, 10)}})},
                          {"y"s, dict_delta<Str, Quote>({{"q"s, tsb_delta<Quote>(2, 20)}})}}),
                     dict_delta<Str, QuoteDict>(
                         {{"x"s, dict_delta<Str, Quote>({{"p"s, tsb_delta<Quote>(std::nullopt, 11)}})}}),
                     dict_delta<Str, QuoteDict>(
                         {{"x"s, dict_delta<Str, Quote>({}, {"p"s})},
                          {"z"s, dict_delta<Str, Quote>({{"p"s, tsb_delta<Quote>(1, 11)}})}})));
}

TEST_CASE("collections: rekey and partition forward an equal scalar tick (OP-4)")
{
    stdlib::register_standard_operators();
    const auto one    = dict_delta<Int, TS<Int>>({{1, 5}});
    const auto source = values<Value>(one, one);
    const auto keys   = values<Value>(dict_delta<Int, TS<Str>>({{1, "x"s}}), none);
    const auto moved  = dict_delta<Str, TS<Int>>({{"x"s, 5}});
    CHECK_OUTPUT((eval_node<stdlib::rekey, TSD<Int, TS<Int>>, TSD<Int, TS<Str>>>(source, keys)),
                 values<Value>(moved, moved));
    const auto grouped = dict_delta<Str, TSD<Int, TS<Int>>>({{"x"s, one}});
    CHECK_OUTPUT((eval_node<stdlib::partition, TSD<Int, TS<Int>>, TSD<Int, TS<Str>>>(source, keys)),
                 values<Value>(grouped, grouped));
}

TEST_CASE("collections: strict combine and an identity convert keep the source's own delta")
{
    stdlib::register_standard_operators();
    const auto a = dict_delta<Str, TS<Int>>({{"a"s, 1}});
    const auto b = dict_delta<Str, TS<Int>>({{"b"s, 2}});
    const auto gone = dict_delta<Str, TS<Int>>({}, {"a"s});
    const auto arms = values<Value>(tsb_delta<TwoDicts>(Value{a}, Value{a}), tsb_delta<TwoDicts>(Value{b}, std::nullopt),
                                    tsb_delta<TwoDicts>(Value{gone}, std::nullopt));
    CHECK_OUTPUT(eval_node<StrictCombineTwoDicts>(arms), arms);
    CHECK_OUTPUT(eval_node<ConvertDictToItsOwnType>(values<Value>(a, b, gone)), values<Value>(a, b, gone));
}

TEST_CASE("collections: an inner tick stays narrow below a nested dictionary (OP-4)")
{
    stdlib::register_standard_operators();
    using Nested      = TSD<Str, QuoteDict>;
    const auto source = values<Value>(
        dict_delta<Str, QuoteDict>({{"p"s, dict_delta<Str, Quote>({{"i"s, tsb_delta<Quote>(1, 10)}})}}),
        dict_delta<Str, QuoteDict>({{"p"s, dict_delta<Str, Quote>({{"i"s, tsb_delta<Quote>(std::nullopt, 11)}})}}));
    CHECK_OUTPUT((eval_node<stdlib::rekey, Nested, TSD<Str, TS<Str>>>(
                     source, values<Value>(dict_delta<Str, TS<Str>>({{"p"s, "p"s}}), none))),
                 source);
}

namespace
{
    struct RekeySelected
    {
        static constexpr auto name = "rekey_selected";
        static Port<TSD<Str, IntDict>> compose(Wiring &w, Port<TS<Bool>> first, Port<TSD<Str, IntDict>> a,
                                               Port<TSD<Str, IntDict>> b, Port<TSD<Str, TS<Str>>> keys)
        {
            auto selected = wire<stdlib::if_then_else>(w, first, a, b).as<TSD<Str, IntDict>>();
            return wire<stdlib::rekey>(w, selected, keys).as<TSD<Str, IntDict>>();
        }
    };
    struct UnionSelected
    {
        static constexpr auto name = "union_selected";
        static Port<TSD<Str, IntDict>> compose(Wiring &w, Port<TS<Bool>> first, Port<TSD<Str, IntDict>> a,
                                               Port<TSD<Str, IntDict>> b, Port<TSD<Str, IntDict>> other)
        {
            auto selected = wire<stdlib::if_then_else>(w, first, a, b).as<TSD<Str, IntDict>>();
            return wire<stdlib::union_>(w, selected, other).as<TSD<Str, IntDict>>();
        }
    };
}  // namespace

// A changed source cannot report what only the old one held.
TEST_CASE("collections: a forwarded child drops the keys its new source does not hold")
{
    stdlib::register_standard_operators();
    const auto held = [](Str key, Value inner) { return dict_delta<Str, IntDict>({{std::move(key), std::move(inner)}}); };
    const auto first = values<Bool>(true, false);
    const auto a     = values<Value>(held("p"s, dict_delta<Str, TS<Int>>({{"i"s, 1}, {"j"s, 2}})), none);
    const auto b     = values<Value>(held("p"s, dict_delta<Str, TS<Int>>({{"j"s, 5}, {"k"s, 3}})), none);
    const auto moved = dict_delta<Str, TS<Int>>({{"j"s, 5}, {"k"s, 3}}, {"i"s});
    CHECK_OUTPUT(eval_node<RekeySelected>(first, a, b, values<Value>(dict_delta<Str, TS<Str>>({{"p"s, "x"s}}), none)),
                 values<Value>(held("x"s, dict_delta<Str, TS<Int>>({{"i"s, 1}, {"j"s, 2}})), held("x"s, moved)));
    CHECK_OUTPUT(eval_node<UnionSelected>(first, a, b, values<Value>(none, none)),
                 values<Value>(held("p"s, dict_delta<Str, TS<Int>>({{"i"s, 1}, {"j"s, 2}})), held("p"s, moved)));
}
