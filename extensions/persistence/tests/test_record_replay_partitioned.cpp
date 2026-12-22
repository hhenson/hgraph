// RFC 0019 - record/replay for the shapes where a row is not a whole value.
//
// The existing frame-backend tests round trip a TS and a TSB, where one
// recorded row is one value and replay reads it straight through the
// converter. The three shapes here broke that assumption, and each was
// previously either untested end to end or an outright throw:
//
//   - a partitioned recording (TSD), where a row is a KEY plus a value;
//   - a COMPOUND key, which occupies one column per leaf and so cannot be
//     read back as a single cell;
//   - a frame-valued leaf, where one tick is a RUN of recorded rows.

#include <hgraph/lib/std/operators/table_rows.h>
#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/std/operators/data_frame.h>
#include <hgraph/lib/std/value_util.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/runtime/logger.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/persistence/recording_options.h>
#include <hgraph/persistence/recording_store.h>
#include <hgraph/types/record_replay.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/value/compact_storage.h>
#include <hgraph/types/value/table_codec.h>
#include <hgraph/types/value/value_builder.h>

#include <arrow/api.h>

#include <spdlog/sinks/ringbuffer_sink.h>

#include <catch2/catch_test_macros.hpp>

namespace test_detail
{
    /** The moved tests' store shims: the process-global store forms died at
        RFC 0025 checkpoint 4, so the no-state spellings resolve against the
        ambient GlobalContext state the test established. */
    [[nodiscard]] inline hgraph::GlobalStateView active_state()
    {
        return hgraph::GlobalContext::active_state()->view();
    }
    inline void store_write(std::string_view key, hgraph::Frame frame)
    {
        hgraph::persistence::store_write(active_state(), key, std::move(frame));
    }
    inline void store_write(hgraph::GlobalStateView state, std::string_view key,
                            hgraph::Frame frame)
    {
        hgraph::persistence::store_write(state, key, std::move(frame));
    }
    [[nodiscard]] inline hgraph::Frame store_read(std::string_view key)
    {
        return hgraph::persistence::store_read(active_state(), key);
    }
    [[nodiscard]] inline hgraph::Frame store_read(hgraph::GlobalStateView state,
                                                  std::string_view key)
    {
        return hgraph::persistence::store_read(state, key);
    }
    [[nodiscard]] inline bool store_contains(std::string_view key)
    {
        return hgraph::persistence::store_contains(active_state(), key);
    }
    [[nodiscard]] inline bool store_contains(hgraph::GlobalStateView state, std::string_view key)
    {
        return hgraph::persistence::store_contains(state, key);
    }
}  // namespace test_detail

#include <catch2/matchers/catch_matchers_string.hpp>

#include <filesystem>
#include <string>
#include <vector>

namespace
{
    using namespace hgraph;
using namespace hgraph::persistence::store;
    using namespace hgraph::testing;
    using namespace std::string_literals;

    using PriceDict = TSD<Str, TS<Int>>;
    using NestedPriceDict = TSD<Str, TSD<Str, TS<Int>>>;
    using CompoundKey = Tuple<Int, Str>;
    using LegDict = TSD<CompoundKey, TS<Int>>;
    using Row = Bundle<"tests.replay_partitioned::Row", Field<"a", Int>, Field<"b", Int>>;

    void require_arrow(const arrow::Status &status)
    {
        if (!status.ok())
        {
            throw std::runtime_error(status.ToString());
        }
    }

    template <typename Builder>
    [[nodiscard]] std::shared_ptr<arrow::Array> finish(Builder &builder)
    {
        std::shared_ptr<arrow::Array> result;
        require_arrow(builder.Finish(&result));
        return result;
    }

    [[nodiscard]] std::shared_ptr<arrow::Array> key_column(const std::vector<std::string> &keys)
    {
        arrow::StringBuilder builder;
        require_arrow(builder.AppendValues(keys));
        return finish(builder);
    }

    /** A ``tuple[str, ...]`` wiring argument. The rename parameters are
        constrained to that shape, so a plain list value will not bind. */
    [[nodiscard]] Value names_tuple(std::initializer_list<std::string_view> names)
    {
        const auto *meta = scalar_descriptor<HomogeneousTuple<Str>>::value_meta();
        const auto  binding =
            ValuePlanFactory::instance().type_for(scalar_descriptor<Str>::value_meta());
        ListBuilder builder{binding};
        for (const std::string_view name : names)
        {
            Str entry{name};
            builder.push_back(entry);
        }
        ListStorage storage = builder.build_storage();
        return Value{compact_list_type(binding, *meta), &storage};
    }

    [[nodiscard]] bool equals(const Frame &lhs, const Frame &rhs)
    {
        return lhs.has_value() && rhs.has_value() && lhs.table->Equals(*rhs.table);
    }

    /** A two-column frame - the payload of the frame-valued leaf. */
    [[nodiscard]] Frame row_frame(std::vector<std::int64_t> a, std::vector<std::int64_t> b)
    {
        arrow::Int64Builder a_builder;
        arrow::Int64Builder b_builder;
        require_arrow(a_builder.AppendValues(a));
        require_arrow(b_builder.AppendValues(b));
        return Frame{arrow::Table::Make(
            arrow::schema({arrow::field("a", arrow::int64()), arrow::field("b", arrow::int64())}),
            {finish(a_builder), finish(b_builder)})};
    }

    /** A recording of ``TSD[tuple[int, str], TS[int]]``: the key is spread
        across ``__key_1_0__`` and ``__key_1_1__``, one column per tuple leaf.
        Hand-built because the eval_node harness authors dict keys from a C++
        key type, and a tuple schema is a tag rather than a value type. */
    [[nodiscard]] Frame compound_key_frame()
    {
        arrow::TimestampBuilder date{arrow::timestamp(arrow::TimeUnit::MICRO),
                                     arrow::default_memory_pool()};
        arrow::TimestampBuilder as_of{arrow::timestamp(arrow::TimeUnit::MICRO),
                                      arrow::default_memory_pool()};
        arrow::Int64Builder     leg;
        arrow::StringBuilder    ccy;
        arrow::Int64Builder     value;
        for (const auto &[when, leg_no, currency, item] :
             std::vector<std::tuple<DateTime, std::int64_t, std::string, std::int64_t>>{
                 {MIN_ST, 1, "eur", 10}, {MIN_ST + TimeDelta{1}, 2, "usd", 20}})
        {
            require_arrow(date.Append(when.time_since_epoch().count()));
            require_arrow(as_of.Append(when.time_since_epoch().count()));
            require_arrow(leg.Append(leg_no));
            require_arrow(ccy.Append(currency));
            require_arrow(value.Append(item));
        }
        return Frame{arrow::Table::Make(
            arrow::schema({arrow::field("__date_time__", arrow::timestamp(arrow::TimeUnit::MICRO)),
                           arrow::field("__as_of__", arrow::timestamp(arrow::TimeUnit::MICRO)),
                           arrow::field("__key_1_0__", arrow::int64()),
                           arrow::field("__key_1_1__", arrow::utf8()),
                           arrow::field("value", arrow::int64())}),
            {finish(date), finish(as_of), finish(leg), finish(ccy), finish(value)}, 2)};
    }

    template <typename TS_>
    struct RecordGraph
    {
        [[maybe_unused]] static constexpr auto name = "partitioned_record_graph";

        static Port<TS_> compose(Wiring &w, Port<TS_> ts)
        {
            wire<stdlib::record>(w, ts, Str{"ticks"}, arg<"recordable_id">(Str{"book"}));
            return ts;  // eval_node needs an output; the recording is the side effect
        }
    };

    template <typename TS_>
    struct ReplayGraph
    {
        [[maybe_unused]] static constexpr auto name = "partitioned_replay_graph";

        static Port<TS_> compose(Wiring &w)
        {
            return wire<stdlib::replay, TS_>(w, Str{"ticks"}, arg<"recordable_id">(Str{"book"}))
                .template as<TS_>();
        }
    };

    /** Records explicit removal rows, including removals at an intermediate
        level of a nested TSD. */
    template <typename TS_>
    struct TrackedRecordGraph
    {
        [[maybe_unused]] static constexpr auto name = "tracked_partitioned_record_graph";

        static Port<TS_> compose(Wiring &w, Port<TS_> ts)
        {
            wire<stdlib::record>(w, ts, Str{"ticks"}, arg<"recordable_id">(Str{"book"}),
                                 arg<"removes">(persistence::RecordRemoves::Track));
            return ts;
        }
    };

    /** Replay a recording and record what came back. The echo is the assertion:
        a key rebuilt wrongly re-records under different key columns, so the two
        recordings can only agree if the reassembly is the exact inverse of the
        flattening. */
    template <typename TS_>
    struct EchoGraph
    {
        [[maybe_unused]] static constexpr auto name = "partitioned_echo_graph";

        static Port<TS_> compose(Wiring &w)
        {
            auto out = wire<stdlib::replay, TS_>(w, Str{"ticks"}, arg<"recordable_id">(Str{"book"}))
                           .template as<TS_>();
            wire<stdlib::record>(w, out, Str{"echo"}, arg<"recordable_id">(Str{"book"}));
            return out;
        }
    };

    template <typename TS_>
    struct TrackedEchoGraph
    {
        [[maybe_unused]] static constexpr auto name = "tracked_partitioned_echo_graph";

        static Port<TS_> compose(Wiring &w)
        {
            auto out = wire<stdlib::replay, TS_>(w, Str{"ticks"}, arg<"recordable_id">(Str{"book"}))
                           .template as<TS_>();
            wire<stdlib::record>(w, out, Str{"echo"}, arg<"recordable_id">(Str{"book"}),
                                 arg<"removes">(persistence::RecordRemoves::Track));
            return out;
        }
    };

    template <typename TS_>
    struct TableRoundTripRecordGraph
    {
        [[maybe_unused]] static constexpr auto name = "partitioned_table_round_trip_record_graph";

        static Port<TS_> compose(Wiring &w, Port<TS_> ts)
        {
            auto rows = wire<stdlib::to_table>(w, ts);
            auto out = wire<stdlib::from_table, TS_>(w, rows).template as<TS_>();
            wire<stdlib::record>(w, out, Str{"table_echo"}, arg<"recordable_id">(Str{"book"}));
            return out;
        }
    };

    /** Records with a ``frame_prefix``, so the frame's columns land under
        qualified names. */
    template <typename TS_>
    struct PrefixedRecordGraph
    {
        [[maybe_unused]] static constexpr auto name = "prefixed_record_graph";

        static Port<TS_> compose(Wiring &w, Port<TS_> ts)
        {
            wire<stdlib::record>(w, ts, Str{"ticks"}, arg<"recordable_id">(Str{"book"}),
                                 arg<"frame_prefix">(Str{"px_"}));
            return ts;
        }
    };

    /** Replays a prefixed recording, supplying the same prefix it was recorded
        with - which replay now requires rather than recovering by position. */
    template <typename TS_>
    struct PrefixedReplayGraph
    {
        [[maybe_unused]] static constexpr auto name = "prefixed_replay_graph";

        static Port<TS_> compose(Wiring &w)
        {
            return wire<stdlib::replay, TS_>(w, Str{"ticks"}, arg<"recordable_id">(Str{"book"}),
                                             arg<"frame_prefix">(Str{"px_"}))
                .template as<TS_>();
        }
    };

    /** A ``TSD[str, TS[int]]`` recording whose key column is called ``symbol``,
        alongside an UNRELATED column that happens to be called ``__key_1__``.

        That second column is the point. Replay used to normalise a stored table
        by renaming its columns onto the layout's canonical names, which assumed
        those names never occur as real data - so ``symbol`` -> ``__key_1__``
        collided with a column that was none of its business, and the recording
        became unreadable through no fault of its author. */
    [[nodiscard]] Frame decoy_named_frame()
    {
        arrow::TimestampBuilder date{arrow::timestamp(arrow::TimeUnit::MICRO),
                                     arrow::default_memory_pool()};
        arrow::TimestampBuilder as_of{arrow::timestamp(arrow::TimeUnit::MICRO),
                                      arrow::default_memory_pool()};
        arrow::StringBuilder    symbol;
        arrow::Int64Builder     value;
        arrow::Int64Builder     decoy;
        for (const auto &[when, sym, item, junk] :
             std::vector<std::tuple<DateTime, std::string, std::int64_t, std::int64_t>>{
                 {MIN_ST, "a", 1, 111}, {MIN_ST + TimeDelta{1}, "b", 2, 222}})
        {
            require_arrow(date.Append(when.time_since_epoch().count()));
            require_arrow(as_of.Append(when.time_since_epoch().count()));
            require_arrow(symbol.Append(sym));
            require_arrow(value.Append(item));
            require_arrow(decoy.Append(junk));
        }
        return Frame{arrow::Table::Make(
            arrow::schema({arrow::field("__date_time__", arrow::timestamp(arrow::TimeUnit::MICRO)),
                           arrow::field("__as_of__", arrow::timestamp(arrow::TimeUnit::MICRO)),
                           arrow::field("symbol", arrow::utf8()),
                           arrow::field("value", arrow::int64()),
                           arrow::field("__key_1__", arrow::int64())}),
            {finish(date), finish(as_of), finish(symbol), finish(value), finish(decoy)}, 2)};
    }

    /** Replays with the projection the recording used. */
    template <typename TS_>
    struct ProjectedReplayGraph
    {
        [[maybe_unused]] static constexpr auto name = "projected_replay_graph";

        static Port<TS_> compose(Wiring &w)
        {
            return wire<stdlib::replay, TS_>(
                       w, Str{"ticks"}, arg<"recordable_id">(Str{"book"}),
                       arg<"partition_names">(names_tuple({"symbol"})))
                .template as<TS_>();
        }
    };

    using QuoteBundle = UnNamedTSB<Field<"bid", TS<Int>>, Field<"ask", TS<Int>>>;
    using BundledPrices = TSD<Str, QuoteBundle>;

    struct UngroupRecordGraph
    {
        [[maybe_unused]] static constexpr auto name = "ungroup_record_graph";

        static Port<TS<FrameOf<Row>>> compose(Wiring &w, Port<TSD<Str, TS<FrameOf<Row>>>> ts)
        {
            return RecordGraph<TS<FrameOf<Row>>>::compose(
                w, wire<stdlib::data_frame::ungroup>(w, ts).as<TS<FrameOf<Row>>>());
        }
    };

    /** The process log while in scope, without the run's own lines. */
    struct CapturedWarnings
    {
        std::shared_ptr<spdlog::logger> previous{log::shared_logger()};
        std::shared_ptr<spdlog::sinks::ringbuffer_sink_mt> sink{
            std::make_shared<spdlog::sinks::ringbuffer_sink_mt>(16)};

        CapturedWarnings()
        {
            auto logger = std::make_shared<spdlog::logger>("hgraph-record-test", sink);
            logger->set_pattern("%v");
            logger->set_level(spdlog::level::warn);
            log::set_logger(std::move(logger));
        }
        CapturedWarnings(const CapturedWarnings &) = delete;
        CapturedWarnings &operator=(const CapturedWarnings &) = delete;
        ~CapturedWarnings() { log::set_logger(previous); }
    };

    template <typename Book, typename Quote> auto bid_field(Quote &quote)
    {
        if constexpr (std::is_same_v<Book, BundledPrices>) { return quote.template field<"bid">(); }
        else { return quote.at(Str{"bid"}); }
    }

    template <typename Book, typename Quote> auto ask_field(Quote &quote)
    {
        if constexpr (std::is_same_v<Book, BundledPrices>) { return quote.template field<"ask">(); }
        else { return quote.at(Str{"ask"}); }
    }

    template <typename Book> struct QuoteUpdates
    {
        static void eval(In<"step", TS<Int>> step, Out<Book> book)
        {
            auto quote = book.at(Str{"x"});
            auto bid = bid_field<Book>(quote);
            if (step.value() == 0) {
                bid.set(Int{7});
                ask_field<Book>(quote).set(Int{13});
            } else if (step.value() == 1) {
                static_cast<void>(bid.begin_mutation(bid.evaluation_time()).invalidate());
            } else if (step.value() == 3) {
                bid.set(Int{11});
            }
        }
    };

    template <typename Book> struct ReadQuoteOnClock
    {
        static void eval(In<"clock", TS<Int>>,
                         In<"book", Book, InputValidity::Unchecked, InputActivity::Passive> book,
                         Out<TS<Int>> out)
        {
            REQUIRE(book.contains(Str{"x"}));
            auto quote = book.at(Str{"x"});
            REQUIRE(quote.valid());
            if constexpr (std::is_same_v<Book, NestedPriceDict>) { REQUIRE(quote.contains(Str{"bid"})); }
            REQUIRE(ask_field<Book>(quote).value() == 13);
            auto bid = bid_field<Book>(quote);
            out.set(bid.valid() ? bid.value() : Int{-1});
        }
    };

    template <typename Book, stdlib::ToTableMode Mode, bool Segmented> struct WriteQuote
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> clock)
        {
            auto source = wire<QuoteUpdates<Book>>(w, clock);
            wire<stdlib::record>(w, source, Str{"ticks"}, arg<"recordable_id">(Str{"book"}),
                                 arg<"mode">(Mode), arg<"flush_rows">(Int{Segmented ? 1 : 0}));
            return wire<ReadQuoteOnClock<Book>>(w, clock, source);
        }
    };

    template <typename Book> struct ReplayQuote
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> clock)
        {
            return wire<ReadQuoteOnClock<Book>>(w, clock, ReplayGraph<Book>::compose(w));
        }
    };

    /** Both runs under the same frame-backend configuration. */
    void use_frame_backend(GlobalContext &context)
    {
        stdlib::register_standard_operators();
        record_replay::set_config(
            context.state().view(),
            record_replay::RecordReplayConfig{.backend = "hgraph.persistence.frame"});
    }
}  // namespace

TEST_CASE("partitioned record/replay: a TSD round-trips through the store")
{
    GlobalContext context;
    use_frame_backend(context);

    const Value first = dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}});
    const Value second = dict_delta<Str, TS<Int>>({{"a"s, 3}});
    const Value third = dict_delta<Str, TS<Int>>({{"b"s, 4}});

    (void)eval_node<RecordGraph<PriceDict>>(values<Value>(first, second, third));

    REQUIRE(test_detail::store_contains("book.ticks"));
    const Frame recorded = test_detail::store_read("book.ticks");
    // One row per (key, tick): two keys on the first tick, one on each after.
    CHECK(frame_rows(recorded) == 4);

    CHECK_OUTPUT(eval_node<ReplayGraph<PriceDict>>(), values<Value>(first, second, third));
}

namespace
{
    template <typename Book, stdlib::ToTableMode Mode, bool Segmented>
    void check_withdrawn_quote()
    {
        CAPTURE(static_cast<Int>(Mode), Segmented);
        GlobalContext context;
        use_frame_backend(context);
        const auto clock = values<Int>(0, 1, 2, 3);
        const auto expected = values<Int>(7, -1, -1, 11);
        using Writer = WriteQuote<Book, Mode, Segmented>;
        CHECK_OUTPUT(eval_node<Writer>(clock), expected);
        CHECK(persistence::is_segmented_recording(test_detail::store_read("book.ticks")) == Segmented);
        CHECK_OUTPUT(eval_node<ReplayQuote<Book>>(clock), expected);
    }

    template <typename Book> void check_quote_modes()
    {
        using enum stdlib::ToTableMode;
        check_withdrawn_quote<Book, Tick, false>();
        check_withdrawn_quote<Book, Tick, true>();
        check_withdrawn_quote<Book, Sample, false>();
        check_withdrawn_quote<Book, Sample, true>();
        check_withdrawn_quote<Book, Snap, false>();
        check_withdrawn_quote<Book, Snap, true>();
    }
}

TEST_CASE("partitioned record/replay: a dictionary field can withdraw while its key and sibling remain")
{
    SECTION("bundle fields") { check_quote_modes<BundledPrices>(); }
    SECTION("dictionary fields") { check_quote_modes<NestedPriceDict>(); }
}

TEST_CASE("partitioned record/replay: an outer nested-TSD removal uses its key "
          "prefix")
{
    GlobalContext context;
    use_frame_backend(context);

    const Value first = dict_delta<Str, TSD<Str, TS<Int>>>(
        {{"desk"s, dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}})}});
    const Value removed = dict_delta<Str, TSD<Str, TS<Int>>>({}, {"desk"s});

    (void)eval_node<TrackedRecordGraph<NestedPriceDict>>(values<Value>(first, removed));

    const Frame recorded = test_detail::store_read("book.ticks");
    REQUIRE(frame_rows(recorded) == 3);
    const auto inner_key = recorded.table->GetColumnByName("__key_2__");
    REQUIRE(inner_key != nullptr);
    CHECK(inner_key->chunk(0)->IsNull(2));

    CHECK_OUTPUT(eval_node<ReplayGraph<NestedPriceDict>>(), values<Value>(first, removed));
}

TEST_CASE("partitioned record/replay: a compound TSD key round-trips through "
          "its flattened columns")
{
    GlobalContext context;
    use_frame_backend(context);

    const Frame recorded = compound_key_frame();
    test_detail::store_write("book.ticks", recorded);

    // Replaying this threw outright until the key could be rebuilt from the
    // columns it was flattened into.
    (void)eval_node<EchoGraph<LegDict>>();

    REQUIRE(test_detail::store_contains("book.echo"));
    const Frame echo = test_detail::store_read("book.echo");
    REQUIRE(frame_rows(echo) == 2);

    // The key columns must come back exactly as they went in - a key rebuilt
    // with its components swapped or dropped would not survive this.
    for (const std::string &column : {"__key_1_0__"s, "__key_1_1__"s, "value"s})
    {
        const auto original = recorded.table->GetColumnByName(column);
        const auto returned = echo.table->GetColumnByName(column);
        REQUIRE(returned != nullptr);
        INFO("column: " << column);
        CHECK(returned->chunk(0)->Equals(*original->chunk(0)));
    }
}

TEST_CASE("partitioned record/replay: a frame-valued leaf replays whole "
          "frames, not rows")
{
    GlobalContext context;
    use_frame_backend(context);

    // A frame tick records one row PER FRAME ROW, so replay has to group the
    // run of rows sharing a value time back into a single frame. Reading them
    // one at a time would tick three times carrying one row each.
    const Frame first = row_frame({1, 2, 3}, {10, 20, 30});
    const Frame second = row_frame({4}, {40});

    (void)eval_node<RecordGraph<TS<FrameOf<Row>>>>(values<Frame>(first, second));

    const Frame recorded = test_detail::store_read("book.ticks");
    // Four recorded rows - three from the first tick, one from the second.
    REQUIRE(frame_rows(recorded) == 4);

    const auto replayed = eval_node<ReplayGraph<TS<FrameOf<Row>>>>();
    REQUIRE(replayed.size() == 2);
    REQUIRE(replayed[0].has_value());
    REQUIRE(replayed[1].has_value());
    CHECK(equals(*replayed[0], first));
    CHECK(equals(*replayed[1], second));
}

TEST_CASE("partitioned record/replay: frame-valued leaves beneath a TSD "
          "round-trip by key")
{
    GlobalContext context;
    use_frame_backend(context);

    const Frame one = row_frame({1, 2}, {10, 20});
    const Frame two = row_frame({3}, {30});
    const Frame next = row_frame({4, 5, 6}, {40, 50, 60});
    const Value first = dict_delta<Str, TS<FrameOf<Row>>>({{Str{"one"}, one}, {Str{"two"}, two}});
    const Value second = dict_delta<Str, TS<FrameOf<Row>>>({{Str{"one"}, next}});

    (void)eval_node<RecordGraph<TSD<Str, TS<FrameOf<Row>>>>>(values<Value>(first, second));

    const Frame recorded = test_detail::store_read("book.ticks");
    REQUIRE(frame_rows(recorded) == 6);
    REQUIRE(recorded.table->GetColumnByName("__key_1__") != nullptr);

    // Re-recording the replayed keyed frames proves that replay groups each
    // key's row run back into one Frame tick before descending into the TSD.
    (void)eval_node<EchoGraph<TSD<Str, TS<FrameOf<Row>>>>>();
    const Frame echoed = test_detail::store_read("book.echo");
    REQUIRE(echoed.has_value());
    CHECK(echoed.table->Equals(*recorded.table));

    (void)eval_node<TableRoundTripRecordGraph<TSD<Str, TS<FrameOf<Row>>>>>(
        values<Value>(first, second));
    const Frame table_echo = test_detail::store_read("book.table_echo");
    REQUIRE(table_echo.has_value());
    CHECK(table_echo.table->Equals(*recorded.table));
}

TEST_CASE("partitioned record/replay: a keyed frame removal round-trips")
{
    GlobalContext context;
    use_frame_backend(context);

    const Frame initial = row_frame({1, 2}, {10, 20});
    const Value first = dict_delta<Str, TS<FrameOf<Row>>>({{Str{"one"}, initial}});
    const Value removed = dict_delta<Str, TS<FrameOf<Row>>>({}, {Str{"one"}});

    (void)eval_node<TrackedRecordGraph<TSD<Str, TS<FrameOf<Row>>>>>(values<Value>(first, removed));
    const Frame recorded = test_detail::store_read("book.ticks");
    REQUIRE(frame_rows(recorded) == 3);

    (void)eval_node<TrackedEchoGraph<TSD<Str, TS<FrameOf<Row>>>>>();
    const Frame echoed = test_detail::store_read("book.echo");
    REQUIRE(echoed.has_value());
    CHECK(echoed.table->Equals(*recorded.table));
}

TEST_CASE("partitioned record/replay: a frame with no rows is not written, and is reported once (hgraph#2523)")
{
    GlobalContext context;
    use_frame_backend(context);
    using Frames = TS<FrameOf<Row>>;
    using KeyedFrames = TSD<Str, Frames>;
    const Frame full = row_frame({1, 2}, {10, 20});
    const Frame next = row_frame({3}, {30});
    const Frame empty = row_frame({}, {});
    const auto first = dict_delta<Str, Frames>({{Str{"p"}, full}});

    const auto check_warning = [](CapturedWarnings &log, std::string_view when) {
        const auto lines = log.sink->last_formatted();
        REQUIRE(lines.size() == 1);
        CHECK_THAT(lines.front(), Catch::Matchers::ContainsSubstring("record: 'book.ticks' at " + std::string{when}));
        CHECK_THAT(lines.front(), Catch::Matchers::ContainsSubstring(
                                      "the empty frame was not written, and a replay keeps the rows before it"));
    };

    SECTION("a lone frame")
    {
        CapturedWarnings log;
        (void)eval_node<RecordGraph<Frames>>(values<Frame>(full, empty, empty, next));
        check_warning(log, "1970-01-01 00:00:00.000002");
        // The rows held before the empty frames are written at stop.
        CHECK(frame_rows(test_detail::store_read("book.ticks")) == 3);
        const auto replayed = eval_node<ReplayGraph<Frames>>();
        REQUIRE(replayed.size() == 4);
        CHECK(equals(replayed[0].value(), full));
        CHECK_FALSE(replayed[1].has_value());
        CHECK_FALSE(replayed[2].has_value());
        CHECK(equals(replayed[3].value(), next));
    }
    SECTION("under a key")
    {
        CapturedWarnings log;
        (void)eval_node<RecordGraph<KeyedFrames>>(
            values<Value>(first, dict_delta<Str, Frames>({{Str{"p"}, empty}, {Str{"q"}, next}})));
        check_warning(log, "1970-01-01 00:00:00.000002");
        const Frame recorded = test_detail::store_read("book.ticks");
        CHECK(recorded.table->GetColumnByName("__key_1__")->ToString() ==
              arrow::ChunkedArray{key_column({"p", "p", "q"})}.ToString());
        (void)eval_node<EchoGraph<KeyedFrames>>();
        CHECK(equals(test_detail::store_read("book.echo"), recorded));
    }
    SECTION("ungroup whose last key goes away")
    {
        CapturedWarnings log;
        (void)eval_node<UngroupRecordGraph>(values<Value>(first, dict_delta<Str, Frames>({}, {Str{"p"}})));
        check_warning(log, "1970-01-01 00:00:00.000002");
        CHECK(frame_rows(test_detail::store_read("book.ticks")) == 2);
    }
    SECTION("ungroup whose keys all hold a frame with no rows")
    {
        CapturedWarnings log;
        (void)eval_node<UngroupRecordGraph>(
            values<Value>(first, dict_delta<Str, Frames>({{Str{"p"}, empty}, {Str{"q"}, empty}})));
        check_warning(log, "1970-01-01 00:00:00.000002");
        CHECK(frame_rows(test_detail::store_read("book.ticks")) == 2);
    }
    SECTION("nothing to report")
    {
        CapturedWarnings log;
        (void)eval_node<RecordGraph<Frames>>(values<Frame>(full, next));
        CHECK(log.sink->last_formatted().empty());
    }
    SECTION("a tick that only removes a key writes no row, and is not an empty frame")
    {
        CapturedWarnings log;
        (void)eval_node<RecordGraph<KeyedFrames>>(values<Value>(first, dict_delta<Str, Frames>({}, {Str{"p"}})));
        CHECK(frame_rows(test_detail::store_read("book.ticks")) == 2);
        CHECK(log.sink->last_formatted().empty());
    }
}

TEST_CASE("partitioned record/replay: a frame with no table is rejected explicitly")
{
    GlobalContext context;
    use_frame_backend(context);

    CHECK_THROWS_WITH(
        (void)eval_node<RecordGraph<TS<FrameOf<Row>>>>(values<Frame>(Frame{})),
        Catch::Matchers::ContainsSubstring("the Frame holds no table"));
    CHECK_FALSE(test_detail::store_contains("book.ticks"));
}

TEST_CASE("partitioned record/replay: a prefixed frame recording still replays")
{
    GlobalContext context;
    use_frame_backend(context);

    const Frame first = row_frame({1, 2}, {10, 20});
    const Frame second = row_frame({3}, {30});

    (void)eval_node<PrefixedRecordGraph<TS<FrameOf<Row>>>>(values<Frame>(first, second));

    const Frame recorded = test_detail::store_read("book.ticks");
    // The prefix is what keeps a frame's columns clear of the bitemporal and
    // key columns, so it has to actually reach the recording.
    REQUIRE(recorded.table->GetColumnByName("px_a") != nullptr);
    REQUIRE(recorded.table->GetColumnByName("px_b") != nullptr);
    CHECK(recorded.table->GetColumnByName("a") == nullptr);

    // Replay resolves the payload by its CONFIGURED name, so it has to be given
    // the same prefix the recording used.
    const auto replayed = eval_node<PrefixedReplayGraph<TS<FrameOf<Row>>>>();
    REQUIRE(replayed.size() == 2);
    REQUIRE(replayed[0].has_value());
    REQUIRE(replayed[1].has_value());
    // Round-tripped under the frame's OWN names, not the prefixed ones.
    CHECK(equals(*replayed[0], first));
    CHECK(equals(*replayed[1], second));
}

TEST_CASE("partitioned record/replay: replaying without the recorded prefix fails")
{
    GlobalContext context;
    use_frame_backend(context);

    (void)eval_node<PrefixedRecordGraph<TS<FrameOf<Row>>>>(values<Frame>(row_frame({1}, {10})));

    // This used to SUCCEED: the payload was recovered positionally, so a
    // caller could omit the prefix and still get its frame back. That made a
    // supplied frame_prefix ignorable, and position does not identify a column
    // in general - a default recording and one with as_of omitted plus removes
    // tracked are both four columns with different meanings at index 1. A
    // projection that does not describe the recording is now an error naming
    // the column it could not find, rather than a plausible-looking frame.
    CHECK_THROWS_WITH(eval_node<ReplayGraph<TS<FrameOf<Row>>>>(),
                      Catch::Matchers::ContainsSubstring("recording has no column 'a'") &&
                          Catch::Matchers::ContainsSubstring("must match the one used to record"));
}

TEST_CASE("assemble_from_paths: a nested key is rebuilt through the paths it "
          "was flattened down")
{
    // The unit behind the replay case above, exercised at a depth the
    // recording layer does not yet produce - the inverse has to be defined by
    // the paths, not by an assumed one level of nesting.
    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = scalar_descriptor<Int>::value_meta();
    const auto *str_meta = scalar_descriptor<Str>::value_meta();
    const auto *inner = registry.tuple({int_meta, str_meta});
    const auto *outer = registry.tuple({inner, int_meta});

    // Paths as flatten_value emits them: depth-first, in field order.
    const std::vector<std::vector<std::size_t>> paths{{0, 0}, {0, 1}, {1}};
    const std::vector<Value> leaves{Value{Int{7}}, Value{Str{"eur"}}, Value{Int{9}}};

    const Value key = stdlib::table_ts_detail::assemble_from_paths(outer, paths, leaves);
    REQUIRE(key.has_value());
    CHECK(key.schema() == outer);

    const auto tuple = key.view().as_tuple();
    CHECK(tuple[0].as_tuple()[0].checked_as<Int>() == Int{7});
    CHECK(tuple[0].as_tuple()[1].checked_as<Str>() == Str{"eur"});
    CHECK(tuple[1].checked_as<Int>() == Int{9});

    // An empty cell is not a key component - building a partial key would
    // replay ticks under a key that never existed.
    const std::vector<Value> missing{Value{Int{7}}, Value{}, Value{Int{9}}};
    CHECK_THROWS_AS(stdlib::table_ts_detail::assemble_from_paths(outer, paths, missing),
                    std::invalid_argument);
}

TEST_CASE("partitioned record/replay: a stored column named like a canonical "
          "one does not break the projection")
{
    GlobalContext context;
    use_frame_backend(context);

    // The recording keys on `symbol` and also carries an unrelated `__key_1__`.
    const Frame stored = decoy_named_frame();
    // Pinned, so the case cannot quietly stop being exercised: without the
    // decoy this test passes for the wrong reason.
    REQUIRE(stored.table->GetColumnByName("__key_1__") != nullptr);
    REQUIRE(stored.table->GetColumnByName("symbol") != nullptr);
    test_detail::store_write("book.ticks", stored);

    // Renaming `symbol` -> `__key_1__` collided with the decoy and made this
    // recording unreadable. Resolving to a column INDEX instead leaves the
    // stored names alone, so the decoy is simply a column nobody asked for.
    const auto replayed = eval_node<ProjectedReplayGraph<PriceDict>>();
    CHECK_OUTPUT(replayed, values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}}),
                                         dict_delta<Str, TS<Int>>({{"b"s, 2}})));
}

namespace
{
    /** Records with an explicit backend, whatever the graph is configured for. */
    template <typename TS_>
    struct LocalModelRecordGraph
    {
        [[maybe_unused]] static constexpr auto name = "local_model_record_graph";

        static Port<TS_> compose(Wiring &w, Port<TS_> ts)
        {
            wire<stdlib::record>(w, ts, Str{"ticks"}, arg<"recordable_id">(Str{"local"}),
                                 arg<"model">(Str{"DataFrame"}));
            return ts;
        }
    };
}  // namespace

TEST_CASE("record/replay: a call selects its backend independently of the graph")
{
    GlobalContext context;
    stdlib::register_standard_operators();
    // The GRAPH is configured for the in-memory model...
    record_replay::set_config(
        context.state().view(),
        record_replay::RecordReplayConfig{.backend = std::string{record_replay::MEMORY}});

    // ...but this call asks for the data-frame backend. requires_ runs before
    // the node exists, so the only way this can work is the call-site scalar -
    // and every overload has to consult it, or the call matches several or
    // none (see record_replay::effective_backend).
    (void)eval_node<LocalModelRecordGraph<PriceDict>>(
        values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}})));

    // A frame reached the frame store, which only the frame-backend overload
    // writes to - the in-memory overloads record into GlobalState instead.
    CHECK(test_detail::store_contains("local.ticks"));
}

namespace
{
    /** Records the as-of column under a non-default name. */
    template <typename TS_>
    struct RenamedAsOfRecordGraph
    {
        [[maybe_unused]] static constexpr auto name = "renamed_as_of_record_graph";

        static Port<TS_> compose(Wiring &w, Port<TS_> ts)
        {
            wire<stdlib::record>(w, ts, Str{"ticks"}, arg<"recordable_id">(Str{"book"}),
                                 arg<"as_of_key">(Str{"revision"}));
            return ts;
        }
    };

    /** Replays naming an as-of column that is not in the recording. */
    template <typename TS_>
    struct MistypedAsOfReplayGraph
    {
        [[maybe_unused]] static constexpr auto name = "mistyped_as_of_replay_graph";

        static Port<TS_> compose(Wiring &w)
        {
            return wire<stdlib::replay, TS_>(w, Str{"ticks"}, arg<"recordable_id">(Str{"book"}),
                                             arg<"as_of_key">(Str{"typo"}))
                .template as<TS_>();
        }
    };

    /** Records explicit removals under a non-default name. */
    template <typename TS_>
    struct RenamedRemovalRecordGraph
    {
        [[maybe_unused]] static constexpr auto name = "renamed_removal_record_graph";

        static Port<TS_> compose(Wiring &w, Port<TS_> ts)
        {
            wire<stdlib::record>(w, ts, Str{"ticks"}, arg<"recordable_id">(Str{"book"}),
                                 arg<"removes">(persistence::RecordRemoves::Track),
                                 arg<"removed_names">(names_tuple({"gone"})));
            return ts;
        }
    };

    /** Replays the renamed removal projection explicitly. */
    template <typename TS_>
    struct RenamedRemovalReplayGraph
    {
        [[maybe_unused]] static constexpr auto name = "renamed_removal_replay_graph";

        static Port<TS_> compose(Wiring &w)
        {
            return wire<stdlib::replay, TS_>(
                       w, Str{"ticks"}, arg<"recordable_id">(Str{"book"}),
                       arg<"removed_names">(names_tuple({"gone"})))
                .template as<TS_>();
        }
    };
}  // namespace

TEST_CASE("partitioned record/replay: a mistyped as-of projection is refused, not ignored")
{
    GlobalContext context;
    use_frame_backend(context);

    (void)eval_node<RenamedAsOfRecordGraph<PriceDict>>(
        values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}})));
    REQUIRE(test_detail::store_read("book.ticks").table->GetColumnByName("revision") != nullptr);

    // The as-of column MAY be absent - a recording with as_of: Omit has none -
    // so resolution tolerates a miss there. But naming one asserts it exists.
    // Without that distinction this silently proceeded as though the recording
    // carried no as-of at all, and revision selection then picks whichever row
    // it likes among duplicate value times.
    CHECK_THROWS_WITH(eval_node<MistypedAsOfReplayGraph<PriceDict>>(),
                      Catch::Matchers::ContainsSubstring("recording has no column 'typo'"));
}

TEST_CASE("partitioned record/replay: an omitted renamed as-of projection is refused")
{
    GlobalContext context;
    use_frame_backend(context);

    (void)eval_node<RenamedAsOfRecordGraph<PriceDict>>(
        values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}})));
    const Frame recorded = test_detail::store_read("book.ticks");
    REQUIRE(recorded.table->schema()->metadata() != nullptr);
    CHECK(recorded.table->schema()
              ->metadata()
              ->Get("hgraph.recording.projection.column.1")
              .ValueOr("") == "revision");

    // An unnamed optional projection used to be treated as absent. The
    // writer's metadata now proves that it is present under another name, so
    // replay cannot silently discard revision semantics.
    CHECK_THROWS_WITH(eval_node<ReplayGraph<PriceDict>>(),
                      Catch::Matchers::ContainsSubstring("stored projection names that column "
                                                         "'revision'"));
}

TEST_CASE("partitioned record/replay: an omitted renamed removal projection is refused")
{
    GlobalContext context;
    use_frame_backend(context);

    const Value added = dict_delta<Str, TS<Int>>({{"a"s, 1}});
    const Value removed = dict_delta<Str, TS<Int>>({}, {"a"s});
    const auto  ticks = values<Value>(added, removed);
    (void)eval_node<RenamedRemovalRecordGraph<PriceDict>>(ticks);

    const Frame recorded = test_detail::store_read("book.ticks");
    REQUIRE(recorded.table->schema()->metadata() != nullptr);
    CHECK(recorded.table->schema()
              ->metadata()
              ->Get("hgraph.recording.projection.column.2")
              .ValueOr("") == "gone");
    CHECK_OUTPUT(eval_node<RenamedRemovalReplayGraph<PriceDict>>(), ticks);

    // Without the matching projection the removal flag was previously read as
    // an omitted column, leaving the key alive and silently changing data.
    CHECK_THROWS_WITH(eval_node<ReplayGraph<PriceDict>>(),
                      Catch::Matchers::ContainsSubstring("stored projection names that column "
                                                         "'gone'"));
}

namespace
{
    using PriceBook = TSD<Str, TSD<Str, PriceDict>>;

    struct UpdatePriceDictionary
    {
        static void eval(In<"clock", TS<Int>> clock, Scalar<"priced", Bool> priced,
                         Scalar<"sibling", Bool> sibling, Scalar<"price_key", Str> price_key, Out<PriceBook> book)
        {
            const Int tick = clock.value();
            if (tick == 2) { return; }
            auto entry = book.at(Str{"x"});
            if (tick == 4) {
                entry.at(Str{"keep"}).set(Str{"amount"}, Int{17});
                return;
            }
            auto price = entry.at(price_key.value());
            if (tick == 1) {
                static_cast<void>(price.base().begin_mutation(price.evaluation_time()).invalidate());
            } else {
                if (tick == 0 && sibling.value()) { entry.at(Str{"keep"}).set(Str{"amount"}, Int{13}); }
                if ((tick == 0 && priced.value()) || (tick == 3 && sibling.value())) {
                    price.set(Str{"amount"}, tick == 0 ? Int{7} : Int{11});
                } else {
                    price.begin_mutation(price.evaluation_time()).touch();
                }
            }
        }
    };

    struct ObservePriceDictionary
    {
        static void eval(In<"clock", TS<Int>>,
                         In<"book", PriceBook, InputValidity::Unchecked, InputActivity::Passive> book,
                         Scalar<"sibling", Bool> sibling, Scalar<"price_key", Str> price_key, Out<TS<Int>> out)
        {
            REQUIRE(book.contains(Str{"x"}));
            auto entry = book.at(Str{"x"});
            REQUIRE(entry.valid());
            REQUIRE(entry.contains(price_key.value()));
            REQUIRE(entry.contains(Str{"keep"}) == sibling.value());
            if (entry.contains(Str{"keep"})) { REQUIRE(entry.at(Str{"keep"}).at(Str{"amount"}).value() == 13); }
            auto price = entry.at(price_key.value());
            if (!price.valid()) { out.set(Int{-1}); }
            else if (price.size() == 0) { out.set(Int{-2}); }
            else { out.set(price.at(Str{"amount"}).value()); }
        }
    };

    template <stdlib::ToTableMode Mode, bool Segmented> struct RecordPriceDictionaries
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> clock, Scalar<"priced", Bool> priced,
                                     Scalar<"sibling", Bool> sibling, Scalar<"price_key", Str> price_key)
        {
            auto book = wire<UpdatePriceDictionary>(w, clock, priced, sibling, price_key);
            wire<stdlib::record>(w, book, Str{"ticks"}, arg<"recordable_id">(Str{"book"}),
                                 arg<"mode">(Mode), arg<"flush_rows">(Int{Segmented ? 1 : 0}), arg<"track_validity">(true));
            return wire<ObservePriceDictionary>(w, clock, book, sibling, price_key);
        }
    };

    struct ReplayPriceDictionaries
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> clock, Scalar<"sibling", Bool> sibling, Scalar<"price_key", Str> price_key)
        {
            return wire<ObservePriceDictionary>(w, clock, ReplayGraph<PriceBook>::compose(w), sibling, price_key);
        }
    };

    // Observe each price transition directly through the stored child, even
    // when a sibling wakes the parent or a repeated clear leaves it unchanged.
    struct PriceEvents
    {
        static void eval(In<"book", PriceBook> book, DateTime now, Out<TS<Int>> out)
        {
            auto price = book.at(Str{"x"}).at(Str{"price"});
            if (price.base().data_view().tracking().cleared_at(now)) { out.set(Int{-1}); }
            else if (price.modified()) { out.set(price.at(Str{"amount"}).value()); }
        }
    };

    enum class ValidityOption { Default, Off, On };

    template <ValidityOption Option> struct RecordPriceEvents
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> clock)
        {
            auto book = wire<UpdatePriceDictionary>(w, clock, true, true, Str{"price"});
            if constexpr (Option == ValidityOption::Default) {
                wire<stdlib::record>(w, book, Str{"ticks"}, arg<"recordable_id">(Str{"book"}));
            } else {
                wire<stdlib::record>(w, book, Str{"ticks"}, arg<"recordable_id">(Str{"book"}),
                                     arg<"track_validity">(Option == ValidityOption::On));
            }
            return wire<PriceEvents>(w, book);
        }
    };

    struct ReplayPriceEvents
    {
        static Port<TS<Int>> compose(Wiring &w)
        {
            return wire<PriceEvents>(w, ReplayGraph<PriceBook>::compose(w));
        }
    };

    struct RecordingDirectory
    {
        std::filesystem::path path = std::filesystem::temp_directory_path() /
            ("hgraph_prefix_" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
        ~RecordingDirectory() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
    };

    template <stdlib::ToTableMode Mode, bool Segmented> void check_closed_price_recordings()
    {
        struct Scenario { bool priced; bool sibling; Str price_key; };
        std::vector<Scenario> cases{{true, true, "price"}, {false, true, "price"},
                                    {false, false, "price"}};
        if constexpr (Mode == stdlib::ToTableMode::Tick && !Segmented) {
            cases.push_back({false, false, Str(400'000, 'p')});
        }
        for (const auto &[priced, sibling, price_key] : cases) {
            CAPTURE(static_cast<Int>(Mode), Segmented, priced, sibling, price_key.size());
            RecordingDirectory dir;
            const FrameStoreConfig store{.location = LocalLocation{dir.path.string()},
                                         .format = parquet_available() ? Format::Parquet : Format::ArrowIpc};
            const auto clock = values<Int>(0, 1, 2, 3);
            const auto expected = values<Int>(priced ? 7 : -2, -1, -1, sibling ? 11 : -2);
            {
                GlobalContext context;
                use_frame_backend(context);
                persistence::set_frame_store(context.state().view(), make_frame_store(store));
                using Writer = RecordPriceDictionaries<Mode, Segmented>;
                CHECK_OUTPUT(eval_node<Writer>(clock, arg<"priced">(priced), arg<"sibling">(sibling),
                                                arg<"price_key">(price_key)), expected);
                const auto raw = test_detail::store_read("book.ticks");
                CHECK(persistence::is_segmented_recording(raw) == Segmented);
                if (!Segmented && !sibling) { CHECK(frame_rows(raw) == 3); }
            }
            {
                GlobalContext reopened;
                use_frame_backend(reopened);
                persistence::set_frame_store(reopened.state().view(), make_frame_store(store));
                CHECK_OUTPUT(eval_node<ReplayPriceDictionaries>(clock, arg<"sibling">(sibling), arg<"price_key">(price_key)), expected);
            }
        }
    }
}

TEST_CASE("partitioned record/replay: reopened files retain an empty or withdrawn dictionary prefix")
{
    using enum stdlib::ToTableMode;
    check_closed_price_recordings<Tick, false>();
    check_closed_price_recordings<Tick, true>();
    check_closed_price_recordings<Sample, false>();
    check_closed_price_recordings<Sample, true>();
    check_closed_price_recordings<Snap, false>();
    check_closed_price_recordings<Snap, true>();
}

TEST_CASE("partitioned record/replay: reopened files preserve the times of individual price transitions")
{
    const auto commands = values<Int>(0, 1, 1, 4, 2, 3, 1, 1, 2, 3);
    const auto expected = values<Int>(7, -1, none, none, none, 11, -1, none, none, 11);
    RecordingDirectory dir;
    const FrameStoreConfig store{.location = LocalLocation{dir.path.string()},
                                 .format = parquet_available() ? Format::Parquet : Format::ArrowIpc};
    {
        GlobalContext context;
        use_frame_backend(context);
        persistence::set_frame_store(context.state().view(), make_frame_store(store));
        CHECK_OUTPUT(eval_node<RecordPriceEvents<ValidityOption::On>>(commands), expected);
    }
    {
        GlobalContext reopened;
        use_frame_backend(reopened);
        persistence::set_frame_store(reopened.state().view(), make_frame_store(store));
        CHECK_OUTPUT(eval_node<ReplayPriceEvents>(), expected);
    }
}

TEST_CASE("partitioned record/replay: reopened files omit intermediate validity by default or explicit opt-out")
{
    const auto check = []<ValidityOption Option>() {
        RecordingDirectory dir;
        const FrameStoreConfig store{.location = LocalLocation{dir.path.string()},
                                     .format = parquet_available() ? Format::Parquet : Format::ArrowIpc};
        {
            GlobalContext context;
            use_frame_backend(context);
            persistence::set_frame_store(context.state().view(), make_frame_store(store));
            CHECK_OUTPUT(eval_node<RecordPriceEvents<Option>>(values<Int>(0, 1, 2, 3)),
                         values<Int>(7, -1, none, 11));
            const auto raw = test_detail::store_read("book.ticks");
            CHECK(frame_rows(raw) == 3);
            CHECK(raw.table->schema()->GetFieldIndex("__key_2_valid__") == -1);
        }
        GlobalContext reopened;
        use_frame_backend(reopened);
        persistence::set_frame_store(reopened.state().view(), make_frame_store(store));
        CHECK_OUTPUT(eval_node<ReplayPriceEvents>(), values<Int>(7, none, none, 11));
    };
    check.template operator()<ValidityOption::Default>();
    check.template operator()<ValidityOption::Off>();
}
