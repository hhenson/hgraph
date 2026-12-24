#include <hgraph/lib/std/operators/data_frame.h>
#include <hgraph/lib/std/operators/table_rows.h>
#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/std/value_util.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/value/table_codec.h>

#include <arrow/api.h>
#include <arrow/compute/api.h>
#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

#include <cstdint>
#include <memory>
#include <stdexcept>
#include <vector>

// Integration tier: an ``ungroup`` that is left with no rows, through the
// operators that read its frame.

namespace
{
    using namespace hgraph;
    using namespace hgraph::testing;

    using Row    = Bundle<"tests.frame_pipelines::Row", Field<"a", Int>, Field<"b", Int>>;
    using Joined = Bundle<"tests.frame_pipelines::Joined", Field<"a", Int>, Field<"b", Int>, Field<"b_right", Int>>;
    using Frames = TS<FrameOf<Row>>;
    using Groups = TSD<Str, Frames>;

    void require_arrow(const arrow::Status &status)
    {
        if (!status.ok()) { throw std::runtime_error(status.ToString()); }
    }

    [[nodiscard]] Frame frame(const std::vector<std::int64_t> &a, const std::vector<std::int64_t> &b)
    {
        const auto column = [](const std::vector<std::int64_t> &values) {
            arrow::Int64Builder           builder;
            std::shared_ptr<arrow::Array> array;
            require_arrow(builder.AppendValues(values));
            require_arrow(builder.Finish(&array));
            return array;
        };
        return Frame{arrow::Table::Make(
            arrow::schema({arrow::field("a", arrow::int64()), arrow::field("b", arrow::int64())}),
            {column(a), column(b)})};
    }

    /** ``source`` with int32 values in ``a``, which is still an ``int`` column. */
    [[nodiscard]] Frame narrow(const Frame &source)
    {
        auto cast = arrow::compute::Cast(arrow::Datum{source.table->column(0)}, arrow::int32());
        require_arrow(cast.status());
        auto table = source.table->SetColumn(0, arrow::field("a", arrow::int32()), cast->chunked_array());
        require_arrow(table.status());
        return Frame{*table};
    }

    [[nodiscard]] Port<Frames> ungrouped(Wiring &w, Port<Groups> ts)
    {
        return wire<stdlib::data_frame::ungroup>(w, ts).as<Frames>();
    }

    struct TableRoundTripGraph
    {
        static constexpr auto name = "ungroup_table_round_trip_graph";

        static Port<Frames> compose(Wiring &w, Port<Groups> ts)
        {
            auto rows = wire<stdlib::to_table>(w, ungrouped(w, ts));
            return wire<stdlib::from_table, Frames>(w, rows).as<Frames>();
        }
    };

    struct ConcatGraph
    {
        static constexpr auto name = "ungroup_concat_graph";

        static Port<Frames> compose(Wiring &w, Port<Groups> ts, Port<Frames> other)
        {
            return wire<stdlib::concat>(w, ungrouped(w, ts), other).as<Frames>();
        }
    };

    struct JoinGraph
    {
        static constexpr auto name = "ungroup_join_graph";

        static Port<TS<FrameOf<Joined>>> compose(Wiring &w, Port<Groups> ts, Port<Frames> other)
        {
            return wire<stdlib::data_frame::join, TS<FrameOf<Joined>>>(w, other, ungrouped(w, ts), Str{"a"},
                                                                      Str{"left"}, Str{"_right"});
        }
    };

    /** ``record`` of a persistence wheel built before 0.9.38. */
    struct OldRecordSink
    {
        static constexpr auto     name = "old_record_sink";
        static inline std::size_t rows{0};

        static void eval(In<"ts", TsVar<"S">> ts, DateTime now)
        {
            using namespace stdlib::table_ts_detail;
            const TableRowSink sink{.context = nullptr,
                                    .cell    = [](void *, std::size_t, const ValueView &) {},
                                    .end_row = [](void *) { ++rows; }};
            emit_rows_to(ts_table_layout(ts.base().schema(), "date", "as_of"), ts.base(), kToTableModeTick, now, now,
                         true, sink, /*reject_empty_frames=*/true);
        }
    };

    struct OldRecordGraph
    {
        static constexpr auto name = "ungroup_old_record_graph";

        static Port<Frames> compose(Wiring &w, Port<Groups> ts)
        {
            auto out = ungrouped(w, ts);
            wire<OldRecordSink>(w, out);
            return out;
        }
    };
}  // namespace

TEST_CASE("frame pipelines: an ungroup left with no rows feeds the operators after it (hgraph#2523, hgraph#2534)")
{
    stdlib::register_standard_operators();
    const Frame full  = narrow(frame({1, 2}, {10, 20}));
    const Frame empty{full.table->Slice(0, 0)};
    const Value first = dict_delta<Str, Frames>({{Str{"p"}, full}});
    // Not a generated ``Value``: Catch keeps those past the registry reset.
    const bool  last_key_removed = GENERATE(true, false);
    const Value last = last_key_removed ? dict_delta<Str, Frames>({}, {Str{"p"}})
                                        : dict_delta<Str, Frames>({{Str{"p"}, empty}, {Str{"q"}, empty}});
    const auto  groups = values<Value>(first, last);
    const auto  other  = values<Frame>(full, none);

    const auto table = eval_node<TableRoundTripGraph>(groups);
    REQUIRE(table.size() == 2);
    REQUIRE(table[1].has_value());
    CHECK(table[0]->table->Equals(*frame({1, 2}, {10, 20}).table));
    CHECK(table[1]->table->Equals(*frame({}, {}).table));

    const auto joined_rows = eval_node<ConcatGraph>(groups, other);
    REQUIRE(joined_rows.size() == 2);
    REQUIRE(joined_rows[1].has_value());
    CHECK(frame_rows(*joined_rows[0]) == 4);
    CHECK(joined_rows[1]->table->Equals(*full.table));

    const auto joined = eval_node<JoinGraph>(groups, other);
    REQUIRE(joined.size() == 2);
    REQUIRE(joined[1].has_value());
    CHECK(frame_rows(*joined[1]) == 2);
    CHECK(joined[1]->table->GetColumnByName("b_right")->null_count() == 2);

    OldRecordSink::rows = 0;
    (void)eval_node<OldRecordGraph>(groups);
    CHECK(OldRecordSink::rows == 2);
}
