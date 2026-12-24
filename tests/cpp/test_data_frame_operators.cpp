#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/std/operators/impl/data_frame_impl.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/static_schema.h>
#include <hgraph/types/table_config.h>
#include <hgraph/types/value/value_builder.h>

#include <arrow/api.h>
#include <arrow/compute/api.h>

#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <array>
#include <chrono>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace
{
    using namespace hgraph;
    using namespace hgraph::testing;

    using Row = Bundle<"tests.data_frame::Row", Field<"a", Int>, Field<"b", Int>>;
    using StringViewRow = Bundle<"tests.data_frame::StringViewRow",
                                 Field<"name", Str>, Field<"rank", Int>>;
    using KeyedStringViewRow = Bundle<"tests.data_frame::KeyedStringViewRow",
                                      Field<"name", Str>, Field<"rank", Int>, Field<"key", Str>>;
    using TaggedRow = Bundle<"tests.data_frame::TaggedRow", Field<"a", Int>,
                             Field<"tags", HomogeneousTuple<Str>>>;
    using FixedRows = Tuple<Row, Row>;
    using MixedFixedRows = Tuple<Row, Int>;
    using FrameMetaDetails = Bundle<"tests.data_frame::FrameMetaDetails",
                                    Field<"desk", Str>>;
    using FrameMeta = Bundle<"tests.data_frame::FrameMeta",
                             Field<"revision", Int>, Field<"as_of", DateTime>,
                             Field<"source", Str>, Field<"details", FrameMetaDetails>>;
    using JoinedRow = Bundle<"tests.data_frame::JoinedRow", Field<"a", Int>,
                             Field<"b", Int>, Field<"b_right", Int>>;
    using PredicateTSB = UnNamedTSB<Field<"a", TS<Int>>, Field<"b", TS<Int>>>;
    using InstantRow = Bundle<"tests.data_frame::InstantRow",
                              Field<"timestamp", DateTime>, Field<"value", Int>>;
    using InstantPredicateTSB = UnNamedTSB<Field<"timestamp", TS<DateTime>>>;
    using CivilRow = Bundle<"tests.data_frame::CivilRow",
                            Field<"timestamp", CivilDateTime>, Field<"value", Int>>;
    using CivilPredicateTSB = UnNamedTSB<Field<"timestamp", TS<CivilDateTime>>>;
    using BColumnTSB = UnNamedTSB<Field<"b", TS<Int>>>;
    using CColumnTSB = UnNamedTSB<Field<"c", TS<Int>>>;
    using BCColumnsTSB = UnNamedTSB<Field<"b", TS<Int>>, Field<"c", TS<Int>>>;
    using WideRow = Bundle<"tests.data_frame::WideRow", Field<"a", Int>,
                           Field<"b", Int>, Field<"c", Int>>;
    using CSeriesColumnTSB = UnNamedTSB<Field<"c", TS<SeriesOf<Int>>>>;
    using FrameSeriesColumnsTSB =
        UnNamedTSB<Field<"a", TS<SeriesOf<Int>>>, Field<"b", TS<SeriesOf<Int>>>>;
    using RecombinedRow = Bundle<"tests.data_frame::RecombinedRow",
                                 Field<"a", Int>, Field<"b", Int>>;
    using FrameBundleTSB = UnNamedTSB<Field<"frame", TS<FrameOf<Row>>>>;
    using ProjectedRow = Bundle<"tests.data_frame::ProjectedRow", Field<"a", Int>,
                                Field<"c", Int>>;
    using KeyedRow = Bundle<"tests.data_frame::KeyedRow", Field<"a", Int>,
                            Field<"b", Int>, Field<"key", Str>>;
    using ScalarRefFrameRow =
        UnNamedBundle<Field<"date", DateTime>, Field<"key", Str>, Field<"value", Float>>;
    using RefBundle = UnNamedTSB<Field<"a", TS<Int>>, Field<"b", TS<Str>>>;
    using SqlRow = UnNamedTSB<Field<"name", TS<Str>>, Field<"age", TS<Int>>>;
    using BundleRefFrameRow =
        UnNamedBundle<Field<"date", DateTime>, Field<"key", Str>, Field<"a", Int>,
                      Field<"b", Str>>;

    void require_arrow(const arrow::Status &status)
    {
        if (!status.ok()) { throw std::runtime_error(status.ToString()); }
    }

    [[nodiscard]] Frame frame(std::vector<std::int64_t> a, std::vector<std::int64_t> b)
    {
        arrow::Int64Builder a_builder;
        arrow::Int64Builder b_builder;
        require_arrow(a_builder.AppendValues(a));
        require_arrow(b_builder.AppendValues(b));
        std::shared_ptr<arrow::Array> a_array;
        std::shared_ptr<arrow::Array> b_array;
        require_arrow(a_builder.Finish(&a_array));
        require_arrow(b_builder.Finish(&b_array));
        return Frame{arrow::Table::Make(
            arrow::schema({arrow::field("a", arrow::int64()), arrow::field("b", arrow::int64())}),
            {std::move(a_array), std::move(b_array)})};
    }

    [[nodiscard]] Frame string_view_frame(std::vector<std::string> names,
                                          std::vector<std::int64_t> ranks)
    {
        arrow::StringViewBuilder name_builder;
        arrow::Int64Builder rank_builder;
        for (const auto &name : names) { require_arrow(name_builder.Append(name)); }
        require_arrow(rank_builder.AppendValues(ranks));
        std::shared_ptr<arrow::Array> name_array;
        std::shared_ptr<arrow::Array> rank_array;
        require_arrow(name_builder.Finish(&name_array));
        require_arrow(rank_builder.Finish(&rank_array));
        return Frame{arrow::Table::Make(
            arrow::schema({arrow::field("name", arrow::utf8_view()),
                           arrow::field("rank", arrow::int64())}),
            {std::move(name_array), std::move(rank_array)})};
    }

    /** Rows (1, 10), (1, null), (2, 20), (null, 30), (2, 40), as one chunk or as five with an empty one. */
    [[nodiscard]] Frame nullable_rows(bool chunked)
    {
        const std::vector<std::vector<std::array<std::optional<std::int64_t>, 2>>> chunks{
            {{{1, 10}}}, {{{1, std::nullopt}}}, {}, {{{2, 20}}, {{std::nullopt, 30}}}, {{{2, 40}}}};
        std::array<arrow::ArrayVector, 2> columns;
        for (std::size_t column = 0; column < columns.size(); ++column)
        {
            arrow::Int64Builder builder;
            const auto finish = [&] {
                std::shared_ptr<arrow::Array> array;
                require_arrow(builder.Finish(&array));
                columns[column].push_back(std::move(array));
            };
            for (const auto &chunk : chunks)
            {
                for (const auto &row : chunk) { require_arrow(builder.AppendOrNull(row[column])); }
                if (chunked) { finish(); }
            }
            if (!chunked) { finish(); }
        }
        return Frame{arrow::Table::Make(
            arrow::schema({arrow::field("a", arrow::int64()), arrow::field("b", arrow::int64())}),
            {std::make_shared<arrow::ChunkedArray>(std::move(columns[0])),
             std::make_shared<arrow::ChunkedArray>(std::move(columns[1]))})};
    }

    [[nodiscard]] bool equals(const Frame &lhs, const Frame &rhs)
    {
        return lhs.has_value() == rhs.has_value() &&
               (!lhs.has_value() || lhs.table->Equals(*rhs.table));
    }

    [[nodiscard]] Frame joined_frame(std::vector<std::int64_t> a,
                                     std::vector<std::optional<std::int64_t>> b,
                                     std::vector<std::optional<std::int64_t>> b_right)
    {
        arrow::Int64Builder a_builder;
        arrow::Int64Builder b_builder;
        arrow::Int64Builder right_builder;
        const auto append = [](arrow::Int64Builder &builder, const auto &column) {
            for (const auto value : column)
            {
                require_arrow(value.has_value() ? builder.Append(*value) : builder.AppendNull());
            }
        };
        require_arrow(a_builder.AppendValues(a));
        append(b_builder, b);
        append(right_builder, b_right);
        std::shared_ptr<arrow::Array> a_array;
        std::shared_ptr<arrow::Array> b_array;
        std::shared_ptr<arrow::Array> right_array;
        require_arrow(a_builder.Finish(&a_array));
        require_arrow(b_builder.Finish(&b_array));
        require_arrow(right_builder.Finish(&right_array));
        return Frame{arrow::Table::Make(
            arrow::schema({arrow::field("a", arrow::int64()),
                           arrow::field("b", arrow::int64()),
                           arrow::field("b_right", arrow::int64())}),
            {std::move(a_array), std::move(b_array), std::move(right_array)})};
    }

    [[nodiscard]] Value row_value(std::optional<Int> a, std::optional<Int> b)
    {
        BundleBuilder builder{
            ValuePlanFactory::instance().type_for(scalar_descriptor<Row>::value_meta())};
        if (a.has_value()) { builder.set(0, Value{*a}); }
        if (b.has_value()) { builder.set(1, Value{*b}); }
        return builder.build();
    }

    [[nodiscard]] Value fixed_rows(Int first_a, Int first_b, Int second_a, Int second_b)
    {
        const auto binding = ValuePlanFactory::instance().type_for(
            scalar_descriptor<FixedRows>::value_meta());
        Value value{binding};
        auto  tuple = value.as_tuple().begin_mutation();
        const std::array<Value, 2> rows{
            row_value(first_a, first_b), row_value(second_a, second_b)};
        for (std::size_t index = 0; index < rows.size(); ++index)
        {
            auto destination = tuple.at(index);
            destination.binding().ops_ref().copy_assign_from(
                destination.binding(), destination.mutable_data(),
                rows[index].binding(), rows[index].view().data());
        }
        return value;
    }

    [[nodiscard]] Value metadata_value(Int revision)
    {
        BundleBuilder details{
            ValuePlanFactory::instance().type_for(
                scalar_descriptor<FrameMetaDetails>::value_meta())};
        details.set(0, Value{Str{"systematic"}});
        BundleBuilder builder{
            ValuePlanFactory::instance().type_for(scalar_descriptor<FrameMeta>::value_meta())};
        builder.set(0, Value{revision});
        builder.set(1, Value{DateTime{std::chrono::microseconds{123456}}});
        builder.set(2, Value{Str{"fixture"}});
        builder.set(3, details.build());
        return builder.build();
    }

    [[nodiscard]] Frame metadata_frame(std::vector<std::int64_t> a,
                                       std::vector<std::int64_t> b, Int revision)
    {
        Frame result = frame(std::move(a), std::move(b));
        result.table = result.table->ReplaceSchemaMetadata(
            arrow::key_value_metadata({"external.owner"}, {"research"}));
        return with_frame_metadata(std::move(result), metadata_value(revision));
    }

    [[nodiscard]] Frame keyed_frame(std::vector<std::int64_t> a,
                                    std::vector<std::int64_t> b,
                                    std::vector<std::string> keys)
    {
        arrow::Int64Builder a_builder;
        arrow::Int64Builder b_builder;
        arrow::StringBuilder key_builder;
        require_arrow(a_builder.AppendValues(a));
        require_arrow(b_builder.AppendValues(b));
        require_arrow(key_builder.AppendValues(keys));
        std::shared_ptr<arrow::Array> a_array;
        std::shared_ptr<arrow::Array> b_array;
        std::shared_ptr<arrow::Array> key_array;
        require_arrow(a_builder.Finish(&a_array));
        require_arrow(b_builder.Finish(&b_array));
        require_arrow(key_builder.Finish(&key_array));
        return Frame{arrow::Table::Make(
            arrow::schema({arrow::field("a", arrow::int64()),
                           arrow::field("b", arrow::int64()),
                           arrow::field("key", arrow::utf8())}),
            {std::move(a_array), std::move(b_array), std::move(key_array)})};
    }

    [[nodiscard]] Series int_series(std::vector<std::int64_t> values)
    {
        arrow::Int64Builder builder;
        require_arrow(builder.AppendValues(values));
        std::shared_ptr<arrow::Array> array;
        require_arrow(builder.Finish(&array));
        return Series{std::move(array)};
    }

    [[nodiscard]] std::shared_ptr<arrow::Array> string_array(const std::vector<std::string> &values)
    {
        arrow::StringBuilder builder;
        require_arrow(builder.AppendValues(values));
        std::shared_ptr<arrow::Array> array;
        require_arrow(builder.Finish(&array));
        return array;
    }

    [[nodiscard]] Frame temporal_frame(
        const std::shared_ptr<arrow::DataType> &type,
        std::vector<std::int64_t> timestamps, std::vector<std::int64_t> values,
        std::shared_ptr<arrow::KeyValueMetadata> metadata = nullptr)
    {
        arrow::TimestampBuilder timestamp_builder{type, arrow::default_memory_pool()};
        arrow::Int64Builder value_builder;
        require_arrow(timestamp_builder.AppendValues(timestamps));
        require_arrow(value_builder.AppendValues(values));
        std::shared_ptr<arrow::Array> timestamp_array;
        std::shared_ptr<arrow::Array> value_array;
        require_arrow(timestamp_builder.Finish(&timestamp_array));
        require_arrow(value_builder.Finish(&value_array));
        return Frame{arrow::Table::Make(
            arrow::schema({arrow::field("timestamp", type),
                           arrow::field("value", arrow::int64())},
                          std::move(metadata)),
            {std::move(timestamp_array), std::move(value_array)})};
    }

    [[nodiscard]] Frame array_frame(DateTime when)
    {
        arrow::TimestampBuilder date_builder{
            arrow::timestamp(arrow::TimeUnit::MICRO), arrow::default_memory_pool()};
        auto value_builder = std::make_unique<arrow::Int64Builder>();
        auto *values       = value_builder.get();
        arrow::ListBuilder list_builder{arrow::default_memory_pool(),
                                        std::move(value_builder)};
        require_arrow(date_builder.Append(when.time_since_epoch().count()));
        require_arrow(list_builder.Append());
        require_arrow(values->AppendValues({Int{10}, Int{20}}));

        std::shared_ptr<arrow::Array> date_array;
        std::shared_ptr<arrow::Array> list_array;
        require_arrow(date_builder.Finish(&date_array));
        require_arrow(list_builder.Finish(&list_array));
        return Frame{arrow::Table::Make(
            arrow::schema({
                arrow::field("date", arrow::timestamp(arrow::TimeUnit::MICRO)),
                arrow::field("value", arrow::list(arrow::int64()))}),
            {std::move(date_array), std::move(list_array)})};
    }

    [[nodiscard]] Frame sql_integer_frame()
    {
        arrow::TimestampBuilder date_builder{
            arrow::timestamp(arrow::TimeUnit::MICRO),
            arrow::default_memory_pool()};
        arrow::StringBuilder name_builder;
        arrow::Int32Builder age_builder;
        require_arrow(date_builder.Append(MIN_ST.time_since_epoch().count()));
        require_arrow(name_builder.Append("Alice"));
        require_arrow(age_builder.Append(25));
        std::shared_ptr<arrow::Array> date_array;
        std::shared_ptr<arrow::Array> name_array;
        std::shared_ptr<arrow::Array> age_array;
        require_arrow(date_builder.Finish(&date_array));
        require_arrow(name_builder.Finish(&name_array));
        require_arrow(age_builder.Finish(&age_array));
        return Frame{arrow::Table::Make(
            arrow::schema({
                arrow::field("date", arrow::timestamp(arrow::TimeUnit::MICRO)),
                arrow::field("name", arrow::utf8()),
                arrow::field("age", arrow::int32())}),
            {std::move(date_array), std::move(name_array),
             std::move(age_array)})};
    }

    [[nodiscard]] Frame matrix_frame(DateTime when)
    {
        arrow::TimestampBuilder date_builder{
            arrow::timestamp(arrow::TimeUnit::MICRO), arrow::default_memory_pool()};
        auto item_builder = std::make_unique<arrow::Int64Builder>();
        auto *items       = item_builder.get();
        auto row_builder  = std::make_unique<arrow::ListBuilder>(
            arrow::default_memory_pool(), std::move(item_builder));
        auto *rows = row_builder.get();
        arrow::ListBuilder matrix_builder{arrow::default_memory_pool(),
                                          std::move(row_builder)};

        require_arrow(date_builder.Append(when.time_since_epoch().count()));
        require_arrow(matrix_builder.Append());
        require_arrow(rows->Append());
        require_arrow(items->AppendValues({Int{1}, Int{2}}));
        require_arrow(rows->Append());
        require_arrow(items->AppendValues({Int{3}, Int{4}}));

        std::shared_ptr<arrow::Array> date_array;
        std::shared_ptr<arrow::Array> matrix_array;
        require_arrow(date_builder.Finish(&date_array));
        require_arrow(matrix_builder.Finish(&matrix_array));
        return Frame{arrow::Table::Make(
            arrow::schema({
                arrow::field("date", arrow::timestamp(arrow::TimeUnit::MICRO)),
                arrow::field("value", arrow::list(arrow::list(arrow::int64())))}),
            {std::move(date_array), std::move(matrix_array)})};
    }

    [[nodiscard]] Frame scalar_batch(std::vector<DateTime> times,
                                     std::vector<Int> values)
    {
        arrow::TimestampBuilder date_builder{
            arrow::timestamp(arrow::TimeUnit::MICRO), arrow::default_memory_pool()};
        arrow::Int64Builder value_builder;
        for (const DateTime when : times)
        {
            require_arrow(date_builder.Append(when.time_since_epoch().count()));
        }
        require_arrow(value_builder.AppendValues(values));
        std::shared_ptr<arrow::Array> date_array;
        std::shared_ptr<arrow::Array> value_array;
        require_arrow(date_builder.Finish(&date_array));
        require_arrow(value_builder.Finish(&value_array));
        return Frame{arrow::Table::Make(
            arrow::schema({
                arrow::field("date", arrow::timestamp(arrow::TimeUnit::MICRO)),
                arrow::field("value", arrow::int64())}),
            {std::move(date_array), std::move(value_array)})};
    }

    struct FromDataFrameBatchesGraph
    {
        static constexpr auto name = "from_data_frame_batches_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Frame>> frames)
        {
            return wire<stdlib::from_data_frame_batches, TS<Int>>(
                w, frames, Str{"date"}, Str{"key"}, Str{"value"}, TimeDelta{});
        }
    };

    /** One row at MIN_ST: "date", then the Int columns given, in order. */
    [[nodiscard]] Frame int_columns_frame(const std::vector<std::pair<std::string, Int>> &columns)
    {
        const Frame                                 dates = scalar_batch({MIN_ST}, {0});
        arrow::FieldVector                          fields{dates.table->schema()->field(0)};
        std::vector<std::shared_ptr<arrow::Array>> arrays{dates.table->column(0)->chunk(0)};
        for (const auto &[name, value] : columns)
        {
            fields.push_back(arrow::field(name, arrow::int64()));
            arrays.push_back(int_series({value}).array);
        }
        return Frame{arrow::Table::Make(arrow::schema(std::move(fields)), arrays)};
    }

    struct KeyedFromDataFrameBatchesGraph
    {
        static constexpr auto name = "keyed_from_data_frame_batches_graph";

        static Port<TSD<Int, TS<Int>>> compose(Wiring &w, Port<TS<Frame>> frames, Scalar<"key_col", Str> key_col,
                                               Scalar<"value_col", Str> value_col)
        {
            return wire<stdlib::from_data_frame_batches, TSD<Int, TS<Int>>>(
                w, frames, Str{"date"}, key_col.value(), value_col.value(), TimeDelta{});
        }
    };

    struct SortFrameGraph
    {
        static constexpr auto name = "sort_frame_graph";

        static Port<TS<FrameOf<Row>>> compose(Wiring &w, Port<TS<FrameOf<Row>>> ts,
                                              Scalar<"by", Str> by,
                                              Scalar<"descending", Bool> descending)
        {
            return wire<stdlib::sorted_>(w, ts, by, descending).as<TS<FrameOf<Row>>>();
        }
    };

    struct SortStringViewFrameGraph
    {
        static constexpr auto name = "sort_string_view_frame_graph";

        static Port<TS<FrameOf<StringViewRow>>> compose(
            Wiring &w, Port<TS<FrameOf<StringViewRow>>> ts,
            Scalar<"by", Str> by)
        {
            return wire<stdlib::sorted_>(w, ts, by, Bool{false})
                .as<TS<FrameOf<StringViewRow>>>();
        }
    };

    struct ConvertCompoundFrameGraph
    {
        static constexpr auto name = "convert_compound_frame_graph";

        static Port<TS<FrameOf<Row>>> compose(Wiring &w, Port<TS<Row>> ts)
        {
            return wire<stdlib::convert, TS<FrameOf<Row>>>(w, ts);
        }
    };

    struct ConvertFixedTupleFrameGraph
    {
        static constexpr auto name = "convert_fixed_tuple_frame_graph";

        static Port<TS<FrameOf<Row>>> compose(Wiring &w, Port<TS<FixedRows>> ts)
        {
            return wire<stdlib::convert, TS<FrameOf<Row>>>(w, ts);
        }
    };

    struct ConvertMixedFixedTupleFrameGraph
    {
        static constexpr auto name = "convert_mixed_fixed_tuple_frame_graph";

        static Port<TS<FrameOf<Row>>> compose(Wiring &w, Port<TS<MixedFixedRows>> ts)
        {
            return wire<stdlib::convert, TS<FrameOf<Row>>>(w, ts);
        }
    };

    struct SortMetadataFrameGraph
    {
        static constexpr auto name = "sort_metadata_frame_graph";
        static Port<TS<FrameOf<Row, FrameMeta>>> compose(
            Wiring &w, Port<TS<FrameOf<Row, FrameMeta>>> ts,
            Scalar<"by", Str> by, Scalar<"descending", Bool> descending)
        {
            return wire<stdlib::sorted_>(w, ts, by, descending)
                .as<TS<FrameOf<Row, FrameMeta>>>();
        }
    };

    struct ConcatFrameGraph
    {
        static constexpr auto name = "concat_frame_graph";

        static Port<TS<FrameOf<Row>>> compose(Wiring &w, Port<TS<FrameOf<Row>>> lhs,
                                              Port<TS<FrameOf<Row>>> rhs)
        {
            return wire<stdlib::concat>(w, lhs, rhs).as<TS<FrameOf<Row>>>();
        }
    };

    struct ConcatNamedFrameGraph
    {
        static constexpr auto name = "concat_named_frame_graph";

        static Port<TS<FrameOf<StringViewRow>>> compose(
            Wiring &w, Port<TS<FrameOf<StringViewRow>>> lhs, Port<TS<FrameOf<StringViewRow>>> rhs)
        {
            return wire<stdlib::concat>(w, lhs, rhs).as<TS<FrameOf<StringViewRow>>>();
        }
    };

    struct UngroupNamedFrameGraph
    {
        static constexpr auto name = "ungroup_named_frame_graph";

        static Port<TS<FrameOf<StringViewRow>>> compose(
            Wiring &w, Port<TSD<Str, TS<FrameOf<StringViewRow>>>> ts)
        {
            return wire<stdlib::data_frame::ungroup>(w, ts).as<TS<FrameOf<StringViewRow>>>();
        }
    };

    struct UngroupNamedKeyedFrameGraph
    {
        static constexpr auto name = "ungroup_named_keyed_frame_graph";

        static Port<TS<FrameOf<KeyedStringViewRow>>> compose(
            Wiring &w, Port<TSD<Str, TS<FrameOf<StringViewRow>>>> ts)
        {
            return wire<stdlib::data_frame::ungroup_with_keys, TS<FrameOf<KeyedStringViewRow>>>(w, ts, Str{"key"});
        }
    };

    struct GroupFrameGraph
    {
        static constexpr auto name = "group_frame_graph";

        static Port<TSD<Int, TS<FrameOf<Row>>>> compose(Wiring &w,
                                                        Port<TS<FrameOf<Row>>> ts,
                                                        Scalar<"by", Str> by)
        {
            return wire<stdlib::group_by>(w, ts, by).as<TSD<Int, TS<FrameOf<Row>>>>();
        }
    };

    struct FrameRowsGraph
    {
        static constexpr auto name = "frame_rows_graph";

        using Rows = TS<HomogeneousTuple<Tuple<DateTime, DateTime, Int, Int>>>;

        static Port<Rows> compose(Wiring &w, Port<TS<FrameOf<Row>>> ts)
        {
            return wire<stdlib::to_table>(w, ts).as<Rows>();
        }
    };

    struct JoinFrameGraph
    {
        static constexpr auto name = "join_frame_graph";

        static Port<TS<FrameOf<JoinedRow>>> compose(
            Wiring &w, Port<TS<FrameOf<Row>>> lhs, Port<TS<FrameOf<Row>>> rhs,
            Scalar<"on", Str> on, Scalar<"how", Str> how, Scalar<"suffix", Str> suffix)
        {
            auto joined = wire<stdlib::data_frame::join, TS<FrameOf<JoinedRow>>>(
                w, lhs, rhs, on, how, suffix);
            return wire<stdlib::sorted_>(w, joined, Str{"a"}, Bool{false})
                .as<TS<FrameOf<JoinedRow>>>();
        }
    };

    struct FilterFrameGraph
    {
        static constexpr auto name = "filter_frame_graph";

        static Port<TS<FrameOf<Row>>> compose(
            Wiring &w, Port<TS<FrameOf<Row>>> ts, Port<TS<Int>> a,
            Port<TS<Int>> b)
        {
            auto predicate = stdlib::to_tsb<PredicateTSB>(w, a, b);
            return wire<stdlib::data_frame::filter_frame>(
                w, ts, predicate).as<TS<FrameOf<Row>>>();
        }
    };

    struct FilterCsGraph
    {
        static constexpr auto name = "filter_cs_graph";

        static Port<TS<FrameOf<Row>>> compose(
            Wiring &w, Port<TS<FrameOf<Row>>> ts, Port<TS<Row>> predicate)
        {
            return wire<stdlib::data_frame::filter_cs>(
                w, ts, predicate).as<TS<FrameOf<Row>>>();
        }
    };

    struct FilterInstantFrameGraph
    {
        static constexpr auto name = "filter_instant_frame_graph";

        static Port<TS<FrameOf<InstantRow>>> compose(
            Wiring &w, Port<TS<FrameOf<InstantRow>>> ts,
            Port<TS<DateTime>> timestamp)
        {
            auto predicate = stdlib::to_tsb<InstantPredicateTSB>(w, timestamp);
            return wire<stdlib::data_frame::filter_frame>(w, ts, predicate)
                .as<TS<FrameOf<InstantRow>>>();
        }
    };

    struct FilterCivilFrameGraph
    {
        static constexpr auto name = "filter_civil_frame_graph";

        static Port<TS<FrameOf<CivilRow>>> compose(
            Wiring &w, Port<TS<FrameOf<CivilRow>>> ts,
            Port<TS<CivilDateTime>> timestamp)
        {
            auto predicate = stdlib::to_tsb<CivilPredicateTSB>(w, timestamp);
            return wire<stdlib::data_frame::filter_frame>(w, ts, predicate)
                .as<TS<FrameOf<CivilRow>>>();
        }
    };

    struct FilterInstantWithCivilPredicateGraph
    {
        static constexpr auto name = "filter_instant_with_civil_predicate_graph";

        static Port<TS<FrameOf<InstantRow>>> compose(
            Wiring &w, Port<TS<FrameOf<InstantRow>>> ts,
            Port<TS<CivilDateTime>> timestamp)
        {
            auto predicate = stdlib::to_tsb<CivilPredicateTSB>(w, timestamp);
            return wire<stdlib::data_frame::filter_frame>(w, ts, predicate)
                .as<TS<FrameOf<InstantRow>>>();
        }
    };

    struct ReplaceColumnGraph
    {
        static constexpr auto name = "replace_column_graph";

        static Port<TS<FrameOf<Row>>> compose(
            Wiring &w, Port<TS<FrameOf<Row>>> ts, Port<TS<Int>> b)
        {
            auto columns = stdlib::to_tsb<BColumnTSB>(w, b);
            return wire<stdlib::data_frame::with_columns, TS<FrameOf<Row>>>(
                w, ts, columns);
        }
    };

    struct ProjectColumnGraph
    {
        static constexpr auto name = "project_column_graph";

        static Port<TS<FrameOf<ProjectedRow>>> compose(
            Wiring &w, Port<TS<FrameOf<Row>>> ts, Port<TS<Int>> c)
        {
            auto columns = stdlib::to_tsb<CColumnTSB>(w, c);
            return wire<stdlib::data_frame::with_columns,
                        TS<FrameOf<ProjectedRow>>>(w, ts, columns);
        }
    };

    struct AddColumnsGraph
    {
        static constexpr auto name = "add_columns_graph";

        static Port<TS<FrameOf<WideRow>>> compose(
            Wiring &w, Port<TS<FrameOf<Row>>> ts, Port<TS<Int>> b, Port<TS<Int>> c)
        {
            auto columns = stdlib::to_tsb<BCColumnsTSB>(w, b, c);
            return wire<stdlib::data_frame::with_columns, TS<FrameOf<WideRow>>>(w, ts, columns);
        }
    };

    struct AddMetadataColumnsGraph
    {
        static constexpr auto name = "add_metadata_columns_graph";

        static Port<TS<FrameOf<WideRow, FrameMeta>>> compose(
            Wiring &w, Port<TS<FrameOf<Row, FrameMeta>>> ts, Port<TS<Int>> b, Port<TS<Int>> c)
        {
            auto columns = stdlib::to_tsb<BCColumnsTSB>(w, b, c);
            return wire<stdlib::data_frame::with_columns, TS<FrameOf<WideRow, FrameMeta>>>(w, ts, columns);
        }
    };

    struct UngroupFrameGraph
    {
        static constexpr auto name = "ungroup_frame_graph";

        static Port<TS<FrameOf<Row>>> compose(
            Wiring &w, Port<TSD<Str, TS<FrameOf<Row>>>> ts)
        {
            return wire<stdlib::data_frame::ungroup>(w, ts)
                .as<TS<FrameOf<Row>>>();
        }
    };

    struct UngroupTaggedFrameGraph
    {
        static constexpr auto name = "ungroup_tagged_frame_graph";

        static Port<TS<FrameOf<TaggedRow>>> compose(Wiring &w, Port<TSD<Str, TS<FrameOf<TaggedRow>>>> ts)
        {
            return wire<stdlib::data_frame::ungroup>(w, ts).as<TS<FrameOf<TaggedRow>>>();
        }
    };

    /** One row under key ``p``; zero removes the key. */
    struct RowItem
    {
        static constexpr auto name = "row_item";

        static void eval(In<"a", TS<Int>> a, Out<TSD<Str, TS<Row>>> out)
        {
            if (a.value() == 0) { (void)out.erase(Str{"p"}); }
            else { out.apply(Str{"p"}, row_value(a.value(), a.value() * 10).view()); }
        }
    };

    struct UngroupItemsGraph
    {
        static constexpr auto name = "ungroup_items_graph";

        static Port<TS<FrameOf<Row>>> compose(Wiring &w, Port<TS<Int>> a)
        {
            return wire<stdlib::data_frame::ungroup>(w, wire<RowItem>(w, a)).as<TS<FrameOf<Row>>>();
        }
    };

    struct ProjectSeriesColumnGraph
    {
        static constexpr auto name = "project_series_column_graph";

        static Port<TS<FrameOf<ProjectedRow>>> compose(
            Wiring &w, Port<TS<FrameOf<Row>>> ts,
            Port<TS<SeriesOf<Int>>> c)
        {
            auto columns = stdlib::to_tsb<CSeriesColumnTSB>(w, c);
            return wire<stdlib::data_frame::with_columns,
                        TS<FrameOf<ProjectedRow>>>(w, ts, columns);
        }
    };

    struct FrameAttributeGraph
    {
        static constexpr auto name = "frame_attribute_graph";

        static Port<TS<SeriesOf<Int>>> compose(Wiring &w, Port<TS<FrameOf<Row>>> ts)
        {
            return wire<stdlib::getattr_>(w, ts, Str{"a"}).as<TS<SeriesOf<Int>>>();
        }
    };

    struct FrameColumnGraph
    {
        static constexpr auto name = "frame_column_graph";

        static Port<TS<SeriesOf<Int>>> compose(Wiring &w, Port<TS<FrameOf<Row>>> ts)
        {
            return wire<stdlib::getitem_>(w, ts, Str{"b"}).as<TS<SeriesOf<Int>>>();
        }
    };

    struct FrameRowGraph
    {
        static constexpr auto name = "frame_row_graph";

        static Port<TS<Row>> compose(Wiring &w, Port<TS<FrameOf<Row>>> ts,
                                     Scalar<"index", Int> index)
        {
            return wire<stdlib::getitem_>(w, ts, index.value()).as<TS<Row>>();
        }
    };

    struct FrameRowDynamicGraph
    {
        static constexpr auto name = "frame_row_dynamic_graph";

        static Port<TS<Row>> compose(Wiring &w, Port<TS<FrameOf<Row>>> ts,
                                     Port<TS<Int>> index)
        {
            return wire<stdlib::getitem_>(w, ts, index).as<TS<Row>>();
        }
    };

    struct CombineProjectedFrameColumnsGraph
    {
        static constexpr auto name = "combine_projected_frame_columns_graph";

        static Port<TS<FrameOf<RecombinedRow>>> compose(
            Wiring &w, Port<TS<FrameOf<Row>>> ts)
        {
            auto a = wire<stdlib::getattr_>(w, ts, Str{"a"}).as<TS<SeriesOf<Int>>>();
            auto b = wire<stdlib::getattr_>(w, ts, Str{"b"}).as<TS<SeriesOf<Int>>>();
            auto columns = stdlib::to_tsb<FrameSeriesColumnsTSB>(w, a, b);
            return wire<stdlib::combine, TS<FrameOf<RecombinedRow>>>(w, columns);
        }
    };

    struct CombineSeriesColumnsGraph
    {
        static constexpr auto name = "combine_series_columns_graph";

        static Port<TS<FrameOf<RecombinedRow>>> compose(Wiring &w, Port<TS<SeriesOf<Int>>> a,
                                                        Port<TS<SeriesOf<Int>>> b)
        {
            auto columns = stdlib::to_tsb<FrameSeriesColumnsTSB>(w, a, b);
            return wire<stdlib::combine, TS<FrameOf<RecombinedRow>>>(w, columns);
        }
    };

    using OneColumnKey = Tuple<Str>;

    [[nodiscard]] Value one_column_key(std::string_view text)
    {
        BundleBuilder key{ValuePlanFactory::instance().type_for(scalar_descriptor<OneColumnKey>::value_meta())};
        key.set(0, Value{Str{text}});
        return key.build();
    }

    /** One frame under the key ``(p,)``. */
    struct OneColumnKeyFrames
    {
        static constexpr auto name = "one_column_key_frames";

        static void eval(In<"ts", TS<FrameOf<Row>>> ts, Out<TSD<OneColumnKey, TS<FrameOf<Row>>>> out)
        {
            const Value key     = one_column_key("p");
            auto        changes = out.begin_mutation(out.evaluation_time());
            auto        element = changes.at(key.view());
            apply_current_value(TSOutputView{out.base().output(), element, out.evaluation_time()}, ts.base().value());
        }
    };

    struct UngroupOneColumnKeyGraph
    {
        static constexpr auto name = "ungroup_one_column_key_graph";

        static Port<TS<FrameOf<KeyedRow>>> compose(Wiring &w, Port<TS<FrameOf<Row>>> ts)
        {
            return wire<stdlib::data_frame::ungroup_with_keys, TS<FrameOf<KeyedRow>>>(
                w, wire<OneColumnKeyFrames>(w, ts), Str{"key"});
        }
    };

    struct MissingFrameColumnGraph
    {
        static constexpr auto name = "missing_frame_column_graph";

        static Port<TS<SeriesOf<Int>>> compose(Wiring &w, Port<TS<FrameOf<Row>>> ts)
        {
            return wire<stdlib::getattr_>(w, ts, Str{"missing"}).as<TS<SeriesOf<Int>>>();
        }
    };

    struct UngroupKeyedFrameGraph
    {
        static constexpr auto name = "ungroup_keyed_frame_graph";

        static Port<TS<FrameOf<KeyedRow>>> compose(
            Wiring &w, Port<TSD<Str, TS<FrameOf<Row>>>> ts)
        {
            return wire<stdlib::data_frame::ungroup_with_keys,
                        TS<FrameOf<KeyedRow>>>(w, ts, Str{"key"});
        }
    };

    struct UngroupProjectedFrameGraph
    {
        static constexpr auto name = "ungroup_projected_frame_graph";

        static Port<TS<FrameOf<KeyedRow>>> compose(
            Wiring &w, Port<TSD<Str, FrameBundleTSB>> ts)
        {
            auto projected = wire<stdlib::getattr_>(w, ts, Str{"frame"})
                                 .as<TSD<Str, REF<TS<FrameOf<Row>>>>>();
            return wire<stdlib::data_frame::ungroup_with_keys,
                        TS<FrameOf<KeyedRow>>>(w, projected, Str{"key"});
        }
    };

    struct SelectScalarRefDict
    {
        static constexpr auto name = "select_scalar_ref_dict";

        static void eval(In<"pick_rhs", TS<Bool>> pick_rhs,
                         In<"lhs", REF<TS<Float>>> lhs,
                         In<"rhs", REF<TS<Float>>> rhs,
                         Out<TSD<Str, REF<TS<Float>>>> out)
        {
            out.set(Str{"selected"}, pick_rhs.value() ? rhs.value() : lhs.value());
        }
    };

    struct ScalarRefToFrameGraph
    {
        static constexpr auto name = "scalar_ref_to_frame_graph";

        static Port<TS<FrameOf<ScalarRefFrameRow>>> compose(
            Wiring &w, Port<TS<Bool>> pick_rhs, Port<TS<Float>> lhs, Port<TS<Float>> rhs)
        {
            auto refs = wire<SelectScalarRefDict>(w, pick_rhs, lhs, rhs);
            return wire<stdlib::to_data_frame, TS<FrameOf<ScalarRefFrameRow>>>(
                w, refs, Str{"date"}, Str{"key"}, Str{"value"});
        }
    };

    struct SelectBundleRefDict
    {
        static constexpr auto name = "select_bundle_ref_dict";

        static void eval(In<"pick_rhs", TS<Bool>> pick_rhs,
                         In<"lhs", REF<RefBundle>> lhs,
                         In<"rhs", REF<RefBundle>> rhs,
                         Out<TSD<Str, REF<RefBundle>>> out)
        {
            out.set(Str{"selected"}, pick_rhs.value() ? rhs.value() : lhs.value());
        }
    };

    struct BundleRefToFrameGraph
    {
        static constexpr auto name = "bundle_ref_to_frame_graph";

        static Port<TS<FrameOf<BundleRefFrameRow>>> compose(
            Wiring &w, Port<TS<Bool>> pick_rhs, Port<TS<Int>> lhs_a, Port<TS<Str>> lhs_b,
            Port<TS<Int>> rhs_a, Port<TS<Str>> rhs_b)
        {
            auto lhs  = stdlib::to_tsb<RefBundle>(w, lhs_a, lhs_b);
            auto rhs  = stdlib::to_tsb<RefBundle>(w, rhs_a, rhs_b);
            auto refs = wire<SelectBundleRefDict>(w, pick_rhs, lhs, rhs);
            return wire<stdlib::to_data_frame, TS<FrameOf<BundleRefFrameRow>>>(
                w, refs, Str{"date"}, Str{"key"}, Str{"value"});
        }
    };
}

TEST_CASE("data frame operators: to_data_frame dereferences scalar TSD values across repoints")
{
    stdlib::register_standard_operators();
    const auto result = eval_node<ScalarRefToFrameGraph>(
        values<Bool>(false, true, false),
        values<Float>(1.5, none, none),
        values<Float>(2.5, none, none));

    REQUIRE(result.size() == 3);
    const std::array<Float, 3> expected{1.5, 2.5, 1.5};
    for (std::size_t index = 0; index < result.size(); ++index)
    {
        REQUIRE(result[index].has_value());
        CHECK(frame_rows(*result[index]) == 1);
        CHECK(frame_cell(*result[index], "key", scalar_descriptor<Str>::value_meta(), 0)
                  .view()
                  .checked_as<Str>() == "selected");
        CHECK(frame_cell(*result[index], "value", scalar_descriptor<Float>::value_meta(), 0)
                  .view()
                  .checked_as<Float>() == expected[index]);
    }
}

TEST_CASE("data frame operators: to_data_frame dereferences TSB-valued TSD references")
{
    stdlib::register_standard_operators();
    const auto result = eval_node<BundleRefToFrameGraph>(
        values<Bool>(false, true),
        values<Int>(1, none), values<Str>("one", none),
        values<Int>(2, none), values<Str>("two", none));

    REQUIRE(result.size() == 2);
    for (std::size_t index = 0; index < result.size(); ++index)
    {
        REQUIRE(result[index].has_value());
        CHECK(frame_rows(*result[index]) == 1);
        CHECK(frame_cell(*result[index], "key", scalar_descriptor<Str>::value_meta(), 0)
                  .view()
                  .checked_as<Str>() == "selected");
    }
    CHECK(frame_cell(*result[0], "a", scalar_descriptor<Int>::value_meta(), 0)
              .view()
              .checked_as<Int>() == 1);
    CHECK(frame_cell(*result[0], "b", scalar_descriptor<Str>::value_meta(), 0)
              .view()
              .checked_as<Str>() == "one");
    CHECK(frame_cell(*result[1], "a", scalar_descriptor<Int>::value_meta(), 0)
              .view()
              .checked_as<Int>() == 2);
    CHECK(frame_cell(*result[1], "b", scalar_descriptor<Str>::value_meta(), 0)
              .view()
              .checked_as<Str>() == "two");
}

TEST_CASE("data frame operators: sorted_ orders rows through the native wiring path")
{
    stdlib::register_standard_operators();
    const auto input    = frame({2, 1, 3}, {20, 10, 30});
    const auto expected = frame({3, 2, 1}, {30, 20, 10});
    const auto result   = eval_node<SortFrameGraph>(values<Frame>(input), Str{"a"}, Bool{true});

    REQUIRE(result.size() == 1);
    REQUIRE(result[0].has_value());
    CHECK(equals(*result[0], expected));
}

TEST_CASE("data frame operators: sorted_ preserves and orders Arrow string-view columns")
{
    stdlib::register_standard_operators();
    const auto input = string_view_frame({"b", "a", "c"}, {2, 1, 0});

    const auto by_rank = eval_node<SortStringViewFrameGraph>(
        values<Frame>(input), Str{"rank"});
    REQUIRE(by_rank.size() == 1);
    REQUIRE(by_rank[0].has_value());
    CHECK(equals(*by_rank[0], string_view_frame({"c", "a", "b"}, {0, 1, 2})));
    CHECK((*by_rank[0]).table->schema()->field(0)->type()->id() ==
          arrow::Type::STRING_VIEW);

    const auto by_name = eval_node<SortStringViewFrameGraph>(
        values<Frame>(input), Str{"name"});
    REQUIRE(by_name.size() == 1);
    REQUIRE(by_name[0].has_value());
    CHECK(equals(*by_name[0], string_view_frame({"a", "b", "c"}, {1, 2, 0})));
    CHECK((*by_name[0]).table->schema()->field(0)->type()->id() ==
          arrow::Type::STRING_VIEW);
}

TEST_CASE("data frame operators: convert compound scalars to rows")
{
    stdlib::register_standard_operators();
    const auto single = eval_node<ConvertCompoundFrameGraph>(
        values<Value>(row_value(1, 10)));

    REQUIRE(single.size() == 1);
    REQUIRE(single[0].has_value());
    CHECK(equals(*single[0], frame({1}, {10})));

    const auto result = eval_node<ConvertFixedTupleFrameGraph>(
        values<Value>(fixed_rows(1, 10, 2, 20)));

    REQUIRE(result.size() == 1);
    REQUIRE(result[0].has_value());
    CHECK(equals(*result[0], frame({1, 2}, {10, 20})));

    CHECK_THROWS_AS(
        (void)eval_node<ConvertMixedFixedTupleFrameGraph>(values<Value>()),
        OperatorRequirementsError);
}

TEST_CASE("data frame operators: Arrow schema metadata survives row-preserving operations")
{
    stdlib::register_standard_operators();
    const Frame input = metadata_frame({2, 1}, {20, 10}, 7);
    const auto &arrow_metadata = input.table->schema()->metadata();
    REQUIRE(arrow_metadata != nullptr);
    CHECK(*arrow_metadata->Get(frame_metadata_schema_key) ==
          std::string{scalar_descriptor<FrameMeta>::value_meta()->name()});
    CHECK(*arrow_metadata->Get(frame_metadata_version_key) == "1");
    CHECK(*arrow_metadata->Get("hgraph.metadata.field.revision") == "7");
    CHECK(*arrow_metadata->Get("hgraph.metadata.field.as_of") ==
          "1970-01-01T00:00:00.123456Z");
    CHECK(*arrow_metadata->Get("hgraph.metadata.field.source") == "fixture");
    CHECK(*arrow_metadata->Get("hgraph.metadata.field.details") ==
          R"({"desk": "systematic"})");
    CHECK(frame_metadata(input, scalar_descriptor<FrameMeta>::value_meta()) ==
          metadata_value(7));
    CHECK(frame_metadata(input) == metadata_value(7));

    Frame markerless = input;
    auto markerless_metadata = markerless.table->schema()->metadata()->Copy();
    for (std::int64_t index = markerless_metadata->size(); index-- > 0;)
    {
        if (markerless_metadata->key(index) != frame_metadata_schema_key) { continue; }
        REQUIRE(markerless_metadata->Delete(index).ok());
    }
    markerless.table = markerless.table->ReplaceSchemaMetadata(
        std::move(markerless_metadata));
    CHECK(markerless.has_metadata());
    CHECK(frame_metadata(markerless, scalar_descriptor<FrameMeta>::value_meta()) ==
          metadata_value(7));
    CHECK_THROWS_AS(frame_metadata(markerless), std::invalid_argument);
    CHECK(frame_metadata_equal(markerless, input));

    Frame unknown_field = input;
    auto unknown_field_metadata =
        unknown_field.table->schema()->metadata()->Copy();
    unknown_field_metadata->Append("hgraph.metadata.field.unknown", "value");
    unknown_field.table = unknown_field.table->ReplaceSchemaMetadata(
        std::move(unknown_field_metadata));
    CHECK_THROWS_AS(
        frame_metadata(unknown_field, scalar_descriptor<FrameMeta>::value_meta()),
        std::invalid_argument);

    const auto result = eval_node<SortMetadataFrameGraph>(
        values<Frame>(input), Str{"a"}, Bool{false});
    REQUIRE(result.size() == 1);
    REQUIRE(result[0]);
    REQUIRE(result[0]->has_metadata());
    CHECK(frame_metadata_equal(*result[0], input));
    CHECK(result[0]->table->Equals(*frame({1, 2}, {10, 20}).table));

    const auto *row_meta = scalar_descriptor<Row>::value_meta();
    const Frame same_revision = metadata_frame({3}, {30}, 7);
    const Frame combined = stdlib::data_frame_detail::concat_frames(input, same_revision, row_meta);
    CHECK(frame_metadata_equal(combined, input));
    CHECK(frame_rows(combined) == 3);
    const Frame markerless_combined =
        stdlib::data_frame_detail::concat_frames(markerless, same_revision, row_meta);
    CHECK(frame_metadata_equal(markerless_combined, input));
    CHECK(frame_rows(markerless_combined) == 3);

    const Frame other_revision = metadata_frame({3}, {30}, 8);
    CHECK_THROWS_AS(stdlib::data_frame_detail::concat_frames(input, other_revision, row_meta),
                    std::invalid_argument);
    const Frame stripped = without_frame_metadata(input);
    CHECK_FALSE(stripped.has_metadata());
    REQUIRE(stripped.table->schema()->metadata() != nullptr);
    CHECK(*stripped.table->schema()->metadata()->Get("external.owner") == "research");
}

TEST_CASE("data frame operators: concat appends rows through the native wiring path")
{
    stdlib::register_standard_operators();
    const auto lhs      = frame({1, 2}, {10, 20});
    const auto rhs      = frame({3}, {30});
    const auto expected = frame({1, 2, 3}, {10, 20, 30});
    const auto result   = eval_node<ConcatFrameGraph>(values<Frame>(lhs), values<Frame>(rhs));

    REQUIRE(result.size() == 1);
    REQUIRE(result[0].has_value());
    CHECK(equals(*result[0], expected));
}

TEST_CASE("data frame operators: concat and ungroup join frames of one row schema (hgraph#2363)")
{
    stdlib::register_standard_operators();
    const auto cast_frame = [](const Frame &source, int column, const std::shared_ptr<arrow::DataType> &type) {
        auto cast = arrow::compute::Cast(arrow::Datum{source.table->column(column)}, type);
        require_arrow(cast.status());
        auto table = source.table->SetColumn(
            column, arrow::field(source.table->field(column)->name(), type), cast->chunked_array());
        require_arrow(table.status());
        return Frame{*table};
    };
    const Frame first  = string_view_frame({"x", "y"}, {1, 2});
    const Frame utf8   = cast_frame(first, 0, arrow::utf8());
    const Frame narrow = cast_frame(utf8, 1, arrow::int32());
    const Frame large  = cast_frame(utf8, 0, arrow::large_utf8());
    const auto  swapped = utf8.table->SelectColumns({1, 0});
    require_arrow(swapped.status());
    const auto extra = utf8.table->AddColumn(0, arrow::field("extra", arrow::int64()), utf8.table->column(1));
    require_arrow(extra.status());
    const auto required = utf8.table->SetColumn(
        1, arrow::field("rank", arrow::int64(), /*nullable=*/false), utf8.table->column(1));
    require_arrow(required.status());

    const auto doubled = arrow::ConcatenateTables({utf8.table, utf8.table});
    require_arrow(doubled.status());
    const auto keyed_expected = (*doubled)->AddColumn(
        2, arrow::field("key", arrow::utf8()),
        std::make_shared<arrow::ChunkedArray>(string_array({"one", "one", "two", "two"})));
    require_arrow(keyed_expected.status());

    for (const Frame &second : {utf8, first, large, narrow, Frame{*swapped}, Frame{*extra}, Frame{*required}})
    {
        CAPTURE(second.table->schema()->ToString());
        const auto joined = eval_node<ConcatNamedFrameGraph>(values<Frame>(utf8), values<Frame>(second));
        REQUIRE(joined.size() == 1);
        REQUIRE(joined[0].has_value());
        CHECK(joined[0]->table->Equals(**doubled));

        const auto input = values<Value>(dict_delta<Str, TS<FrameOf<StringViewRow>>>(
            {{Str{"one"}, utf8}, {Str{"two"}, second}}));
        const auto plain = eval_node<UngroupNamedFrameGraph>(input);
        REQUIRE(plain.size() == 1);
        REQUIRE(plain[0].has_value());
        CHECK(plain[0]->table->Equals(**doubled));
        const auto keyed = eval_node<UngroupNamedKeyedFrameGraph>(input);
        REQUIRE(keyed.size() == 1);
        REQUIRE(keyed[0].has_value());
        CHECK(keyed[0]->table->Equals(**keyed_expected));
    }

    // Frames that agree keep their types and their buffers.
    const auto *row  = scalar_descriptor<StringViewRow>::value_meta();
    const auto  kept = stdlib::data_frame_detail::concat_frames(large, large, row);
    CHECK(kept.table->column(0)->chunk(1) == large.table->column(0)->chunk(0));
    // Only the column that differs is cast.
    const auto mixed = stdlib::data_frame_detail::concat_frames(utf8, large, row);
    CHECK(mixed.table->column(0)->chunk(0) == utf8.table->column(0)->chunk(0));
    CHECK(mixed.table->column(1)->chunk(1) == large.table->column(1)->chunk(0));

    // A value that does not fit, and a type the codec does not read, are errors.
    arrow::UInt64Builder builder;
    require_arrow(builder.Append(std::numeric_limits<std::uint64_t>::max()));
    std::shared_ptr<arrow::Array> too_big;
    require_arrow(builder.Finish(&too_big));
    const auto one_row = utf8.table->Slice(0, 1);
    const auto overflow = one_row->SetColumn(1, arrow::field("rank", arrow::uint64()),
                                             std::make_shared<arrow::ChunkedArray>(too_big));
    require_arrow(overflow.status());
    CHECK_THROWS(stdlib::data_frame_detail::concat_frames(utf8, Frame{*overflow}, row));
    CHECK_THROWS_AS(stdlib::data_frame_detail::concat_frames(utf8, cast_frame(utf8, 1, arrow::utf8()), row),
                    std::invalid_argument);
}

TEST_CASE("data frame operators: group_by publishes groups and removed keys natively")
{
    stdlib::register_standard_operators();
    const auto first  = frame({1, 1, 2}, {10, 11, 20});
    const auto second = frame({1}, {12});
    const auto result = eval_node<GroupFrameGraph>(values<Frame>(first, second), Str{"a"});

    REQUIRE(result.size() == 2);
    REQUIRE(result[0].has_value());
    const auto first_delta = result[0]->as_bundle();
    const auto first_modified = first_delta["modified"].as_map();
    CHECK(first_modified.size() == 2);
    const Value one{Int{1}};
    const Value two{Int{2}};
    CHECK(equals(first_modified[one.view()].checked_as<Frame>(), frame({1, 1}, {10, 11})));
    CHECK(equals(first_modified[two.view()].checked_as<Frame>(), frame({2}, {20})));

    REQUIRE(result[1].has_value());
    const auto second_delta = result[1]->as_bundle();
    CHECK(second_delta["removed"].as_set().contains(two.view()));
    const auto second_modified = second_delta["modified"].as_map();
    CHECK(second_modified.size() == 1);
    CHECK(equals(second_modified[one.view()].checked_as<Frame>(), frame({1}, {12})));
}

TEST_CASE("data frame operators: a frame of many chunks reads as the same frame in one chunk (hgraph#2311)")
{
    stdlib::register_standard_operators();
    GlobalContext context;
    table::set_config(context.state().view(), table::TableConfig{.as_of = MIN_ST});
    const Frame one  = nullable_rows(false);
    const Frame many = nullable_rows(true);
    REQUIRE(many.table->column(0)->num_chunks() == 5);
    REQUIRE(equals(one, many));

    // Reading a cell copies no column.
    const auto *pool   = arrow::default_memory_pool();
    const auto  before = pool->num_allocations();
    const auto &converter = table_converter(scalar_descriptor<Row>::value_meta());
    for (std::int64_t row = 0; row < frame_rows(one); ++row)
    {
        CAPTURE(row);
        CHECK(frame_cell(many, "b", scalar_descriptor<Int>::value_meta(), row) ==
              frame_cell(one, "b", scalar_descriptor<Int>::value_meta(), row));
        CHECK(frame_cell_at(many, 0, scalar_descriptor<Int>::value_meta(), row) ==
              frame_cell_at(one, 0, scalar_descriptor<Int>::value_meta(), row));
        CHECK(read_row(converter, many, row) == read_row(converter, one, row));
    }
    CHECK(pool->num_allocations() == before);
    CHECK_THROWS_AS(frame_cell(many, "b", scalar_descriptor<Int>::value_meta(), 5), std::out_of_range);
    CHECK_THROWS_AS(frame_cell(many, "b", scalar_descriptor<Int>::value_meta(), -1), std::out_of_range);

    // A loop joins the chunks once; one chunk is used as it is.
    CHECK(contiguous_frame(one).table == one.table);
    CHECK(contiguous_frame(many).table->column(0)->num_chunks() == 1);

    const auto grouped = eval_node<GroupFrameGraph>(values<Frame>(many), Str{"a"});
    REQUIRE(grouped.size() == 1);
    REQUIRE(grouped[0].has_value());
    const auto  delta  = grouped[0]->as_bundle();
    const auto  groups = delta["modified"].as_map();
    CHECK(groups.size() == 2);   // the row with a null key is in no group
    CHECK(equals(groups[Value{Int{1}}.view()].checked_as<Frame>(), Frame{one.table->Slice(0, 2)}));
    CHECK(equals(groups[Value{Int{2}}.view()].checked_as<Frame>(), frame({2, 2}, {20, 40})));
    CHECK(eval_node<FrameRowsGraph>(values<Frame>(many)) == eval_node<FrameRowsGraph>(values<Frame>(one)));
}

TEST_CASE("data frame operators: from_data_frame reads a frame of many chunks (hgraph#2311)")
{
    stdlib::register_standard_operators();
    auto joined = arrow::ConcatenateTables({scalar_batch({MIN_ST}, {1}).table, scalar_batch({}, {}).table,
                                            scalar_batch({MIN_ST + TimeDelta{1}, MIN_ST + TimeDelta{2}}, {2, 3}).table});
    require_arrow(joined.status());
    REQUIRE((*joined)->column(0)->num_chunks() > 1);
    const auto result = eval_node<stdlib::from_data_frame, TS<Int>>(
        Frame{*joined}, Str{"date"}, Str{"key"}, Str{"value"}, TimeDelta{});
    REQUIRE(result.size() == 3);
    for (std::size_t index = 0; index < result.size(); ++index)
    {
        REQUIRE(result[index].has_value());
        CHECK(result[index]->view().checked_as<Int>() == static_cast<Int>(index + 1));
    }
}

TEST_CASE("data frame operators: join resolves and executes through native C++ wiring")
{
    stdlib::register_standard_operators();
    const auto lhs = frame({1, 2}, {10, 20});
    const auto rhs = frame({2, 3}, {200, 300});
    const auto expected = joined_frame({1, 2}, {10, 20}, {std::nullopt, 200});
    const auto result = eval_node<JoinFrameGraph>(
        values<Frame>(lhs), values<Frame>(rhs), Str{"a"}, Str{"left"},
        Str{"_right"});

    REQUIRE(result.size() == 1);
    REQUIRE(result[0].has_value());
    CHECK(equals(*result[0], expected));
}

TEST_CASE("data frame operators: a right or full join keeps the key of a row found only on the right (hgraph#2361)")
{
    stdlib::register_standard_operators();
    // b is in both frames and is not a key.
    const auto lhs = frame({1, 3}, {10, 30});
    const auto rhs = frame({2, 3}, {200, 300});
    const auto run = [&](const char *how) {
        const auto result = eval_node<JoinFrameGraph>(values<Frame>(lhs), values<Frame>(rhs), Str{"a"}, Str{how},
                                                      Str{"_right"});
        REQUIRE(result.size() == 1);
        REQUIRE(result[0].has_value());
        return *result[0];
    };
    for (const char *how : {"right", "right outer"})
    {
        CAPTURE(how);
        CHECK(equals(run(how), joined_frame({2, 3}, {std::nullopt, 30}, {200, 300})));
    }
    for (const char *how : {"full", "outer", "full outer"})
    {
        CAPTURE(how);
        CHECK(equals(run(how), joined_frame({1, 2, 3}, {10, std::nullopt, 30}, {std::nullopt, 200, 300})));
    }
    CHECK(equals(run("inner"), joined_frame({3}, {30}, {300})));
    CHECK(equals(run("left"), joined_frame({1, 3}, {10, 30}, {std::nullopt, 300})));
}

TEST_CASE("data frame operators: structural and compound predicates filter natively")
{
    stdlib::register_standard_operators();
    const auto input = frame({1, 2, 2}, {10, 20, 30});

    const auto structural = eval_node<FilterFrameGraph>(
        values<Frame>(input), values<Int>(2), values<Int>(none));
    REQUIRE(structural.size() == 1);
    REQUIRE(structural[0].has_value());
    CHECK(equals(*structural[0], frame({2, 2}, {20, 30})));

    const auto compound = eval_node<FilterCsGraph>(
        values<Frame>(input), values<Value>(row_value(Int{2}, Int{20})));
    REQUIRE(compound.size() == 1);
    REQUIRE(compound[0].has_value());
    CHECK(equals(*compound[0], frame({2}, {20})));
}

TEST_CASE("data frame operators: temporal predicates preserve instant and civil semantics")
{
    stdlib::register_standard_operators();

    // The two UTC instants are the two occurrences of 01:30 during the
    // 2024-11-03 New York DST fold. Legacy frames present both as naive UTC
    // epoch values; filtering must keep them distinct.
    constexpr std::int64_t fold_early = 1730611800000000;
    constexpr std::int64_t fold_late = 1730615400000000;
    const auto naive_timestamp = arrow::timestamp(arrow::TimeUnit::MICRO);
    const auto instants = temporal_frame(
        naive_timestamp, {fold_early, fold_late}, {1, 2});
    const auto instant_results = eval_node<FilterInstantFrameGraph>(
        values<Frame>(instants, instants),
        values<DateTime>(DateTime{std::chrono::microseconds{fold_early}},
                         DateTime{std::chrono::microseconds{fold_late}}));
    REQUIRE(instant_results.size() == 2);
    REQUIRE(instant_results[0].has_value());
    REQUIRE(instant_results[1].has_value());
    CHECK(equals(*instant_results[0],
                 temporal_frame(naive_timestamp, {fold_early}, {1})));
    CHECK(equals(*instant_results[1],
                 temporal_frame(naive_timestamp, {fold_late}, {2})));

    constexpr std::int64_t civil_wall_time = 1730597400000000;
    const auto civil = temporal_frame(naive_timestamp, {civil_wall_time}, {3});
    const auto civil_results = eval_node<FilterCivilFrameGraph>(
        values<Frame>(civil),
        values<CivilDateTime>(
            CivilDateTime::from_epoch_microseconds(civil_wall_time)));
    REQUIRE(civil_results.size() == 1);
    REQUIRE(civil_results[0].has_value());
    CHECK(equals(*civil_results[0], civil));

    const auto named_zone = temporal_frame(
        arrow::timestamp(arrow::TimeUnit::MICRO, "America/New_York"),
        {fold_early}, {1});
    CHECK_THROWS(eval_node<FilterInstantFrameGraph>(
        values<Frame>(named_zone),
        values<DateTime>(DateTime{std::chrono::microseconds{fold_early}})));

    const auto invalid_v2 = temporal_frame(
        naive_timestamp, {fold_early}, {1},
        arrow::key_value_metadata({"hgraph.temporal.version"}, {"2"}));
    CHECK_THROWS(eval_node<FilterInstantFrameGraph>(
        values<Frame>(invalid_v2),
        values<DateTime>(DateTime{std::chrono::microseconds{fold_early}})));

    CHECK_THROWS(eval_node<FilterInstantWithCivilPredicateGraph>(
        values<Frame>(instants),
        values<CivilDateTime>(
            CivilDateTime::from_epoch_microseconds(fold_early))));
}

TEST_CASE("data frame operators: from_data_frame preserves shaped array bindings")
{
    stdlib::register_standard_operators();

    const auto array = eval_node<stdlib::from_data_frame, TS<ArrayOf<Int, 2>>>(
        array_frame(MIN_ST), Str{"date"}, Str{"key"}, Str{"value"}, TimeDelta{});
    REQUIRE(array.size() == 1);
    REQUIRE(array[0].has_value());
    CHECK(array[0]->binding() ==
          ValuePlanFactory::instance().type_for(
              scalar_descriptor<ArrayOf<Int, 2>>::value_meta()));
    CHECK(array[0]->as_list().size() == 2);
    CHECK(array[0]->as_list().at(0).checked_as<Int>() == Int{10});
    CHECK(array[0]->as_list().at(1).checked_as<Int>() == Int{20});

    const auto matrix = eval_node<stdlib::from_data_frame, TS<ArrayOf<Int, 2, 2>>>(
        matrix_frame(MIN_ST), Str{"date"}, Str{"key"}, Str{"value"}, TimeDelta{});
    REQUIRE(matrix.size() == 1);
    REQUIRE(matrix[0].has_value());
    CHECK(matrix[0]->binding() ==
          ValuePlanFactory::instance().type_for(
              scalar_descriptor<ArrayOf<Int, 2, 2>>::value_meta()));
    REQUIRE(matrix[0]->as_list().size() == 2);
    CHECK(matrix[0]->as_list().at(0).as_list().at(0).checked_as<Int>() == Int{1});
    CHECK(matrix[0]->as_list().at(1).as_list().at(1).checked_as<Int>() == Int{4});
}

TEST_CASE("data frame operators: a keyed from_data_frame reads the column value_col names (hgraph#2453)")
{
    stdlib::register_standard_operators();
    const auto check = [](const Frame &input, const char *value_col, Int expected, const char *key_col = "key") {
        CAPTURE(value_col, key_col);
        const auto output = values<Value>(dict_delta<Int, TS<Int>>({{Int{1}, expected}}));
        CHECK_OUTPUT((eval_node<stdlib::from_data_frame, TSD<Int, TS<Int>>>(
                         input, Str{"date"}, Str{key_col}, Str{value_col}, TimeDelta{})),
                     output);
        CHECK_OUTPUT(eval_node<KeyedFromDataFrameBatchesGraph>(values<Frame>(input), Str{key_col}, Str{value_col}),
                     output);
    };
    const Frame quotes = int_columns_frame({{"key", 1}, {"bid", 10}, {"ask", 20}});
    check(quotes, "ask", 20);
    check(quotes, "bid", 10);
    check(quotes, "value", 10);   // no such column: the first that is neither date nor key
    check(int_columns_frame({{"key", 1}, {"bid", 10}, {"value", 30}}), "value", 30);
    check(int_columns_frame({{"bid", 10}, {"key", 1}}), "value", 10);
    // the key column has the name: never the keys as values
    check(int_columns_frame({{"value", 1}, {"bid", 10}, {"ask", 20}}), "value", 10, "value");
}

TEST_CASE("data frame operators: a keyed from_data_frame with no value column is an error (hgraph#2501)")
{
    stdlib::register_standard_operators();
    using Catch::Matchers::ContainsSubstring;
    // Only the date and the key are left: the keys are not the values.
    for (const auto &[key_col, value_col] : {std::pair{"value", "value"}, std::pair{"key", "value"},
                                             std::pair{"key", "missing"}, std::pair{"key", "key"}})
    {
        CAPTURE(key_col, value_col);
        const Frame input = int_columns_frame({{key_col, 1}});
        CHECK_THROWS_WITH((eval_node<stdlib::from_data_frame, TSD<Int, TS<Int>>>(
                              input, Str{"date"}, Str{key_col}, Str{value_col}, TimeDelta{})),
                          ContainsSubstring("from_data_frame: the frame has no value column '" +
                                            std::string{value_col} + "'"));
        CHECK_THROWS_WITH(
            eval_node<KeyedFromDataFrameBatchesGraph>(values<Frame>(input), Str{key_col}, Str{value_col}),
            ContainsSubstring("has no value column"));
    }
}

TEST_CASE("data frame operators: SQL-width integers feed native bundle outputs")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(
        (eval_node<stdlib::from_data_frame, SqlRow>(
            sql_integer_frame(), Str{"date"}, Str{"key"}, Str{"value"},
            TimeDelta{})),
        values<Value>(tsb_delta<SqlRow>(Str{"Alice"}, Int{25})));
}

TEST_CASE("data frame operators: frame batches stream through one native source")
{
    stdlib::register_standard_operators();
    const auto first = scalar_batch({MIN_ST, MIN_ST + TimeDelta{1}}, {1, 2});
    const auto second = scalar_batch({MIN_ST + TimeDelta{2}}, {3});
    CHECK_OUTPUT(eval_node<FromDataFrameBatchesGraph>(
                     values<Frame>(first, none, second)),
                 values<Int>(1, 2, 3));
}

TEST_CASE("data frame operators: from_data_frame_batches reports a later batch it cannot load")
{
    stdlib::register_standard_operators();
    const auto first = scalar_batch({MIN_ST}, {1});

    SECTION("null date")
    {
        arrow::TimestampBuilder dates{
            arrow::timestamp(arrow::TimeUnit::MICRO), arrow::default_memory_pool()};
        require_arrow(dates.AppendNull());
        std::shared_ptr<arrow::Array> null_date;
        require_arrow(dates.Finish(&null_date));
        const auto good = scalar_batch({MIN_ST + TimeDelta{1}}, {2});
        const auto bad  = good.table->SetColumn(
            0, good.table->schema()->field(0),
            std::make_shared<arrow::ChunkedArray>(null_date));
        REQUIRE(bad.ok());
        CHECK_THROWS_WITH(
            eval_node<FromDataFrameBatchesGraph>(values<Frame>(first, Frame{*bad})),
            Catch::Matchers::ContainsSubstring("null value in the date column"));
    }

    SECTION("no date column")
    {
        const auto good = scalar_batch({MIN_ST + TimeDelta{1}}, {2});
        const auto bad  = good.table->RemoveColumn(0);
        REQUIRE(bad.ok());
        CHECK_THROWS_WITH(
            eval_node<FromDataFrameBatchesGraph>(values<Frame>(first, Frame{*bad})),
            Catch::Matchers::ContainsSubstring("date"));
    }
}

TEST_CASE("data frame operators: throttle forwards Arrow frame values unchanged")
{
    stdlib::register_standard_operators();
    const auto first  = frame({1}, {10});
    const auto second = frame({2}, {20});
    const auto third  = frame({3}, {30});

    CHECK_OUTPUT(eval_node<stdlib::throttle>(values<Frame>(first, second, third),
                                             MIN_TD * 2),
                 values<Frame>(first, none, third));
}

TEST_CASE("data frame operators: from_data_frame skips rows before evaluation start")
{
    stdlib::register_standard_operators();
    const auto input = scalar_batch(
        {MIN_ST - TimeDelta{1}, MIN_ST}, {0, 1});
    const auto result = eval_node<stdlib::from_data_frame, TS<Int>>(
        input, Str{"date"}, Str{"key"}, Str{"value"}, TimeDelta{});
    REQUIRE(result.size() == 1);
    REQUIRE(result[0].has_value());
    CHECK(result[0]->view().checked_as<Int>() == Int{1});
}

TEST_CASE("data frame operators: with_columns replaces and projects through C++ wiring")
{
    stdlib::register_standard_operators();
    const auto input = frame({1, 2}, {10, 20});

    const auto replaced = eval_node<ReplaceColumnGraph>(
        values<Frame>(input), values<Int>(99));
    REQUIRE(replaced.size() == 1);
    REQUIRE(replaced[0].has_value());
    CHECK(equals(*replaced[0], frame({1, 2}, {99, 99})));

    const auto projected = eval_node<ProjectColumnGraph>(
        values<Frame>(input), values<Int>(7));
    REQUIRE(projected.size() == 1);
    REQUIRE(projected[0].has_value());
    const auto projected_values = frame({1, 2}, {7, 7});
    const auto expected = projected_values.table->RenameColumns({"a", "c"});
    REQUIRE(expected.ok());
    CHECK(projected[0]->table->Equals(**expected));

    const auto series = eval_node<ProjectSeriesColumnGraph>(
        values<Frame>(input), values<Series>(int_series({7, 8})));
    REQUIRE(series.size() == 1);
    REQUIRE(series[0].has_value());
    const auto series_values = frame({1, 2}, {7, 8});
    const auto series_expected = series_values.table->RenameColumns({"a", "c"});
    REQUIRE(series_expected.ok());
    INFO("actual:\n" << series[0]->table->ToString()
                       << "\nexpected:\n" << (*series_expected)->ToString());
    CHECK(series[0]->table->Equals(**series_expected));
}

TEST_CASE("data frame operators: with_columns waits until every column is valid (hgraph#2348)")
{
    stdlib::register_standard_operators();
    const auto check = [](const auto &result, std::size_t ticks_at) {
        REQUIRE(result.size() == ticks_at + 1);
        for (std::size_t index = 0; index < ticks_at; ++index) { CHECK_FALSE(result[index].has_value()); }
        REQUIRE(result[ticks_at].has_value());
        const auto expected = joined_frame({1, 2}, {8, 8}, {9, 9}).table->RenameColumns({"a", "b", "c"});
        require_arrow(expected.status());
        CHECK(result[ticks_at]->table->Equals(**expected));
    };
    const Frame plain = frame({1, 2}, {10, 20});
    const Frame meta  = metadata_frame({1, 2}, {10, 20}, 7);

    // The frame first, then the frame between the two columns.
    check(eval_node<AddColumnsGraph>(values<Frame>(plain, none), values<Int>(8, none), values<Int>(none, 9)), 1);
    check(eval_node<AddColumnsGraph>(values<Frame>(none, plain, none), values<Int>(8, none, none),
                                     values<Int>(none, none, 9)), 2);
    check(eval_node<AddMetadataColumnsGraph>(values<Frame>(meta, none), values<Int>(8, none),
                                             values<Int>(none, 9)), 1);
    check(eval_node<AddMetadataColumnsGraph>(values<Frame>(none, meta, none), values<Int>(8, none, none),
                                             values<Int>(none, none, 9)), 2);
}

TEST_CASE("data frame operators: Frame column and row access use the declared row schema")
{
    stdlib::register_standard_operators();
    const auto input = frame({1, 2}, {10, 20});

    auto attribute = eval_node<FrameAttributeGraph>(values<Frame>(input));
    REQUIRE(attribute.size() == 1);
    REQUIRE(attribute[0].has_value());
    CHECK(attribute[0]->array->Equals(int_series({1, 2}).array));

    auto column = eval_node<FrameColumnGraph>(values<Frame>(input));
    REQUIRE(column.size() == 1);
    REQUIRE(column[0].has_value());
    CHECK(column[0]->array->Equals(int_series({10, 20}).array));

    CHECK_OUTPUT(eval_node<FrameRowGraph>(values<Frame>(input), Int{0}),
                 values<Value>(row_value(1, 10)));
    CHECK_OUTPUT(eval_node<FrameRowGraph>(values<Frame>(input), Int{-1}),
                 values<Value>(row_value(2, 20)));
    CHECK_OUTPUT(eval_node<FrameRowDynamicGraph>(values<Frame>(input), values<Int>(0, 1)),
                 values<Value>(row_value(1, 10), row_value(2, 20)));

    REQUIRE_THROWS(eval_node<FrameRowGraph>(values<Frame>(input), Int{2}));
    REQUIRE_THROWS(eval_node<MissingFrameColumnGraph>(values<Frame>(input)));
}

TEST_CASE("data frame operators: combine rebuilds a frame from projected Series columns")
{
    stdlib::register_standard_operators();
    const auto input = frame({1, 2}, {10, 20});

    const auto result = eval_node<CombineProjectedFrameColumnsGraph>(
        values<Frame>(input));

    REQUIRE(result.size() == 1);
    REQUIRE(result[0].has_value());
    CHECK(equals(*result[0], input));
}

TEST_CASE("data frame operators: combine has a row for each value of its longest column (hgraph#2365)")
{
    stdlib::register_standard_operators();
    const auto column = [](const Frame &result, const char *name) {
        std::vector<std::optional<Int>> cells;
        for (std::int64_t row = 0; row < frame_rows(result); ++row)
        {
            const Value cell = frame_cell(result, name, scalar_descriptor<Int>::value_meta(), row);
            cells.push_back(cell.has_value() ? std::optional<Int>{cell.view().checked_as<Int>()} : std::nullopt);
        }
        return cells;
    };
    using Cells = std::vector<std::optional<Int>>;
    const auto check = [&](const auto &a, const auto &b, const Cells &expected_a, const Cells &expected_b) {
        const auto result = eval_node<CombineSeriesColumnsGraph>(a, b);
        REQUIRE(result.size() == 1);
        REQUIRE(result[0].has_value());
        CHECK(column(*result[0], "a") == expected_a);
        CHECK(column(*result[0], "b") == expected_b);
    };
    const auto one   = values<Series>(int_series({1}));
    const auto three = values<Series>(int_series({10, 20, 30}));
    check(one, three, {1, std::nullopt, std::nullopt}, {10, 20, 30});
    check(three, one, {10, 20, 30}, {1, std::nullopt, std::nullopt});
    check(three, three, {10, 20, 30}, {10, 20, 30});
    // A column that has not ticked is null, whichever it is.
    check(values<Series>(none), three, {std::nullopt, std::nullopt, std::nullopt}, {10, 20, 30});
    check(three, values<Series>(none), {10, 20, 30}, {std::nullopt, std::nullopt, std::nullopt});
}

TEST_CASE("data frame operators: ungroup reads a tuple key of one column (hgraph#2365)")
{
    stdlib::register_standard_operators();
    const auto out = eval_node<UngroupOneColumnKeyGraph>(values<Frame>(frame({1, 2}, {10, 20})));
    REQUIRE(out.size() == 1);
    REQUIRE(out[0].has_value());
    CHECK(equals(*out[0], keyed_frame({1, 2}, {10, 20}, {"p", "p"})));
}

TEST_CASE("data frame operators: concat and join take a side with no rows of other Arrow types (hgraph#2534)")
{
    stdlib::register_standard_operators();
    using stdlib::data_frame_detail::concat_frames;
    using stdlib::data_frame_detail::join_frames;
    const auto *row     = scalar_descriptor<Row>::value_meta();
    const Frame nothing = frame_without_rows(row);
    const auto  retype  = [](const Frame &source, const std::shared_ptr<arrow::DataType> &type) {
        auto cast = arrow::compute::Cast(arrow::Datum{source.table->column(0)}, type);
        require_arrow(cast.status());
        auto table = source.table->SetColumn(0, arrow::field("a", type), cast->chunked_array());
        require_arrow(table.status());
        return Frame{*table};
    };

    // The metadata of the side with rows is the result's.
    const Frame revision = metadata_frame({1, 2}, {10, 20}, 7);
    for (const Frame &joined : {concat_frames(revision, nothing, row), concat_frames(nothing, revision, row)})
    {
        CHECK(equals(joined, revision));
        CHECK(frame_metadata_equal(joined, revision));
    }
    // Two frames that both state their metadata must still agree.
    const Frame other_revision{metadata_frame({3}, {30}, 8).table->Slice(0, 0)};
    CHECK_THROWS_AS(concat_frames(revision, other_revision, row), std::invalid_argument);
    CHECK_THROWS_AS(concat_frames(other_revision, revision, row), std::invalid_argument);
    CHECK(frame_rows(concat_frames(nothing, nothing, row)) == 0);

    // The codec does not read a large list, so the column must not be cast.
    arrow::Int64Builder a;
    require_arrow(a.Append(1));
    arrow::LargeListBuilder tags{arrow::default_memory_pool(), std::make_shared<arrow::StringBuilder>()};
    require_arrow(tags.Append());
    require_arrow(static_cast<arrow::StringBuilder *>(tags.value_builder())->Append("x"));
    std::shared_ptr<arrow::Array> a_column, tags_column;
    require_arrow(a.Finish(&a_column));
    require_arrow(tags.Finish(&tags_column));
    const Frame tagged{arrow::Table::Make(
        arrow::schema({arrow::field("a", arrow::int64()), arrow::field("tags", arrow::large_list(arrow::utf8()))}),
        {a_column, tags_column})};
    const auto *tagged_row = scalar_descriptor<TaggedRow>::value_meta();
    CHECK(equals(concat_frames(tagged, frame_without_rows(tagged_row), tagged_row), tagged));
    CHECK(equals(concat_frames(frame_without_rows(tagged_row), tagged, tagged_row), tagged));

    // int32 keys against the int64 keys of the side with no rows.
    const Frame narrow = retype(frame({1, 2}, {10, 20}), arrow::int32());
    const Value on{Str{"a"}};
    const auto  rows = [&](const Frame &lhs, const Frame &rhs, const char *how) {
        CAPTURE(how);
        const Frame joined = join_frames(lhs, rhs, on.view(), how, "_right");
        CHECK(joined.table->GetColumnByName("a")->type()->id() == arrow::Type::INT32);
        return frame_rows(joined);
    };
    for (const char *how : {"inner", "right", "semi", "right semi", "right anti"})
    {
        CHECK(rows(narrow, nothing, how) == 0);
    }
    for (const char *how : {"left", "full", "anti"}) { CHECK(rows(narrow, nothing, how) == 2); }
    for (const char *how : {"inner", "left", "semi", "anti", "right semi"})
    {
        CHECK(rows(nothing, narrow, how) == 0);
    }
    for (const char *how : {"right", "full", "right anti"}) { CHECK(rows(nothing, narrow, how) == 2); }
    // Two sides with rows keep the rule they had.
    CHECK_THROWS(join_frames(narrow, frame({1}, {10}), on.view(), "inner", "_right"));
}

TEST_CASE("data frame operators: ungroup concatenates keyed frames and materializes keys natively")
{
    stdlib::register_standard_operators();
    const auto one = frame({1, 2}, {10, 20});
    const auto two = frame({3}, {30});
    const auto input = values<Value>(
        dict_delta<Str, TS<FrameOf<Row>>>({{Str{"one"}, one}, {Str{"two"}, two}}));

    const auto plain = eval_node<UngroupFrameGraph>(input);
    REQUIRE(plain.size() == 1);
    REQUIRE(plain[0].has_value());
    CHECK(equals(*plain[0], frame({1, 2, 3}, {10, 20, 30})));

    const auto keyed = eval_node<UngroupKeyedFrameGraph>(input);
    REQUIRE(keyed.size() == 1);
    REQUIRE(keyed[0].has_value());
    CHECK(equals(*keyed[0],
                 keyed_frame({1, 2, 3}, {10, 20, 30},
                             {"one", "one", "two"})));
}

TEST_CASE("data frame operators: ungroup with nothing left publishes its row schema with no rows (hgraph#2523)")
{
    stdlib::register_standard_operators();
    using Frames = TS<FrameOf<Row>>;
    const auto full = frame({1, 2}, {10, 20});
    const auto empty = frame({}, {});
    const auto first = dict_delta<Str, Frames>({{Str{"p"}, full}});
    const auto check = [](const auto &out, const Frame &before, const Frame &after) {
        REQUIRE(out.size() == 2);
        REQUIRE(out[0].has_value());
        CHECK(equals(*out[0], before));
        REQUIRE(out[1].has_value());
        CHECK(equals(*out[1], after));
    };

    // The last key goes away, and every key holds a frame with no rows.
    for (const auto &second : {dict_delta<Str, Frames>({}, {Str{"p"}}),
                               dict_delta<Str, Frames>({{Str{"p"}, empty}, {Str{"q"}, empty}})})
    {
        const auto input = values<Value>(first, second);
        check(eval_node<UngroupFrameGraph>(input), full, empty);
        check(eval_node<UngroupKeyedFrameGraph>(input), keyed_frame({1, 2}, {10, 20}, {"p", "p"}),
              keyed_frame({}, {}, {}));
    }

    check(eval_node<UngroupItemsGraph>(values<Int>(1, 0)), frame({1}, {10}), empty);

    // Groups that all hold no rows still say what their Arrow types and metadata are.
    const Frame revision = metadata_frame({1}, {10}, 7);
    const Frame slice{revision.table->Slice(0, 0)};
    const auto  sliced = eval_node<UngroupFrameGraph>(values<Value>(
        dict_delta<Str, Frames>({{Str{"p"}, revision}}), dict_delta<Str, Frames>({{Str{"p"}, slice}})));
    check(sliced, revision, slice);
    CHECK(frame_metadata_equal(*sliced[1], revision));

    // A list column has no row converter, but it does have an Arrow type.
    arrow::Int64Builder a;
    require_arrow(a.Append(1));
    arrow::ListBuilder tags{arrow::default_memory_pool(), std::make_shared<arrow::StringBuilder>()};
    require_arrow(tags.Append());
    require_arrow(static_cast<arrow::StringBuilder *>(tags.value_builder())->Append("x"));
    std::shared_ptr<arrow::Array> a_column, tags_column;
    require_arrow(a.Finish(&a_column));
    require_arrow(tags.Finish(&tags_column));
    const Frame tagged{arrow::Table::Make(
        arrow::schema({arrow::field("a", arrow::int64()), arrow::field("tags", arrow::list(arrow::utf8()))}),
        {a_column, tags_column})};
    using TaggedFrames = TS<FrameOf<TaggedRow>>;
    const auto out = eval_node<UngroupTaggedFrameGraph>(values<Value>(
        dict_delta<Str, TaggedFrames>({{Str{"p"}, tagged}}), dict_delta<Str, TaggedFrames>({}, {Str{"p"}})));
    REQUIRE(out.size() == 2);
    REQUIRE(out[1].has_value());
    REQUIRE(out[1]->has_value());
    CHECK(frame_rows(*out[1]) == 0);
    CHECK(out[1]->table->schema()->field_names() == std::vector<std::string>{"a", "tags"});
    CHECK(out[1]->table->schema()->field(1)->type()->id() == arrow::Type::LIST);

    // A field with no Arrow type at all is a null column.
    auto       &registry = TypeRegistry::instance();
    const auto *numbers = registry.set(scalar_descriptor<Int>::value_meta());
    const auto  odd = frame_without_rows(registry.un_named_bundle({{"numbers", numbers}}));
    CHECK(odd.table->schema()->field(0)->type()->id() == arrow::Type::NA);
}

TEST_CASE("data frame operators: ungroup dereferences projected TSD bundle fields")
{
    stdlib::register_standard_operators();
    const auto one = frame({1, 2}, {10, 20});
    const auto two = frame({3}, {30});
    const auto input = values<Value>(dict_delta<Str, FrameBundleTSB>(
        {{Str{"one"}, tsb_delta<FrameBundleTSB>(one)},
         {Str{"two"}, tsb_delta<FrameBundleTSB>(two)}}));

    const auto result = eval_node<UngroupProjectedFrameGraph>(input);
    REQUIRE(result.size() == 1);
    REQUIRE(result[0].has_value());
    CHECK(equals(*result[0],
                 keyed_frame({1, 2, 3}, {10, 20, 30},
                             {"one", "one", "two"})));
}
