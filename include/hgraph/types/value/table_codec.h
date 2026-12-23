#ifndef HGRAPH_TYPES_VALUE_TABLE_CODEC_H
#define HGRAPH_TYPES_VALUE_TABLE_CODEC_H

#ifdef HGRAPH_NO_ARROW
#error "The hgraph table codec requires HGRAPH_WITH_ARROW=ON"
#endif

#include <hgraph/hgraph_export.h>
#include <hgraph/types/frame.h>
#include <hgraph/types/series.h>
#include <hgraph/types/metadata/value_type_meta_data.h>
#include <hgraph/types/value/value.h>
#include <hgraph/types/value/value_view.h>
#include <hgraph/util/date_time.h>

#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace arrow
{
    class Array;
    class ArrayBuilder;
    class DataType;
    class Schema;
    struct Datum;
}  // namespace arrow

namespace hgraph
{
    /**
     * Interned per-schema table converter — the Arrow arm of the serializer-
     * ops pattern (design record: *Record/replay, tables and const_fn*, P4).
     * One converter per value schema: the flattened column layout (Python's
     * ``extract_table_schema``) plus per-column append/read fn-ptrs that
     * write DIRECTLY into Arrow array builders and read from Arrow arrays —
     * no per-tick row tuples.
     *
     * The row shape is bitemporal: ``[date_key, as_of_key, *value columns]``
     * with the key names supplied at synthesis. Bundles flatten
     * to dotted column names. v1 covers atomic leaves and depth-1 bundles;
     * TSD partition keys land with the record/replay backend (step 4).
     */
    class HGRAPH_CLASS_EXPORT TableConverter
    {
      public:
        struct Column
        {
            using AppendFn = void (*)(const Column &, const ValueView &leaf, arrow::ArrayBuilder &);
            using ReadFn   = Value (*)(const Column &, const arrow::Array &, std::int64_t row);

            std::string                      name{};
            const ValueTypeMetaData         *leaf_meta{nullptr};
            std::vector<std::size_t>         path{};   ///< field-index chain into the value
            std::shared_ptr<arrow::DataType> type{};
            AppendFn                         append{nullptr};
            ReadFn                           read{nullptr};
        };

        const ValueTypeMetaData        *meta{nullptr};
        std::shared_ptr<arrow::Schema>  arrow_schema{};   ///< [date, as_of, *columns]
        std::string                     date_key{};
        std::string                     as_of_key{};
        std::vector<Column>             columns{};        ///< the value columns (date/as_of excluded)
    };

    /** The converter interned by value schema and bitemporal column names. */
    [[nodiscard]] HGRAPH_EXPORT const TableConverter &table_converter(
        const ValueTypeMetaData *meta,
        std::string_view date_key = "__date_time__",
        std::string_view as_of_key = "__as_of__");

    /** Clear the interned converters (registry reset). */
    HGRAPH_EXPORT void clear_table_converters() noexcept;

    /**
     * Every atomic leaf scalar the table codec can carry, in dispatch order.
     *
     * This is the codec's own list, not a copy of it — the ``leaf_ops_for``
     * dispatch is generated from the same enumeration — so it is a sound
     * measure of what "all supported types" means. Tests size their coverage
     * against it, which is what makes a newly added leaf fail a round-trip
     * suite that has no sample for it rather than quietly narrow the suite.
     *
     * Composite leaves (a list or variadic tuple of a supported leaf) are
     * derived from these and so are not listed separately.
     */
    [[nodiscard]] HGRAPH_EXPORT std::vector<const ValueTypeMetaData *> table_atomic_leaf_metas();

    /**
     * The name of a table column's type in the Arrow vocabulary (RFC 0042):
     * Arrow's own name where Arrow has a type of its own for the leaf
     * (``int64``, ``timestamp[us, tz=UTC]``); the hgraph name where Arrow's
     * type is structural or shared with an earlier leaf (``zone_id``,
     * ``instant_range``); ``list<element>`` for a sequence. Generated from the
     * leaf list, so a new leaf is named where it is added.
     */
    [[nodiscard]] HGRAPH_EXPORT std::string table_column_type_name(const ValueTypeMetaData *leaf);

    /**
     * Node-State payload carrying the converter resolved in ``start`` (the
     * lifecycle form of the builder pattern: compose once, read per tick).
     */
    struct TableCodecState
    {
        const TableConverter *converter{nullptr};
    };

    /**
     * Multi-tick frame accumulator: append one bitemporal row per tick
     * directly into Arrow array builders (the P4 fused path — no per-tick
     * row values), then ``finish`` into a ``Frame``. Constructed in a node's
     * ``start`` (against the pre-resolved converter) and finished in
     * ``stop``. Move-only; Arrow internals stay behind the pimpl.
     */
    /**
     * Records table rows straight into Arrow builders, driven by a COLUMN
     * DESCRIPTION rather than by a value schema (RFC 0019).
     *
     * ``FrameRecorder`` is built from a ``TableConverter``, so it can only
     * record what a converter can describe: atomic leaves and depth-1 bundles.
     * A partitioned time-series is described by its table layout instead - the
     * flattened column names and their leaf metadata, which already account for
     * ``TSD`` key columns, removed flags and expanded frames - and that is all
     * this needs.
     *
     * Rows arrive as cells already resolved to leaves, which is what the row
     * sink in ``table_impl`` produces, so no row value is built on the way in.
     * An unset cell appends a null: a removal row carries no value columns, and
     * a tick that did not modify a column leaves it absent.
     *
     * Build-time construction, per-row appends; the builders are the only
     * accumulation.
     */
    class HGRAPH_CLASS_EXPORT TableRecorder
    {
      public:
        /** ``names`` and ``leaf_metas`` are parallel and in row order. */
        TableRecorder(std::span<const std::string> names,
                      std::span<const ValueTypeMetaData *const> leaf_metas);
        TableRecorder(TableRecorder &&) noexcept;
        TableRecorder &operator=(TableRecorder &&) noexcept;
        TableRecorder(const TableRecorder &)            = delete;
        TableRecorder &operator=(const TableRecorder &) = delete;
        ~TableRecorder();

        /** Write one cell of the row under construction. Delivering a column
            twice in one row is an error rather than a silent overwrite. */
        void append_cell(std::size_t column, const ValueView &value);

        /** Close the row. Columns this row never delivered append a NULL: a
            removal row has no value columns, and a tick that did not modify a
            column leaves it absent, so a default would record zero where
            nothing happened. */
        void end_row();

        [[nodiscard]] std::int64_t rows() const noexcept;

        /** The accumulated rows, leaving the recorder empty. */
        [[nodiscard]] Frame finish();

        [[nodiscard]] const std::shared_ptr<arrow::Schema> &arrow_schema() const noexcept;

      private:
        struct Impl;
        std::unique_ptr<Impl> impl_;
    };

    class HGRAPH_CLASS_EXPORT FrameRecorder
    {
      public:
        explicit FrameRecorder(const TableConverter &converter);
        FrameRecorder(FrameRecorder &&) noexcept;
        FrameRecorder &operator=(FrameRecorder &&) noexcept;
        FrameRecorder(const FrameRecorder &)            = delete;
        FrameRecorder &operator=(const FrameRecorder &) = delete;
        ~FrameRecorder();

        void append(DateTime value_time, DateTime as_of, const ValueView &value);
        [[nodiscard]] Frame finish();

      private:
        struct Impl;
        std::unique_ptr<Impl> impl_;
    };

    /** One cell, read back as its leaf type. The inverse of what
        ``TableRecorder`` appends, for a column the recorder described rather
        than a converter did - a ``TSD`` key column has no place in any value
        schema. */
    [[nodiscard]] HGRAPH_EXPORT Value read_table_cell(const ValueTypeMetaData *leaf_meta,
                                                     const arrow::Array &array,
                                                     const arrow::Schema &schema, std::int64_t row);

    /**
     * The time at ``row`` of a recording's time column, found by name. A null
     * is an error: a row with no time has no place in a recording.
     */
    [[nodiscard]] HGRAPH_EXPORT DateTime frame_time(const Frame &frame, std::string_view column,
                                                    std::int64_t row);

    /** The ``date_key`` (value-time) column entry for ``row``. */
    [[nodiscard]] HGRAPH_EXPORT DateTime frame_value_time(const TableConverter &converter, const Frame &frame,
                                                          std::int64_t row);

    /** Build a one-row bitemporal frame for one tick's value. */
    [[nodiscard]] HGRAPH_EXPORT Frame single_row_frame(const TableConverter &converter, DateTime value_time,
                                                       DateTime as_of, const ValueView &value);

    /**
     * Reconstruct the value from ``row`` of ``frame``. Column resolution is
     * BY NAME (the input-minimum rule: extra columns in the frame are
     * ignored; a missing required column throws).
     */
    [[nodiscard]] HGRAPH_EXPORT Value read_row(const TableConverter &converter, const Frame &frame,
                                               std::int64_t row);

    /**
     * Build a frame from row TUPLE values, value columns only — no
     * bitemporal columns (the ``from_table`` frame rebuild; design record
     * step 6). ``first_column`` is the tuple index of the first value
     * column; unset tuple cells become Arrow nulls.
     */
    [[nodiscard]] HGRAPH_EXPORT Frame frame_from_rows(const TableConverter &converter,
                                                      std::span<const ValueView> rows,
                                                      std::size_t first_column);

    /**
     * Build a frame from whole row VALUES (each row a value of the
     * converter's schema — bundle or atomic), value columns only, no
     * bitemporal columns (to_data_frame / group_by; design record step 6).
     */
    [[nodiscard]] HGRAPH_EXPORT Frame frame_from_values(const TableConverter &converter,
                                                        std::span<const Value> rows);

    /** The frame's own column names, in schema order. */
    [[nodiscard]] HGRAPH_EXPORT std::vector<std::string> frame_column_names(const Frame &frame);

    /**
     * Project one column by name as an Arrow-backed Series. The physical
     * Arrow type is validated against ``element`` and multi-chunk columns are
     * combined into the Series' single-array representation.
     */
    [[nodiscard]] HGRAPH_EXPORT Series frame_column(const Frame &frame, std::string_view column,
                                                    const ValueTypeMetaData *element);

    /**
     * The inverse of ``frame_column``: a Series' array as a column of a frame
     * with ``schema``. A version-2 frame stores an Instant as UTC, so a
     * timezone-free Instant Series (the form Python presents) gains the
     * timezone it denotes. Every other array is returned unchanged.
     */
    [[nodiscard]] HGRAPH_EXPORT std::shared_ptr<arrow::Array> series_column(
        const Series &series, const ValueTypeMetaData *element, const arrow::Schema &schema);

    /**
     * Read one typed scalar from an Arrow array. An Arrow null yields an
     * empty ``Value``. The array's physical type is validated against
     * ``leaf`` before the value is decoded.
     */
    [[nodiscard]] HGRAPH_EXPORT Value array_cell(const arrow::Array &array,
                                                 const ValueTypeMetaData *leaf,
                                                 std::int64_t row);

    /** Encode one native scalar as an Arrow Datum using the frame codec's
        type mapping. An empty Value produces a null scalar Datum. */
    [[nodiscard]] HGRAPH_EXPORT arrow::Datum arrow_scalar(
        const ValueView &value, const ValueTypeMetaData *leaf);

    /** Encode a scalar and safely adapt it to one codec-compatible physical
        Arrow type. ``schema`` enforces temporal-version metadata when the
        scalar belongs to a Frame; omit it for a standalone Series. */
    [[nodiscard]] HGRAPH_EXPORT arrow::Datum arrow_scalar_for_type(
        const ValueView &value, const ValueTypeMetaData *leaf,
        const std::shared_ptr<arrow::DataType> &physical_type,
        const arrow::Schema *schema = nullptr);

    /**
     * ``frame`` with each column's chunks joined, or ``frame`` itself when
     * no column has more than one. A loop over rows calls this once first:
     * the cell readers below walk a column's chunks to find a row, so a frame
     * of many chunks would otherwise cost rows times chunks.
     */
    [[nodiscard]] HGRAPH_EXPORT Frame contiguous_frame(const Frame &frame);

    /**
     * Read one cell by column NAME at ``row``, typed by ``leaf`` (an atomic
     * scalar meta). An Arrow null yields an empty ``Value``; a missing
     * column throws (the input-minimum rule).
     */
    [[nodiscard]] HGRAPH_EXPORT Value frame_cell(const Frame &frame, std::string_view column,
                                                 const ValueTypeMetaData *leaf, std::int64_t row);

    /**
     * Read one cell by resolved column INDEX at ``row``, typed by ``leaf``.
     *
     * The index form exists so replay can resolve each layout column to a
     * position in the stored table once, and then read through that position —
     * without renaming the stored table onto the layout's canonical names.
     * Renaming assumed those names never occur as real columns in a stored
     * table, and discarded the caller's projection in the process (RFC 0019,
     * *Resolution does not rewrite the table*).
     */
    [[nodiscard]] HGRAPH_EXPORT Value frame_cell_at(const Frame &frame, int column,
                                                    const ValueTypeMetaData *leaf,
                                                    std::int64_t row);

    /** Rename columns per (from, to) pairs (convert frame->frame mapping). */
    [[nodiscard]] HGRAPH_EXPORT Frame frame_rename_columns(
        const Frame &frame, std::span<const std::pair<std::string, std::string>> renames);

    /**
     * ``frame`` as the fields of ``row``, in order, each in the Arrow type
     * this codec writes for it. It accepts the types the cell readers accept
     * and throws for any other, for a missing column, and for a value that
     * does not fit. A column already in that type is not copied.
     */
    [[nodiscard]] HGRAPH_EXPORT Frame frame_in_codec_types(const Frame &frame,
                                                           const ValueTypeMetaData *row);

    /**
     * A frame with no rows and the fields of ``row``, in order, each in the
     * Arrow type this codec writes for it. A field the codec has no type for
     * is a column of Arrow's null type.
     */
    [[nodiscard]] HGRAPH_EXPORT Frame frame_without_rows(const ValueTypeMetaData *row);
}  // namespace hgraph

#endif  // HGRAPH_TYPES_VALUE_TABLE_CODEC_H
