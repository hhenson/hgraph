#ifndef HGRAPH_PERSISTENCE_RECORD_REPLAY_FRAME_IMPL_H
#define HGRAPH_PERSISTENCE_RECORD_REPLAY_FRAME_IMPL_H

#include <hgraph/lib/std/operators/data_frame.h>
#include <hgraph/lib/std/operators/table_rows.h>
#include <hgraph/persistence/recording_options.h>
#include <hgraph/persistence/recording_store.h>

#include "dictionary_validity_recording.h"

#include <arrow/array.h>
#include <arrow/table.h>
#include <arrow/util/key_value_metadata.h>
#include <fmt/chrono.h>
#include <hgraph/lib/std/operators/io.h>
#include <hgraph/runtime/logger.h>
#include <hgraph/runtime/node_scheduler.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/operator_dispatch.h>
#include <hgraph/types/record_replay.h>
#include <hgraph/types/table_config.h>
#include <hgraph/types/static_node.h>
#include <hgraph/types/time_series/ts_delta.h>
#include <hgraph/types/time_series/ts_output.h>
#include <hgraph/types/value/compact_storage.h>
#include <hgraph/types/value/table_codec.h>
#include <hgraph/types/value/value_builder.h>

#include <algorithm>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace hgraph::persistence
{
    using namespace hgraph::stdlib;

    namespace record_replay_frame_detail
    {
        [[nodiscard]] inline std::string frame_key(const TraitsView &traits,
                                                   std::string_view  recordable_id,
                                                   std::string_view  key)
        {
            return record_replay::fq_recordable_id(traits, recordable_id) + "." + std::string{key};
        }

        /** An EMPTY ``tuple[str, ...]``, as the rename arguments' default.
            ``Value{*meta}`` will not do: that is an UNSET value, which the
            operator registry rejects outright ("scalar default value must not
            be empty") because an unset default is Python's ``None`` and only
            means anything for a time-series parameter. This is a real, empty
            list value - the shape that says "rename nothing". */
        [[nodiscard]] inline Value empty_names()
        {
            const auto *meta = scalar_descriptor<HomogeneousTuple<Str>>::value_meta();
            const auto  binding =
                ValuePlanFactory::instance().type_for(scalar_descriptor<Str>::value_meta());
            ListBuilder builder{binding};
            ListStorage storage = builder.build_storage();
            return Value{compact_list_type(binding, *meta), &storage};
        }

        /** Read a ``tuple[str, ...]`` wiring argument. Empty means "keep the
            layout's own names", so an unconfigured call renames nothing. */
        [[nodiscard]] inline std::vector<std::string> column_names(const ValueView &value)
        {
            std::vector<std::string> out;
            const auto               list = value.as_indexed_view();
            out.reserve(list.size());
            for (std::size_t i = 0; i < list.size(); ++i)
            {
                out.emplace_back(list.at(i).checked_as<Str>());
            }
            return out;
        }

        /**
         * Fold the call site's choices over the wiring-time default.
         *
         * ``Inherit`` is what makes the configuration local WITH a global
         * default: an unconfigured call records exactly as it did before, and
         * two calls in one graph differ by being called differently rather
         * than through a registry keyed on their name.
         *
         * A fixed as-of in the table configuration names a fixed as-of for
         * the run, so it selects ``Fixed`` unless the call site omits the
         * column outright.  (Transitional: this backend reads the generic
         * ``table::config`` until checkpoint 5 gives the extension its own
         * ``FrameRecordingConfig`` — RFC 0025.)
         */
        [[nodiscard]] inline table_ts_detail::TableRecordingOptions recording_options(
            RecordAsOf as_of, RecordRemoves removes, const ValueView &partition_names,
            const ValueView &removed_names, std::string_view date_key, std::string_view as_of_key,
            std::string_view frame_prefix, const table::TableConfig &config)
        {
            using Options = table_ts_detail::TableRecordingOptions;
            Options options;
            options.partition_names = column_names(partition_names);
            options.removed_names = column_names(removed_names);
            options.date_key = std::string{date_key};
            options.as_of_key = std::string{as_of_key};
            options.frame_prefix = std::string{frame_prefix};
            switch (as_of)
            {
            case RecordAsOf::Omit:
                options.as_of = Options::AsOf::Omit;
                break;
            case RecordAsOf::Track:
                options.as_of = Options::AsOf::Track;
                break;
            case RecordAsOf::Inherit:
                if (config.as_of.has_value())
                {
                    options.as_of = Options::AsOf::Fixed;
                    options.as_of_value = config.as_of;
                }
                break;
            }
            switch (removes)
            {
            case RecordRemoves::Omit:
                options.removes = Options::Removes::Omit;
                break;
            case RecordRemoves::Track:
                options.removes = Options::Removes::Track;
                break;
            case RecordRemoves::Inherit:
                break;
            }
            return options;
        }

        /** Heap recorder handle owned across start/eval/stop via node State. */
        struct RecorderHandle
        {
            TableRecorder recorder;
            std::string   fq_key;
            /** Output column per layout column; ``npos`` for one the recording
                omits, so the sink can drop a cell rather than shift the rest. */
            std::vector<std::size_t> output_of_layout_column{};
            bool                     emit_removals{false};
            /** Fixed wiring-time ToTableMode value (Tick/Sample/Snap). */
            ToTableMode mode{ToTableMode::Tick};
            /** Present only for an inherited fixed as-of. Explicit Track
                always follows evaluation time even when the graph default is fixed. */
            std::optional<DateTime> fixed_as_of{};
            /** Set before rejecting an unrepresentable tick, so stop does not
                persist a partial recording after evaluation fails. */
            bool discard{false};
            /** Native-only immutable segment policy. Zero disables each trigger. */
            Int         flush_rows{0};
            TimeDelta   flush_interval{};
            DateTime    last_flush{};
            std::size_t next_segment{0};
            std::size_t total_rows{0};
            bool        segmented{false};
            /** Exact stored name per layout column; nullopt means omitted.
                Persisted with every completed recording frame so replay can
                distinguish omission from a non-default optional name. */
            std::vector<std::optional<std::string>> recording_projection{};
            /** Start-resolved table layout: interned with a stable address;
                re-deriving it per tick rebuilds the layout key (two string
                allocations) and probes the cache (lock-free per-tick ruling:
                plan discovery is start work). */
            const table_ts_detail::TsTableLayout *layout{nullptr};

            /** ``compare`` only: rows compared / mismatched, published as the
                core-neutral ``ComparisonSummary`` at stop (RFC 0025). */
            std::size_t compared{0};
            std::size_t mismatches{0};

            bool observe_withdrawals{false};
            WithdrawnRows withdrawn_rows{};
            std::vector<std::string> validity_columns{};
            std::size_t first_validity{};
            /** The one warning that this recording left out an empty frame. */
            bool empty_frame_reported{false};

            static constexpr std::size_t dropped = static_cast<std::size_t>(-1);
        };

        /** Feeds emitted cells into the recorder, mapping layout columns to the
            recording's own. */
        struct RecordingSink
        {
            RecorderHandle *handle{nullptr};
            PartitionObservation *observation{nullptr};
            std::int64_t observation_row{-1};
            std::size_t value_cells{0};
            bool incomplete{false};
            bool empty_frame{false};

            static void skip_empty_frame(void *context) {
                static_cast<RecordingSink *>(context)->empty_frame = true;
            }

            static void cell(void *context, std::size_t column, const ValueView &value)
            {
                auto *self = static_cast<RecordingSink *>(context);
                if (self->observation) {
                    self->observation->cell(column, value);
                    if (self->observation_row >= 0) { return; }
                }
                if (column >= self->handle->output_of_layout_column.size())
                {
                    return;
                }
                const std::size_t output = self->handle->output_of_layout_column[column];
                if (output == RecorderHandle::dropped)
                {
                    return;
                }
                self->handle->recorder.append_cell(output, value);
            }

            static void end_row(void *context)
            {
                auto &self = *static_cast<RecordingSink *>(context);
                if (self.observation_row >= 0) {
                    self.observation->finish_row(self.handle->withdrawn_rows, self.observation_row++);
                    return;
                }
                self.handle->recorder.end_row();
            }

            static void count_cell(void *context, std::size_t column, const ValueView &value) {
                auto &self = *static_cast<RecordingSink *>(context);
                self.value_cells += column >= self.handle->layout->value_col_start;
                cell(context, column, value);
            }
            static void count_row(void *context) {
                auto &self = *static_cast<RecordingSink *>(context);
                self.incomplete |= self.value_cells != self.handle->layout->value_cols.size();
                self.value_cells = 0;
                end_row(context);
            }
            [[nodiscard]] table_ts_detail::RowSink counting_sink() {
                return {.context = this, .cell = &count_cell, .end_row = &count_row,
                        .empty_frame = &skip_empty_frame};
            }

            [[nodiscard]] table_ts_detail::RowSink sink()
            {
                return table_ts_detail::RowSink{
                    .context = this, .cell = &cell, .end_row = &end_row,
                    .empty_frame = &skip_empty_frame};
            }
        };

        inline constexpr char WINDOW_FORMAT[] = "hgraph.window_delta.version";

        /** Heap replay cursor owned across start/eval/stop via node State. */
        struct ReplayHandle
        {
            /** Always set: projection/filter description for every segment. */
            const table_ts_detail::TsTableLayout *recording_layout{nullptr};
            int withdrawal_index{-1};
            std::vector<int> validity_columns{};
            Frame                                 frame{};
            std::int64_t                          row{0};
            /** Projection supplied by the caller, retained for every segment. */
            std::vector<std::string> source_names{};
            /** Whether the caller NAMED the optional projections. An explicitly
                named as-of or removed column must be found; an unnamed one may
                legitimately be absent from the recording. */
            bool as_of_named{false};
            bool removes_named{false};
            /** ``source_names`` resolved against the current segment: a stored
                column index per layout column, ``-1`` where the recording does
                not carry one. Recomputed per segment; the stored table's own
                column names are never rewritten. */
            std::vector<int> source_columns{};
            std::string              fq_key{};
            std::size_t              next_segment{0};
            DateTime                 as_of{MAX_DT};
            DateTime                 start_time{MIN_ST};
            bool                     segmented{false};
            bool                     has_windows{false};
            const ValueTypeMetaData *legacy_element{nullptr};
            // Materialized only when the replay actually skips window events.
            std::unique_ptr<TSOutput> history{};
        };

        struct RecordedFrameRows
        {
            const table_ts_detail::TsTableLayout *layout{nullptr};
            const Frame                          *frame{nullptr};
            /** Resolved stored position per layout column (see
                ``resolve_replay_columns``). */
            const std::vector<int> *columns{nullptr};
            std::int64_t            first{0};
            std::int64_t            count{0};
            const ValueTypeMetaData *legacy_element{nullptr};

            static Value cell(const void *context, std::size_t row, std::size_t column)
            {
                const auto &self = *static_cast<const RecordedFrameRows *>(context);
                if (column >= self.layout->keys.size())
                {
                    throw std::out_of_range("replay: table column index is out of range");
                }
                // ``-1`` only ever reaches here for a column the recording
                // legitimately omits - an absent as-of or removed flag -
                // because resolution already refused a missing required one.
                const int index = (*self.columns)[column];
                if (index < 0)
                {
                    return {};
                }
                const auto *meta = column == 2 && self.legacy_element != nullptr
                                       ? self.legacy_element : self.layout->col_metas[column];
                return frame_cell_at(*self.frame, index, meta,
                                     self.first + static_cast<std::int64_t>(row));
            }

            [[nodiscard]] TableRowSource source() const
            {
                return TableRowSource{
                    .context = this, .rows = static_cast<std::size_t>(count), .cell = &cell};
            }
        };

        /** The value time of ``row``, read through the RESOLVED date column:
            the recording may name it differently from the layout, and the
            stored table is no longer renamed to hide that. */
        [[nodiscard]] inline DateTime recorded_value_time(const ReplayHandle &handle,
                                                          std::int64_t        row)
        {
            return frame_cell_at(handle.frame, handle.source_columns.front(),
                                 scalar_descriptor<DateTime>::value_meta(), row)
                .view()
                .checked_as<DateTime>();
        }

        [[nodiscard]] inline Frame finish_recording_frame(RecorderHandle &handle)
        {
            Frame frame = table_ts_detail::annotate_recording_projection(
                handle.recorder.finish(), handle.recording_projection);
            if (handle.layout != nullptr && handle.layout->ts_schema->contains_window())
            {
                auto metadata = frame.table->schema()->metadata()->Copy();
                metadata->Append(WINDOW_FORMAT, "1");
                frame.table = frame.table->ReplaceSchemaMetadata(std::move(metadata));
            }
            if (!handle.validity_columns.empty()) {
                auto metadata = frame.table->schema()->metadata()->Copy();
                for (std::size_t depth = 0; depth < handle.validity_columns.size(); ++depth) {
                    metadata->Append(validity_metadata(depth), handle.validity_columns[depth]);
                }
                frame.table = frame.table->ReplaceSchemaMetadata(std::move(metadata));
            }
            return annotate_withdrawals(std::move(frame), handle.withdrawn_rows);
        }

        inline void flush_segment(RecorderHandle &handle, GlobalStateView gs)
        {
            const std::int64_t rows = handle.recorder.rows();
            if (rows == 0)
            {
                return;
            }
            store_write(
                gs, segment_key(handle.fq_key, handle.next_segment),
                finish_recording_frame(handle));
            ++handle.next_segment;
            handle.total_rows += static_cast<std::size_t>(rows);
        }

        /** Resolve the caller's projection against this segment and select the
            rows it replays. Resolution is stored on the handle rather than
            applied to the table: row selection is a Take, which preserves
            column order, so the indices stay valid for the selected frame. */
        inline void select_segment(ReplayHandle &handle, Frame frame)
        {
            const auto &layout = *handle.recording_layout;
            handle.withdrawal_index = withdrawal_column(frame);
            if (handle.withdrawal_index >= 0 && !supports_partition_withdrawals(layout)) {
                throw std::invalid_argument("replay: withdrawal column requires a partitioned structural recording");
            }
            handle.source_columns = table_ts_detail::resolve_replay_columns(
                frame, layout, handle.source_names, handle.as_of_named, handle.removes_named);
            handle.validity_columns = resolve_dictionary_validity(frame, layout, handle.source_columns);
            if (handle.has_windows)
            {
                const auto metadata = frame.table->schema()->metadata();
                const int version = metadata ? metadata->FindKey(WINDOW_FORMAT) : -1;
                if (version < 0 && layout.ts_schema->kind != TSTypeKind::TSW)
                    throw std::invalid_argument("replay: nested window recording requires a window format version");
                if (version >= 0 && metadata->value(version) != "1")
                    throw std::invalid_argument("replay: unsupported window recording version " + metadata->value(version));
                // A legacy root window wrote its literal element, even when that
                // element is itself a struct with fields called added or removed.
                handle.legacy_element = version < 0 ? layout.ts_schema->value_type : nullptr;
            }
            handle.frame = data_frame_detail::select_replay_frame(frame, layout,
                handle.source_columns, handle.as_of, handle.has_windows ? MIN_DT : handle.start_time);
            handle.row = 0;
        }

        inline void apply_next_event(ReplayHandle &handle, const TSOutputView &out)
        {
            const auto first = handle.row++;
            const auto rows = frame_rows(handle.frame);
            while (handle.row < rows && recorded_value_time(handle, handle.row) == out.evaluation_time())
                ++handle.row;
            const RecordedFrameRows recorded{handle.recording_layout, &handle.frame, &handle.source_columns,
                                             first, handle.row - first, handle.legacy_element};
            if (handle.validity_columns.empty()) {
                handle.recording_layout->ops->apply(*handle.recording_layout, recorded.source(), out);
            } else {
                // Ordinary rows sharing a timestamp remain a single apply operation.
                auto start = first;
                const auto apply_ordinary = [&](std::int64_t end) {
                    if (start == end) { return; }
                    auto group = recorded;
                    group.first = start;
                    group.count = end - start;
                    handle.recording_layout->ops->apply(*handle.recording_layout, group.source(), out);
                };
                for (auto row = first; row < handle.row; ++row) {
                    const auto state = dictionary_validity_at(handle.frame, handle.validity_columns, row);
                    if (!state) { continue; }
                    apply_ordinary(row);
                    apply_dictionary_validity(*handle.recording_layout, out, state->first, state->second,
                                 [&](std::size_t col) { return RecordedFrameRows::cell(&recorded, row - first, col); });
                    start = row + 1;
                }
                apply_ordinary(handle.row);
            }
            if (handle.withdrawal_index >= 0) {
                for (std::int64_t row = first; row < handle.row; ++row) {
                    apply_partition_withdrawals(handle.frame, handle.withdrawal_index, row,
                                                *handle.recording_layout, out, [&](std::size_t column) {
                        return RecordedFrameRows::cell(&recorded, static_cast<std::size_t>(row - first), column);
                    });
                }
            }
        }

        inline void retain_history(ReplayHandle &handle, DateTime cutoff, bool inclusive)
        {
            while (handle.row < frame_rows(handle.frame))
            {
                const auto when = recorded_value_time(handle, handle.row);
                if (when > cutoff || (!inclusive && when == cutoff)) { break; }
                if (!handle.history) { handle.history = std::make_unique<TSOutput>(handle.recording_layout->ts_schema); }
                apply_next_event(handle, handle.history->view(when));
            }
        }

        inline void prepare_replay_segment(ReplayHandle &handle, Frame frame)
        {
            select_segment(handle, std::move(frame));
            if (handle.has_windows) { retain_history(handle, handle.start_time, false); }
        }

        // The eager const form returns the current value. The wired form copies
        // this storage directly so each retained sample keeps its observation time.
        [[nodiscard]] inline std::unique_ptr<TSOutput> recorded_window_state(
            GlobalStateView gs, std::string_view key, const TSValueTypeMetaData *schema, DateTime cutoff,
            bool inclusive = true)
        {
            const auto config = table::config(gs);
            ReplayHandle handle;
            handle.recording_layout = &table_ts_detail::ts_table_layout(schema, config.date_key, config.as_of_key);
            handle.has_windows = true;
            handle.as_of = config.as_of.value_or(MAX_DT);
            const auto take = [&](Frame frame) {
                select_segment(handle, std::move(frame));
                retain_history(handle, cutoff, inclusive);
            };
            Frame frame = store_read(gs, key);
            if (!frame.has_value()) { return {}; }
            if (is_segmented_recording(frame))
            {
                for (std::size_t i = 0;; ++i)
                {
                    frame = store_read(gs, segment_key(key, i));
                    if (!frame.has_value()) { break; }
                    take(std::move(frame));
                    if (handle.row < frame_rows(handle.frame)) { break; }
                }
            }
            else { take(std::move(frame)); }
            return std::move(handle.history);
        }

        [[nodiscard]] inline bool load_next_replay_segment(ReplayHandle &handle, GlobalStateView gs)
        {
            while (true)
            {
                Frame next = store_read(
                    gs, segment_key(handle.fq_key, handle.next_segment));
                if (!next.has_value())
                {
                    handle.frame = Frame{};
                    handle.row = 0;
                    return false;
                }
                ++handle.next_segment;
                prepare_replay_segment(handle, std::move(next));
                if (handle.row < frame_rows(handle.frame))
                {
                    return true;
                }
            }
        }

    }  // namespace record_replay_frame_detail

    /** Node-State payloads carrying the heap handles (start-lifecycle pattern). */
    struct FrameRecorderState
    {
        record_replay_frame_detail::RecorderHandle *handle{nullptr};
    };

    struct FrameReplayState
    {
        record_replay_frame_detail::ReplayHandle *handle{nullptr};
    };
}  // namespace hgraph::persistence

namespace hgraph::static_schema_detail
{
    template <>
    struct scalar_name<persistence::FrameRecorderState>
    {
        static constexpr std::string_view value{"FrameRecorderState"};
    };

    template <>
    struct scalar_name<persistence::FrameReplayState>
    {
        static constexpr std::string_view value{"FrameReplayState"};
    };
}  // namespace hgraph::static_schema_detail

namespace hgraph::persistence
{
    using namespace hgraph::stdlib;
    /**
     * The Arrow data-frame record/replay backend (design record, step 4;
     * backend ``"hgraph.persistence.frame"``). ``record`` appends one bitemporal
     * row per tick straight into Arrow builders (the fused P4 path) and
     * writes the finished frame to the registered frame store (P6) at
     * ``stop`` under ``fq_recordable_id.key``; ``replay`` reads the frame and
     * re-emits each row at its recorded value time.
     */
    struct record_frame_impl
    {
        static constexpr auto name = "record";

        static auto defaults()
        {
            return std::tuple{arg<"recordable_id">(Str{}),
                              arg<"as_of">(RecordAsOf::Inherit),
                              arg<"removes">(RecordRemoves::Inherit),
                              arg<"partition_names">(record_replay_frame_detail::empty_names()),
                              arg<"removed_names">(record_replay_frame_detail::empty_names()),
                              arg<"date_key">(Str{}),
                              arg<"as_of_key">(Str{}),
                              arg<"frame_prefix">(Str{}),
                              arg<"mode">(ToTableMode::Tick),
                              arg<"flush_rows">(Int{0}),
                              arg<"flush_interval">(TimeDelta{0}),
                              arg<"model">(Str{}), arg<"track_validity">(false)};
        }

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            return record_replay::effective_backend_is(context, FRAME_BACKEND);
        }

        static void start(
            In<"ts", TsVar<"S">> ts, Scalar<"key", Str> key,
            Scalar<"recordable_id", Str> recordable_id, Scalar<"as_of", RecordAsOf> as_of,
            Scalar<"removes", RecordRemoves>                                  removes,
            Scalar<"partition_names", ScalarVar<"PN", HomogeneousTuple<Str>>> partition_names,
            Scalar<"removed_names", ScalarVar<"RN", HomogeneousTuple<Str>>>   removed_names,
            Scalar<"date_key", Str> date_key, Scalar<"as_of_key", Str> as_of_key,
            Scalar<"frame_prefix", Str> frame_prefix, Scalar<"mode", ToTableMode> mode,
            Scalar<"flush_rows", Int>           flush_rows,
            Scalar<"flush_interval", TimeDelta> flush_interval, Scalar<"model", Str>, Scalar<"track_validity", Bool> track_validity,
            TraitsView traits,
            GlobalStateView gs, DateTime now, State<FrameRecorderState> state)
        {
            using record_replay_frame_detail::RecorderHandle;
            using namespace table_ts_detail;

            const auto config = table::config(gs);
            // The LAYOUT, not the value schema: a value schema cannot describe
            // a TSD's key columns or removed flags, which is why recording a
            // partitioned series used to fail here (RFC 0019).
            const auto &layout =
                ts_table_layout(ts.base().schema(), config.date_key, config.as_of_key);
            const TableRecordingOptions options = record_replay_frame_detail::recording_options(
                as_of.value(), removes.value(), partition_names.value(), removed_names.value(),
                date_key.value(), as_of_key.value(), frame_prefix.value(), config);
            RecordingColumns columns = recording_columns(layout, options);
            if (flush_rows.value() < 0 || flush_interval.value() < TimeDelta{0})
            {
                throw std::invalid_argument("record: flush thresholds must not be negative");
            }
            const ToTableMode mode_value = mode.value();
            if (mode_value < ToTableMode::Tick || mode_value > ToTableMode::Snap)
            {
                throw std::invalid_argument("record: mode must be Tick, Sample, or Snap");
            }

            std::vector<std::size_t> output_of_layout_column(layout.keys.size(),
                                                             RecorderHandle::dropped);
            std::vector<std::optional<std::string>> recording_projection(layout.keys.size());
            for (std::size_t output = 0; output < columns.source.size(); ++output)
            {
                output_of_layout_column[columns.source[output]] = output;
                recording_projection[columns.source[output]] = columns.names[output];
            }

            const auto first_validity = columns.names.size();
            std::vector<std::string> validity_columns;
            if (track_validity.value() && record_replay_frame_detail::supports_partition_withdrawals(layout)) {
                for (std::size_t depth = 0; depth + 1 < layout.levels.size(); ++depth) {
                    std::string validity_name = "__key_" + std::to_string(depth + 1) + "_valid__";
                    while (std::find(columns.names.begin(), columns.names.end(), validity_name) != columns.names.end()) {
                        validity_name += '_';
                    }
                    validity_columns.push_back(validity_name);
                    columns.names.push_back(std::move(validity_name));
                    columns.metas.push_back(scalar_descriptor<Bool>::value_meta());
                }
            }
            auto handle = std::make_unique<RecorderHandle>(RecorderHandle{
                TableRecorder{columns.names, columns.metas},
                record_replay_frame_detail::frame_key(traits, recordable_id.value(), key.value()),
                std::move(output_of_layout_column),
                options.removes == TableRecordingOptions::Removes::Track, mode_value,
                options.as_of == TableRecordingOptions::AsOf::Fixed ? options.as_of_value
                                                                    : std::optional<DateTime>{}});
            handle->recording_projection = std::move(recording_projection);
            handle->layout = &layout;
            handle->validity_columns = std::move(validity_columns);
            handle->first_validity = first_validity;
            handle->observe_withdrawals = record_replay_frame_detail::supports_partition_withdrawals(layout);
            handle->flush_rows = flush_rows.value();
            handle->flush_interval = flush_interval.value();
            handle->last_flush = now;

            auto selected_store = ensure_frame_store(gs);
            const bool native_segments = selected_store.supports_segmented_recordings();
            const bool flush_requested =
                handle->flush_rows > 0 || handle->flush_interval > TimeDelta{0};
            if (native_segments &&
                (store_contains(gs, handle->fq_key) ||
                 store_contains(gs, segment_key(handle->fq_key, 0)) ||
                 (flush_requested && store_contains(
                                         gs, completion_key(handle->fq_key)))))
            {
                throw std::runtime_error("recording key already exists: " + handle->fq_key);
            }
            handle->segmented = flush_requested && native_segments;
            if (handle->segmented)
            {
                // Claim the logical key before publishing the first immutable
                // segment. A Python compatibility store never reaches here.
                store_write(gs, handle->fq_key,
                                           segmented_recording_marker());
            }
            state.set(FrameRecorderState{handle.release()});  // owned by node State until stop
        }

        static void eval(
            In<"ts", TsVar<"S">> ts, Scalar<"key", Str> key,
            Scalar<"recordable_id", Str> recordable_id, Scalar<"as_of", RecordAsOf> as_of,
            Scalar<"removes", RecordRemoves>                                  removes,
            Scalar<"partition_names", ScalarVar<"PN", HomogeneousTuple<Str>>> partition_names,
            Scalar<"removed_names", ScalarVar<"RN", HomogeneousTuple<Str>>>   removed_names,
            Scalar<"date_key", Str> date_key, Scalar<"as_of_key", Str> as_of_key,
            Scalar<"frame_prefix", Str> frame_prefix, Scalar<"mode", ToTableMode> mode,
            Scalar<"flush_rows", Int>           flush_rows,
            Scalar<"flush_interval", TimeDelta> flush_interval, Scalar<"model", Str>, Scalar<"track_validity", Bool> track_validity,
            State<FrameRecorderState> state, GlobalStateView gs, DateTime now, LoggerView log)
        {
            static_cast<void>(key);
            static_cast<void>(recordable_id);
            // Wiring-time shape, mode, and flush choices were resolved at
            // start; the row walk reads them from the handle.
            static_cast<void>(as_of);
            static_cast<void>(removes);
            static_cast<void>(partition_names);
            static_cast<void>(removed_names);
            static_cast<void>(date_key);
            static_cast<void>(as_of_key);
            static_cast<void>(frame_prefix);
            static_cast<void>(mode);
            static_cast<void>(flush_rows);
            static_cast<void>(flush_interval);
            static_cast<void>(gs);
            static_cast<void>(track_validity);
            using namespace table_ts_detail;
            auto       *handle     = state.get().handle;
            const auto  as_of_cell = handle->fixed_as_of.value_or(now);
            const auto &layout     = *handle->layout;
            record_replay_frame_detail::RecordingSink recording{.handle = handle};
            try
            {
                const auto first_row = handle->recorder.rows();
                // A fully populated one-level bundle row cannot carry a field withdrawal.
                const bool single = handle->observe_withdrawals && layout.levels.size() == 1;
                emit_rows_to(layout, ts.base(), static_cast<Int>(handle->mode), now, as_of_cell,
                             handle->emit_removals, single ? recording.counting_sink() : recording.sink(), true);
                if (handle->observe_withdrawals && (!single || recording.incomplete)) {
                    record_replay_frame_detail::PartitionObservation observation{layout, !handle->validity_columns.empty()};
                    record_replay_frame_detail::FieldPath fields;
                    observation.collect(ts.base().data_view(), 0, now, nullptr, fields);
                    if (!observation.pending.empty()) {
                        recording.observation = &observation;
                        recording.observation_row = first_row;
                        emit_rows_to(layout, ts.base(), static_cast<Int>(handle->mode), now, as_of_cell,
                                     handle->emit_removals, recording.sink(), true);
                        recording.observation_row = -1;
                        recording.observation = nullptr;
                        observation.finish_tick(now, as_of_cell, handle->withdrawn_rows,
                                                handle->recorder.rows(), recording.sink());
                    }
                    for (const auto &[partition, valid] : observation.prefixes) {
                        record_replay_frame_detail::write_dictionary_validity(layout, partition, valid, now, as_of_cell,
                            recording.sink(), handle->recorder, handle->first_validity);
                    }
                }
            }
            catch (...)
            {
                // A failed tick must not leave a partially appended frame that
                // stop() could publish while unwinding the graph.
                handle->discard = true;
                throw;
            }
            if (recording.empty_frame && !handle->empty_frame_reported)
            {
                handle->empty_frame_reported = true;
                log.warn("record: '{}' at {:%Y-%m-%d %H:%M:%S}: the empty frame was not written, and a "
                         "replay keeps the rows before it. This is reported once for each recording.",
                         handle->fq_key, now);
            }
            const bool row_limit =
                handle->flush_rows > 0 && handle->recorder.rows() >= handle->flush_rows;
            const bool time_limit = handle->flush_interval > TimeDelta{0} &&
                                    now - handle->last_flush >= handle->flush_interval;
            if (handle->segmented && (row_limit || time_limit))
            {
                record_replay_frame_detail::flush_segment(*handle, gs);
                handle->last_flush = now;
            }
        }

        static void stop(State<FrameRecorderState> state, GlobalStateView gs)
        {
            // Take ownership first so a throwing store write cannot leak.
            std::unique_ptr<record_replay_frame_detail::RecorderHandle> handle{state.get().handle};
            state.set(FrameRecorderState{});
            if (handle == nullptr || handle->discard)
            {
                return;
            }
            if (handle->segmented)
            {
                record_replay_frame_detail::flush_segment(*handle, gs);
                store_write(gs, completion_key(handle->fq_key),
                                           segmented_recording_manifest(
                                               handle->next_segment, handle->total_rows));
            }
            else
            {
                store_write(
                    gs, handle->fq_key,
                    record_replay_frame_detail::finish_recording_frame(*handle));
            }
        }
    };

    struct replay_frame_impl
    {
        static constexpr auto name = "replay";
        static constexpr bool replays_output_events = true;

        static auto defaults()
        {
            return std::tuple{arg<"recordable_id">(Str{}),
                              arg<"partition_names">(record_replay_frame_detail::empty_names()),
                              arg<"removed_names">(record_replay_frame_detail::empty_names()),
                              arg<"date_key">(Str{}),
                              arg<"as_of_key">(Str{}),
                              arg<"frame_prefix">(Str{}),
                              arg<"model">(Str{})};
        }

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            return record_replay::effective_backend_is(context, FRAME_BACKEND);
        }

        // ``tp`` at the 0.5 position (RFC 0033): ``replay(key, tp=AUTO_RESOLVE, ...)``.
        static void start(
            Scalar<"key", Str> key, TypeArg<"tp", TsVar<"O">, AutoResolve>,
            Scalar<"recordable_id", Str> recordable_id,
            Scalar<"partition_names", ScalarVar<"PN", HomogeneousTuple<Str>>> partition_names,
            Scalar<"removed_names", ScalarVar<"RN", HomogeneousTuple<Str>>>   removed_names,
            Scalar<"date_key", Str> date_key, Scalar<"as_of_key", Str> as_of_key,
            Scalar<"frame_prefix", Str> frame_prefix, Scalar<"model", Str>, TraitsView traits,
            GlobalStateView gs,
            DateTime now, State<FrameReplayState> state, SingleShotScheduler sched,
            Out<TsVar<"O">> out)
        {
            using record_replay_frame_detail::ReplayHandle;
            const auto fq_key =
                record_replay_frame_detail::frame_key(traits, recordable_id.value(), key.value());
            Frame stored = store_read(gs, fq_key);
            if (!stored.has_value())
            {
                throw std::runtime_error("replay: no recorded frame under '" + fq_key + "'");
            }
            const bool  segmented = is_segmented_recording(stored);
            const auto &erased = static_cast<const TSOutputView &>(out);
            const auto  config = table::config(gs);
            const auto &layout = table_ts_detail::ts_table_layout(erased.schema(), config.date_key,
                                                                  config.as_of_key);
            table_ts_detail::TableRecordingOptions replay_options;
            replay_options.removes = table_ts_detail::TableRecordingOptions::Removes::Track;
            replay_options.partition_names =
                record_replay_frame_detail::column_names(partition_names.value());
            replay_options.removed_names =
                record_replay_frame_detail::column_names(removed_names.value());
            replay_options.date_key = date_key.value();
            replay_options.as_of_key = as_of_key.value();
            replay_options.frame_prefix = frame_prefix.value();
            const auto recorded_columns =
                table_ts_detail::recording_columns(layout, replay_options);
            std::vector<std::string> stored_names(layout.keys.size());
            for (std::size_t i = 0; i < recorded_columns.source.size(); ++i)
            {
                stored_names[recorded_columns.source[i]] = recorded_columns.names[i];
            }
            auto handle = std::make_unique<ReplayHandle>();
            handle->recording_layout = &layout;
            handle->has_windows = layout.ts_schema->contains_window();
            handle->source_names = std::move(stored_names);
            handle->as_of_named = !as_of_key.value().empty();
            handle->removes_named = !replay_options.removed_names.empty();
            handle->fq_key = fq_key;
            handle->as_of = config.as_of.value_or(MAX_DT);
            handle->start_time = now;
            handle->segmented = segmented;
            if (segmented)
            {
                // The marker claims the logical key. Segments are complete,
                // standalone frames and an absent next key is the natural end
                // of an interrupted or still-running recording.
                handle->next_segment = 0;
                static_cast<void>(
                    record_replay_frame_detail::load_next_replay_segment(*handle, gs));
            }
            else
            {
                record_replay_frame_detail::prepare_replay_segment(*handle, std::move(stored));
            }
            if (handle->history)
            {
                // Seed without publishing pre-start rows or inventing a start tick.
                restore_ts_checkpoint(erased.data_view(), capture_ts_checkpoint(handle->history->data_view()));
                handle->history.reset();
            }
            if (handle->row < frame_rows(handle->frame))
            {
                sched.schedule(record_replay_frame_detail::recorded_value_time(*handle, handle->row));
            }
            state.set(FrameReplayState{handle.release()});  // owned by node State until stop
        }

        static void eval(
            Scalar<"key", Str> key, TypeArg<"tp", TsVar<"O">, AutoResolve>,
            Scalar<"recordable_id", Str> recordable_id,
            Scalar<"partition_names", ScalarVar<"PN", HomogeneousTuple<Str>>> partition_names,
            Scalar<"removed_names", ScalarVar<"RN", HomogeneousTuple<Str>>>   removed_names,
            Scalar<"date_key", Str> date_key, Scalar<"as_of_key", Str> as_of_key,
            Scalar<"frame_prefix", Str> frame_prefix, Scalar<"model", Str>,
            State<FrameReplayState> state, NodeScheduler sched, GlobalStateView gs, DateTime now,
            Out<TsVar<"O">> out)
        {
            static_cast<void>(key);
            static_cast<void>(recordable_id);
            static_cast<void>(partition_names);
            static_cast<void>(removed_names);
            static_cast<void>(date_key);
            static_cast<void>(as_of_key);
            static_cast<void>(frame_prefix);
            auto              *handle = state.get().handle;
            const auto         rows = frame_rows(handle->frame);
            if (handle->row < rows && record_replay_frame_detail::recorded_value_time(*handle, handle->row) == now)
            {
                record_replay_frame_detail::apply_next_event(*handle, out);
            }
            if (handle->row >= rows && handle->segmented)
            {
                static_cast<void>(
                    record_replay_frame_detail::load_next_replay_segment(*handle, gs));
            }
            if (handle->frame.has_value() && handle->row < frame_rows(handle->frame))
            {
                sched.schedule(
                    record_replay_frame_detail::recorded_value_time(*handle, handle->row));
            }
        }

        static void stop(State<FrameReplayState> state)
        {
            std::unique_ptr<record_replay_frame_detail::ReplayHandle> handle{state.get().handle};
            state.set(FrameReplayState{});
        }
    };

    /**
     * ``compare`` — the backtesting comparison sink (the Q-compare ruling):
     * per tick, records whether ``lhs`` and ``rhs`` hold equal values into a
     * bitemporal ``equal`` frame written through the REGISTERED frame store
     * (P6) at stop, under ``fq.__compare__``. The store is the pluggable
     * seam, so this one implementation serves both the testing and the
     * frame backend.
     */
    struct compare_impl
    {
        static constexpr auto name = "compare";

        /** Guarded on exactly the backend ids this implementation serves
            (RFC 0025): backend selection is open, so an unrecognised or
            extension-owned identifier must produce the no-match wiring
            error — or an extension's own overload — never silently fall
            into the built-in frame compare. */
        /** Guarded on exactly this extension's backend id (RFC 0025): the
            in-memory compare — memory AND testing — is core's. */
        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            return record_replay::effective_backend_is(context, FRAME_BACKEND);
        }

        static auto defaults()
        {
            return std::tuple{arg<"recordable_id">(Str{}), arg<"model">(Str{})};
        }

        static void start(Scalar<"recordable_id", Str> recordable_id, Scalar<"model", Str>,
                          TraitsView traits, GlobalStateView gs, State<FrameRecorderState> state)
        {
            using record_replay_frame_detail::RecorderHandle;
            const auto config = table::config(gs);
            // Bitemporal plus one boolean: described directly rather than
            // through a converter, so there is one recorder in the tree.
            const std::vector<std::string> names{config.date_key, config.as_of_key, "value"};
            const std::vector<const ValueTypeMetaData *> metas{
                scalar_descriptor<DateTime>::value_meta(),
                scalar_descriptor<DateTime>::value_meta(), scalar_descriptor<Bool>::value_meta()};
            auto handle = std::make_unique<RecorderHandle>(RecorderHandle{
                TableRecorder{names, metas},
                record_replay::fq_recordable_id(traits, recordable_id.value()) + ".__compare__",
                {},
                false,
                ToTableMode::Tick});
            handle->fixed_as_of = config.as_of;  // run-fixed; eval reads the handle
            state.set(FrameRecorderState{handle.release()});  // owned by node State until stop
        }

        static void eval(In<"lhs", TsVar<"S">, InputValidity::Unchecked> lhs,
                         In<"rhs", TsVar<"S">, InputValidity::Unchecked> rhs,
                         Scalar<"recordable_id", Str>                    recordable_id,
                         Scalar<"model", Str>, State<FrameRecorderState> state,
                         GlobalStateView gs, DateTime now)
        {
            static_cast<void>(recordable_id);
            static_cast<void>(gs);
            const bool lhs_valid = lhs.valid();
            const bool rhs_valid = rhs.valid();
            if (!lhs_valid && !rhs_valid) { return; }  // simultaneous withdrawal has no values to compare
            const bool equal = lhs_valid && rhs_valid && lhs.value().equals(rhs.value());
            auto       *handle = state.get().handle;
            ++handle->compared;
            if (!equal) { ++handle->mismatches; }
            const auto  as_of  = handle->fixed_as_of.value_or(now);
            auto       &recorder = handle->recorder;
            const Value when{now};
            const Value as_of_value{as_of};
            const Value result{Bool{equal}};
            recorder.append_cell(0, when.view());
            recorder.append_cell(1, as_of_value.view());
            recorder.append_cell(2, result.view());
            recorder.end_row();
        }

        static void stop(State<FrameRecorderState> state, GlobalStateView gs)
        {
            std::unique_ptr<record_replay_frame_detail::RecorderHandle> handle{state.get().handle};
            state.set(FrameRecorderState{});
            if (handle == nullptr)
            {
                return;
            }
            store_write(gs, handle->fq_key, handle->recorder.finish());
            // The detailed rows above are this implementation's own business;
            // the cross-implementation contract is the neutral summary.
            record_replay::publish_comparison_summary(
                gs, handle->fq_key,
                record_replay::ComparisonSummary{handle->compared, handle->mismatches});
        }
    };

    /**
     * ``replay_const`` — const-evaluable (the const_fn ruling, P1). The
     * eager kernel reads the last recorded value from the frame store
     * (``recordable_id`` MUST be explicit — no graph traits exist outside a
     * graph, matching Python's eager-call contract); the wired form emits
     * the recovered value once at start, resolving the id through graph
     * traits like every other record/replay node.
     */
    struct replay_const_impl
    {
        static constexpr auto name = "replay_const";
        static constexpr bool replays_output_events = true;
        static constexpr bool schedule_on_start = true;

        static auto defaults()
        {
            return std::tuple{arg<"recordable_id">(Str{}), arg<"tm">(MAX_DT), arg<"model">(Str{})};
        }

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            return record_replay::effective_backend_is(context, FRAME_BACKEND);
        }

        static Value const_eval(const TSValueTypeMetaData *resolved_output,
                                OperatorCallContext        context)
        {
            const auto *key = context.scalar_as<Str>("key");
            const auto *recordable_id = context.scalar_as<Str>("recordable_id");
            const auto *tm = context.scalar_as<DateTime>("tm");
            if (recordable_id == nullptr || recordable_id->empty())
            {
                throw std::invalid_argument("replay_const: an explicit recordable_id is "
                                            "required for the eager (const) call");
            }
            const auto config = table::config(context.global_state);
            const auto fq_key = *recordable_id + "." + (key != nullptr ? *key : Str{});
            if (resolved_output->contains_window())
            {
                const auto history = record_replay_frame_detail::recorded_window_state(
                    context.global_state, fq_key, resolved_output, tm != nullptr ? *tm : MAX_DT);
                return history ? Value{history->view().value()} : Value{};
            }
            return replay_const_value(
                context.global_state, fq_key,
                resolved_output->value_schema, tm != nullptr ? *tm : MAX_DT,
                config.as_of.value_or(MAX_DT));
        }

        static void eval(Scalar<"key", Str> key, Scalar<"recordable_id", Str> recordable_id,
                         Scalar<"tm", DateTime> tm, Scalar<"model", Str>, TraitsView traits,
                         GlobalStateView gs, DateTime now, Out<TsVar<"O">> out)
        {
            const auto &erased = static_cast<const TSOutputView &>(out);
            const auto  cutoff = tm.value() == MAX_DT ? now : tm.value();
            const auto fq_key = record_replay::fq_recordable_id(traits, recordable_id.value()) + "." + key.value();
            if (erased.schema()->contains_window())
            {
                const auto history = record_replay_frame_detail::recorded_window_state(gs, fq_key, erased.schema(), cutoff);
                if (history)
                    reconcile_current_state(erased, history->data_view(), {TSCurrentReconcileScope::Full, true});
                return;
            }
            Value       value = replay_const_value(
                gs, fq_key,
                erased.schema()->value_schema, cutoff,
                table::config(gs).as_of.value_or(MAX_DT));
            if (value.has_value())
            {
                out.apply(value.view());
            }
        }
    };

    /** Register the data-frame record/replay backend overloads. */
    void register_record_replay_frame_operators();
}  // namespace hgraph::persistence

#endif  // HGRAPH_PERSISTENCE_RECORD_REPLAY_FRAME_IMPL_H
