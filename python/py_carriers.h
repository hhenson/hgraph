/**
 * Cross-TU carrier structs of the Python bridge: the small handle/value
 * types handed to and from Python (type handles, ports, patterns, node and
 * graph-fn records, senders, service descriptors). Promoted out of
 * module.cpp's anonymous namespace: nanobind identifies bound types by
 * std::type_index, so any type crossing a translation-unit boundary MUST
 * have external linkage (an anonymous-namespace duplicate would register as
 * a different type at runtime).
 */
#ifndef HGRAPH_PYTHON_PY_CARRIERS_H
#define HGRAPH_PYTHON_PY_CARRIERS_H

#include "module_internal.h"

#include <atomic>

#include <hgraph/lib/std/std_operators.h>
#include <hgraph/types/type_carrier.h>
#include <hgraph/types/time_series/ts_output/alternative.h>
#include <hgraph/types/wired_fn.h>
#include <hgraph/lib/std/component.h>
#include <hgraph/types/time_series/ts_delta.h>
#include <hgraph/lib/std/operators/arithmetic.h>
#include <hgraph/lib/std/operators/comparison.h>
#include <hgraph/lib/std/operators/control.h>
#include <hgraph/lib/std/operators/json.h>
#include <hgraph/lib/std/operators/impl/io_impl.h>   // io_write_slot (sys.stdout routing)
#include <hgraph/lib/std/operators/impl/table_impl.h>   // table config, table_column_type_name
#include <hgraph/runtime/logger.h>       // log::reset_logger (test support)
#include <hgraph/runtime/node_error.h>   // node_error_ts_meta (exception_time_series)
#include <hgraph/types/value/json_codec.h>          // to_json_string / from_json_string (builders)
#include <hgraph/types/context_wiring.h>
#include <hgraph/types/service_runtime.h>
#include <hgraph/lib/std/operators/higher_order.h>
#include <hgraph/lib/std/operators/impl/higher_order_impl.h>
#include <hgraph/lib/std/operators/convert_target.h>
#include <hgraph/lib/testing/record_replay.h>
#include <hgraph/runtime/push_source_node.h>
#include <hgraph/runtime/runtime.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/operator_dispatch.h>
#include <hgraph/types/record_replay.h>
#include <hgraph/types/registry_reset.h>
#include <hgraph/util/scope.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/value/specialized_views.h>
#include <hgraph/types/value/value_builder.h>
#include <hgraph/manifest/released_forms.h>
#include <hgraph/python/chrono.h>
#include <hgraph/python/released_reading.h>

#include <nanobind/nanobind.h>
#include <nanobind/stl/optional.h>
#include <nanobind/stl/unique_ptr.h>
#include <nanobind/stl/string.h>
#include <nanobind/stl/vector.h>

#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace hgraph::python_bridge
{
    // ---------------------------------------------------------------
    // Wiring surface
    // ---------------------------------------------------------------

    struct PyTsType
    {
        const TSValueTypeMetaData *meta{nullptr};
    };

    struct PyValueType
    {
        const ValueTypeMetaData *meta{nullptr};
    };

    struct PyScalarPattern
    {
        ScalarPattern pattern{};
    };

    struct PySizePattern
    {
        bool        variable{false};
        std::string name{};
        std::size_t value{0};
    };

    struct PyTypePattern
    {
        TypePattern pattern{};
    };

    /** A ``type[...]`` parameter of a Python overload (RFC 0033): the carried
        pattern, its form and an optional deferred default, as one
        ``ParamPattern`` of kind ``TypeArg``. */
    struct PyTypeArgPattern
    {
        ParamPattern param{};
    };

    struct PyWiredFn
    {
        WiredFn fn{};
    };

    struct PyNodeRecord;

    /** The user-node callable scalar (immortal record; identity by pointer). */
    struct PyNodeRef
    {
        const PyNodeRecord *record{nullptr};
        friend bool operator==(const PyNodeRef &, const PyNodeRef &) noexcept = default;
    };

    struct PyNodeHandle
    {
        const PyNodeRecord *record{nullptr};
    };

    /**
     * The python push-source sender: the slot is filled by the node's
     * on_start (graph thread); python threads convert and send through it.
     * shared_ptr is sanctioned here - this IS the cross-thread boundary.
     */
    struct PySenderSlot
    {
        PushSourceSender           sender{};
        const TSValueTypeMetaData *schema{nullptr};
        const ValueTypeMetaData   *sender_value_schema{nullptr};
        const TypeRealizationSnapshot *type_realization{nullptr};
        std::atomic_bool           started_once{false};
    };

    struct PySender
    {
        std::shared_ptr<PySenderSlot> slot;

        [[nodiscard]] bool send(nb::handle object) const
        {
            if (slot == nullptr || !slot->sender.valid())
            {
                if (slot != nullptr && slot->started_once.load(std::memory_order_acquire))
                {
                    return false;
                }
                throw std::logic_error("push sender is not started yet (the graph must be running)");
            }
            TypeRealizationScope realization_scope{slot->type_realization};
            Value value = slot->sender_value_schema != nullptr
                              ? py_to_value_as(object, slot->sender_value_schema)
                              : py_to_delta(object, slot->schema);
            // ``{"p": None}`` ticks nothing, so there is nothing to queue.
            if (slot->sender_value_schema == nullptr && !value.has_value()) { return true; }
            nb::gil_scoped_release release;
            return slot->sender.send_blocking(std::move(value));
        }
    };

    /** An opaque pre-converted scalar Value (e.g. the user-node scalars list). */
    struct PyServiceDesc
    {
        const RuntimeServiceDescriptor *descriptor{nullptr};
    };

    struct PyScalarValue
    {
        Value value{};
        /** What 0.9.41 read of ``value`` another way (hgraph#2650). */
        manifest::ReleasedForms released{};
    };

    /** Reads scalars of one wiring call, and what 0.9.41 read of them. */
    class ReleasedReader
    {
      public:
        [[nodiscard]] Value read(nb::handle source)
        {
            return read_with([&] { return py_to_value(source); });
        }

        /** ``convert`` runs again as 0.9.41 did where the two readings differ. */
        template <class Convert>
        [[nodiscard]] Value read_with(Convert &&convert)
        {
            const ReleasedReadingScope reading{false};
            Value value = convert();
            if (reading.differs())
            {
                const auto form = [](const Value &read) {
                    return read.has_value() ? manifest::ReleasedForms::signed_form(read.view())
                                            : std::optional<std::string>{};
                };
                const auto present = form(value);
                const ReleasedReadingScope again{true};
                forms_.add(value.schema(), present, form(convert()));
                durations_.insert(durations_.end(), reading.durations().begin(), reading.durations().end());
            }
            return value;
        }

        void merge(const manifest::ReleasedForms &forms) { forms_.merge(forms); }

        void duration(std::int64_t present, std::int64_t released) { durations_.emplace_back(present, released); }

        [[nodiscard]] bool differs() const noexcept { return !forms_.empty() || !durations_.empty(); }
        /** A scalar beside one that differs: a part of it that looks like a
            part of the other is left alone. */
        void same(const ValueView &value) { forms_.add(value, value); }

        [[nodiscard]] manifest::ReleasedForms finish()
        {
            // Last, so that a duration which is a scalar of its own is known
            // exactly. Any other can come back from Python code that took it
            // out of the scalar it was read in.
            for (const auto &[present, released] : durations_) { forms_.add_duration(present, released); }
            return std::move(forms_);
        }

      private:
        manifest::ReleasedForms                            forms_{};
        std::vector<std::pair<std::int64_t, std::int64_t>> durations_{};
    };

    // ---------------------------------------------------------------
    // Python graph callables as WiredFn values (Howard's ruling: the
    // type-erased context+ops pattern, so Python and C++ backends coexist;
    // identity = the user function object).
    // ---------------------------------------------------------------

    /** The python DSL's wiring-time resolution window onto the C++
        type/pattern machinery (bound as ``ResolutionScope``). */
    struct PyResolutionScope
    {
        ResolutionMap map{};
    };

    struct PyGraphFnRecord
    {
        nb::object                    wrapper;   ///< package-side: wrapper(borrowed_wiring, ports) -> port|None
        nb::object                    user_fn;   ///< semantic callable exposed to requires/resolvers
        nb::object                    identity;  ///< registry identity anchor + keepalive
        std::string                   diagnostic_label;
        std::vector<std::string>      name_storage;
        std::vector<std::string_view> names;
        std::vector<const TSValueTypeMetaData *> input_schemas;
        std::vector<std::optional<TypePattern>> input_patterns;
        std::optional<TypePattern>      output_pattern;
        std::size_t                   arity{0};
        bool                          has_output{true};
        /** The annotated output schema, when known (mesh_ needs the element
            type ahead of compilation). Null = resolve at compile. */
        const TSValueTypeMetaData    *output_schema{nullptr};
        /** Most recent schema-specific compile result. Overload resolution
            probes are immediately followed by competing output-mode checks,
            so one entry removes duplicate compilation without treating a
            generic callable's output as globally fixed. */
        mutable std::vector<const TSValueTypeMetaData *> last_compiled_inputs;
        mutable std::optional<const TSValueTypeMetaData *> last_compiled_output_schema;
        mutable std::uint64_t                              last_compiled_generation{0};
        mutable std::optional<CompiledSubGraph>             retained_compilation;
        mutable WiringOptions                               retained_compilation_options{};
        mutable std::uint64_t                               retained_compilation_wiring{0};
        /** Identity of the root wiring the compilation belongs to. */
        mutable std::uint64_t                               retained_compilation_root{0};
        /** The use it was made for wired the graph inline: it names the output
            schema of later uses, and none of them may take it. */
        mutable bool                                        retained_compilation_spent{false};
        mutable std::string                                 retained_compilation_component;
    };

    struct PyPort
    {
        WiringPortRef ref{};
    };

    struct PyRun;

    struct PySwitchCases
    {
        stdlib::SwitchCases cases{};
    };

    struct PyDispatchCases
    {
        stdlib::DispatchCases cases{};
    };

    /** hgraph's feedback: an unbound source port bound later to close a cycle. */
    struct PyFeedback
    {
        Wiring                    *wiring{nullptr};
        WiringPortRef              delegate{};
        const TSValueTypeMetaData *schema{nullptr};
        bool                       bound{false};
    };

    /** Python carrier for the C++ wiring-core delayed binding handle. */
    struct PyDelayedBinding
    {
        ErasedDelayedBindingWiringPort binding{};
    };

    struct PyNodeRecord
    {
        nb::object fn;
        std::string recordable_id{};
    };
}  // namespace hgraph::python_bridge

template <>
struct std::hash<hgraph::python_bridge::PyNodeRef>
{
    [[nodiscard]] std::size_t operator()(const hgraph::python_bridge::PyNodeRef &ref) const noexcept
    {
        return std::hash<const void *>{}(ref.record);
    }
};

namespace hgraph::static_schema_detail
{
    using python_bridge::PyNodeRef;

    template <>
    struct scalar_name<PyNodeRef>
    {
        static constexpr std::string_view value{"py_node_ref"};
    };

}  // namespace hgraph::static_schema_detail

#endif  // HGRAPH_PYTHON_PY_CARRIERS_H
