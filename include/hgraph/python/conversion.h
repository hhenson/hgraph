#ifndef HGRAPH_PYTHON_CONVERSION_H
#define HGRAPH_PYTHON_CONVERSION_H

#include <hgraph/config.h>

#if HGRAPH_ENABLE_PYTHON_USER_NODES

#include <hgraph/hgraph_export.h>
#include <hgraph/types/python_object.h>
#include <hgraph/types/time_series/ts_data/base_view.h>
#include <hgraph/types/time_series/ts_data/ops.h>
#include <hgraph/types/time_series/ts_input/base_view.h>
#include <hgraph/types/time_series/ts_output.h>
#include <hgraph/types/value/value.h>
#include <hgraph/types/value/value_ops.h>
#include <hgraph/types/value/value_view.h>
#include <hgraph/util/date_time.h>

#include <nanobind/nanobind.h>
// Every Python-aware unit must see the same std::string caster: an inline
// instantiation without it (the generic bound-class caster) can win the link
// for the whole library and every str crossing then fails with a bad cast.
#include <nanobind/stl/string.h>

/**
 * Value / TSData / TSInput <-> Python through the type-erased slots (RFC
 * 0035). The type layer's slots are typed on the opaque ``PyRef`` /
 * ``PyNewRef``; this header is the one place that converts between them
 * and nanobind, and it carries the former ``ValueOps::to_python``,
 * ``ValueView::to_python``, ``TSDataView::value_to_python`` ... members as
 * free functions so the type layer needs no Python member at all.
 */
namespace hgraph
{
    // The alias the type layer's guarded conversion bodies used from
    // value_ops.h; it moves out with them, family by family.
    namespace nb = nanobind;
}

namespace hgraph::python_bridge
{
    namespace nb = nanobind;

    // -- opaque reference helpers ------------------------------------------
    [[nodiscard]] inline PyRef borrow(nb::handle source) noexcept { return PyRef{source.ptr()}; }
    [[nodiscard]] inline nb::handle handle_of(PyRef source) noexcept { return nb::handle{source.ptr}; }
    /** Hand a new reference across a slot boundary. */
    [[nodiscard]] inline PyNewRef give(nb::object object) noexcept { return PyNewRef{object.release().ptr()}; }
    /** Receive a new reference from a slot; a null result propagates any pending Python error, or throws std::logic_error. */
    [[nodiscard]] HGRAPH_EXPORT nb::object take(PyNewRef result);

    // -- slot adapters ---------------------------------------------------------
    // Wrap a nanobind-typed implementation as an opaque slot so a family's
    // conversion body keeps its ``nb::object`` / ``nb::handle`` signature
    // while it still lives beside its storage (the bodies move to bridge
    // units family by family; see the RFC's implementation plan).
    template <auto Fn>
    PyNewRef to_python_slot(const void *context, const void *memory)
    {
        return give(Fn(context, memory));
    }
    template <auto Fn>
    void from_python_slot(const void *context, const ValueTypeRef &binding, void *memory, PyRef source)
    {
        Fn(context, binding, memory, handle_of(source));
    }
    template <auto Fn>
    PyNewRef to_python_buffer_slot(const void *context, const ValueTypeRef &binding, const ValueArraySource &source)
    {
        return give(Fn(context, binding, source));
    }
    template <auto Fn>
    bool ts_from_python_slot(const void *context, void *memory, PyRef source, DateTime modified_time)
    {
        return Fn(context, memory, handle_of(source), modified_time);
    }
    template <auto Fn>
    PyNewRef ts_delta_to_python_slot(const void *context, const void *memory, DateTime evaluation_time)
    {
        return give(Fn(context, memory, evaluation_time));
    }
    template <auto Fn>
    bool ts_requires_authored_slot(TSRoleTypeRef type, PyRef source)
    {
        return Fn(type, handle_of(source));
    }
    template <auto Fn>
    Value ts_delta_from_python_slot(TSRoleTypeRef type, PyRef source, bool authored)
    {
        return Fn(type, handle_of(source), authored);
    }
    template <auto Fn>
    void ts_apply_result_slot(const TSOutputView &output, PyRef result)
    {
        Fn(output, handle_of(result));
    }

    // -- value conversions -----------------------------------------------------
    /** The binding's ``to_python`` slot over ``memory``; throws when the type has none. */
    [[nodiscard]] HGRAPH_EXPORT nb::object to_python(const ValueOps &ops, const void *memory);
    [[nodiscard]] inline nb::object to_python(const ValueTypeRef &binding, const void *memory)
    {
        return to_python(binding.ops_ref(), memory);
    }
    HGRAPH_EXPORT void from_python(const ValueOps &ops, const ValueTypeRef &binding, void *memory, nb::handle source);
    inline void from_python(const ValueTypeRef &binding, void *memory, nb::handle source)
    {
        from_python(binding.ops_ref(), binding, memory, source);
    }
    [[nodiscard]] HGRAPH_EXPORT bool can_to_python_buffer(const ValueOps &ops, const ValueTypeRef &binding) noexcept;
    [[nodiscard]] HGRAPH_EXPORT nb::object to_python_buffer(const ValueOps &ops, const ValueTypeRef &binding,
                                                            const ValueArraySource &source);

    /** ``ValueView::to_python``: requires a non-empty view. */
    [[nodiscard]] HGRAPH_EXPORT nb::object to_python(const ValueView &view);
    /** ``ValueView::from_python``: a mutation-protocol write into a non-empty view; ``None`` is refused. */
    HGRAPH_EXPORT void from_python(const ValueView &view, nb::handle source);
    /**
     * ``ValueView::assign_from_python``: a LIFECYCLE-level write like
     * ``copy_assign`` -- it requires writable storage but not the mutation
     * protocol, so compact (immutable-API) containers construct through it.
     */
    HGRAPH_EXPORT void assign_from_python(const ValueView &view, nb::handle source);
    /** ``Value::to_python``: ``None`` for an empty value. */
    [[nodiscard]] HGRAPH_EXPORT nb::object to_python(const Value &value);
    /** ``Value::from_python``: ``None`` resets; otherwise a schema-bound replacement. */
    HGRAPH_EXPORT void from_python(Value &value, nb::handle source);

    // -- time-series conversions ----------------------------------------------
    /**
     * Export the current value through the live representation's erased
     * TSDataOps. Structural implementations recurse through child TSDataOps
     * and produce the complete public Python shape; callers never switch on
     * TSTypeKind and rebuild it.
     */
    [[nodiscard]] HGRAPH_EXPORT nb::object value_to_python(const TSDataView &view);
    /** Export the delta for ``evaluation_time`` the same way; ``None`` when unchanged. */
    [[nodiscard]] HGRAPH_EXPORT nb::object delta_value_to_python(const TSDataView &view, DateTime evaluation_time);
    /** Apply a Python object through the binding's erased conversion; true when newly modified. */
    [[nodiscard]] HGRAPH_EXPORT bool from_python(TSDataMutationView &view, nb::handle source);
    [[nodiscard]] inline bool from_python(TSDataMutationView &&view, nb::handle source)
    {
        return from_python(view, source);
    }
    /**
     * The form a current value is exported in (RFC 0050). The two differ for
     * a value that holds nothing: ``None`` as a value, ``Null`` as a delta.
     */
    enum class ValueForm : std::uint8_t { Value, Delta };

    /**
     * The current value of the endpoint that ``ops`` describes at ``memory``,
     * in ``form``; ``None`` when it has none. A structural strategy exports
     * each child through this, so that the form asked of an aggregate is the
     * form each child is given in. An endpoint with no delta form of its own
     * gives its value, the two being one. In the delta form ``None`` is no
     * update: a sampled window gives it, and the aggregate leaves that child
     * out (TYPE-11, hgraph#2240).
     */
    [[nodiscard]] HGRAPH_EXPORT nb::object current_value_to_python(const TSDataOps &ops, const void *memory,
                                                                   ValueForm form);

    /**
     * The current value of ``view`` in the form a delta of it has (RFC 0050),
     * for where a bound input's delta is its target's current value: a
     * sampled rebind. Dispatches through the endpoint's
     * ``value_as_delta_to_python_impl``; an endpoint that installs none gives
     * its value, the two forms being one. ``None`` when there is no value,
     * and for a window, whose sample has no delta.
     */
    [[nodiscard]] HGRAPH_EXPORT nb::object value_as_delta_to_python(const TSDataView &view);

    /**
     * RFC 0050: ``Null`` is the unset state of an ``Optional[T]`` value, and a
     * time series of any other value has no tick for it. Raises ``TypeError``
     * when ``source`` is ``Null`` and ``value_schema`` is no ``Optional``.
     */
    HGRAPH_EXPORT void require_null_admitted(const ValueTypeMetaData *value_schema, nb::handle source);

    /** Export an input's current value through the resolved endpoint's erased TSDataOps. */
    [[nodiscard]] HGRAPH_EXPORT nb::object value_to_python(const TSInputView &view);
    /** Export an input's delta, preserving the sampled-rebind semantics TSInputView owns. */
    [[nodiscard]] HGRAPH_EXPORT nb::object delta_value_to_python(const TSInputView &view);
    /** Export an output's delta, suppressing withdrawn forwarding outputs (TS-7, TS-17). */
    [[nodiscard]] HGRAPH_EXPORT nb::object delta_value_to_python(const TSOutputView &view);
}  // namespace hgraph::python_bridge

#endif  // HGRAPH_ENABLE_PYTHON_USER_NODES
#endif  // HGRAPH_PYTHON_CONVERSION_H
