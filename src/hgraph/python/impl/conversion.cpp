#include "ts_child_delta.h"

#include <hgraph/manifest/released_forms.h>
#include <hgraph/python/bridge_state.h>
#include <hgraph/python/conversion.h>
#include <hgraph/python/native_scalar_registration.h>
#include <hgraph/python/released_reading.h>

#include <hgraph/types/metadata/value_type_meta_data.h>
#include <hgraph/types/time_series/ts_data/ops.h>
#include <hgraph/types/metadata/ts_value_type_meta_data.h>
#include <hgraph/util/scope.h>

#include <stdexcept>
#include <utility>

namespace hgraph::python_bridge
{
    namespace
    {
        thread_local bool g_exporting_output_delta = false;
        thread_local ReleasedReadingScope *g_released_reading = nullptr;
        // Every conversion entry point is in this unit, so linking any of
        // them links this initializer and, through it, the provider table
        // (``python_ops.cpp``). That is what makes the conversions active in
        // a standalone ``python-user-nodes`` build, where no module
        // initializer runs and a static archive keeps only the units
        // something names (RFC 0035, "Registered whenever, before the first
        // conversion"; ``tests/cpp/test_python_user_nodes_conversion.cpp``).
        // The module's explicit registration is idempotent.
        [[maybe_unused]] const bool python_ops_registered_at_load = [] {
            register_python_ops();
            return true;
        }();
    }  // namespace

    ReleasedReadingScope::ReleasedReadingScope(bool released) noexcept
        : enclosing_(std::exchange(g_released_reading, this)), released_(released)
    {
    }

    ReleasedReadingScope::~ReleasedReadingScope() { g_released_reading = enclosing_; }

    bool read_as_released() noexcept
    {
        // A Python object that a scalar keeps is read when it is signed.
        if (g_released_reading == nullptr) { return manifest::sign_as_released(); }
        g_released_reading->differs_ = true;
        return g_released_reading->released_;
    }

    bool read_duration_as_released(std::int64_t present, std::int64_t released)
    {
        if (g_released_reading != nullptr) { g_released_reading->durations_.emplace_back(present, released); }
        return read_as_released();
    }

    nb::object take(PyNewRef result)
    {
        if (result.ptr == nullptr)
        {
            if (PyErr_Occurred() != nullptr) { throw nb::python_error(); }
            throw std::logic_error("a Python conversion slot returned no object and no error");
        }
        return nb::steal(nb::handle{result.ptr});
    }

    nb::object to_python(const ValueOps &ops, const void *memory)
    {
        if (ops.to_python_impl == nullptr)
        {
            throw std::logic_error("ValueOps::to_python is not available for this value type");
        }
        return take(ops.to_python_impl(ops.context, memory));
    }

    void from_python(const ValueOps &ops, const ValueTypeRef &binding, void *memory, nb::handle source)
    {
        if (ops.from_python_impl == nullptr)
        {
            throw std::logic_error("ValueOps::from_python is not available for this value type");
        }
        ops.from_python_impl(ops.context, binding, memory, borrow(source));
    }

    bool can_to_python_buffer(const ValueOps &ops, const ValueTypeRef &binding) noexcept
    {
        return binding.schema() != nullptr && binding.schema()->is_buffer_compatible() &&
               ops.to_python_buffer_impl != nullptr;
    }

    nb::object to_python_buffer(const ValueOps &ops, const ValueTypeRef &binding, const ValueArraySource &source)
    {
        if (!can_to_python_buffer(ops, binding))
        {
            throw std::logic_error("ValueOps::to_python_buffer is not available for this value type");
        }
        if (source.element_at == nullptr && source.first.size + source.second.size != source.size)
        {
            throw std::logic_error("ValueOps::to_python_buffer requires an element accessor or complete spans");
        }
        return take(ops.to_python_buffer_impl(ops.context, binding, source));
    }

    nb::object to_python(const ValueView &view)
    {
        if (!view.valid()) { throw std::runtime_error("ValueView::to_python requires a non-empty view"); }
        return to_python(view.binding(), view.data());
    }

    void from_python(const ValueView &view, nb::handle source)
    {
        if (!view.valid()) { throw std::runtime_error("ValueView::from_python requires a non-empty view"); }
        if (source.is_none())
        {
            throw std::invalid_argument("ValueView::from_python cannot reset a view from None");
        }
        const auto bound = view.binding();
        from_python(bound, view.mutable_data(), source);
    }

    void assign_from_python(const ValueView &view, nb::handle source)
    {
        if (!view.valid()) { throw std::logic_error("ValueView::assign_from_python on invalid view"); }
        if (!view.writable_payload())
        {
            throw std::logic_error("ValueView::assign_from_python requires writable storage");
        }
        const auto bound = view.type();
        from_python(bound, const_cast<void *>(view.data()), source);
    }

    nb::object to_python(const Value &value)
    {
        if (!value.has_value()) { return nb::none(); }
        return to_python(value.view());
    }

    void from_python(Value &value, nb::handle source)
    {
        if (source.is_none())
        {
            value.reset();
            return;
        }
        if (!value.binding()) { throw std::logic_error("Value::from_python requires a schema-bound Value"); }
        // ``Value{bound}`` allocates the owning representation, which is not
        // ``bound``'s when that is a graph-local binding: convert through the
        // allocated destination's own binding.
        Value      replacement{value.binding()};
        const auto allocated = replacement.binding();
        from_python(allocated, const_cast<void *>(replacement.view().data()), source);
        value = std::move(replacement);
    }

    nb::object value_to_python(const TSDataView &view)
    {
        const auto &table = view.ops();
        if (!table.has_current_value_impl(table.context, view.data())) { return nb::none(); }
        return take(table.to_python_impl(table.context, view.data()));
    }

    nb::object current_value_to_python(const TSDataOps &ops, const void *memory, ValueForm form)
    {
        if (!ops.has_current_value_impl(ops.context, memory)) { return nb::none(); }
        if (form == ValueForm::Delta && ops.value_as_delta_to_python_impl != nullptr)
        {
            return take(ops.value_as_delta_to_python_impl(ops.context, memory));
        }
        return take(ops.to_python_impl(ops.context, memory));
    }

    nb::object value_as_delta_to_python(const TSDataView &view)
    {
        return current_value_to_python(view.ops(), view.data(), ValueForm::Delta);
    }

    nb::object sampled_endpoint_delta_to_python(const TSDataView &view)
    {
        nb::object delta = value_as_delta_to_python(view);
        return delta.is_none() ? value_to_python(view) : delta;
    }

    nb::object delta_value_to_python(const TSDataView &view, DateTime evaluation_time)
    {
        const auto &table = view.ops();
        if (!view.modified(evaluation_time)) { return nb::none(); }
        return take(table.delta_to_python_impl(table.context, view.data(), evaluation_time));
    }

    void require_null_admitted(const ValueTypeMetaData *value_schema, nb::handle source)
    {
        const nb::object &null = null_sentinel_slot();
        if (!null.is_valid() || !source.is(null)) { return; }
        if (value_schema != nullptr && value_schema->is_optional()) { return; }
        // Raised as a Python error, so that one from a node's result is the
        // cause of the node's failure as one the node raised would be.
        PyErr_SetString(PyExc_TypeError,
                        "Null is the unset value of a TS[Optional[...]]: a time series of any other value has "
                        "no tick for it. Return None for no tick.");
        throw nb::python_error();
    }

    bool from_python(TSDataMutationView &view, nb::handle source)
    {
        if (source.is_none()) { return false; }
        const auto &table          = view.ops();
        const bool  newly_modified = table.from_python_impl(table.context, view.mutable_data(), borrow(source),
                                                            view.current_mutation_time());
        if (newly_modified) { view.record_reported_modification(); }
        return newly_modified;
    }

    nb::object value_to_python(const TSInputView &view)
    {
        const auto &data = view.data_view();
        return data.valid() ? value_to_python(data) : nb::none();
    }

    bool exporting_output_delta() noexcept { return g_exporting_output_delta; }

    nb::object delta_value_to_python(const TSOutputView &view)
    {
        if (!view.modified()) { return nb::none(); }
        const bool previous = std::exchange(g_exporting_output_delta, true);
        const auto restore  = make_scope_exit([&] noexcept { g_exporting_output_delta = previous; });
        // ``view.modified()`` already checked the output stamp and forwarding
        // validity; dispatch directly through the endpoint's erased delta op so
        // live ticks do not re-scan sparse producers via ``TSDataView::modified()``.
        const auto &data  = view.data_view();
        const auto &table = data.ops();
        return take(table.delta_to_python_impl(table.context, data.data(), view.evaluation_time()));
    }

    nb::object delta_value_to_python(const TSInputView &view)
    {
        const auto *view_schema = view.schema();
        const bool  is_signal   = view_schema != nullptr && view_schema->kind == TSTypeKind::SIGNAL;
        // A SIGNAL is the output it observes (TS-18): apply output observation
        // semantics so aggregate deltas omit follower-only keyed removals while
        // preserving sampled-bind whole-value delta export below.
        const bool previous = std::exchange(g_exporting_output_delta, is_signal);
        const auto restore  = make_scope_exit([&] noexcept { g_exporting_output_delta = previous; });

        const auto data = view.input_data_view();
        if (!data.valid()) { return nb::none(); }

        if (is_signal && !view.modified())
        {
            return nb::none();
        }

        // Sampled target rebinds carry the modification on the input link,
        // not on the already-valid target. In that case the input delta is
        // the target's current value, exported by the target TSData strategy
        // in the form a delta has (RFC 0050).
        // A position inside a sampled collection is part of the collection's
        // sample. Its value in the form a delta has is its delta, and a
        // window there has no update (TYPE-11, hgraph#2240). A followed link
        // keeps its own delta, removals included, unless the sample gives no
        // update for a valid endpoint.
        // The endpoint's ``sample_has_delta`` selects a window's read without
        // exporting the value first, so one read exports it once.
        const auto &endpoint = view.data_view();
        const bool sampled_without_delta =
            endpoint.valid() && !endpoint.ops().sample_has_delta && endpoint.has_current_value();
        if (view.sampled_through_ancestor())
        {
            if (view.inherited_sampled_transition())
            {
                auto delta = sampled_move_delta_to_python(view.sampled_move());
                return delta.is_valid() ? delta : nb::none();
            }
            if (!data.ops().is_target_link) { return value_as_delta_to_python(data); }
            if (sampled_without_delta) { return nb::none(); }
        }
        else if (view.delta_is_sampled_rebind())
        {
            // The view's own link sampled. A window has no value in the form
            // a delta has. Bound directly, it keeps its value; a collection
            // member reads its arrival, as its collection's delta and the
            // native read do (hgraph#2248).
            if (sampled_without_delta)
            {
                return view.is_collection_position() ? delta_value_to_python(endpoint, view.evaluation_time())
                                                     : value_to_python(endpoint);
            }
            if (!data.ops().is_target_link) { return sampled_endpoint_delta_to_python(data); }
        }

        nb::object delta = delta_value_to_python(data, view.evaluation_time());
        if (!delta.is_none()) { return delta; }

        if (view_schema != nullptr && view_schema->kind == TSTypeKind::TS && view.modified())
        {
            return value_as_delta_to_python(data);
        }
        // A SIGNAL bound to a forwarding link that did not tick in this cycle
        // is modified by a sampled bind (a new switch_ branch, a reload, a new
        // map_ key): its delta is the followed output's current value, as for
        // a plain input. It is read after the link's own delta so a same-cycle
        // move keeps that transition, and a cleared window still has none.
        if (is_signal && view.modified() && view.delta_is_sampled_rebind())
        {
            return sampled_endpoint_delta_to_python(data);
        }
        return nb::none();
    }
}  // namespace hgraph::python_bridge
