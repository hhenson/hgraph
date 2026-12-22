#ifndef HGRAPH_PYTHON_IMPL_PYTHON_OPS_FAMILIES_H
#define HGRAPH_PYTHON_IMPL_PYTHON_OPS_FAMILIES_H

#include <hgraph/types/python_ops.h>

#include <nanobind/nanobind.h>

/**
 * The per-family fillers of the bridge's ``PythonOps`` table (RFC 0035).
 * ``python_ops.cpp`` builds the one table and calls each family's unit to
 * fill its section; a family's conversion bodies live in that unit beside
 * nothing but the public storage API they read.
 */
namespace hgraph::python_bridge
{
    void fill_compact_container_conversions(PythonOps::Compact &section) noexcept;
    void fill_mutable_container_conversions(PythonOps::Mutable &section) noexcept;
    void fill_realized_conversions(PythonOps::Realized &section) noexcept;
    void fill_ts_data_conversions(PythonOps::TSData &section) noexcept;
    void fill_structured_ts_data_conversions(PythonOps::TSData &section) noexcept;
    void fill_ts_input_conversions(PythonOps::TSData &section) noexcept;
    void fill_retained_conversions(PythonOps::Retained &section) noexcept;

    /** Text and bytes are one value. CPython also counts them as sequences,
        so a conversion that fills fields by position has to refuse them. */
    [[nodiscard]] inline bool is_python_text_or_bytes(nanobind::handle source) noexcept
    {
        return PyUnicode_Check(source.ptr()) != 0 || PyBytes_Check(source.ptr()) != 0 || PyByteArray_Check(source.ptr()) != 0;
    }
}  // namespace hgraph::python_bridge

#endif  // HGRAPH_PYTHON_IMPL_PYTHON_OPS_FAMILIES_H
