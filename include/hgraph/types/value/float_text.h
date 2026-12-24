#ifndef HGRAPH_TYPES_VALUE_FLOAT_TEXT_H
#define HGRAPH_TYPES_VALUE_FLOAT_TEXT_H

#include <fmt/format.h>

#include <cmath>
#include <concepts>
#include <string>

namespace hgraph
{
    /** The text of a floating-point value: Python's ``repr``.
     *
     * SHORTEST ROUND-TRIP, not the stream default of six significant figures.
     * ``os << 1.0/3`` yields "0.333333", so every string built from a double
     * was silently truncated and the text could not be read back as the value
     * it came from (issue #831). fmt's default float formatting is the shortest
     * form that reads back exactly, which is also the rule Python's repr uses.
     *
     * The two spellings differ in two ways, measured across magnitudes from
     * 5e-324 to 1.8e308:
     *
     * - A float whose value is integral still has to LOOK like a float: "3"
     *   says nothing about the type, and "3.0" does.
     * - fmt writes the sign bit of a NaN, and Python does not. The bit says how
     *   the NaN was made, not what it is: x86 sets it for ``inf - inf``
     *   (hgraph#2281).
     */
    template <std::floating_point T>
    [[nodiscard]] std::string float_text(T value)
    {
        if (std::isnan(value)) { return "nan"; }
        std::string text = fmt::format("{}", value);
        if (std::isfinite(value) && text.find_first_of(".eE") == std::string::npos) { text += ".0"; }
        return text;
    }
}  // namespace hgraph

#endif  // HGRAPH_TYPES_VALUE_FLOAT_TEXT_H
