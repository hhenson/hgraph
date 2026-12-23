#pragma once

#include <istream>
#include <optional>
#include <sstream>
#include <string>

namespace hgraph::detail
{
    /**
     * The release a ``tzdata.zi`` states on its first line, for example
     * ``# version 2026f``. Empty where that line states none.
     */
    [[nodiscard]] inline std::optional<std::string> read_tzdata_zi_version(std::istream &input)
    {
        std::string line;
        if (!std::getline(input, line)) { return std::nullopt; }

        std::istringstream fields{line};
        std::string        mark;
        std::string        word;
        std::string        version;
        // zic's makefile writes ``unknown`` where it does not know the release.
        if (fields >> mark >> word >> version && mark == "#" && word == "version" && version != "unknown")
        {
            return version;
        }
        return std::nullopt;
    }
}  // namespace hgraph::detail
