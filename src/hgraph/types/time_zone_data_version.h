#pragma once

#include <istream>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>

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

    /**
     * The zoneinfo directory in the target of an ``/etc/localtime`` link, as
     * date/tz takes it: ``/usr/share/zoneinfo`` for
     * ``/usr/share/zoneinfo/Asia/Dubai``. Empty where the target names none.
     */
    [[nodiscard]] inline std::optional<std::string> zone_directory_of(std::string_view link_target)
    {
        const auto name = link_target.find("zoneinfo");
        const auto end  = name == std::string_view::npos ? name : link_target.find('/', name);
        if (end == std::string_view::npos) { return std::nullopt; }
        return std::string{link_target.substr(0, end)};
    }
}  // namespace hgraph::detail
