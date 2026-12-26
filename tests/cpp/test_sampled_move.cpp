// What an input reports for a growing list of sets when it moves to another
// producer in the cycle in which the old producer resizes that list. The input
// showed the list as it was before the cycle.

#include "../../src/hgraph/types/time_series/detail/sampled_move.h"

#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/types/static_node.h>

#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <sstream>
#include <string>
#include <vector>

namespace
{
    using namespace hgraph;
    using namespace hgraph::testing;

    using SetLists = TSD<Int, TSL<TSS<Int>>>;

    // Edits the list under key 7, one word at a time: ``#2`` resizes it to two
    // positions, ``0+12`` adds 1 and 2 at position 0, ``0-1`` removes 1 there.
    struct EditSetList
    {
        static constexpr auto name = "sampled_move_edit_set_list";
        static void eval(In<"edits", TS<Str>> edits, Out<SetLists> out)
        {
            const Str text{edits.value()};
            std::istringstream words{text};
            const auto list = out[Int{7}];
            for (std::string word; words >> word;)
            {
                if (word[0] == '#')
                {
                    list.resize(static_cast<std::size_t>(word[1] - '0'));
                    continue;
                }
                const auto position = static_cast<std::size_t>(word[0] - '0');
                if (position >= list.size()) { list.resize(position + 1); }
                for (const char digit : word.substr(2))
                {
                    if (word[1] == '+') { static_cast<void>(list[position].add(Int{digit - '0'})); }
                    else { static_cast<void>(list[position].remove(Int{digit - '0'})); }
                }
            }
        }
    };

    template <typename Members>
    Str digits(const Members &members)
    {
        Str result;
        for (const auto &member : members)
        {
            if constexpr (std::is_same_v<std::decay_t<decltype(member)>, Int>) { result += std::to_string(member); }
            else { result += std::to_string(member.template checked_as<Int>()); }
        }
        std::ranges::sort(result);
        return result;
    }

    struct ReplaySetLists
    {
        static constexpr auto name = "sampled_move_replay_set_lists";
        static void eval(In<"live", SetLists> live, Out<SetLists> out)
        {
            apply_delta(out.base(), capture_delta(live.base()).view());
        }
    };

    // For each position its members, and its change; then the copy's members.
    struct ShowSetLists
    {
        static constexpr auto name = "sampled_move_show_set_lists";
        static void eval(In<"live", SetLists> live, In<"copy", SetLists> copy, Out<TS<Str>> out)
        {
            Str result;
            const auto list = live[Int{7}];
            for (std::size_t index = 0; index < list.size(); ++index)
            {
                const auto child = list[index];
                result += (index == 0 ? "" : " ") + digits(child.values()) + "(+" + digits(child.added()) + "-" +
                          digits(child.removed()) + ")";
            }
            result += " copy";
            const auto copied = copy[Int{7}];
            for (std::size_t index = 0; index < copied.size(); ++index)
            {
                result += " " + digits(copied[index].values());
            }
            out.set(result);
        }
    };

    struct MovedSetLists
    {
        static constexpr auto name = "sampled_move_moved_set_lists";
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Bool>> first, Port<TS<Str>> a, Port<TS<Str>> b)
        {
            // The selector reads both producers, so they are edited before it moves.
            auto live = wire<stdlib::if_then_else>(w, first, wire<EditSetList>(w, a), wire<EditSetList>(w, b))
                            .as<SetLists>();
            return wire<ShowSetLists>(w, live, wire<ReplaySetLists>(w, live));
        }
    };

    // ``before`` is what the input showed; ``during`` is edited as it moves away.
    [[nodiscard]] auto moved(Str before, Str during, Str target)
    {
        return eval_node<MovedSetLists>(values<Bool>(true, false), values<Str>(before, during),
                                        values<Str>(target, none));
    }
}  // namespace

TEST_CASE("sampled move: a growing list is compared with its positions before the cycle", "[hgraph#2507]")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    SECTION("the old list drops its only position")
    {
        CHECK_OUTPUT(moved("0+12", "#0", "0+23"),
                     values<Str>("12(+12-) copy 12", "23(+3-1) copy 23"));
    }
    SECTION("the old list drops its tail")
    {
        CHECK_OUTPUT(moved("0+12 1+45", "#1", "0+23 1+56"),
                     values<Str>("12(+12-) 45(+45-) copy 12 45", "23(+3-1) 56(+6-4) copy 23 56"));
    }
    SECTION("the old list edits a position and then drops it")
    {
        CHECK_OUTPUT(moved("0+12", "0+3 0-1 #0", "0+23"),
                     values<Str>("12(+12-) copy 12", "23(+3-1) copy 23"));
    }
    SECTION("only members leave with the dropped position")
    {
        CHECK_OUTPUT(moved("0+12", "#0", "0+2"),
                     values<Str>("12(+12-) copy 12", "2(+-1) copy 2"));
    }
    SECTION("the old list drops a position and grows it back")
    {
        CHECK_OUTPUT(moved("0+12", "#0 0+9", "0+23"),
                     values<Str>("12(+12-) copy 12", "23(+3-1) copy 23"));
    }
    SECTION("the old list grows a position the input never showed")
    {
        CHECK_OUTPUT(moved("0+12", "1+45", "0+23 1+56"),
                     values<Str>("12(+12-) copy 12", "23(+3-1) 56(+56-) copy 23 56"));
    }
}

TEST_CASE("An unstamped forwarding link shows its current producer at MIN_DT")
{
    using namespace hgraph;
    const auto *schema = schema_descriptor<TSD<Int, TS<Int>>>::ts_meta();
    TSOutput producer{schema}, link{TSEndpointSchema::peered(schema)};
    link.view(MIN_DT).bind_forwarding_target(producer.view(MIN_DT));
    CHECK(hgraph::detail::shown_before(link.data_view(), MIN_DT).data() == producer.data_view().data());
}
