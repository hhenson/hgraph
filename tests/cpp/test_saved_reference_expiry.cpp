// A saved REF whose target is a forwarding output inside a switch_ branch
// (hgraph#1938).
//
// The from-REF link alternative observes every forwarding output a REF
// names, so a re-targeted forwarding output re-applies the link. When
// switch_ retires the branch owning that output, the output's observers are
// told through Notifiable::source_invalidated; the alternative must drop its
// handle there. A later overwrite of the saved REF otherwise unsubscribes
// through the stale handle: a Debug assertion on a branch that is retired,
// and a use-after-free when the branch slot is reused (switch 0 -> 1 -> 0).

#include <hgraph/lib/std/operators/impl/higher_order_impl.h>
#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/types/generated.h>
#include <hgraph/types/time_series/endpoint_schema.h>
#include <hgraph/types/time_series/ts_input.h>
#include <hgraph/types/time_series/ts_output.h>
#include <hgraph/types/time_series/ts_output/forwarding.h>
#include <hgraph/types/time_series/ts_delta.h>
#include <hgraph/util/scope.h>

#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <array>
#include <optional>
#include <vector>

namespace
{
    using namespace hgraph;
    using namespace hgraph::testing;

    using N    = TS<Int>;
    using Book = TSD<Int, N>;

    template <typename T> struct SavedRefExpirySelect
    {
        static void eval(In<"choice", N> choice,
                         In<"left", REF<T>, InputActivity::Passive, InputValidity::Unchecked> left,
                         Out<REF<T>> out)
        {
            static_cast<void>(choice);
            out.set(left.value());
        }
    };

    template <typename T> struct SavedRefExpirySave
    {
        static void eval(In<"save", TS<Bool>> save,
                         In<"selected", REF<T>, InputActivity::Passive, InputValidity::Unchecked> selected,
                         Out<REF<T>> out)
        {
            if (save.value()) { out.set(selected.value()); }
        }
    };

    /** The size of the dictionary the saved REF names, or -1 while it names none. */
    struct SavedRefExpiryObserve
    {
        static void eval(In<"clock", N> clock,
                         In<"saved", Book, InputActivity::Passive, InputValidity::Unchecked> saved, Out<N> out)
        {
            static_cast<void>(clock);
            out.set(saved.base().valid() ? static_cast<Int>(saved.base().as_dict().size()) : Int{-1});
        }
    };

    /** A node whose output forwards to the output bound to its input. */
    template <typename T> struct SavedRefExpiryForwarding
    {
        static Port<T> compose(Wiring &w, Port<T> source)
        {
            const auto      *type   = ts_type<T>();
            const auto      *inputs = TypeRegistry::instance().un_named_tsb({{"source", type}});
            NodeTypeMetaData meta;
            meta.display_name           = "saved_ref_expiry_forwarding";
            meta.input_schema           = inputs;
            meta.output_schema          = type;
            meta.output_endpoint_schema = TSEndpointSchema::peered(type);
            NodeCallbacks callbacks;
            callbacks.start = [](const NodeView &node, DateTime time) {
                auto input     = node.input(time);
                auto arguments = input.as_bundle();
                node.output(time).bind_forwarding_target_sampled(arguments.at(0).bound_output());
            };
            callbacks.stop = [](const NodeView &node, DateTime) { node.output(MIN_DT).clear_forwarding_target(); };
            const std::array arguments{source.erased()};
            auto builder = NodeBuilder::native(std::move(meta), std::move(callbacks),
                                               TSEndpointSchema::non_peered(inputs, {TSEndpointSchema::peered(type)}));
            return {w, w.add_node(typeid(SavedRefExpiryForwarding), std::move(builder), arguments, Value{})};
        }
    };

    /** Each outer branch returns a REF to a forwarding output it owns. */
    template <typename T, typename Observe> struct SavedRefToForwardingBranchOf
    {
        template <bool Right> struct Branch
        {
            static Port<REF<T>> compose(Wiring &w, Port<T> a, Port<T> b)
            {
                const auto zero       = wire<stdlib::const_, N>(w, Int{0});
                const auto forwarding = SavedRefExpiryForwarding<T>::compose(w, Right ? b : a);
                return wire<SavedRefExpirySelect<T>>(w, zero, forwarding).template as<REF<T>>();
            }
        };

        static Port<N> compose(Wiring &w, Port<N> select, Port<T> a, Port<T> b, Port<TS<Bool>> save,
                               Port<N> clock)
        {
            std::vector<SwitchBranchGraph> cases{
                {Value{Int{0}}, compile_subgraph<Branch<false>>(w)},
                {Value{Int{1}}, compile_subgraph<Branch<true>>(w)},
            };
            const std::array   inputs{a.erased(), b.erased()};
            const Port<REF<T>> selected{w, compiled::switch_(w, select.erased(), inputs, std::move(cases))};
            const auto         saved = wire<SavedRefExpirySave<T>>(w, save, selected).template as<REF<T>>();
            return wire<Observe>(w, clock, saved.template as<T>());
        }
    };

    using SavedRefToForwardingBranch = SavedRefToForwardingBranchOf<Book, SavedRefExpiryObserve>;

    using Pair = TSL<N, 2>;

    /** The sum of the valid items the saved REF names, or -1 while none is. */
    struct SavedRefExpiryObservePair
    {
        static void eval(In<"clock", N> clock,
                         In<"saved", Pair, InputActivity::Passive, InputValidity::Unchecked> saved, Out<N> out)
        {
            static_cast<void>(clock);
            Int  sum   = 0;
            bool valid = false;
            for (std::size_t index = 0; index < 2; ++index)
            {
                const auto item = saved.base().indexed_child_at(index);
                if (!item.valid()) { continue; }
                valid = true;
                sum += item.value().checked_as<Int>();
            }
            out.set(valid ? sum : Int{-1});
        }
    };

    /** A REF to a fixed list expands into per-item links that bind past the
        forwarding output to the outer list (hgraph#2051). */
    using SavedRefToForwardingPairBranch = SavedRefToForwardingBranchOf<Pair, SavedRefExpiryObservePair>;

    /** The value the saved REF names, or -1 while it names none. */
    struct SavedRefExpiryObserveSum
    {
        static void eval(In<"clock", N> clock, In<"saved", N, InputActivity::Passive, InputValidity::Unchecked> saved,
                         Out<N> out)
        {
            static_cast<void>(clock);
            out.set(saved.base().valid() ? saved.value() : Int{-1});
        }
    };

    /** Each outer branch returns a REF to its reduce_ output, which forwards
        to the combiner tree: the shape the Python test builds. */
    struct SavedRefToReduceBranch
    {
        template <bool Right> struct Branch
        {
            static Port<REF<N>> compose(Wiring &w, Port<Book> a, Port<Book> b)
            {
                const auto zero = wire<stdlib::const_, N>(w, Int{0});
                const auto sum  = wire<stdlib::reduce_>(w, fn<stdlib::add_>(), Right ? b : a, Int{0}).as<N>();
                return wire<SavedRefExpirySelect<N>>(w, zero, sum).as<REF<N>>();
            }
        };

        static Port<N> compose(Wiring &w, Port<N> select, Port<Book> a, Port<Book> b, Port<TS<Bool>> save,
                               Port<N> clock)
        {
            std::vector<SwitchBranchGraph> cases{
                {Value{Int{0}}, compile_subgraph<Branch<false>>(w)},
                {Value{Int{1}}, compile_subgraph<Branch<true>>(w)},
            };
            const std::array    inputs{a.erased(), b.erased()};
            const Port<REF<N>>  selected{w, compiled::switch_(w, select.erased(), inputs, std::move(cases))};
            const auto          saved = wire<SavedRefExpirySave<N>>(w, save, selected).as<REF<N>>();
            return wire<SavedRefExpiryObserveSum>(w, clock, saved.as<N>());
        }
    };
}  // namespace

TEST_CASE("Saved REF to a forwarding branch output survives branch retirement and an overwrite",
          "[reference][switch][hgraph#1938]")
{
    stdlib::register_standard_operators();
    // Branch 0 remains readable during retirement at 1 and expires at 2.
    // At 3 the REF is overwritten with branch 1's forwarding output.
    CHECK_OUTPUT(eval_node<SavedRefToForwardingBranch>(
                     values<Int>(0, 1, none, none, none),
                     values<Value>(dict_delta<Int, N>({{1, 10}}), none, none, none, none),
                     values<Value>(dict_delta<Int, N>({{2, 20}, {3, 30}}), none, none, none, none),
                     values<Bool>(true, false, false, true, false),
                     values<Int>(0, 1, 2, 3, 4)),
                 values<Int>(1, 1, -1, 2, 2));
}

TEST_CASE("Saved REF to a forwarding branch output survives branch slot reuse and an overwrite",
          "[reference][switch][hgraph#1938]")
{
    stdlib::register_standard_operators();
    // The saved REF is readable during retirement at 1 and stays expired
    // after branch 0's slot is reused at 2, until the overwrite at 3.
    CHECK_OUTPUT(eval_node<SavedRefToForwardingBranch>(
                     values<Int>(0, 1, 0, none, none),
                     values<Value>(dict_delta<Int, N>({{1, 10}}), none, none, none, dict_delta<Int, N>({{4, 40}})),
                     values<Value>(dict_delta<Int, N>({{2, 20}, {3, 30}}), none, none, none, none),
                     values<Bool>(true, false, false, true, false),
                     values<Int>(0, 1, 2, 3, 4)),
                 values<Int>(1, 1, -1, 1, 2));
}

TEST_CASE("Saved REF to a forwarding branch list stops reading the outer list once the branch expires",
          "[reference][switch][hgraph#2051]")
{
    stdlib::register_standard_operators();
    // Branch 0's forwarding list forwards to the live outer list a. The saved
    // REF expires at 2, so a's tick at 2 must not reach it; the overwrite at
    // 3 names branch 1's list.
    CHECK_OUTPUT(eval_node<SavedRefToForwardingPairBranch>(
                     values<Int>(0, 1, none, none, none),
                     values<Value>(list_delta<N>({10, 11}), none, list_delta<N>({{0, 12}}), none, none),
                     values<Value>(list_delta<N>({20, 21}), none, none, none, none),
                     values<Bool>(true, false, false, true, false),
                     values<Int>(0, 1, 2, 3, 4)),
                 values<Int>(21, 21, -1, 41, 41));
}

TEST_CASE("Saved REF to a forwarding branch list stays expired across branch slot reuse",
          "[reference][switch][hgraph#2051]")
{
    stdlib::register_standard_operators();
    // Reusing branch 0's slot at 2 cannot retarget the expired REF (TS-23).
    CHECK_OUTPUT(eval_node<SavedRefToForwardingPairBranch>(
                     values<Int>(0, 1, 0, none, none),
                     values<Value>(list_delta<N>({10, 11}), none, list_delta<N>({{0, 12}}), none, none),
                     values<Value>(list_delta<N>({20, 21}), none, none, none, none),
                     values<Bool>(true, false, false, true, false),
                     values<Int>(0, 1, 2, 3, 4)),
                 values<Int>(21, 21, -1, 23, 23));
}

TEST_CASE("Saved REF to a reduce_ output survives branch retirement and an overwrite",
          "[reference][switch][hgraph#1938]")
{
    stdlib::register_standard_operators();
    // The stopped branch's sum stays readable until switch_ expires it.
    CHECK_OUTPUT(eval_node<SavedRefToReduceBranch>(
                     values<Int>(0, 1, none, none, none),
                     values<Value>(dict_delta<Int, N>({{1, 10}}), none, none, none, none),
                     values<Value>(dict_delta<Int, N>({{2, 20}, {3, 30}}), none, none, none, none),
                     values<Bool>(true, false, false, true, false),
                     values<Int>(0, 1, 2, 3, 4)),
                 values<Int>(10, 10, -1, 50, 50));
}

TEST_CASE("Saved REF to a reduce_ output survives branch slot reuse and an overwrite",
          "[reference][switch][hgraph#1938]")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<SavedRefToReduceBranch>(
                     values<Int>(0, 1, 0, none, none),
                     values<Value>(dict_delta<Int, N>({{1, 10}}), none, none, none, dict_delta<Int, N>({{4, 40}})),
                     values<Value>(dict_delta<Int, N>({{2, 20}, {3, 30}}), none, none, none, none),
                     values<Bool>(true, false, false, true, false),
                     values<Int>(0, 1, 2, 3, 4)),
                 values<Int>(10, 10, -1, 10, 50));
}

// A saved REF to a dictionary child (hgraph#2126, TS-23).
//
// The removed slot is reclaimed lazily, by the dictionary's next write, but
// the saved token must read as empty from the first cycle after the one
// that removed the key, if the key was still removed at that cycle's end.
// A key restored within the removal cycle never expires.
namespace
{
    /** Writes key 1: 0 inserts it, 1 removes it, 2 removes and restores it in
        one evaluation, 3 inserts it again. */
    struct SavedKeyScript
    {
        static void eval(In<"command", N> command, Out<Book> out)
        {
            switch (command.value())
            {
                case 0: out.set(Int{1}, Int{10}); break;
                case 1: REQUIRE(out.erase(Int{1})); break;
                case 2:
                    REQUIRE(out.erase(Int{1}));
                    out.set(Int{1}, Int{11});
                    break;
                case 3: out.set(Int{1}, Int{12}); break;
                default: break;
            }
        }
    };

    /** Saves key 1's designation at step 0. Each step then reports the value
        the saved token designates, -2 while that output has no value, or -1
        once the token designates nothing. */
    struct ReadSavedKey
    {
        static void eval(In<"step", N> step,
                         In<"keyed", REF<N>, InputActivity::Passive, InputValidity::Unchecked> keyed,
                         State<TimeSeriesReference> saved, Out<N> out)
        {
            if (step.value() == 0) { saved.set(keyed.value()); }
            const TimeSeriesReference token = saved.get();
            if (token.is_empty())
            {
                out.set(Int{-1});
                return;
            }
            const auto target = token.target_output().view(out.evaluation_time());
            out.set(target.valid() ? target.value().checked_as<Int>() : Int{-2});
        }
    };

    struct SavedDictionaryKey
    {
        static Port<N> compose(Wiring &w, Port<N> command, Port<N> step)
        {
            const auto dict  = wire<SavedKeyScript>(w, command).as<Book>();
            const auto keyed = wire<stdlib::getitem_>(w, dict, Int{1}).as<REF<N>>();
            return wire<ReadSavedKey>(w, step, keyed);
        }
    };
}  // namespace

TEST_CASE("Saved REF to a removed dictionary key expires at the next cycle without a later write",
          "[reference][expiry][hgraph#2126]")
{
    stdlib::register_standard_operators();
    // Key 1 is removed at 1 and the dictionary is not written again. The
    // removal cycle still reads the child; from 2 the token designates nothing.
    CHECK_OUTPUT(eval_node<SavedDictionaryKey>(values<Int>(0, 1, none, none), values<Int>(0, 1, 2, 3)),
                 values<Int>(10, 10, -1, -1));
}

TEST_CASE("Saved REF to a dictionary key restored within its removal cycle does not expire",
          "[reference][expiry][hgraph#2126]")
{
    stdlib::register_standard_operators();
    // Key 1 is removed and restored at 1, so it was not removed at that
    // cycle's end: the token keeps designating the key's child.
    CHECK_OUTPUT(eval_node<SavedDictionaryKey>(values<Int>(0, 2, none, none), values<Int>(0, 1, 2, 3)),
                 values<Int>(10, 11, 11, 11));
}

TEST_CASE("Saved REF to a removed dictionary key is not retargeted when the key returns",
          "[reference][expiry][hgraph#2126]")
{
    stdlib::register_standard_operators();
    // Key 1 is removed at 1 and inserted again at 2. The token expired at 2
    // and the new child is not the one it designated (TS-23).
    CHECK_OUTPUT(eval_node<SavedDictionaryKey>(values<Int>(0, 1, 3, none), values<Int>(0, 1, 2, 3)),
                 values<Int>(10, 10, -1, -1));
}

// Review of hgraph#2126: a whole-dictionary replacement, an adapted child and
// a nested key set expire at the same boundary.
namespace
{
    /** Branch 0 writes key 1 at step 0; branch 1 writes it from step 5 on. */
    template <Int From, Int To> struct WriteKeyOneBetween
    {
        static void eval(In<"step", N> step, Out<Book> out)
        {
            if (step.value() >= From && step.value() <= To) { out.set(Int{1}, Int{10} + step.value()); }
        }
    };

    template <Int From, Int To> struct WriteKeyOneBranch
    {
        static Port<Book> compose(Wiring &w, Port<N> step) { return wire<WriteKeyOneBetween<From, To>>(w, step); }
    };

    /** A local dictionary-valued switch_: selecting a branch replaces the
        whole dictionary, which retains the removed slots until its next write. */
    struct SwitchedDictionaryKey
    {
        static Port<N> compose(Wiring &w, Port<N> select, Port<N> step)
        {
            std::vector<SwitchBranchGraph> cases{
                {Value{Int{0}}, compile_subgraph<WriteKeyOneBranch<0, 0>>(w)},
                {Value{Int{1}}, compile_subgraph<WriteKeyOneBranch<5, 99>>(w)},
            };
            const std::array inputs{step.erased()};
            const Port<Book> book{w, compiled::switch_(w, select.erased(), inputs, std::move(cases))};
            const auto       keyed = wire<stdlib::getitem_>(w, book, Int{1}).as<REF<N>>();
            return wire<ReadSavedKey>(w, step, keyed);
        }
    };

    using RefBook = TSD<Int, REF<N>>;

    struct RefDictScript
    {
        static void eval(In<"command", N> command, In<"value", REF<N>, InputActivity::Passive> value,
                         Out<RefBook> out)
        {
            if (command.value() == 0) { out.set(Int{1}, value.value()); }
            if (command.value() == 1) { REQUIRE(out.erase(Int{1})); }
        }
    };

    /** Saves a REF to key 1 of the dictionary its input adapts from REF
        values; reports 1 while it designates an output and 0 after. */
    struct ReadSavedAdaptedKey
    {
        static void eval(In<"step", N> step, In<"dict", Book, InputActivity::Passive, InputValidity::Unchecked> dict,
                         State<TimeSeriesReference> saved, Out<N> out)
        {
            if (step.value() == 0) { saved.set(TimeSeriesReference{dict.at(Int{1}).base()}); }
            out.set(saved.get().is_empty() ? Int{0} : Int{1});
        }
    };

    struct SavedAdaptedKey
    {
        static Port<N> compose(Wiring &w, Port<N> command, Port<N> value, Port<N> step)
        {
            const auto refs = wire<RefDictScript>(w, command, value);
            return wire<ReadSavedAdaptedKey>(w, step, refs);
        }
    };

    using Nested = TSD<Int, Book>;

    /** Writes outer key 1 at 0 and saves a REF to its dictionary's key set;
        removes outer key 1 at 1. */
    struct NestedKeySetScript
    {
        static inline std::optional<TimeSeriesReference> saved{};

        static void eval(In<"command", N> command, Out<Nested> out)
        {
            if (command.value() == 0)
            {
                auto inner = out.at(Int{1});
                inner.set(Int{2}, Int{5});
                saved = TimeSeriesReference{inner.key_set()};
            }
            if (command.value() == 1) { REQUIRE(out.erase(Int{1})); }
        }
    };

    /** Reports 1 while the saved key-set REF designates an output, 0 after. */
    struct ReadNestedKeySet
    {
        static void eval(In<"step", N> step, In<"outer", Nested, InputActivity::Passive, InputValidity::Unchecked>,
                         Out<N> out)
        {
            static_cast<void>(step);
            REQUIRE(NestedKeySetScript::saved.has_value());
            out.set(NestedKeySetScript::saved->is_empty() ? Int{0} : Int{1});
        }
    };

    struct SavedNestedKeySet
    {
        static Port<N> compose(Wiring &w, Port<N> command, Port<N> step)
        {
            const auto outer = wire<NestedKeySetScript>(w, command);
            return wire<ReadNestedKeySet>(w, step, outer);
        }
    };
}  // namespace

TEST_CASE("Saved REF to a key of a replaced dictionary is not revived by a later write of the key",
          "[reference][expiry][switch][hgraph#2126]")
{
    stdlib::register_standard_operators();
    // Selecting branch 1 at 1 replaces the dictionary: the token still
    // designates key 1's child in that cycle, whose value the replacement
    // withdrew (-2). Branch 1 is silent until it writes key 1 at 3, which
    // reuses the retained slot: the token expired at 2 and stays expired,
    // read at 2 or not.
    SECTION("read in the cycle between")
    {
        CHECK_OUTPUT(eval_node<SwitchedDictionaryKey>(values<Int>(0, 1, none, none), values<Int>(0, 1, 2, 9)),
                     values<Int>(10, -2, -1, -1));
    }
    SECTION("not read in the cycle between")
    {
        CHECK_OUTPUT(eval_node<SwitchedDictionaryKey>(values<Int>(0, 1, none, none), values<Int>(0, 1, none, 9)),
                     values<Int>(10, -2, none, -1));
    }
}

TEST_CASE("Saved REF to a key of a replaced dictionary survives a rewrite in the replacing cycle",
          "[reference][expiry][switch][hgraph#2126]")
{
    stdlib::register_standard_operators();
    // Branch 1 writes key 1 in the cycle that selects it, so the key was not
    // removed at that cycle's end and the token keeps designating its child.
    CHECK_OUTPUT(eval_node<SwitchedDictionaryKey>(values<Int>(0, 1, none, none), values<Int>(0, 5, 6, 7)),
                 values<Int>(10, 15, 16, 17));
}

TEST_CASE("Saved REF to a key of an adapted REF dictionary expires at the next cycle",
          "[reference][expiry][hgraph#2126]")
{
    stdlib::register_standard_operators();
    // The input adapts TSD<Int, REF<N>> to TSD<Int, N>; the saved REF names
    // the adapter's child, whose root has no node of its own.
    CHECK_OUTPUT(eval_node<SavedAdaptedKey>(values<Int>(0, 1, none, none), values<Int>(7),
                                            values<Int>(0, 1, 2, 3)),
                 values<Int>(1, 1, 0, 0));
}

TEST_CASE("Saved REF to a nested dictionary's key set expires with its outer key",
          "[reference][expiry][hgraph#2126]")
{
    stdlib::register_standard_operators();
    // The key set has its own tracking and no parent link; its lifetime still
    // follows the outer slot that holds its dictionary.
    CHECK_OUTPUT(eval_node<SavedNestedKeySet>(values<Int>(0, 1, none, none), values<Int>(0, 1, 2, 3)),
                 values<Int>(1, 1, 0, 0));
    NestedKeySetScript::saved.reset();
}

namespace
{
    using namespace hgraph;
    using namespace hgraph::testing;
    using N2119       = TS<Int>;
    using Book2119    = TSD<Int, N2119>;
    using RefBook2119 = TSD<Int, REF<N2119>>;

    /** Removes key 1 on command 1, and optionally re-inserts a second reference
        in the same cycle on command 2. */
    struct RefDictRemovedOrReboundScript
    {
        static void eval(In<"command", N2119> command,
                         In<"first", REF<N2119>, InputActivity::Passive> first,
                         In<"second", REF<N2119>, InputActivity::Passive, InputValidity::Unchecked> second,
                         Out<RefBook2119> out)
        {
            if (command.value() == 0) { out.set(Int{1}, first.value()); }
            if (command.value() == 1) { REQUIRE(out.erase(Int{1})); }
            if (command.value() == 2)
            {
                REQUIRE(out.erase(Int{1}));
                out.set(Int{1}, second.value());
            }
        }
    };

    /** Reads the removed from-REF child via ``removed_items()`` in its removal
        cycle and observes whether a saved REF expires on the following cycle. */
    struct ReadRemovedRefChildInCycle
    {
        static void eval(In<"step", N2119> step, In<"dict", Book2119> dict,
                         State<TimeSeriesReference> saved, Out<N2119> out)
        {
            if (step.value() == 0)
            {
                REQUIRE(dict.contains(Int{1}));
                saved.set(TimeSeriesReference{dict.at(Int{1}).base()});
                out.set(dict.at(Int{1}).value());
                return;
            }
            if (step.value() == 1)
            {
                Int removed_value{-1};
                for (const auto &[key, child] : dict.removed_items())
                {
                    if (key.checked_as<Int>() == Int{1} && child.valid())
                    {
                        removed_value = child.value();
                    }
                }
                if (dict.contains(Int{1}) && dict.at(Int{1}).valid())
                {
                    removed_value = dict.at(Int{1}).value();
                }
                out.set(removed_value);
                return;
            }
            // Subsequent cycle: neither dict nor the removed child's saved REF
            // should remain alive; producer ticks after removal must not wake
            // this node.
            if (dict.contains(Int{1}) && dict.at(Int{1}).valid())
            {
                out.set(dict.at(Int{1}).value());
                return;
            }
            out.set(dict.modified() ? Int{-2} : (saved.get().is_empty() ? Int{0} : Int{99}));
        }
    };

    struct RemovedRefDictGraph
    {
        static Port<N2119> compose(Wiring &w, Port<N2119> command, Port<N2119> first, Port<N2119> second, Port<N2119> step)
        {
            const auto refs = wire<RefDictRemovedOrReboundScript>(w, command, first, second);
            return wire<ReadRemovedRefChildInCycle>(w, step, refs);
        }
    };
}  // namespace

TEST_CASE("Removed from-REF dictionary child remains readable during its removal cycle (TS-11)",
          "[reference][expiry][hgraph#2119]")
{
    stdlib::register_standard_operators();
    // Cycle 0: set 1 -> first(7), read 7.
    // Cycle 1: erase 1, removed_items()[1] still reads 7 in the removal cycle.
    // Cycle 2: first ticks 99 after removal; dict does not tick and saved REF
    // reads expired (step=2 triggers out=0).
    CHECK_OUTPUT(eval_node<RemovedRefDictGraph>(values<Int>(0, 1, none),
                                              values<Int>(7, none, 99),
                                              values<Int>(none),
                                              values<Int>(0, 1, 2)),
                 values<Int>(7, 7, 0));
    // Same-cycle remove + re-insert on the retained slot: binds to second(42),
    // and subsequent ticks on first(99) do not leak to the resurrected slot.
    CHECK_OUTPUT(eval_node<RemovedRefDictGraph>(values<Int>(0, 2, none),
                                              values<Int>(7, none, 99),
                                              values<Int>(none, 42, none),
                                              values<Int>(0, 1, 2)),
                 values<Int>(7, 42, 42));
}

TEST_CASE("Removed from-REF dictionary child observer receives no ticks after expiry without a later dict write",
          "[reference][expiry][hgraph#2119]")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<Int>("int");
    const auto *scalar   = registry.ts(integer);
    const auto *ref      = registry.ref(scalar);
    const auto *ref_book = registry.tsd(integer, ref);
    const auto *book     = registry.tsd(integer, scalar);

    struct ChildObserver : Notifiable
    {
        std::vector<DateTime> notified;
        void notify(DateTime evaluation_time) override { notified.push_back(evaluation_time); }
    };

    const DateTime t0 = MIN_ST;
    const DateTime t1 = MIN_ST + MIN_TD;
    const DateTime t2 = MIN_ST + 2 * MIN_TD;
    const Value    key{Int{1}};

    TSOutput producer{*scalar};
    TSOutput refs{*ref_book};
    TSInput  reader{TSInputBuilderFactory::checked_builder_for(*book, TSEndpointSchema::peered(book))};
    reader.view(nullptr, t0).bind_output(refs.view(t0));

    auto producer_t0 = producer.view(t0);
    REQUIRE(producer_t0.begin_mutation(t0).copy_value_from(Value{Int{7}}.view()));
    {
        auto ref_val = TimeSeriesReference{producer_t0};
        auto refs_t0 = refs.view(t0);
        auto dict_w  = refs_t0.as_dict().begin_mutation(t0);
        REQUIRE(dict_w.at(key.view()).begin_mutation(t0).move_value_from(Value{std::move(ref_val)}.view()));
    }

    auto          proxy_handle = refs.view(t0).binding_for(*book);
    auto          proxy_data   = proxy_handle.data_view();
    auto          proxy_dict   = proxy_data.as_dict();
    auto          proxy_child  = proxy_dict.at(key.view());
    ChildObserver observer;
    proxy_child.subscribe(&observer);
    // A failing REQUIRE unwinds past the explicit unsubscribe below; the
    // guard runs first so dictionary teardown never reaches the destroyed
    // observer (hgraph#2153).
    auto observer_guard = make_scope_exit<true>([&] { proxy_child.unsubscribe(&observer); });
    CHECK(proxy_child.value().checked_as<Int>() == 7);

    // Remove the dictionary key at t1 with NO subsequent dictionary write.
    {
        auto refs_t1 = refs.view(t1);
        REQUIRE(refs_t1.as_dict().begin_mutation(t1).erase(key.view()));
    }
    {
        auto reader_t1 = reader.view(nullptr, t1);
        auto dict_t1   = reader_t1.as_dict();
        Int  removed_value{-1};
        for (const auto &[k, removed_child] : dict_t1.removed_items())
        {
            if (k.checked_as<Int>() == Int{1} && removed_child.valid()) { removed_value = removed_child.value().checked_as<Int>(); }
        }
        CHECK(removed_value == 7);
    }

    // Producer publishes at t2: the retained child endpoint stays alive only
    // as a removed placeholder and must gate producer ticks past expiry.
    auto producer_t2 = producer.view(t2);
    REQUIRE(producer_t2.begin_mutation(t2).copy_value_from(Value{Int{99}}.view()));
    CHECK(std::find(observer.notified.begin(), observer.notified.end(), t2) == observer.notified.end());
    CHECK_FALSE(refs.view(t2).modified());
    observer_guard.release();
    proxy_child.unsubscribe(&observer);

    // Same retained from-REF dictionary child referencing a scalar forwarding
    // output: removing the key at t1 and clearing the upstream forwarding
    // output at t2 must likewise gate the withdrawal notification past expiry.
    TSOutput fwd_producer{*scalar};
    TSOutput upstream_ref{*ref};
    {
        auto p_t0 = fwd_producer.view(t0);
        REQUIRE(p_t0.begin_mutation(t0).copy_value_from(Value{Int{7}}.view()));
        auto u_t0 = upstream_ref.view(t0);
        REQUIRE(u_t0.begin_mutation(t0).move_value_from(
            Value{TimeSeriesReference{fwd_producer.view(t0)}}.view()));
    }
    auto     forwarding = upstream_ref.view(t0).binding_for(*scalar);
    TSOutput fwd_refs{*ref_book};
    TSInput  fwd_reader{
        TSInputBuilderFactory::checked_builder_for(*book, TSEndpointSchema::peered(book))};
    fwd_reader.view(nullptr, t0).bind_output(fwd_refs.view(t0));
    {
        auto fwd_ref_val = TimeSeriesReference{forwarding.view(t0)};
        auto fwd_refs_t0 = fwd_refs.view(t0);
        auto dict_w      = fwd_refs_t0.as_dict().begin_mutation(t0);
        REQUIRE(dict_w.at(key.view()).begin_mutation(t0).move_value_from(
            Value{std::move(fwd_ref_val)}.view()));
    }
    auto          fwd_proxy_handle = fwd_refs.view(t0).binding_for(*book);
    auto          fwd_proxy_data   = fwd_proxy_handle.data_view();
    auto          fwd_proxy_dict   = fwd_proxy_data.as_dict();
    auto          fwd_proxy_child  = fwd_proxy_dict.at(key.view());
    ChildObserver fwd_observer;
    fwd_proxy_child.subscribe(&fwd_observer);
    auto fwd_observer_guard = make_scope_exit<true>([&] { fwd_proxy_child.unsubscribe(&fwd_observer); });
    CHECK(fwd_proxy_child.value().checked_as<Int>() == 7);

    {
        auto fwd_refs_t1 = fwd_refs.view(t1);
        REQUIRE(fwd_refs_t1.as_dict().begin_mutation(t1).erase(key.view()));
    }
    {
        auto fwd_reader_t1 = fwd_reader.view(nullptr, t1);
        auto fwd_dict_t1   = fwd_reader_t1.as_dict();
        Int  removed_value{-1};
        for (const auto &[k, removed_child] : fwd_dict_t1.removed_items())
        {
            if (k.checked_as<Int>() == Int{1} && removed_child.valid())
            {
                removed_value = removed_child.value().checked_as<Int>();
            }
        }
        CHECK(removed_value == 7);
    }

    // Clear upstream forwarding output at t2 while fwd_refs remains idle.
    {
        auto u_t2 = upstream_ref.view(t2);
        REQUIRE(u_t2.begin_mutation(t2).move_value_from(
            Value{TimeSeriesReference::empty(scalar)}.view()));
    }
    CHECK(std::find(fwd_observer.notified.begin(), fwd_observer.notified.end(), t2) ==
          fwd_observer.notified.end());
    CHECK_FALSE(fwd_refs.view(t2).modified());
    fwd_observer_guard.release();
    fwd_proxy_child.unsubscribe(&fwd_observer);
}
