#include <hgraph/lib/std/operators/impl/higher_order_impl.h>
#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/runtime/nested_bindings.h>
#include <hgraph/types/generated.h>
#include <hgraph/types/time_series/ts_data/checkpoint.h>
#include <hgraph/types/time_series/ts_delta.h>
#include <hgraph/types/time_series/ts_output/forwarding.h>
#include <hgraph/util/scope.h>

#include <catch2/catch_template_test_macros.hpp>
#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>
#include <catch2/matchers/catch_matchers.hpp>

#include <algorithm>
#include <array>
#include <chrono>
#include <iostream>
#include <optional>
#include <set>
#include <string>
#include <vector>

namespace
{
    using namespace hgraph;
    using namespace hgraph::testing;

    using N         = TS<Int>;
    using Book      = TSD<Int, N>;
    using FixList   = TSL<N, 2>;
    using DictOfFix = TSD<Int, FixList>;

    struct ForwardingBook
    {
        static Port<Book> compose(Wiring &w, Port<Book> source) {
            const auto      *book   = ts_type<Book>();
            const auto      *inputs = TypeRegistry::instance().un_named_tsb({{"source", book}});
            NodeTypeMetaData meta;
            meta.display_name           = "forward_keyed_source";
            meta.input_schema           = inputs;
            meta.output_schema          = book;
            meta.output_endpoint_schema = TSEndpointSchema::peered(book);
            NodeCallbacks callbacks;
            callbacks.start = [](const NodeView &node, DateTime time) {
                auto input     = node.input(time);
                auto arguments = input.as_bundle();
                node.output(time).bind_forwarding_target_sampled(arguments.at(0).bound_output());
            };
            callbacks.stop = [](const NodeView &node, DateTime) { node.output(MIN_DT).clear_forwarding_target(); };
            const std::array arguments{source.erased()};
            auto             builder = NodeBuilder::native(std::move(meta), std::move(callbacks),
                                                           TSEndpointSchema::non_peered(inputs, {TSEndpointSchema::peered(book)}));
            return {w, w.add_node(typeid(ForwardingBook), std::move(builder), arguments, Value{})};
        }
    };

    struct DirectBookSwitch
    {
        struct First
        {
            static Port<Book> compose(Wiring &w, Port<Book> a, Port<Book>) { return ForwardingBook::compose(w, a); }
        };
        struct Second
        {
            static Port<Book> compose(Wiring &w, Port<Book>, Port<Book> b) { return ForwardingBook::compose(w, b); }
        };
        static Port<Book> compose(Wiring &w, Port<N> choose, Port<Book> a, Port<Book> b) {
            std::vector<SwitchBranchGraph> cases{
                {Value{Int{0}}, compile_subgraph<First>(w)},
                {Value{Int{1}}, compile_subgraph<Second>(w)},
            };
            const std::array arguments{a.erased(), b.erased()};
            return {w, compiled::switch_(w, choose.erased(), arguments, std::move(cases))};
        }
    };

    template <typename T> struct SelectTarget
    {
        static void eval(In<"choice", N> choice, In<"left", REF<T>, InputActivity::Passive, InputValidity::Unchecked> left,
                         In<"right", REF<T>, InputActivity::Passive, InputValidity::Unchecked> right, Out<REF<T>> out) {
            switch (choice.value()) {
                case 0: out.set(left.value()); break;
                case 1: out.set(right.value()); break;
                default: out.set(TimeSeriesReference::empty()); break;
            }
        }
    };

    template <typename T, Int Left = 0, Int Right = 1> struct ForwardingMux
    {
        struct LeftBranch
        {
            static Port<T> compose(Wiring &, Port<T> l, Port<T>) { return l; }
        };
        struct RightBranch
        {
            static Port<T> compose(Wiring &, Port<T>, Port<T> r) { return r; }
        };
        static Port<T> compose(Wiring &w, Port<N> sel, Port<T> l, Port<T> r) {
            std::vector<SwitchBranchGraph> cases{
                {Value{Left}, compile_subgraph<LeftBranch>(w)},
                {Value{Right}, compile_subgraph<RightBranch>(w)},
            };
            const std::array inputs{l.erased(), r.erased()};
            return {w, compiled::switch_(w, sel.erased(), inputs, std::move(cases))};
        }
    };

    template <std::size_t Position> struct WatchPosition
    {
        static void eval(In<"items", TSL<N>> items, Out<N> out) {
            // Wait for the switch's first producer before projecting the list.
            if (items.size() <= Position) {
                out.set(Int{-1});
                return;
            }
            auto position = items[Position];
            // Activate once. The link must restore this subscription
            // itself after a move to a list that lacks the position.
            if (items.active()) {
                items.make_passive();
                position.make_active();
            }
            out.set(position.value());
        }
    };

    template <std::size_t Position> struct WatchSwitchedPosition
    {
        static Port<N> compose(Wiring &w, Port<N> choice, Port<TSL<N>> a, Port<TSL<N>> b) {
            return wire<WatchPosition<Position>>(w, ForwardingMux<TSL<N>>::compose(w, choice, a, b));
        }
    };

    TEST_CASE("A switch wakes a single active list position on an idle retarget", "[forwarding-withdrawal]") {
        stdlib::register_standard_operators();
        const auto left  = values<Value>(dynamic_list_delta<N>({{0, 10}, {1, 20}}, {}, 2));
        const auto right = values<Value>(dynamic_list_delta<N>({{0, 30}, {1, 40}}, {}, 2), none, dynamic_list_delta<N>({{1, 41}}),
                                         dynamic_list_delta<N>({{0, 31}}));
        CHECK_OUTPUT(eval_node<WatchSwitchedPosition<0>>(values<Int>(0, 1), left, right), values<Int>(10, 30, none, 31));
    }

    TEST_CASE("A switch retains activity across a shorter list and back", "[forwarding-withdrawal]") {
        stdlib::register_standard_operators();
        const auto left =
            values<Value>(dynamic_list_delta<N>({{0, 10}, {1, 20}}, {}, 2), none, none, none, dynamic_list_delta<N>({{1, 21}}));
        const auto right = values<Value>(dynamic_list_delta<N>({{0, 30}}, {}, 1), none, dynamic_list_delta<N>({{0, 31}}));
        CHECK_OUTPUT(eval_node<WatchSwitchedPosition<1>>(values<Int>(0, 1, none, 0), left, right),
                     values<Int>(20, -1, none, 20, 21));
    }

    TEST_CASE("An active position returns when the selected shorter list grows", "[forwarding-withdrawal]") {
        stdlib::register_standard_operators();
        const auto left  = values<Value>(dynamic_list_delta<N>({{0, 10}, {1, 20}}, {}, 2));
        const auto right = values<Value>(dynamic_list_delta<N>({{0, 30}}, {}, 1), none, dynamic_list_delta<N>({{0, 31}}),
                                         dynamic_list_delta<N>({{1, 40}}, {}, 2), dynamic_list_delta<N>({{1, 41}}),
                                         dynamic_list_delta<N>({{0, 32}}), dynamic_list_delta<N>({{1, 42}}));
        CHECK_OUTPUT(eval_node<WatchSwitchedPosition<1>>(values<Int>(0, 1), left, right),
                     values<Int>(20, -1, none, 40, 41, none, 42));
    }

    TEST_CASE("An active growing-list position recovers after in-place truncation and regrowth", "[forwarding-withdrawal]") {
        stdlib::register_standard_operators();
        const auto unused = values<Value>(dynamic_list_delta<N>({{0, 99}}, {}, 1));
        SECTION("regrowth immediately follows truncation") {
            const auto items = values<Value>(
                dynamic_list_delta<N>({{0, 10}, {1, 20}}, {}, 2),
                dynamic_list_delta<N>({}, {1}, 1),
                dynamic_list_delta<N>({{1, 40}}, {}, 2),
                dynamic_list_delta<N>({{1, 41}}));
            CHECK_OUTPUT(eval_node<WatchSwitchedPosition<1>>(values<Int>(0), items, unused),
                         values<Int>(20, none, 40, 41));
        }
        SECTION("same-length ticks between truncation and regrowth stay quiet until regrowth") {
            const auto items = values<Value>(
                dynamic_list_delta<N>({{0, 10}, {1, 20}}, {}, 2),
                dynamic_list_delta<N>({}, {1}, 1),
                dynamic_list_delta<N>({{0, 11}}),
                dynamic_list_delta<N>({{0, 12}}),
                dynamic_list_delta<N>({{1, 40}}, {}, 2),
                dynamic_list_delta<N>({{1, 41}}));
            CHECK_OUTPUT(eval_node<WatchSwitchedPosition<1>>(values<Int>(0), items, unused),
                         values<Int>(20, none, none, none, 40, 41));
        }
    }

    TEST_CASE("A nested merge samples the surviving inner key when its leading dictionary withdraws", "[forwarding-withdrawal]") {
        stdlib::register_standard_operators();
        using Inner = TSD<Int, TS<Int>>;
        using Outer = TSD<Int, Inner>;
        auto one    = [](Int v) { return dict_delta<Int, TS<Int>>({{1, v}}); };
        CHECK_OUTPUT((eval_node<stdlib::merge, Outer, Outer>(
                         values<Value>(dict_delta<Int, Inner>({{1, one(1)}}), none, dict_delta<Int, Inner>({}, {1}), none),
                         values<Value>(dict_delta<Int, Inner>({{1, one(5)}}), none, none, dict_delta<Int, Inner>({}, {1})))),
                     values<Value>(dict_delta<Int, Inner>({{1, one(1)}}), none, dict_delta<Int, Inner>({{1, one(5)}}),
                                   dict_delta<Int, Inner>({}, {1})));
    }

    template <typename T> struct OuterAfterInnerGraph
    {
        static Port<T> compose(Wiring &w, Port<N> inner_choice, Port<N> outer_choice, Port<T> a, Port<T> empty_or_other,
                               Port<T> unpub) {
            const auto inner_ref = wire<SelectTarget<T>>(w, inner_choice, a, empty_or_other).template as<REF<T>>();
            const auto inner_link =
                ForwardingMux<T>::compose(w, wire<stdlib::const_, N>(w, Int{0}), inner_ref.template as<T>(), unpub);
            const auto outer_ref = wire<SelectTarget<T>>(w, outer_choice, inner_link, unpub).template as<REF<T>>();
            return outer_ref.template as<T>();
        }
    };

    TEST_CASE("Keyed links preserve prior keys when both endpoints move in the same cycle", "[keyed-forwarding]") {
        stdlib::register_standard_operators();
        const auto a          = values<Value>(dict_delta<Int, N>({{1, 10}, {2, 20}}));
        const auto empty_dict = values<Value>(dict_delta<Int, N>({}));
        const auto unpub      = values<Value>(none, none);

        // Subcase 1a: Inner withdraws (2) AND Outer withdraws (2) in cycle 1
        CHECK_OUTPUT((eval_node<OuterAfterInnerGraph<Book>>(values<Int>(0, 2), values<Int>(0, 2), a, empty_dict, unpub)),
                     values<Value>(dict_delta<Int, N>({{1, 10}, {2, 20}}), dict_delta<Int, N>({}, {1, 2})));

        // Subcase 1b: Inner switches to empty_dict (1) AND Outer withdraws (2) in cycle 1
        CHECK_OUTPUT((eval_node<OuterAfterInnerGraph<Book>>(values<Int>(0, 1), values<Int>(0, 2), a, empty_dict, unpub)),
                     values<Value>(dict_delta<Int, N>({{1, 10}, {2, 20}}), dict_delta<Int, N>({}, {1, 2})));

        // Subcase 1c: Inner withdraws (2) AND Outer rebinds to unpublished (1) in cycle 1
        CHECK_OUTPUT((eval_node<OuterAfterInnerGraph<Book>>(values<Int>(0, 2), values<Int>(0, 1), a, empty_dict, unpub)),
                     values<Value>(dict_delta<Int, N>({{1, 10}, {2, 20}}), dict_delta<Int, N>({}, {1, 2})));
    }

    struct RoundTripToSameProducer
    {
        static Port<Book> compose(Wiring &w, Port<N> inner_choice, Port<N> outer_choice, Port<Book> a, Port<Book> b) {
            const auto inner = ForwardingMux<Book>::compose(w, inner_choice, a, b);
            return ForwardingMux<Book>::compose(w, outer_choice, inner, a);
        }
    };

    TEST_CASE("Returning to the same keyed producer cancels a sampled move", "[keyed-forwarding]") {
        stdlib::register_standard_operators();
        const auto a   = values<Value>(dict_delta<Int, N>({{1, 10}, {2, 20}}));
        const auto b   = values<Value>(dict_delta<Int, N>({{9, 90}}));
        const auto res = eval_node<RoundTripToSameProducer>(values<Int>(0, 1), values<Int>(0, 1), a, b);
        REQUIRE(res.size() == 2);
        CHECK_FALSE(res[1].has_value());
    }

    struct ThreeKeyedSwitches
    {
        static Port<Book> compose(Wiring &w, Port<N> choice, Port<Book> a, Port<Book> b) {
            const auto fixed  = wire<stdlib::const_, N>(w, Int{0});
            const auto first  = DirectBookSwitch::compose(w, choice, a, b);
            const auto second = DirectBookSwitch::compose(w, fixed, first, b);
            return DirectBookSwitch::compose(w, fixed, second, b);
        }
    };

    template <typename Parent> struct ReadParentClock
    {
        static void eval(In<"items", Parent> items, Out<TS<Str>> out) {
            const auto view  = items.base().borrowed_ref();
            const auto child = [&](std::size_t index) {
                if (view.schema()->kind == TSTypeKind::TSL) {
                    const auto list = view.as_list();
                    return list.at(index);
                }
                const auto bundle = view.as_bundle();
                return bundle.at(index);
            };
            const auto first  = child(0);
            const auto second = child(1);
            CHECK(view.last_modified_time() == std::max(first.last_modified_time(), second.last_modified_time()));
            const auto mark = [](const TSInputView &position) { return position.modified() ? Str{"M"} : Str{"-"}; };
            out.set(mark(view) + mark(first) + mark(second));
        }
    };

    template <typename T, bool Bundle> struct ReturningChild
    {
        static Port<TS<Str>> compose(Wiring &w, Port<N> choice, Port<T> a, Port<T> b, Port<T> other) {
            const auto inner = ForwardingMux<T>::compose(w, choice, a, b);
            const auto child = ForwardingMux<T>::compose(w, choice, inner, a);
            if constexpr (Bundle) {
                using Pair = UnNamedTSB<Field<"child", T>, Field<"other", T>>;
                return wire<ReadParentClock<Pair>>(w, stdlib::to_tsb<Pair>(w, child, other));
            } else {
                using Pair = TSL<T, 2>;
                return wire<ReadParentClock<Pair>>(w, stdlib::to_tsl<Pair>(w, child, other));
            }
        }
    };

    template <typename T, typename V> void check_returning_child(const V &a, const V &b, const V &x, const V &tick) {
        const auto check = [&](const auto &a_ticks, const auto &x_ticks, Str second) {
            const auto choice   = values<Int>(0, 1);
            const auto expected = values<Str>(Str{"MMM"}, std::move(second));
            CHECK_OUTPUT((eval_node<ReturningChild<T, true>>(choice, a_ticks, values<V>(b), x_ticks)), expected);
            CHECK_OUTPUT((eval_node<ReturningChild<T, false>>(choice, a_ticks, values<V>(b), x_ticks)), expected);
        };
        check(values<V>(a), values<V>(x), "---");
        // A real tick in the cycle is kept: the sibling's, or the producer's own.
        check(values<V>(a), values<V>(x, tick), "M-M");
        check(values<V>(a, tick), values<V>(x), "MM-");
    }

    TEST_CASE("A keyed child that returns to its producer leaves its assembled parent unmodified",
              "[keyed-forwarding][hgraph#2355]") {
        stdlib::register_standard_operators();
        check_returning_child<Book, Value>(dict_delta<Int, N>({{1, 10}}), dict_delta<Int, N>({{9, 90}}),
                                    dict_delta<Int, N>({{5, 50}}), dict_delta<Int, N>({{7, 70}}));
        check_returning_child<TSS<Int>, Value>(set_delta<Int>({1}, {}), set_delta<Int>({9}, {}), set_delta<Int>({5}, {}),
                                        set_delta<Int>({7}, {}));
        check_returning_child<N, Int>(10, 90, 50, 70);
    }

    TEST_CASE("An idle retarget samples overlap through three keyed switches", "[keyed-forwarding]") {
        stdlib::register_standard_operators();
        const auto a = dict_delta<Int, N>({{1, 10}, {2, 20}});
        const auto b = dict_delta<Int, N>({{2, 21}, {3, 30}});
        CHECK_OUTPUT(eval_node<ThreeKeyedSwitches>(values<Int>(0, 1), values<Value>(a), values<Value>(b)),
                     values<Value>(a, dict_delta<Int, N>({{2, 21}, {3, 30}}, {1})));
    }

    TEST_CASE("Set withdrawal is delivered through an unchanged outer endpoint", "[keyed-forwarding]") {
        stdlib::register_standard_operators();
        CHECK_OUTPUT(eval_node<OuterAfterInnerGraph<TSS<Int>>>(values<Int>(0, 2), values<Int>(0),
                                                               values<Value>(set_delta<Int>({1, 2}, {})), values<Value>(none),
                                                               values<Value>(none)),
                     values<Value>(set_delta<Int>({1, 2}, {}), set_delta<Int>({}, {1, 2})));
    }

    struct RefCopySwitchOverForwardingBranch
    {
        struct Branch0
        {
            static Port<REF<Book>> compose(Wiring &w, Port<Book> a, Port<Book> b) {
                const auto fwd = ForwardingBook::compose(w, a);
                return wire<SelectTarget<Book>>(w, wire<stdlib::const_, N>(w, Int{0}), fwd, b).as<REF<Book>>();
            }
        };
        struct Branch1
        {
            static Port<REF<Book>> compose(Wiring &w, Port<Book> a, Port<Book> b) {
                return wire<SelectTarget<Book>>(w, wire<stdlib::const_, N>(w, Int{1}), a, b).as<REF<Book>>();
            }
        };
        static Port<REF<Book>> compose(Wiring &w, Port<N> sel, Port<Book> a, Port<Book> b) {
            std::vector<SwitchBranchGraph> cases{
                {Value{Int{0}}, compile_subgraph<Branch0>(w)},
                {Value{Int{1}}, compile_subgraph<Branch1>(w)},
            };
            const std::array      inputs{a.erased(), b.erased()};
            const Port<REF<Book>> ref_out{w, compiled::switch_(w, sel.erased(), inputs, std::move(cases))};
            return ref_out;
        }
    };

    struct RefCopySwitchValue
    {
        static Port<Book> compose(Wiring &w, Port<N> sel, Port<Book> a, Port<Book> b) {
            return RefCopySwitchOverForwardingBranch::compose(w, sel, a, b).as<Book>();
        }
    };

    TEST_CASE("A REF switch retains the stopped keyed endpoint's prior keys", "[keyed-forwarding]") {
        stdlib::register_standard_operators();
        const auto a = values<Value>(dict_delta<Int, N>({{1, 10}, {2, 20}}));
        const auto b = values<Value>(dict_delta<Int, N>({{2, 200}, {3, 300}}));
        CHECK_OUTPUT(eval_node<RefCopySwitchValue>(values<Int>(0, 1), a, b),
                     values<Value>(dict_delta<Int, N>({{1, 10}, {2, 20}}), dict_delta<Int, N>({{2, 200}, {3, 300}}, {1})));
    }

    template <typename T>
    struct SaveKeyedReference
    {
        static void eval(In<"save", TS<Bool>> save, In<"selected", REF<T>, InputActivity::Passive> selected,
                         Out<REF<T>> out) {
            if (save.value()) { out.set(selected.value()); }
        }
    };

    struct ReadSavedKeyedReference
    {
        static void eval(In<"clock", N>, In<"saved", REF<Book>, InputActivity::Passive> saved,
                         In<"value", Book, InputActivity::Passive, InputValidity::Unchecked> value, Out<TS<Int>> out) {
            out.set(!saved.value().has_output() ? -1 : value.base().valid() ? static_cast<Int>(value.base().as_dict().size()) : 0);
        }
    };

    struct SavedKeyedBranchReference
    {
        static Port<N> compose(Wiring &w, Port<N> sel, Port<Book> a, Port<Book> b, Port<TS<Bool>> save, Port<N> clock) {
            const auto selected = RefCopySwitchOverForwardingBranch::compose(w, sel, a, b);
            const auto saved    = wire<SaveKeyedReference<Book>>(w, save, selected).as<REF<Book>>();
            return wire<ReadSavedKeyedReference>(w, clock, saved, saved.as<Book>());
        }
    };

    TEST_CASE("Saved REF to a stopped keyed forwarding endpoint expires", "[keyed-forwarding]") {
        stdlib::register_standard_operators();
        const auto a = values<Value>(dict_delta<Int, N>({{1, 10}, {2, 20}}));
        const auto b = values<Value>(dict_delta<Int, N>({{3, 30}}));
        CHECK_OUTPUT(eval_node<SavedKeyedBranchReference>(values<Int>(0, 1), a, b, values<Bool>(true), values<Int>(0, 1, 2)),
                     values<Int>(2, 2, -1));
    }

    template <typename T>
    struct SavedOwnedBranchReference
    {
        template <bool UseRight>
        struct Branch
        {
            static Port<REF<T>> compose(Wiring &w, Port<T> a, Port<T> b)
            {
                const auto owned = wire<stdlib::pass_through_node>(w, UseRight ? b : a).template as<T>();
                const auto first = wire<stdlib::const_, N>(w, Int{0});
                return wire<SelectTarget<T>>(w, first, owned, owned).template as<REF<T>>();
            }
        };

        static Port<T> compose(Wiring &w, Port<N> select, Port<T> a, Port<T> b, Port<TS<Bool>> save)
        {
            std::vector<SwitchBranchGraph> cases{
                {Value{Int{0}}, compile_subgraph<Branch<false>>(w)},
                {Value{Int{1}}, compile_subgraph<Branch<true>>(w)},
            };
            const std::array inputs{a.erased(), b.erased()};
            const Port<REF<T>> selected{w, compiled::switch_(w, select.erased(), inputs, std::move(cases))};
            return wire<SaveKeyedReference<T>>(w, save, selected).template as<T>();
        }
    };

    TEST_CASE("Saved REF to an expired keyed producer can be reused", "[keyed-forwarding]")
    {
        stdlib::register_standard_operators();
        const auto select = values<Int>(0, 1, none, none);
        const auto save = values<Bool>(true, false, false, true);
        SECTION("dictionary")
        {
            const auto left = dict_delta<Int, N>({{1, 10}});
            const auto right = dict_delta<Int, N>({{2, 20}});
            CHECK_OUTPUT(eval_node<SavedOwnedBranchReference<Book>>(select, values<Value>(left), values<Value>(right), save),
                         values<Value>(left, none, none, right));
        }
        SECTION("set")
        {
            const auto left = set_delta<Int>({1}, {});
            const auto right = set_delta<Int>({2}, {});
            CHECK_OUTPUT(eval_node<SavedOwnedBranchReference<TSS<Int>>>(select, values<Value>(left), values<Value>(right), save),
                         values<Value>(left, none, none, right));
        }
    }

    using SetBook = TSD<Int, TSS<Int>>;
    using SetRefs = TSD<Int, REF<TSS<Int>>>;

    struct PublishSetRefs
    {
        static void eval(In<"items", SetRefs> items, Out<SetRefs> out) {
            const auto dict = items.base().as_dict();
            for (const auto &key : dict.keys()) {
                out.at(key.checked_as<Int>()).set(dict.at(key).value().checked_as<TimeSeriesReference>());
            }
        }
    };

    struct SwitchSetRefs
    {
        struct CopyDelta
        {
            static void eval(In<"items", SetBook> items, Out<SetBook> out) {
                apply_delta(out.base(), capture_delta(items.base()).view());
            }
        };

        template <bool First> struct Branch
        {
            static Port<SetBook> compose(Wiring &w, Port<SetBook> a, Port<SetBook> b) {
                return wire<PublishSetRefs>(w, First ? a : b).as<SetBook>();
            }
        };
        static Port<SetBook> compose(Wiring &w, Port<N> choice, Port<SetBook> a, Port<SetBook> b) {
            const auto selected = wire<stdlib::switch_>(
                w, choice, stdlib::switch_cases({{Value{Int{0}}, fn<Branch<true>>()},
                                                 {Value{Int{1}}, fn<Branch<false>>()}}), a, b);
            return wire<CopyDelta>(w, selected.as<SetBook>());
        }
    };

    TEST_CASE("A copy of a switched reference dictionary sees the initial and replacement sets (#2482)",
              "[keyed-forwarding]")
    {
        stdlib::register_standard_operators();
        const auto first = dict_delta<Int, TSS<Int>>({{7, set_delta<Int>({1, 2}, {})}});
        const auto second = dict_delta<Int, TSS<Int>>({{7, set_delta<Int>({2, 3}, {})}});
        const auto change = dict_delta<Int, TSS<Int>>({{7, set_delta<Int>({3}, {1})}});
        CHECK_OUTPUT(eval_node<SwitchSetRefs>(values<Int>(0, 1), values<Value>(first), values<Value>(second)),
                     values<Value>(first, change));
    }

    struct LookupSet
    {
        static Port<REF<TSS<Int>>> compose(Wiring &w, NamedPort<"key", N>, Port<SetBook> source) {
            return wire<stdlib::getitem_>(w, source, wire<stdlib::const_, N>(w, Int{0})).as<REF<TSS<Int>>>();
        }
    };

    template <bool Slice> struct SkipFirstMappedSet
    {
        static Port<SetBook> compose(Wiring &w, Port<SetBook> keys, Port<SetBook> source) {
            const auto mapped = wire<stdlib::map_>(w, fn<LookupSet>(), stdlib::pass_through(source),
                                                   arg<"__keys__">(wire<stdlib::keys_>(w, keys).as<TSS<Int>>()))
                                    .as<SetBook>();
            if constexpr (Slice) { return wire<stdlib::slice_>(w, mapped, Int{1}, Int{-1}, Int{1}).as<SetBook>(); }
            else { return wire<stdlib::drop>(w, mapped, Int{1}).as<SetBook>(); }
        }
    };

    TEST_CASE("Skipping the first mapped set still subscribes to its reference (#2619)", "[keyed-forwarding]")
    {
        stdlib::register_standard_operators();
        const auto add = [](Int key, std::initializer_list<Int> members) {
            return dict_delta<Int, TSS<Int>>({{key, set_delta<Int>(members, {})}});
        };
        const auto keys = values<Value>(add(7, {0}));
        const auto source = values<Value>(add(0, {1}), add(0, {2}), add(0, {4}), add(0, {5}));
        const auto expected = values<Value>(none, add(7, {1, 2}), add(7, {4}), add(7, {5}));
        CHECK_OUTPUT(eval_node<SkipFirstMappedSet<false>>(keys, source), expected);
        CHECK_OUTPUT(eval_node<SkipFirstMappedSet<true>>(keys, source), expected);
    }

    struct MappedForwardingRefChild
    {
        static Port<REF<Book>> compose(Wiring &w, Port<Book> item) {
            const auto fwd = ForwardingMux<Book>::compose(w, wire<stdlib::const_, N>(w, Int{0}), item, item);
            return wire<SelectTarget<Book>>(w, wire<stdlib::const_, N>(w, Int{0}), fwd, fwd).as<REF<Book>>();
        }
    };
    struct PickKeyFromRefMap
    {
        static void eval(In<"m", TSD<Int, REF<Book>>, InputActivity::Active, InputValidity::Unchecked> m, In<"k", N> k,
                         Out<REF<Book>> out) {
            const auto  dict = m.base().as_dict();
            const Value key{k.value()};
            if (dict.contains(key.view()) && dict.at(key.view()).valid()) {
                out.set(dict.at(key.view()).value().checked_as<TimeSeriesReference>());
            } else {
                out.set(TimeSeriesReference::empty());
            }
        }
    };
    struct MapExportedForwardingRefGraph
    {
        static Port<Book> compose(Wiring &w, Port<TSD<Int, Book>> shelf, Port<N> pick) {
            const auto mapped = wire<stdlib::map_>(w, fn<MappedForwardingRefChild>(), shelf).as<TSD<Int, REF<Book>>>();
            const auto sel    = wire<PickKeyFromRefMap>(w, mapped, pick).as<REF<Book>>();
            return sel.as<Book>();
        }
    };

    TEST_CASE("A higher-rank REF consumer retains a retired map child's prior keys", "[keyed-forwarding]") {
        stdlib::register_standard_operators();
        const auto shelf = values<Value>(
            dict_delta<Int, Book>({{0, dict_delta<Int, N>({{1, 10}, {2, 20}})}, {1, dict_delta<Int, N>({{2, 200}, {3, 300}})}}),
            dict_delta<Int, Book>({}, {0}));
        CHECK_OUTPUT(eval_node<MapExportedForwardingRefGraph>(shelf, values<Int>(0, 1)),
                     values<Value>(dict_delta<Int, N>({{1, 10}, {2, 20}}), dict_delta<Int, N>({{2, 200}, {3, 300}}, {1})));
    }

    struct SingleKeyActiveWatcher
    {
        static void start(In<"d", Book, InputActivity::Passive, InputValidity::Unchecked> d) {
            d.base().make_key_active(Value{Int{1}}.view());
        }
        static void eval(In<"d", Book, InputActivity::Passive, InputValidity::Unchecked> d, Out<TS<Str>> out) {
            const auto  dict = d.base().as_dict();
            const Value k{Int{1}};
            if (d.base().valid() && dict.contains(k.view()) && dict.at(k.view()).valid()) {
                out.set(std::to_string(dict.at(k.view()).value().checked_as<Int>()));
            } else {
                out.set("absent");
            }
        }
    };
    struct WatchKeyAcrossWithdrawal
    {
        static Port<TS<Str>> compose(Wiring &w, Port<N> choice, Port<Book> a, Port<Book> b) {
            const auto ref = wire<SelectTarget<Book>>(w, choice, a, b).as<REF<Book>>();
            return wire<SingleKeyActiveWatcher>(w, ref);
        }
    };

    TEST_CASE("Withdrawal wakes a single-key watcher", "[keyed-forwarding]") {
        stdlib::register_standard_operators();
        const auto a = values<Value>(dict_delta<Int, N>({{1, 10}, {2, 20}}));
        const auto b = values<Value>(dict_delta<Int, N>({{2, 200}}));
        CHECK_OUTPUT(eval_node<WatchKeyAcrossWithdrawal>(values<Int>(0, 2), a, b), values<Str>("10", "absent"));
    }

    struct DirectSelectBook
    {
        static Port<Book> compose(Wiring &w, Port<N> choice, Port<Book> a, Port<Book> b) {
            return wire<SelectTarget<Book>>(w, choice, a, b).as<Book>();
        }
    };

    TEST_CASE("R3-5b C7 unpublished target publishes then link withdraws in same cycle emits bogus empty delta",
              "[keyed-forwarding]") {
        stdlib::register_standard_operators();
        const auto a = values<Value>(none, dict_delta<Int, N>({{1, 10}}));
        const auto b = values<Value>(none, none);
        CHECK_OUTPUT(eval_node<DirectSelectBook>(values<Int>(0, 2), a, b), values<Value>(none, none));
    }

    //       list slot) to B mixes A's slot index into B.key_at_slot!
    struct MakeDictOfFixWithVacantKey
    {
        static void eval(In<"step", N> step, Out<DictOfFix> out) {
            if (step.value() == 0) {
                auto f0 = out.at(Int{100});
                Out<N>{f0.at(0), out.evaluation_time()}.set(Int{1});
                auto f1 = out.at(Int{200});
                Out<N>{f1.at(0), out.evaluation_time()}.set(Int{2});
            } else if (step.value() == 1) {
                auto   f1 = out.at(Int{200});
                Out<N> c0{f1.at(0), out.evaluation_time()};
                static_cast<void>(c0.begin_mutation(out.evaluation_time()).invalidate());
            } else if (step.value() == 2) {
                auto mut = out.begin_mutation(out.evaluation_time());
                static_cast<void>(mut.erase(Value{Int{200}}.view()));
            }
        }
    };
    struct RetargetDictOfFix
    {
        static Port<DictOfFix> compose(Wiring &w, Port<N> step_a, Port<N> choice, Port<DictOfFix> b) {
            const auto a = wire<MakeDictOfFixWithVacantKey>(w, step_a).as<DictOfFix>();
            return wire<SelectTarget<DictOfFix>>(w, choice, a, b).as<DictOfFix>();
        }
    };

    TEST_CASE("Retarget captures dictionary membership removals of vacant list keys", "[keyed-forwarding]") {
        stdlib::register_standard_operators();
        const auto b   = values<Value>(dict_delta<Int, FixList>({{999, list_delta<N>({9, 9})}}), none, none);
        const auto res = eval_node<RetargetDictOfFix>(values<Int>(0, 1, 2), values<Int>(0, none, 1), b);
        REQUIRE(res.size() == 3);
        CHECK(res[2].has_value());
        if (res[2].has_value()) {
            // Notice: at t=0 key 200 joined; at t=1 key 200 remained in dictionary membership (TS-19: clearing a child preserves
            // its key!); at t=2 A erased 200 and link retargeted to B={999:[9,9]}, so BOTH 100 and 200 left membership!
            CHECK(res[2]->view().equals(dict_delta<Int, FixList>({{999, list_delta<N>({9, 9})}}, {100, 200}).view()));
        }
    }

    struct PassAccDictOfFix
    {
        static Port<DictOfFix> compose(Wiring &, Port<DictOfFix> acc, Port<N>) { return acc; }
    };

    struct DirectSelectDictOfFix
    {
        static Port<DictOfFix> compose(Wiring &w, Port<N> choice, Port<DictOfFix> left, Port<DictOfFix> right) {
            return wire<SelectTarget<DictOfFix>>(w, choice, left, right).as<DictOfFix>();
        }
    };

    struct OrderedReduceSelectDictOfFix
    {
        static Port<DictOfFix> compose(Wiring &w, Port<Book> book, Port<N> choice,
                                       Port<DictOfFix> left, Port<DictOfFix> right) {
            const auto zero = wire<SelectTarget<DictOfFix>>(w, choice, left, right).as<REF<DictOfFix>>();
            return {w, compiled::reduce_(w, book.erased(), compile_subgraph<PassAccDictOfFix>(w), zero.erased(),
                                         compiled::ReduceOrder::Ordered)};
        }
    };

    TEST_CASE("REF<TSD<Int, TSL<TS<Int>, 2>>> retarget and shrinking withdrawal report exact deltas",
              "[keyed-forwarding]") {
        stdlib::register_standard_operators();
        const auto empty = values<Value>(dict_delta<Int, N>({}));
        const auto live = values<Value>(dict_delta<Int, N>({{0, 1}}));

        // Equal-capacity retarget: slot 0 key must not be misreported as removed.
        const auto left_eq = values<Value>(dict_delta<Int, FixList>({{1, list_delta<N>({{0, 10}, {1, 20}})}}));
        const auto right_eq = values<Value>(dict_delta<Int, FixList>({{3, list_delta<N>({{0, 300}, {1, 301}})}}));
        const auto expected_eq = values<Value>(
            dict_delta<Int, FixList>({{1, list_delta<N>({{0, 10}, {1, 20}})}}),
            dict_delta<Int, FixList>({{3, list_delta<N>({{0, 300}, {1, 301}})}}, {1}));
        CHECK_OUTPUT(eval_node<DirectSelectDictOfFix>(values<Int>(0, 1), left_eq, right_eq), expected_eq);
        CHECK_OUTPUT(eval_node<OrderedReduceSelectDictOfFix>(live, values<Int>(0, 1), left_eq, right_eq), expected_eq);

        // Shrinking capacity (2 keys -> 1 key) followed by withdrawal and re-selection.
        const auto choice = values<Int>(0, 1, 2, 0);
        const auto left_shrink = values<Value>(dict_delta<Int, FixList>({
            {1, list_delta<N>({{0, 10}, {1, 20}})},
            {2, list_delta<N>({{0, 30}, {1, 40}})},
        }));
        const auto right_shrink = values<Value>(dict_delta<Int, FixList>({
            {3, list_delta<N>({{0, 300}, {1, 301}})},
        }));
        const auto expected_shrink = values<Value>(
            dict_delta<Int, FixList>({{1, list_delta<N>({{0, 10}, {1, 20}})},
                                      {2, list_delta<N>({{0, 30}, {1, 40}})}}),
            dict_delta<Int, FixList>({{3, list_delta<N>({{0, 300}, {1, 301}})}}, {1, 2}),
            dict_delta<Int, FixList>({}, {3}),
            dict_delta<Int, FixList>({{1, list_delta<N>({{0, 10}, {1, 20}})},
                                      {2, list_delta<N>({{0, 30}, {1, 40}})}}));
        CHECK_OUTPUT(eval_node<DirectSelectDictOfFix>(choice, left_shrink, right_shrink), expected_shrink);
        for (const auto &book : {empty, live}) {
            CHECK_OUTPUT(eval_node<OrderedReduceSelectDictOfFix>(book, choice, left_shrink, right_shrink),
                         expected_shrink);
        }
    }

    const TSValueTypeMetaData *book_schema() {
        auto       &registry = TypeRegistry::instance();
        const auto *key      = registry.register_scalar<Int>("int");
        return registry.tsd(key, registry.ts(key));
    }

    void set_book(TSOutput &output, DateTime time, Int key, Int value) {
        const auto view = output.view(time);
        apply_delta(view, dict_delta<Int, N>({{key, value}}).view());
    }

    std::set<Int> set_keys(const Range<ValueView> &keys) {
        std::set<Int> found;
        for (const auto &key : keys) { found.insert(key.checked_as<Int>()); }
        return found;
    }

    TEST_CASE("Assembled inputs read retained keyed producers and forward their deltas", "[keyed-forwarding]")
    {
        auto &registry = TypeRegistry::instance();
        const auto *book = book_schema();
        const auto endpoint = TSEndpointSchema::peered(book);
        const auto stop = MIN_ST + MIN_TD;
        const auto move = stop + MIN_TD;
        const auto withdrawal = move + MIN_TD;
        const Value zero{Int{0}};
        for (const bool is_list : {false, true})
        {
            CAPTURE(is_list);
            const auto *schema = is_list ? registry.tsl(book, 2)
                                         : registry.tsb("AssembledForwardingBook", {{"book", book}, {"sibling", book}});
            const auto annotation = is_list ? TSEndpointSchema::non_peered_list(schema, endpoint)
                                            : TSEndpointSchema::non_peered(schema, {endpoint, endpoint});
            const auto *root_schema = registry.un_named_tsb({{"books", schema}});
            TSOutput first{book}, second{book}, forwarding{endpoint};
            TSInput input{TSInputBuilderFactory::checked_builder_for(
                *root_schema, TSEndpointSchema::non_peered(root_schema, {annotation}))};
            const auto assembled_at = [&](DateTime time) {
                const auto parent = input.view(nullptr, time);
                const auto root = parent.as_bundle();
                return root.field("books");
            };
            const auto child = [is_list](const TSInputView &parent, std::size_t index) {
                if (is_list)
                {
                    const auto list = parent.as_list();
                    return list[index];
                }
                const auto bundle = parent.as_bundle();
                return bundle.field(index == 0 ? "book" : "sibling");
            };
            const auto book_delta = [&](const Value &captured) {
                const auto delta = captured.view().as_bundle();
                return is_list ? delta.at("modified").as_map().at(zero.view()) : delta.at("book");
            };

            set_book(first, MIN_ST, 1, 10);
            set_book(second, MIN_ST, 2, 20);
            forwarding.view(MIN_ST).bind_forwarding_target(first.view(MIN_ST));
            const auto initial = assembled_at(MIN_ST);
            child(initial, 0).bind_output(forwarding.view(MIN_ST));
            child(initial, 1).bind_output(second.view(MIN_ST));

            forwarding.view(MIN_DT).clear_forwarding_target();
            const auto stopped = assembled_at(stop);
            CHECK(stopped.valid());
            CHECK(stopped.all_valid());
            CHECK_FALSE(stopped.modified());
            const auto held = child(stopped, 0);
            REQUIRE(held.valid());
            const auto assembled = stopped.value();
            const auto aggregate_child = is_list ? assembled.as_list().at(0) : assembled.as_bundle().at("book");
            CHECK(aggregate_child.equals(held.value()));

            forwarding.view(move).bind_forwarding_target_sampled(second.view(move));
            const auto moved = assembled_at(move);
            const auto expected_move = dict_delta<Int, N>({{2, 20}}, {1});
            REQUIRE(moved.modified());
            const auto moved_delta = capture_delta(moved);
            CHECK(book_delta(moved_delta).equals(expected_move.view()));

            forwarding.view(withdrawal).clear_forwarding_target_sampled();
            const auto withdrawn = assembled_at(withdrawal);
            const auto expected_withdrawal = dict_delta<Int, N>({}, {2});
            CHECK(withdrawn.valid());
            CHECK_FALSE(withdrawn.all_valid());
            CHECK_FALSE(child(withdrawn, 0).valid());
            REQUIRE(withdrawn.modified());
            const auto withdrawn_delta = capture_delta(withdrawn);
            CHECK(book_delta(withdrawn_delta).equals(expected_withdrawal.view()));
            if (is_list)
            {
                const auto delta = withdrawn.delta_value().as_bundle();
                CHECK(delta.at("modified").as_map().contains(zero.view()));
            }
        }
    }

    template <typename T>
    struct KeyedSwitchCombiner
    {
        static Port<T> compose(Wiring &w, Port<T> accumulator, Port<T> member)
        {
            const auto size = wire<stdlib::len_>(w, member).template as<N>();
            return ForwardingMux<T, 1, 2>::compose(w, size, accumulator, member);
        }
    };

    template <typename T, compiled::ReduceOrder Order>
    struct ReduceWithKeyedSwitch
    {
        static Port<T> compose(Wiring &w, Port<TSD<Int, T>> members, Port<T> zero)
        {
            return {w, compiled::reduce_(w, members.erased(), compile_subgraph<KeyedSwitchCombiner<T>>(w),
                                         zero.erased(), Order)};
        }
    };

    struct OrderedReduceWithLateKeyedZero
    {
        static Port<Book> compose(Wiring &w, Port<TSD<Int, Book>> members, Port<N> choice,
                                  Port<Book> left, Port<Book> right)
        {
            const auto zero = ForwardingMux<Book>::compose(w, choice, left, right);
            return {w, compiled::reduce_(w, members.erased(), compile_subgraph<ForwardingMux<Book>::LeftBranch>(w),
                                         zero.erased(), compiled::ReduceOrder::Ordered)};
        }
    };

    TEST_CASE("Keyed reduce output follows an initially unbound switch", "[keyed-forwarding]")
    {
        stdlib::register_standard_operators();
        const auto zero = values<Value>(dict_delta<Int, N>({{9, 90}}));
        const auto member = dict_delta<Int, N>({{1, 10}});
        const auto tick = dict_delta<Int, N>({{2, 20}});
        const auto shelf = values<Value>(dict_delta<Int, Book>({{0, member}}), dict_delta<Int, Book>({{0, tick}}));
        SECTION("Ordered dictionary combiner")
        {
            using Graph = ReduceWithKeyedSwitch<Book, compiled::ReduceOrder::Ordered>;
            CHECK_OUTPUT(eval_node<Graph>(shelf, zero),
                         values<Value>(dict_delta<Int, N>({{9, 90}}), dict_delta<Int, N>({{1, 10}, {2, 20}}, {9})));
        }
        SECTION("Ordered set combiner")
        {
            using Keys = TSS<Int>;
            using Graph = ReduceWithKeyedSwitch<Keys, compiled::ReduceOrder::Ordered>;
            const auto input = values<Value>(dict_delta<Int, Keys>({{0, set_delta<Int>({1}, {})}}),
                                             dict_delta<Int, Keys>({{0, set_delta<Int>({2}, {})}}));
            CHECK_OUTPUT(eval_node<Graph>(input, values<Value>(set_delta<Int>({9}, {}))),
                         values<Value>(set_delta<Int>({9}, {}), set_delta<Int>({1, 2}, {9})));
        }
        SECTION("Late zero of an empty ordered reduction")
        {
            CHECK_OUTPUT(eval_node<OrderedReduceWithLateKeyedZero>(
                             values<Value>(dict_delta<Int, Book>({})), values<Int>(none, 0, 1),
                             values<Value>(member), values<Value>(tick)),
                         values<Value>(none, member, dict_delta<Int, N>({{2, 20}}, {1})));
        }
        SECTION("Associative dictionary combiner with a zero")
        {
            using Graph = ReduceWithKeyedSwitch<Book, compiled::ReduceOrder::Associative>;
            CHECK_OUTPUT(eval_node<Graph>(shelf, zero), values<Value>(member, tick));
        }
    }

    TEST_CASE("Forwarding output tree attaches to a keyed endpoint before its first producer", "[keyed-forwarding]")
    {
        const auto *schema = book_schema();
        const auto endpoint = TSEndpointSchema::peered(schema);
        const auto next = MIN_ST + MIN_TD;
        TSOutput producer{schema}, inner{endpoint}, outer{endpoint};
        set_book(producer, MIN_ST, 1, 10);
        CHECK(resolve_forwarding_source(inner.view(MIN_ST)).handle().same_as(inner.view(MIN_ST).handle()));
        CHECK(bind_forwarding_output_tree_to_source(outer.view(MIN_ST), inner.view(MIN_ST), false,
                                                   ForwardingSourceMode::ResolveCurrentTarget));
        REQUIRE(outer.view(MIN_ST).forwarding_target().same_as(inner.view(MIN_ST).handle()));
        REQUIRE_FALSE(outer.view(MIN_ST).valid());

        inner.view(next).bind_forwarding_target(producer.view(next));
        const auto after = outer.view(next);
        CHECK(after.valid());
        CHECK(set_keys(after.as_dict().keys()) == std::set<Int>{1});
        CHECK(resolve_forwarding_source(inner.view(next)).handle().same_as(producer.view(next).handle()));
    }

    TEST_CASE("An empty whole TSD write preserves the forwarding sample", "[keyed-forwarding]")
    {
        const auto *schema = book_schema();
        TSOutput producer{schema}, link{TSEndpointSchema::peered(schema)};
        const Value empty{ValuePlanFactory::instance().type_for(schema->value_schema)};
        apply_current_value(producer.view(MIN_ST), empty.view());
        const auto now = MIN_ST + MIN_TD;
        const auto source = producer.view(now);
        auto writer = link.view(now);
        writer.bind_forwarding_target_sampled(source);
        REQUIRE(writer.modified());
        REQUIRE(writer.as_dict().key_set().modified());
        REQUIRE(writer.delta_value().has_value());

        apply_current_value(writer, empty.view());
        CHECK(writer.last_modified_time() == now);
        CHECK(writer.modified());
        CHECK(writer.as_dict().key_set().last_modified_time() == now);
        CHECK(writer.as_dict().key_set().modified());
        CHECK(writer.delta_value().has_value());
        CHECK_FALSE(source.modified());
        CHECK_FALSE(source.as_dict().key_set().modified());
    }

    TEST_CASE("whole TSD cancellation restores each sampled writer clock", "[keyed-forwarding]")
    {
        const auto *schema = book_schema();
        TSOutput producer{schema}, other{schema}, link{TSEndpointSchema::peered(schema)};
        const Value empty{ValuePlanFactory::instance().type_for(schema->value_schema)};
        const auto sample = MIN_ST + MIN_TD;
        const auto move = sample + MIN_TD;
        const auto now = move + MIN_TD;
        const auto update = dict_delta<Int, N>({{1, 22}});
        const auto held = GENERATE(false, true);
        CAPTURE(held);
        if (held) { set_book(producer, MIN_ST, 1, 11); }
        else { apply_current_value(producer.view(MIN_ST), empty.view()); }
        apply_current_value(other.view(MIN_ST), empty.view());
        link.view(sample).bind_forwarding_target_sampled(producer.view(sample));
        SECTION("plain sample") {}
        SECTION("sampled round trip")
        {
            auto writer = link.view(move);
            writer.bind_forwarding_target_sampled(other.view(move));
            REQUIRE(writer.modified());
            REQUIRE(writer.as_dict().key_set().modified());
            writer.bind_forwarding_target_sampled(producer.view(move));
            REQUIRE(writer.last_modified_time() == sample);
            REQUIRE(writer.as_dict().key_set().last_modified_time() == sample);
            REQUIRE_FALSE(writer.delta_value().has_value());
        }
        auto writer = link.view(now);
        REQUIRE(writer.last_modified_time() == sample);
        REQUIRE(writer.as_dict().key_set().last_modified_time() == sample);
        apply_current_value(writer, held ? empty.view() : update.view().as_bundle().at("modified"));
        REQUIRE(writer.modified());
        REQUIRE(writer.as_dict().key_set().modified());
        if (held) { apply_delta(writer, update.view()); }
        else { apply_delta(writer, dict_delta<Int, N>({}, {1}).view()); }
        CHECK(writer.modified() == held);
        CHECK(writer.last_modified_time() == (held ? now : sample));
        CHECK(writer.delta_value().has_value() == held);
        CHECK_FALSE(writer.as_dict().key_set().modified());
        CHECK(writer.as_dict().key_set().last_modified_time() == sample);
        CHECK(producer.view(now).last_modified_time() == (held ? now : MIN_ST));
        const auto source = producer.view(now);
        CHECK(source.as_dict().key_set().last_modified_time() == MIN_ST);
        const auto alternate = other.view(now);
        CHECK(alternate.last_modified_time() == MIN_ST);
        CHECK(alternate.as_dict().key_set().last_modified_time() == MIN_ST);
    }

    TEST_CASE("whole TSD cancellation retains a later value tick and an earlier key sample", "[keyed-forwarding]")
    {
        const auto *schema = book_schema();
        TSOutput producer{schema}, link{TSEndpointSchema::peered(schema)};
        const auto sample = MIN_ST + MIN_TD;
        const auto update = sample + MIN_TD;
        const auto now = update + MIN_TD;
        set_book(producer, MIN_ST, 1, 11);
        link.view(sample).bind_forwarding_target_sampled(producer.view(sample));
        set_book(producer, update, 1, 22);
        auto writer = link.view(now);
        REQUIRE(writer.last_modified_time() == update);
        REQUIRE(writer.as_dict().key_set().last_modified_time() == sample);
        const Value empty{ValuePlanFactory::instance().type_for(schema->value_schema)};
        apply_current_value(writer, empty.view());
        REQUIRE(writer.as_dict().key_set().modified());
        apply_delta(writer, dict_delta<Int, N>({{1, 33}}).view());
        CHECK(writer.last_modified_time() == now);
        CHECK(writer.as_dict().key_set().last_modified_time() == sample);
    }

    TEST_CASE("a direct peered writer sees nested whole TSD cancellation", "[keyed-forwarding]")
    {
        const auto *schema = schema_descriptor<TSD<Int, Book>>::ts_meta();
        TSOutput producer{schema}, link{TSEndpointSchema::peered(schema)};
        apply_delta(producer.view(MIN_ST), dict_delta<Int, Book>({{1, dict_delta<Int, N>({})}}).view());
        const auto now = MIN_ST + MIN_TD;
        auto writer = link.view(now);
        writer.bind_forwarding_target(producer.view(now));
        const auto prior = writer.last_modified_time();
        struct Counter final : Notifiable
        {
            void notify(DateTime) override { ++calls; }
            int calls{0};
        } observer;
        producer.data_view().subscribe(&observer);
        auto unsubscribe = make_scope_exit([&] { producer.data_view().unsubscribe(&observer); });
        const auto insert = dict_delta<Int, N>({{1, 11}});
        const auto inner = insert.view().as_bundle().at("modified");
        const Value key{Int{1}};
        MapBuilder whole{key.view().binding(), inner.binding()};
        whole.set_item(key.view(), inner);
        apply_current_value(writer, whole.build().view());
        REQUIRE(writer.modified());
        REQUIRE(observer.calls == 1);
        auto child = writer.as_dict().at(key.view());
        REQUIRE(child.as_dict().begin_mutation(now).erase(key.view()));
        CHECK_FALSE(producer.view(now).modified());
        CHECK(observer.calls == 1);
        CHECK_FALSE(writer.modified());
        CHECK(writer.last_modified_time() == prior);
        CHECK_FALSE(writer.delta_value().has_value());
        CHECK_FALSE(writer.as_dict().key_set().modified());
    }

    TEST_CASE("a cancelled write rewinds every link of a forwarding chain", "[keyed-forwarding]")
    {
        // A whole write goes link by link, a delta to the producer (hgraph#2196).
        const auto run = [](const TSValueTypeMetaData *schema, const Value &start, const Value &more, const Value &undo) {
            const auto next = MIN_ST + MIN_TD;
            TSOutput   producer{schema}, near{TSEndpointSchema::peered(schema)}, far{TSEndpointSchema::peered(schema)};
            apply_delta(producer.view(MIN_ST), start.view());
            near.view(MIN_ST).bind_forwarding_target(producer.view(MIN_ST));
            far.view(MIN_ST).bind_forwarding_target(near.view(MIN_ST));
            const auto prior_near = near.view(MIN_ST).last_modified_time();
            const auto prior_far  = far.view(MIN_ST).last_modified_time();
            TSOutput   scratch{schema};
            apply_delta(scratch.view(MIN_ST), start.view());
            apply_delta(scratch.view(next), more.view());
            const Value whole{scratch.view(next).value()};
            auto        now = next;
            for (const bool observed : {false, true})
            {
                CAPTURE(observed);
                REQUIRE(far.view(now).begin_mutation(now).copy_value_from(whole.view()));
                REQUIRE(producer.view(now).modified());
                REQUIRE(near.view(now).modified());
                REQUIRE(far.view(now).modified());
                if (observed) { apply_observed_delta(far.view(now), undo.view()); }
                else { apply_delta(far.view(now), undo.view()); }
                CHECK_FALSE(producer.view(now).modified());
                CHECK_FALSE(near.view(now).modified());
                CHECK_FALSE(far.view(now).modified());
                CHECK(near.view(now).last_modified_time() == prior_near);
                CHECK(far.view(now).last_modified_time() == prior_far);
                now += MIN_TD;
            }
            apply_delta(far.view(now), more.view());
            CHECK(near.view(now).modified());
            CHECK(far.view(now).modified());
        };
        SECTION("set")
        {
            run(ts_type<TSS<Int>>(), set_delta<Int>({5}, {}), set_delta<Int>({8}, {}), set_delta<Int>({}, {8}));
        }
        SECTION("dictionary")
        {
            run(book_schema(), dict_delta<Int, N>({}), dict_delta<Int, N>({{8, 8}}), dict_delta<Int, N>({}, {8}));
        }
        SECTION("list")
        {
            const auto       *schema = ts_type<TSL<TSS<Int>, 1>>();
            TSOutput          scratch{schema};
            std::vector<Value> deltas;
            auto              now = MIN_ST;
            for (const auto &delta : {set_delta<Int>({5}, {}), set_delta<Int>({8}, {}), set_delta<Int>({}, {8})})
            {
                const auto root = scratch.view(now);
                apply_delta(root.indexed_child_at(0), delta.view());
                deltas.emplace_back(root.delta_value());
                now += MIN_TD;
            }
            run(schema, deltas[0], deltas[1], deltas[2]);
        }
    }

    TEST_CASE("Keyed delta write-through requires a bound producer", "[keyed-forwarding]")
    {
        const auto *schema = book_schema();
        const auto endpoint = TSEndpointSchema::peered(schema);
        TSOutput producer{schema}, inner{endpoint}, outer{endpoint};
        const auto delta = dict_delta<Int, N>({{1, 10}});
        constexpr auto error = "TSInput target-link delta write-through requires a bound target output";

        outer.view(MIN_ST).bind_forwarding_target(inner.view(MIN_ST));
        REQUIRE(outer.view(MIN_ST).forwarding_bound());
        REQUIRE_FALSE(inner.view(MIN_ST).forwarding_bound());
        CHECK_THROWS_WITH(apply_delta(outer.view(MIN_ST), delta.view()), error);
        CHECK_THROWS_WITH(apply_observed_delta(outer.view(MIN_ST), delta.view()), error);

        const auto attach = MIN_ST + MIN_TD;
        inner.view(attach).bind_forwarding_target(producer.view(attach));
        REQUIRE_FALSE(outer.view(attach).valid());
        apply_delta(outer.view(attach), delta.view());
        REQUIRE(producer.view(attach).valid());

        const auto next = attach + MIN_TD;
        const auto observed = dict_delta<Int, N>({{2, 20}});
        apply_observed_delta(outer.view(next), observed.view());
        const auto owned = producer.view(next);
        CHECK(set_keys(owned.as_dict().keys()) == std::set<Int>{1, 2});
    }

    TEST_CASE("Keyed forwarding rejects cycles without disturbing the existing binding", "[keyed-forwarding]")
    {
        const auto *schema = book_schema();
        const auto endpoint = TSEndpointSchema::peered(schema);
        TSOutput source{schema}, first{endpoint}, second{endpoint}, third{endpoint};

        SECTION("An unpublished endpoint rejects a direct or indirect cycle")
        {
            CHECK_THROWS_AS(first.view(MIN_DT).bind_forwarding_target(first.view(MIN_DT)), std::logic_error);
            second.view(MIN_DT).bind_forwarding_target(first.view(MIN_DT));
            CHECK_THROWS_AS(first.view(MIN_DT).bind_forwarding_target(second.view(MIN_DT)), std::logic_error);
            CHECK_FALSE(first.view(MIN_DT).forwarding_bound());
            CHECK(second.view(MIN_DT).forwarding_target().same_as(first.view(MIN_DT).handle()));

            set_book(source, MIN_ST, 1, 10);
            first.view(MIN_ST).bind_forwarding_target(source.view(MIN_ST));
            const auto observed = second.view(MIN_ST);
            CHECK(set_keys(observed.as_dict().keys()) == std::set<Int>{1});
        }
        SECTION("A sampled rebind leaves a published chain intact")
        {
            set_book(source, MIN_ST, 1, 10);
            first.view(MIN_DT).bind_forwarding_target(source.view(MIN_DT));
            second.view(MIN_DT).bind_forwarding_target(first.view(MIN_DT));
            third.view(MIN_DT).bind_forwarding_target(second.view(MIN_DT));

            const auto next = MIN_ST + MIN_TD;
            CHECK_THROWS_AS(first.view(next).bind_forwarding_target_sampled(third.view(next)), std::logic_error);
            CHECK(first.view(next).forwarding_target().same_as(source.view(next).handle()));
            CHECK(resolve_forwarding_source(third.view(next)).handle().same_as(source.view(next).handle()));
            CHECK_FALSE(third.view(next).modified());

            set_book(source, next, 2, 20);
            const auto observed = third.view(next);
            CHECK(observed.modified());
            CHECK(set_keys(observed.as_dict().keys()) == std::set<Int>{1, 2});
        }
    }

    struct ObserveInitialBookReference
    {
        static void eval(In<"book", REF<Book>> book, Out<TS<Bool>> out)
        {
            out.set(book.modified() && book.value().has_output());
        }
    };

    struct InitialBookReferenceGraph
    {
        static Port<TS<Bool>> compose(Wiring &w, Port<Book> book)
        {
            return wire<ObserveInitialBookReference>(w, book);
        }
    };

    TEST_CASE("A keyed ordinary-to-REF edge samples its first graph observation", "[keyed-forwarding]")
    {
        stdlib::register_standard_operators();
        // Replay never publishes a dictionary. Only graph startup can
        // make the active REF input observe the ordinary output's designation.
        CHECK_OUTPUT(eval_node<InitialBookReferenceGraph>(values<Value>(none)), values<Bool>(true));
    }

    TEST_CASE("Sampled rebind to the followed keyed endpoint is silent", "[keyed-forwarding]")
    {
        struct Counter final : Notifiable
        {
            void notify(DateTime) override { ++calls; }
            int calls{0};
        };

        const auto *schema = book_schema();
        const auto endpoint = TSEndpointSchema::peered(schema);
        const auto next = MIN_ST + MIN_TD;
        TSOutput book{schema}, other{schema}, forwarding{endpoint};
        set_book(book, MIN_ST, 1, 10);
        forwarding.view(MIN_ST).bind_forwarding_target(book.view(MIN_ST));
        Counter notifier;
        TSInput input{TSInputBuilderFactory::checked_builder_for(*schema, endpoint)};
        auto initial = input.view(&notifier, MIN_ST);
        initial.bind_output(forwarding.view(MIN_ST));
        initial.make_active();

        bool ticked = false;
        SECTION("The producer holds its value") {}
        SECTION("A real producer tick keeps its own delta")
        {
            set_book(book, next, 2, 20);
            ticked = true;
        }
        SECTION("Returning to the prior producer adds no notification")
        {
            set_book(other, MIN_ST, 3, 30);
            input.view(&notifier, next).bind_output_sampled(other.view(next), next);
        }
        const auto calls_before_rebind = notifier.calls;
        auto view = input.view(&notifier, next);
        view.bind_output_sampled(forwarding.view(next), next);
        CHECK(notifier.calls == calls_before_rebind);
        CHECK(view.valid());
        CHECK(view.modified() == ticked);
        CHECK_FALSE(view.delta_is_sampled_rebind());
        const auto dictionary = view.as_dict();
        CHECK(set_keys(dictionary.modified_keys()) == (ticked ? std::set<Int>{2} : std::set<Int>{}));
    }

    TEST_CASE("Restored follower adopts its endpoint when the endpoint restores later", "[keyed-forwarding]") {
        const auto *schema   = book_schema();
        const auto  endpoint = TSEndpointSchema::peered(schema);
        const auto  later    = MIN_ST + MIN_TD;
        TSOutput    a{schema}, b{schema};
        set_book(a, MIN_ST, 1, 10);
        set_book(b, MIN_ST, 2, 20);
        TSOutput inner{endpoint}, outer{endpoint};
        inner.view(MIN_ST).bind_forwarding_target(a.view(MIN_ST));
        outer.view(MIN_ST).bind_forwarding_target(inner.view(MIN_ST));
        const auto inner_checkpoint = inner.view(MIN_ST).checkpoint_forwarding();
        const auto outer_checkpoint = outer.view(MIN_ST).checkpoint_forwarding();

        TSOutput restored_inner{endpoint}, restored_outer{endpoint};
        restored_outer.view(MIN_ST).restore_checkpoint_forwarding(restored_inner.view(MIN_ST), outer_checkpoint);
        CHECK_FALSE(restored_outer.view(MIN_ST).valid());
        restored_inner.view(MIN_ST).restore_checkpoint_forwarding(a.view(MIN_ST), inner_checkpoint);
        REQUIRE(restored_outer.view(MIN_ST).valid());
        restored_inner.view(later).bind_forwarding_target_sampled(b.view(later));
        const auto out = restored_outer.view(later);
        CHECK(out.forwarding_target().same_as(restored_inner.view(later).handle()));
        CHECK(resolve_forwarding_source(out.borrowed_ref()).handle().same_as(b.view(later).handle()));
        const auto out_dict = out.as_dict();
        CHECK(set_keys(out_dict.removed_keys()) == std::set<Int>{1});
        CHECK(set_keys(out_dict.added_keys()) == std::set<Int>{2});
    }

    TEST_CASE("Producer destruction clears the value while followers retain live endpoints", "[keyed-forwarding][lifetime]") {
        const auto             *schema   = book_schema();
        const auto              endpoint = TSEndpointSchema::peered(schema);
        std::optional<TSOutput> producer{std::in_place, schema};
        set_book(*producer, MIN_ST, 1, 10);
        TSOutput inner{endpoint}, middle{endpoint}, outer{endpoint};
        inner.view(MIN_ST).bind_forwarding_target(producer->view(MIN_ST));
        middle.view(MIN_ST).bind_forwarding_target(inner.view(MIN_ST));
        outer.view(MIN_ST).bind_forwarding_target(middle.view(MIN_ST));
        REQUIRE(outer.view(MIN_ST).valid());

        SECTION("The innermost endpoint is still running") {}
        SECTION("The innermost endpoint stopped first") {
            inner.view(MIN_DT).clear_forwarding_target();
            CHECK_FALSE(inner.view(MIN_ST).valid());
            CHECK(outer.view(MIN_ST).valid());
        }
        producer.reset();
        const auto move = MIN_ST + MIN_TD;
        CHECK_FALSE(inner.view(move).forwarding_bound());
        CHECK(middle.view(move).forwarding_target().same_as(inner.view(move).handle()));
        CHECK(outer.view(move).forwarding_target().same_as(middle.view(move).handle()));
        for (auto *link : {&inner, &middle, &outer}) {
            const auto view = link->view(move);
            CHECK_FALSE(view.valid());
            CHECK(view.as_dict().empty());
        }

        TSOutput replacement{schema};
        set_book(replacement, move, 2, 20);
        inner.view(move).bind_forwarding_target_sampled(replacement.view(move));
        const auto rebound = outer.view(move);
        CHECK(rebound.valid());
        CHECK(set_keys(rebound.as_dict().keys()) == std::set<Int>{2});
    }

    TEST_CASE("Ordinary keyed output binding uses the sampled transition clock", "[keyed-forwarding]")
    {
        const auto *schema = book_schema();
        const auto endpoint = TSEndpointSchema::peered(schema);
        const auto move = MIN_ST + MIN_TD;
        TSOutput a{schema}, b{schema}, inner{endpoint}, outer{endpoint};
        SECTION("Moves between unpublished producers stay silent")
        {
            inner.view(MIN_ST).bind_forwarding_target(a.view(MIN_ST));
            inner.view(move).bind_forwarding_target(b.view(move));
            CHECK_FALSE(inner.view(move).valid());
            CHECK_FALSE(inner.view(move).modified());
        }
        SECTION("An unpublished round trip keeps the withdrawn forwarding output unmodified at never")
        {
            TSOutput transient{schema}, unpublished{schema};
            const auto next = move + MIN_TD;
            set_book(a, MIN_ST, 1, 10);
            inner.view(MIN_ST).bind_forwarding_target(a.view(MIN_ST));
            TSInput follower{TSInputBuilderFactory::checked_builder_for(*schema, endpoint)};
            follower.view(nullptr, MIN_ST).bind_output(inner.view(MIN_ST));

            inner.view(move).bind_forwarding_target_sampled(b.view(move));
            CHECK_FALSE(inner.view(move).valid());
            CHECK_FALSE(inner.view(move).modified());
            CHECK(inner.view(move).last_modified_time() == MIN_DT);
            const auto withdrawn_input = follower.view(nullptr, move);
            CHECK_FALSE(withdrawn_input.valid());
            CHECK(withdrawn_input.modified());
            const auto withdrawn_dict = withdrawn_input.as_dict();
            CHECK(set_keys(withdrawn_dict.removed_keys()) == std::set<Int>{1});

            set_book(transient, next, 2, 20);
            inner.view(next).bind_forwarding_target_sampled(transient.view(next));
            inner.view(next).bind_forwarding_target_sampled(unpublished.view(next));
            CHECK_FALSE(inner.view(next).modified());
            CHECK(inner.view(next).last_modified_time() == MIN_DT);
            CHECK_FALSE(follower.view(nullptr, next).modified());
        }
        SECTION("Binding back to the prior producer cancels the round trip")
        {
            set_book(a, MIN_ST, 1, 10);
            set_book(b, MIN_ST, 2, 20);
            inner.view(MIN_ST).bind_forwarding_target(a.view(MIN_ST));
            outer.view(MIN_ST).bind_forwarding_target(inner.view(MIN_ST));
            inner.view(move).bind_forwarding_target_sampled(b.view(move));
            outer.view(move).bind_forwarding_target(a.view(move));
            const auto rebound = outer.view(move);
            CHECK_FALSE(rebound.modified());
            CHECK_FALSE(rebound.as_dict().key_set().modified());
        }
    }

    struct InsertObserver final : SlotObserver
    {
        std::size_t insertions{0};
        void        on_capacity(std::size_t, std::size_t) override {}
        void        on_insert(std::size_t) override { ++insertions; }
        void        on_remove(std::size_t) override {}
        void        on_erase(std::size_t) override {}
        void        on_clear() override {}
    };

    TEST_CASE("A keyed round trip restores the key-set clock and slot observer", "[keyed-forwarding]") {
        const auto    *schema   = book_schema();
        const auto     endpoint = TSEndpointSchema::peered(schema);
        const auto     move     = MIN_ST + MIN_TD;
        InsertObserver observer;
        TSOutput       a{schema}, b{schema}, inner{endpoint}, outer{endpoint};
        set_book(a, MIN_ST, 1, 10);
        set_book(b, MIN_ST, 2, 20);
        inner.view(MIN_ST).bind_forwarding_target(a.view(MIN_ST));
        outer.view(MIN_ST).bind_forwarding_target(inner.view(MIN_ST));
        const auto before = outer.view(MIN_ST);
        auto       keys   = before.as_dict().key_set().data_view().borrowed_ref();
        keys.as_set().subscribe_slot_observer(&observer);
        auto detach = make_scope_exit([&] { keys.as_set().unsubscribe_slot_observer(&observer); });

        bool ticked = false;
        SECTION("The prior producer stays idle") {}
        SECTION("The prior producer ticks in the move cycle") {
            set_book(a, move, 5, 50);
            ticked = true;
        }
        inner.view(move).bind_forwarding_target_sampled(b.view(move));
        outer.view(move).bind_forwarding_target_sampled(a.view(move));
        const auto after = outer.view(move);
        CHECK(after.modified() == ticked);
        CHECK(after.as_dict().key_set().modified() == ticked);
        const auto after_dict = after.as_dict();
        CHECK(set_keys(after_dict.removed_keys()).empty());
        CHECK(set_keys(after_dict.added_keys()) == (ticked ? std::set<Int>{5} : std::set<Int>{}));
        const auto insertions = observer.insertions;
        set_book(b, move + MIN_TD, 3, 30);
        CHECK(observer.insertions == insertions);
        set_book(a, move + MIN_TD, 4, 40);
        CHECK(observer.insertions == insertions + 1);
    }

    TEST_CASE("A set link follows a dictionary forwarding key-set projection", "[keyed-forwarding]") {
        const auto *schema     = book_schema();
        const auto *set_schema = TypeRegistry::instance().tss(schema->key_type());
        const auto  move       = MIN_ST + MIN_TD;
        const auto  withdrawal = move + MIN_TD;
        TSOutput    a{schema}, b{schema}, dictionary{TSEndpointSchema::peered(schema)};
        TSOutput    keys{TSEndpointSchema::peered(set_schema)};
        set_book(a, MIN_ST, 1, 10);
        set_book(b, MIN_ST, 2, 20);
        dictionary.view(MIN_ST).bind_forwarding_target(a.view(MIN_ST));
        const auto dictionary_view = dictionary.view(MIN_ST);
        const auto key_set = dictionary_view.as_dict().key_set();
        const auto a_view = a.view(MIN_ST);
        const auto owned = a_view.as_dict().key_set();
        const auto &forwarding_ops = key_set.data_view().ops();
        const auto &owned_ops = owned.data_view().ops();
        CHECK(forwarding_ops.capture_delta_impl == owned_ops.capture_delta_impl);
        CHECK(forwarding_ops.current_state_ops == owned_ops.current_state_ops);
        keys.view(MIN_ST).bind_forwarding_target(key_set);
        REQUIRE(keys.view(MIN_ST).valid());

        TSInput key_input{TSInputBuilderFactory::checked_builder_for(*set_schema, TSEndpointSchema::peered(set_schema))};
        key_input.view(nullptr, MIN_ST).bind_output(keys.view(MIN_ST));

        dictionary.view(move).bind_forwarding_target_sampled(b.view(move));
        const auto moved = keys.view(move);
        CHECK(set_keys(moved.as_set().added_values()) == std::set<Int>{2});
        CHECK(set_keys(moved.as_set().removed_values()) == std::set<Int>{1});
        dictionary.view(withdrawal).clear_forwarding_target_sampled();
        CHECK_FALSE(dictionary.view(withdrawal).valid());
        CHECK_FALSE(dictionary.view(withdrawal).modified());
        CHECK(dictionary.view(withdrawal).last_modified_time() == MIN_DT);
        const auto withdrawn = keys.view(withdrawal);
        CHECK_FALSE(withdrawn.valid());
        CHECK_FALSE(withdrawn.modified());
        CHECK(withdrawn.last_modified_time() == MIN_DT);
        const auto withdrawn_input = key_input.view(nullptr, withdrawal);
        CHECK_FALSE(withdrawn_input.valid());
        CHECK(withdrawn_input.modified());
        const auto withdrawn_set = withdrawn_input.as_set();
        CHECK(set_keys(withdrawn_set.removed_values()) == std::set<Int>{2});
    }

    TEST_CASE("Two moves through unpublished producers retain the first producer", "[keyed-forwarding]") {
        const auto *schema   = book_schema();
        const auto  endpoint = TSEndpointSchema::peered(schema);
        const auto  move     = MIN_ST + MIN_TD;
        TSOutput    a{schema}, b{schema}, c{schema}, inner{endpoint}, outer{endpoint};
        set_book(a, MIN_ST, 1, 10);
        inner.view(MIN_ST).bind_forwarding_target(a.view(MIN_ST));
        outer.view(MIN_ST).bind_forwarding_target(inner.view(MIN_ST));
        TSInput follower{TSInputBuilderFactory::checked_builder_for(*schema, endpoint)};
        follower.view(nullptr, MIN_ST).bind_output(outer.view(MIN_ST));

        // Re-offer the followed endpoint before its first move.
        outer.view(move).bind_forwarding_target_sampled(inner.view(move));
        CHECK_FALSE(outer.view(move).modified());
        inner.view(move).bind_forwarding_target_sampled(b.view(move));
        inner.view(move).bind_forwarding_target_sampled(c.view(move));
        const auto out = outer.view(move);
        CHECK_FALSE(out.valid());
        CHECK_FALSE(out.modified());
        CHECK(out.last_modified_time() == MIN_DT);
        const auto withdrawn_input = follower.view(nullptr, move);
        CHECK_FALSE(withdrawn_input.valid());
        CHECK(withdrawn_input.modified());
        const auto withdrawn_dict = withdrawn_input.as_dict();
        CHECK(set_keys(withdrawn_dict.removed_keys()) == std::set<Int>{1});
    }

    struct KeyedSwitchChain
    {
        static Port<Book> compose(Wiring &w, Port<N> select, Port<Book> first, Port<Book> alternate, Scalar<"length", Int> length) {
            const auto fixed  = wire<stdlib::const_, N>(w, Int{0});
            auto       output = DirectBookSwitch::compose(w, select, first, alternate);
            for (Int link = 1; link < length.value(); ++link) { output = DirectBookSwitch::compose(w, fixed, output, alternate); }
            return output;
        }
    };

    // P10: a SIGNAL read at the end of the chain is O(1) in the chain's depth.
    struct ReadChainSignal
    {
        static void eval(In<"clock", TS<Int>> clock, In<"signal", SIGNAL, InputActivity::Passive, InputValidity::Unchecked> signal,
                         Out<TS<Int>> out) {
            out.set(signal.modified() ? clock.value() + 1 : clock.value());
        }
    };

    struct KeyedSwitchChainRead
    {
        static Port<TS<Int>> compose(Wiring &w, Port<N> clock, Port<N> select, Port<Book> first, Port<Book> alternate,
                                     Scalar<"length", Int> length) {
            return wire<ReadChainSignal>(w, clock, KeyedSwitchChain::compose(w, select, first, alternate, length));
        }
    };

    TEST_CASE("Direct keyed switch-chain growth, tick and move scale with link count", "[.][keyed-forwarding-scaling]") {
        stdlib::register_standard_operators();
        using Clock                                        = std::chrono::steady_clock;
        constexpr Int                     iterations       = 256;
        const auto                        first            = dict_delta<Int, N>({{0, 1}, {1, 2}});
        const auto                        alternate        = dict_delta<Int, N>({{1, 3}, {2, 4}});
        const auto                        idle_choice      = values<Int>(0);
        const auto                        idle_values      = values<Value>(first);
        const auto                        alternate_values = values<Value>(alternate);
        std::vector<std::optional<Int>>   moving_choice{0};
        std::vector<std::optional<Value>> ticking_values{first};
        std::vector<std::optional<Int>> read_clock_values;
        for (Int i = 0; i <= 8 * iterations; ++i) { read_clock_values.emplace_back(i); }
        const auto &read_clock = read_clock_values;
        for (Int i = 0; i < iterations; ++i) {
            moving_choice.emplace_back((i + 1) % 2);
            ticking_values.emplace_back(dict_delta<Int, N>({{0, i + 5}}));
        }
        const auto elapsed = [&](Int links, const auto &choices, const auto &left, std::size_t expected) {
            const auto   start  = Clock::now();
            const auto   result = eval_node<KeyedSwitchChain>(choices, left, alternate_values, links);
            const double ns     = std::chrono::duration<double, std::nano>(Clock::now() - start).count();
            REQUIRE(result.size() == expected);
            REQUIRE(result.back().has_value());
            return ns;
        };
        for (const Int links : {100, 200, 400, 800, 1600}) {
            const auto   n      = static_cast<double>(links);
            const double growth = elapsed(links, idle_choice, idle_values, 1);
            const double ticks  = elapsed(links, idle_choice, ticking_values, ticking_values.size());
            const double moves  = elapsed(links, moving_choice, idle_values, moving_choice.size());
            // An idle cycle reads the chain's SIGNAL: the clock ticks, the chain does not. The
            // read run is timed against a one-cycle run of the same graph, best of three.
            const auto read_run = [&](const std::vector<std::optional<Int>> &clock) {
                double best = 0;
                for (int repeat = 0; repeat < 3; ++repeat) {
                    const auto   start  = Clock::now();
                    const auto   result = eval_node<KeyedSwitchChainRead>(clock, idle_choice, idle_values, alternate_values, links);
                    const double ns     = std::chrono::duration<double, std::nano>(Clock::now() - start).count();
                    REQUIRE(result.size() == clock.size());
                    best = repeat == 0 ? ns : std::min(best, ns);
                }
                return best;
            };
            const double read_ns = (read_run(read_clock) - read_run({0})) / static_cast<double>(read_clock.size() - 1);
            std::cout << "keyed_switch_chain links=" << links << " growth_us_per_link=" << growth / (1000.0 * n)
                      << " tick_ns_per_link=" << (ticks - growth) / (iterations * n)
                      << " move_ns_per_link=" << (moves - growth) / (iterations * n)
                      << " signal_read_ns=" << read_ns << '\n';
        }
    }

    // Key 2 is a member from step 1 and has a value from step 2.
    struct HoldUnsetKey
    {
        static void eval(In<"step", N> step, Out<Book> out) {
            if (step.value() == 1) {
                static_cast<void>(out.at(Int{2}));
                out.at(Int{1}).set(Int{10});
            } else {
                out.at(Int{2}).set(Int{20});
            }
        }
    };

    template <typename Dict> Str valid_surfaces(const Dict &dict) {
        std::string result;
        const auto  add = [&](const ValueView &key) { result += std::to_string(key.checked_as<Int>()); };
        for (const auto key : dict.keys()) { add(key); }
        result += "|";
        for (const auto key : dict.valid_keys()) { add(key); }
        result += "|";
        for (const auto &[key, child] : dict.valid_items()) { add(key); }
        result += "|";
        for (const auto &child : dict.valid_values()) { result += std::to_string(child.value().template checked_as<Int>()) + ","; }
        return result;
    }

    struct ReadValidSurfaces
    {
        static void eval(In<"clock", N>, In<"dict", Book, InputActivity::Passive, InputValidity::Unchecked> dict,
                         Out<TS<Str>> out) {
            const auto view = dict.base().as_dict();
            out.set(valid_surfaces(view));
        }
    };

    struct ReadSwitchedValidSurfaces
    {
        static Port<TS<Str>> compose(Wiring &w, Port<N> clock, Port<N> choice, Port<Book> a, Port<N> step) {
            return wire<ReadValidSurfaces>(w, clock, ForwardingMux<Book>::compose(w, choice, a, wire<HoldUnsetKey>(w, step)));
        }
    };

    TEST_CASE("A switched dictionary's valid ranges leave out a key without a value", "[keyed-forwarding][hgraph#2356]") {
        stdlib::register_standard_operators();
        CHECK_OUTPUT(eval_node<ReadSwitchedValidSurfaces>(values<Int>(0, 1, 2, 3), values<Int>(0, 1),
                                                          values<Value>(dict_delta<Int, N>({{1, 5}})),
                                                          values<Int>(1, none, none, 2)),
                     values<Str>("1|1|1|5,", "21|1|1|10,", "21|1|1|10,", "21|21|21|20,10,"));
    }

    TEST_CASE("A forwarding dictionary output's valid ranges leave out a key without a value",
              "[keyed-forwarding][hgraph#2356]") {
        TSOutput source{ts_type<Book>()};
        TSOutput forwarding{TSEndpointSchema::peered(ts_type<Book>())};
        const Value one{Int{1}}, two{Int{2}}, ten{Int{10}};
        {
            const auto view     = source.view(MIN_ST);
            const auto dict     = view.as_dict();
            auto       mutation = dict.begin_mutation(MIN_ST);
            static_cast<void>(mutation.at(two.view()));
            mutation.set(one.view(), ten.view());
        }
        forwarding.view(MIN_ST).bind_forwarding_target_sampled(source.view(MIN_ST));
        for (const auto time : {MIN_ST, MIN_ST + MIN_TD}) {
            const auto view = forwarding.view(time);
            const auto dict = view.as_dict();
            CHECK(valid_surfaces(dict) == "21|1|1|10,");
            const auto data = dict.data_view();
            CHECK(valid_surfaces(data) == "21|1|1|10,");
        }
    }

    using Refs = TSD<Int, REF<N>>;

    // Key 1 never has a value. Step 4 adds and removes key 5 in one evaluation.
    template <typename Dict> struct ChurnUnsetKeys
    {
        static void eval(In<"step", N> step, In<"value", REF<N>, InputActivity::Passive> value, Out<Dict> out) {
            switch (step.value()) {
                case 1:
                    static_cast<void>(out.at(Int{1}));
                    if constexpr (std::is_same_v<Dict, Refs>) {
                        out.at(Int{2}).set(value.value());
                    } else {
                        out.at(Int{2}).set(Int{20});
                    }
                    break;
                case 2: REQUIRE(out.erase(Int{1})); break;
                case 3: static_cast<void>(out.at(Int{3})); break;
                default:
                    static_cast<void>(out.at(Int{5}));
                    REQUIRE(out.erase(Int{5}));
                    break;
            }
        }
    };

    template <typename Dict> struct ReadMembership
    {
        static void eval(In<"dict", Dict> dict, Out<TS<Str>> out) {
            const auto  view = dict.base().as_dict();
            std::string result;
            for (const auto key : view.added_keys()) { result += "+" + std::to_string(key.template checked_as<Int>()); }
            for (const auto key : view.removed_keys()) { result += "-" + std::to_string(key.template checked_as<Int>()); }
            out.set(result);
        }
    };

    template <typename Source, typename Read, bool Forwarded> struct ReadChurn
    {
        static Port<TS<Str>> compose(Wiring &w, Port<N> step, Port<N> value) {
            Port<Source> dict = wire<ChurnUnsetKeys<Source>>(w, step, value);
            if constexpr (Forwarded) {
                dict = ForwardingMux<Source>::compose(w, wire<stdlib::const_, N>(w, Int{0}), dict, dict);
            }
            return wire<ReadMembership<Read>>(w, dict);
        }
    };

    TEMPLATE_TEST_CASE("A reference reader is told that a key without a value was removed",
                       "[keyed-forwarding][hgraph#2368]", (ReadChurn<Book, Book, false>), (ReadChurn<Book, Refs, false>),
                       (ReadChurn<Refs, Book, false>), (ReadChurn<Refs, Book, true>)) {
        stdlib::register_standard_operators();
        CHECK_OUTPUT(eval_node<TestType>(values<Int>(1, 2, 3, 4), values<Int>(20)),
                     values<Str>("+1+2", "-1", "+3", none));
    }

    TEST_CASE("Removing a key without a reference from a linked source wakes its proxy", "[keyed-forwarding][hgraph#2368]") {
        // A link has no slot-level removals of its own to offer (P8), so this
        // erase must not throw out of the source.
        TSOutput    child{ts_type<N>()}, source{ts_type<Refs>()}, link{TSEndpointSchema::peered(ts_type<Refs>())};
        const Value one{Int{1}}, two{Int{2}}, reference{TimeSeriesReference::peered(child.view(MIN_ST))};
        {
            const auto view     = source.view(MIN_ST);
            const auto dict     = view.as_dict();
            auto       mutation = dict.begin_mutation(MIN_ST);
            static_cast<void>(mutation.at(one.view()));
            mutation.set(two.view(), reference.view());
        }
        link.view(MIN_ST).bind_forwarding_target_sampled(source.view(MIN_ST));
        const auto handle = link.view(MIN_ST).binding_for(*ts_type<Book>());

        struct Wake : Notifiable
        {
            int  count{0};
            void notify(DateTime) override { ++count; }
        } wake;
        const auto first = handle.view(MIN_ST);
        first.data_view().subscribe(&wake);
        const auto unsubscribe = make_scope_exit([&] { first.data_view().unsubscribe(&wake); });

        const auto later = MIN_ST + MIN_TD;
        {
            const auto view     = source.view(later);
            const auto dict     = view.as_dict();
            auto       mutation = dict.begin_mutation(later);
            CHECK(mutation.erase(one.view()));
        }
        CHECK(wake.count == 1);
        CHECK(handle.view(later).modified());
    }

}  // namespace
