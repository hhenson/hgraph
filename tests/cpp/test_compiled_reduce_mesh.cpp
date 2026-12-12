#include <hgraph/lib/std/component.h>
#include <hgraph/lib/std/operators/impl/higher_order_impl.h>
#include <hgraph/runtime/component_checkpoint.h>
#include <hgraph/runtime/reduce_node.h>
#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/lib/testing/runtime_support.h>
#include <hgraph/types/context_wiring.h>
#include <hgraph/types/generated.h>
#include <hgraph/types/time_series/output_mutation.h>

#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <chrono>
#include <iostream>
#include <map>

namespace {
using namespace hgraph;
using namespace hgraph::testing;
using N = TS<Int>;
using Book = TSD<Int, N>;

template <typename Op, typename Accumulator = N> struct Binary {
    static Port<Accumulator> compose(Wiring &w, Port<Accumulator> a, Port<N> b) {
        return wire<Op>(w, a, b).template as<Accumulator>();
    }
};

struct Append {
    static void eval(In<"lhs", TS<Str>> lhs, In<"rhs", N> rhs, Out<TS<Str>> out) {
        out.set(lhs.value() + std::to_string(rhs.value()));
    }
};

struct DecimalFold {
    static void eval(In<"accumulator", N> accumulator, In<"member", N> member, Out<N> out) {
        REQUIRE(member.modified());
        CHECK(member.delta_value().checked_as<Int>() == member.value());
        out.set(accumulator.value() * 10 + member.value());
    }
};

template <typename Collection, typename Accumulator, typename Op, compiled::ReduceOrder order, bool direct>
struct Reduction {
    static Port<Accumulator> compose(Wiring &w, Port<Collection> collection, Port<Accumulator> zero) {
        if constexpr (direct) {
            auto result = compiled::reduce_(w, collection.erased(), compile_subgraph<Binary<Op, Accumulator>>(w),
                                            zero.erased(), order);
            return Port<Accumulator>{w, std::move(result)};
        } else if constexpr (order == compiled::ReduceOrder::Associative) {
            return wire<stdlib::reduce_>(w, fn<Binary<Op, Accumulator>>(), collection, zero).template as<Accumulator>();
        } else {
            return wire<stdlib::reduce_>(w, fn<Binary<Op, Accumulator>>(), collection, zero,
                                         Bool{false}).template as<Accumulator>();
        }
    }
};

template <typename Collection, typename Op, compiled::ReduceOrder order>
struct ReduceSelectedCollection {
    static Port<N> compose(Wiring &w, Port<Collection> left, Port<Collection> right,
                           Port<TS<Bool>> select_right, Port<N> zero) {
        auto selected = wire<stdlib::if_then_else>(w, select_right, right, left).template as<REF<Collection>>();
        return Reduction<REF<Collection>, N, Op, order, true>::compose(w, selected, zero);
    }
};

template <typename Collection, typename Acc, typename Op, compiled::ReduceOrder order>
void check_reduce(const auto &collection, const auto &zero, const auto &expected) {
    CHECK_OUTPUT((eval_node<Reduction<Collection, Acc, Op, order, false>>(collection, zero)), expected);
    CHECK_OUTPUT((eval_node<Reduction<Collection, Acc, Op, order, true>>(collection, zero)), expected);
}

template <compiled::ReduceOrder order> struct CapturedCombiner {
    static Port<N> compose(Wiring &w, Port<N> accumulator, Port<N> member) {
        const auto bias = wire<stdlib::add_>(w, context::get<N>(w, "reduce_bias"),
                                            context::get<N>(w, "reduce_offset")).as<N>();
        if constexpr (order == compiled::ReduceOrder::Ordered) {
            return wire<stdlib::sub_>(w, wire<stdlib::sub_>(w, accumulator, member), bias).as<N>();
        } else {
            return wire<stdlib::add_>(w, wire<stdlib::add_>(w, accumulator, member), bias).as<N>();
        }
    }
};

template <typename Collection, compiled::ReduceOrder order> struct CapturedReduction {
    static Port<N> compose(Wiring &w, Port<Collection> collection, Port<N> bias) {
        return reduce(w, collection, bias, std::nullopt);
    }

    static Port<N> compose_seeded(Wiring &w, Port<Collection> collection, Port<N> bias, Port<N> zero) {
        return reduce(w, collection, bias, zero.erased());
    }

  private:
    static Port<N> reduce(Wiring &w, Port<Collection> collection, Port<N> bias,
                          std::optional<WiringPortRef> zero) {
        context::scope<"reduce_bias"> capture{w, bias};
        context::scope<"reduce_offset"> offset{w, wire<stdlib::const_, N>(w, Int{0})};
        return {w, compiled::reduce_(w, collection.erased(), compile_subgraph<CapturedCombiner<order>>(w),
                                     std::move(zero), order)};
    }
};

template <typename Collection, compiled::ReduceOrder order> struct SeededCapturedReduction {
    static Port<N> compose(Wiring &w, Port<Collection> collection, Port<N> bias, Port<N> zero) {
        return CapturedReduction<Collection, order>::compose_seeded(w, collection, bias, zero);
    }
};

template <typename Collection>
void check_captured_reduce(const auto &collection, Int first_ordered, Int second_ordered, Int third_ordered) {
    constexpr auto associative = compiled::ReduceOrder::Associative;
    constexpr auto ordered = compiled::ReduceOrder::Ordered;
    const auto bias = values<Int>(10, 20, 30, none);
    const auto zero = values<Int>(100, none, none, none);
    const auto totals = values<Int>(26, 46, 68, none);
    CHECK_OUTPUT((eval_node<CapturedReduction<Collection, associative>>(collection, bias)), totals);
    CHECK_OUTPUT((eval_node<SeededCapturedReduction<Collection, associative>>(collection, bias, zero)), totals);
    CHECK_OUTPUT((eval_node<SeededCapturedReduction<Collection, ordered>>(collection, bias, zero)),
                 values<Int>(first_ordered, second_ordered, third_ordered, none));
}

struct SelectedCapture {
    static void eval(In<"left", N> left, In<"right", N> right, In<"select_right", TS<Bool>> select_right,
                     Out<REF<N>> output) {
        output.set(select_right.value() ? right.reference() : left.reference());
    }
};

struct ReturnCapture {
    static Port<N> compose(Wiring &w, Port<N>, Port<N>) {
        return context::get<N>(w, "reduce_bias");
    }
};

template <compiled::ReduceOrder order> struct ReduceCapturedReference {
    static Port<N> compose(Wiring &w, Port<Book> collection, Port<N> left, Port<N> right,
                           Port<TS<Bool>> select_right, Port<N> zero) {
        const auto selected = wire<SelectedCapture>(w, left, right, select_right).as<REF<N>>();
        context::scope<"reduce_bias"> capture{w, selected};
        return {w, compiled::reduce_(w, collection.erased(), compile_subgraph<ReturnCapture>(w),
                                     zero.erased(), order)};
    }
};

struct StableCapture {
    static void eval(In<"target", N> target, Out<REF<N>> output) {
        if (!output.valid()) { output.set(target.reference()); }
    }
};

struct ReadCapture {
    static Port<N> compose(Wiring &w, Port<N> accumulator, Port<N> member) {
        const auto sum = wire<stdlib::add_>(w, accumulator, member).as<N>();
        return wire<stdlib::add_>(w, sum, context::get<N>(w, "reduce_bias")).as<N>();
    }
};

template <typename Collection> struct ReadCapturedReference {
    static Port<N> compose(Wiring &w, Port<Collection> collection, Port<N> target, Port<N> zero) {
        const auto ref = wire<StableCapture>(w, target).as<REF<N>>();
        context::scope<"reduce_bias"> capture{w, ref};
        return {w, compiled::reduce_(w, collection.erased(), compile_subgraph<ReadCapture>(w),
                                     zero.erased(), compiled::ReduceOrder::Associative)};
    }
};

template <bool direct> struct ReadPeer {
    static Port<N> compose(Wiring &w, NamedPort<"key", N> key, Port<N> target) {
        auto peer = [&]() -> Port<N> {
            if constexpr (direct) {
                return {w, compiled::mesh_peer(w, target.erased(), schema_descriptor<Book>::ts_meta())};
            } else {
                return stdlib::mesh_ref<N>(w, target);
            }
        }();
        auto fallback = wire<stdlib::const_, N>(w, Int{0});
        auto resolved = wire<stdlib::default_>(w, peer, fallback);
        return wire<stdlib::add_>(w, key, resolved).template as<N>();
    }
};

template <bool direct> struct Mesh {
    static Port<Book> compose(Wiring &w, Port<Book> links, Port<TSS<Int>> selected) {
        if constexpr (direct) {
            return {w, compiled::mesh_(w, links.erased(), {}, compile_subgraph<ReadPeer<true>>(w),
                                       MapKeyArg::First, selected.erased())};
        } else {
            return wire<stdlib::mesh_>(w, fn<ReadPeer<false>>(), links, arg<"__keys__">(selected)).template as<Book>();
        }
    }
};
struct Weighted {
    static Port<N> compose(Wiring &w, Port<N> left, Port<N> offset, Port<N> right) {
        auto sum = wire<stdlib::add_>(w, left, right);
        return wire<stdlib::add_>(w, sum, offset).as<N>();
    }
};

template <typename Owner, bool direct> struct Multiple {
    static Port<Book> compose(Wiring &w, Port<Book> left, Port<N> offset, Port<Book> right, Port<TSS<Int>> keys) {
        if constexpr (direct) {
            const std::array inputs{left.erased(), offset.erased(), right.erased()};
            constexpr std::array<std::size_t, 2> split{0, 2};
            if constexpr (std::is_same_v<Owner, stdlib::mesh_>) {
                return {w, compiled::mesh_(w, inputs, split, compile_subgraph<Weighted>(w), MapKeyArg::None, keys.erased())};
            } else {
                return {w, compiled::map_(w, inputs, split, compile_subgraph<Weighted>(w), MapKeyArg::None, keys.erased())};
            }
        } else {
            return wire<Owner>(w, fn<Weighted>(), left, offset, right, arg<"__keys__">(keys)).template as<Book>();
        }
    }
};
struct RecordPair {
    static inline std::vector<std::pair<Int, Int>> visits;
    static void eval(In<"key", N> key, In<"value", N> value) {
        visits.emplace_back(key.value(), value.value());
    }
};
struct VisitPair {
    static void compose(Wiring &w, NamedPort<"key", N> key, Port<N> left, Port<N> offset, Port<N> right) {
        wire<RecordPair>(w, key, Weighted::compose(w, left, offset, right));
    }
};
template <bool direct> struct MultipleSink {
    static Port<Book> compose(Wiring &w, Port<Book> left, Port<N> offset, Port<Book> right, Port<TSS<Int>> keys) {
        if constexpr (direct) {
            const std::array inputs{left.erased(), offset.erased(), right.erased()};
            compiled::map_sink_(w, inputs, std::array<std::size_t, 2>{0, 2}, compile_subgraph<VisitPair>(w),
                                MapKeyArg::First, keys.erased());
        } else {
            wire<stdlib::map_sink_>(w, fn<VisitPair>(), left, offset, right, arg<"__keys__">(keys));
        }
        return left;
    }
};
struct MultipleLists {
    static Port<TSL<N>> compose(Wiring &w, Port<TSL<N>> left, Port<N> offset, Port<TSL<N>> right) {
        const std::array inputs{left.erased(), offset.erased(), right.erased()};
        return {w, compiled::map_(w, inputs, std::array<std::size_t, 2>{0, 2}, compile_subgraph<Weighted>(w))};
    }
};
struct SavedMesh {
    static Port<Book> compose(Wiring &w, Port<Book> links, Port<TSS<Int>> keys) {
        return stdlib::component<Mesh<true>>(w, "mesh_strategy", links, keys);
    }
};

struct ShiftAdd {
    static void eval(In<"accumulator", N> accumulator, In<"member", N> member, Out<N> out) {
        out.set(accumulator.value() * 10 + member.value());
    }
};

struct ShiftAddGraph {
    static Port<N> compose(Wiring &w, Port<N> accumulator, Port<N> member) {
        const auto shifted = wire<stdlib::mul_>(w, accumulator, wire<stdlib::const_, N>(w, Int{10})).as<N>();
        return wire<stdlib::add_>(w, shifted, member).as<N>();
    }
};

struct OnTick {
    static void eval(In<"input", N> input, Out<N> out) {
        if (input.modified()) { out.set(input.value()); }
    }
};

/** Folds only what its arguments ticked, so an argument rebound without a sample is never seen. */
struct ShiftAddTicks {
    static Port<N> compose(Wiring &w, Port<N> accumulator, Port<N> member) {
        return wire<ShiftAdd>(w, wire<OnTick>(w, accumulator), wire<OnTick>(w, member)).as<N>();
    }
};

template <typename Accumulator = N> struct PassAccumulator {
    static Port<Accumulator> compose(Wiring &, Port<Accumulator> accumulator, Port<N>) { return accumulator; }
};

struct PassMember {
    static Port<N> compose(Wiring &, Port<N>, Port<N> member) { return member; }
};

/** A reference to ``left`` for choice 0, to ``right`` for 1, and to nothing otherwise. */
template <typename T> struct SelectTarget {
    static void eval(In<"choice", N> choice,
                     In<"left", REF<T>, InputActivity::Passive, InputValidity::Unchecked> left,
                     In<"right", REF<T>, InputActivity::Passive, InputValidity::Unchecked> right,
                     Out<REF<T>> out) {
        switch (choice.value()) {
        case 0: out.set(left.value()); break;
        case 1: out.set(right.value()); break;
        default: out.set(TimeSeriesReference::empty()); break;
        }
    }
};

template <typename Collection, typename Accumulator, typename Combiner, compiled::ReduceOrder order,
          bool direct = true>
struct ReduceSelected {
    static Port<Accumulator> compose(Wiring &w, Port<N> choice, Port<Collection> left, Port<Collection> right,
                                     Port<Accumulator> zero) {
        const auto selected = wire<SelectTarget<Collection>>(w, choice, left, right).template as<REF<Collection>>();
        if constexpr (direct) {
            return {w, compiled::reduce_(w, selected.erased(), compile_subgraph<Combiner>(w), zero.erased(), order)};
        } else if constexpr (order == compiled::ReduceOrder::Associative) {
            return wire<stdlib::reduce_>(w, fn<Combiner>(), selected, zero).template as<Accumulator>();
        } else {
            return wire<stdlib::reduce_>(w, fn<Combiner>(), selected, zero, Bool{false}).template as<Accumulator>();
        }
    }
};

template <typename Collection, bool direct> struct SumSelected {
    static Port<N> compose(Wiring &w, Port<N> choice, Port<Collection> left, Port<Collection> right) {
        const auto selected = wire<SelectTarget<Collection>>(w, choice, left, right).template as<REF<Collection>>();
        if constexpr (direct) {
            return {w, compiled::reduce_(w, selected.erased(), compile_subgraph<Binary<stdlib::add_>>(w), std::nullopt,
                                         compiled::ReduceOrder::Associative)};
        } else {
            return wire<stdlib::reduce_>(w, fn<Binary<stdlib::add_>>(), selected).template as<N>();
        }
    }
};

/** A = {0: 1, 1: 2} and B = {0: 10, 1: 20, 2: 30}. The reference moves A, B, A;
    B loses its last member while it is not selected; the reference moves B, A, B;
    then B's member 1 ticks while it is selected, and A's while it is not. */
template <typename Collection> void check_repointed_collection(const auto &a, const auto &b) {
    constexpr auto ordered = compiled::ReduceOrder::Ordered;
    constexpr auto associative = compiled::ReduceOrder::Associative;
    const auto choice = values<Int>(0, 1, 0, none, none, 1, 0, 1, none, none);
    const auto zero = values<Int>(100);
    const auto folds = values<Int>(10012, 101230, 10012, none, none, 10120, 10012, 10120, 10121, none);
    const auto sums = values<Int>(3, 60, 3, none, none, 30, 3, 30, 31, none);
    CHECK_OUTPUT((eval_node<ReduceSelected<Collection, N, Binary<ShiftAdd>, ordered>>(choice, a, b, zero)), folds);
    CHECK_OUTPUT((eval_node<ReduceSelected<Collection, N, Binary<ShiftAdd>, ordered, false>>(choice, a, b, zero)),
                 folds);
    CHECK_OUTPUT((eval_node<ReduceSelected<Collection, N, ShiftAddGraph, ordered>>(choice, a, b, zero)), folds);
    CHECK_OUTPUT((eval_node<ReduceSelected<Collection, N, ShiftAddTicks, ordered>>(choice, a, b, zero)), folds);
    CHECK_OUTPUT((eval_node<ReduceSelected<Collection, N, PassMember, ordered>>(choice, a, b, zero)),
                 values<Int>(2, 30, 2, none, none, 20, 2, 20, 21, none));
    CHECK_OUTPUT((eval_node<ReduceSelected<Collection, N, Binary<stdlib::add_>, associative>>(choice, a, b, zero)),
                 sums);
    CHECK_OUTPUT(
        (eval_node<ReduceSelected<Collection, N, Binary<stdlib::add_>, associative, false>>(choice, a, b, zero)),
        sums);
    CHECK_OUTPUT((eval_node<SumSelected<Collection, true>>(choice, a, b)), sums);
    CHECK_OUTPUT((eval_node<SumSelected<Collection, false>>(choice, a, b)), sums);
}

template <typename Zero, typename Combiner, typename Collection = Book,
          compiled::ReduceOrder order = compiled::ReduceOrder::Ordered>
struct ReduceFromSelectedZero {
    static Port<Zero> compose(Wiring &w, Port<Collection> collection, Port<N> choice, Port<Zero> left, Port<Zero> right) {
        const auto zero = wire<SelectTarget<Zero>>(w, choice, left, right).template as<REF<Zero>>();
        return {w, compiled::reduce_(w, collection.erased(), compile_subgraph<Combiner>(w), zero.erased(), order)};
    }
};

using Seed = UnNamedTSB<Field<"v", N>>;

/** A combiner over two operands of one type that keeps its left operand. */
template <typename T> struct PassLeft {
    static Port<T> compose(Wiring &, Port<T> left, Port<T>) { return left; }
};
/** A combiner over two operands of one type that keeps its right operand (the zero in a singleton). */
template <typename T> struct PassRight {
    static Port<T> compose(Wiring &, Port<T>, Port<T> right) { return right; }
};
using SeedPair = UnNamedTSB<Field<"a", N>, Field<"b", N>>;
using FixedZeroList = TSL<N, 2>;

template <typename Zero> struct ObserveOrderedZero {
    static void eval(In<"clock", N>, In<"value", Zero, InputActivity::Passive, InputValidity::Unchecked> value,
                     Out<TS<Str>> out) {
        const TSInputView &ts = value.base();
        if (!ts.valid()) {
            CHECK_FALSE(ts.modified());
            CHECK(ts.last_modified_time() == MIN_DT);
            out.set("invalid");
            return;
        }
        Str trace = ts.modified() ? "tick" : "quiet";
        for (std::size_t slot = 0; slot < ts.data_view().indexed_child_count(); ++slot) {
            const auto child = ts.indexed_child_at(slot);
            trace += child.valid() ? ":" + std::to_string(child.value().checked_as<Int>()) : ":-";
            if (child.modified()) { trace += "!"; }
        }
        out.set(trace);
    }
};

template <typename Zero> struct ObserveSelectedZero {
    static Port<TS<Str>> compose(Wiring &w, Port<N> clock, Port<Book> book, Port<N> choice,
                               Port<Zero> left, Port<Zero> right) {
        auto result = ReduceFromSelectedZero<Zero, PassAccumulator<Zero>>::compose(w, book, choice, left, right);
        return wire<ObserveOrderedZero<Zero>>(w, clock, result);
    }
};

struct SelectSeedFields {
    static void eval(In<"choice", N> choice,
                     In<"a", REF<N>, InputActivity::Passive, InputValidity::Unchecked> a,
                     In<"b", REF<N>, InputActivity::Passive, InputValidity::Unchecked> b,
                     Out<REF<SeedPair>> out) {
        out.set(TimeSeriesReference::non_peered(schema_descriptor<SeedPair>::ts_meta(),
            {a.value(), choice.value() == 0 ? b.value() : TimeSeriesReference::empty()}));
    }
};

struct ObservePartialZero {
    static Port<TS<Str>> compose(Wiring &w, Port<N> clock, Port<Book> book, Port<N> choice, Port<N> a, Port<N> b) {
        const auto zero = wire<SelectSeedFields>(w, choice, a, b);
        const Port<SeedPair> result{w, compiled::reduce_(w, book.erased(), compile_subgraph<PassAccumulator<SeedPair>>(w),
                                                        zero.erased(), compiled::ReduceOrder::Ordered)};
        return wire<ObserveOrderedZero<SeedPair>>(w, clock, result);
    }
};

struct ObserveZeroRemovals {
    static void eval(In<"clock", N> clock, In<"zero", Book, InputActivity::Passive, InputValidity::Unchecked> zero,
                     Out<N> out) {
        const auto dict = zero.base().as_dict();
        const std::map<Int, Int> expected = clock.value() == 1 ? std::map<Int, Int>{{1, 10}}
            : clock.value() == 2 ? std::map<Int, Int>{{2, 200}, {3, 300}} : std::map<Int, Int>{};
        std::map<Int, Int> removed;
        for (const auto &[key, child] : dict.removed_items()) {
            removed.emplace(key.checked_as<Int>(), child.value().checked_as<Int>());
        }
        CHECK(removed == expected);
        CHECK(std::ranges::distance(dict.removed_keys()) == std::ssize(expected));
        CHECK(std::ranges::distance(dict.removed_values()) == std::ssize(expected));
        out.set(clock.value());
    }
};

struct ObserveSelectedDictionaryZero {
    static Port<N> compose(Wiring &w, Port<N> clock, Port<Book> collection, Port<N> choice,
                           Port<Book> left, Port<Book> right) {
        const auto result = ReduceFromSelectedZero<Book, PassAccumulator<Book>>::compose(w, collection, choice,
                                                                                        left, right);
        return wire<ObserveZeroRemovals>(w, clock, result);
    }
};

template <typename Fixed> struct WriteOrClearZero {
    static void eval(In<"first", N, InputValidity::Unchecked> first,
                     In<"second", N, InputValidity::Unchecked> second, Out<Fixed> out) {
        const auto update = [&](const auto &input, std::size_t slot) {
            if (!input.modified()) { return; }
            Out<N> child{out.at(slot), out.evaluation_time()};
            if (input.value() < 0) { static_cast<void>(child.begin_mutation(child.evaluation_time()).invalidate()); }
            else { child.set(input.value()); }
        };
        update(first, 0);
        if constexpr (!std::is_same_v<Fixed, Seed>) { update(second, 1); }
    }
};

template <typename Fixed> struct ObserveZeroClears {
    static void eval(In<"clock", N> clock, In<"zero", Fixed, InputActivity::Passive, InputValidity::Unchecked> zero,
                     Out<N> out) {
        const TSInputView &root = zero.base();
        const auto cycle = clock.value();
        constexpr std::size_t count = std::is_same_v<Fixed, Seed> ? 1 : 2;
        const bool valid = cycle == 0 || cycle == 3 || (cycle == 1 && count == 2);
        CHECK(root.valid() == valid);
        CHECK(root.modified() == valid);
        if (!valid) { CHECK(root.last_modified_time() == MIN_DT); }
        for (std::size_t slot = 0; slot < count; ++slot) {
            const bool child_valid = cycle == 0 || (cycle == 1 && slot == 1) || (cycle == 3 && slot == 0);
            const bool cleared = (cycle == 1 && slot == 0) || (cycle == 2 && slot == 1);
            const auto check_child = [&](const TSInputView &child) {
                CHECK(child.valid() == child_valid);
                CHECK(child.modified() == (cycle == 0 || (cycle == 3 && slot == 0)));
                CHECK(child.invalidated() == cleared);
                if (!child_valid) { CHECK(child.last_modified_time() == MIN_DT); }
            };
            check_child(root.indexed_child_at(slot));
            if constexpr (std::is_same_v<Fixed, TSL<N, 2>>) {
                const auto list = root.as_list();
                check_child(list.at(slot));
            } else {
                const auto bundle = root.as_bundle();
                check_child(bundle.at(slot));
            }
        }
        out.set(cycle);
    }
};

template <typename Fixed> struct ObserveSelectedZeroClears {
    static Port<N> compose(Wiring &w, Port<N> clock, Port<Book> collection, Port<N> choice,
                           Port<N> first, Port<N> second) {
        const auto zero = wire<WriteOrClearZero<Fixed>>(w, first, second).template as<Fixed>();
        const auto result = ReduceFromSelectedZero<Fixed, PassAccumulator<Fixed>>::compose(w, collection, choice,
                                                                                          zero, zero);
        return wire<ObserveZeroClears<Fixed>>(w, clock, result);
    }
};

template <typename T> struct ReturnMember {
    static Port<T> compose(Wiring &, Port<T>, Port<T> member) { return member; }
};

template <typename T> using ReduceFromZeroToMember = ReduceFromSelectedZero<T, ReturnMember<T>, TSD<Int, T>>;

template <typename T>
void check_zero_to_member(Value left, Value right, Value member, Value transition) {
    const auto collection = values<Value>(dict_delta<Int, T>({}), dict_delta<Int, T>({{0, member}}));
    for (const Int choice : {1, 2}) {
        CHECK_OUTPUT(eval_node<ReduceFromZeroToMember<T>>(
                         collection, values<Int>(0, choice), values<Value>(left), values<Value>(right)),
                     values<Value>(left, transition));
    }
}

struct ObserveZeroToMemberKeys {
    static void eval(In<"clock", N> clock, In<"value", Book, InputActivity::Passive, InputValidity::Unchecked> value,
                     Out<N> out) {
        if (clock.value() == 1) {
            const auto dict = value.base().as_dict();
            CHECK(std::ranges::empty(dict.added_keys()));
            const auto removed = dict.removed_keys();
            REQUIRE(std::ranges::distance(removed) == 1);
            CHECK((*removed.begin()).checked_as<Int>() == 1);
        }
        out.set(clock.value());
    }
};

struct ReduceZeroToMemberKeys {
    static Port<N> compose(Wiring &w, Port<N> clock, Port<TSD<Int, Book>> collection, Port<N> choice,
                           Port<Book> left, Port<Book> right) {
        return wire<ObserveZeroToMemberKeys>(w, clock,
            ReduceFromZeroToMember<Book>::compose(w, collection, choice, left, right));
    }
};

struct ObserveFixedZeroListDelta {
    static void eval(In<"clock", N> clock,
                     In<"value", FixedZeroList, InputActivity::Passive, InputValidity::Unchecked> value, Out<N> out) {
        const auto list = value.base().as_list();
        const Int cycle = clock.value();
        const auto positions = list.removed_positions();
        if (cycle == 1 || cycle == 2) {
            REQUIRE(std::ranges::distance(positions) == 1);
            CHECK(*positions.begin() == static_cast<std::size_t>(cycle - 1));
            const auto modified = list.modified_items();
            CHECK(modified.begin() == modified.end());
        }
        if (cycle == 1) {
            const Value delta{value.delta_value()};
            CHECK(delta.view().equals(list_delta<N>({}, {0}).view()));
        }
        out.set(cycle);
    }
};

struct ReduceFixedZeroListWithClears {
    static Port<FixedZeroList> compose(Wiring &w, Port<Book> collection, Port<N> choice, Port<N> first, Port<N> second) {
        const auto zero = wire<WriteOrClearZero<FixedZeroList>>(w, first, second).as<FixedZeroList>();
        return ReduceFromSelectedZero<FixedZeroList, PassAccumulator<FixedZeroList>>::compose(w, collection, choice,
                                                                                           zero, zero);
    }
};

struct ReduceFixedZeroListDelta {
    static Port<N> compose(Wiring &w, Port<N> clock, Port<Book> collection, Port<N> choice, Port<N> first, Port<N> second) {
        return wire<ObserveFixedZeroListDelta>(w, clock,
            ReduceFixedZeroListWithClears::compose(w, collection, choice, first, second));
    }
};

struct ObserveFixedZeroListRemovedPositions {
    static void eval(In<"clock", N> clock,
                     In<"value", FixedZeroList, InputActivity::Passive, InputValidity::Unchecked> value, Out<N> out) {
        const auto cycle = clock.value();
        const bool valid = cycle < 2;
        CHECK(value.valid() == valid);
        CHECK(value.modified() == valid);

        const auto list = value.base().as_list();
        const auto positions = list.removed_positions();
        if (cycle == 1 || cycle == 2) {
            REQUIRE(std::ranges::distance(positions) == 1);
            CHECK(*positions.begin() == static_cast<std::size_t>(cycle - 1));
        } else {
            CHECK(positions.begin() == positions.end());
        }

        if (cycle == 0) {
            CHECK(Value{value.delta_value()}.view().equals(list_delta<N>({10, 20}).view()));
        } else if (cycle == 1) {
            CHECK(Value{value.delta_value()}.view().equals(list_delta<N>({}, {0}).view()));
        } else {
            CHECK_FALSE(value.delta_value().has_value());
        }
        out.set(cycle);
    }
};

enum class FixedZeroListBinding { Plain, Reference, Reduce };

template <FixedZeroListBinding binding> struct ObserveFixedZeroListBinding {
    static Port<N> compose(Wiring &w, Port<N> clock, Port<Book> collection, Port<N> choice,
                           Port<N> first, Port<N> second) {
        const auto zero = wire<WriteOrClearZero<FixedZeroList>>(w, first, second).as<FixedZeroList>();
        if constexpr (binding == FixedZeroListBinding::Plain) {
            return wire<ObserveFixedZeroListRemovedPositions>(w, clock, zero);
        } else if constexpr (binding == FixedZeroListBinding::Reference) {
            const auto selected = wire<SelectTarget<FixedZeroList>>(w, choice, zero, zero);
            return wire<ObserveFixedZeroListRemovedPositions>(w, clock, selected);
        } else {
            const auto reduced = ReduceFromSelectedZero<FixedZeroList, PassAccumulator<FixedZeroList>>::compose(
                w, collection, choice, zero, zero);
            return wire<ObserveFixedZeroListRemovedPositions>(w, clock, reduced);
        }
    }
};

struct PositiveShiftAdd {
    static void eval(In<"accumulator", N> accumulator, In<"member", N> member, Out<N> out) {
        if (member.value() > 0) { out.set(accumulator.value() * 10 + member.value()); }
    }
};

struct DeduplicatedShiftAdd {
    static Port<N> compose(Wiring &w, Port<N> accumulator, Port<N> member) {
        return wire<stdlib::dedup>(w, wire<ShiftAdd>(w, accumulator, member)).as<N>();
    }
};

struct ShiftAddSeed {
    static Port<Seed> compose(Wiring &w, Port<Seed> accumulator, Port<N> member) {
        const auto v = wire<stdlib::getitem_>(w, accumulator, Str{"v"}).as<N>();
        const auto next = wire<ShiftAdd>(w, v, member).as<N>();
        return wire<stdlib::pass_through_node>(w, stdlib::to_tsb<Seed>(w, next)).as<Seed>();
    }
};

struct ReduceSelectedWithCapture {
    static Port<N> compose(Wiring &w, Port<N> choice, Port<Book> left, Port<Book> right, Port<N> bias,
                           Port<N> zero) {
        const auto selected = wire<SelectTarget<Book>>(w, choice, left, right).as<REF<Book>>();
        return CapturedReduction<REF<Book>, compiled::ReduceOrder::Ordered>::compose_seeded(w, selected, bias, zero);
    }
};

struct FirstBook {
    static Port<Book> compose(Wiring &w) {
        return wire<stdlib::const_, Book>(w, stdlib::make_map<Int, Int>({{Int{0}, Int{1}}, {Int{1}, Int{2}}}));
    }
};

struct SecondBook {
    static Port<Book> compose(Wiring &w) {
        return wire<stdlib::const_, Book>(
            w, stdlib::make_map<Int, Int>({{Int{0}, Int{10}}, {Int{1}, Int{20}}, {Int{2}, Int{30}}}));
    }
};

struct EmptyBook {
    static Port<Book> compose(Wiring &w) { return wire<stdlib::const_, Book>(w, stdlib::make_map<Int, Int>({})); }
};

/** Each branch owns the dictionary it publishes. */
struct ReduceSwitchedBook {
    static Port<N> compose(Wiring &w, Port<N> choice, Port<N> zero) {
        const auto book = wire<stdlib::switch_>(w, choice,
                                                stdlib::switch_cases({{Value{Int{0}}, fn<FirstBook>()},
                                                                      {Value{Int{1}}, fn<SecondBook>()},
                                                                      {Value{Int{2}}, fn<EmptyBook>()}}))
                              .as<Book>();
        return Reduction<Book, N, ShiftAdd, compiled::ReduceOrder::Ordered, true>::compose(w, book, zero);
    }
};

struct PassLeftBook {
    static Port<Book> compose(Wiring &, Port<Book> left, Port<Book>) { return left; }
};

struct PassRightBook {
    static Port<Book> compose(Wiring &, Port<Book>, Port<Book> right) { return right; }
};

struct NoBook {
    static void eval(Out<Book>) {}
};

struct PassNoBook {
    static Port<Book> compose(Wiring &w, Port<Book>, Port<Book>) { return wire<NoBook>(w); }
};

/** Each branch forwards an outer dictionary, or one that never ticks. */
struct ReduceSwitchedPassThrough {
    static Port<N> compose(Wiring &w, Port<N> choice, Port<Book> left, Port<Book> right, Port<N> zero) {
        std::vector<SwitchBranchGraph> cases{
            {Value{Int{0}}, compile_subgraph<PassLeftBook>(w)},
            {Value{Int{1}}, compile_subgraph<PassRightBook>(w)},
            {Value{Int{2}}, compile_subgraph<PassNoBook>(w)},
        };
        const std::array inputs{left.erased(), right.erased()};
        const Port<Book> book{w, compiled::switch_(w, choice.erased(), inputs, std::move(cases))};
        return Reduction<Book, N, ShiftAdd, compiled::ReduceOrder::Ordered, true>::compose(w, book, zero);
    }
};

struct SavedSelectedReduction {
    static Port<N> compose(Wiring &w, Port<N> choice, Port<Book> left, Port<Book> right, Port<N> zero) {
        return stdlib::component<ReduceSelected<Book, N, Binary<ShiftAdd>, compiled::ReduceOrder::Ordered>>(
            w, "selected_reduction", choice, left, right, zero);
    }
};

using Shelf = TSD<Int, Book>;

struct Union {
    static Port<Book> compose(Wiring &w, Port<Book> accumulator, Port<Book> member) {
        return wire<stdlib::bit_or>(w, accumulator, member).as<Book>();
    }
};

}

TEST_CASE("compiled reduce uses the operator's empty, singleton, ordered and fixed-list rules") {
    stdlib::register_standard_operators();
    constexpr auto ordered = compiled::ReduceOrder::Ordered;
    check_reduce<Book, N, stdlib::add_, compiled::ReduceOrder::Associative>(
        values<Value>(dict_delta<Int, N>({}), dict_delta<Int, N>({{0, 4}}), dict_delta<Int, N>({{1, 7}}),
                      none, dict_delta<Int, N>({}, {1}), dict_delta<Int, N>({}, {0}), dict_delta<Int, N>({{0, 2}})),
        values<Int>(10, none, none, 20), values<Int>(10, 14, 11, none, 24, 20, 22));
    const auto fixed = values<Value>(list_delta<N>({{0, 3}}), list_delta<N>({{2, 5}}), none);
    const auto totals = values<Int>(13, 8, none);
    CHECK_OUTPUT((eval_node<stdlib::reduce_, TSL<N, 3>>(fn<stdlib::add_>(), fixed, Int{10})), totals);
    CHECK_OUTPUT((eval_node<Reduction<TSL<N, 3>, N, stdlib::add_, compiled::ReduceOrder::Associative, true>>(
                      fixed, values<Int>(10, none, none))), totals);
    check_reduce<Book, TS<Str>, Append, ordered>(
        values<Value>(dict_delta<Int, N>({}), dict_delta<Int, N>({{0, 1}, {1, 2}}), none,
                      dict_delta<Int, N>({}, {1}), dict_delta<Int, N>({}, {0})),
        values<Str>("a", none, "b"), values<Str>("a", "a12", "b12", "b1", "b"));
    check_reduce<TSL<N>, N, stdlib::sub_, ordered>(
        values<Value>(dynamic_list_delta<N>({{0, 1}}, {}, 1), dynamic_list_delta<N>({{1, 2}}, {}, 2),
                      dynamic_list_delta<N>({{2, 3}}, {}, 3)), values<Int>(100), values<Int>(99, 97, 94));
    check_reduce<TSL<N, 4>, N, stdlib::sub_, ordered>(
        values<Value>(list_delta<N>({{0, 1}}), list_delta<N>({{1, 2}, {2, 3}, {3, 4}}),
                      none, list_delta<N>({{0, 10}})),
        values<Int>(100, none, 7), values<Int>(-299, -8, none, 1));
}

TEST_CASE("compiled reduce broadcasts a captured input through both reduction orders") {
    stdlib::register_standard_operators();
    check_captured_reduce<Book>(
        values<Value>(dict_delta<Int, N>({{0, 1}, {1, 2}, {2, 3}}), none,
                      dict_delta<Int, N>({{2, 5}}), none),
        64, 34, 2);
    check_captured_reduce<TSL<N>>(
        values<Value>(dynamic_list_delta<N>({{0, 1}, {1, 2}, {2, 3}}, {}, 3), none,
                      dynamic_list_delta<N>({{2, 5}}), none),
        64, 34, 2);
    check_captured_reduce<TSL<N, 3>>(
        values<Value>(list_delta<N>({{0, 1}, {1, 2}, {2, 3}}), none,
                      list_delta<N>({{2, 5}}), none),
        -24, -44, -66);
}

TEST_CASE("compiled reduce follows each retarget of a dictionary reference") {
    stdlib::register_standard_operators();
    const auto left = values<Value>(dict_delta<Int, N>({{0, 1}, {1, 2}}), none, none, none,
                                    none, none, none, dict_delta<Int, N>({{1, 3}}));
    const auto right = values<Value>(dict_delta<Int, N>({{0, 10}, {1, 20}, {2, 30}}), none, none,
                                     dict_delta<Int, N>({}, {2}), none, none, dict_delta<Int, N>({{1, 21}}));
    const auto select_right = values<Bool>(false, true, false, none, false, true, none, none);
    const auto zero = values<Int>(100);

    CHECK_OUTPUT((eval_node<ReduceSelectedCollection<Book, DecimalFold, compiled::ReduceOrder::Ordered>>(
                     left, right, select_right, zero)),
                 values<Int>(10012, 101230, 10012, none, none, 10120, 10121, none));
    CHECK_OUTPUT((eval_node<ReduceSelectedCollection<Book, stdlib::add_, compiled::ReduceOrder::Associative>>(
                     left, right, select_right, zero)),
                 values<Int>(3, 60, 3, none, none, 30, 31, none));
}

TEST_CASE("compiled ordered reduce follows same-size retargets of a dynamic list reference") {
    stdlib::register_standard_operators();
    using List = TSL<N>;
    const auto left = values<Value>(dynamic_list_delta<N>({{0, 1}, {1, 2}}, {}, 2));
    const auto right = values<Value>(dynamic_list_delta<N>({{0, 3}, {1, 4}}, {}, 2));

    CHECK_OUTPUT((eval_node<ReduceSelectedCollection<List, DecimalFold, compiled::ReduceOrder::Ordered>>(
                     left, right, values<Bool>(false, true, false, true), values<Int>(100))),
                 values<Int>(10012, 10034, 10012, 10034));
}

TEST_CASE("compiled ordered reduce samples a dictionary first selected after publication", "[ordered-reduce-review]") {
    stdlib::register_standard_operators();
    constexpr auto ordered = compiled::ReduceOrder::Ordered;
    const auto left = values<Value>(dict_delta<Int, N>({{0, 1}, {1, 2}}));
    const auto right = values<Value>(dict_delta<Int, N>({{0, 10}, {1, 20}}));
    const auto choice = values<Int>(none, 0, 1);
    const auto zero = values<Int>(none, 100);
    const auto expected = values<Int>(none, 10012, 10120);
    CHECK_OUTPUT((eval_node<ReduceSelected<Book, N, ShiftAddTicks, ordered>>(choice, left, right, zero)), expected);
    CHECK_OUTPUT((eval_node<ReduceSelected<Book, N, Binary<DecimalFold>, ordered>>(choice, left, right, zero)), expected);
}

TEST_CASE("compiled ordered reduce preserves quiet child outputs on collection retarget", "[ordered-reduce-review]") {
    stdlib::register_standard_operators();
    constexpr auto ordered = compiled::ReduceOrder::Ordered;
    const auto choice = values<Int>(0, 1, none);
    const auto zero = values<Int>(100);
    const auto list = values<Value>(dynamic_list_delta<N>({{0, 1}, {1, 2}}, {}, 2));
    const auto partial = values<Value>(dynamic_list_delta<N>({{0, 10}}, {}, 2), none, dynamic_list_delta<N>({{1, 20}}));
    CHECK_OUTPUT((eval_node<ReduceSelected<TSL<N>, N, Binary<ShiftAdd>, ordered>>(choice, list, partial, zero)),
                 values<Int>(10012, none, 10120));

    const auto positive = values<Value>(dict_delta<Int, N>({{0, 5}}));
    const auto negative = values<Value>(dict_delta<Int, N>({{0, -1}}), none, dict_delta<Int, N>({{0, 8}}));
    CHECK_OUTPUT((eval_node<ReduceSelected<Book, N, Binary<PositiveShiftAdd>, ordered>>(choice, positive, negative, zero)),
                 values<Int>(1005, none, 1008));

    const auto equal = values<Value>(dict_delta<Int, N>({{0, 1}, {1, 2}}));
    const auto then_different = values<Value>(dict_delta<Int, N>({{0, 1}, {1, 2}}), none,
                                               dict_delta<Int, N>({{1, 3}}));
    CHECK_OUTPUT((eval_node<ReduceSelected<Book, N, DeduplicatedShiftAdd, ordered>>(choice, equal, then_different, zero)),
                 values<Int>(10012, none, 10013));
}

TEST_CASE("compiled ordered reduce publishes zero when retargeting between empty dictionaries") {
    stdlib::register_standard_operators();
    const auto empty = values<Value>(dict_delta<Int, N>({}));

    CHECK_OUTPUT((eval_node<ReduceSelectedCollection<Book, DecimalFold, compiled::ReduceOrder::Ordered>>(
                     empty, empty, values<Bool>(false, true, true, false), values<Int>(100))),
                 values<Int>(100, 100, none, 100));
}

TEST_CASE("compiled reduce folds a re-pointed collection from the zero in the cycle it moves") {
    stdlib::register_standard_operators();
    check_repointed_collection<Book>(
        values<Value>(dict_delta<Int, N>({{0, 1}, {1, 2}}), none, none, none, none, none, none, none, none,
                      dict_delta<Int, N>({{1, 3}})),
        values<Value>(dict_delta<Int, N>({{0, 10}, {1, 20}, {2, 30}}), none, none, dict_delta<Int, N>({}, {2}),
                      none, none, none, none, dict_delta<Int, N>({{1, 21}})));
    check_repointed_collection<TSL<N>>(
        values<Value>(dynamic_list_delta<N>({{0, 1}, {1, 2}}, {}, 2), none, none, none, none, none, none, none,
                      none, dynamic_list_delta<N>({{1, 3}})),
        values<Value>(dynamic_list_delta<N>({{0, 10}, {1, 20}, {2, 30}}, {}, 3), none, none,
                      dynamic_list_delta<N>({}, {2}, 2), none, none, none, none, dynamic_list_delta<N>({{1, 21}})));
    CHECK_OUTPUT((eval_node<ReduceSelected<TSL<N, 3>, N, Binary<ShiftAdd>, compiled::ReduceOrder::Ordered>>(
                     values<Int>(0, 1, 0), values<Value>(list_delta<N>({1, 2, 3})),
                     values<Value>(list_delta<N>({10, 20, 30})), values<Int>(100))),
                 values<Int>(123, 1230, 123));
}

TEST_CASE("compiled reduce folds what a re-pointed collection changed while it was not selected") {
    stdlib::register_standard_operators();
    const auto left = values<Value>(dict_delta<Int, N>({{0, 1}, {1, 2}}), none, none, none, none, none,
                                    dict_delta<Int, N>({{0, 9}}));
    const auto right = values<Value>(dict_delta<Int, N>({{0, 10}, {1, 20}, {2, 30}}), none, none, none,
                                     dict_delta<Int, N>({}, {2}), none, none, dict_delta<Int, N>({{1, 21}}));
    const auto choice = values<Int>(0, 1, 0, none, none, 1, none, none, 0);
    const auto zero = values<Int>(100);
    CHECK_OUTPUT((eval_node<ReduceSelected<Book, N, Binary<ShiftAdd>, compiled::ReduceOrder::Ordered>>(
                     choice, left, right, zero)),
                 values<Int>(10012, 101230, 10012, none, none, 10120, none, 10121, 10092));
    CHECK_OUTPUT((eval_node<ReduceSelected<Book, N, Binary<stdlib::add_>, compiled::ReduceOrder::Associative>>(
                     choice, left, right, zero)),
                 values<Int>(3, 60, 3, none, none, 30, none, 31, 11));
}

TEST_CASE("compiled reduce publishes the zero while a re-pointed collection is empty or withdrawn") {
    stdlib::register_standard_operators();
    constexpr auto ordered = compiled::ReduceOrder::Ordered;
    const auto zero = values<Int>(100);
    const auto a = values<Value>(dict_delta<Int, N>({{0, 1}, {1, 2}}));
    const auto empty = values<Value>(dict_delta<Int, N>({}));

    // Withdrawn at first; B is empty until it grows while selected.
    const auto b = values<Value>(dict_delta<Int, N>({}), none, none, dict_delta<Int, N>({{0, 10}, {1, 20}}));
    const auto choice = values<Int>(2, 0, 1, none, 2, 0);
    CHECK_OUTPUT((eval_node<ReduceSelected<Book, N, Binary<ShiftAdd>, ordered>>(choice, a, b, zero)),
                 values<Int>(100, 10012, 100, 10120, 100, 10012));
    CHECK_OUTPUT((eval_node<ReduceSelected<Book, N, Binary<stdlib::add_>, compiled::ReduceOrder::Associative>>(
                     choice, a, b, zero)),
                 values<Int>(100, 3, 100, 30, 100, 3));

    // From a chain to an empty dictionary, and to no collection.
    CHECK_OUTPUT((eval_node<ReduceSelected<Book, N, Binary<ShiftAdd>, ordered>>(values<Int>(0, 1, 0, 2, 0), a,
                                                                                 empty, zero)),
                 values<Int>(10012, 100, 10012, 100, 10012));

    // The chain built when the reference leaves an empty collection reads the zero in that cycle.
    CHECK_OUTPUT((eval_node<ReduceSelected<Book, N, ShiftAddTicks, ordered>>(values<Int>(0, 1, 0, 1), empty, a,
                                                                              zero)),
                 values<Int>(100, 10012, 100, 10012));

    // Back from an empty collection, then B loses its last member while selected.
    const auto choices = values<Int>(0, 1, 0);
    CHECK_OUTPUT((eval_node<ReduceSelected<Book, N, Binary<ShiftAdd>, ordered>>(
                     choices,
                     values<Value>(dict_delta<Int, N>({{0, 10}, {1, 20}, {2, 30}}), none, none,
                                   dict_delta<Int, N>({}, {2})),
                     empty, zero)),
                 values<Int>(101230, 100, 101230, 10120));
    CHECK_OUTPUT((eval_node<ReduceSelected<TSL<N>, N, Binary<ShiftAdd>, ordered>>(
                     choices,
                     values<Value>(dynamic_list_delta<N>({{0, 10}, {1, 20}, {2, 30}}, {}, 3), none, none,
                                   dynamic_list_delta<N>({}, {2}, 2)),
                     values<Value>(dynamic_list_delta<N>({}, {}, 0)), zero)),
                 values<Int>(101230, 100, 101230, 10120));

    // Between lists of the same length, one of which empties.
    CHECK_OUTPUT((eval_node<ReduceSelected<TSL<N>, N, Binary<ShiftAdd>, ordered>>(
                     values<Int>(0, 1, 0, 1, none, 0, 1, 0),
                     values<Value>(dynamic_list_delta<N>({{0, 1}, {1, 2}}, {}, 2)),
                     values<Value>(dynamic_list_delta<N>({{0, 4}, {1, 5}}, {}, 2), none, none, none,
                                   dynamic_list_delta<N>({}, {}, 0)),
                     zero)),
                 values<Int>(10012, 10045, 10012, 10045, 100, 10012, 100, 10012));
}

TEST_CASE("compiled ordered reduce folds from a re-pointed zero") {
    stdlib::register_standard_operators();
    const auto book = values<Value>(dict_delta<Int, N>({{0, 1}, {1, 2}}));
    const auto empty = values<Value>(dict_delta<Int, N>({}));
    const auto choice = values<Int>(0, 1, 0);
    const auto first = values<Int>(100);
    const auto second = values<Int>(200);

    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<N, Binary<ShiftAdd>>>(
                     values<Value>(dict_delta<Int, N>({{0, 1}, {1, 2}}), none, none, none,
                                   dict_delta<Int, N>({{1, 3}})),
                     values<Int>(0, 1, 0, none, none), values<Int>(100, none, none, 101, none), second)),
                 values<Int>(10012, 20012, 10012, 10112, 10113));
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<N, Binary<ShiftAdd>>>(empty, choice, first, second)),
                 values<Int>(100, 200, 100));
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<N, PassAccumulator<>>>(book, choice, first, second)),
                 values<Int>(100, 200, 100));

    // The zero moves with a chain, the chain empties, and the zero moves while it is empty.
    const auto emptied = values<Value>(dict_delta<Int, N>({{0, 1}, {1, 2}}), none, dict_delta<Int, N>({}, {0, 1}),
                                       none, none, dict_delta<Int, N>({{0, 3}}));
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<N, Binary<ShiftAdd>>>(
                     emptied, values<Int>(0, 1, none, 0, 1, none), first, second)),
                 values<Int>(10012, 20012, 200, 100, 200, 2003));

    // A bundle zero is followed field by field.
    const auto first_seed = values<Value>(tsb_delta<Seed>(Int{100}));
    const auto second_seed = values<Value>(tsb_delta<Seed>(Int{200}));
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Seed, ShiftAddSeed>>(
                     emptied, values<Int>(0, 1, none, 0, 1), first_seed, second_seed)),
                 values<Value>(tsb_delta<Seed>(Int{10012}), tsb_delta<Seed>(Int{20012}), tsb_delta<Seed>(Int{200}),
                               tsb_delta<Seed>(Int{100}), tsb_delta<Seed>(Int{200}), tsb_delta<Seed>(Int{2003})));
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Seed, PassAccumulator<Seed>>>(book, choice, first_seed,
                                                                                  second_seed)),
                 values<Value>(tsb_delta<Seed>(Int{100}), tsb_delta<Seed>(Int{200}), tsb_delta<Seed>(Int{100})));
}

// hgraph#1928: the associative reduce decides whether the zero moved from its root handle,
// but a bundle zero behind a reference arrives as the from-REF alternative whose root stays put.
TEST_CASE("compiled associative reduce publishes a re-pointed bundle zero on an empty collection",
          "[associative-reduce-1928]") {
    stdlib::register_standard_operators();
    using SeedBook = TSD<Int, Seed>;
    const auto empty = values<Value>(dict_delta<Int, Seed>({}));
    const auto first_seed = values<Value>(tsb_delta<Seed>(Int{100}));
    const auto second_seed = values<Value>(tsb_delta<Seed>(Int{200}));
    constexpr auto associative = compiled::ReduceOrder::Associative;
    constexpr auto ordered = compiled::ReduceOrder::Ordered;
    const auto expected = values<Value>(tsb_delta<Seed>(Int{100}), tsb_delta<Seed>(Int{200}),
                                        tsb_delta<Seed>(Int{100}));

    // The ordered reduce is the control (hgraph#1927).
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Seed, PassLeft<Seed>, SeedBook, ordered>>(
                     empty, values<Int>(0, 1, 0), first_seed, second_seed)),
                 expected);
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Seed, PassLeft<Seed>, SeedBook, associative>>(
                     empty, values<Int>(0, 1, 0), first_seed, second_seed)),
                 expected);

    // A tick of the selected zero is one tick, not a tick and a republication.
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Seed, PassLeft<Seed>, SeedBook, associative>>(
                     empty, values<Int>(0, none, 1, none),
                     values<Value>(tsb_delta<Seed>(Int{100}), tsb_delta<Seed>(Int{101})), second_seed)),
                 values<Value>(tsb_delta<Seed>(Int{100}), tsb_delta<Seed>(Int{101}), tsb_delta<Seed>(Int{200}),
                               none));

    // The move samples a field the new target did not tick in that cycle.
    using PairBook = TSD<Int, SeedPair>;
    const auto empty_pairs = values<Value>(dict_delta<Int, SeedPair>({}));
    const auto left_pair = values<Value>(tsb_delta<SeedPair>(Int{10}, Int{20}), tsb_delta<SeedPair>(Int{11}, none));
    const auto right_pair = values<Value>(tsb_delta<SeedPair>(Int{30}, Int{40}));
    const auto expected_pairs = values<Value>(tsb_delta<SeedPair>(Int{10}, Int{20}),
                                              tsb_delta<SeedPair>(Int{30}, Int{40}),
                                              tsb_delta<SeedPair>(Int{11}, Int{20}));
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<SeedPair, PassLeft<SeedPair>, PairBook, ordered>>(
                     empty_pairs, values<Int>(0, 1, 0), left_pair, right_pair)),
                 expected_pairs);
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<SeedPair, PassLeft<SeedPair>, PairBook, associative>>(
                     empty_pairs, values<Int>(0, 1, 0), left_pair, right_pair)),
                 expected_pairs);
}

namespace {
struct Issue1925ListChanges {
    static void eval(In<"step", N> step, Out<TSL<N>> out) {
        switch (step.value()) {
        case 0: out.resize(2); break;
        case 1: out[0].set(2); break;
        case 2: out[1].set(7); break;
        case 3: static_cast<void>(out[1].begin_mutation(out.evaluation_time()).invalidate()); break;
        case 4: static_cast<void>(out[0].begin_mutation(out.evaluation_time()).invalidate()); break;
        case 5: out[1].set(5); break;
        }
    }
};

struct Issue1925DictChanges {
    static void eval(In<"step", N> step, Out<Book> out) {
        switch (step.value()) {
        case 0: static_cast<void>(out[0]); static_cast<void>(out[1]); break;
        case 1: out[0].set(2); break;
        case 2: out[1].set(7); break;
        case 3: static_cast<void>(out[1].begin_mutation(out.evaluation_time()).invalidate()); break;
        case 4: static_cast<void>(out[0].begin_mutation(out.evaluation_time()).invalidate()); break;
        case 5: out[1].set(5); break;
        }
    }
};

struct Issue1925FixedListChanges {
    static void eval(In<"step", N> step, Out<TSL<N, 2>> out) {
        switch (step.value()) {
        case 1: out[0].set(2); break;
        case 2: out[1].set(7); break;
        case 3: static_cast<void>(out[1].begin_mutation(out.evaluation_time()).invalidate()); break;
        case 4: static_cast<void>(out[0].begin_mutation(out.evaluation_time()).invalidate()); break;
        case 5: out[1].set(5); break;
        }
    }
};

struct Issue1925LateZero {
    static void eval(In<"step", N> step, Out<N> out) {
        if (step.value() == 2) { out.set(Int{0}); }
    }
};

template <int Variant> struct Issue1925CountingAdd {
    static inline std::vector<std::array<Int, 3>> zero_calls;
    static void eval(DateTime now, In<"left", N> left, In<"right", N> right, Out<N> out) {
        if (left.value() == 0 || right.value() == 0) {
            zero_calls.push_back({static_cast<Int>((now - MIN_ST).count()), left.value(), right.value()});
        }
        out.set(left.value() + right.value());
    }
};

template <int Variant> struct Issue1925Combiner {
    static Port<N> compose(Wiring &w, Port<N> left, Port<N> right) {
        return wire<Issue1925CountingAdd<Variant>>(w, left, right);
    }
};

template <fixed_string Name, typename S>
using Issue1925Passive = In<Name, S, InputActivity::Passive, InputValidity::Unchecked>;

struct Issue1925Observe {
    using Maybe = std::optional<Int>;
    using Row = std::array<Maybe, 8>;
    static inline std::vector<Row> rows;
    static inline std::vector<std::array<bool, 2>> present_invalid;

    static void eval(In<"step", N> step,
                     Issue1925Passive<"list_ready", N> list_ready,
                     Issue1925Passive<"dict_ready", N> dict_ready,
                     Issue1925Passive<"list_omitted", N> list_omitted,
                     Issue1925Passive<"dict_omitted", N> dict_omitted,
                     Issue1925Passive<"list_late_empty_only", N> list_late_empty_only,
                     Issue1925Passive<"dict_late_empty_only", N> dict_late_empty_only,
                     Issue1925Passive<"list_late_default", N> list_late_default,
                     Issue1925Passive<"dict_late_default", N> dict_late_default,
                     Issue1925Passive<"list", TSL<N>> list,
                     Issue1925Passive<"dict", Book> dict,
                     Out<N> out) {
        const auto read = [](auto &port) -> Maybe {
            if (port.valid()) { return port.value(); }
            return {};
        };
        rows.push_back({read(list_ready), read(dict_ready), read(list_omitted), read(dict_omitted),
                        read(list_late_empty_only), read(dict_late_empty_only), read(list_late_default),
                        read(dict_late_default)});
        present_invalid.push_back(
            {list.size() == 2 && !list[1].valid(), dict.contains(Int{1}) && !dict.at(Int{1}).valid()});
        out.set(step.value());
    }
};

struct Issue1925ProbeGraph {
    static Port<N> compose(Wiring &w, Port<N> step) {
        auto list = wire<Issue1925ListChanges>(w, step).as<TSL<N>>();
        auto dict = wire<Issue1925DictChanges>(w, step).as<Book>();
        auto zero = wire<stdlib::const_, N>(w, Int{0});
        auto late_zero = wire<Issue1925LateZero>(w, step).as<N>();
        constexpr auto assoc = compiled::ReduceOrder::Associative;
        constexpr auto empty_only = compiled::ReduceZeroPolicy::EmptyOnly;
        auto ready = [&](auto collection) {
            return Port<N>{w, compiled::reduce_(w, collection.erased(), compile_subgraph<Issue1925Combiner<0>>(w),
                                                zero.erased(), assoc, empty_only)};
        };
        auto omitted = [&](auto collection) {
            return Port<N>{w, compiled::reduce_(w, collection.erased(), compile_subgraph<Issue1925Combiner<1>>(w),
                                                std::nullopt, assoc, empty_only)};
        };
        auto late_empty_only = [&](auto collection) {
            return Port<N>{w, compiled::reduce_(w, collection.erased(), compile_subgraph<Issue1925Combiner<2>>(w),
                                                late_zero.erased(), assoc, empty_only)};
        };
        auto late_default = [&](auto collection) {
            return Port<N>{w, compiled::reduce_(w, collection.erased(), compile_subgraph<Issue1925Combiner<3>>(w),
                                                late_zero.erased(), assoc)};
        };
        return wire<Issue1925Observe>(w, step, ready(list), ready(dict), omitted(list), omitted(dict),
                                      late_empty_only(list), late_empty_only(dict), late_default(list),
                                      late_default(dict), list, dict);
    }
};

template <typename Collection, compiled::ReduceZeroPolicy policy = compiled::ReduceZeroPolicy::EmptyOnly>
struct EmptyOnlyReduction {
    static Port<N> compose(Wiring &w, Port<Collection> collection, Port<N> zero) {
        return {w, compiled::reduce_(w, collection.erased(), compile_subgraph<Binary<stdlib::add_>>(w), zero.erased(),
                                     compiled::ReduceOrder::Associative, policy)};
    }
};

struct EmptyOnlyFixedListLateZeroGraph {
    static Port<N> compose(Wiring &w, Port<N> step) {
        auto fixed = wire<Issue1925FixedListChanges>(w, step).as<TSL<N, 2>>();
        auto late_zero = wire<Issue1925LateZero>(w, step).as<N>();
        return {w, compiled::reduce_(w, fixed.erased(), compile_subgraph<Binary<stdlib::add_>>(w), late_zero.erased(),
                                     compiled::ReduceOrder::Associative, compiled::ReduceZeroPolicy::EmptyOnly)};
    }
};

struct EmptyOnlyCapturedReduction {
    static Port<N> compose(Wiring &w, Port<Book> collection, Port<N> bias, Port<N> zero) {
        context::scope<"reduce_bias"> capture{w, bias};
        context::scope<"reduce_offset"> offset{w, wire<stdlib::const_, N>(w, Int{0})};
        return {w, compiled::reduce_(w, collection.erased(),
                                     compile_subgraph<CapturedCombiner<compiled::ReduceOrder::Associative>>(w),
                                     zero.erased(), compiled::ReduceOrder::Associative,
                                     compiled::ReduceZeroPolicy::EmptyOnly)};
    }
};

template <typename Zero> struct EmptyOnlySelectedZero {
    static Port<Zero> compose(Wiring &w, Port<TSD<Int, Zero>> collection, Port<N> choice, Port<Zero> left,
                              Port<Zero> right) {
        const auto zero = wire<SelectTarget<Zero>>(w, choice, left, right).template as<REF<Zero>>();
        return {w, compiled::reduce_(w, collection.erased(), compile_subgraph<PassLeft<Zero>>(w), zero.erased(),
                                     compiled::ReduceOrder::Associative, compiled::ReduceZeroPolicy::EmptyOnly)};
    }
};

struct EmptyOnlySelectedCollection {
    static Port<N> compose(Wiring &w, Port<N> choice, Port<Book> left, Port<Book> right, Port<N> zero) {
        const auto selected = wire<SelectTarget<Book>>(w, choice, left, right).as<REF<Book>>();
        return {w, compiled::reduce_(w, selected.erased(), compile_subgraph<Binary<stdlib::add_>>(w), zero.erased(),
                                     compiled::ReduceOrder::Associative, compiled::ReduceZeroPolicy::EmptyOnly)};
    }
};

struct EmptyOnlyLiftedReduceNodeGraph {
    static Port<N> compose(Wiring &w, Port<Book> collection, Port<N> zero) {
        auto &registry = TypeRegistry::instance();
        const auto *collection_schema = schema_descriptor<Book>::ts_meta();
        const auto *element_schema = schema_descriptor<N>::ts_meta();
        auto combiner = fn<stdlib::add_>();
        const std::array<const TSValueTypeMetaData *, 2> schemas{element_schema, element_schema};
        CompiledSubGraph child = combiner.compile(w, schemas);

        ReduceNodeSpec spec;
        spec.child.graph_builder = std::move(child.graph_builder);
        spec.child.input_bindings = std::move(child.input_bindings);
        spec.child.output_binding = child.output_binding;
        spec.lifted_kernel = lift<stdlib::scalar_add<Int>>().lifted;
        spec.has_zero = true;
        spec.combine_singleton_with_zero = false;

        std::vector<std::pair<std::string, const TSValueTypeMetaData *>> fields{
            {"ts", collection_schema}, {"zero", element_schema}};
        NodeTypeMetaData meta;
        meta.display_name = "reduce_empty_only_lifted";
        meta.input_schema = registry.un_named_tsb(fields);
        meta.output_schema = element_schema;
        const std::array inputs{collection.erased(), zero.erased()};
        NodeBuilder builder = reduce_node(std::move(meta), std::move(spec));
        builder.input_endpoint(graph_wiring_detail::input_endpoint_for_sources(meta.input_schema, inputs));
        return {w, w.add_unique_node(typeid(EmptyOnlyLiftedReduceNodeGraph), std::move(builder), inputs, {})};
    }
};
}  // namespace

// hgraph#1925: ReduceZeroPolicy::EmptyOnly forwards a valid singleton directly even while a
// supplied identity is still invalid, while preserving the ready-identity and empty-input cases.
TEST_CASE("compiled associative reduce supports empty-only zero for TSL and TSD with a late identity",
          "[associative-reduce-1925]") {
    stdlib::register_standard_operators();
    Issue1925Observe::rows.clear();
    Issue1925Observe::present_invalid.clear();
    Issue1925CountingAdd<0>::zero_calls.clear();
    Issue1925CountingAdd<1>::zero_calls.clear();
    Issue1925CountingAdd<2>::zero_calls.clear();
    Issue1925CountingAdd<3>::zero_calls.clear();

    const auto steps = values<Int>(0, 1, 2, 3, 4, 5);
    CHECK_OUTPUT(eval_node<Issue1925ProbeGraph>(steps), steps);

    // Columns: [ready list, ready dict, omitted list, omitted dict,
    //           late EmptyOnly list, late EmptyOnly dict, late default list, late default dict].
    using Row = Issue1925Observe::Row;
    const std::vector<Row> expected_rows{
        {0, 0, std::nullopt, std::nullopt, std::nullopt, std::nullopt, std::nullopt, std::nullopt},
        {2, 2, 2, 2, 2, 2, std::nullopt, std::nullopt},
        {9, 9, 9, 9, 9, 9, 9, 9},
        {2, 2, 2, 2, 2, 2, 2, 2},
        {0, 0, std::nullopt, std::nullopt, 0, 0, 0, 0},
        {5, 5, 5, 5, 5, 5, 5, 5},
    };
    const std::vector<std::array<bool, 2>> expected_presence{
        {true, true}, {true, true}, {false, false}, {true, true}, {true, true}, {false, false}};
    CHECK(Issue1925Observe::rows == expected_rows);
    CHECK(Issue1925Observe::present_invalid == expected_presence);

    // EmptyOnly never feeds zero into the combiner on singletons; default CombineSingleton still does.
    CHECK(Issue1925CountingAdd<0>::zero_calls.empty());
    CHECK(Issue1925CountingAdd<1>::zero_calls.empty());
    CHECK(Issue1925CountingAdd<2>::zero_calls.empty());
    CHECK(Issue1925CountingAdd<3>::zero_calls ==
          std::vector<std::array<Int, 3>>{{3, 2, 0}, {3, 2, 0}, {5, 5, 0}, {5, 5, 0}});

    // Fixed-size TSL follows the same empty-only late-identity timeline.
    CHECK_OUTPUT(eval_node<EmptyOnlyFixedListLateZeroGraph>(steps), values<Int>(none, 2, 9, 2, 0, 5));
}

TEST_CASE("compiled associative reduce with empty-only zero ignores zero ticks on singletons and preserves controls",
          "[associative-reduce-1925]") {
    stdlib::register_standard_operators();

    // Non-identity zero (10) separates EmptyOnly from CombineSingleton on singletons while matching on empty.
    const auto dict_ticks = values<Value>(dict_delta<Int, N>({}), dict_delta<Int, N>({{0, 4}}),
                                          dict_delta<Int, N>({{1, 7}}), none, dict_delta<Int, N>({}, {1}),
                                          dict_delta<Int, N>({}, {0}), dict_delta<Int, N>({{0, 2}}));
    const auto zeros = values<Int>(10, none, none, 20, none, none, none);
    CHECK_OUTPUT((eval_node<EmptyOnlyReduction<Book, compiled::ReduceZeroPolicy::CombineSingleton>>(dict_ticks, zeros)),
                 values<Int>(10, 14, 11, none, 24, 20, 22));
    CHECK_OUTPUT((eval_node<EmptyOnlyReduction<Book, compiled::ReduceZeroPolicy::EmptyOnly>>(dict_ticks, zeros)),
                 values<Int>(10, 4, 11, none, 4, 20, 2));

    // Zero becoming valid or changing while a singleton stays live emits no spurious tick; emptying publishes it.
    const auto singleton_hold_dict = values<Value>(dict_delta<Int, N>({}), dict_delta<Int, N>({{0, 2}}), none, none,
                                                   dict_delta<Int, N>({}, {0}), none);
    const auto singleton_hold_list =
        values<Value>(dynamic_list_delta<N>({}, {}, 2), dynamic_list_delta<N>({{0, 2}}, {}, 2), none, none,
                      dynamic_list_delta<N>({}, {0}, 2), none);
    const auto late_moving_zero = values<Int>(none, none, 0, 10, none, 15);
    const auto expected_hold = values<Int>(none, 2, none, none, 10, 15);
    CHECK_OUTPUT((eval_node<EmptyOnlyReduction<Book>>(singleton_hold_dict, late_moving_zero)), expected_hold);
    CHECK_OUTPUT((eval_node<EmptyOnlyReduction<TSL<N>>>(singleton_hold_list, late_moving_zero)), expected_hold);
    CHECK_OUTPUT((eval_node<EmptyOnlyLiftedReduceNodeGraph>(singleton_hold_dict, late_moving_zero)), expected_hold);

    // Singleton -> empty while zero is still invalid -> zero arrives later while empty.
    const auto empty_before_zero_dict =
        values<Value>(dict_delta<Int, N>({{0, 2}}), dict_delta<Int, N>({}, {0}), none, dict_delta<Int, N>({{0, 6}}));
    const auto empty_before_zero_list =
        values<Value>(dynamic_list_delta<N>({{0, 2}}, {}, 1), dynamic_list_delta<N>({}, {0}, 1), none,
                      dynamic_list_delta<N>({{0, 6}}, {}, 1));
    const auto very_late_zero = values<Int>(none, none, 0, none);
    const auto expected_late_empty = values<Int>(2, none, 0, 6);
    CHECK_OUTPUT((eval_node<EmptyOnlyReduction<Book>>(empty_before_zero_dict, very_late_zero)), expected_late_empty);
    CHECK_OUTPUT((eval_node<EmptyOnlyReduction<TSL<N>>>(empty_before_zero_list, very_late_zero)), expected_late_empty);
    CHECK_OUTPUT((eval_node<EmptyOnlyLiftedReduceNodeGraph>(empty_before_zero_dict, very_late_zero)),
                 expected_late_empty);

    // Captured combiner: capture ticks do not perturb a singleton under EmptyOnly.
    const auto cap_book = values<Value>(dict_delta<Int, N>({}), dict_delta<Int, N>({{0, 4}}), none,
                                        dict_delta<Int, N>({{1, 7}}), dict_delta<Int, N>({}, {1}),
                                        dict_delta<Int, N>({}, {0}), none);
    const auto bias = values<Int>(10, none, 20, none, none, none, 30);
    CHECK_OUTPUT(eval_node<EmptyOnlyCapturedReduction>(cap_book, bias, values<Int>(100, none, none, none, none, none, none)),
                 values<Int>(100, 4, none, 31, 4, 100, none));

    // REF-backed bundle zero: re-points publish while empty, stay quiet on singleton, and publish on re-empty.
    const auto seed_book = values<Value>(dict_delta<Int, Seed>({}), dict_delta<Int, Seed>({{0, tsb_delta<Seed>(Int{7})}}),
                                         none, dict_delta<Int, Seed>({}, {0}));
    CHECK_OUTPUT(eval_node<EmptyOnlySelectedZero<Seed>>(seed_book, values<Int>(0, none, 1, none),
                                                        values<Value>(tsb_delta<Seed>(Int{100})),
                                                        values<Value>(tsb_delta<Seed>(Int{200}))),
                 values<Value>(tsb_delta<Seed>(Int{100}), tsb_delta<Seed>(Int{7}), none, tsb_delta<Seed>(Int{200})));

    // REF-backed collection: withdrawn -> singleton with invalid zero -> late zero arrives -> withdrawn again.
    CHECK_OUTPUT(eval_node<EmptyOnlySelectedCollection>(
                     values<Int>(2, 0, none, 2, 1),
                     values<Value>(dict_delta<Int, N>({{0, 2}})),
                     values<Value>(dict_delta<Int, N>({{0, 3}, {1, 4}})),
                     values<Int>(none, none, 0, none, none)),
                 values<Int>(none, 2, none, 0, 7));

    // Ordered reduction rejects EmptyOnly.
    Wiring w;
    const auto book = WiringPortRef::null_source(schema_descriptor<Book>::ts_meta());
    const auto zero = WiringPortRef::null_source(schema_descriptor<N>::ts_meta());
    CHECK_THROWS_WITH(
        compiled::reduce_(w, book, compile_subgraph<Binary<stdlib::add_>>(w), zero, compiled::ReduceOrder::Ordered,
                          compiled::ReduceZeroPolicy::EmptyOnly),
        "reduce_: empty-only zero applies only to associative reductions");

    // Combiner count stays zero for empty and singleton under EmptyOnly.
    Wiring count_w;
    auto count_book = wire<stdlib::const_, Book>(count_w, stdlib::make_map<Int, Int>({{Int{0}, Int{2}}}));
    auto count_zero = wire<stdlib::const_, N>(count_w, Int{0});
    auto count_out = compiled::reduce_(count_w, count_book.erased(), compile_subgraph<Binary<stdlib::add_>>(count_w),
                                       count_zero.erased(), compiled::ReduceOrder::Associative,
                                       compiled::ReduceZeroPolicy::EmptyOnly);
    wire<stdlib::null_sink>(count_w, Port<N>{count_w, std::move(count_out)});
    auto executor = run_graph(std::move(count_w).finish());
    auto graph = executor.view().graph();
    bool saw_reduce = false;
    for (std::size_t index = 0; index < graph.node_count(); ++index) {
        auto node = graph.node_at(index);
        if (!node.is<ReduceNodeView>()) { continue; }
        auto reduce = node.as<ReduceNodeView>();
        CHECK(reduce.leaf_count() == 1);
        CHECK(reduce.combiner_count() == 0);
        saw_reduce = true;
    }
    CHECK(saw_reduce);
}

TEST_CASE("compiled ordered reduce follows withdrawal of a structural reference zero", "[ordered-reduce-review]") {
    stdlib::register_standard_operators();
    const auto clock = values<Int>(0, 1, 2, 3);
    const auto withdraw = values<Int>(0, 2, none, 1);
    const auto empty = values<Value>(dict_delta<Int, N>({}));
    const auto quiet = values<Value>(dict_delta<Int, N>({{0, 1}}));
    const auto ticking = values<Value>(dict_delta<Int, N>({{0, 1}}), dict_delta<Int, N>({{0, 2}}));
    const auto left = values<Value>(tsb_delta<Seed>(Int{100}), none, tsb_delta<Seed>(Int{101}));
    const auto right = values<Value>(tsb_delta<Seed>(Int{200}));
    const auto expected = values<Str>("tick:100!", "invalid", "invalid", "tick:200!");
    CHECK_OUTPUT(eval_node<ObserveSelectedZero<Seed>>(clock, empty, withdraw, left, right), expected);
    CHECK_OUTPUT(eval_node<ObserveSelectedZero<Seed>>(clock, quiet, withdraw, left, right), expected);
    CHECK_OUTPUT(eval_node<ObserveSelectedZero<Seed>>(clock, ticking, withdraw, left, right), expected);
    CHECK_OUTPUT(eval_node<ObserveSelectedZero<Seed>>(
                     clock, quiet, values<Int>(0, 1), left, values<Value>(none, none, none, tsb_delta<Seed>(Int{200}))),
                 expected);

    using List = TSL<N, 2>;
    CHECK_OUTPUT(eval_node<ObserveSelectedZero<List>>(clock, quiet, withdraw,
                     values<Value>(list_delta<N>({10, 20}), none, list_delta<N>({11, 21})),
                     values<Value>(list_delta<N>({30, 40}))),
                 values<Str>("tick:10!:20!", "invalid", "invalid", "tick:30!:40!"));
    // Only b withdraws. The still-valid bundle observes the change (TS-7),
    // while neither the held a nor the withdrawn b ticks (TS-17).
    CHECK_OUTPUT(eval_node<ObservePartialZero>(clock, quiet, values<Int>(0, 1),
                     values<Int>(10, none, none, 11), values<Int>(20, none, 21)),
                 values<Str>("tick:10!:20!", "tick:10:-", "quiet:10:-", "tick:11!:-"));
}

TEST_CASE("compiled ordered reduce forwards keyed zero removals on REF changes", "[ordered-reduce-review-r4]") {
    stdlib::register_standard_operators();
    using Set = TSS<Int>;
    const auto empty = values<Value>(dict_delta<Int, N>({}));
    const auto live = values<Value>(dict_delta<Int, N>({{0, 1}}));
    const auto choice = values<Int>(0, 1, 2, 0);
    const auto clock = values<Int>(0, 1, 2, 3);
    for (const auto &book : {empty, live}) {
        CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Set, PassAccumulator<Set>>>(
                         book, choice, values<Value>(set_delta<Int>({1, 2}, {})),
                         values<Value>(set_delta<Int>({2, 3}, {})))),
                     values<Value>(set_delta<Int>({1, 2}, {}), set_delta<Int>({3}, {1}),
                                   set_delta<Int>({}, {2, 3}), set_delta<Int>({1, 2}, {})));
        CHECK_OUTPUT(eval_node<ObserveSelectedDictionaryZero>(
                         clock, book, choice, values<Value>(dict_delta<Int, N>({{1, 10}, {2, 20}})),
                         values<Value>(dict_delta<Int, N>({{2, 200}, {3, 300}}))), clock);
    }
}

TEST_CASE("compiled ordered reduce exposes scalar clears through a fixed reference zero", "[ordered-reduce-review-r4]") {
    stdlib::register_standard_operators();
    const auto empty = values<Value>(dict_delta<Int, N>({}));
    const auto live = values<Value>(dict_delta<Int, N>({{0, 1}}));
    const auto clock = values<Int>(0, 1, 2, 3);
    const auto first = values<Int>(10, -1, none, 30);
    const auto second = values<Int>(20, none, -1);
    for (const auto &book : {empty, live}) {
        CHECK_OUTPUT(eval_node<ObserveSelectedZeroClears<Seed>>(clock, book, values<Int>(0), first, second), clock);
        CHECK_OUTPUT(eval_node<ObserveSelectedZeroClears<SeedPair>>(clock, book, values<Int>(0), first, second), clock);
        CHECK_OUTPUT((eval_node<ObserveSelectedZeroClears<TSL<N, 2>>>(clock, book, values<Int>(0), first, second)), clock);
    }
}

TEST_CASE("compiled ordered reduce samples each quiet valid field of a passed-through zero", "[ordered-reduce-review-r4]") {
    stdlib::register_standard_operators();
    using Fold = ReduceSelected<Book, SeedPair, PassAccumulator<SeedPair>, compiled::ReduceOrder::Ordered>;
    const auto empty = values<Value>(dict_delta<Int, N>({}));
    const auto live = values<Value>(dict_delta<Int, N>({{0, 1}}));
    const auto zero = values<Value>(tsb_delta<SeedPair>(Int{10}, Int{20}), tsb_delta<SeedPair>(Int{11}, none));
    const auto expected = values<Value>(tsb_delta<SeedPair>(Int{10}, Int{20}), tsb_delta<SeedPair>(Int{11}, Int{20}));
    CHECK_OUTPUT(eval_node<Fold>(values<Int>(0, 1), empty, empty, zero), expected);
    CHECK_OUTPUT(eval_node<Fold>(values<Int>(0, 1), live, live, zero), expected);
}

TEST_CASE("compiled ordered reduce compares the first member to the previously published REF zero",
          "[ordered-reduce-direct-output]") {
    stdlib::register_standard_operators();
    const auto left = dict_delta<Int, N>({{1, 10}, {2, 20}});
    const auto right = dict_delta<Int, N>({{3, 300}});
    const auto overlap = dict_delta<Int, N>({{2, 200}});
    check_zero_to_member<Book>(left, right, dict_delta<Int, N>({{9, 90}}), dict_delta<Int, N>({{9, 90}}, {1, 2}));
    check_zero_to_member<Book>(left, right, overlap, dict_delta<Int, N>({{2, 200}}, {1}));
    const auto shelf = values<Value>(dict_delta<Int, Book>({}), dict_delta<Int, Book>({{0, overlap}}));
    for (const Int choice : {1, 2}) {
        const auto clock = values<Int>(0, 1);
        CHECK_OUTPUT(eval_node<ReduceZeroToMemberKeys>(clock, shelf, values<Int>(0, choice),
                                                       values<Value>(left), values<Value>(right)), clock);
    }
    using Set = TSS<Int>;
    check_zero_to_member<Set>(set_delta<Int>({1, 2}, {}), set_delta<Int>({3}, {}),
                              set_delta<Int>({9}, {}), set_delta<Int>({9}, {1, 2}));
    check_zero_to_member<Set>(set_delta<Int>({1, 2}, {}), set_delta<Int>({3}, {}),
                              set_delta<Int>({2}, {}), set_delta<Int>({}, {1}));
    using Bundle = UnNamedTSB<Field<"d", Book>, Field<"x", N>>;
    check_zero_to_member<Bundle>(tsb_delta<Bundle>(Value{left}, Int{100}), tsb_delta<Bundle>(Value{right}, Int{200}),
                                 tsb_delta<Bundle>(Value{overlap}, Int{99}),
                                 tsb_delta<Bundle>(dict_delta<Int, N>({{2, 200}}, {1}), Int{99}));
}

TEST_CASE("compiled ordered reduce preserves fixed-list position removals through a REF zero",
          "[ordered-reduce-direct-output]") {
    stdlib::register_standard_operators();
    const auto empty = values<Value>(dict_delta<Int, N>({}));
    const auto live = values<Value>(dict_delta<Int, N>({{0, 1}}));
    const auto clock = values<Int>(0, 1, 2, 3);
    const auto first = values<Int>(10, -1, none, 30);
    const auto second = values<Int>(20, none, -1);
    for (const auto &book : {empty, live}) {
        CHECK_OUTPUT(eval_node<ReduceFixedZeroListDelta>(clock, book, values<Int>(0), first, second), clock);
        CHECK_OUTPUT(eval_node<ReduceFixedZeroListWithClears>(book, values<Int>(0), first, second),
                     values<Value>(list_delta<N>({10, 20}), list_delta<N>({}, {0}), none, list_delta<N>({{0, 30}})));
    }
}

TEST_CASE("fixed-list final clear exposes its removed position on every binding",
          "[ordered-reduce-direct-output]") {
    stdlib::register_standard_operators();
    const auto book = values<Value>(dict_delta<Int, N>({}));
    const auto clock = values<Int>(0, 1, 2, 3);
    const auto choice = values<Int>(0);
    const auto first = values<Int>(10, -1);
    const auto second = values<Int>(20, none, -1);
    CHECK_OUTPUT((eval_node<ObserveFixedZeroListBinding<FixedZeroListBinding::Plain>>(
                     clock, book, choice, first, second)), clock);
    CHECK_OUTPUT((eval_node<ObserveFixedZeroListBinding<FixedZeroListBinding::Reference>>(
                     clock, book, choice, first, second)), clock);
    CHECK_OUTPUT((eval_node<ObserveFixedZeroListBinding<FixedZeroListBinding::Reduce>>(
                     clock, book, choice, first, second)), clock);
}

TEST_CASE("compiled ordered reduce keeps a captured input across collection re-points") {
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<ReduceSelectedWithCapture>(
                     values<Int>(0, 1, 0), values<Value>(dict_delta<Int, N>({{0, 1}, {1, 2}})),
                     values<Value>(dict_delta<Int, N>({{0, 10}, {1, 20}, {2, 30}})), values<Int>(10, none, 5),
                     values<Int>(100)),
                 values<Int>(77, 10, 87));
}

TEST_CASE("compiled ordered reduce follows a collection re-pointed through a switch") {
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<ReduceSwitchedBook>(values<Int>(0, 1, 2, 0), values<Int>(100)),
                 values<Int>(10012, 101230, 100, 10012));
    CHECK_OUTPUT(eval_node<ReduceSwitchedPassThrough>(
                     values<Int>(0, 1, 2, 0, 1), values<Value>(dict_delta<Int, N>({{0, 1}, {1, 2}})),
                     values<Value>(dict_delta<Int, N>({{0, 10}, {1, 20}, {2, 30}}), none,
                                   dict_delta<Int, N>({}, {2})),
                     values<Int>(100)),
                 values<Int>(10012, 101230, 100, 10012, 10120));
}

TEST_CASE("compiled ordered reduce validates the keys of a re-pointed dictionary") {
    stdlib::register_standard_operators();
    CHECK_THROWS_WITH(
        (eval_node<ReduceSelected<Book, N, Binary<ShiftAdd>, compiled::ReduceOrder::Ordered>>(
            values<Int>(0, 1), values<Value>(dict_delta<Int, N>({{0, 1}, {1, 2}})),
            values<Value>(dict_delta<Int, N>({{0, 10}, {2, 30}})), values<Int>(100))),
        Catch::Matchers::ContainsSubstring("ordered reduce requires contiguous integer keys from zero"));
}

TEST_CASE("compiled ordered reduce restores a checkpoint across collection re-points") {
    stdlib::register_standard_operators();
    const auto a = dict_delta<Int, N>({{0, 1}, {1, 2}});
    const auto b = dict_delta<Int, N>({{0, 10}, {1, 20}, {2, 30}});
    const auto shrink = dict_delta<Int, N>({}, {2});
    const auto saved_reduction = [](auto &&run) {
        GlobalContext context;
        std::optional<ComponentCheckpoint> image;
        configure_component_recovery(context.state().view(), ComponentRecoveryConfig{
            .component_id = "selected_reduction",
            .load = [&] { return image; },
            .commit = [&](const ComponentCheckpoint &saved) { image = saved; },
        });
        run(image);
    };

    // Saved before the reference moves.
    saved_reduction([&](const std::optional<ComponentCheckpoint> &image) {
        const auto cut = MIN_ST + MIN_TD;
        CHECK_OUTPUT(eval_node_with_options<SavedSelectedReduction>({.start_time = MIN_ST, .end_time = cut},
                                                                    values<Int>(0), values<Value>(a),
                                                                    values<Value>(b), values<Int>(100)),
                     values<Int>(10012));
        REQUIRE(image.has_value());
        CHECK_OUTPUT(eval_node_with_options<SavedSelectedReduction>(
                         {.start_time = cut, .end_time = cut + 3 * MIN_TD}, values<Int>(none, 1, none),
                         values<Value>(none, none, none), values<Value>(none, none, shrink),
                         values<Int>(none, none, none)),
                     values<Int>(none, 101230, 10120));
    });

    // Saved after it moved.
    saved_reduction([&](const std::optional<ComponentCheckpoint> &image) {
        const auto cut = MIN_ST + 2 * MIN_TD;
        CHECK_OUTPUT(eval_node_with_options<SavedSelectedReduction>(
                         {.start_time = MIN_ST, .end_time = cut}, values<Int>(0, 1), values<Value>(a, none),
                         values<Value>(b, none), values<Int>(100, none)),
                     values<Int>(10012, 101230));
        REQUIRE(image.has_value());
        CHECK_OUTPUT(eval_node_with_options<SavedSelectedReduction>(
                         {.start_time = cut, .end_time = cut + 3 * MIN_TD}, values<Int>(none, 0, 1),
                         values<Value>(none, none, none),
                         values<Value>(dict_delta<Int, N>({{2, 35}}), none, shrink),
                         values<Int>(none, none, none)),
                     values<Int>(101235, 10012, 10120));
    });
}

TEST_CASE("compiled ordered reduce republishes a passed-through accumulator when the collection re-points") {
    stdlib::register_standard_operators();
    const auto held = dict_delta<Int, N>({{5, 42}});
    CHECK_OUTPUT((eval_node<ReduceSelected<Book, Book, PassAccumulator<Book>, compiled::ReduceOrder::Ordered>>(
                     values<Int>(0, 1, none, 0), values<Value>(dict_delta<Int, N>({{0, 1}})),
                     values<Value>(dict_delta<Int, N>({{0, 2}})), values<Value>(held))),
                 values<Value>(held, held, none, held));
}

TEST_CASE("compiled reduce presents a re-pointed collection's members as they are now") {
    stdlib::register_standard_operators();
    const auto choice = values<Int>(0, 1, 0);
    const auto a = values<Value>(
        dict_delta<Int, Book>({{0, dict_delta<Int, N>({{1, 1}})}, {1, dict_delta<Int, N>({{3, 3}})}}));
    const auto b = values<Value>(
        dict_delta<Int, Book>({{0, dict_delta<Int, N>({{2, 2}})}, {1, dict_delta<Int, N>({{4, 4}})}}));
    const auto zero = values<Value>(dict_delta<Int, N>({}));
    const auto expected = values<Value>(dict_delta<Int, N>({{1, 1}, {3, 3}}),
                                        dict_delta<Int, N>({{2, 2}, {4, 4}}, {1, 3}),
                                        dict_delta<Int, N>({{1, 1}, {3, 3}}, {2, 4}));
    CHECK_OUTPUT((eval_node<ReduceSelected<Shelf, Book, Union, compiled::ReduceOrder::Ordered>>(choice, a, b, zero)),
                 expected);
    CHECK_OUTPUT(
        (eval_node<ReduceSelected<Shelf, Book, Union, compiled::ReduceOrder::Associative>>(choice, a, b, zero)),
        expected);
}

// Explicitly selected, with the growth benchmark in test_reduce.cpp:
//   hgraph_unit_tests '[ordered-reduce-scaling]'
// The reference moves between two lists of the same length on every tick, so
// every link refolds once per tick. The per-element figure must stay flat as
// the lists get longer.
TEST_CASE("compiled ordered reduce refolds a re-pointed list at the same cost per element at any length",
          "[.][ordered-reduce-scaling]") {
    stdlib::register_standard_operators();
    constexpr std::size_t moves = 32;
    for (const std::size_t count : {500, 1000, 2000, 4000}) {
        std::vector<std::optional<Int>> choice;
        for (std::size_t tick = 0; tick < moves; ++tick) { choice.emplace_back(static_cast<Int>(tick % 2)); }
        const auto list_of = [count](Int value) {
            return std::vector<std::optional<Value>>{
                dynamic_list_delta<N>(std::vector<std::optional<Int>>(count, value), {}, count)};
        };
        const auto started = std::chrono::steady_clock::now();
        const auto result = eval_node<ReduceSelected<TSL<N>, N, Binary<stdlib::add_>, compiled::ReduceOrder::Ordered>>(
            choice, list_of(1), list_of(2), values<Int>(0));
        const auto elapsed_ms =
            std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - started).count();
        REQUIRE(result.size() == moves);
        REQUIRE(result.back() == static_cast<Int>(2 * count));
        std::cout << "ordered_reduce_repoint count=" << count << " run_ms=" << elapsed_ms
                  << " ns_per_element=" << elapsed_ms * 1.0e6 / static_cast<double>(moves * count) << '\n';
    }
}

TEST_CASE("compiled reduce capture ticks keep the empty and singleton rules") {
    stdlib::register_standard_operators();
    constexpr auto associative = compiled::ReduceOrder::Associative;
    const auto book = values<Value>(dict_delta<Int, N>({}), dict_delta<Int, N>({{0, 4}}), none,
                                    dict_delta<Int, N>({{1, 7}}), dict_delta<Int, N>({}, {1}),
                                    dict_delta<Int, N>({}, {0}), none);
    const auto bias = values<Int>(10, none, 20, none, none, none, 30);
    const auto zero = values<Int>(100, none, none, none, none, none, none);
    CHECK_OUTPUT((eval_node<CapturedReduction<Book, associative>>(book, bias)),
                 values<Int>(none, 4, none, 31, 4, none, none));
    CHECK_OUTPUT((eval_node<SeededCapturedReduction<Book, associative>>(book, bias, zero)),
                 values<Int>(100, 114, 124, 31, 124, 100, none));
}

TEST_CASE("compiled reduce can return a captured reference that changes its source") {
    stdlib::register_standard_operators();
    const auto book = values<Value>(dict_delta<Int, N>({{0, 1}, {1, 2}}), none, none, none);
    const auto left = values<Int>(10, none, none, none);
    const auto right = values<Int>(20, none, 21, none);
    const auto select_right = values<Bool>(false, true, none, false);
    const auto zero = values<Int>(100, none, none, none);
    const auto expected = values<Int>(10, 20, 21, 10);
    CHECK_OUTPUT(eval_node<ReduceCapturedReference<compiled::ReduceOrder::Associative>>(
                     book, left, right, select_right, zero), expected);
    CHECK_OUTPUT(eval_node<ReduceCapturedReference<compiled::ReduceOrder::Ordered>>(
                     book, left, right, select_right, zero), expected);
}

TEST_CASE("compiled associative reduce reads every due captured reference target") {
    stdlib::register_standard_operators();
    const auto target = values<Int>(1000, 1001, 1002, none, none, 1005, 1006, none);
    const auto zero = values<Int>(100, none, none, none, none, none, 200, none);
    const auto expected = values<Int>(3010, 3013, 3020, none, 3022, 3031, 3034, none);
    CHECK_OUTPUT(eval_node<ReadCapturedReference<Book>>(
                     values<Value>(dict_delta<Int, N>({{0, 1}, {1, 2}, {2, 3}, {3, 4}}), none,
                                   dict_delta<Int, N>({{0, 5}}), none, dict_delta<Int, N>({{3, 6}})),
                     target, zero),
                 expected);
    CHECK_OUTPUT(eval_node<ReadCapturedReference<TSL<N>>>(
                     values<Value>(dynamic_list_delta<N>({{0, 1}, {1, 2}, {2, 3}, {3, 4}}, {}, 4), none,
                                   dynamic_list_delta<N>({{0, 5}}), none, dynamic_list_delta<N>({{3, 6}})),
                     target, zero),
                 expected);
}

TEST_CASE("compiled ordered reduce still requires zero for a captured combiner") {
    stdlib::register_standard_operators();
    constexpr auto ordered = compiled::ReduceOrder::Ordered;
    CHECK_THROWS_WITH(
        (eval_node<CapturedReduction<Book, ordered>>(
            values<Value>(dict_delta<Int, N>({{0, 1}, {1, 2}})), values<Int>(10))),
        "reduce_: an ordered fold requires zero");
}

TEST_CASE("compiled mesh follows peer changes and explicit removal and re-add with the ordinary timing") {
    stdlib::register_standard_operators();
    const auto links = values<Value>(dict_delta<Int, N>({{2, 1}}), dict_delta<Int, N>({{2, 0}}), none, none);
    const auto keys = values<Value>(set_delta<Int>({2}, {}), none, set_delta<Int>({}, {2}), set_delta<Int>({2}, {}));
    const auto expected = values<Value>(dict_delta<Int, N>({{1, 1}, {2, 3}}), dict_delta<Int, N>({{0, 0}, {2, 2}}, {1}),
                                        dict_delta<Int, N>({}, {0, 2}), dict_delta<Int, N>({{0, 0}, {2, 2}}));
    CHECK_OUTPUT(eval_node<Mesh<false>>(links, keys), expected);
    CHECK_OUTPUT(eval_node<Mesh<true>>(links, keys), expected);
}

TEST_CASE("a compiled mesh resumes a saved peer subscription without an extra tick") {
    stdlib::register_standard_operators();
    GlobalContext context;
    std::optional<ComponentCheckpoint> image;
    configure_component_recovery(context.state().view(), ComponentRecoveryConfig{
        .component_id = "mesh_strategy",
        .load = [&] { return image; },
        .commit = [&](const ComponentCheckpoint &saved) { image = saved; },
    });
    const auto resume = MIN_ST + MIN_TD;
    CHECK_OUTPUT(eval_node_with_options<SavedMesh>({.start_time = MIN_ST, .end_time = resume},
                     values<Value>(dict_delta<Int, N>({{2, 1}})), values<Value>(set_delta<Int>({2}, {}))),
                 values<Value>(dict_delta<Int, N>({{1, 1}, {2, 3}})));
    REQUIRE(image.has_value());
    CHECK_OUTPUT(eval_node_with_options<SavedMesh>({.start_time = resume, .end_time = resume + 3 * MIN_TD},
                     values<Value>(none, dict_delta<Int, N>({{2, 0}}), none),
                     values<Value>(none, none, set_delta<Int>({}, {2}))),
                 values<Value>(none, dict_delta<Int, N>({{0, 0}, {2, 2}}, {1}), dict_delta<Int, N>({}, {0, 2})));
}

TEST_CASE("compiled map and mesh bind multiple per-key collections in child argument order") {
    stdlib::register_standard_operators();
    const auto left = values<Value>(dict_delta<Int, N>({{1, 2}, {2, 3}}), none, none,
                                    dict_delta<Int, N>({}, {1}), none, dict_delta<Int, N>({{1, 8}}));
    const auto right = values<Value>(dict_delta<Int, N>({{1, 10}}), dict_delta<Int, N>({{2, 20}}), none, none, none, none);
    const auto offset = values<Int>(5, none, 6);
    const auto keys = values<Value>(set_delta<Int>({1}, {}), set_delta<Int>({2}, {}), none, none,
                                    set_delta<Int>({}, {1}), set_delta<Int>({1}, {}));
    const auto expected = values<Value>(dict_delta<Int, N>({{1, 17}}), dict_delta<Int, N>({{2, 28}}),
                                        dict_delta<Int, N>({{1, 18}, {2, 29}}), none, dict_delta<Int, N>({}, {1}),
                                        dict_delta<Int, N>({{1, 24}}));
    CHECK_OUTPUT((eval_node<Multiple<stdlib::map_, false>>(left, offset, right, keys)), expected);
    CHECK_OUTPUT((eval_node<Multiple<stdlib::map_, true>>(left, offset, right, keys)), expected);
    CHECK_OUTPUT((eval_node<Multiple<stdlib::mesh_, false>>(left, offset, right, keys)), expected);
    CHECK_OUTPUT((eval_node<Multiple<stdlib::mesh_, true>>(left, offset, right, keys)), expected);
    RecordPair::visits.clear();
    CHECK_OUTPUT(eval_node<MultipleSink<false>>(left, offset, right, keys), left);
    auto operator_visits = RecordPair::visits;
    std::ranges::sort(operator_visits);
    CHECK(operator_visits == std::vector<std::pair<Int, Int>>{{1, 17}, {1, 18}, {1, 24}, {2, 28}, {2, 29}});
    RecordPair::visits.clear();
    CHECK_OUTPUT(eval_node<MultipleSink<true>>(left, offset, right, keys), left);
    std::ranges::sort(RecordPair::visits);
    CHECK(RecordPair::visits == operator_visits);
    const auto a = values<Value>(dynamic_list_delta<N>({{0, 2}}, {}, 1), dynamic_list_delta<N>({{1, 4}}, {}, 2));
    const auto b = values<Value>(dynamic_list_delta<N>({{0, 3}}, {}, 1), dynamic_list_delta<N>({{1, 5}}, {}, 2));
    const auto listed = values<Value>(dynamic_list_delta<N>({{0, 15}}, {}, 1), dynamic_list_delta<N>({{1, 19}}, {}, 2));
    CHECK_OUTPUT(eval_node<MultipleLists>(a, values<Int>(10), b), listed);
}

TEST_CASE("compiled dictionary map validates its multiplexed indices, collection types and lifecycle keys") {
    stdlib::register_standard_operators();
    Wiring w;
    const auto book = WiringPortRef::null_source(schema_descriptor<Book>::ts_meta());
    const auto other = WiringPortRef::null_source(schema_descriptor<TSD<Str, N>>::ts_meta());
    const auto key_set = WiringPortRef::null_source(schema_descriptor<TSS<Int>>::ts_meta());
    const auto offset = WiringPortRef::null_source(schema_descriptor<N>::ts_meta());
    const auto child = compile_subgraph<Weighted>(w);
    const std::array inputs{book, offset, book};
    const auto wire_map = [&](std::span<const std::size_t> split, std::optional<WiringPortRef> keys) {
        return compiled::map_(w, inputs, split, child, MapKeyArg::None, keys);
    };
    CHECK_THROWS_AS(wire_map({}, key_set), std::invalid_argument);
    CHECK_THROWS_AS(wire_map(std::array<std::size_t, 1>{3}, key_set), std::invalid_argument);
    CHECK_THROWS_AS(wire_map(std::array<std::size_t, 2>{0, 0}, key_set), std::invalid_argument);
    CHECK_THROWS_AS(wire_map(std::array<std::size_t, 2>{0, 1}, key_set), std::invalid_argument);
    constexpr std::array<std::size_t, 2> split{0, 2};
    CHECK_THROWS_AS(wire_map(split, std::nullopt), std::invalid_argument);
    CHECK_THROWS_AS(wire_map(split, offset), std::invalid_argument);
    CHECK_THROWS_AS(compiled::mesh_(w, std::array{book, offset, other}, split, child, MapKeyArg::None, key_set),
                    std::invalid_argument);
}

/** A REF to ``left`` (0), to ``right`` (1), an empty reference (2) or nothing, and
    invalid (3). */
template <typename T> struct SelectOrInvalidate {
    static void eval(In<"choice", N> choice,
                     In<"left", REF<T>, InputActivity::Passive, InputValidity::Unchecked> left,
                     In<"right", REF<T>, InputActivity::Passive, InputValidity::Unchecked> right,
                     Out<REF<T>> out) {
        if (choice.value() == 0) { out.set(left.value()); }
        else if (choice.value() == 1) { out.set(right.value()); }
        else if (choice.value() == 2) { out.set(TimeSeriesReference::empty()); }
        else if (choice.value() == 3) { static_cast<void>(out.begin_mutation(out.evaluation_time()).invalidate()); }
    }
};

/** What an active consumer with unchecked validity reads. */
template <typename T> struct ObserveReading {
    static void eval(In<"val", T, InputActivity::Active, InputValidity::Unchecked> val, Out<TS<Str>> out) {
        const TSInputView &ts = val.base();
        Str reading = ts.valid() ? "valid" : "invalid";
        reading += ts.modified() ? ":mod" : ":unmod";
        reading += ts.delta_value().has_value() ? ":delta" : ":nodelta";
        out.set(reading);
    }
};

using Window3 = TSW<Int, 3, 1>;

template <typename T> struct DirectSelected {
    static Port<T> compose(Wiring &w, Port<N> choice, Port<T> left, Port<T> right) {
        const auto selected = wire<SelectOrInvalidate<T>>(w, choice, left, right).template as<REF<T>>();
        return {w, selected.erased()};
    }
};

template <typename T> struct ObserveDirectSelected {
    static Port<TS<Str>> compose(Wiring &w, Port<N> choice, Port<T> left, Port<T> right) {
        return wire<ObserveReading<T>>(w, DirectSelected<T>::compose(w, choice, left, right));
    }
};

template <typename T> struct ObserveReducedSelected {
    static Port<TS<Str>> compose(Wiring &w, Port<Book> book, Port<N> choice, Port<T> left, Port<T> right) {
        const auto zero = wire<SelectOrInvalidate<T>>(w, choice, left, right).template as<REF<T>>();
        const Port<T> result{w, compiled::reduce_(w, book.erased(), compile_subgraph<PassAccumulator<T>>(w),
                                                  zero.erased(), compiled::ReduceOrder::Ordered)};
        return wire<ObserveReading<T>>(w, result);
    }
};

struct WindowOf {
    static Port<Window3> compose(Wiring &w, Port<N> value) {
        return wire<stdlib::to_window>(w, value, Int{3}, Int{1}).as<Window3>();
    }
};

struct SelectWindows {
    static Port<TS<Str>> compose(Wiring &w, Port<N> choice, Port<N> left, Port<N> right) {
        return ObserveDirectSelected<Window3>::compose(w, choice, WindowOf::compose(w, left),
                                                        WindowOf::compose(w, right));
    }
};

/** The window itself is the graph output, so the harness records what it publishes. */
struct RecordSelectedWindow {
    static Port<Window3> compose(Wiring &w, Port<N> choice, Port<N> left, Port<N> right) {
        return DirectSelected<Window3>::compose(w, choice, WindowOf::compose(w, left), WindowOf::compose(w, right));
    }
};

struct SelectWindowsThroughReduce {
    static Port<TS<Str>> compose(Wiring &w, Port<Book> book, Port<N> choice, Port<N> left, Port<N> right) {
        return ObserveReducedSelected<Window3>::compose(w, book, choice, WindowOf::compose(w, left),
                                                         WindowOf::compose(w, right));
    }
};

TEST_CASE("a withdrawn window or dynamic list reads invalid and unmodified with no delta",
          "[ref-withdrawal-1934]") {
    stdlib::register_standard_operators();
    // Cycle 0 publishes; 1 is an empty reference; 2 is quiet; 3 selects again.
    const auto choice = values<Int>(0, 2, none, 0);
    const auto expected = values<Str>("valid:mod:delta", "invalid:unmod:nodelta", none, "valid:mod:nodelta");
    const auto left = values<Int>(1, none, none, none);
    const auto right = values<Int>(10, none, none, none);
    CHECK_OUTPUT(eval_node<SelectWindows>(choice, left, right), expected);
    // Selecting a window that has not published reads the same: no delta, however
    // the empty window behind the link is stored (r4-D4).
    const auto unpublished = values<Int>(none, none, none, none);
    CHECK_OUTPUT(eval_node<SelectWindows>(values<Int>(0, 1, none, 0), left, unpublished), expected);
    CHECK_OUTPUT(eval_node<SelectWindowsThroughReduce>(values<Value>(dict_delta<Int, N>({{0, 1}})),
                                                       values<Int>(0, 1, none, 0), left, unpublished),
                 expected);
    // Invalidating the selector reads the same.
    CHECK_OUTPUT(eval_node<SelectWindows>(values<Int>(0, 3, none, 0), left, right), expected);
    for (const auto &book : {values<Value>(dict_delta<Int, N>({})), values<Value>(dict_delta<Int, N>({{0, 1}}))}) {
        CHECK_OUTPUT(eval_node<SelectWindowsThroughReduce>(book, choice, left, right), expected);
    }
    // A recorder on the window publishes nothing at the withdrawal cycle.
    const auto recorded = eval_node<RecordSelectedWindow>(choice, left, right);
    REQUIRE(recorded.size() == 4);
    CHECK(recorded[0].has_value());
    CHECK_FALSE(recorded[1].has_value());
    CHECK_FALSE(recorded[2].has_value());
    CHECK(recorded[3].has_value());
    const auto lists = values<Value>(dynamic_list_delta<N>({{0, 10}, {1, 20}}, {}, 2));
    CHECK_OUTPUT(eval_node<ObserveDirectSelected<TSL<N>>>(choice, lists, lists), expected);
    for (const auto &book : {values<Value>(dict_delta<Int, N>({})), values<Value>(dict_delta<Int, N>({{0, 1}}))}) {
        CHECK_OUTPUT(eval_node<ObserveReducedSelected<TSL<N>>>(book, choice, lists, lists), expected);
    }
}

template <typename T> struct UnionCollection {
    static Port<T> compose(Wiring &w, Port<T> lhs, Port<T> rhs) {
        return wire<stdlib::union_>(w, lhs, rhs).template as<T>();
    }
};

using UnionBooks = UnionCollection<Book>;

template <typename Collection, typename Result, bool direct, bool has_zero = true> struct ReduceSelectedUnion {
    static Port<Result> compose(Wiring &w, Port<N> choice, Port<Collection> left, Port<Collection> right,
                                Port<Result> zero) {
        const auto selected = wire<SelectOrInvalidate<Collection>>(w, choice, left, right).template as<REF<Collection>>();
        if constexpr (direct) {
            return {w, compiled::reduce_(w, selected.erased(), compile_subgraph<UnionCollection<Result>>(w),
                                         has_zero ? std::optional<WiringPortRef>{zero.erased()} : std::nullopt,
                                         compiled::ReduceOrder::Associative)};
        } else if constexpr (has_zero) {
            return wire<stdlib::reduce_>(w, fn<UnionCollection<Result>>(), selected, zero).template as<Result>();
        } else {
            return wire<stdlib::reduce_>(w, fn<UnionCollection<Result>>(), selected).template as<Result>();
        }
    }
};

template <typename Collection, bool direct, bool has_zero = true>
using ReduceSelectedBookUnion = ReduceSelectedUnion<Collection, Book, direct, has_zero>;

struct ObserveBookValidity {
    static void eval(In<"step", N> step,
                     In<"book", Book, InputActivity::Passive, InputValidity::Unchecked> book,
                     Out<TS<Str>> out) {
        static_cast<void>(step);
        out.set(std::string{book.valid() ? "valid" : "invalid"} + ":" +
                (book.modified() ? "mod" : "unmod") + ":" +
                std::to_string(book.valid() ? book.size() : std::size_t{0}));
    }
};

struct ObserveSetValidity {
    static void eval(In<"step", N> step,
                     In<"items", TSS<Int>, InputActivity::Passive, InputValidity::Unchecked> items,
                     Out<TS<Str>> out) {
        static_cast<void>(step);
        out.set(std::string{items.valid() ? "valid" : "invalid"} + ":" +
                (items.modified() ? "mod" : "unmod") + ":" +
                std::to_string(items.valid() ? items.size() : std::size_t{0}));
    }
};

struct ObserveNestedBookChildren {
    static void eval(In<"step", N> step,
                     In<"books", TSD<Int, Book>, InputActivity::Passive, InputValidity::Unchecked> books,
                     Out<TS<Str>> out) {
        static_cast<void>(step);
        if (!books.valid()) {
            out.set(std::string{"invalid:"} + (books.modified() ? "mod" : "unmod"));
            return;
        }
        std::string summary = std::string{"valid:"} + (books.modified() ? "mod:" : "unmod:") +
                              std::to_string(books.size());
        for (const Int key : {Int{7}, Int{8}}) {
            if (books.contains(key)) {
                const auto child = books.at(key);
                summary += "|" + std::to_string(key) + "=" +
                           (child.valid() ? ("valid:" + std::to_string(child.size())) : "invalid");
            }
        }
        out.set(std::move(summary));
    }
};

template <bool direct, bool has_zero = true> struct ObserveSelectedBookUnionValidity {
    static Port<TS<Str>> compose(Wiring &w, Port<N> step, Port<N> choice, Port<TSD<Int, Book>> left,
                                 Port<TSD<Int, Book>> right, Port<Book> zero) {
        auto reduced = ReduceSelectedBookUnion<TSD<Int, Book>, direct, has_zero>::compose(w, choice, left, right, zero);
        return wire<ObserveBookValidity>(w, step, reduced).template as<TS<Str>>();
    }
};

template <bool direct> struct ObserveSelectedSetUnionOmittedZero {
    static Port<TS<Str>> compose(Wiring &w, Port<N> step, Port<N> choice, Port<TSD<Int, TSS<Int>>> left,
                                 Port<TSD<Int, TSS<Int>>> right, Port<TSS<Int>> zero) {
        auto reduced = ReduceSelectedUnion<TSD<Int, TSS<Int>>, TSS<Int>, direct, false>::compose(
            w, choice, left, right, zero);
        return wire<ObserveSetValidity>(w, step, reduced).template as<TS<Str>>();
    }
};

template <bool direct> struct ObserveSelectedNestedBookUnion {
    static Port<TS<Str>> compose(Wiring &w, Port<N> step, Port<N> choice, Port<TSD<Int, TSD<Int, Book>>> left,
                                 Port<TSD<Int, TSD<Int, Book>>> right, Port<TSD<Int, Book>> zero) {
        auto reduced = ReduceSelectedUnion<TSD<Int, TSD<Int, Book>>, TSD<Int, Book>, direct, true>::compose(
            w, choice, left, right, zero);
        return wire<ObserveNestedBookChildren>(w, step, reduced).template as<TS<Str>>();
    }
};

TEST_CASE("compiled associative reduce with dictionary union samples the first live tick after REF withdrawal",
          "[associative-reduce-1929]") {
    stdlib::register_standard_operators();
    using Outer = TSD<Int, Book>;
    const auto empty_book = dict_delta<Int, N>({});
    const auto zero = values<Value>(empty_book);

    // Cycle 0: withdrawn (empty REF), while ``left`` publishes ``{0: {1: 1}, 1: {3: 3}}``.
    // Cycle 1: select ``left`` -> samples both live inner dictionaries -> ``{1: 1, 3: 3}``.
    // Cycle 2: inner dictionary 0 updates key 1 -> 11 and adds key 2 -> 2.
    // Cycle 3: withdraw again (empty REF) -> returns to empty zero (removes 1, 2, 3).
    // Cycle 4: while withdrawn, inner dictionary 1 updates -> must not leak.
    // Cycle 5: re-select ``left`` -> samples live ``{1: 11, 2: 2, 3: 33, 4: 4}``.
    // Cycle 6: inner dictionary 1 removes key 3.
    const auto left = values<Value>(
        dict_delta<Int, Book>({{0, dict_delta<Int, N>({{1, 1}})}, {1, dict_delta<Int, N>({{3, 3}})}}),
        none,
        dict_delta<Int, Book>({{0, dict_delta<Int, N>({{1, 11}, {2, 2}})}}),
        none,
        dict_delta<Int, Book>({{1, dict_delta<Int, N>({{3, 33}, {4, 4}})}}),
        none,
        dict_delta<Int, Book>({{1, dict_delta<Int, N>({}, {3})}}));
    const auto right = values<Value>(
        dict_delta<Int, Book>({{0, dict_delta<Int, N>({{10, 10}})}, {1, dict_delta<Int, N>({{20, 20}})}}),
        none, none, none, none, none,
        dict_delta<Int, Book>({{0, dict_delta<Int, N>({{10, 100}})}}));
    const auto choice = values<Int>(2, 0, none, 2, none, 0, none);
    const auto expected = values<Value>(
        empty_book,
        dict_delta<Int, N>({{1, 1}, {3, 3}}),
        dict_delta<Int, N>({{1, 11}, {2, 2}}),
        dict_delta<Int, N>({}, {1, 2, 3}),
        none,
        dict_delta<Int, N>({{1, 11}, {2, 2}, {3, 33}, {4, 4}}),
        dict_delta<Int, N>({}, {3}));

    CHECK_OUTPUT((eval_node<ReduceSelectedBookUnion<Outer, true>>(choice, left, right, zero)), expected);
    CHECK_OUTPUT((eval_node<ReduceSelectedBookUnion<Outer, false>>(choice, left, right, zero)), expected);

    // Selector invalidation (choice == 3) withdraws the same way as an empty REF.
    CHECK_OUTPUT((eval_node<ReduceSelectedBookUnion<Outer, false>>(
                     values<Int>(3, 0, none, 3, none, 0, none), left, right, zero)),
                 expected);

    // Live -> withdraw -> select a different previously published dictionary -> live tick.
    CHECK_OUTPUT((eval_node<ReduceSelectedBookUnion<Outer, false>>(
                     values<Int>(0, 2, 1, none, none, none, none), left, right, zero)),
                 values<Value>(
                     dict_delta<Int, N>({{1, 1}, {3, 3}}),
                     dict_delta<Int, N>({}, {1, 3}),
                     dict_delta<Int, N>({{10, 10}, {20, 20}}),
                     none, none, none,
                     dict_delta<Int, N>({{10, 100}})));

    // Singleton dictionary after withdrawal with both empty and non-empty explicit zero.
    const auto right_short = values<Value>(
        dict_delta<Int, Book>({{0, dict_delta<Int, N>({{10, 10}})}, {1, dict_delta<Int, N>({{20, 20}})}}));
    const auto singleton = values<Value>(
        dict_delta<Int, Book>({{0, dict_delta<Int, N>({{1, 1}})}}),
        none,
        dict_delta<Int, Book>({{0, dict_delta<Int, N>({{1, 2}, {5, 5}})}}));
    CHECK_OUTPUT((eval_node<ReduceSelectedBookUnion<Outer, false>>(
                     values<Int>(2, 0, none), singleton, right_short, zero)),
                 values<Value>(
                     empty_book,
                     dict_delta<Int, N>({{1, 1}}),
                     dict_delta<Int, N>({{1, 2}, {5, 5}})));
    CHECK_OUTPUT((eval_node<ReduceSelectedBookUnion<Outer, false>>(
                     values<Int>(2, 0, none), singleton, right_short,
                     values<Value>(dict_delta<Int, N>({{9, 9}})))),
                 values<Value>(
                     dict_delta<Int, N>({{9, 9}}),
                     dict_delta<Int, N>({{1, 1}}),
                     dict_delta<Int, N>({{1, 2}, {5, 5}})));

    // Capacity growth (2 -> 3 keys), shrink (3 -> 2), re-grow (2 -> 3), withdraw, and re-select.
    const auto growing = values<Value>(
        dict_delta<Int, Book>({{0, dict_delta<Int, N>({{1, 1}})}, {1, dict_delta<Int, N>({{2, 2}})}}),
        dict_delta<Int, Book>({{2, dict_delta<Int, N>({{3, 3}})}}),
        dict_delta<Int, Book>({}, {2}),
        dict_delta<Int, Book>({{2, dict_delta<Int, N>({{4, 4}})}}),
        none,
        none,
        dict_delta<Int, Book>({{1, dict_delta<Int, N>({{2, 22}})}}));
    CHECK_OUTPUT((eval_node<ReduceSelectedBookUnion<Outer, false>>(
                     values<Int>(0, none, none, none, 2, 0, none), growing, right, zero)),
                 values<Value>(
                     dict_delta<Int, N>({{1, 1}, {2, 2}}),
                     dict_delta<Int, N>({{1, 1}, {2, 2}, {3, 3}}),
                     dict_delta<Int, N>({}, {3}),
                     dict_delta<Int, N>({{4, 4}}),
                     dict_delta<Int, N>({}, {1, 2, 4}),
                     dict_delta<Int, N>({{1, 1}, {2, 2}, {4, 4}}),
                     dict_delta<Int, N>({{2, 22}})));

    // Omitted zero: withdrawn stays invalid, first live selection publishes union, withdraw clears.
    CHECK_OUTPUT((eval_node<ReduceSelectedBookUnion<Outer, false, false>>(
                     values<Int>(2, 0, none, 2, none, 0, none), left, right, zero)),
                 values<Value>(
                     none,
                     dict_delta<Int, N>({{1, 1}, {3, 3}}),
                     dict_delta<Int, N>({{1, 11}, {2, 2}}),
                     dict_delta<Int, N>({}, {1, 2, 3}),
                     none,
                     dict_delta<Int, N>({{1, 11}, {2, 2}, {3, 33}, {4, 4}}),
                     dict_delta<Int, N>({}, {3})));

    // Dynamic TSL of dictionaries through a REF selector after withdrawal.
    const auto list_left = values<Value>(
        dynamic_list_delta<Book>({{0, dict_delta<Int, N>({{1, 1}})}, {1, dict_delta<Int, N>({{3, 3}})}}, {}, 2),
        none,
        dynamic_list_delta<Book>({{0, dict_delta<Int, N>({{1, 11}, {2, 2}})}}, {}, 2));
    const auto list_right = values<Value>(
        dynamic_list_delta<Book>({{0, dict_delta<Int, N>({{10, 10}})}}, {}, 1));
    CHECK_OUTPUT((eval_node<ReduceSelectedBookUnion<TSL<Book>, false>>(
                     values<Int>(2, 0, none), list_left, list_right, zero)),
                 values<Value>(
                     empty_book,
                     dict_delta<Int, N>({{1, 1}, {3, 3}}),
                     dict_delta<Int, N>({{1, 11}, {2, 2}})));

    // Empty-zero to empty-union transition must preserve validity of the keyed publication snapshot.
    const auto empty_inner_outer = values<Value>(
        dict_delta<Int, Book>({{0, empty_book}, {1, empty_book}}),
        none,
        dict_delta<Int, Book>({{0, dict_delta<Int, N>({{7, 7}})}}));
    CHECK_OUTPUT((eval_node<ObserveSelectedBookUnionValidity<false, true>>(
                     values<Int>(0, 1, 2), values<Int>(2, 0, none), empty_inner_outer, right_short, zero)),
                 values<Str>("valid:mod:0", "valid:unmod:0", "valid:mod:1"));

    // P1: Omitted zero over a valid empty dictionary result must become invalid
    // while withdrawn (both cycles) and publish the first live sample on re-selection.
    const auto empty_pair = values<Value>(dict_delta<Int, Book>({{0, empty_book}, {1, empty_book}}));
    const auto p1_choice = values<Int>(0, 2, none, 0);
    const auto p1_steps = values<Int>(0, 1, 2, 3);
    const auto p1_expected_obs = values<Str>("valid:mod:0", "invalid:mod:0", "invalid:unmod:0", "valid:mod:0");
    const auto p1_expected_ticks = values<Value>(empty_book, none, none, empty_book);
    CHECK_OUTPUT((eval_node<ObserveSelectedBookUnionValidity<true, false>>(
                     p1_steps, p1_choice, empty_pair, right_short, zero)),
                 p1_expected_obs);
    CHECK_OUTPUT((eval_node<ObserveSelectedBookUnionValidity<false, false>>(
                     p1_steps, p1_choice, empty_pair, right_short, zero)),
                 p1_expected_obs);
    CHECK_OUTPUT((eval_node<ReduceSelectedBookUnion<Outer, true, false>>(p1_choice, empty_pair, right_short, zero)),
                 p1_expected_ticks);
    CHECK_OUTPUT((eval_node<ReduceSelectedBookUnion<Outer, false, false>>(p1_choice, empty_pair, right_short, zero)),
                 p1_expected_ticks);

    // P1 through an already-active publication snapshot (2 -> 1 activates snapshot, then withdraw -> hold -> re-select).
    const auto shrink_then_withdraw = values<Value>(
        dict_delta<Int, Book>({{0, empty_book}, {1, empty_book}}),
        dict_delta<Int, Book>({}, {1}),
        none, none,
        dict_delta<Int, Book>({{1, empty_book}}));
    CHECK_OUTPUT((eval_node<ObserveSelectedBookUnionValidity<false, false>>(
                     values<Int>(0, 1, 2, 3, 4), values<Int>(0, none, 2, none, 0),
                     shrink_then_withdraw, right_short, zero)),
                 values<Str>("valid:mod:0", "valid:unmod:0", "invalid:mod:0", "invalid:unmod:0", "valid:mod:0"));

    // P1 with omitted zero and non-empty result: preserves withdrawal delta and exposes invalidity while withdrawn.
    const auto non_empty_pair = values<Value>(
        dict_delta<Int, Book>({{0, dict_delta<Int, N>({{1, 1}})}, {1, dict_delta<Int, N>({{3, 3}})}}));
    CHECK_OUTPUT((eval_node<ObserveSelectedBookUnionValidity<true, false>>(
                     p1_steps, p1_choice, non_empty_pair, right_short, zero)),
                 values<Str>("valid:mod:2", "invalid:mod:0", "invalid:unmod:0", "valid:mod:2"));
    CHECK_OUTPUT((eval_node<ObserveSelectedBookUnionValidity<false, false>>(
                     p1_steps, p1_choice, non_empty_pair, right_short, zero)),
                 values<Str>("valid:mod:2", "invalid:mod:0", "invalid:unmod:0", "valid:mod:2"));
    CHECK_OUTPUT((eval_node<ReduceSelectedBookUnion<Outer, false, false>>(
                     p1_choice, non_empty_pair, right_short, zero)),
                 values<Value>(
                     dict_delta<Int, N>({{1, 1}, {3, 3}}),
                     dict_delta<Int, N>({}, {1, 3}),
                     none,
                     dict_delta<Int, N>({{1, 1}, {3, 3}})));

    // P1 for set outputs (TSS) with omitted zero: both empty and non-empty sets.
    const auto empty_set = set_delta<Int>({}, {});
    const auto empty_set_pair = values<Value>(dict_delta<Int, TSS<Int>>({{0, empty_set}, {1, empty_set}}));
    const auto set_zero = values<Value>(empty_set);
    CHECK_OUTPUT((eval_node<ObserveSelectedSetUnionOmittedZero<true>>(
                     p1_steps, p1_choice, empty_set_pair, empty_set_pair, set_zero)),
                 p1_expected_obs);
    CHECK_OUTPUT((eval_node<ObserveSelectedSetUnionOmittedZero<false>>(
                     p1_steps, p1_choice, empty_set_pair, empty_set_pair, set_zero)),
                 p1_expected_obs);
    CHECK_OUTPUT((eval_node<ReduceSelectedUnion<TSD<Int, TSS<Int>>, TSS<Int>, false, false>>(
                     p1_choice, empty_set_pair, empty_set_pair, set_zero)),
                 values<Value>(empty_set, none, none, empty_set));
    const auto live_set_pair = values<Value>(
        dict_delta<Int, TSS<Int>>({{0, set_delta<Int>({1}, {})}, {1, set_delta<Int>({3}, {})}}));
    CHECK_OUTPUT((eval_node<ReduceSelectedUnion<TSD<Int, TSS<Int>>, TSS<Int>, false, false>>(
                     p1_choice, live_set_pair, empty_set_pair, set_zero)),
                 values<Value>(set_delta<Int>({1, 3}, {}), set_delta<Int>({}, {1, 3}), none,
                               set_delta<Int>({1, 3}, {})));

    // P2: Explicit zero {} with nested empty dictionaries {0: {7: {}}, 1: {8: {}}}.
    // Re-selection must preserve both children at keys 7 and 8 as valid empty dictionaries.
    using NestedBook = TSD<Int, Book>;
    const auto empty_nested = dict_delta<Int, Book>({});
    const auto nested_zero = values<Value>(empty_nested);
    const auto nested_left = values<Value>(
        dict_delta<Int, NestedBook>({
            {0, dict_delta<Int, Book>({{7, empty_book}})},
            {1, dict_delta<Int, Book>({{8, empty_book}})},
        }),
        none, none,
        dict_delta<Int, NestedBook>({
            {0, dict_delta<Int, Book>({{7, dict_delta<Int, N>({{1, 10}})}})},
        }));
    const auto nested_right = values<Value>(empty_nested);
    const auto p2_choice = values<Int>(0, 2, 0, none);
    const auto p2_expected_obs = values<Str>(
        "valid:mod:2|7=valid:0|8=valid:0",
        "valid:mod:0",
        "valid:mod:2|7=valid:0|8=valid:0",
        "valid:mod:2|7=valid:1|8=valid:0");
    CHECK_OUTPUT((eval_node<ObserveSelectedNestedBookUnion<true>>(
                     p1_steps, p2_choice, nested_left, nested_right, nested_zero)),
                 p2_expected_obs);
    CHECK_OUTPUT((eval_node<ObserveSelectedNestedBookUnion<false>>(
                     p1_steps, p2_choice, nested_left, nested_right, nested_zero)),
                 p2_expected_obs);
    CHECK_OUTPUT((eval_node<ReduceSelectedUnion<TSD<Int, NestedBook>, NestedBook, false, true>>(
                     p2_choice, nested_left, nested_right, nested_zero)),
                 values<Value>(
                     dict_delta<Int, Book>({{7, empty_book}, {8, empty_book}}),
                     dict_delta<Int, Book>({}, {7, 8}),
                     dict_delta<Int, Book>({{7, empty_book}, {8, empty_book}}),
                     dict_delta<Int, Book>({{7, dict_delta<Int, N>({{1, 10}})}})));
}

TEST_CASE("compiled ordered reduce follows a zero designation that moves between unpublished outputs",
          "[ordered-reduce-review-r5]") {
    stdlib::register_standard_operators();
    const auto empty = values<Value>(dict_delta<Int, N>({}));
    const auto live = values<Value>(dict_delta<Int, N>({{0, 1}}));
    for (const auto &book : {empty, live}) {
        // Neither target has published when it is designated, withdrawn or left.
        // Their later publications are not the zero's (R4-F2, TS-17, REF-WITHDRAWAL).
        CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<N, PassAccumulator<N>>>(
                         book, values<Int>(0, 1, none, 2, none, none), values<Int>(none, none, 7, none, none, none),
                         values<Int>(none, none, none, 8, 9, none))),
                     values<Int>(none, none, none, none, none, none));
        // The first target has published; the designation then moves away from it.
        CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<N, PassAccumulator<N>>>(
                         book, values<Int>(0, 1, 2, 0), values<Int>(5, none, 6, none),
                         values<Int>(none, none, 8, none))),
                     values<Int>(5, none, none, 6));
    }
}

TEST_CASE("compiled associative reduce follows a zero designation that moves between unpublished outputs",
          "[associative-reduce-1974]") {
    stdlib::register_standard_operators();
    const auto empty = values<Value>(dict_delta<Int, N>({}));
    const auto live = values<Value>(dict_delta<Int, N>({{0, 1}}));
    constexpr auto associative = compiled::ReduceOrder::Associative;
    // Neither target has published when it is designated, withdrawn or left.
    // Their later publications are not the zero's (R4-F2, TS-17, REF-WITHDRAWAL).
    const auto choice = values<Int>(0, 1, none, 2, none, none);
    const auto left = values<Int>(none, none, 7, none, none, none);
    const auto right = values<Int>(none, none, none, 8, 9, none);
    const auto published_choice = values<Int>(0, 1, 2, 0);
    const auto published_left = values<Int>(5, none, 6, none);
    const auto published_right = values<Int>(none, none, 8, none);

    // An empty reduction publishes the zero itself, so a designation that
    // leaves an unpublished target must not show that target's later value.
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<N, PassLeft<N>, TSD<Int, N>, associative>>(
                     empty, choice, left, right)),
                 values<Int>(none, none, none, none, none, none));
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<N, PassLeft<N>, TSD<Int, N>, associative>>(
                     empty, published_choice, published_left, published_right)),
                 values<Int>(5, none, none, 6));
    // PassMember keeps the zero operand of the singleton combination, so it
    // reads the same designation on a live collection.
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<N, PassMember, TSD<Int, N>, associative>>(
                     empty, choice, left, right)),
                 values<Int>(none, none, none, none, none, none));
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<N, PassMember, TSD<Int, N>, associative>>(
                     empty, published_choice, published_left, published_right)),
                 values<Int>(5, none, none, 6));

    // A live collection adds one singleton combination, func(value, zero):
    // PassLeft keeps the live element even while the zero is invalid, and
    // PassMember keeps the zero, which must follow the designation.
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<N, PassLeft<N>, TSD<Int, N>, associative>>(
                     live, choice, left, right)),
                 values<Int>(1, none, none, none, none, none));
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<N, PassLeft<N>, TSD<Int, N>, associative>>(
                     live, published_choice, published_left, published_right)),
                 values<Int>(1, none, none, none));
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<N, PassMember, TSD<Int, N>, associative>>(
                     live, choice, left, right)),
                 values<Int>(none, none, none, none, none, none));
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<N, PassMember, TSD<Int, N>, associative>>(
                     live, published_choice, published_left, published_right)),
                 values<Int>(5, none, none, 6));
}

/** A lifted associative reduce over an empty book whose zero is a REF
    selected between two outputs: the lifted snapshot must reconcile on the
    producer identity it resolves through the chain, not on the stable
    from-REF endpoint or its tick (T3, R4-F2, hgraph#1985 review). */
struct LiftedReduceFromSelectedZero {
    static Port<N> compose(Wiring &w, Port<Book> collection, Port<N> choice, Port<N> left, Port<N> right) {
        const auto zero = wire<SelectTarget<N>>(w, choice, left, right).template as<REF<N>>();
        auto &registry = TypeRegistry::instance();
        const auto *collection_schema = schema_descriptor<Book>::ts_meta();
        const auto *element_schema = schema_descriptor<N>::ts_meta();
        auto combiner = fn<stdlib::add_>();
        const std::array<const TSValueTypeMetaData *, 2> schemas{element_schema, element_schema};
        CompiledSubGraph child = combiner.compile(w, schemas);

        ReduceNodeSpec spec;
        spec.child.graph_builder = std::move(child.graph_builder);
        spec.child.input_bindings = std::move(child.input_bindings);
        spec.child.output_binding = child.output_binding;
        spec.lifted_kernel = lift<stdlib::scalar_add<Int>>().lifted;
        spec.has_zero = true;
        spec.combine_singleton_with_zero = false;

        std::vector<std::pair<std::string, const TSValueTypeMetaData *>> fields{
            {"ts", collection_schema}, {"zero", element_schema}};
        NodeTypeMetaData meta;
        meta.display_name = "reduce_lifted_selected_zero";
        meta.input_schema = registry.un_named_tsb(fields);
        meta.output_schema = element_schema;
        const std::array inputs{collection.erased(), zero.erased()};
        NodeBuilder builder = reduce_node(std::move(meta), std::move(spec));
        builder.input_endpoint(graph_wiring_detail::input_endpoint_for_sources(meta.input_schema, inputs));
        return {w, w.add_unique_node(typeid(LiftedReduceFromSelectedZero), std::move(builder), inputs, {})};
    }
};

TEST_CASE("compiled associative lifted reduce follows a zero designation that moves between unpublished outputs",
          "[associative-reduce-1974-lifted]") {
    stdlib::register_standard_operators();
    const auto empty = values<Value>(dict_delta<Int, N>({}));
    // LiftedReduceFromSelectedZero carries a binary lifted kernel
    // (lift<stdlib::scalar_add<Int>>): the root publishes through the
    // snapshot (RFC 0047), whose reconciliation must compare the producer
    // identity — the stable from-REF zero endpoint would hide the move.
    // Neither target has published when it is designated, withdrawn or left;
    // their later publications are not the zero's (R4-F2, TS-17,
    // REF-WITHDRAWAL).
    const auto choice = values<Int>(0, 1, none, 2, none, none);
    const auto left = values<Int>(none, none, 7, none, none, none);
    const auto right = values<Int>(none, none, none, 8, 9, none);
    CHECK_OUTPUT((eval_node<LiftedReduceFromSelectedZero>(empty, choice, left, right)),
                 values<Int>(none, none, none, none, none, none));
    const auto published_choice = values<Int>(0, 1, 2, 0);
    const auto published_left = values<Int>(5, none, 6, none);
    const auto published_right = values<Int>(none, none, 8, none);
    CHECK_OUTPUT((eval_node<LiftedReduceFromSelectedZero>(empty, published_choice, published_left, published_right)),
                 values<Int>(5, none, none, 6));
    // A re-point to an already-valid source publishes its current value on
    // the sampled re-point contract even though it does not tick.
    const auto valid_choice = values<Int>(0, 1, 0);
    const auto valid_left = values<Int>(5, none, none);
    const auto valid_right = values<Int>(none, 8, none);
    CHECK_OUTPUT((eval_node<LiftedReduceFromSelectedZero>(empty, valid_choice, valid_left, valid_right)),
                 values<Int>(5, 8, 5));
}

struct StrictBookLeftNode {
    static void eval(In<"lhs", Book> lhs, In<"rhs", Book>, Out<Book> out) {
        auto mut = out.begin_mutation(out.evaluation_time());
        static_cast<void>(mut.copy_value_from(lhs.base().value()));
    }
};

struct StrictBookLeft {
    static Port<Book> compose(Wiring &w, Port<Book> lhs, Port<Book> rhs) {
        return wire<StrictBookLeftNode>(w, lhs, rhs);
    }
};

struct SetUnion {
    static Port<TSS<Int>> compose(Wiring &w, Port<TSS<Int>> lhs, Port<TSS<Int>> rhs) {
        return wire<stdlib::bit_or>(w, lhs, rhs).as<TSS<Int>>();
    }
};

template <typename Zero> struct DirectSelectedZero {
    static Port<Zero> compose(Wiring &w, Port<N> choice, Port<Zero> left, Port<Zero> right) {
        return wire<SelectTarget<Zero>>(w, choice, left, right).template as<Zero>();
    }
};

template <typename Zero, typename Combiner, typename Collection> struct ReduceFromChainedSelectedZero {
    static Port<Zero> compose(Wiring &w, Port<Collection> collection, Port<N> inner_choice, Port<N> outer_choice,
                              Port<Zero> left, Port<Zero> right, Port<Zero> other) {
        // ``inner`` is materialized as a forwarding endpoint through
        // ``pass_through_node`` so ``outer`` holds a reference to that
        // endpoint; the designation then crosses two live forwarding hops
        // even while ``outer_choice`` stays quiet.
        const auto inner = wire<stdlib::pass_through_node>(
                               w, wire<SelectTarget<Zero>>(w, inner_choice, left, right).template as<Zero>())
                               .template as<Zero>();
        const auto zero = wire<SelectTarget<Zero>>(w, outer_choice, inner, other).template as<REF<Zero>>();
        return {w, compiled::reduce_(w, collection.erased(), compile_subgraph<Combiner>(w), zero.erased(),
                                     compiled::ReduceOrder::Associative)};
    }
};

template <typename Zero, typename Combiner, typename Collection> struct ReduceFromNestedKeyedReduceZero {
    static Port<Zero> compose(Wiring &w, Port<Collection> outer_collection, Port<Collection> inner_collection,
                              Port<N> choice, Port<Zero> left, Port<Zero> right) {
        const auto inner_zero = wire<SelectTarget<Zero>>(w, choice, left, right).template as<REF<Zero>>();
        const Port<Zero> inner{w, compiled::reduce_(w, inner_collection.erased(), compile_subgraph<Combiner>(w),
                                                    inner_zero.erased(), compiled::ReduceOrder::Associative)};
        return {w, compiled::reduce_(w, outer_collection.erased(), compile_subgraph<Combiner>(w), inner.erased(),
                                     compiled::ReduceOrder::Associative)};
    }
};

struct SignalWakeProbe {
    static void eval(In<"sig", SIGNAL, InputActivity::Active, InputValidity::Unchecked>, Out<TS<Str>> out) {
        out.set("woke");
    }
};

template <typename Zero, typename Combiner, typename Collection> struct ObserveSelectedZeroWake {
    static Port<TS<Str>> compose(Wiring &w, Port<Collection> collection, Port<N> choice, Port<Zero> left,
                                 Port<Zero> right) {
        const auto reduced =
            ReduceFromSelectedZero<Zero, Combiner, Collection, compiled::ReduceOrder::Associative>::compose(
                w, collection, choice, left, right);
        return wire<SignalWakeProbe>(w, reduced);
    }
};

struct UpdateThenEraseBookProducer {
    static void eval(In<"step", N> step, Out<Book> out) {
        if (step.value() == 0) {
            upsert(out, Int{1}, Int{10});
            upsert(out, Int{2}, Int{20});
        } else if (step.value() == 1) {
            // Mutate child 2 to 99 and erase key 2 in the same evaluation.
            // TSDSlotStorage::remove_key retains child storage with value 99
            // and last_modified_time == evaluation_time.
            update(out, Int{2}, Int{99});
            hgraph::remove(out, Int{2});
        } else if (step.value() == 2) {
            // Invalidate child 2 in place (clears child validity and records
            // last_empty_delta_time == evaluation_time while keeping the slot live).
            invalidate(out, Int{2});
        }
    }
};

template <typename Combiner> struct ReduceFromNativeLeftSelectedZero {
    static Port<Book> compose(Wiring &w, Port<Shelf> collection, Port<N> choice, Port<N> left_step, Port<Book> right) {
        const auto left = wire<UpdateThenEraseBookProducer>(w, left_step);
        return ReduceFromSelectedZero<Book, Combiner, Shelf, compiled::ReduceOrder::Associative>::compose(
            w, collection, choice, left, right);
    }
};

TEST_CASE("compiled associative keyed reduce follows a zero designation that moves between unpublished outputs",
          "[associative-reduce-1986]") {
    stdlib::register_standard_operators();
    constexpr auto associative = compiled::ReduceOrder::Associative;
    constexpr auto ordered = compiled::ReduceOrder::Ordered;
    using Set = TSS<Int>;
    using SetShelf = TSD<Int, Set>;

    // Sequence A: quiet designation move between unpublished targets, then withdraw.
    const auto choice_a = values<Int>(0, 1, none, 2, none, none);
    // Sequence B: first target publishes, then designation moves to unpublished, withdraws, returns.
    const auto choice_b = values<Int>(0, 1, 2, 0);
    // Sequence C: quiet move to an unpublished target and stay (no withdrawal cycle).
    const auto choice_stay = values<Int>(0, 1, none, none, none);
    const auto choice_stay_pub = values<Int>(0, 1, none, none);

    // --- Keyed TSD (Book = TSD<Int, TS<Int>>) ---
    const auto empty_shelf = values<Value>(dict_delta<Int, Book>({}));
    const auto live_shelf = values<Value>(dict_delta<Int, Book>({{0, dict_delta<Int, N>({{1, 1}})}}));
    const auto left_book_a = values<Value>(none, none, dict_delta<Int, N>({{7, 7}}), none, none, none);
    const auto right_book_a =
        values<Value>(none, none, none, dict_delta<Int, N>({{8, 8}}), dict_delta<Int, N>({{9, 9}}), none);
    const auto left_book_b =
        values<Value>(dict_delta<Int, N>({{5, 5}}), none, dict_delta<Int, N>({{6, 6}}), none);
    const auto right_book_b = values<Value>(none, none, dict_delta<Int, N>({{8, 8}}), none);
    const auto left_book_stay =
        values<Value>(none, none, dict_delta<Int, N>({{7, 7}}), dict_delta<Int, N>({{8, 8}}), none);
    const auto right_book_stay = values<Value>(none, none, none, none, none);
    const auto left_book_stay_pub = values<Value>(none, none, dict_delta<Int, N>({{7, 7}}), none);
    const auto right_book_stay_pub = values<Value>(none, none, none, dict_delta<Int, N>({{9, 9}}));

    const auto no_book_6 = values<Value>(none, none, none, none, none, none);
    const auto no_book_5 = values<Value>(none, none, none, none, none);
    const auto expected_book_b = values<Value>(dict_delta<Int, N>({{5, 5}}), dict_delta<Int, N>({}, {5}), none,
                                               dict_delta<Int, N>({{5, 5}, {6, 6}}));
    const auto expected_book_stay_pub = values<Value>(none, none, none, dict_delta<Int, N>({{9, 9}}));
    const auto live_book_6 = values<Value>(dict_delta<Int, N>({{1, 1}}), none, none, none, none, none);
    const auto live_book_4 = values<Value>(dict_delta<Int, N>({{1, 1}}), none, none, none);
    const auto live_book_5 = values<Value>(dict_delta<Int, N>({{1, 1}}), none, none, none, none);

    // Direct REF and ordered reduce controls for TSD confirm the keyed withdrawal / re-select contract.
    CHECK_OUTPUT((eval_node<DirectSelectedZero<Book>>(choice_a, left_book_a, right_book_a)), no_book_6);
    CHECK_OUTPUT((eval_node<DirectSelectedZero<Book>>(choice_b, left_book_b, right_book_b)), expected_book_b);
    CHECK_OUTPUT((eval_node<DirectSelectedZero<Book>>(choice_stay, left_book_stay, right_book_stay)), no_book_5);
    CHECK_OUTPUT((eval_node<DirectSelectedZero<Book>>(choice_stay_pub, left_book_stay_pub, right_book_stay_pub)),
                 expected_book_stay_pub);
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Book, PassLeft<Book>, Shelf, ordered>>(
                     empty_shelf, choice_b, left_book_b, right_book_b)),
                 expected_book_b);

    // Empty book: both PassLeft and PassRight publish the zero root.
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Book, PassLeft<Book>, Shelf, associative>>(
                     empty_shelf, choice_a, left_book_a, right_book_a)),
                 no_book_6);
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Book, PassLeft<Book>, Shelf, associative>>(
                     empty_shelf, choice_b, left_book_b, right_book_b)),
                 expected_book_b);
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Book, PassLeft<Book>, Shelf, associative>>(
                     empty_shelf, choice_stay, left_book_stay, right_book_stay)),
                 no_book_5);
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Book, PassLeft<Book>, Shelf, associative>>(
                     empty_shelf, choice_stay_pub, left_book_stay_pub, right_book_stay_pub)),
                 expected_book_stay_pub);

    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Book, PassRight<Book>, Shelf, associative>>(
                     empty_shelf, choice_a, left_book_a, right_book_a)),
                 no_book_6);
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Book, PassRight<Book>, Shelf, associative>>(
                     empty_shelf, choice_b, left_book_b, right_book_b)),
                 expected_book_b);
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Book, PassRight<Book>, Shelf, associative>>(
                     empty_shelf, choice_stay, left_book_stay, right_book_stay)),
                 no_book_5);
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Book, PassRight<Book>, Shelf, associative>>(
                     empty_shelf, choice_stay_pub, left_book_stay_pub, right_book_stay_pub)),
                 expected_book_stay_pub);

    // Live singleton book: PassLeft keeps the element; PassRight keeps the zero operand.
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Book, PassLeft<Book>, Shelf, associative>>(
                     live_shelf, choice_a, left_book_a, right_book_a)),
                 live_book_6);
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Book, PassLeft<Book>, Shelf, associative>>(
                     live_shelf, choice_b, left_book_b, right_book_b)),
                 live_book_4);
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Book, PassLeft<Book>, Shelf, associative>>(
                     live_shelf, choice_stay, left_book_stay, right_book_stay)),
                 live_book_5);
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Book, PassRight<Book>, Shelf, associative>>(
                     live_shelf, choice_a, left_book_a, right_book_a)),
                 no_book_6);
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Book, PassRight<Book>, Shelf, associative>>(
                     live_shelf, choice_b, left_book_b, right_book_b)),
                 expected_book_b);
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Book, PassRight<Book>, Shelf, associative>>(
                     live_shelf, choice_stay, left_book_stay, right_book_stay)),
                 no_book_5);
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Book, PassRight<Book>, Shelf, associative>>(
                     live_shelf, choice_stay_pub, left_book_stay_pub, right_book_stay_pub)),
                 expected_book_stay_pub);

    // --- Keyed TSS (TSS<Int>) ---
    const auto empty_set_shelf = values<Value>(dict_delta<Int, Set>({}));
    const auto live_set_shelf = values<Value>(dict_delta<Int, Set>({{0, set_delta<Int>({1}, {})}}));
    const auto left_set_a = values<Value>(none, none, set_delta<Int>({7}, {}), none, none, none);
    const auto right_set_a =
        values<Value>(none, none, none, set_delta<Int>({8}, {}), set_delta<Int>({9}, {}), none);
    const auto left_set_b = values<Value>(set_delta<Int>({5}, {}), none, set_delta<Int>({6}, {}), none);
    const auto right_set_b = values<Value>(none, none, set_delta<Int>({8}, {}), none);
    const auto left_set_stay =
        values<Value>(none, none, set_delta<Int>({7}, {}), set_delta<Int>({8}, {}), none);
    const auto right_set_stay = values<Value>(none, none, none, none, none);
    const auto left_set_stay_pub = values<Value>(none, none, set_delta<Int>({7}, {}), none);
    const auto right_set_stay_pub = values<Value>(none, none, none, set_delta<Int>({9}, {}));

    const auto expected_set_b = values<Value>(set_delta<Int>({5}, {}), set_delta<Int>({}, {5}), none,
                                              set_delta<Int>({5, 6}, {}));
    const auto expected_set_stay_pub = values<Value>(none, none, none, set_delta<Int>({9}, {}));
    const auto live_set_6 = values<Value>(set_delta<Int>({1}, {}), none, none, none, none, none);
    const auto live_set_4 = values<Value>(set_delta<Int>({1}, {}), none, none, none);
    const auto live_set_5 = values<Value>(set_delta<Int>({1}, {}), none, none, none, none);

    CHECK_OUTPUT((eval_node<DirectSelectedZero<Set>>(choice_a, left_set_a, right_set_a)), no_book_6);
    CHECK_OUTPUT((eval_node<DirectSelectedZero<Set>>(choice_b, left_set_b, right_set_b)), expected_set_b);
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Set, PassLeft<Set>, SetShelf, ordered>>(
                     empty_set_shelf, choice_b, left_set_b, right_set_b)),
                 expected_set_b);

    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Set, PassLeft<Set>, SetShelf, associative>>(
                     empty_set_shelf, choice_a, left_set_a, right_set_a)),
                 no_book_6);
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Set, PassLeft<Set>, SetShelf, associative>>(
                     empty_set_shelf, choice_b, left_set_b, right_set_b)),
                 expected_set_b);
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Set, PassLeft<Set>, SetShelf, associative>>(
                     empty_set_shelf, choice_stay, left_set_stay, right_set_stay)),
                 no_book_5);
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Set, PassLeft<Set>, SetShelf, associative>>(
                     empty_set_shelf, choice_stay_pub, left_set_stay_pub, right_set_stay_pub)),
                 expected_set_stay_pub);

    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Set, PassRight<Set>, SetShelf, associative>>(
                     empty_set_shelf, choice_a, left_set_a, right_set_a)),
                 no_book_6);
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Set, PassRight<Set>, SetShelf, associative>>(
                     empty_set_shelf, choice_b, left_set_b, right_set_b)),
                 expected_set_b);
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Set, PassRight<Set>, SetShelf, associative>>(
                     empty_set_shelf, choice_stay, left_set_stay, right_set_stay)),
                 no_book_5);
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Set, PassRight<Set>, SetShelf, associative>>(
                     empty_set_shelf, choice_stay_pub, left_set_stay_pub, right_set_stay_pub)),
                 expected_set_stay_pub);

    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Set, PassLeft<Set>, SetShelf, associative>>(
                     live_set_shelf, choice_a, left_set_a, right_set_a)),
                 live_set_6);
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Set, PassLeft<Set>, SetShelf, associative>>(
                     live_set_shelf, choice_b, left_set_b, right_set_b)),
                 live_set_4);
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Set, PassLeft<Set>, SetShelf, associative>>(
                     live_set_shelf, choice_stay, left_set_stay, right_set_stay)),
                 live_set_5);
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Set, PassRight<Set>, SetShelf, associative>>(
                     live_set_shelf, choice_a, left_set_a, right_set_a)),
                 no_book_6);
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Set, PassRight<Set>, SetShelf, associative>>(
                     live_set_shelf, choice_b, left_set_b, right_set_b)),
                 expected_set_b);
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Set, PassRight<Set>, SetShelf, associative>>(
                     live_set_shelf, choice_stay, left_set_stay, right_set_stay)),
                 no_book_5);
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Set, PassRight<Set>, SetShelf, associative>>(
                     live_set_shelf, choice_stay_pub, left_set_stay_pub, right_set_stay_pub)),
                 expected_set_stay_pub);

    // --- Post-snapshot (active publication_snapshot) quiet designation moves ---
    // Cycle 0: live 2-key collection publishes {1:1, 2:2}; Cycle 1: empties to {}, activating
    // the stable publication snapshot with the zero root; Cycle 2: quiet move 0 -> 1;
    // Cycle 3: withdrawn left publishes {7:7} while the empty book also ticks {} to wake reduce;
    // Cycle 4: right publishes {9:9}.
    const auto snapshot_book_coll = values<Value>(
        dict_delta<Int, Book>({{0, dict_delta<Int, N>({{1, 1}})}, {1, dict_delta<Int, N>({{2, 2}})}}),
        dict_delta<Int, Book>({}, {0, 1}),
        none,
        dict_delta<Int, Book>({}),
        none);
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Book, Union, Shelf, associative>>(
                     snapshot_book_coll, values<Int>(0, none, 1, none, none),
                     values<Value>(none, none, none, dict_delta<Int, N>({{7, 7}}), none),
                     values<Value>(none, none, none, none, dict_delta<Int, N>({{9, 9}})))),
                 values<Value>(dict_delta<Int, N>({{1, 1}, {2, 2}}), dict_delta<Int, N>({}, {1, 2}), none, none,
                               dict_delta<Int, N>({{9, 9}})));

    // Post-snapshot: re-point from valid left {5:5} to already-valid right {8:8} must reconcile fully.
    const auto snapshot_repoint_coll = values<Value>(
        dict_delta<Int, Book>({{0, dict_delta<Int, N>({{1, 1}})}, {1, dict_delta<Int, N>({{2, 2}})}}),
        dict_delta<Int, Book>({}, {0, 1}),
        none);
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Book, Union, Shelf, associative>>(
                     snapshot_repoint_coll, values<Int>(0, none, 1),
                     values<Value>(dict_delta<Int, N>({{5, 5}}), none, none),
                     values<Value>(dict_delta<Int, N>({{8, 8}}), none, none))),
                 values<Value>(dict_delta<Int, N>({{1, 1}, {2, 2}}),
                               dict_delta<Int, N>({{5, 5}}, {1, 2}),
                               dict_delta<Int, N>({{8, 8}}, {5})));

    // Post-snapshot TSS: live 2-key set collection -> empty -> quiet move -> left must not leak, right publishes.
    const auto snapshot_set_coll = values<Value>(
        dict_delta<Int, Set>({{0, set_delta<Int>({1}, {})}, {1, set_delta<Int>({2}, {})}}),
        dict_delta<Int, Set>({}, {0, 1}),
        none,
        dict_delta<Int, Set>({}),
        none);
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Set, SetUnion, SetShelf, associative>>(
                     snapshot_set_coll, values<Int>(0, none, 1, none, none),
                     values<Value>(none, none, none, set_delta<Int>({7}, {}), none),
                     values<Value>(none, none, none, none, set_delta<Int>({9}, {})))),
                 values<Value>(set_delta<Int>({1, 2}, {}), set_delta<Int>({}, {1, 2}), none, none,
                               set_delta<Int>({9}, {})));

    // Post-snapshot live singleton book with PassRight (keeps zero operand):
    // 2 keys -> shrink to 1 key activates snapshot with zero root -> quiet move -> left must not leak.
    const auto snapshot_singleton_coll = values<Value>(
        dict_delta<Int, Book>({{0, dict_delta<Int, N>({{1, 1}})}, {1, dict_delta<Int, N>({{2, 2}})}}),
        dict_delta<Int, Book>({}, {1}),
        none,
        none,
        none);
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Book, PassRight<Book>, Shelf, associative>>(
                     snapshot_singleton_coll, values<Int>(0, none, 1, none, none),
                     values<Value>(none, none, none, dict_delta<Int, N>({{7, 7}}), none),
                     values<Value>(none, none, none, none, dict_delta<Int, N>({{9, 9}})))),
                 values<Value>(dict_delta<Int, N>({{2, 2}}), dict_delta<Int, N>({}, {2}), none, none,
                               dict_delta<Int, N>({{9, 9}})));

    // Same-cycle zero move + collection becomes live: delta must compare against the cycle-start prior state.
    const auto empty_to_member = values<Value>(
        dict_delta<Int, Book>({}),
        dict_delta<Int, Book>({{0, dict_delta<Int, N>({{9, 90}})}}));
    const auto left_prior = values<Value>(dict_delta<Int, N>({{1, 10}, {2, 20}}), none);
    const auto right_other = values<Value>(dict_delta<Int, N>({{3, 300}}), none);
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Book, PassLeft<Book>, Shelf, associative>>(
                     empty_to_member, values<Int>(0, 1), left_prior, right_other)),
                 values<Value>(dict_delta<Int, N>({{1, 10}, {2, 20}}),
                               dict_delta<Int, N>({{9, 90}}, {1, 2})));
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Book, PassLeft<Book>, Shelf, associative>>(
                     empty_to_member, values<Int>(0, 2), left_prior, right_other)),
                 values<Value>(dict_delta<Int, N>({{1, 10}, {2, 20}}),
                               dict_delta<Int, N>({{9, 90}}, {1, 2})));
    // Same when the arriving member equals the cycle-start prior state: no spurious delta.
    const auto empty_to_same = values<Value>(
        dict_delta<Int, Book>({}),
        dict_delta<Int, Book>({{0, dict_delta<Int, N>({{1, 10}, {2, 20}})}}));
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Book, PassLeft<Book>, Shelf, associative>>(
                     empty_to_same, values<Int>(0, 1), left_prior, right_other)),
                 values<Value>(dict_delta<Int, N>({{1, 10}, {2, 20}}), none));
    // Same when prior zero was unpublished and choice moves to valid right in the same cycle the member arrives.
    CHECK_OUTPUT((eval_node<ReduceFromSelectedZero<Book, PassLeft<Book>, Shelf, associative>>(
                     empty_to_member, values<Int>(0, 1), values<Value>(none, none), right_other)),
                 values<Value>(none, dict_delta<Int, N>({{9, 90}})));

    // R6 P1 (hgraph#1993): simultaneous erase on left zero, designation move, and PassLeft member arrival.
    // Seeding the publication snapshot must preserve cycle-start membership ({1, 2}) — not left's post-erase
    // state ({1}) — and must not include keys added on left in the same cycle.
    const auto apply_book_delta = [](std::map<Int, Int> state, const std::optional<Value> &delta) {
        if (!delta.has_value()) { return state; }
        const auto bundle = delta->view().as_bundle();
        const auto removed = bundle.at(0).as_set();
        for (const auto key : removed) { state.erase(key.checked_as<Int>()); }
        const auto modified = bundle.at(1).as_map();
        for (const auto [key, val] : modified) {
            state[key.checked_as<Int>()] = val.checked_as<Int>();
        }
        return state;
    };
    const auto apply_set_delta = [](std::set<Int> state, const std::optional<Value> &delta) {
        if (!delta.has_value()) { return state; }
        const auto bundle = delta->view().as_bundle();
        const auto removed = bundle.at(1).as_set();
        for (const auto key : removed) { state.erase(key.checked_as<Int>()); }
        const auto added = bundle.at(0).as_set();
        for (const auto key : added) { state.insert(key.checked_as<Int>()); }
        return state;
    };

    {
        const auto left_erase_2 = values<Value>(dict_delta<Int, N>({{1, 10}, {2, 20}}), dict_delta<Int, N>({}, {2}));
        const auto left_erase_2_add_3 =
            values<Value>(dict_delta<Int, N>({{1, 10}, {2, 20}}), dict_delta<Int, N>({{3, 30}}, {2}));
        const auto expected_tsd =
            values<Value>(dict_delta<Int, N>({{1, 10}, {2, 20}}), dict_delta<Int, N>({{9, 90}}, {1, 2}));
        for (const auto &left_seq : {left_erase_2, left_erase_2_add_3}) {
            for (const auto &choice_seq : {values<Int>(0, 1), values<Int>(0, 2), values<Int>(0, none)}) {
                const auto out = eval_node<ReduceFromSelectedZero<Book, PassLeft<Book>, Shelf, associative>>(
                    empty_to_member, choice_seq, left_seq, right_other);
                CHECK_OUTPUT(out, expected_tsd);
                REQUIRE(out.size() == 2);
                const auto after_cycle_0 = apply_book_delta({}, out[0]);
                CHECK(after_cycle_0 == (std::map<Int, Int>{{1, 10}, {2, 20}}));
                CHECK(apply_book_delta(after_cycle_0, out[1]) == (std::map<Int, Int>{{9, 90}}));
            }
        }

        // Simultaneous erase of 2 on left + designation move + PassLeft member {1: 10}:
        // minimal delta must remove only 2 without spuriously re-modifying unchanged key 1.
        const auto empty_to_1_only = values<Value>(
            dict_delta<Int, Book>({}),
            dict_delta<Int, Book>({{0, dict_delta<Int, N>({{1, 10}})}}));
        const auto out_min = eval_node<ReduceFromSelectedZero<Book, PassLeft<Book>, Shelf, associative>>(
            empty_to_1_only, values<Int>(0, 1), left_erase_2, right_other);
        CHECK_OUTPUT(out_min, values<Value>(dict_delta<Int, N>({{1, 10}, {2, 20}}), dict_delta<Int, N>({}, {2})));
        REQUIRE(out_min.size() == 2);
        CHECK(apply_book_delta(apply_book_delta({}, out_min[0]), out_min[1]) == (std::map<Int, Int>{{1, 10}}));

        // Simultaneous erase of 2 on left + move to unpublished right + Union / strict combiner:
        // Union publishes {9: 90} while removing both cycle-start keys {1, 2}; a strict combiner
        // stays invalid so detaching from the seeded snapshot reports removal of both {1, 2}.
        const auto out_unpub_union = eval_node<ReduceFromSelectedZero<Book, Union, Shelf, associative>>(
            empty_to_member, values<Int>(0, 1), left_erase_2, values<Value>(none, none));
        CHECK_OUTPUT(out_unpub_union, expected_tsd);
        REQUIRE(out_unpub_union.size() == 2);
        CHECK(apply_book_delta(apply_book_delta({}, out_unpub_union[0]), out_unpub_union[1]) ==
              (std::map<Int, Int>{{9, 90}}));
        const auto out_unpub_strict = eval_node<ReduceFromSelectedZero<Book, StrictBookLeft, Shelf, associative>>(
            empty_to_member, values<Int>(0, 1), left_erase_2, values<Value>(none, none));
        CHECK_OUTPUT(out_unpub_strict,
                     values<Value>(dict_delta<Int, N>({{1, 10}, {2, 20}}), dict_delta<Int, N>({}, {1, 2})));
        REQUIRE(out_unpub_strict.size() == 2);
        CHECK(apply_book_delta(apply_book_delta({}, out_unpub_strict[0]), out_unpub_strict[1]).empty());

        // Simultaneous erase of 2 + in-place update of 1 (10 -> 99) on left while member carries {1: 99, 9: 90}:
        // downstream holding {1: 10, 2: 20} must still receive the updated value for key 1 and removal of key 2.
        const auto empty_to_1_and_9 = values<Value>(
            dict_delta<Int, Book>({}),
            dict_delta<Int, Book>({{0, dict_delta<Int, N>({{1, 99}, {9, 90}})}}));
        const auto left_mod_1_erase_2 =
            values<Value>(dict_delta<Int, N>({{1, 10}, {2, 20}}), dict_delta<Int, N>({{1, 99}}, {2}));
        const auto out_mod = eval_node<ReduceFromSelectedZero<Book, PassLeft<Book>, Shelf, associative>>(
            empty_to_1_and_9, values<Int>(0, 1), left_mod_1_erase_2, right_other);
        REQUIRE(out_mod.size() == 2);
        const auto mod_cycle_0 = apply_book_delta({}, out_mod[0]);
        CHECK(mod_cycle_0 == (std::map<Int, Int>{{1, 10}, {2, 20}}));
        CHECK(apply_book_delta(mod_cycle_0, out_mod[1]) == (std::map<Int, Int>{{1, 99}, {9, 90}}));

        // R6 P1 (hgraph#1993): native producer updates child 2 (20 -> 99) and erases key 2 in the
        // same evaluation while designation moves/withdraws/stays and PassLeft member {2: 99} arrives.
        // Because the removed slot retains value 99 with last_modified_time == evaluation_time,
        // snapshot seeding must treat the removed child's modification as requiring sampling so
        // reconciliation emits {2: 99} (and removes 1) rather than skipping equal 99 and leaving {2: 20}.
        const auto empty_to_2_as_99 = values<Value>(
            dict_delta<Int, Book>({}),
            dict_delta<Int, Book>({{0, dict_delta<Int, N>({{2, 99}})}}));
        for (const auto &choice_seq : {values<Int>(0, 1), values<Int>(0, 2), values<Int>(0, none)}) {
            const auto out_same_key = eval_node<ReduceFromNativeLeftSelectedZero<PassLeft<Book>>>(
                empty_to_2_as_99, choice_seq, values<Int>(0, 1), right_other);
            REQUIRE(out_same_key.size() == 2);
            const auto cycle_0 = apply_book_delta({}, out_same_key[0]);
            CHECK(cycle_0 == (std::map<Int, Int>{{1, 10}, {2, 20}}));
            CHECK(apply_book_delta(cycle_0, out_same_key[1]) == (std::map<Int, Int>{{2, 99}}));
        }
        // Same native update-then-erase when PassLeft member carries {9: 90} (both 1 and 2 must be removed),
        // and when child 2 is invalidated in place while member {2: 99} or {9: 90} arrives.
        const auto out_same_key_other = eval_node<ReduceFromNativeLeftSelectedZero<PassLeft<Book>>>(
            empty_to_member, values<Int>(0, 1), values<Int>(0, 1), right_other);
        REQUIRE(out_same_key_other.size() == 2);
        CHECK(apply_book_delta(apply_book_delta({}, out_same_key_other[0]), out_same_key_other[1]) ==
              (std::map<Int, Int>{{9, 90}}));
        const auto out_invalidate_same = eval_node<ReduceFromNativeLeftSelectedZero<PassLeft<Book>>>(
            empty_to_2_as_99, values<Int>(0, 1), values<Int>(0, 2), right_other);
        REQUIRE(out_invalidate_same.size() == 2);
        CHECK(apply_book_delta(apply_book_delta({}, out_invalidate_same[0]), out_invalidate_same[1]) ==
              (std::map<Int, Int>{{2, 99}}));
        const auto out_invalidate_other = eval_node<ReduceFromNativeLeftSelectedZero<PassLeft<Book>>>(
            empty_to_member, values<Int>(0, 1), values<Int>(0, 2), right_other);
        CHECK_OUTPUT(out_invalidate_other, expected_tsd);
        REQUIRE(out_invalidate_other.size() == 2);
        CHECK(apply_book_delta(apply_book_delta({}, out_invalidate_other[0]), out_invalidate_other[1]) ==
              (std::map<Int, Int>{{9, 90}}));

        // TSS equivalent: cycle 0 {1, 2}; cycle 1 left removes 2 (and optionally adds 3),
        // choice moves to right / withdraws / stays, and PassLeft member {9} arrives.
        const auto empty_to_set_member = values<Value>(
            dict_delta<Int, Set>({}),
            dict_delta<Int, Set>({{0, set_delta<Int>({9}, {})}}));
        const auto right_set_other = values<Value>(set_delta<Int>({3}, {}), none);
        const auto left_set_erase_2 = values<Value>(set_delta<Int>({1, 2}, {}), set_delta<Int>({}, {2}));
        const auto left_set_erase_2_add_3 = values<Value>(set_delta<Int>({1, 2}, {}), set_delta<Int>({3}, {2}));
        const auto expected_tss = values<Value>(set_delta<Int>({1, 2}, {}), set_delta<Int>({9}, {1, 2}));
        for (const auto &left_seq : {left_set_erase_2, left_set_erase_2_add_3}) {
            for (const auto &choice_seq : {values<Int>(0, 1), values<Int>(0, 2), values<Int>(0, none)}) {
                const auto out = eval_node<ReduceFromSelectedZero<Set, PassLeft<Set>, SetShelf, associative>>(
                    empty_to_set_member, choice_seq, left_seq, right_set_other);
                CHECK_OUTPUT(out, expected_tss);
                REQUIRE(out.size() == 2);
                const auto after_cycle_0 = apply_set_delta({}, out[0]);
                CHECK(after_cycle_0 == (std::set<Int>{1, 2}));
                CHECK(apply_set_delta(after_cycle_0, out[1]) == (std::set<Int>{9}));
            }
        }
    }

    // Multi-hop (2-hop) forwarding reference chain and nested keyed associative reduce as zero.
    CHECK_OUTPUT((eval_node<ReduceFromChainedSelectedZero<Book, PassLeft<Book>, Shelf>>(
                     empty_shelf, choice_a, values<Int>(0, none, none, none, none, none), left_book_a, right_book_a,
                     no_book_6)),
                 no_book_6);
    CHECK_OUTPUT((eval_node<ReduceFromChainedSelectedZero<Book, PassLeft<Book>, Shelf>>(
                     empty_shelf, choice_stay_pub, values<Int>(0, none, none, none), left_book_stay_pub,
                     right_book_stay_pub, values<Value>(none, none, none, none))),
                 expected_book_stay_pub);
    CHECK_OUTPUT((eval_node<ReduceFromNestedKeyedReduceZero<Book, PassLeft<Book>, Shelf>>(
                     empty_shelf, empty_shelf, choice_a, left_book_a, right_book_a)),
                 no_book_6);
    CHECK_OUTPUT((eval_node<ReduceFromNestedKeyedReduceZero<Book, PassLeft<Book>, Shelf>>(
                     empty_shelf, empty_shelf, choice_stay_pub, left_book_stay_pub, right_book_stay_pub)),
                 expected_book_stay_pub);

    // Quiet move between unpublished keyed targets must wake no active SIGNAL consumer (TS-17, TS-18).
    CHECK_OUTPUT((eval_node<ObserveSelectedZeroWake<Book, PassLeft<Book>, Shelf>>(
                     empty_shelf, choice_stay_pub, left_book_stay_pub, right_book_stay_pub)),
                 values<Str>(none, none, none, "woke"));
    CHECK_OUTPUT((eval_node<ObserveSelectedZeroWake<Set, PassLeft<Set>, SetShelf>>(
                     empty_set_shelf, choice_stay_pub, left_set_stay_pub, right_set_stay_pub)),
                 values<Str>(none, none, none, "woke"));
}

namespace {
struct Issue1926SetChanges {
    static void eval(In<"step", N> step, Out<TSS<Int>> out) {
        static_cast<void>(out.add(step.value()));
    }
};

struct Issue1926Add {
    static inline std::vector<std::array<Int, 3>> zero_calls;
    static void eval(DateTime now, In<"left", N> left, In<"right", N> right, Out<N> out) {
        if (left.value() == 0 || right.value() == 0) {
            zero_calls.push_back({static_cast<Int>((now - MIN_ST).count()), left.value(), right.value()});
        }
        out.set(left.value() + right.value());
    }
};

struct Issue1926AddCombiner {
    static Port<N> compose(Wiring &w, Port<N> left, Port<N> right) { return wire<Issue1926Add>(w, left, right); }
};

struct Issue1926GrowingSetGraph {
    static Port<N> compose(Wiring &w, Port<N> step, Port<N> zero) {
        auto set = wire<Issue1926SetChanges>(w, step).as<TSS<Int>>();
        return {w, compiled::reduce_(w, set.erased(), compile_subgraph<Issue1926AddCombiner>(w), zero.erased())};
    }
};

template <typename K, typename Op, compiled::ReduceZeroPolicy Policy = compiled::ReduceZeroPolicy::CombineSingleton>
struct SetReduction {
    static Port<TS<K>> compose(Wiring &w, Port<TSS<K>> set, Port<TS<K>> zero) {
        struct Combiner {
            static Port<TS<K>> compose(Wiring &cw, Port<TS<K>> lhs, Port<TS<K>> rhs) {
                return wire<Op>(cw, lhs, rhs).template as<TS<K>>();
            }
        };
        return {w, compiled::reduce_(w, set.erased(), compile_subgraph<Combiner>(w), zero.erased(),
                                     compiled::ReduceOrder::Associative, Policy)};
    }
};

template <typename K, typename Op>
struct UnseededSetReduction {
    static Port<TS<K>> compose(Wiring &w, Port<TSS<K>> set) {
        struct Combiner {
            static Port<TS<K>> compose(Wiring &cw, Port<TS<K>> lhs, Port<TS<K>> rhs) {
                return wire<Op>(cw, lhs, rhs).template as<TS<K>>();
            }
        };
        return {w, compiled::reduce_(w, set.erased(), compile_subgraph<Combiner>(w))};
    }
};

struct MinStr {
    static void eval(In<"lhs", TS<Str>> lhs, In<"rhs", TS<Str>> rhs, Out<TS<Str>> out) {
        out.set(lhs.value() < rhs.value() ? lhs.value() : rhs.value());
    }
};

struct SelectedSetReduction {
    static Port<N> compose(Wiring &w, Port<N> choice, Port<TSS<Int>> left, Port<TSS<Int>> right, Port<N> zero) {
        const auto selected = wire<SelectTarget<TSS<Int>>>(w, choice, left, right).as<REF<TSS<Int>>>();
        return {w, compiled::reduce_(w, selected.erased(), compile_subgraph<Binary<stdlib::add_>>(w), zero.erased(),
                                     compiled::ReduceOrder::Associative, compiled::ReduceZeroPolicy::EmptyOnly)};
    }
};

struct UnseededSelectedSetReduction {
    static Port<N> compose(Wiring &w, Port<N> choice, Port<TSS<Int>> left, Port<TSS<Int>> right) {
        const auto selected = wire<SelectOrInvalidate<TSS<Int>>>(w, choice, left, right).as<REF<TSS<Int>>>();
        return {w, compiled::reduce_(w, selected.erased(), compile_subgraph<Binary<stdlib::add_>>(w))};
    }
};

struct KeySetProjectionReduction {
    static Port<N> compose(Wiring &w, Port<Book> book, Port<N> zero) {
        auto keys = wire<stdlib::keys_>(w, book).as<TSS<Int>>();
        return {w, compiled::reduce_(w, keys.erased(), compile_subgraph<Binary<stdlib::add_>>(w), zero.erased())};
    }
};

template <compiled::ReduceZeroPolicy Policy>
struct LiftedSetReduceNodeGraph {
    static Port<N> compose(Wiring &w, Port<TSS<Int>> collection, Port<N> zero) {
        auto &registry = TypeRegistry::instance();
        const auto *collection_schema = schema_descriptor<TSS<Int>>::ts_meta();
        const auto *element_schema = schema_descriptor<N>::ts_meta();
        auto combiner = fn<stdlib::add_>();
        const std::array<const TSValueTypeMetaData *, 2> schemas{element_schema, element_schema};
        CompiledSubGraph child = combiner.compile(w, schemas);

        ReduceNodeSpec spec;
        spec.child.graph_builder = std::move(child.graph_builder);
        spec.child.input_bindings = std::move(child.input_bindings);
        spec.child.output_binding = child.output_binding;
        spec.lifted_kernel = lift<stdlib::scalar_add<Int>>().lifted;
        spec.has_zero = true;
        spec.combine_singleton_with_zero = Policy == compiled::ReduceZeroPolicy::CombineSingleton;

        std::vector<std::pair<std::string, const TSValueTypeMetaData *>> fields{
            {"ts", collection_schema}, {"zero", element_schema}};
        NodeTypeMetaData meta;
        meta.display_name = "reduce_set_lifted";
        meta.input_schema = registry.un_named_tsb(fields);
        meta.output_schema = element_schema;
        const std::array inputs{collection.erased(), zero.erased()};
        NodeBuilder builder = reduce_node(std::move(meta), std::move(spec));
        builder.input_endpoint(graph_wiring_detail::input_endpoint_for_sources(meta.input_schema, inputs));
        return {w, w.add_unique_node(typeid(LiftedSetReduceNodeGraph<Policy>), std::move(builder), inputs, {})};
    }
};

struct PassLeftSetReduction {
    static Port<N> compose(Wiring &w, Port<TSS<Int>> set, Port<N> zero) {
        return {w, compiled::reduce_(w, set.erased(), compile_subgraph<PassLeft<N>>(w), zero.erased())};
    }
};
}  // namespace

// hgraph#1926: Associative compiled::reduce_ supports TSS collections (including the supplied-zero
// integer sum case, singleton/empty policies, growth/shrink, REF re-points, captures, and validation).
TEST_CASE("compiled associative reduce supports TSS with supplied zero, empty-only, and omitted zero",
          "[associative-reduce-1926]") {
    stdlib::register_standard_operators();

    // Direct #1926 probe: growing TSS<Int> with supplied zero 0 across capacity growth (1 -> 2 -> 4 -> 8).
    Issue1926Add::zero_calls.clear();
    CHECK_OUTPUT(eval_node<Issue1926GrowingSetGraph>(values<Int>(0, 1, 2, 3, 4, 5), values<Int>(0)),
                 values<Int>(0, 1, 3, 6, 10, 15));

    // Singleton {2} with ready identity 0 -> 2, grow to {2, 7} -> 9, shrink to {2} -> 2, empty -> 0, re-add {5} -> 5.
    const auto timeline = values<Value>(set_delta<Int>({}, {}), set_delta<Int>({2}, {}), set_delta<Int>({7}, {}),
                                        set_delta<Int>({}, {7}), set_delta<Int>({}, {2}), set_delta<Int>({5}, {}));
    const auto ready_zero = values<Int>(0, none, none, none, none, none);
    const auto late_zero = values<Int>(none, none, 0, none, none, none);

    CHECK_OUTPUT((eval_node<SetReduction<Int, stdlib::add_, compiled::ReduceZeroPolicy::CombineSingleton>>(
                     timeline, ready_zero)),
                 values<Int>(0, 2, 9, 2, 0, 5));
    CHECK_OUTPUT((eval_node<SetReduction<Int, stdlib::add_, compiled::ReduceZeroPolicy::EmptyOnly>>(
                     timeline, ready_zero)),
                 values<Int>(0, 2, 9, 2, 0, 5));
    CHECK_OUTPUT((eval_node<SetReduction<Int, stdlib::add_, compiled::ReduceZeroPolicy::CombineSingleton>>(
                     timeline, late_zero)),
                 values<Int>(none, none, 9, 2, 0, 5));
    CHECK_OUTPUT((eval_node<SetReduction<Int, stdlib::add_, compiled::ReduceZeroPolicy::EmptyOnly>>(
                     timeline, late_zero)),
                 values<Int>(none, 2, 9, 2, 0, 5));
    CHECK_OUTPUT((eval_node<UnseededSetReduction<Int, stdlib::add_>>(timeline)),
                 values<Int>(none, 2, 9, 2, none, 5));

    // Lifted reduce_node path over TSS<Int> matches both policies.
    CHECK_OUTPUT((eval_node<LiftedSetReduceNodeGraph<compiled::ReduceZeroPolicy::CombineSingleton>>(
                     timeline, late_zero)),
                 values<Int>(none, none, 9, 2, 0, 5));
    CHECK_OUTPUT((eval_node<LiftedSetReduceNodeGraph<compiled::ReduceZeroPolicy::EmptyOnly>>(
                     timeline, late_zero)),
                 values<Int>(none, 2, 9, 2, 0, 5));

    // Non-identity zero distinguishes CombineSingleton from EmptyOnly on singletons and zero ticks.
    const auto set_ticks = values<Value>(set_delta<Int>({}, {}), set_delta<Int>({4}, {}), set_delta<Int>({7}, {}),
                                         none, set_delta<Int>({}, {7}), set_delta<Int>({}, {4}),
                                         set_delta<Int>({2}, {}), set_delta<Int>({}, {}));
    const auto moving_zero = values<Int>(10, none, none, 20, none, none, none, none);
    CHECK_OUTPUT((eval_node<SetReduction<Int, stdlib::add_, compiled::ReduceZeroPolicy::CombineSingleton>>(
                     set_ticks, moving_zero)),
                 values<Int>(10, 14, 11, none, 24, 20, 22, none));
    CHECK_OUTPUT((eval_node<SetReduction<Int, stdlib::add_, compiled::ReduceZeroPolicy::EmptyOnly>>(
                     set_ticks, moving_zero)),
                 values<Int>(10, 4, 11, none, 4, 20, 2, none));

    // Same-cycle remove + add (including singleton replacement and multi-element replacement) and never-ticking TSS.
    const auto swap_ticks = values<Value>(set_delta<Int>({2}, {}), set_delta<Int>({5}, {2}),
                                          set_delta<Int>({1, 3}, {}), set_delta<Int>({4, 6}, {3, 5}),
                                          set_delta<Int>({}, {1, 4, 6}), set_delta<Int>({9}, {}));
    CHECK_OUTPUT((eval_node<SetReduction<Int, stdlib::add_, compiled::ReduceZeroPolicy::EmptyOnly>>(
                     swap_ticks, values<Int>(0))),
                 values<Int>(2, 5, 9, 11, 0, 9));
    CHECK_OUTPUT((eval_node<UnseededSetReduction<Int, stdlib::add_>>(swap_ticks)),
                 values<Int>(2, 5, 9, 11, none, 9));
    CHECK_OUTPUT((eval_node<SetReduction<Int, stdlib::add_, compiled::ReduceZeroPolicy::CombineSingleton>>(
                     values<Value>(none, none, none), values<Int>(42, none, none))),
                 values<Int>(42, none, none));
}

TEST_CASE("compiled associative reduce supports TSS of strings, REF re-points, key sets, captures, and validation",
          "[associative-reduce-1926]") {
    stdlib::register_standard_operators();

    // Non-Int scalar set: TSS<Str> with associative min.
    CHECK_OUTPUT((eval_node<SetReduction<Str, MinStr, compiled::ReduceZeroPolicy::EmptyOnly>>(
                     values<Value>(set_delta<Str>({}, {}), set_delta<Str>({"pear"}, {}),
                                   set_delta<Str>({"apple", "plum"}, {}), set_delta<Str>({}, {"apple"}),
                                   set_delta<Str>({}, {"pear", "plum"})),
                     values<Str>("empty"))),
                 values<Str>("empty", "pear", "apple", "pear", "empty"));

    // REF<TSS<Int>> re-pointing, withdrawal, updates while unselected, and same-singleton re-point.
    const auto left = values<Value>(set_delta<Int>({2}, {}), none, none, none, none, none);
    const auto right = values<Value>(set_delta<Int>({10, 20, 30}, {}), none, set_delta<Int>({}, {30}),
                                     none, none, set_delta<Int>({5}, {}));
    CHECK_OUTPUT(eval_node<SelectedSetReduction>(values<Int>(0, 1, none, 2, 0, 1), left, right, values<Int>(0)),
                 values<Int>(2, 60, 30, 0, 2, 35));
    CHECK_OUTPUT(eval_node<UnseededSelectedSetReduction>(values<Int>(0, 2, 3, 0, 1),
                                                         values<Value>(set_delta<Int>({2}, {})),
                                                         values<Value>(set_delta<Int>({2}, {}))),
                 values<Int>(2, none, none, 2, 2));

    // TSD key_set projection reduced as TSS<Int> (value-only updates do not re-trigger the set).
    CHECK_OUTPUT(eval_node<KeySetProjectionReduction>(
                     values<Value>(dict_delta<Int, N>({{2, 100}}), dict_delta<Int, N>({{2, 999}}),
                                   dict_delta<Int, N>({{5, 1}}), dict_delta<Int, N>({}, {2}),
                                   dict_delta<Int, N>({}, {5})),
                     values<Int>(0)),
                 values<Int>(2, none, 7, 5, 0));

    // Captured outer ports broadcast to TSS combiners and keep empty/singleton rules.
    const auto cap_set = values<Value>(set_delta<Int>({}, {}), set_delta<Int>({4}, {}), none,
                                       set_delta<Int>({7}, {}), set_delta<Int>({}, {7}),
                                       set_delta<Int>({}, {4}), none);
    const auto bias = values<Int>(10, none, 20, none, none, none, 30);
    const auto zero = values<Int>(100, none, none, none, none, none, none);
    CHECK_OUTPUT((eval_node<CapturedReduction<TSS<Int>, compiled::ReduceOrder::Associative>>(cap_set, bias)),
                 values<Int>(none, 4, none, 31, 4, none, none));
    CHECK_OUTPUT((eval_node<SeededCapturedReduction<TSS<Int>, compiled::ReduceOrder::Associative>>(
                     cap_set, bias, zero)),
                 values<Int>(100, 114, 124, 31, 124, 100, none));

    // ParentInput pass-through combiner works over TSS<Int>: adding 7 keeps Leaf(0) = 2
    // pointer-stable without a spurious re-tick; removing 2 switches Leaf(0) to 7.
    CHECK_OUTPUT(eval_node<PassLeftSetReduction>(
                     values<Value>(set_delta<Int>({}, {}), set_delta<Int>({2}, {}), set_delta<Int>({7}, {}),
                                   set_delta<Int>({}, {2})),
                     values<Int>(99)),
                 values<Int>(99, 2, none, 7));

    // Singleton TSS with EmptyOnly keeps combiner_count == 0 and leaf_count == 1;
    // CombineSingleton keeps combiner_count == 1.
    const auto check_counts = [](compiled::ReduceZeroPolicy policy, std::size_t expected_combiners) {
        Wiring count_w;
        auto count_set = wire<stdlib::const_, TSS<Int>>(count_w, stdlib::make_set<Int>({Int{2}}));
        auto count_zero = wire<stdlib::const_, N>(count_w, Int{0});
        auto count_out = compiled::reduce_(count_w, count_set.erased(), compile_subgraph<Binary<stdlib::add_>>(count_w),
                                           count_zero.erased(), compiled::ReduceOrder::Associative, policy);
        wire<stdlib::null_sink>(count_w, Port<N>{count_w, std::move(count_out)});
        auto executor = run_graph(std::move(count_w).finish());
        auto graph = executor.view().graph();
        bool saw_reduce = false;
        for (std::size_t index = 0; index < graph.node_count(); ++index) {
            auto node = graph.node_at(index);
            if (node.is<ReduceNodeView>()) {
                auto rv = node.as<ReduceNodeView>();
                CHECK(rv.leaf_count() == 1);
                CHECK(rv.combiner_count() == expected_combiners);
                saw_reduce = true;
            }
        }
        CHECK(saw_reduce);
    };
    check_counts(compiled::ReduceZeroPolicy::EmptyOnly, 0);
    check_counts(compiled::ReduceZeroPolicy::CombineSingleton, 1);

    // Schema and policy validation errors for TSS.
    Wiring w;
    const auto set_port = WiringPortRef::null_source(schema_descriptor<TSS<Int>>::ts_meta());
    const auto int_port = WiringPortRef::null_source(schema_descriptor<N>::ts_meta());
    const auto str_port = WiringPortRef::null_source(schema_descriptor<TS<Str>>::ts_meta());
    const auto add_child = compile_subgraph<Binary<stdlib::add_>>(w);
    CHECK_THROWS_WITH(
        compiled::reduce_(w, set_port, add_child, int_port, compiled::ReduceOrder::Ordered),
        "reduce_: ordered reduction is not supported for sets");
    CHECK_THROWS_WITH(
        compiled::reduce_(w, set_port, add_child, str_port),
        "reduce_: zero must match the collection element");
    CHECK_THROWS_WITH(
        compiled::reduce_(w, int_port, add_child, int_port),
        "reduce_: requires a dictionary, list, or set");
}

TEST_CASE("compiled::reduce_ handles fixed size-0 TSL in ordered and associative modes",
          "[compiled][reduce][tsl]")
{
    stdlib::register_standard_operators();
    const auto empty = list_delta<N>({});
    const auto xs = values<Value>(empty, none, empty);
    const auto zero = values<Int>(42, 99, none);

    // Both ordered (ordered_fixed_list) and associative fixed-empty reductions
    // forward the zero seed.
    check_reduce<TSL<N, 0>, N, stdlib::add_, compiled::ReduceOrder::Ordered>(
        xs, zero, values<Int>(42, 99, none));
    CHECK_OUTPUT((eval_node<Reduction<TSL<N, 0>, N, stdlib::add_, compiled::ReduceOrder::Associative, true>>(
                     xs, zero)),
                 values<Int>(42, 99, none));
}
