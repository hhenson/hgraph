// hgraph#2133: follower registrations and keyed subscriptions stay correct
// when a C++ input target link moves, is copied over or rebinds.
//   hgraph#2060 - structural moves transfer followers; copy assignment
//                 retires the destination's followers.
//   hgraph#2061 - same-key activation refreshes the notifier, keyed tracking
//                 keeps an assembled parent's notifications, and the declared-
//                 source cache does not outlive the binding it prepared.
// Times are simulated: every step names its own logical DateTime.

#include <hgraph/runtime/nested_bindings.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/time_series/ts_input.h>
#include <hgraph/types/time_series/ts_input/target_link.h>
#include <hgraph/types/time_series/ts_input/target_link_structural_state.h>
#include <hgraph/types/time_series/ts_output.h>
#include <hgraph/types/time_series_reference.h>
#include <hgraph/types/utils/memory_utils.h>
#include <hgraph/types/value/value.h>

#include <catch2/catch_test_macros.hpp>

#include <cstddef>
#include <cstring>
#include <new>
#include <optional>
#include <vector>

namespace
{
    using namespace hgraph;

    struct RecordingNotifiable final : Notifiable
    {
        std::vector<DateTime> notified{};
        void notify(DateTime modified_time) override { notified.push_back(modified_time); }
    };

    const TSValueTypeMetaData *int_ts()
    {
        auto &registry = TypeRegistry::instance();
        return registry.ts(registry.register_scalar<Int>("int"));
    }

    const TSValueTypeMetaData *int_book()
    {
        auto &registry = TypeRegistry::instance();
        return registry.tsd(registry.register_scalar<Int>("int"), int_ts());
    }

    void write_scalar(TSOutput &output, DateTime time, Int value)
    {
        auto mutation = output.view(time).begin_mutation(time);
        REQUIRE(mutation.copy_value_from(Value{value}.view()));
    }

    void write_book(TSOutput &output, DateTime time, Int key, Int value)
    {
        auto view = output.view(time);
        auto mutation = view.as_dict().begin_mutation(time);
        auto child = mutation.at(Value{key}.view());
        auto child_mutation = child.begin_mutation(time);
        REQUIRE(child_mutation.copy_value_from(Value{value}.view()));
    }

    void write(TSOutput &output, DateTime time, Int value)
    {
        if (output.view(time).schema()->kind == TSTypeKind::TSD) { write_book(output, time, 1, value); }
        else { write_scalar(output, time, value); }
    }

    Int read(const TSInputView &view)
    {
        if (view.schema()->kind == TSTypeKind::TSD)
        {
            return view.as_dict().at(Value{Int{1}}.view()).value().checked_as<Int>();
        }
        return view.value().checked_as<Int>();
    }

    /** The link storage at the root of a forwarding output. */
    detail::TSInputTargetLinkStorage &endpoint_link(TSOutput &output)
    {
        const auto *link = detail::target_link_storage(output.data_view());
        REQUIRE(link != nullptr);
        return const_cast<detail::TSInputTargetLinkStorage &>(*link);
    }

    std::size_t follower_count(detail::TSInputTargetLinkStorage &link)
    {
        return link.structural_ops().followers_list(link).size();
    }

    /**
     * A zeroed block standing in for the endpoint's TSData at another
     * address, with room for its link storage at the same offset. A
     * follower's route names the TSData, not the link inside it, so the
     * relocated link must keep its offset for a rebased route to reach it.
     */
    struct RelocatedEndpointMemory
    {
        static constexpr std::size_t alignment = 64;

        RelocatedEndpointMemory(const MemoryUtils::StoragePlan &plan, std::size_t link_offset)
            : size(link_offset + plan.layout.size),
              base(::operator new(size, std::align_val_t{alignment})),
              link(static_cast<std::byte *>(base) + link_offset)
        {
            REQUIRE(plan.layout.alignment <= alignment);
            std::memset(base, 0, size);
        }
        ~RelocatedEndpointMemory() { ::operator delete(base, std::align_val_t{alignment}); }
        RelocatedEndpointMemory(const RelocatedEndpointMemory &) = delete;
        RelocatedEndpointMemory &operator=(const RelocatedEndpointMemory &) = delete;

        std::size_t size;
        void *base;
        void *link;
    };

    /**
     * Relocate the endpoint at the root of ``output`` out and back through
     * the storage plan's move construction and move assignment, as a slot
     * store does when it grows (hgraph#2060). ``while_away`` runs while the
     * link lives at the other address.
     */
    template <typename F>
    void relocate_out_and_back(TSOutput &output, TSTypeKind kind, F &&while_away)
    {
        const auto &plan = detail::target_link_storage_plan_for(kind);
        auto &home = endpoint_link(output);
        const auto offset = static_cast<std::size_t>(reinterpret_cast<const std::byte *>(&home) -
                                                     static_cast<const std::byte *>(output.data_view().data()));
        RelocatedEndpointMemory away{plan, offset};
        plan.lifecycle.move_construct_at(away.link, &home, plan.lifecycle_context);
        auto *moved = detail::target_link_storage_access_for(kind).get_mutable(away.link);
        REQUIRE(moved != nullptr);
        while_away(*moved);
        plan.lifecycle.move_assign_at(&home, away.link, plan.lifecycle_context);
        plan.lifecycle.destroy_at(away.link, plan.lifecycle_context);
    }

    void check_followers_survive_relocation(const TSValueTypeMetaData *schema)
    {
        const auto endpoint = TSEndpointSchema::peered(schema);
        const auto kind = schema->kind;
        TSOutput first{*schema}, second{*schema}, forwarding{endpoint};
        write(first, MIN_ST, 10);
        write(second, MIN_ST, 20);
        forwarding.view(MIN_ST).bind_forwarding_target(first.view(MIN_ST));

        RecordingNotifiable notifier;
        std::optional<TSInput> input{std::in_place, TSInputBuilderFactory::checked_builder_for(*schema, endpoint)};
        input->view(&notifier, MIN_ST).bind_output(forwarding.view(MIN_ST));
        input->view(&notifier, MIN_ST).make_active();
        REQUIRE(follower_count(endpoint_link(forwarding)) == 1);

        // The producer moves while the endpoint lives at its new address: the
        // follower re-resolves through its route, which must name that
        // address, not the moved-from storage (whose producer is gone).
        const auto moved_away = MIN_ST + MIN_TD;
        relocate_out_and_back(forwarding, kind, [&](detail::TSInputTargetLinkStorage &moved) {
            CHECK(follower_count(moved) == 1);
            REQUIRE(input->view(&notifier, MIN_ST).bound());
            CHECK(read(input->view(&notifier, MIN_ST)) == 10);
            moved.bind_sampled(*schema, second.view(moved_away), moved_away);
            REQUIRE(input->view(&notifier, moved_away).valid());
            CHECK(read(input->view(&notifier, moved_away)) == 20);
            CHECK(input->view(&notifier, moved_away).modified());
            CHECK(notifier.notified == std::vector<DateTime>{moved_away});
        });
        auto &home = endpoint_link(forwarding);
        CHECK(follower_count(home) == 1);
        REQUIRE(input->view(&notifier, moved_away).bound());
        CHECK(read(input->view(&notifier, moved_away)) == 20);

        // Back home, a later producer move reaches the follower too.
        const auto moved_home = moved_away + MIN_TD;
        forwarding.view(moved_home).bind_forwarding_target_sampled(first.view(moved_home));
        CHECK(read(input->view(&notifier, moved_home)) == 10);
        CHECK(input->view(&notifier, moved_home).modified());
        CHECK(notifier.notified == std::vector<DateTime>{moved_away, moved_home});

        // Detaching removes the registration from the list that holds it, so
        // a destroyed follower is never re-pointed.
        const auto detached_at = moved_home + MIN_TD;
        input->view(&notifier, detached_at).unbind_output();
        CHECK(follower_count(home) == 0);
        input.reset();
        forwarding.view(detached_at).bind_forwarding_target_sampled(second.view(detached_at));
        CHECK(forwarding.view(detached_at).valid());
    }

    void check_copy_assignment_retires_followers(const TSValueTypeMetaData *schema)
    {
        const auto endpoint = TSEndpointSchema::peered(schema);
        const auto kind = schema->kind;
        TSOutput first{*schema}, second{*schema}, forwarding{endpoint};
        write(first, MIN_ST, 10);
        write(second, MIN_ST, 20);
        forwarding.view(MIN_ST).bind_forwarding_target(first.view(MIN_ST));

        RecordingNotifiable notifier;
        TSInput input{TSInputBuilderFactory::checked_builder_for(*schema, endpoint)};
        input.view(&notifier, MIN_ST).bind_output(forwarding.view(MIN_ST));
        REQUIRE(follower_count(endpoint_link(forwarding)) == 1);

        // Replace the endpoint by a copy of an unbound link: the content the
        // follower followed is gone, so the follower is retired with it.
        const auto &plan = detail::target_link_storage_plan_for(kind);
        MemoryUtils::ErasedOwner<> replacement{plan};
        plan.lifecycle.copy_assign_at(&endpoint_link(forwarding), replacement.data(), plan.lifecycle_context);
        CHECK(follower_count(endpoint_link(forwarding)) == 0);
        CHECK_FALSE(input.view(&notifier, MIN_ST).bound());

        // The retired follower takes no part in the endpoint's next binding.
        const auto later = MIN_ST + MIN_TD;
        forwarding.view(later).bind_forwarding_target_sampled(second.view(later));
        CHECK_FALSE(input.view(&notifier, later).bound());
        CHECK(notifier.notified.empty());
    }
}  // namespace

TEST_CASE("A relocated keyed endpoint keeps its followers", "[target-link][ownership]")
{
    check_followers_survive_relocation(int_book());
}

TEST_CASE("A relocated non-keyed endpoint keeps its followers", "[target-link][ownership]")
{
    check_followers_survive_relocation(int_ts());
}

TEST_CASE("Copy assignment over a keyed endpoint retires its followers", "[target-link][ownership]")
{
    check_copy_assignment_retires_followers(int_book());
}

TEST_CASE("Copy assignment over a non-keyed endpoint retires its followers", "[target-link][ownership]")
{
    check_copy_assignment_retires_followers(int_ts());
}

TEST_CASE("Re-activating the same key schedules through the new notifier", "[target-link][keyed]")
{
    const auto *book = int_book();
    TSOutput output{*book};
    RecordingNotifiable first, second;
    TSInput input{TSInputBuilderFactory::checked_builder_for(*book, TSEndpointSchema::peered(book))};
    input.view(&first, MIN_ST).bind_output(output.view(MIN_ST));
    input.view(&first, MIN_ST).make_key_active(Value{Int{7}}.view());
    write_book(output, MIN_ST, 7, 70);
    CHECK(first.notified == std::vector<DateTime>{MIN_ST});

    const auto later = MIN_ST + MIN_TD;
    input.view(&second, later).make_key_active(Value{Int{7}}.view());
    // Key activity observes the key's membership: remove it.
    {
        auto view = output.view(later);
        auto mutation = view.as_dict().begin_mutation(later);
        REQUIRE(mutation.erase(Value{Int{7}}.view()));
    }
    CHECK(first.notified == std::vector<DateTime>{MIN_ST});
    CHECK(second.notified == std::vector<DateTime>{later});
}

TEST_CASE("A keyed child keeps its assembled parent modified by other keys", "[target-link][keyed]")
{
    auto &registry = TypeRegistry::instance();
    const auto *book = int_book();
    const auto *bundle = registry.tsb("KeyedReaderParent", {{"dict", book}});
    TSInput input{TSInputBuilderFactory::checked_builder_for(
        *bundle, TSEndpointSchema::non_peered(bundle, {TSEndpointSchema::peered(book)}))};
    TSOutput output{*book};
    RecordingNotifiable notifier;
    auto child = input.view(&notifier, MIN_ST).indexed_child_at(0);
    child.bind_output(output.view(MIN_ST));
    child.make_key_active(Value{Int{7}}.view());

    // Another key's change modifies the parent's aggregate, but only the
    // watched key schedules the reader.
    for (int cycle = 0; cycle < 2; ++cycle)
    {
        const auto time = MIN_ST + cycle * MIN_TD;
        write_book(output, time, 1, 10 + cycle);
        CHECK(input.view(&notifier, time).modified());
        CHECK(input.view(&notifier, time).last_modified_time() == time);
    }
    CHECK(notifier.notified.empty());
    const auto watched = MIN_ST + 2 * MIN_TD;
    write_book(output, watched, 7, 70);
    CHECK(input.view(&notifier, watched).modified());
    CHECK(notifier.notified == std::vector<DateTime>{watched});

    // Releasing the key releases its dedicated subscription.
    const auto released = watched + MIN_TD;
    input.view(&notifier, released).indexed_child_at(0).make_passive();
    write_book(output, released, 7, 71);
    CHECK(notifier.notified == std::vector<DateTime>{watched});
    CHECK(input.view(&notifier, released).modified());
}

TEST_CASE("A declared source view is not reused after the link rebinds elsewhere", "[target-link][signal]")
{
    auto &registry = TypeRegistry::instance();
    const auto *leaf = int_ts();
    const auto *ref = registry.ref(leaf);
    const auto *signal = registry.signal();
    TSOutput first{*leaf}, second{*leaf}, third{*leaf};
    write_scalar(first, MIN_ST, 7);
    write_scalar(second, MIN_ST, 8);
    write_scalar(third, MIN_ST, 9);
    const auto designate = [](TSOutput &reference, const TSOutput &target, DateTime time) {
        auto mutation = reference.view(time).begin_mutation(time);
        REQUIRE(mutation.copy_value_from(Value{TimeSeriesReference{target.view(time)}}.view()));
    };
    std::optional<TSOutput> producer{std::in_place, *ref};
    designate(*producer, first, MIN_ST);

    TSInput input{TSInputBuilderFactory::checked_builder_for(*signal, TSEndpointSchema::peered(signal))};
    auto target = input.view(nullptr, MIN_ST);
    auto declared = detail::declared_source_view(target, producer->view(MIN_ST), leaf);
    target.bind_output(declared);
    REQUIRE(target.bound_to_source(declared));

    // Rebinding directly elsewhere releases the producer's lifetime, so the
    // producer can now go unobserved by this link.
    target.bind_output(second.view(MIN_ST));
    REQUIRE(target.bound_to_source(second.view(MIN_ST)));
    const auto *producer_address = &*producer;
    producer.reset();
    CHECK(target.bound());
    // A new producer at the same address can match the cached source
    // identity when the allocator reuses the dead producer's storage. The
    // cache must not hand out the dead producer's adapter then. (ASan
    // quarantines freed memory, so a sanitized run never reuses it and this
    // guards the contract; an unsanitized run exercises the reuse.)
    producer.emplace(*ref);
    REQUIRE(&*producer == producer_address);
    designate(*producer, third, MIN_ST);

    auto rebuilt = detail::declared_source_view(target, producer->view(MIN_ST), leaf);
    REQUIRE(rebuilt.bound());
    CHECK(rebuilt.value().checked_as<Int>() == 9);
    target.bind_output(rebuilt);
    CHECK(target.bound_to_source(rebuilt));
    CHECK(target.value().checked_as<Int>() == 9);
    target.unbind_output();
}

TEST_CASE("A key first watched without a notifier schedules only its own key once one arrives",
          "[target-link][keyed]")
{
    auto &registry = TypeRegistry::instance();
    const auto *book = int_book();
    const auto *bundle = registry.tsb("KeyedReaderLateNotifierParent", {{"dict", book}});
    TSInput input{TSInputBuilderFactory::checked_builder_for(
        *bundle, TSEndpointSchema::non_peered(bundle, {TSEndpointSchema::peered(book)}))};
    TSOutput output{*book};
    auto unscheduled = input.view(nullptr, MIN_ST).indexed_child_at(0);
    unscheduled.bind_output(output.view(MIN_ST));
    unscheduled.make_key_active(Value{Int{7}}.view());

    // The same key, now with a notifier: under the assembled parent the link
    // keeps observing every key, so the watched key needs its own
    // subscription rather than the link's whole-producer one.
    RecordingNotifiable notifier;
    input.view(&notifier, MIN_ST).indexed_child_at(0).make_key_active(Value{Int{7}}.view());
    write_book(output, MIN_ST, 1, 10);
    CHECK(input.view(&notifier, MIN_ST).modified());
    CHECK(notifier.notified.empty());
    const auto watched = MIN_ST + MIN_TD;
    write_book(output, watched, 7, 70);
    CHECK(notifier.notified == std::vector<DateTime>{watched});
    const auto other = watched + MIN_TD;
    write_book(output, other, 2, 20);
    CHECK(notifier.notified == std::vector<DateTime>{watched});
}

TEST_CASE("An abandoned declared offer is not reused while another route stays bound", "[target-link][signal]")
{
    auto &registry = TypeRegistry::instance();
    const auto *leaf = int_ts();
    const auto *ref = registry.ref(leaf);
    const auto *signal = registry.signal();
    TSOutput first{*leaf}, second{*leaf}, third{*leaf};
    write_scalar(first, MIN_ST, 7);
    write_scalar(second, MIN_ST, 8);
    write_scalar(third, MIN_ST, 9);
    const auto designate = [](TSOutput &reference, const TSOutput &target, DateTime time) {
        auto mutation = reference.view(time).begin_mutation(time);
        REQUIRE(mutation.copy_value_from(Value{TimeSeriesReference{target.view(time)}}.view()));
    };

    TSInput input{TSInputBuilderFactory::checked_builder_for(*signal, TSEndpointSchema::peered(signal))};
    auto target = input.view(nullptr, MIN_ST);
    target.bind_output(second.view(MIN_ST));

    // Prepare a declared view but never bind it: the link stays bound to
    // `second`, so nothing holds the offered producer's lifetime.
    std::optional<TSOutput> producer{std::in_place, *ref};
    designate(*producer, first, MIN_ST);
    auto offered = detail::declared_source_view(target, producer->view(MIN_ST), leaf);
    REQUIRE(offered.bound());
    const auto *producer_address = &*producer;
    producer.reset();
    REQUIRE(target.bound_to_source(second.view(MIN_ST)));

    // A producer at the same address gets a fresh route, not the dead one.
    // (Under ASan the allocator never reuses the dead storage, so this
    // guards the contract; an unsanitized run exercises the reuse.)
    producer.emplace(*ref);
    REQUIRE(&*producer == producer_address);
    designate(*producer, third, MIN_ST);
    auto fresh = detail::declared_source_view(target, producer->view(MIN_ST), leaf);
    REQUIRE(fresh.bound());
    CHECK(fresh.value().checked_as<Int>() == 9);

    // Binding the prepared view adopts it; a re-offer of the same source
    // then reuses that bound route.
    target.bind_output(fresh);
    auto again = detail::declared_source_view(target, producer->view(MIN_ST), leaf);
    CHECK(again.handle().same_as(fresh.handle()));
    CHECK(target.value().checked_as<Int>() == 9);
    target.unbind_output();
}

TEST_CASE("A rejected cyclic bind leaves the declared offer unadopted", "[target-link][signal]")
{
    const auto *leaf = int_ts();
    const auto endpoint = TSEndpointSchema::peered(leaf);
    TSOutput source{*leaf}, other{*leaf}, upstream{endpoint}, downstream{endpoint};
    write_scalar(source, MIN_ST, 5);
    write_scalar(other, MIN_ST, 6);
    upstream.view(MIN_ST).bind_forwarding_target(source.view(MIN_ST));
    downstream.view(MIN_ST).bind_forwarding_target(upstream.view(MIN_ST));
    auto &link = endpoint_link(upstream);

    // A prepared view is adopted by the bind that uses it ...
    auto prepared = link.declared_source_view(other.view(MIN_ST), *leaf, *leaf);
    CHECK_FALSE(link.declared_source_view_adopted());
    link.bind(*leaf, prepared);
    CHECK(link.declared_source_view_adopted());
    // ... and dropped by a bind to any other route.
    link.bind(*leaf, source.view(MIN_ST));
    CHECK_FALSE(link.declared_source_view_adopted());

    // `downstream` follows `upstream`: binding upstream to it is a cycle.
    // The rejected bind leaves the old route bound and the offer unadopted,
    // so a repeated offer is prepared again rather than answered from a
    // cache that no binding protects.
    auto cyclic = link.declared_source_view(downstream.view(MIN_ST), *leaf, *leaf);
    CHECK_THROWS_AS(link.bind(*leaf, cyclic), std::logic_error);
    CHECK_FALSE(link.declared_source_view_adopted());
    CHECK(upstream.view(MIN_ST).forwarding_target().same_as(source.view(MIN_ST).handle()));
    auto repeated = link.declared_source_view(downstream.view(MIN_ST), *leaf, *leaf);
    CHECK(repeated.handle().same_as(downstream.view(MIN_ST).handle()));
    CHECK_FALSE(link.declared_source_view_adopted());
    CHECK(downstream.view(MIN_ST).value().checked_as<Int>() == 5);
}
