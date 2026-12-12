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

    /** Uninitialised storage for one link of ``plan``. */
    struct RawLinkMemory
    {
        explicit RawLinkMemory(const MemoryUtils::StoragePlan &plan_)
            : plan(plan_),
              memory(::operator new(plan_.layout.size, std::align_val_t{plan_.layout.alignment}))
        {}
        ~RawLinkMemory() { ::operator delete(memory, std::align_val_t{plan.layout.alignment}); }
        RawLinkMemory(const RawLinkMemory &) = delete;
        RawLinkMemory &operator=(const RawLinkMemory &) = delete;

        const MemoryUtils::StoragePlan &plan;
        void *memory;
    };

    /**
     * Relocate the endpoint at the root of ``output`` out and back through
     * the storage plan's move construction and move assignment, as a slot
     * store does when it grows (hgraph#2060). ``while_away`` runs while the
     * link lives at the temporary address.
     */
    template <typename F>
    void relocate_out_and_back(TSOutput &output, TSTypeKind kind, F &&while_away)
    {
        const auto &plan = detail::target_link_storage_plan_for(kind);
        auto &home = endpoint_link(output);
        RawLinkMemory away{plan};
        plan.lifecycle.move_construct_at(away.memory, &home, plan.lifecycle_context);
        auto *moved = detail::target_link_storage_access_for(kind).get_mutable(away.memory);
        REQUIRE(moved != nullptr);
        while_away(*moved);
        plan.lifecycle.move_assign_at(&home, away.memory, plan.lifecycle_context);
        plan.lifecycle.destroy_at(away.memory, plan.lifecycle_context);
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

        relocate_out_and_back(forwarding, kind, [&](detail::TSInputTargetLinkStorage &moved) {
            // The registration moved with the endpoint and names it there.
            CHECK(follower_count(moved) == 1);
            CHECK(input->view(&notifier, MIN_ST).bound());
        });
        auto &home = endpoint_link(forwarding);
        CHECK(follower_count(home) == 1);
        REQUIRE(input->view(&notifier, MIN_ST).bound());
        CHECK(read(input->view(&notifier, MIN_ST)) == 10);

        // A later producer move reaches the follower through the relocated
        // endpoint, and wakes it.
        const auto moved_at = MIN_ST + MIN_TD;
        forwarding.view(moved_at).bind_forwarding_target_sampled(second.view(moved_at));
        CHECK(read(input->view(&notifier, moved_at)) == 20);
        CHECK(input->view(&notifier, moved_at).modified());
        CHECK(notifier.notified == std::vector<DateTime>{moved_at});

        // Detaching removes the registration from the list that holds it, so
        // a destroyed follower is never re-pointed.
        const auto detached_at = moved_at + MIN_TD;
        input->view(&notifier, detached_at).unbind_output();
        CHECK(follower_count(home) == 0);
        input.reset();
        forwarding.view(detached_at).bind_forwarding_target_sampled(first.view(detached_at));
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
