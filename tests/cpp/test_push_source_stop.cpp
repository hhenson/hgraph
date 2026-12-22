// Integration tier: a push source stopped while a producer is held inside the
// destructor of its refused payload, under a wall-clock limit (developer guide,
// testing.rst). Run this when the push-source policies or sender change.
#include <hgraph/lib/testing/runtime_support.h>
#include <hgraph/runtime/runtime.h>
#include <hgraph/types/metadata/type_registry.h>

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <semaphore>
#include <thread>
#include <utility>

namespace
{
    using namespace hgraph;

    /** Holds the destructor of a payload until the test releases it. */
    struct DestructorHold
    {
        std::binary_semaphore entered{0};
        std::binary_semaphore release{0};
        bool                  released{false};
    };

    struct HeldPayload
    {
        Int             id{0};
        DestructorHold *hold{nullptr};

        HeldPayload() = default;
        explicit HeldPayload(Int value, DestructorHold *owner = nullptr) : id(value), hold(owner) {}
        HeldPayload(const HeldPayload &other) : id(other.id) {}
        HeldPayload(HeldPayload &&other) noexcept : id(other.id), hold(std::exchange(other.hold, nullptr)) {}
        HeldPayload &operator=(const HeldPayload &other)
        {
            id = other.id;
            return *this;
        }
        HeldPayload &operator=(HeldPayload &&other) noexcept
        {
            id   = other.id;
            hold = std::exchange(other.hold, nullptr);
            return *this;
        }
        ~HeldPayload()
        {
            if (hold == nullptr) { return; }
            hold->entered.release();
            // Only a regression reaches the limit: stop is then waiting for this
            // thread. Giving up lets stop return and the test report it.
            hold->released = hold->release.try_acquire_for(std::chrono::seconds{30});
        }

        friend bool operator==(const HeldPayload &lhs, const HeldPayload &rhs) noexcept { return lhs.id == rhs.id; }
    };
}  // namespace

TEST_CASE("stopping a push source does not wait for a refused payload to be destroyed", "[push-source][integration]")
{
    auto       &registry = TypeRegistry::instance();
    const auto *ts       = registry.ts(registry.register_scalar<HeldPayload>("HeldPayload"));

    DestructorHold          hold;
    PushSourceSender        sender;
    PushSourceNodeExtension extension;
    extension.on_start = [&](PushSourceSender started, const NodeView &, DateTime) {
        sender = std::move(started);
        REQUIRE(sender.try_send(Value{HeldPayload{1}}));  // the queue is now full
    };
    // The stop callback runs only once stop has finished waiting for senders.
    extension.on_stop = [&](const NodeView &) { hold.release.release(); };

    GraphBuilder builder;
    builder.add_node(
        make_push_source_node_with_view(*ts, make_push_source_queue_policy(*ts, 1), std::move(extension)));

    const DateTime       start_time = hgraph::testing::wall_now();
    GraphExecutorBuilder executor_builder;
    executor_builder.graph_builder(std::move(builder))
        .mode(GraphExecutorMode::RealTime)
        .start_time(start_time)
        .end_time(start_time + TimeDelta{1'000'000});
    auto executor = executor_builder.make_executor();
    auto graph    = executor.view().graph();
    graph.start(start_time);

    bool        accepted = true;
    std::thread producer([&] { accepted = sender.try_send(Value{HeldPayload{2, &hold}}); });
    hold.entered.acquire();
    graph.stop(start_time);
    producer.join();

    CHECK_FALSE(accepted);
    CHECK(hold.released);
}
