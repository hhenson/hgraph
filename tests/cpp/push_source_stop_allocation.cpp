// Stopping a push source must not allocate before it has refused new sends and
// woken blocked producers: a failed allocation there would leave a producer
// waiting on a queue that is about to be destroyed. Its own executable, because
// it replaces the global operator new.
#include <hgraph/lib/testing/runtime_support.h>
#include <hgraph/runtime/runtime.h>
#include <hgraph/types/metadata/type_registry.h>

#include <cstdio>
#include <cstdlib>
#include <new>
#include <thread>
#include <utility>

namespace
{
    // Only the thread that stops the graph fails to allocate.
    thread_local bool fail_allocations = false;

    /** Leave without running destructors: a producer may still be blocked. */
    [[noreturn]] void fail(const char *policy, const char *reason)
    {
        std::fprintf(stderr, "%s: %s\n", policy, reason);
        std::fflush(stderr);
        std::_Exit(EXIT_FAILURE);
    }

    void check_stop(const char *name, const hgraph::TSValueTypeMetaData &ts, hgraph::PushSourcePolicy policy)
    {
        using namespace hgraph;
        PushSourceSender sender;
        GraphBuilder     builder;
        builder.add_node(make_push_source_node(ts, policy, [&](PushSourceSender started) {
            sender = std::move(started);
            if (!sender.try_send(Value{Int{1}})) { fail(name, "the first send was refused"); }
        }));

        const DateTime       start_time = hgraph::testing::wall_now();
        GraphExecutorBuilder executor_builder;
        executor_builder.graph_builder(std::move(builder))
            .mode(GraphExecutorMode::RealTime)
            .start_time(start_time)
            .end_time(start_time + TimeDelta{1'000'000});
        auto executor = executor_builder.make_executor();
        auto graph    = executor.view().graph();
        graph.start(start_time);

        // Sends until refused. On the bounded queue it blocks, or is about to.
        std::thread producer([&] {
            while (sender.send_blocking(Value{Int{2}})) {}
        });

        fail_allocations = true;
        try
        {
            graph.stop(start_time);
        }
        catch (const std::bad_alloc &)
        {
            fail_allocations = false;
            fail(name, "stop allocated memory");
        }
        fail_allocations = false;
        producer.join();
        if (sender.try_send(Value{Int{3}})) { fail(name, "a stopped source accepted a send"); }
    }
}  // namespace

void *operator new(std::size_t size)
{
    if (fail_allocations) { throw std::bad_alloc{}; }
    if (auto *memory = std::malloc(size == 0 ? 1 : size)) { return memory; }
    throw std::bad_alloc{};
}
void *operator new[](std::size_t size) { return ::operator new(size); }
void operator delete(void *memory) noexcept { std::free(memory); }
void operator delete[](void *memory) noexcept { std::free(memory); }
void operator delete(void *memory, std::size_t) noexcept { std::free(memory); }
void operator delete[](void *memory, std::size_t) noexcept { std::free(memory); }

int main()
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *ts       = registry.ts(registry.register_scalar<Int>("int"));
    check_stop("queue", *ts, make_push_source_queue_policy(*ts, 1));
    check_stop("conflating", *ts, make_push_source_conflating_policy(*ts));
    return EXIT_SUCCESS;
}
