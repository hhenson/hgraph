#include <hgraph/types/generated.h>

namespace {
using namespace hgraph;

struct Counter {
    static constexpr bool schedule_on_start = true;
    static void eval(Out<TS<Int>> out) { out.set(Int{42}); }
};

struct Pass {
    static Port<TS<Int>> compose(Wiring &, Port<TS<Int>> value) { return value; }
};

struct Probe {
    static inline Int observed{};
    static void eval(In<"value", TS<Int>> value) { observed = value.value(); }
};

struct GrowingProducer {
    static constexpr bool schedule_on_start = true;
    static void eval(Out<TSL<TS<Int>>> out, State<Int> step, NodeScheduler scheduler, DateTime now)
    {
        const Int current = step.get();
        step.set(current + 1);
        if (current == 0) { out.resize(1); }
        else if (current == 1) { out[1].set(Int{99}); }
        if (current == 0) { scheduler.schedule(now + MIN_TD); }
    }
};

struct ElementProbe {
    static inline Int observed{};
    static void eval(In<"value", TS<Int>> value) { observed = value.value(); }
};
}

int main()
{
    using namespace hgraph;
    Wiring wiring;
    auto value = wire<Counter>(wiring);
    auto result = compiled::switch_(wiring, value, std::array{value.erased()},
                          {{Value{Int{42}}, compile_subgraph<Pass>(wiring)}});
    wire<Probe>(wiring, Port<void>{wiring, std::move(result)});
    auto growing = wire<GrowingProducer>(wiring);
    auto elem = compiled::tsl_element(wiring, growing, 1);
    wire<ElementProbe>(wiring, Port<void>{wiring, std::move(elem)});

    GraphExecutorBuilder exec;
    exec.graph_builder(std::move(wiring).finish()).start_time(MIN_ST).end_time(MIN_ST + 3 * MIN_TD);
    auto executor = exec.make_executor();
    executor.view().run();
    return Probe::observed == Int{42} && ElementProbe::observed == Int{99} ? 0 : 1;
}
