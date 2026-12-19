// A window's value is its live samples (hgraph#2163). The borrowed value read
// from window storage and its detached copy must agree on extent, equality
// and hash before and after a count window fills, directly and through every
// parent that copies the window value: a bundle, a dictionary live map, and
// the live map of a dictionary adapted to another key and sample storage.

#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/metadata/ts_data_plan_factory.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/time_series/ts_data.h>
#include <hgraph/types/time_series/ts_output.h>
#include <hgraph/types/value/value.h>
#include <hgraph/types/value/value_builder.h>

#include <catch2/catch_test_macros.hpp>

#include <compare>
#include <cstdint>
#include <vector>

namespace
{
    using namespace hgraph;

    using Window = TSW<Int, 2, 1>;

    // Logical evaluation times; the tests drive the window by mutation scopes
    // at these times and never wait on a clock.
    const DateTime t1 = MIN_ST;
    const DateTime t2 = MIN_ST + MIN_TD;
    const DateTime t3 = MIN_ST + 2 * MIN_TD;

    void require_detached_parity(const ValueView &borrowed, bool same_text = true)
    {
        REQUIRE(borrowed.has_value());
        const Value detached{borrowed};
        CAPTURE(borrowed.to_string(), detached.to_string());
        CHECK(borrowed.equals(detached.view()));
        CHECK(detached.view().equals(borrowed));
        CHECK(borrowed.hash() == detached.view().hash());
        CHECK(std::is_eq(borrowed.compare(detached.view())));
        if (same_text) { CHECK(borrowed.to_string() == detached.to_string()); }
        // Copying the detached value again keeps the same value.
        const Value again{detached.view()};
        CHECK(again.view().equals(borrowed));
        CHECK(again.view().hash() == borrowed.hash());
    }

    void require_samples(const ValueView &list, const std::vector<Int> &expected)
    {
        const auto samples = list.as_indexed_view();
        REQUIRE(samples.size() == expected.size());
        for (std::size_t index = 0; index < expected.size(); ++index)
        {
            CHECK(samples.at(index).concrete().checked_as<Int>() == expected[index]);
        }
    }

    [[nodiscard]] ValueTypeRef scalar_type_binding()
    {
        return ValuePlanFactory::instance().type_for(scalar_descriptor<Int>::value_meta());
    }

    [[nodiscard]] Value owned_int(Int value)
    {
        const auto binding = ValuePlanFactory::instance().type_for(scalar_descriptor<Owned<Int>>::value_meta());
        const Value plain{value};
        return Value{binding, plain.view()};
    }

    // Each step pushes one sample at its logical time and lists the live
    // samples expected afterwards: a partly filled, a full, and a rolled
    // window.
    struct Step
    {
        DateTime         time;
        Int              sample;
        std::vector<Int> live;
    };

    const std::vector<Step> steps{{t1, 1, {1}}, {t2, 2, {1, 2}}, {t3, 3, {2, 3}}};
}  // namespace

TEST_CASE("A count window value schema is the dynamic list of its live samples", "[tsw][hgraph#2163]")
{
    auto       &registry = TypeRegistry::instance();
    const auto *schema   = ts_type<Window>();
    REQUIRE(schema->period() == 2);
    REQUIRE_FALSE(schema->value_schema->is_fixed_size());
    REQUIRE(schema->value_schema == registry.list(schema->value_type));
    // The parents follow the window value schema.
    REQUIRE(ts_type<UnNamedTSB<Field<"w", Window>>>()->value_schema->fields[0].type == schema->value_schema);
    REQUIRE(ts_type<TSD<Int, Window>>()->value_schema->element_type == schema->value_schema);
}

TEST_CASE("A count window and its detached copy agree before and after it fills", "[tsw][hgraph#2163]")
{
    TSData data{TSDataPlanFactory::instance().data_type_for(ts_type<Window>())};
    auto   root   = data.view();
    auto   window = root.as_window();

    // An empty window is an empty list, borrowed and detached.
    require_samples(window.value(), {});
    require_samples(Value{window.value()}.view(), {});
    require_detached_parity(window.value());

    for (const auto &step : steps)
    {
        CAPTURE(step.sample);
        window.begin_mutation(step.time).push(Value{step.sample}.view());
        const auto borrowed = window.value();
        const Value detached{borrowed};
        CHECK(detached.schema() == ts_type<Window>()->value_schema);
        require_samples(borrowed, step.live);
        require_samples(detached.view(), step.live);
        require_detached_parity(borrowed);

        // Assigning the window over an existing detached value of another
        // length also gives the live samples.
        ListBuilder other{scalar_type_binding()};
        for (const Int value : {7, 8, 9}) { other.push_back_copy(Value{value}.view().data()); }
        Value assigned = other.build();
        REQUIRE(assigned.schema() == ts_type<Window>()->value_schema);
        assigned.begin_mutation().copy_from(borrowed);
        require_samples(assigned.view(), step.live);
        CHECK(assigned.view().equals(borrowed));
        CHECK(assigned.view().hash() == borrowed.hash());
    }
}

TEST_CASE("A bundle holding a partly filled count window copies only its live samples", "[tsw][hgraph#2163]")
{
    TSOutput out{ts_type<UnNamedTSB<Field<"w", Window>>>()};
    for (const auto &step : steps)
    {
        CAPTURE(step.sample);
        auto data  = out.data_view();
        auto field = data.indexed_child_at(0);
        field.as_window().begin_mutation(step.time).push(Value{step.sample}.view());
        const auto  borrowed = out.data_view().value();
        const Value detached{borrowed};
        require_samples(borrowed.as_bundle().at(0), step.live);
        require_samples(detached.view().as_bundle().at(0), step.live);
        // The borrowed bundle quotes its field names in to_string and the
        // owned bundle does not, for any field kind: hgraph#2217.
        require_detached_parity(borrowed, /*same_text=*/false);
        require_detached_parity(borrowed.as_bundle().at(0));
    }
}

TEST_CASE("A dictionary live map of partly filled count windows copies only their live samples",
          "[tsw][hgraph#2163]")
{
    TSOutput  out{ts_type<TSD<Int, Window>>()};
    const Value key{Int{1}};
    for (const auto &step : steps)
    {
        CAPTURE(step.sample);
        auto data  = out.data_view();
        auto child = data.as_dict().begin_mutation(step.time).at(key.view());
        child.as_window().begin_mutation(step.time).push(Value{step.sample}.view());
        const auto  borrowed = out.data_view().value();
        const Value detached{borrowed};
        require_samples(borrowed.as_map().at(key.view()), step.live);
        require_samples(detached.view().as_map().at(key.view()), step.live);
        require_detached_parity(borrowed);
        require_detached_parity(borrowed.as_map().at(key.view()));
    }
}

TEST_CASE("An adapted dictionary live map of partly filled count windows copies only their live samples",
          "[tsw][hgraph#2163]")
{
    const auto check = []<typename From, typename To>(Value source_key, Value lookup_key,
                                                      auto make_sample) {
        TSOutput    source{ts_type<TSD<From, TSW<From, 2, 1>>>()};
        const auto *requested = ts_type<TSD<To, TSW<To, 2, 1>>>();
        for (const auto &step : steps)
        {
            CAPTURE(step.sample);
            auto from  = source.data_view();
            auto child = from.as_dict().begin_mutation(step.time).at(source_key.view());
            child.as_window().begin_mutation(step.time).push(make_sample(step.sample).view());
            const auto  data     = source.view(step.time).binding_for(*requested).data_view();
            const auto  borrowed = data.value();
            const Value detached{borrowed};
            require_samples(borrowed.as_map().at(lookup_key.view()), step.live);
            require_samples(detached.view().as_map().at(lookup_key.view()), step.live);
            require_detached_parity(borrowed);
        }
    };
    SECTION("Owned samples read as plain samples")
    {
        check.operator()<Owned<Int>, Int>(owned_int(1), Value{Int{1}}, [](Int value) { return owned_int(value); });
    }
    SECTION("plain samples read as Owned samples")
    {
        check.operator()<Int, Owned<Int>>(Value{Int{1}}, owned_int(1), [](Int value) { return Value{value}; });
    }
}
