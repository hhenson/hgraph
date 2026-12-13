#pragma once

#include <hgraph/types/time_series/ts_data.h>
#include <hgraph/types/time_series/ts_delta.h>
#include <hgraph/types/value/value.h>

#include <catch2/catch_test_macros.hpp>

namespace current_delta_checks
{
    inline void check(const hgraph::TSDataView &data, hgraph::DateTime now)
    {
        using namespace hgraph;
        CAPTURE(data.schema()->name());
        REQUIRE(data.has_current_value());
        const auto captured = hgraph::detail::capture_current_delta(data, now);
        const auto view = data.current_delta_value();
        REQUIRE(view.has_value());
        CHECK(view.schema() == captured.schema());
        CHECK(view.binding().ops_ref().to_python_impl != nullptr);
        CHECK(view.equals(captured.view()));
        CHECK(captured.view().equals(view));
        CHECK(view.compare(captured.view()) == std::partial_ordering::equivalent);
        CHECK(captured.view().compare(view) == std::partial_ordering::equivalent);
        CHECK(view.hash() == captured.hash());
        CHECK(view.compare(data.current_delta_value()) == std::partial_ordering::equivalent);
        CHECK(view.data() == data.current_delta_value().data());
        const Value copy{view};
        CHECK(copy.binding() == captured.binding());
        CHECK(copy.equals(captured));
    }
}
