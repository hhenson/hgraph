"""A derived type published or passed at a service or adaptor boundary arrives as the interface type."""

from dataclasses import dataclass

import pytest

from hgraph import (
    CompoundScalar, TS, TSD, TSS, adaptor, adaptor_impl, compute_node, const, graph, map_, reference_service,
    register_adaptor, register_service, request_reply_service, service_adaptor, service_adaptor_impl, service_impl,
    set_service_output, subscription_service,
)
from hgraph.test import eval_node


@dataclass(frozen=True)
class Instrument(CompoundScalar):
    symbol: str


@dataclass(frozen=True)
class Future(Instrument):
    expiry: int


FUTURE = Future("F", 1)


@compute_node
def make_future(x: TS[int]) -> TS[Future]:
    return Future("F", x.value)


@reference_service
def instrument_reference(path: str = None) -> TS[Instrument]: ...


@reference_service
def other_reference(path: str = None) -> TS[int]: ...


@pytest.mark.parametrize("declared", [TS[Instrument], TS[Future]])
def test_reference_service_output(declared):
    @service_impl(interfaces=instrument_reference)
    def impl() -> declared:
        return const(FUTURE, TS[Future])

    @graph
    def app() -> TS[Instrument]:
        register_service("p", impl)
        return instrument_reference(path="p")

    assert eval_node(app) == [FUTURE]


def _multi_interface_app(value, tp):
    @service_impl(interfaces=(instrument_reference, other_reference))
    def impl(path: str):
        set_service_output(path, instrument_reference, const(value, tp))
        set_service_output(path, other_reference, const(1))

    @graph
    def app() -> TS[Instrument]:
        register_service("p", impl)
        return instrument_reference(path="p")

    return app


def test_multi_interface_reference_output():
    assert eval_node(_multi_interface_app(FUTURE, TS[Future])) == [FUTURE]


def test_multi_interface_reference_output_of_another_type_names_the_service():
    with pytest.raises(ValueError, match="instrument_reference.*does not match the interface schema"):
        eval_node(_multi_interface_app("x", TS[str]))


def test_adaptor_input_and_output():
    @adaptor
    def source(path: str = None) -> TS[Instrument]: ...

    @adaptor_impl(interfaces=source)
    def source_impl() -> TS[Instrument]:
        return const(FUTURE, TS[Future])

    @adaptor
    def loopback(x: TS[Instrument], path: str = None) -> TS[Instrument]: ...

    @adaptor_impl(interfaces=loopback)
    def loopback_impl(x: TS[Instrument]) -> TS[Instrument]:
        return x

    @graph
    def output_app() -> TS[Instrument]:
        register_adaptor("p", source_impl)
        return source(path="p")

    @graph
    def input_app(x: TS[Future]) -> TS[Instrument]:
        register_adaptor("p", loopback_impl)
        return loopback(x, path="p")

    assert eval_node(output_app) == [FUTURE]
    assert eval_node(input_app, [FUTURE]) == [FUTURE]


def test_keyed_outputs():
    @service_adaptor
    def keyed_adaptor(x: TS[int], path: str = None) -> TS[Instrument]: ...

    @request_reply_service
    def request_reply(x: TS[int], path: str = None) -> TS[Instrument]: ...

    @subscription_service
    def subscription(k: TS[int], path: str = None) -> TS[Instrument]: ...

    @service_adaptor_impl(interfaces=keyed_adaptor)
    def keyed_adaptor_impl(x: TSD[int, TS[int]]) -> TSD[int, TS[Future]]:
        return map_(make_future, x)

    @service_impl(interfaces=request_reply)
    def request_reply_impl(x: TSD[int, TS[int]]) -> TSD[int, TS[Future]]:
        return map_(make_future, x)

    @service_impl(interfaces=subscription)
    def subscription_impl(k: TSS[int]) -> TSD[int, TS[Future]]:
        return map_(make_future, __keys__=k, __key_arg__="x")

    def app(register, impl, client):
        @graph
        def g(x: TS[int]) -> TS[Instrument]:
            register("p", impl)
            return client(x, path="p")

        return g

    assert eval_node(app(register_adaptor, keyed_adaptor_impl, keyed_adaptor), [1]) == [FUTURE]
    assert eval_node(app(register_service, request_reply_impl, request_reply), [1, None]) == [None, FUTURE]
    assert eval_node(app(register_service, subscription_impl, subscription), [1, None]) == [None, FUTURE]
