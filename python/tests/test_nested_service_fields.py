"""A nested child can use a projection of a service's output (#2341)."""
import hgraph as hg
import pytest
from hgraph import TS, TSB, TSD, TSS


class Quote(hg.TimeSeriesSchema):
    price: TS[int]
    size: TS[int]


@hg.reference_service
def quote(path: str = None) -> TSB[Quote]: ...


@hg.generator
def _values(values: tuple[int, ...]) -> TS[int]:
    for index, value in enumerate(values):
        if value >= 0:
            yield hg.MIN_ST + index * hg.MIN_TD, value


@hg.compute_node(valid=())
def _one_node(price: TS[int], size: TS[int]) -> TSB[Quote]:
    return {name: ts.value for name, ts in (("price", price), ("size", size)) if ts.modified}


# price ticks in cycles 0 and 2, size in cycles 0 and 1.
@hg.service_impl(interfaces=quote)
def _quote_from_node(path: str = None) -> TSB[Quote]:
    return _one_node(_values((10, -1, 12)), _values((100, 101)))


@hg.service_impl(interfaces=quote)
def _quote_from_ts(path: str = None) -> TSB[Quote]:
    return TSB[Quote].from_ts(price=_values((10, -1, 12)), size=_values((100, 101)))


@pytest.fixture(params=[_quote_from_node, _quote_from_ts], ids=["one node", "from_ts"])
def impl(request):
    return request.param


@hg.graph
def _add_price(x: TS[int]) -> TS[int]:
    return x + quote(path="q").price


@hg.graph
def _return_price(x: TS[int]) -> TS[int]:
    return quote(path="q").price


@hg.graph
def _return_size(x: TS[int]) -> TS[int]:
    return quote(path="q").size


@hg.compute_node(valid=("signal",))
def _count(signal: hg.SIGNAL, _state: hg.STATE = None) -> TS[int]:
    _state.count = getattr(_state, "count", 0) + 1
    return _state.count


@hg.graph
def _count_price(x: TS[int]) -> TS[int]:
    return _count(quote(path="q").price)


CHILDREN = pytest.mark.parametrize("child, expected", [
    (_add_price, [11, None, 13]),
    (_return_price, [10, None, 12]),
    (_return_size, [100, 101, None]),
    (_count_price, [1, None, 2]),
], ids=["add price", "return price", "return size", "price as signal"])


@CHILDREN
def test_map_child_uses_one_field(impl, child, expected):
    @hg.graph
    def g(d: TSD[str, TS[int]]) -> TSD[str, TS[int]]:
        hg.register_service("q", impl)
        return hg.map_(child, d)

    assert hg.eval_node(g, [{"a": 1}, None, None]) == [
        None if value is None else {"a": value} for value in expected]


@CHILDREN
def test_switch_child_uses_one_field(impl, child, expected):
    @hg.graph
    def g(key: TS[str], x: TS[int]) -> TS[int]:
        hg.register_service("q", impl)
        return hg.switch_(key, {"a": child}, x)

    assert hg.eval_node(g, ["a", None, None], [1, None, None]) == expected


@hg.reference_service
def book(path: str = None) -> TSD[str, TS[int]]: ...


@hg.compute_node
def _book(price: TS[int]) -> TSD[str, TS[int]]:
    return {"k": price.value}


@hg.service_impl(interfaces=book)
def _book_impl(path: str = None) -> TSD[str, TS[int]]:
    return _book(_values((1, 2)))


@hg.compute_node
def _names(keys: TSS[str]) -> TS[tuple[str, ...]]:
    return tuple(sorted(keys.value))


@hg.graph
def _book_names(x: TS[int]) -> TS[tuple[str, ...]]:
    return _names(book(path="b").key_set)


def test_map_child_uses_the_key_set():
    @hg.graph
    def g(d: TSD[str, TS[int]]) -> TSD[str, TS[tuple[str, ...]]]:
        hg.register_service("b", _book_impl)
        return hg.map_(_book_names, d)

    assert hg.eval_node(g, [{"a": 1}, None]) == [{"a": ("k",)}, None]
