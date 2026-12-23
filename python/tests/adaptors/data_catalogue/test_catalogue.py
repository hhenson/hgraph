from dataclasses import dataclass
from datetime import date, datetime, timedelta

import pytest
from frozendict import frozendict

from hgraph import CompoundScalar, TS, compute_node, eval_node
from hgraph.adaptors.data_catalogue import (
    DataCatalogue,
    DataCatalogueEntry,
    DataEnvironment,
    DataEnvironmentEntry,
    DataSource,
    FixedDelayRetryOptions,
    IntegerScope,
    MaxDateTimeScope,
    MinDateTimeScope,
    Scope,
)


@dataclass(frozen=True)
class _Row(CompoundScalar):
    value: int


@dataclass(frozen=True)
class _FileSource(DataSource):
    file_name: str


class _TransformingScope(Scope):
    def in_scope(self, value):
        return isinstance(value, int)

    def adjust(self, value):
        return f"adjusted:{value}"

    def default(self):
        return 1


def test_catalogue_entry_selection_and_environment_mapping():
    with DataCatalogue() as catalogue:
        entry = DataCatalogueEntry[_FileSource](
            schema=_Row,
            dataset="prices",
            scope=frozendict({"rank": IntegerScope(default=1)}),
            store=_FileSource(source_path="primary", file_name="prices.arrow"),
        )
        catalogue.add_entry(entry)
        assert catalogue.get_entries(_Row, "prices", DataSource) == {entry}
        assert catalogue.get_entries_for_store_type(_Row, _FileSource) == {entry}

    with DataEnvironment() as environment:
        environment.add_entry(DataEnvironmentEntry("primary", "/data/prices"))
        assert DataEnvironment.current() is environment
        assert environment.get_entry("primary").environment_path == "/data/prices"


def test_catalogue_entry_crosses_the_runtime_value_boundary():
    entry_type = DataCatalogueEntry[_FileSource]
    entry = entry_type(
        schema=_Row,
        dataset="prices",
        scope=frozendict(),
        store=_FileSource(source_path="primary", file_name="prices.arrow"),
    )

    @compute_node
    def dataset(value: TS[entry_type]) -> TS[str]:
        return value.value.dataset

    assert eval_node(dataset, [entry]) == ["prices"]


def test_catalogue_matching_forwards_original_options():
    catalogue = DataCatalogue()
    entry = DataCatalogueEntry[_FileSource](
        schema=_Row,
        dataset="prices",
        scope=frozendict({"rank": _TransformingScope()}),
        store=_FileSource(source_path="primary", file_name="prices.arrow"),
    )
    catalogue.add_entry(entry)

    assert catalogue.matching_entries(
        _Row, "prices", DataSource, {"rank": 2}
    ) == [(entry, frozendict({"rank": 2}))]
    assert catalogue.matching_entries(
        _Row, "prices", DataSource, {}
    ) == [(entry, frozendict())]


def test_fixed_retry_scope_tracks_each_created_state_independently():
    options = FixedDelayRetryOptions(timedelta(seconds=2), max_retries=2)
    first = options.create()
    second = options.create()
    start = datetime(2026, 1, 1)

    assert first.next(start) == start + timedelta(seconds=2)
    assert first.next(start) == start + timedelta(seconds=2)
    assert first.next(start) is None
    assert second.next(start) == start + timedelta(seconds=2)


@pytest.mark.parametrize("scope, last", [
    (MinDateTimeScope(), False), (MaxDateTimeScope(), True)], ids=["min", "max"])
def test_min_max_date_scopes_accept_one_value_or_several(scope, last):
    early, late = datetime(2020, 1, 1), datetime(2021, 2, 3)
    spellings = [
        ("2020-01-01", "2021-02-03"),
        (date(2020, 1, 1), date(2021, 2, 3)),
        (early, late),
    ]
    for pair in spellings:
        assert [scope.adjust(value) for value in pair] == [early, late]
        assert scope.adjust(pair) == (late if last else early)
    # A batch query collects one value per request, each in its own spelling.
    assert scope.adjust([spellings[0][1], spellings[1][0], early]) == (
        late if last else early)
