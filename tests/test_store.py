from pathlib import Path

import duckdb
import pyarrow.parquet as pq
import pytest
from followthemoney import EntityProxy, Statement, StatementEntity
from nomenklatura.db import Session, get_engine
from nomenklatura.judgement import Judgement
from nomenklatura.resolver import Resolver

from ftmq.query import A, C, G, M, P, Query, Year
from ftmq.query.refs import PropRef
from ftmq.store import MemoryStore, Store, get_store
from ftmq.store.base import (
    PreservingLinker,
    get_linker,
    get_preserving_linker,
    get_resolver,
)
from ftmq.store.duckdb import DuckDBStore
from ftmq.store.duckdb import parse_uri as duckdb_parse_uri
from ftmq.store.fragments import get_fragments
from ftmq.store.lake import TABLE, LakeStore, StorageSettings, setup_duckdb_storage
from ftmq.store.level import LevelDBStore
from ftmq.store.sql import SQLStore
from ftmq.util import get_scope_dataset, make_dataset, make_entity


def _run_store_test_implicit(cls: type[Store], proxies, **kwargs):
    # implicit catalog from store content
    store = cls(linker=get_resolver(), **kwargs)
    assert store._implicit_scope is True

    datasets_seen = set()
    with store.writer() as bulk:
        for proxy in proxies:
            if proxy.datasets - datasets_seen:
                bulk.add_entity(proxy)
                datasets_seen.update(proxy.datasets)

    assert store.get_scope().leaf_names == {"donations", "eu_authorities"}

    # regression: an unscoped store implicitly spans every dataset present in
    # the backend. nomenklatura scopes a view to `dataset.leaf_names`, so a
    # store opened without a dataset used to surface only entities literally
    # tagged dataset="default" (the `__init__` scope guard silently stopped
    # firing once followthemoney made a plain dataset its own leaf). The writer
    # scope stays "default", but the read scope and `default_view()` must span
    # all datasets.
    assert store.dataset.leaf_names == {"default"}
    assert store.scope.leaf_names == {"donations", "eu_authorities"}
    entities = list(store.default_view().entities())
    assert entities
    assert {ds for e in entities for ds in e.datasets} == {
        "donations",
        "eu_authorities",
    }
    return True


def _run_store_test(cls: type[Store], proxies, test_pop: bool | None = True, **kwargs):
    store = cls(
        dataset=get_scope_dataset("eu_authorities", "donations"),
        linker=get_resolver(),
        **kwargs,
    )

    assert store.default_view().get_entity("foo") is None

    with store.writer() as bulk:
        for proxy in proxies:
            bulk.add_entity(proxy)
    view = store.default_view()
    properties = view.get_entity("eu-authorities-satcen").to_dict()["properties"]
    assert properties == {
        "legalForm": ["security_agency"],
        "keywords": ["security_agency"],
        "website": ["https://www.satcen.europa.eu/"],
        "description": [
            "The European Union Satellite Centre (SatCen) supports EU decision-making and\naction in the context of Europe’s Common Foreign and Security Policy. This\nmeans providing products and services based on exploiting space assets and\ncollateral data, including satellite imagery and aerial imagery, and related\nservices."  # noqa
        ],
        "name": ["European Union Satellite Centre"],
        "weakAlias": ["SatCen"],
        "jurisdiction": ["eu"],
        "sourceUrl": ["https://www.asktheeu.org/en/body/satcen"],
    }
    assert store.dataset.leaf_names == {"donations", "eu_authorities"}
    tested = False
    for proxy in view.entities():
        assert isinstance(proxy, StatementEntity)
        tested = True
        break
    assert tested

    # iterate
    entities = [e for e in store.iterate()]
    assert len(entities) == 474 + 151
    entities = [e for e in store.iterate(dataset="eu_authorities")]
    assert len(entities) == 151

    view = store.default_view()
    assert len([e for e in view.entities()]) == 474 + 151
    ds = make_dataset("eu_authorities")
    view = store.view(ds)
    assert len([e for e in view.entities()]) == 151

    view = store.default_view()
    q = Query().where(M(dataset="eu_authorities"))
    res = [e for e in view.query(q)]
    assert len(res) == 151
    assert "eu_authorities" in res[0].datasets
    q = Query().where(M(schema="Payment"), P(date__gte=2011))
    res = [e for e in view.query(q)]
    assert all(r.schema.name == "Payment" for r in res)
    assert len(res) == 21

    # schemata (is-a) filters
    q = Query().where(M(schemata="Organization"))
    res = [e for e in view.query(q)]
    assert len(res) == 224
    q = Query().where(M(schema="LegalEntity"))
    res = [e for e in view.query(q)]
    assert len(res) == 0
    q = Query().where(M(schemata="LegalEntity"))
    res = [e for e in view.query(q)]
    assert len(res) == 246

    # stats
    q = Query().where(M(dataset="eu_authorities"))
    stats = view.stats(q)
    assert [c.model_dump() for c in stats.things.countries] == [
        {"code": "eu", "label": "European Union", "count": 151}
    ]
    assert stats.entity_count == 151
    assert [s.model_dump() for s in stats.things.schemata] == [
        {
            "name": "PublicBody",
            "label": "Public body",
            "plural": "Public bodies",
            "count": 151,
        }
    ]
    assert view.count(q) == 151

    # ordering
    q = Query().where(M(schema="Payment"), P(date__gte=2011))
    q = q.order_by(P("amountEur"))
    res = [e for e in view.query(q)]
    assert len(res) == 21
    assert res[0].get("amountEur") == ["50001"]
    q = q.order_by(P("amountEur"), ascending=False)
    res = [e for e in view.query(q)]
    assert len(res) == 21
    assert res[0].get("amountEur") == ["320000"]

    # slice
    q = Query().where(M(schema="Payment"), P(date__gte=2011))
    q = q.order_by(P("amountEur"))
    q = q[:10]
    res = [e for e in view.query(q)]
    assert len(res) == 10
    assert res[0].get("payer") == ["efccc434cdf141c7ba6f6e539bb6b42ecd97c368"]

    # entities without the sort prop are kept, last either way
    q = Query().where(M(schema="PublicBody")).order_by(P("weakAlias"))
    for sort in (q, q.order_by(P("weakAlias"), ascending=False)):
        res = [e for e in view.query(sort)]
        assert len(res) == 151
        assert res[0].get("weakAlias") and not res[-1].get("weakAlias")
    asc = [e.first("weakAlias") for e in view.query(q) if e.get("weakAlias")]
    assert asc == sorted(asc)

    # paging returns every entity exactly once, sorted or not
    for paged in (Query().where(M(schema="PublicBody")), q):
        ids = [e.id for i in range(0, 151, 50) for e in view.query(paged[i : i + 50])]
        assert len(ids) == len(set(ids)) == 151

    q = Query().where(M(schema="Person")).order_by(P("name"))[0]
    res = [e for e in view.query(q)]
    assert len(res) == 1
    assert res[0].caption == "Dr.-Ing. E. h. Martin Herrenknecht"

    # aggregation
    q = Query().aggregate(A(max=P("date")), A(min=P("date")))
    res = view.aggregations(q)
    assert res == {
        "max": {"properties.date": "2011-12-29"},
        "min": {"properties.date": "2002-07-04"},
    }

    q = Query().aggregate(A(count=M("id"), by=P("beneficiary")))
    res = view.aggregations(q)
    assert (
        res["groups"]["properties.beneficiary"]["count"]["id"][
            "6d03aec76fdeec8f9697d8b19954ab6fc2568bc8"
        ]
        == 10
    )
    assert len(proxies) == res["count"]["id"]

    q = (
        Query()
        .where(M(dataset="donations"))
        .aggregate(A(sum=P("amountEur"), by=P("beneficiary")))
    )
    res = view.aggregations(q)
    assert res == {
        "groups": {
            "properties.beneficiary": {
                "sum": {
                    "properties.amountEur": {
                        "6d03aec76fdeec8f9697d8b19954ab6fc2568bc8": 3368136.15,
                        "783d918df9f9178400d6b3386439ab3b3679979c": 6039987,
                        "6d8377d3938b85fa1bfd1985486f0f913c42e224": 6394282,
                        "d10764ddf47ca220527d385fc8fbaa62114408e4": 660008,
                        "7202347006660188aab5c1e264c4bee948478fd6": 4125977,
                        "c326dd8021ee75fe9608f31ecb4e2e7388144102": 17231420,
                        "542c6435219bd84c061ea407a6ab1e29b4d146d0": 1030898,
                        "9fbaa5733790781e56eec4998aeacf5093dccbf5": 290725,
                        "9e292c150c617eec85e5479c5f039f8441569441": 175000,
                        "49d46f7e70e19bc497a17734af53ea1a00c831d6": 1221256,
                        "4b308dc2b128377e63a4bf2e4c1b9fcd59614eee": 52000,
                    }
                }
            }
        },
        "sum": {"properties.amountEur": 40589689.15},
    }
    q = (
        Query()
        .where(M(dataset="donations"))
        .aggregate(A(sum=P("amountEur"), by=Year()))
    )
    res = view.aggregations(q)
    assert res == {
        "groups": {
            "year": {
                "sum": {
                    "properties.amountEur": {
                        "2011": 1953402.15,
                        "2010": 3899002,
                        "2009": 6451130,
                        "2008": 6002766,
                        "2007": 3266005,
                        "2006": 4515084,
                        "2005": 7278646,
                        "2004": 2156628,
                        "2003": 2337982,
                        "2002": 2729044,
                    }
                }
            }
        },
        "sum": {"properties.amountEur": 40589689.15},
    }

    q = Query().where(M(dataset="donations")).aggregate(A(avg=P("amountEur")))
    res = view.aggregations(q)
    assert res == {"avg": {"properties.amountEur": 139964.44534482757}}

    # reverse lookup (the `entities` group)
    entity_id = "783d918df9f9178400d6b3386439ab3b3679979c"
    q = Query().where(G(entities=entity_id))
    res = [p for p in view.query(q)]
    assert len(res) == 53
    tested = False
    for proxy in res:
        assert entity_id in proxy.get("beneficiary")
        tested = True
    assert tested

    q = Query().where(G(entities=entity_id), M(schema="Payment"))
    q = q.where(P(date__gte=2007))
    res = [p for p in q.apply_iter(proxies)]
    assert len(res) == 37
    q = Query().where(G(entities=entity_id), M(schema="Person"))
    res = [p for p in q.apply_iter(proxies)]
    assert len(res) == 0

    # ids
    q = Query().where(M(entity_id="eu-authorities-chafea"))
    res = [p for p in view.query(q)]
    assert len(res) == 1
    q = Query().where(M(canonical_id="eu-authorities-chafea"))
    res = [p for p in view.query(q)]
    assert len(res) == 1
    q = Query().where(M(entity_id="eu-authorities-chafea", dataset="donations"))
    res = [p for p in view.query(q)]
    assert len(res) == 0
    q = Query().where(M(canonical_id="eu-authorities-chafea", dataset="donations"))
    res = [p for p in view.query(q)]
    assert len(res) == 0
    q = Query().where(M(entity_id__startswith="eu-authorities-"))
    res = [p for p in view.query(q)]
    assert len(res) == 151
    q = Query().where(M(canonical_id__startswith="eu-authorities-"))
    res = [p for p in view.query(q)]
    assert len(res) == 151

    # `null` presence filters must agree with the in-memory evaluator on every
    # backend (they used to compile to `value IS true/false`: silently empty on
    # sqlite, a cast error on duckdb)
    q = Query().where(P(name__null=False))
    assert len([p for p in view.query(q)]) == 246
    q = Query().where(P(name__null=True))
    assert len([p for p in view.query(q)]) == 625 - 246
    q = Query().where(P(deathDate__null=True))
    assert len([p for p in view.query(q)]) == 625
    q = Query().where(G(countries__null=False))
    assert len([p for p in view.query(q)]) == 321
    q = Query().where(G(countries__null=True))
    assert len([p for p in view.query(q)]) == 625 - 321
    q = Query().where(M(schema="Payment"), P(amountEur__null=False))
    res = [p for p in view.query(q)]
    assert len(res) == 290
    assert all(r.get("amountEur") for r in res)

    # boolean composition must agree with the in-memory evaluator on every
    # backend: the SQL translation used to OR all property filters into one row
    # predicate (so an AND over two props matched either) and to drop `~`
    q = Query().where(P(name__ilike="agency"))
    assert len([p for p in view.query(q)]) == 23
    q = Query().where(P(name__ilike="agency"), P(jurisdiction="eu"))
    assert len([p for p in view.query(q)]) == 23
    q = Query().where(P(name__ilike="agency"), P(country="eu"))  # no country prop
    assert len([p for p in view.query(q)]) == 0
    q = Query().where(P(name__ilike="bank") | P(name__ilike="agency"))
    assert len([p for p in view.query(q)]) == 30
    q = Query().where(~P(name__ilike="agency"))
    assert len([p for p in view.query(q)]) == 625 - 23
    q = Query().where(
        M(schema="Person") & (P(name__ilike="herren") | G(countries="de"))
    )
    assert len([p for p in view.query(q)]) == 22
    q = Query().where(G(countries="de"), G(names__ilike="herren"))
    assert len([p for p in view.query(q)]) == 1

    # `M(id=...)` addresses the entity, not the statement's own id column
    q = Query().where(M(id="eu-authorities-chafea"))
    assert len([p for p in view.query(q)]) == 1

    # negated / OR-ed schema filters - on the lake backend these must also
    # disable `bucket` partition pruning, which is only sound for positive
    # schema conjuncts
    n_person = len([p for p in view.query(Query().where(M(schema="Person")))])
    assert n_person > 0
    q = Query().where(~M(schema="Person"))
    assert len([p for p in view.query(q)]) == 625 - n_person
    q = Query().where(M(schema="Person") | M(schema="PublicBody"))
    assert len([p for p in view.query(q)]) == n_person + 151

    # an empty negated node matches nothing (it used to compile to TRUE)
    q = Query().where(~M())
    assert len([p for p in view.query(q)]) == 0

    # `notlike` is a real comparator, not a silent fall-through
    q = Query().where(P(name__notlike="xyzzy"))
    assert len([p for p in view.query(q)]) == 246

    # offset-only and empty slices must not be dropped
    q = Query().where(M(dataset="eu_authorities"))
    assert len([p for p in view.query(q[10:])]) == 141
    assert len([p for p in view.query(q[0:0])]) == 0

    # chained same-field filters AND (like the in-memory evaluator); spell
    # alternatives as `__in`
    q = Query().where(M(dataset="eu_authorities")).where(M(dataset="donations"))
    assert len([p for p in view.query(q)]) == 0

    # pop
    # FIXME
    if test_pop:
        statements = store.writer().pop("006dd13b055a6b66947f991ced6c854defe0e626")
        assert len(statements) == 7
        statements = store.writer().pop("006dd13b055a6b66947f991ced6c854defe0e626")
        assert len(statements) == 0

    # origin
    q = Query().where(C(origin="test"))
    res = [p for p in view.query(q)]
    assert len(res) == 0

    return True


@pytest.mark.parametrize("uri", ["sqlite:///{}/facets.db", "duckdb://{}/facets.duckdb"])
def test_store_facet_sort(tmp_path, donations, uri):
    # the SQL cap keeps the top buckets by entity count or by `facet_sort`
    store = get_store(uri.format(tmp_path), dataset="donations")
    with store.writer() as bulk:
        for proxy in donations:
            bulk.add_entity(proxy)
    view = store.default_view()

    def top(q: Query) -> set[str]:
        stmt = view._sql(q).grouped_aggregations(PropRef("beneficiary"), limit=3)
        return {row[2] for row in store._execute(stmt, stream=False)}

    q = Query().aggregate(A(sum=P("amountEur"), by=P("beneficiary")))
    assert top(q) == {  # 126, 53 and 39 payments
        "c326dd8021ee75fe9608f31ecb4e2e7388144102",
        "783d918df9f9178400d6b3386439ab3b3679979c",
        "7202347006660188aab5c1e264c4bee948478fd6",
    }
    assert top(q.order_facets(sum=P("amountEur"))) == {  # the largest sums
        "c326dd8021ee75fe9608f31ecb4e2e7388144102",
        "6d8377d3938b85fa1bfd1985486f0f913c42e224",
        "783d918df9f9178400d6b3386439ab3b3679979c",
    }
    assert top(q.order_facets(sum=P("amountEur"), ascending=True)) == {
        "4b308dc2b128377e63a4bf2e4c1b9fcd59614eee",
        "9e292c150c617eec85e5479c5f039f8441569441",
        "9fbaa5733790781e56eec4998aeacf5093dccbf5",
    }
    # a facet without the metric keeps the count ranking
    by_year = q.aggregate(A(count=M("id"), by=Year()))
    stmt = view._sql(by_year.order_facets(sum=P("amountEur"))).grouped_aggregations(
        Year(), limit=2
    )
    assert {row[2] for row in store._execute(stmt, stream=False)} == {"2008", "2009"}


@pytest.mark.parametrize("uri", ["sqlite:///{}/s.db", "duckdb://{}/s.duckdb"])
def test_store_sql_count_not_in(tmp_path, proxies, uri):
    store = get_store(uri.format(tmp_path))
    with store.writer() as bulk:
        for proxy in proxies:
            bulk.add_entity(proxy)
    view = store.default_view()
    assert view.count() == len(proxies)
    # `not_in` compiles as it applies in memory
    q = Query().where(M(dataset__not_in=["donations"]))
    expected = {e.id for e in q.apply_iter(proxies)}
    assert len(expected) == 151
    assert {e.id for e in view.query(q)} == expected


def test_store_lake_view_filter(tmp_path, donations):
    # the view filter applies to (unioned) aggregations too
    with LakeStore(uri=tmp_path).writer() as bulk:
        for proxy in donations:
            bulk.add_entity(proxy)
    lake = LakeStore(uri=tmp_path, view_filter=TABLE.c.schema == "Payment")
    q = Query().aggregate(A(count=M("id"), by=M("schema")))
    res = lake.default_view().aggregations(q)
    assert res["groups"]["schema"]["count"]["id"] == {"Payment": 290}


def test_store_facet_size(tmp_path, donations):
    # every backend keeps the same top buckets, ties broken by value
    stores = [
        get_store("memory://", dataset="donations"),
        get_store(f"sqlite:///{tmp_path}/f.db", dataset="donations"),
        get_store(f"duckdb://{tmp_path}/f.duckdb", dataset="donations"),
        LakeStore(uri=tmp_path / "lake", dataset="donations"),
    ]
    for store in stores:
        with store.writer() as bulk:
            for proxy in donations:
                bulk.add_entity(proxy)
    counted = Query().where(M(schema="Payment"))
    counted = counted.aggregate(A(count=M("id"), by=P("beneficiary")))
    summed = Query().where(M(schema="Payment"))
    summed = summed.aggregate(A(sum=P("amountEur"), by=P("beneficiary")))
    summed = summed.order_facets(sum=P("amountEur"))
    for q, func, field in (
        (counted, "count", "id"),
        (summed, "sum", "properties.amountEur"),
    ):
        for size in range(1, 12):
            sized = q.facet_size(P("beneficiary"), size)
            kept = [
                set(
                    store.default_view().aggregations(sized)["groups"][
                        "properties.beneficiary"
                    ][func][field]
                )
                for store in stores
            ]
            assert len(kept[0]) == size
            assert all(k == kept[0] for k in kept), (func, size)


@pytest.mark.parametrize("backend", ["memory", "leveldb", "sqlite", "duckdb", "lake"])
def test_store_external(tmp_path, backend):
    # enrichment candidates (`external`) only show in an `external=True` view,
    # whichever way the view is read
    uris = {
        "memory": "memory://",
        "leveldb": f"leveldb://{tmp_path}/level.db",
        "sqlite": f"sqlite:///{tmp_path}/s.db",
        "duckdb": f"duckdb://{tmp_path}/s.duckdb",
    }
    if backend == "lake":
        store = LakeStore(uri=tmp_path / "lake", dataset="d")
    else:
        store = get_store(uris[backend], dataset="d")
    with store.writer() as bulk:
        for value, external in (("a", False), ("b", True)):
            bulk.add_statement(
                Statement(
                    entity_id="e1",
                    prop="name",
                    schema="Person",
                    value=value,
                    dataset="d",
                    external=external,
                )
            )
        bulk.add_statement(
            Statement(
                entity_id="e2",
                prop="name",
                schema="Person",
                value="c",
                dataset="d",
                external=True,
            )
        )
    for external, names, count in ((False, ["a"], 1), (True, ["a", "b", "c"], 2)):
        view = store.view(store.dataset, external=external)
        for q in (None, Query().where(M(schema="Person"))):
            assert sorted(n for e in view.query(q) for n in e.get("name")) == names
        assert view.count() == count, (backend, external)


def test_store_scoped_views(tmp_path):
    # a canonical entity spanning two datasets: the scope selects which
    # *entities* a view surfaces (those with a statement in a scoped dataset),
    # while filters and assembly see the full canonical entity - this is the
    # nomenklatura in-memory view behaviour, and the SQL/Lake compilation must
    # match it, including for `~` / `|` trees and anti-joins
    entities = [
        # e1 exists in ds_a (birthDate) and ds_b (name)
        make_entity(
            {"id": "e1", "schema": "Person", "properties": {"birthDate": ["1980"]}},
            StatementEntity,
            "ds_a",
        ),
        make_entity(
            {"id": "e1", "schema": "Person", "properties": {"name": ["Jane"]}},
            StatementEntity,
            "ds_b",
        ),
        make_entity(
            {"id": "e2", "schema": "Person", "properties": {"name": ["Alice"]}},
            StatementEntity,
            "ds_a",
        ),
        make_entity(
            {"id": "e3", "schema": "Person", "properties": {"name": ["Bob"]}},
            StatementEntity,
            "ds_b",
        ),
        make_entity(
            {"id": "e4", "schema": "Company", "properties": {"name": ["Acme"]}},
            StatementEntity,
            "ds_c",
        ),
    ]

    from followthemoney.dataset.dataset import Dataset as FtmDataset

    def scope(name, *names):
        # a uniquely named scope dataset - `get_scope_dataset` names every
        # scope "default", and followthemoney interns datasets by name, which
        # would clobber the "default" scope other tests rely on
        ds = FtmDataset({"name": name, "datasets": list(names)})
        ds.children = {make_dataset(n) for n in names}
        return ds

    def build(cls, **kwargs):
        store = cls(
            dataset=scope("scope_abc", "ds_a", "ds_b", "ds_c"),
            linker=get_resolver(),
            **kwargs,
        )
        with store.writer() as bulk:
            for e in entities:
                bulk.add_entity(e)
        return store

    stores = [build(MemoryStore)]
    stores.append(build(SQLStore, uri=f"sqlite:///{tmp_path}/scope.db"))
    stores.append(build(LakeStore, uri=tmp_path / "scope-lake"))

    def ids(view, q):
        return {e.id for e in view.query(q)}

    for store in stores:
        view_a = store.view(make_dataset("ds_a"))
        view_ab = store.view(scope("scope_ab", "ds_a", "ds_b"))

        # e1 is in scope via its ds_a fragment; its name (from ds_b) is
        # visible because the canonical entity assembles across datasets
        assert ids(view_a, Query().where(P(name="Jane"))) == {"e1"}
        assert ids(view_a, Query().where(P(name__null=True))) == set()
        res = [e for e in view_a.query(Query().where(P(birthDate__null=False)))]
        assert [e.id for e in res] == ["e1"]
        assert res[0].get("name") == ["Jane"]
        # out-of-scope entities stay invisible, even when they match
        assert ids(view_a, Query().where(P(name="Bob"))) == set()
        assert ids(view_a, Query().where(P(name="Acme"))) == set()
        # negation composes with the scope: entities without a ds_a fragment
        assert ids(view_ab, Query().where(~M(dataset="ds_a"))) == {"e3"}
        # an out-of-scope dataset filter matches nothing (no error)
        assert ids(view_ab, Query().where(M(dataset="ds_c"))) == set()
        assert len([e for e in view_a.query(Query())]) == 2


def test_store_view_spans_store(tmp_path):
    # the default view of a store without a `dataset` holds every dataset, so
    # its scope filters nothing and stays out of the compiled query
    entities = [
        make_entity(
            {"id": "a", "schema": "Person", "properties": {"name": ["Jane"]}},
            StatementEntity,
            "ds_a",
        ),
        make_entity(
            {"id": "b", "schema": "Person", "properties": {"name": ["Joe"]}},
            StatementEntity,
            "ds_b",
        ),
    ]
    stores = [
        SQLStore(uri=f"sqlite:///{tmp_path}/span.db", linker=get_resolver()),
        LakeStore(uri=tmp_path / "span-lake", linker=get_resolver()),
    ]
    q = Query().where(M(schema="Person"))
    for store in stores:
        with store.writer() as bulk:
            for e in entities:
                bulk.add_entity(e)
        view = store.default_view()
        assert view._sql(q).scope is None
        assert {e.id for e in view.query(q)} == {"a", "b"}
        view_a = store.view(make_dataset("ds_a"))
        assert view_a._sql(q).scope == {"ds_a"}
        assert {e.id for e in view_a.query(q)} == {"a"}
    # an explicit `dataset` keeps its scope, other datasets may be stored
    store = SQLStore(
        dataset="ds_a", uri=f"sqlite:///{tmp_path}/span.db", linker=get_resolver()
    )
    view = store.default_view()
    assert view._sql(q).scope == {"ds_a"}
    assert {e.id for e in view.query(q)} == {"a"}


def test_store_memory(proxies):
    assert _run_store_test_implicit(MemoryStore, proxies)
    assert _run_store_test(MemoryStore, proxies)


def test_store_leveldb(tmp_path, proxies):
    path = tmp_path / "level.db"
    assert _run_store_test_implicit(LevelDBStore, proxies, path=path)
    path = tmp_path / "level2.db"
    assert _run_store_test(LevelDBStore, proxies, test_pop=False, path=path)  # FIXME


def test_store_sql_sqlite(tmp_path, proxies):
    uri = f"sqlite:///{tmp_path}/test.db"
    assert _run_store_test_implicit(SQLStore, proxies, uri=uri)

    assert _run_store_test(SQLStore, proxies, test_pop=False, uri=uri)  # FIXME


def test_store_duckdb(tmp_path, proxies):
    uri = f"duckdb://{tmp_path}/test.duckdb"
    assert _run_store_test_implicit(DuckDBStore, proxies, uri=uri)

    assert _run_store_test(DuckDBStore, proxies, test_pop=False, uri=uri)  # FIXME

    # the store uri spells the path right after the scheme; sqlalchemy's own
    # url grammar (host / root slashes) must not change which file is opened
    assert duckdb_parse_uri("duckdb:///tmp/test.duckdb") == "duckdb:////tmp/test.duckdb"
    assert (
        duckdb_parse_uri("duckdb:////tmp/test.duckdb") == "duckdb:////tmp/test.duckdb"
    )
    assert duckdb_parse_uri("duckdb://test.duckdb").endswith(
        f"{Path.cwd()}/test.duckdb"
    )
    assert duckdb_parse_uri("duckdb://") == "duckdb:///:memory:"
    assert duckdb_parse_uri("duckdb://:memory:") == "duckdb:///:memory:"

    # regression: the thread-safe in-memory engine (for the sqlite resolver /
    # lake store, `ftmq.store.base.get_engine`) used to intercept *any*
    # `:memory:` url and hand duckdb sqlite's `check_same_thread` connect arg,
    # which its driver rejects
    store = DuckDBStore(linker=get_resolver(), uri="duckdb://")
    with store.writer() as bulk:
        bulk.add_entity(proxies[0])
    assert [e.id for e in store.iterate()] == [proxies[0].id]


def test_store_lake(tmp_path, proxies):
    assert _run_store_test_implicit(LakeStore, proxies, uri=tmp_path)
    assert _run_store_test(LakeStore, proxies, uri=tmp_path)
    lake = LakeStore(uri=tmp_path)
    lake.writer().optimize(vacuum=True)

    # test source property
    from followthemoney import model

    lake_path = tmp_path / "lake_source_test"
    lake = LakeStore(uri=lake_path)

    e1 = model.make_entity("Person")
    e1.id = "person-1"
    e1.add("name", "John Doe")

    e2 = model.make_entity("Company")
    e2.id = "company-1"
    e2.add("name", "Acme Corp")

    # test source at writer level
    with lake.writer(origin="crawl", source="https://example.com/data.json") as bulk:
        bulk.add_entity(e1)

    # test source at entity level (overrides writer source)
    with lake.writer(origin="crawl", source="https://default.com") as bulk:
        bulk.add_entity(e2, source="https://specific.com/company.json")

    # verify source column exists in data
    # we can't use the store interface here as it returns Statement model which
    # doesn't include that field
    import duckdb

    from ftmq.store.lake import setup_duckdb_storage

    setup_duckdb_storage()
    rel = duckdb.arrow(lake.deltatable.to_pyarrow_dataset())
    df = rel.df()

    person_rows = df[df["entity_id"] == "person-1"]
    assert len(person_rows) > 0
    assert person_rows["source"].iloc[0] == "https://example.com/data.json"

    company_rows = df[df["entity_id"] == "company-1"]
    assert len(company_rows) > 0
    assert company_rows["source"].iloc[0] == "https://specific.com/company.json"


def test_store_lake_fragment(tmp_path):
    from followthemoney.statement import Statement

    from ftmq.store.lake import LakeStatement

    lake = LakeStore(uri=tmp_path / "fragment_lake", dataset="test")
    stmt = Statement(
        entity_id="person-1",
        prop="name",
        schema="Person",
        value="John Doe",
        dataset="test",
        last_seen="2024-01-01T00:00:00",
    )
    with lake.writer(origin="ingest") as bulk:
        bulk.add_statement(LakeStatement.from_statement(stmt, "row-1"))
        # same content under a second fragment: same id, distinct row –
        # the batch keys on dedupe_key, not the bare statement id
        bulk.add_statement(LakeStatement.from_statement(stmt, "row-2"))
        bulk.add_statement(
            stmt.clone(value="Jane Doe")  # plain statement -> empty sentinel
        )

    import duckdb

    df = duckdb.arrow(lake.deltatable.to_pyarrow_dataset()).df()
    assert sorted(df[df["value"] == "John Doe"]["fragment"]) == ["row-1", "row-2"]
    assert list(df[df["value"] == "Jane Doe"]["fragment"]) == [""]

    # pop reads rows back as LakeStatement, preserving fragment
    statements = lake.writer().pop("person-1")
    keys = {s.dedupe_key for s in statements}
    assert len(statements) == 3
    # dedupe_key is `id\torigin\tfragment`
    assert {k.split("\t")[1] for k in keys} == {"ingest"}
    assert {k.split("\t")[2] for k in keys} == {"", "row-1", "row-2"}


def test_store_lake_pop_writer_properties(tmp_path):
    # `pop` rewrites the affected files with the writer properties of their bucket
    def make(id_: str, schema: str, **properties: list[str]) -> StatementEntity:
        data = {"id": id_, "schema": schema, "properties": properties}
        return make_entity(data, StatementEntity, "test")

    def layout(uri: str) -> dict[str, tuple[str, bool, bool]]:
        row_group = pq.ParquetFile(uri).metadata.row_group(0)
        columns = [row_group.column(i) for i in range(row_group.num_columns)]
        return {
            c.path_in_schema: (
                c.compression,
                c.bloom_filter_offset is not None,
                c.has_dictionary_page,
            )
            for c in columns
        }

    def layouts() -> dict[str, tuple[str, dict[str, tuple[str, bool, bool]]]]:
        buckets = {}
        for uri in lake.deltatable.file_uris():
            bucket = uri.split("bucket=")[1].split("/")[0]
            assert bucket not in buckets
            buckets[bucket] = (uri, layout(uri))
        return buckets

    lake = LakeStore(uri=tmp_path, dataset="test")
    with lake.writer() as bulk:
        for i in range(2):
            bulk.add_entity(make(f"p{i}", "Person", name=[f"Jane {i}"]))
            bulk.add_entity(make(f"d{i}", "Document", bodyText=[f"Text {i}"]))
    written = layouts()
    assert set(written) == {"thing", "document"}
    # the buckets differ in the first place
    assert written["thing"][1]["value"] != written["document"][1]["value"]

    assert lake.writer().pop("p0")
    assert lake.writer().pop("d0")
    rewritten = layouts()
    assert set(rewritten) == set(written)
    for bucket, (uri, columns) in rewritten.items():
        assert uri != written[bucket][0]
        assert columns == written[bucket][1]
    assert {e.id for e in lake.iterate()} == {"p1", "d1"}


def test_store_lake_pop_hidden(tmp_path):
    # rows a view filter hides from the returned statements are deleted as well
    entity = make_entity(
        {"id": "j", "schema": "Person", "properties": {"name": ["Jane"]}},
        StatementEntity,
        "test",
    )
    with LakeStore(uri=tmp_path, dataset="test").writer() as bulk:
        bulk.add_entity(entity)
    lake = LakeStore(
        uri=tmp_path, dataset="test", view_filter=TABLE.c.schema == "Payment"
    )
    assert lake.writer().pop("j") == []
    assert list(LakeStore(uri=tmp_path, dataset="test").iterate()) == []


def test_store_lake_origins(tmp_path):
    """The same content under two origins is two rows, not one.

    `origin` is a partition column and the statement id does not hash it, so
    the writer batch must key on it – otherwise one flush keeps only the last
    origin's row and the rest of the provenance is gone.
    """
    from followthemoney.statement import Statement

    lake = LakeStore(uri=tmp_path / "origin_lake", dataset="test")
    stmt = Statement(
        entity_id="person-1",
        prop="name",
        schema="Person",
        value="John Doe",
        dataset="test",
        last_seen="2024-01-01T00:00:00",
    )
    with lake.writer() as bulk:
        bulk.add_statement(stmt.clone(origin="crawl"))
        bulk.add_statement(stmt.clone(origin="enrich"))

    import duckdb

    df = duckdb.arrow(lake.deltatable.to_pyarrow_dataset()).df()
    rows = df[df["value"] == "John Doe"]
    assert sorted(rows["origin"]) == ["crawl", "enrich"]
    assert len(set(rows["id"])) == 1  # same content, same statement id


def test_store_lake_s3_secret(tmp_path, monkeypatch):
    """The s3 secret lives on the store's own connection.

    DuckDB secrets are scoped to a database instance, so one created on the
    default connection is invisible to the store, and `delta_scan` on s3 falls
    back to the default credential chain (an IMDS timeout outside of aws).
    """
    uri = tmp_path / "secret_lake"
    # write before patching the settings, so the cached `storage_options()`
    # never sees the fake credentials
    with LakeStore(uri=uri, dataset="test").writer() as bulk:
        bulk.add_entity(
            make_entity(
                {"id": "j", "schema": "Person", "properties": {"name": ["Jane"]}},
                StatementEntity,
                "test",
            )
        )

    def secret_string(con: duckdb.DuckDBPyConnection) -> str:
        sql = "SELECT secret_string FROM duckdb_secrets() WHERE type = 's3'"
        ((secret,),) = con.sql(sql).fetchall()
        return secret

    def configure(**env: str) -> None:
        for key in (
            "AWS_ENDPOINT_URL",
            "FSSPEC_S3_ENDPOINT_URL",
            "AWS_REGION",
            "AWS_DEFAULT_REGION",
        ):
            monkeypatch.delenv(key, raising=False)
        for key, value in env.items():
            monkeypatch.setenv(key, value)
        monkeypatch.setattr(
            "ftmq.store.lake.storage_settings", StorageSettings(_env_file=None)
        )

    configure(
        AWS_ACCESS_KEY_ID="o'key",
        AWS_SECRET_ACCESS_KEY="it's secret",
        AWS_ENDPOINT_URL="http://localhost:9000",
        AWS_REGION="eu-central-1",
    )
    store = LakeStore(uri=uri, dataset="test")
    secret = secret_string(store._duckdb)
    assert "key_id=o'key" in secret
    assert "endpoint=localhost:9000" in secret
    assert "url_style=path" in secret
    assert "use_ssl=false" in secret
    assert "region=eu-central-1" in secret
    with store.cursor() as cur:
        assert secret_string(cur) == secret
    assert [e.id for e in store.iterate()] == ["j"]

    # aws: no custom endpoint, so no endpoint, url style or ssl override
    configure(AWS_ACCESS_KEY_ID="key", AWS_SECRET_ACCESS_KEY="secret")
    secret = secret_string(LakeStore(uri=uri, dataset="test")._duckdb)
    assert "endpoint" not in secret
    assert "url_style" not in secret
    assert "use_ssl" not in secret
    assert "region" not in secret

    # backwards compatible: without a connection, the default one
    con = duckdb.default_connection()
    setup_duckdb_storage()
    try:
        assert "key_id=key" in secret_string(con)
    finally:
        con.execute("DROP SECRET secret")


def test_store_lake_duckdb_settings(tmp_path, monkeypatch):
    uri = tmp_path / "duckdb_lake"
    with LakeStore(uri=uri, dataset="test").writer() as bulk:
        bulk.add_entity(
            make_entity(
                {"id": "j", "schema": "Person", "properties": {"name": ["Jane"]}},
                StatementEntity,
                "test",
            )
        )
    sql = "SELECT current_setting('threads'), current_setting('memory_limit')"
    monkeypatch.setenv("FTMQ_DUCKDB_THREADS", "1")
    monkeypatch.setenv("FTMQ_DUCKDB_MEMORY_LIMIT", "512MB")
    store = LakeStore(uri=uri, dataset="test")
    assert store._duckdb.sql(sql).fetchone() == (1, "488.2 MiB")
    with store.cursor() as cur:
        assert cur.sql(sql).fetchone() == (1, "488.2 MiB")
    # the store's own config wins
    store = LakeStore(uri=uri, dataset="test", duckdb_config={"threads": "2"})
    assert store._duckdb.sql(sql).fetchone() == (2, "488.2 MiB")


def test_store_lake_statements_to_table():
    """The columnar packer produces exactly what `pack_statement` describes."""
    from ftmq.store.lake import (
        ARROW_SCHEMA,
        LakeStatement,
        pack_statement,
        statements_to_table,
    )

    stmt = LakeStatement(
        entity_id="person-1",
        prop="name",
        schema="Person",
        value="John Doe",
        dataset="test",
        lang="eng",
        origin="crawl",
        first_seen="2024-01-01T00:00:00",
        last_seen="2024-01-02T00:00:00+02:00",
        fragment="row-1",
    )
    stmt.canonical_id = "canon-1"
    table = statements_to_table([stmt])
    assert table.schema.equals(ARROW_SCHEMA)

    (packed,) = table.to_pylist()
    expected = pack_statement(stmt)
    for field in ARROW_SCHEMA.names:
        if field == "source":  # writers set that column themselves
            assert packed[field] is None
        else:
            assert packed[field] == expected[field], field

    # timestamps land as aware UTC, parsed from whatever the producer wrote
    assert packed["first_seen"].tzinfo is not None
    assert packed["last_seen"].hour == 22  # +02:00 converted to UTC

    # empty input still carries the schema
    assert statements_to_table([]).schema.equals(ARROW_SCHEMA)


def test_store_init(tmp_path):
    store = get_store()
    assert isinstance(store, SQLStore)
    store = get_store("memory:///")
    assert isinstance(store, MemoryStore)
    path = tmp_path / "level.db"
    store = get_store(f"leveldb://{path}")
    assert isinstance(store, LevelDBStore)
    store = get_store("sqlite:///:memory:")
    assert isinstance(store, SQLStore)
    store = get_store(f"duckdb://{tmp_path}/test.duckdb")
    assert isinstance(store, DuckDBStore)
    store = get_store(dataset="test_dataset")
    assert store.dataset.name == "test_dataset"
    store = get_store(f"lake+{tmp_path}")
    assert isinstance(store, LakeStore)


def test_store_fragments_to_lake(tmp_path):
    fragments = get_fragments("test", database_uri="sqlite:///:memory:")
    lake = get_store(f"lake+{tmp_path}")
    f1 = EntityProxy.from_dict(
        {"id": "1", "schema": "LegalEntity", "properties": {"name": ["Jane Doe"]}}
    )
    f2 = EntityProxy.from_dict(
        {"id": "1", "schema": "Person", "properties": {"birthDate": ["2016-04-03"]}}
    )
    f3 = EntityProxy.from_dict(
        {"id": "2", "schema": "Organization", "properties": {"name": ["DARC"]}}
    )
    fragments.put(f1, origin="source1")
    fragments.put(f2, origin="source2")
    fragments.put(f3)
    origins = set()
    schemata = set()
    ids = set()
    for stmt in fragments.statements():
        origins.add(stmt.origin)
        schemata.add(stmt.schema)
        ids.add(stmt.entity_id)
        assert stmt.last_seen is not None
    assert origins == {None, "source1", "source2"}
    assert schemata == {"LegalEntity", "Person", "Organization"}
    assert ids == {"1", "2"}

    with lake.writer(origin="ingest") as bulk:
        for stmt in fragments.statements():
            bulk.add_statement(stmt)
    entities = list(lake.iterate())
    assert len(entities) == 2
    assert lake.get_origins() == {"ingest", "source1", "source2"}


def _numeric_fixture() -> list[StatementEntity]:
    """Payments whose amounts arrive display-formatted, as followthemoney's
    `number` type stores them verbatim (it neither normalizes nor rejects)."""
    return [
        make_entity(
            {
                "id": f"pay-{i}",
                "schema": "Payment",
                "properties": {"amountEur": [raw], "date": ["2023-01-01"]},
            },
            StatementEntity,
            "numbers",
        )
        for i, raw in enumerate(["1,000.50", "2000", "3,000,000.00", "1,500"])
    ]


def test_store_writer_casts_types():
    # a store writer normalizes statement values on the way in, so the read
    # side can assume the canonical format of the property type
    proxy = _numeric_fixture()[0]
    store = MemoryStore(dataset="numbers", linker=get_resolver())
    with store.writer() as bulk:
        bulk.add_entity(proxy)
    entity = list(store.iterate())[0]
    assert entity.get("amountEur") == ["1000.50"]
    # the raw value survives as the source value
    amounts = [s for s in entity.statements if s.prop == "amountEur"]
    assert [s.original_value for s in amounts] == ["1,000.50"]

    # opt out for a store that gets its values normalized elsewhere
    store = MemoryStore(dataset="numbers", linker=get_resolver(), cast_types=False)
    with store.writer() as bulk:
        bulk.add_entity(proxy)
    assert list(store.iterate())[0].get("amountEur") == ["1,000.50"]


def test_store_facet_filter(tmp_path, donations):
    # every backend keeps the same passing buckets, totals and pages
    stores = [
        get_store("memory://", dataset="donations"),
        get_store(f"sqlite:///{tmp_path}/f.db", dataset="donations"),
        get_store(f"duckdb://{tmp_path}/f.duckdb", dataset="donations"),
        LakeStore(uri=tmp_path / "lake", dataset="donations"),
    ]
    for store in stores:
        with store.writer() as bulk:
            for proxy in donations:
                bulk.add_entity(proxy)
    field, metric = "properties.beneficiary", "properties.amountEur"
    q = Query().where(M(schema="Payment"))
    q = q.aggregate(A(sum=P("amountEur"), by=P("beneficiary")))
    q = q.order_facets(sum=P("amountEur")).facet_size(P("beneficiary"), 100)
    sums = stores[0].default_view().aggregations(q)["groups"][field]["sum"][metric]
    # a bound midway between two bucket values, so float and NUMERIC sums agree
    ranked = sorted(sums.values())
    bound = round((ranked[3] + ranked[4]) / 2, 2)
    expected = {g for g, v in sums.items() if v >= bound}
    assert len(expected) == 7
    filtered = q.facet_filter(sum=P("amountEur"), gte=bound)

    def buckets(store: Store, q: Query) -> set[str]:
        res = store.default_view().aggregations(q).get("groups", {})
        return set(res.get(field, {}).get("sum", {}).get(metric, {}))

    for store in stores:
        res = store.default_view().aggregations(filtered)
        assert set(res["groups"][field]["sum"][metric]) == expected, store
        assert res["totals"] == {field: 7}, store
    page = filtered.facet_size(P("beneficiary"), 3)
    pages = [
        [
            buckets(store, page.facet_offset(P("beneficiary"), offset))
            for offset in (0, 3, 6, 9)
        ]
        for store in stores
    ]
    assert [len(p) for p in pages[0]] == [3, 3, 1, 0]
    assert set().union(*pages[0]) == expected
    assert all(p == pages[0] for p in pages)

    # the lake's view filter doesn't break the total
    lake = LakeStore(uri=tmp_path / "lake", view_filter=TABLE.c.schema == "Payment")
    assert lake.default_view().aggregations(filtered)["totals"] == {field: 7}


def test_store_numeric_aggregation_agrees_with_memory(tmp_path):
    # the sql backends cast `value` to NUMERIC, so they agree with the
    # in-memory evaluator (which reads through `registry.number.to_number`)
    # only for values in the canonical format - which is what every store
    # writer casts them into on the way in (see `ftmq.statements`)
    entities = _numeric_fixture()
    scope = get_scope_dataset("numbers")
    q = (
        Query()
        .where(M(schema="Payment"))
        .aggregate(
            A(
                sum=P("amountEur"),
                min=P("amountEur"),
                max=P("amountEur"),
                count=M("id"),
            )
        )
    )

    expected = {"sum": 3004500.5, "min": 1000.5, "max": 3000000.0}
    stores: dict[str, Store] = {
        "memory": MemoryStore(dataset=scope, linker=get_resolver()),
        "sqlite": SQLStore(
            dataset=scope, linker=get_resolver(), uri=f"sqlite:///{tmp_path}/num.db"
        ),
        "duckdb": DuckDBStore(
            dataset=scope, linker=get_resolver(), uri=f"duckdb://{tmp_path}/num.duckdb"
        ),
        "lake": LakeStore(dataset=scope, linker=get_resolver(), uri=tmp_path / "lake"),
    }
    for name, store in stores.items():
        with store.writer() as bulk:
            for proxy in entities:
                bulk.add_entity(proxy)
        res = store.default_view().aggregations(q)
        for func, value in expected.items():
            assert res[func]["properties.amountEur"] == value, (name, func)
        # the meta field counts entities, not the `value` of a `prop = "id"`
        # row - which is the *unresolved* id, i.e. referents
        assert res["count"]["id"] == len(entities) == store.default_view().count(q)


def test_store_year_of_one_property(tmp_path):
    # `Year()` counts a payment in the year of each of its dates, `Year(P("date"))`
    # only in that of its `date`, whatever the precision of the value
    def payment(i: int, amount: str, **dates: str) -> StatementEntity:
        properties = {"amountEur": [amount], **{k: v.split() for k, v in dates.items()}}
        return make_entity(
            {"id": f"pay-{i}", "schema": "Payment", "properties": properties},
            StatementEntity,
            "years",
        )

    entities = [
        payment(1, "100", date="2023", startDate="2021-01-01", endDate="2025-12-31"),
        payment(2, "10", date="2023-04-26"),
        payment(3, "1", date="2024-01-02", startDate="2023-01-01"),
        payment(4, "1000"),
        # two dates of one year are still one payment of that year
        payment(5, "7", date="2026-01-01 2026-06-01", endDate="2026-12-31"),
    ]
    q = (
        Query()
        .where(M(schema="Payment"))
        .aggregate(A(sum=P("amountEur"), by=[Year(), Year(P("date"))]))
    )
    scope = get_scope_dataset("years")
    stores: dict[str, Store] = {
        "memory": MemoryStore(dataset=scope, linker=get_resolver()),
        "sqlite": SQLStore(
            dataset=scope, linker=get_resolver(), uri=f"sqlite:///{tmp_path}/y.db"
        ),
        "duckdb": DuckDBStore(
            dataset=scope, linker=get_resolver(), uri=f"duckdb://{tmp_path}/y.duckdb"
        ),
        "lake": LakeStore(dataset=scope, linker=get_resolver(), uri=tmp_path / "lake"),
    }
    for name, store in stores.items():
        with store.writer() as bulk:
            for proxy in entities:
                bulk.add_entity(proxy)
        groups = store.default_view().aggregations(q)["groups"]
        by_date = groups["year.properties.date"]["sum"]["properties.amountEur"]
        assert by_date == {"2023": 110, "2024": 1, "2026": 7}, name
        by_any = groups["year"]["sum"]["properties.amountEur"]
        assert by_any == {
            "2021": 100,
            "2023": 111,
            "2024": 1,
            "2025": 100,
            "2026": 7,
        }, name


def test_store_aggregation_value_types(tmp_path, donations):
    # a text metric next to numeric ones: the sql backends union the specs of a
    # query, and still answer a number as a number, a count as an int
    by = Year(P("date"))
    q = (
        Query()
        .where(M(schema="Payment"))
        .aggregate(A(max=P("date"), sum=P("amountEur"), count=M("id"), by=by))
        .facet_size(by, 2)
    )
    stores: dict[str, Store] = {
        "memory": get_store("memory://"),
        "sqlite": get_store(f"sqlite:///{tmp_path}/t.db"),
        "duckdb": get_store(f"duckdb://{tmp_path}/t.duckdb"),
        "lake": LakeStore(uri=tmp_path / "lake"),
    }
    for name, store in stores.items():
        with store.writer() as bulk:
            for proxy in donations:
                bulk.add_entity(proxy)
        res = store.default_view().aggregations(q)
        groups = res["groups"][by.wire]
        assert res["max"] == {"properties.date": "2011-12-29"}, name
        assert groups["max"]["properties.date"] == {
            "2008": "2008-12-31",
            "2009": "2009-12-28",
        }, name
        sums = {"all": res["sum"]["properties.amountEur"]}
        sums.update(groups["sum"]["properties.amountEur"])
        assert sums == {"all": 40589689.15, "2008": 6002766, "2009": 6451130}, name
        assert all(type(v) is float for v in sums.values()), name
        counts = {"all": res["count"]["id"], **groups["count"]["id"]}
        assert counts == {"all": 290, "2008": 49, "2009": 46}, name
        assert all(type(v) is int for v in counts.values()), name


def test_store_numeric_aggregation_skips_non_numeric(tmp_path):
    # a value that isn't a number at all (an unmigrated store, or one written
    # with `cast_types=False`) must not fail the aggregation: the sql backends
    # read it as NULL, so it drops out the way it does in memory, where
    # `registry.number.to_number` returns None
    entities = [
        make_entity(
            {
                "id": f"pay-{i}",
                "schema": "Payment",
                "properties": {"amountEur": [raw]},
            },
            StatementEntity,
            "numbers",
        )
        for i, raw in enumerate(["1000.50", "n/a", "2000", "unknown"])
    ]
    scope = get_scope_dataset("numbers")
    q = (
        Query()
        .where(M(schema="Payment"))
        .aggregate(A(sum=P("amountEur"), min=P("amountEur"), max=P("amountEur")))
    )
    expected = {"sum": 3000.5, "min": 1000.5, "max": 2000.0}
    stores: dict[str, Store] = {
        "memory": MemoryStore(dataset=scope, linker=get_resolver(), cast_types=False),
        "sqlite": SQLStore(
            dataset=scope,
            linker=get_resolver(),
            uri=f"sqlite:///{tmp_path}/nan.db",
            cast_types=False,
        ),
        "duckdb": DuckDBStore(
            dataset=scope,
            linker=get_resolver(),
            uri=f"duckdb://{tmp_path}/nan.duckdb",
            cast_types=False,
        ),
        "lake": LakeStore(
            dataset=scope,
            linker=get_resolver(),
            uri=tmp_path / "lake",
            cast_types=False,
        ),
    }
    for name, store in stores.items():
        with store.writer() as bulk:
            for proxy in entities:
                bulk.add_entity(proxy)
        res = store.default_view().aggregations(q)
        for func, value in expected.items():
            assert res[func]["properties.amountEur"] == value, (name, func)
        # a bucket whose sum is NULL fails any facet filter
        by_id = q.aggregate(A(sum=P("amountEur"), by=M("id")))
        res = store.default_view().aggregations(
            by_id.facet_filter(sum=P("amountEur"), gte=0)
        )
        assert set(res["groups"]["id"]["sum"]["properties.amountEur"]) == {
            "pay-0",
            "pay-2",
        }, name
        assert res["totals"] == {"id": 2}, name


def test_store_facet_sort_without_metric(tmp_path):
    # a bucket without the facet sort metric ranks last on every backend, so
    # the pages of a facet add up to its total
    rows = [
        ("b1", {"amountEur": ["100"], "purpose": ["x"]}),
        ("b1", {"amountEur": ["50"], "purpose": ["y"]}),
        ("b2", {"amountEur": ["300"], "purpose": ["x"]}),
        ("b3", {"amountEur": ["20"]}),
        ("b4", {"amountEur": ["n/a"]}),
        ("b5", {}),
    ]
    entities = [
        make_entity(
            {
                "id": f"pay-{i}",
                "schema": "Payment",
                "properties": {"beneficiary": [beneficiary], **props},
            },
            StatementEntity,
            "numbers",
        )
        for i, (beneficiary, props) in enumerate(rows)
    ]
    scope = get_scope_dataset("numbers")
    kwargs = {"dataset": scope, "linker": get_resolver(), "cast_types": False}
    stores: dict[str, Store] = {
        "memory": MemoryStore(**kwargs),
        "sqlite": SQLStore(uri=f"sqlite:///{tmp_path}/rank.db", **kwargs),
        "duckdb": DuckDBStore(uri=f"duckdb://{tmp_path}/rank.duckdb", **kwargs),
        "lake": LakeStore(uri=tmp_path / "lake", **kwargs),
    }
    field = "properties.beneficiary"
    q = Query().where(M(schema="Payment"))
    q = q.aggregate(
        A(sum=P("amountEur"), count=[M("id"), P("purpose")], by=P("beneficiary"))
    ).facet_size(P("beneficiary"), 2)
    by_sum = q.order_facets(sum=P("amountEur"))
    rankings = {
        by_sum: [{"b2", "b1"}, {"b3", "b4"}, {"b5"}],
        q.order_facets(sum=P("amountEur"), ascending=True): [
            {"b3", "b1"},
            {"b2", "b4"},
            {"b5"},
        ],
        # the buckets without a counted value are not the smallest ones
        q.order_facets(count=P("purpose"), ascending=True): [
            {"b2", "b1"},
            {"b3", "b4"},
            {"b5"},
        ],
    }
    for name, store in stores.items():
        with store.writer() as bulk:
            for proxy in entities:
                bulk.add_entity(proxy)
        view = store.default_view()
        for ranked, expected in rankings.items():
            pages = [
                view.aggregations(ranked.facet_offset(P("beneficiary"), offset))
                for offset in (0, 2, 4)
            ]
            buckets = [set(p["groups"][field]["count"]["id"]) for p in pages]
            assert buckets == expected, (name, ranked.facet_sort.wire)
        res = view.aggregations(by_sum.facet_filter(count=M("id"), gte=1))
        assert res["totals"] == {field: 5}, name


def test_store_default_dataset_name_resolves(tmp_path):
    # regression: an implicit scope over a dataset literally named "default"
    # collapsed to an empty `leaf_names`, so `get_entity` filtered on
    # `dataset IN ()` and every entity 404'd while list queries still worked
    entity = make_entity(
        {"id": "e1", "schema": "Company", "properties": {"name": ["Acme"]}},
        StatementEntity,
        "default",
    )
    for cls, kwargs in (
        (MemoryStore, {}),
        (SQLStore, {"uri": f"sqlite:///{tmp_path}/default.db"}),
        (DuckDBStore, {"uri": f"duckdb://{tmp_path}/default.duckdb"}),
        (LakeStore, {"uri": tmp_path / "default_lake"}),
    ):
        store = cls(linker=get_resolver(), **kwargs)
        with store.writer() as bulk:
            bulk.add_entity(entity)
        assert store.scope.leaf_names == {"default"}
        view = store.default_view()
        assert [e.id for e in view.query(Query())] == ["e1"]
        # the detail path has to resolve what the list path returned
        assert view.get_entity("e1") is not None


def test_store_select_projection(tmp_path, eu_authorities):
    """`Query.select` narrows the properties read back, identically on a
    statement backend (a `prop` pushdown) and in memory (a post-assembly
    prune) - and never drops a matching entity."""
    scope = get_scope_dataset("eu_authorities")
    entities = [e for e in eu_authorities if e.schema.name == "PublicBody"]
    # an entity holding none of the selected properties: it still has to come
    # back (its `id` statement is always read), just without properties
    entities.append(
        make_entity(
            {
                "id": "bare",
                "schema": "PublicBody",
                "datasets": ["eu_authorities"],
                "properties": {"description": ["nothing selected here"]},
            },
            StatementEntity,
            scope,
        )
    )

    base = Query().where(M(schema="PublicBody"))
    selected = base.select(P("name"), G("countries"))

    def read(store: Store) -> dict[str, dict]:
        with store.writer() as bulk:
            for proxy in entities:
                bulk.add_entity(proxy)
        view = store.view(scope)
        assert sorted(e.id for e in view.query(base)) == sorted(
            e.id for e in view.query(selected)
        ), "a projection must not change which entities match"
        return {e.id: e.properties for e in view.query(selected)}

    memory = read(MemoryStore(dataset=scope, linker=get_resolver()))
    sql = read(
        SQLStore(
            dataset=scope, linker=get_resolver(), uri=f"sqlite:///{tmp_path}/sel.db"
        )
    )
    assert memory == sql

    # only the selected property and the country-typed ones survive
    assert {p for props in sql.values() for p in props} == {"name", "jurisdiction"}
    assert sql["bare"] == {}
    assert any(props.get("name") for props in sql.values())

    # aggregations read the full entity, so a projection cannot change them
    agg = base.aggregate(A(count=M("id"), by=G("countries")))
    store = SQLStore(
        dataset=scope, linker=get_resolver(), uri=f"sqlite:///{tmp_path}/sel.db"
    )
    view = store.view(scope)
    assert view.aggregations(agg) == view.aggregations(
        agg.select(P("name"))
    ), "a projection must not change aggregations"


def test_store_linker(tmp_path: Path):
    """Merge decisions load from a sql resolver table or from an edge dump."""
    uri = f"sqlite:///{tmp_path}/resolver.db"
    dump = tmp_path / "resolver.ijson"
    with Session(get_engine(uri)) as session:
        resolver = Resolver[StatementEntity](session, create=True)
        canonical = str(resolver.decide("a-1", "b-1", Judgement.POSITIVE, user="test"))
        resolver.decide("a-1", "c-1", Judgement.NEGATIVE, user="test")
        resolver.dump(dump)

    # a resolver only resolves once its judgements are indexed
    assert get_resolver(uri).get_canonical("a-1") == canonical

    for source in (uri, dump):
        linker = get_linker(source)
        assert linker.get_canonical("a-1") == canonical
        assert linker.get_canonical("b-1") == canonical
        assert linker.get_referents(canonical) == {"a-1", "b-1"}
        # only positive judgements merge
        assert linker.get_canonical("c-1") == "c-1"
        assert linker.get_canonical("unknown") == "unknown"

    # it reaches the store the entities are read through
    store = get_store(f"sqlite:///{tmp_path}/store.db", linker=get_linker(dump))
    assert store.linker.get_canonical("a-1") == canonical


def test_store_merged_entities(tmp_path: Path):
    """A merged cluster reads back as one entity, not one per referent."""
    dump = tmp_path / "merged.ijson"
    with Session(get_engine(f"sqlite:///{tmp_path}/merged-resolver.db")) as session:
        resolver = Resolver[StatementEntity](session, create=True)
        canonical = str(
            resolver.decide("left-1", "right-1", Judgement.POSITIVE, user="test")
        )
        resolver.dump(dump)
    linker = get_linker(dump)

    dataset = make_dataset("merged")
    proxies = [
        make_entity(
            {
                "id": "left-1",
                "schema": "Person",
                "properties": {"name": ["Jane Doe"], "country": ["de"]},
            },
            StatementEntity,
            dataset,
        ),
        make_entity(
            {"id": "right-1", "schema": "Person", "properties": {"name": ["J. Doe"]}},
            StatementEntity,
            dataset,
        ),
    ]
    stores = {
        "sql": SQLStore(
            dataset=dataset, linker=linker, uri=f"sqlite:///{tmp_path}/merged.db"
        ),
        "duckdb": DuckDBStore(
            dataset=dataset, linker=linker, uri=f"duckdb://{tmp_path}/merged.duckdb"
        ),
    }
    for name, store in stores.items():
        with store.writer() as bulk:
            for proxy in proxies:
                bulk.add_entity(proxy)
        view = store.default_view()

        entity = view.get_entity(canonical)
        assert entity is not None, name
        assert entity.id == canonical, name
        assert sorted(entity.get("name")) == ["J. Doe", "Jane Doe"], name
        assert entity.extra_referents == {"left-1", "right-1"}, name

        # both the unfiltered stream and a compiled query see the whole cluster
        for entities in (
            list(view.query()),
            list(view.query(Query().where(P(name="Jane Doe")))),
        ):
            assert len(entities) == 1, name
            assert sorted(entities[0].get("name")) == ["J. Doe", "Jane Doe"], name
        assert view.count(Query().where(P(name="Jane Doe"))) == 1, name


def test_store_statements(tmp_path: Path):
    """The raw statement dump is the stored rows, not reassembled entities."""
    dataset = make_dataset("dump")
    other = make_dataset("dump2")
    proxies = [
        make_entity(
            {
                "id": "d-1",
                "schema": "Person",
                "properties": {"name": ["Jane Doe"], "country": ["de"]},
            },
            StatementEntity,
            dataset,
        ),
        make_entity(
            {"id": "d-2", "schema": "Address", "properties": {"full": ["Berlin"]}},
            StatementEntity,
            other,
        ),
    ]
    scope = get_scope_dataset("dump", "dump2")
    stores = {
        "sql": SQLStore(
            dataset=scope, linker=get_resolver(), uri=f"sqlite:///{tmp_path}/dump.db"
        ),
        "duckdb": DuckDBStore(
            dataset=scope, linker=get_resolver(), uri=f"duckdb://{tmp_path}/dump.duckdb"
        ),
        "lake": LakeStore(
            dataset=scope, linker=get_resolver(), uri=tmp_path / "dump-lake"
        ),
    }
    written = {s.id for p in proxies for s in p.statements}
    for name, store in stores.items():
        with store.writer() as bulk:
            for proxy in proxies:
                bulk.add_entity(proxy)

        statements = list(store.statements())
        # the ids come back exactly as written - assembling an entity would
        # synthesize its own `id` statement and regenerate cloned ones
        assert {s.id for s in statements} == written, name
        assert {s.prop for s in statements} >= {"id", "name", "country", "full"}, name
        assert len(statements) > len(list(store.iterate())), name

        # scoped to one dataset
        assert {s.dataset for s in store.statements("dump")} == {"dump"}, name
        assert {s.entity_id for s in store.statements("dump2")} == {"d-2"}, name

    # only the sql family can dump statements
    with pytest.raises(NotImplementedError):
        list(MemoryStore(dataset=dataset, linker=get_resolver()).statements())


def test_store_preserving_linker():
    """The linker echoes a statement's own canonical id, and nothing else."""
    linker = PreservingLinker()
    assert linker.get_canonical("a-1") == "a-1"

    stmt = Statement(
        entity_id="a-1",
        prop="name",
        schema="Person",
        value="Jane",
        dataset="d",
        canonical_id="NK-1",
    )
    linker.preserve(stmt)
    assert linker.get_canonical("a-1") == "NK-1"
    # an entity-typed *value* is resolved through the same linker (the memory
    # and leveldb writers do this for their inverted index) and must not be
    # answered with the subject's canonical id
    assert linker.get_canonical("b-9") == "b-9"

    assert get_preserving_linker() is get_preserving_linker()


@pytest.mark.parametrize("backend", ["memory", "sqlite", "duckdb", "lake"])
def test_store_numeric_bounds(tmp_path, backend):
    """Bounds on a numeric property compare numbers, in memory and in every store."""
    values = {
        "fileSize": ["5", "20", "99", "100", "1000", "12345", "-3", "n/a", "nan"],
        "area": ["52.12345", "52.12349", "2000000000000000"],
    }
    schemata = {"fileSize": "Document", "area": "RealEstate"}
    data = [(v, prop, [v]) for prop, vs in values.items() for v in vs]
    # neither value is inside 100..1000
    data.append(("multi", "fileSize", ["7", "5000"]))
    entities = [
        make_entity(
            {"id": id_, "schema": schemata[prop], "properties": {prop: vs}},
            StatementEntity,
            "bounds",
        )
        for id_, prop, vs in data
    ]
    uris = {
        "memory": "memory://",
        "sqlite": f"sqlite:///{tmp_path}/bounds.db",
        "duckdb": f"duckdb://{tmp_path}/bounds.duckdb",
        "lake": f"lake+{tmp_path}/lake",
    }
    store = get_store(uris[backend], dataset="bounds")
    with store.writer() as bulk:
        for entity in entities:
            bulk.add_entity(entity)
    view = store.default_view()

    def ids(q: Query) -> set[str]:
        res = {e.id for e in view.query(q)}
        assert res == {e.id for e in entities if q.apply(e)}
        assert view.count(q) == len(res)
        return res

    large = {"100", "1000", "12345", "multi"}
    assert ids(Query().where(P(fileSize__gte=100))) == large
    assert ids(Query.from_rql("ge(properties.fileSize,100)")) == large
    assert ids(Query().where(P(fileSize__gt=100))) == large - {"100"}
    assert ids(Query().where(P(fileSize__lt="5.5"))) == {"5", "-3"}
    window = Query().where(P(fileSize__gte=100), P(fileSize__lte=1000))
    assert ids(window) == {"100", "1000"}
    # float precision, not duckdb's DECIMAL(18,3)
    precise = Query().where(P(area__gt=52.12345))
    assert ids(precise) == {"52.12349", "2000000000000000"}
