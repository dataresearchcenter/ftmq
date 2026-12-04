from dataclasses import replace

import pytest
from anystore.model import StoreModel
from followthemoney import StatementEntity

from ftmq.query import Query
from tests.conftest import FIXTURES_PATH

pytest.importorskip("fastapi")

ADDRESS_ID = "97149caa3aef14e2be5ae6b3974c6882e7536d88"
METALL_ID = "62ad0fe6f56dbbf6fee57ce3da76e88c437024d5"
A29WP_ID = "eu-authorities-a29wp"
ACER_ID = "eu-authorities-acer"
GONE_ID = "eu-authorities-gone"


def test_api_index(api_client):
    res = api_client.get("/")
    assert res.status_code == 200


def test_api_catalog(api_client):
    res = api_client.get("/catalog")
    assert res.status_code == 200
    data = res.json()
    assert len(data["datasets"]) == 2

    res = api_client.get("/catalog/eu_authorities")
    assert res.status_code == 200
    data = res.json()
    assert data["name"] == "eu_authorities"
    assert data["entity_count"] == 151

    # unknown dataset fails the Literal validation
    res = api_client.get("/catalog/not_existent")
    assert res.status_code == 422


def test_api_entities(api_client):
    res = api_client.get("/entities")
    assert res.status_code == 200
    data = res.json()
    assert data["status"] == "ok"
    assert data["total"] == 625
    assert data["total_type"] == "eq"
    assert len(data["results"]) == 100

    res = api_client.get("/entities?filter:dataset=donations")
    assert res.json()["total"] == 474
    res = api_client.get("/entities?filter:dataset=eu_authorities")
    assert res.json()["total"] == 151
    res = api_client.get(
        "/entities?filter:dataset=donations&filter:dataset=eu_authorities"
    )
    assert res.json()["total"] == 625

    res = api_client.get("/entities?filter:dataset=eu_authorities&stats=1")
    data = res.json()
    assert data["stats"]["entity_count"] == 151

    # unknown dataset -> 422
    res = api_client.get("/entities?filter:dataset=not_existent")
    assert res.status_code == 422
    # invalid property -> 400
    res = api_client.get("/entities?filter:properties.foo=bar")
    assert res.status_code == 400
    # a sort field is spelled `properties.<name>`, as a filter field is
    res = api_client.get("/entities?sort=name:desc")
    assert res.status_code == 400


def test_api_entities_filtered(api_client):
    url = (
        "/entities?filter:properties.jurisdiction=eu"
        "&sort=properties.name:desc&dehydrate=true"
    )
    res = api_client.get(url)
    data = res.json()
    assert data["total"] == 151
    entity = data["results"][0]
    assert entity["id"].startswith("eu-authorities-")
    # dehydrated: no jurisdiction property
    assert "jurisdiction" not in entity["properties"]
    assert entity["datasets"] == ["eu_authorities"]
    # wire format: no `dataset` key
    assert "dataset" not in entity

    # `exclude:` keeps entities without the property
    res = api_client.get(
        "/entities?filter:dataset=eu_authorities&exclude:properties.jurisdiction=eu"
    )
    assert res.json()["total"] == 0
    # 56 companies, 52 of them in `de` and one without any country
    res = api_client.get("/entities?filter:schema=Company")
    assert res.json()["total"] == 56
    res = api_client.get(
        "/entities?filter:schema=Company&exclude:properties.country=de"
    )
    assert res.json()["total"] == 4

    res = api_client.get(
        "/entities?filter:schema=Payment&filter:gte:properties.date=2010"
    )
    assert res.json()["total"] == 49

    res = api_client.get(
        "/entities?filter:ilike:properties.name=metall&filter:schema=Organization"
    )
    assert res.json()["total"] == 3

    res = api_client.get("/entities?filter:startswith:canonical_id=eu-authorities-")
    assert res.json()["total"] == 151

    res = api_client.get("/entities?filter:entity_id=eu-authorities-chafea")
    assert res.json()["total"] == 1

    # only a property or a property-type group projects
    for field in ("dataset", "year.properties.date"):
        assert api_client.get(f"/entities?select={field}").status_code == 400


def test_api_entities_paging(api_client):
    res = api_client.get("/entities?filter:dataset=donations&limit=10&offset=0")
    data = res.json()
    assert len(data["results"]) == 10
    assert data["limit"] == 10 and data["offset"] == 0
    assert data["page"] == 1 and data["pages"] == 48  # ceil(474 / 10)
    assert "offset=10" in data["next"]
    assert data["previous"] is None

    res = api_client.get("/entities?filter:dataset=donations&limit=10&offset=10")
    data = res.json()
    assert data["page"] == 2
    assert "offset=0" in data["previous"]
    assert "offset=20" in data["next"]

    # limit is capped unless authenticated
    res = api_client.get("/entities?limit=500")
    assert len(res.json()["results"]) == 100
    res = api_client.get("/entities?limit=500&api_key=secret-key-for-build")
    assert len(res.json()["results"]) == 500


def test_api_entities_limit(api_client):
    # `limit` / `offset` are counts: nothing else lifts the page cap
    url = "/entities?filter:dataset=donations"
    for params in ("limit=-1", "limit=x", "offset=-1", "limit=99999999999999999999"):
        assert api_client.get(f"{url}&{params}").status_code == 400, params
    data = api_client.get(f"{url}&limit=1000").json()
    assert data["limit"] == 100 and len(data["results"]) == 100


def test_api_entities_nested(api_client):
    res = api_client.get(
        "/entities?filter:schema=Payment&limit=1&nested=true&filter:dataset=donations"
    )
    data = res.json()
    entity = data["results"][0]
    # adjacent entities are inlined
    nested = [
        v
        for values in entity["properties"].values()
        for v in values
        if isinstance(v, dict)
    ]
    assert len(nested) > 0
    assert "id" in nested[0] and "schema" in nested[0]
    assert nested[0]["datasets"] == ["donations"]


def test_api_entities_nested_batched(api_client, monkeypatch):
    from ftmq.api.store import get_loader

    loader = get_loader()
    loader.flush()
    reg = loader._registry[StatementEntity]
    calls = {"one": 0, "many": [], "scoped": []}

    def fetch_one(entity_id):
        calls["one"] += 1
        return reg.fetch_one(entity_id)

    def fetch_many(ids):
        calls["many"].append(ids)
        calls["scoped"].append(loader._local.get() is not None)
        return reg.fetch_many(ids)

    monkeypatch.setitem(
        loader._registry,
        StatementEntity,
        replace(reg, fetch_one=fetch_one, fetch_many=fetch_many),
    )
    res = api_client.get(
        "/entities?filter:schema=Payment&limit=20&nested=true&filter:dataset=donations"
    )
    payers = [r["properties"]["payer"][0] for r in res.json()["results"]]
    assert all(isinstance(p, dict) for p in payers)
    # payments share payers: each referenced entity is fetched once, in one batch
    assert len({p["id"] for p in payers}) < len(payers)
    assert calls["one"] == 0
    assert len(calls["many"]) == 1
    assert len(calls["many"][0]) == len(set(calls["many"][0]))
    # within the request scope of the `LoaderScope` middleware
    assert calls["scoped"] == [True]


def test_api_entities_by_id(api_client, monkeypatch):
    from ftmq.api.store import get_loader

    res = api_client.get("/entities?filter:dataset=donations&limit=3")
    ids = [r["id"] for r in res.json()["results"]]
    url = "/entities?" + "&".join(f"filter:id={i}" for i in [*ids[::-1], "missing"])
    # `stats` takes the sql path
    expected = api_client.get(f"{url}&stats=true").json()

    loader = get_loader()
    loader.flush()
    reg = loader._registry[StatementEntity]
    fetched = []

    def fetch_many(entity_ids):
        fetched.append(entity_ids)
        return reg.fetch_many(entity_ids)

    monkeypatch.setitem(
        loader._registry, StatementEntity, replace(reg, fetch_many=fetch_many)
    )
    # an id-only filter reads its page through the loader, paged as the sql
    # path pages
    data = api_client.get(url).json()
    assert fetched == [ids]
    assert data["total"] == expected["total"] == 3
    assert [r["id"] for r in data["results"]] == ids
    assert data["results"] == expected["results"]
    loader.flush()
    data = api_client.get(f"{url}&limit=1&offset=1").json()
    # the other ids are counted, not loaded
    assert fetched == [ids, ids[1:2]]
    assert [r["id"] for r in data["results"]] == ids[1:2]
    assert data["total"] == 3 and data["pages"] == 3


def test_api_loader_store(api_client, tmp_path, monkeypatch):
    from ftmq.api import store as api_store

    # a sql cache uri has no sub-path: the loader shares the cache store
    cache = StoreModel(uri=f"sqlite:///{tmp_path}/cache.db")
    monkeypatch.setattr(api_store.settings, "cache", cache)
    # uncached, the app's middleware keeps its loader
    loader = api_store.get_loader.__wrapped__()
    entity = loader.get(StatementEntity, ADDRESS_ID)
    assert loader.store.exists(f"loader/StatementEntity/{ADDRESS_ID}")
    stored = loader.get(StatementEntity, ADDRESS_ID)
    assert stored is not entity
    assert stored.to_dict() == entity.to_dict()


def test_api_facets_no_matches():
    from ftmq.api.serialize import EntitiesResponse

    query = Query.from_string("filter:schema=Airplane&metric:count=id&facet=year")
    # the in-memory aggregations of no matches are empty: the facet is kept
    response = EntitiesResponse.from_view(None, [], query, aggregations={})
    assert response.facets == {"year": {"values": [], "total": 0}}
    # not computed (full-text search): no facets
    assert EntitiesResponse.from_view(None, [], query).facets == {}


def test_api_build_key(api_client, monkeypatch):
    from ftmq.api import app

    url = "/entities?limit=500&dehydrate=true&api_key=secret-key-for-build"
    assert len(api_client.get(url).json()["results"]) == 500
    # unset, no key raises the cap
    monkeypatch.setattr(app.settings, "build_api_key", None)
    url = "/entities?limit=500&featured=true&api_key=secret-key-for-build"
    assert len(api_client.get(url).json()["results"]) == 100


def test_api_settings(monkeypatch):
    from ftmq.api.settings import Settings

    monkeypatch.setenv("FTMQ_API_INFO_DESCRIPTION_URI", "./README.md")
    assert Settings().info.description_uri == "./README.md"


def test_api_entity_detail(api_client):
    res = api_client.get(f"/entities/{ADDRESS_ID}")
    assert res.status_code == 200
    data = res.json()
    assert data["id"] == ADDRESS_ID
    assert data["caption"] == "Schillerstraße 19, 76135 Karlsruhe"
    assert data["schema"] == "Address"
    assert data["datasets"] == ["donations"]
    assert "dataset" not in data

    res = api_client.get("/entities/not_existent")
    assert res.status_code == 404

    # nested adjacents have no `dataset` either, and survive the json cache
    url = f"/entities/{METALL_ID}?nested=true"
    first, cached = api_client.get(url).json(), api_client.get(url).json()
    assert first == cached
    nested = [
        v for vs in first["properties"].values() for v in vs if isinstance(v, dict)
    ]
    assert nested and not any("dataset" in v for v in nested)


def test_api_entities_reverse(api_client):
    res = api_client.get(f"/entities?filter:group.entities={ADDRESS_ID}")
    data = res.json()
    assert data["total"] == 1
    entity = data["results"][0]
    assert ADDRESS_ID in entity["properties"]["addressEntity"]


def test_api_aggregation(api_client):
    # aggregations ride on /entities (Aleph-style); `limit=0` returns only them
    res = api_client.get(
        "/entities?filter:dataset=donations&filter:schema=Payment"
        "&metric:sum=properties.amountEur&metric:min=properties.date"
        "&metric:max=properties.date&limit=0"
    )
    assert res.status_code == 200
    data = res.json()
    assert data["total"] == 290
    assert data["results"] == []
    # ungrouped aggregations -> Aleph `metrics`
    # fields are spelled as in the filter grammar, so a property keeps its
    # `properties.` prefix here too
    assert data["metrics"] == {
        "properties.amountEur": {"sum": 40589689.15},
        "properties.date": {"min": "2002-07-04", "max": "2011-12-29"},
    }

    res = api_client.get(
        "/entities?filter:dataset=donations&filter:schema=Payment"
        "&metric:count=id&facet=year&limit=0"
    )
    data = res.json()
    # grouped aggregations -> Aleph `facets` (value/count buckets)
    year = data["facets"]["year"]
    assert year["total"] == len(year["values"])
    bucket_2011 = next(v for v in year["values"] if v["value"] == "2011")
    assert bucket_2011["count"] > 0

    # the year of one date property: a payment's `date` is its only date here
    res = api_client.get(
        "/entities?filter:dataset=donations&filter:schema=Payment"
        "&metric:count=id&facet=year.properties.date&limit=0"
    )
    assert res.json()["facets"]["year.properties.date"] == year
    res = api_client.get("/entities?metric:count=id&facet=year.properties.name")
    assert res.status_code == 400
    # a facet only: the year can't be filtered by
    for field in ("year", "year.properties.date"):
        assert api_client.get(f"/entities?filter:{field}=2011").status_code == 400
        assert api_client.get(f"/entities?rql=eq({field},2011)").status_code == 400

    # a bucket's `count` is its entity count, apart from its `metrics`
    res = api_client.get(
        "/entities?filter:dataset=donations&filter:schema=Payment"
        "&metric:count=properties.beneficiary&metric:sum=properties.amountEur"
        "&facet=year&limit=0"
    )
    data = res.json()
    bucket_2008 = next(
        v for v in data["facets"]["year"]["values"] if v["value"] == "2008"
    )
    assert bucket_2008["count"] == 49
    assert bucket_2008["metrics"] == {
        "properties.beneficiary": {"count": 7},
        "properties.amountEur": {"sum": 6002766},
    }
    # the bucket count is not a requested metric
    assert "id" not in data["metrics"]
    # buckets rank by entity count ...
    counts = [v["count"] for v in data["facets"]["year"]["values"]]
    assert counts == sorted(counts, reverse=True)

    # ... or by a metric via `facet_sort`
    url = (
        "/entities?filter:dataset=donations&filter:schema=Payment"
        "&metric:sum=properties.amountEur&facet=properties.beneficiary&limit=0"
    )
    for sort, reverse in (("", True), (":asc", False)):
        res = api_client.get(f"{url}&facet_sort=sum:properties.amountEur{sort}")
        data = res.json()
        assert data["query"]["facet_sort"] == f"sum:properties.amountEur{sort}"
        values = data["facets"]["properties.beneficiary"]["values"]
        sums = [v["metrics"]["properties.amountEur"]["sum"] for v in values]
        assert sums == sorted(sums, reverse=reverse)
    # ... a grouped one
    res = api_client.get(f"{url}&facet_sort=avg:properties.amountEur")
    assert res.status_code == 400

    # `facet_size:<field>` keeps the top buckets; `total` counts all values
    facet_url = f"{url}&facet_size:properties.beneficiary=3"
    facet = api_client.get(facet_url).json()["facets"]["properties.beneficiary"]
    assert len(facet["values"]) == 3
    assert facet["total"] == 11
    # unauthenticated, it is capped
    data = api_client.get(f"{url}&facet_size:properties.beneficiary=500").json()
    assert data["query"]["facet_size"] == {"properties.beneficiary": 50}

    # aggregations returned alongside entities when limit > 0
    res = api_client.get(
        "/entities?filter:dataset=donations&filter:schema=Payment"
        "&metric:sum=properties.amountEur&limit=5"
    )
    data = res.json()
    assert len(data["results"]) == 5
    assert data["metrics"]["properties.amountEur"]["sum"] == 40589689.15


def test_api_facet_filter(api_client):
    # `facet_filter` keeps the buckets whose metric passes, `total` counts them
    url = (
        "/entities?filter:dataset=donations&filter:schema=Payment"
        "&metric:sum=properties.amountEur&facet=properties.beneficiary"
        "&facet_sort=sum:properties.amountEur&limit=0"
    )

    def facet(params: str) -> dict:
        res = api_client.get(f"{url}{params}")
        assert res.status_code == 200, res.text
        return res.json()["facets"]["properties.beneficiary"]

    values = facet("&facet_size:properties.beneficiary=50")["values"]
    ranked = sorted(v["metrics"]["properties.amountEur"]["sum"] for v in values)
    assert len(ranked) == 11
    # a bound midway between two bucket values
    bound = round((ranked[3] + ranked[4]) / 2, 2)
    filtered = f"&facet_filter=sum:properties.amountEur:gte:{bound}"
    data = api_client.get(f"{url}{filtered}").json()
    assert data["query"]["facet_filter"] == [f"sum:properties.amountEur:gte:{bound}"]
    result = data["facets"]["properties.beneficiary"]
    sums = [v["metrics"]["properties.amountEur"]["sum"] for v in result["values"]]
    assert result["total"] == len(sums) == 7
    assert all(s >= bound for s in sums)
    assert sums == sorted(sums, reverse=True)

    # `facet_offset:<field>` pages through the passing buckets
    pages = [
        facet(
            f"{filtered}&facet_size:properties.beneficiary=3"
            f"&facet_offset:properties.beneficiary={offset}"
        )
        for offset in (0, 3, 6, 9)
    ]
    assert [len(p["values"]) for p in pages] == [3, 3, 1, 0]
    assert all(p["total"] == 7 for p in pages)
    paged = [v["value"] for p in pages for v in p["values"]]
    assert paged == [v["value"] for v in result["values"]]

    # the metric has to be a grouped aggregation of the query
    res = api_client.get(f"{url}&facet_filter=avg:properties.amountEur:gte:1")
    assert res.status_code == 400
    res = api_client.get(f"{url}&facet_filter=sum:properties.amountEur:gte:1e6")
    assert res.status_code == 400
    # a number the store can't take is a bad request, not a crash
    for params in (
        "facet_filter=sum:properties.amountEur:gte:9223372036854775808",
        "facet_offset:properties.beneficiary=99999999999999999999",
        "facet_offset:properties.beneficiary=²",
        "facet_size:properties.beneficiary=99999999999999999999",
    ):
        assert api_client.get(f"{url}&{params}").status_code == 400, params


def test_api_facet_params_rql(api_client):
    # the facet params may refer to the aggregations of `rql=`
    url = (
        "/entities?limit=0&rql=and(eq(schema,Payment),"
        "aggregate(properties.beneficiary,sum(properties.amountEur)),"
        "aggregate(year,count(id)))"
    )
    data = api_client.get(url).json()
    beneficiaries = data["facets"]["properties.beneficiary"]
    years = data["facets"]["year"]
    assert beneficiaries["total"] == 11
    # a bound that splits the buckets of both facets
    counts = sorted(v["count"] for v in years["values"])
    bound = counts[len(counts) // 2]
    assert counts[0] < bound
    assert min(v["count"] for v in beneficiaries["values"]) < bound

    res = api_client.get(f"{url}&facet_filter=count:id:gte:{bound}")
    assert res.status_code == 200, res.text
    facets = res.json()["facets"]
    assert [v["count"] for v in facets["year"]["values"]] == [
        v["count"] for v in years["values"] if v["count"] >= bound
    ]
    assert facets["year"]["total"] == len(facets["year"]["values"])
    # ... and only filter the facets the request groups that metric by
    assert facets["properties.beneficiary"] == beneficiaries

    res = api_client.get(
        f"{url}&facet_filter=sum:properties.amountEur:gte:1000"
        "&facet_sort=sum:properties.amountEur&facet_size:year=2&facet_offset:year=1"
    )
    assert res.status_code == 200, res.text
    assert len(res.json()["facets"]["year"]["values"]) == 2
    res = api_client.get(f"{url}&facet_filter=avg:properties.amountEur:gte:1")
    assert res.status_code == 400


def test_api_search(api_client):
    # a `q` term routes /entities to full-text search via ftmq.search
    res = api_client.get("/entities?q=metall")
    assert res.status_code == 200
    data = res.json()
    assert len(data["results"]) == 3
    assert data["query_q"] == "metall"
    assert METALL_ID in {e["id"] for e in data["results"]}
    ids = [e["id"] for e in data["results"]]

    # the hits are paged
    data = api_client.get("/entities?q=metall&limit=2").json()
    assert [e["id"] for e in data["results"]] == ids[:2]
    assert data["total"] == 3 and data["pages"] == 2
    assert "offset=2" in data["next"]
    data = api_client.get("/entities?q=metall&limit=2&offset=2").json()
    assert [e["id"] for e in data["results"]] == ids[2:]
    assert data["next"] is None
    assert api_client.get("/entities?q=metall&limit=0").json()["results"] == []

    res = api_client.get("/entities?q=metall&filter:dataset=eu_authorities")
    assert len(res.json()["results"]) == 0

    res = api_client.get("/entities?q=metall&filter:group.countries=gb")
    assert len(res.json()["results"]) == 0

    # `exclude:` excludes - it does not select what it names
    res = api_client.get("/entities?q=metall&exclude:dataset=donations")
    assert len(res.json()["results"]) == 0
    res = api_client.get("/entities?q=metall&exclude:dataset=eu_authorities")
    assert len(res.json()["results"]) == 3

    # a filter the search index cannot express -> 400, not silently wrong hits
    res = api_client.get(
        "/entities?q=metall&rql=or(eq(dataset,donations),eq(group.countries,de))"
    )
    assert res.status_code == 400

    # too short -> 400
    res = api_client.get("/entities?q=xx")
    assert res.status_code == 400
    # no `q` -> normal listing, not an error
    res = api_client.get("/entities")
    assert res.status_code == 200
    assert res.json()["query_q"] is None


def test_api_rql(api_client):
    # nested OR across datasets, expressible only via rql
    res = api_client.get(
        "/entities?rql=or(eq(dataset,donations),eq(dataset,eu_authorities))"
    )
    assert res.status_code == 200
    assert res.json()["total"] == 625

    # an rql filter tree with flat pagination on top
    res = api_client.get("/entities?rql=eq(schema,Payment)&limit=5")
    data = res.json()
    assert data["total"] == 290
    assert len(data["results"]) == 5

    # an unknown dataset inside rql is still validated -> 422
    res = api_client.get("/entities?rql=eq(dataset,not_existent)")
    assert res.status_code == 422


def test_api_autocomplete(api_client):
    res = api_client.get("/autocomplete?q=verband")
    assert res.status_code == 200
    assert len(res.json()["candidates"]) == 5

    res = api_client.get("/autocomplete?q=ab")
    assert res.status_code == 400


def test_api_resolver_uri(api_client, tmp_path, monkeypatch):
    """`resolver_uri` + a resolved store: a referent id serves the canonical.

    The api reads a store whose statements already carry the canonical id (see
    the note in `docs/api.md`), so this builds one: entities written through a
    store that has the linker get it stamped on by the writer.
    """
    from nomenklatura.db import Session, get_engine
    from nomenklatura.judgement import Judgement
    from nomenklatura.resolver import Resolver

    from ftmq.api import store as api_store
    from ftmq.io import smart_read_proxies
    from ftmq.store import get_store
    from ftmq.store.base import get_linker

    dump = tmp_path / "resolver.ijson"
    with Session(get_engine(f"sqlite:///{tmp_path}/resolver.db")) as session:
        resolver = Resolver[StatementEntity](session, create=True)
        canonical = str(
            resolver.decide(A29WP_ID, ACER_ID, Judgement.POSITIVE, user="test")
        )
        # a referent the store has no statements of
        resolver.decide(canonical, GONE_ID, Judgement.POSITIVE, user="test")
        resolver.dump(dump)
    linker = get_linker(dump)

    store_uri = f"sqlite:///{tmp_path}/resolved.db"
    proxies = [
        p
        for p in smart_read_proxies(
            FIXTURES_PATH / "eu_authorities.ftm.json", entity_type=StatementEntity
        )
        if p.id in (A29WP_ID, ACER_ID)
    ]
    assert len(proxies) == 2
    store = get_store(store_uri, dataset="eu_authorities", linker=linker)
    with store.writer() as bulk:
        for proxy in proxies:
            bulk.add_entity(proxy)

    monkeypatch.setattr(api_store.settings, "store_uri", store_uri)
    monkeypatch.setattr(api_store.settings, "resolver_uri", str(dump))
    for cached in (api_store.get_store, api_store.get_view, api_store.get_catalog):
        cached.cache_clear()
    try:
        assert api_store.get_store().linker.get_canonical(A29WP_ID) == canonical

        # a referent redirects to the canonical
        res = api_client.get(f"/entities/{A29WP_ID}", follow_redirects=False)
        assert res.status_code == 307
        assert res.headers["location"].endswith(f"/entities/{canonical}")
        assert res.headers["x-entity-id"] == canonical
        assert res.headers["x-entity-schema"] == "PublicBody"

        # either referent, or the canonical itself, serves the merged entity
        for entity_id in (A29WP_ID, ACER_ID, canonical):
            res = api_client.get(f"/entities/{entity_id}")
            assert res.status_code == 200, entity_id
            data = res.json()
            assert data["id"] == canonical, entity_id
            assert set(data["referents"]) == {A29WP_ID, ACER_ID, GONE_ID}, entity_id
            assert set(data["properties"]["name"]) == {
                "Article 29 Working Party",
                "Agency for the Cooperation of Energy Regulators",
            }, entity_id

        # the loader's store keeps the statements: the linker adds its referents
        entity = api_store.get_view().get_entity(canonical)
        loaded = api_store._load_entity(api_store._dump_entity(entity))
        assert loaded.referents == entity.referents

        # and a query sees one entity, not one per referent
        res = api_client.get("/entities?filter:schema=PublicBody")
        data = res.json()
        assert data["total"] == 1
        assert data["results"][0]["id"] == canonical
    finally:
        monkeypatch.undo()
        for cached in (api_store.get_store, api_store.get_view, api_store.get_catalog):
            cached.cache_clear()
