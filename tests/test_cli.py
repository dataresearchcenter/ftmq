from pathlib import Path

import orjson
from anystore.logging import configure_logging
from followthemoney import Statement, StatementEntity, ValueEntity
from followthemoney.dataset.dataset import DatasetModel
from followthemoney.statement import read_statements, write_statements
from nomenklatura.db import Session, get_engine
from nomenklatura.judgement import Judgement
from nomenklatura.resolver import Resolver
from typer.testing import CliRunner

from ftmq.cli import cli
from ftmq.io import (
    make_entity,
    smart_read_statements,
    smart_write_proxies,
)
from ftmq.model.dataset import Catalog
from ftmq.network import Network, edge_slots
from ftmq.query import P, Query
from ftmq.store import get_store
from ftmq.store.base import get_linker

runner = CliRunner()


def _get_lines(output: str) -> list[str]:
    lines = output.strip().split("\n")
    return [li.strip() for li in lines if li.strip()]


def test_cli(fixtures_path: Path):
    configure_logging()

    result = runner.invoke(cli, "--help")
    assert result.exit_code == 0

    in_uri = str(fixtures_path / "eu_authorities.ftm.json")
    result = runner.invoke(cli, ["-i", in_uri, "-d", "eu_authorities"])
    assert result.exit_code == 0
    lines = _get_lines(result.output)
    assert len(lines) == 151
    proxy = make_entity(orjson.loads(lines[0]), ValueEntity)
    assert isinstance(proxy, ValueEntity)

    result = runner.invoke(cli, ["-i", in_uri, "-d", "other_dataset"])
    assert result.exit_code == 0
    lines = _get_lines(result.output)
    assert len(lines) == 0

    # filtering is `-q` (Aleph filter params) or `--rql`; `-d` stays a shortcut
    result = runner.invoke(cli, ["-i", in_uri, "-q", "filter:schema=PublicBody"])
    assert result.exit_code == 0
    lines = _get_lines(result.output)
    assert len(lines) == 151

    result = runner.invoke(
        cli,
        [
            "-i",
            in_uri,
            "-q",
            "filter:schema=PublicBody&filter:properties.jurisdiction=eu",
        ],
    )
    assert result.exit_code == 0
    lines = _get_lines(result.output)
    assert len(lines) == 151

    result = runner.invoke(
        cli,
        [
            "-i",
            in_uri,
            "-q",
            "filter:schema=PublicBody&filter:properties.jurisdiction=fr",
        ],
    )
    assert result.exit_code == 0
    lines = _get_lines(result.output)
    assert len(lines) == 0

    # repeated `-q` strings AND together
    result = runner.invoke(
        cli,
        [
            "-i",
            in_uri,
            "-q",
            "filter:schema=PublicBody",
            "-q",
            "filter:properties.jurisdiction=fr",
        ],
    )
    assert result.exit_code == 0
    assert len(_get_lines(result.output)) == 0

    # the is-a (`schemata`) field, and a comparator lookup
    in_uri = str(fixtures_path / "donations.ijson")
    result = runner.invoke(cli, ["-i", in_uri, "-q", "filter:schemata=LegalEntity"])
    assert result.exit_code == 0
    assert len(_get_lines(result.output)) == 95

    result = runner.invoke(
        cli,
        ["-i", in_uri, "-q", "filter:schema=Payment&filter:gte:properties.date=2010"],
    )
    assert result.exit_code == 0
    lines = _get_lines(result.output)
    assert len(lines) == 49

    # ... and the same filter as a nested rql tree
    result = runner.invoke(
        cli,
        [
            "-i",
            in_uri,
            "--rql",
            "and(eq(schema,Payment),ge(properties.date,2010))",
        ],
    )
    assert result.exit_code == 0
    assert len(_get_lines(result.output)) == 49

    # cross-field OR: only rql can express it
    result = runner.invoke(
        cli, ["-i", in_uri, "--rql", "or(eq(schema,Person),eq(schema,Address))"]
    )
    assert result.exit_code == 0
    assert len(_get_lines(result.output)) == 22 + 89

    # a query string is a whole query: sort and slice ride along with it
    result = runner.invoke(
        cli, ["-i", in_uri, "-q", "filter:schema=Person&sort=properties.name"]
    )
    assert result.exit_code == 0
    lines = _get_lines(result.output)
    assert orjson.loads(lines[0])["caption"] == "Dr.-Ing. E. h. Martin Herrenknecht"

    result = runner.invoke(
        cli, ["-i", in_uri, "-q", "filter:schema=Person&sort=properties.name:desc"]
    )
    assert result.exit_code == 0
    lines = _get_lines(result.output)
    assert orjson.loads(lines[0])["caption"] == "Johanna Quandt"

    result = runner.invoke(
        cli, ["-i", in_uri, "-q", "filter:schema=Person&sort=properties.name&limit=3"]
    )
    assert result.exit_code == 0
    assert len(_get_lines(result.output)) == 3

    result = runner.invoke(
        cli,
        [
            "-i",
            in_uri,
            "-q",
            "filter:schema=Person&sort=properties.name&limit=3&offset=1",
        ],
    )
    assert result.exit_code == 0
    lines = _get_lines(result.output)
    assert len(lines) == 3
    assert orjson.loads(lines[0])["caption"] != "Dr.-Ing. E. h. Martin Herrenknecht"


def test_cli_store_roundtrip(fixtures_path: Path, tmp_path: Path):
    # a store uri needs no dataset scope on either side: the writer keeps each
    # entity's own dataset, the reader spans every dataset in the store (this
    # is what the removed `--store-dataset` flag used to be needed for, and it
    # silently returned nothing when omitted)
    in_uri = str(fixtures_path / "eu_authorities.ftm.json")
    store_uri = f"sqlite:///{tmp_path}/cli.db"

    result = runner.invoke(cli, ["-i", in_uri, "-o", store_uri])
    assert result.exit_code == 0

    result = runner.invoke(cli, ["-i", store_uri])
    assert result.exit_code == 0
    assert len(_get_lines(result.output)) == 151

    result = runner.invoke(cli, ["-i", store_uri, "-d", "eu_authorities"])
    assert result.exit_code == 0
    assert len(_get_lines(result.output)) == 151

    result = runner.invoke(cli, ["-i", store_uri, "-d", "other_dataset"])
    assert result.exit_code == 0
    assert len(_get_lines(result.output)) == 0

    # entities without a dataset land in `default`; `apply-dataset` stamps one
    ds_uri = f"sqlite:///{tmp_path}/cli_ds.db"
    plain = tmp_path / "plain.json"
    plain.write_text('{"id":"x1","schema":"Company","properties":{"name":["Acme"]}}\n')
    result = runner.invoke(
        cli,
        [
            "apply-dataset",
            "-d",
            "my_dataset",
            "--replace-dataset",
            "-i",
            str(plain),
            "-o",
            ds_uri,
        ],
    )
    assert result.exit_code == 0
    result = runner.invoke(cli, ["-i", ds_uri, "-d", "my_dataset"])
    assert result.exit_code == 0
    assert len(_get_lines(result.output)) == 1


def test_cli_network_build(fixtures_path: Path, tmp_path: Path):
    store_uri = f"sqlite:///{tmp_path}/network.db"
    result = runner.invoke(
        cli, ["-i", str(fixtures_path / "donations.ijson"), "-o", store_uri]
    )
    assert result.exit_code == 0

    out = tmp_path / "network"
    result = runner.invoke(cli, ["network", "build", "-i", store_uri, "-o", str(out)])
    assert result.exit_code == 0
    network = Network.load(out)
    assert network.slot_names == ["Payment:beneficiary", "Payment:payer"]
    assert len(network.things) == 95
    assert len(network.intervals) == 290


def test_cli_network_build_resolver(tmp_path: Path):
    # a1 and a2 are merged: the references to them are one thing
    edges = tmp_path / "resolver.ijson"
    with Session(get_engine(f"sqlite:///{tmp_path}/resolver.db")) as session:
        resolver = Resolver[StatementEntity](session, create=True)
        canonical = str(resolver.decide("a1", "a2", Judgement.POSITIVE, user="test"))
        resolver.dump(edges)

    store_uri = f"sqlite:///{tmp_path}/merged.db"
    store = get_store(store_uri, dataset="merged", linker=get_linker(edges))
    participants = [("pp1", "a1", "p1"), ("pp2", "a2", "p2"), ("pp3", "b", "p1")]
    participants.append(("pp4", "b", "p2"))
    with store.writer() as writer:
        for id_, org, project in participants:
            props = {"participant": [org], "project": [project]}
            data = {"id": id_, "schema": "ProjectParticipant", "properties": props}
            writer.add_entity(make_entity(data, StatementEntity, "merged"))

    def neighbors(*args: str) -> list[tuple[str, int]]:
        out = str(tmp_path / "network")
        result = runner.invoke(
            cli, ["network", "build", "-i", store_uri, "-o", out, *args]
        )
        assert result.exit_code == 0, result.output
        projection = Network.load(out).project(edge_slots("ProjectParticipant"))
        return [(link.target, link.count) for link in projection.neighbors("b").results]

    assert neighbors("--resolver-uri", str(edges)) == [(canonical, 2)]
    # the store's own resolver knows nothing about the merge
    assert neighbors() == [("a1", 1), ("a2", 1)]


def test_cli_apply(fixtures_path: Path):
    configure_logging()

    in_uri = str(fixtures_path / "eu_authorities.ftm.json")

    result = runner.invoke(
        cli, ["apply-dataset", "-i", in_uri, "-d", "another_dataset"]
    )
    assert result.exit_code == 0
    lines = _get_lines(result.output)
    assert len(lines) == 151
    proxy = make_entity(orjson.loads(lines[0]), ValueEntity)
    assert isinstance(proxy, ValueEntity)
    assert "another_dataset" in proxy.datasets
    assert "eu_authorities" in proxy.datasets
    assert "default" not in proxy.datasets

    # replace dataset
    result = runner.invoke(
        cli,
        ["apply-dataset", "-i", in_uri, "-d", "another_dataset", "--replace-dataset"],
    )
    assert result.exit_code == 0
    lines = _get_lines(result.output)
    assert len(lines) == 151
    proxy = make_entity(orjson.loads(lines[0]), ValueEntity)
    assert isinstance(proxy, ValueEntity)
    assert "another_dataset" in proxy.datasets
    assert "eu_authorities" not in proxy.datasets
    assert "default" not in proxy.datasets


def test_cli_stats(fixtures_path: Path):
    configure_logging()

    # `--stats` replaces the entity stream with the coverage of the result
    in_uri = str(fixtures_path / "donations.ijson")
    result = runner.invoke(cli, ["-i", in_uri, "--stats"])
    assert result.exit_code == 0
    test_result = orjson.loads(result.output)
    test_result["countries"] = sorted(test_result["countries"])
    test_result["things"]["countries"] = sorted(
        test_result["things"]["countries"], key=lambda x: x["code"]
    )
    test_result["things"]["schemata"] = sorted(
        test_result["things"]["schemata"], key=lambda x: x["name"]
    )
    assert test_result == {
        "start": "2002-07-04",
        "end": "2011-12-29",
        "countries": ["cy", "de", "gb", "lu"],
        "things": {
            "total": 184,
            "countries": [
                {"code": "cy", "count": 2, "label": "Cyprus"},
                {"code": "de", "count": 163, "label": "Germany"},
                {"code": "gb", "count": 3, "label": "United Kingdom"},
                {"code": "lu", "count": 2, "label": "Luxembourg"},
            ],
            "schemata": [
                {
                    "name": "Address",
                    "count": 89,
                    "label": "Address",
                    "plural": "Addresses",
                },
                {
                    "name": "Company",
                    "count": 56,
                    "label": "Company",
                    "plural": "Companies",
                },
                {
                    "name": "Organization",
                    "count": 17,
                    "label": "Organization",
                    "plural": "Organizations",
                },
                {"name": "Person", "count": 22, "label": "Person", "plural": "People"},
            ],
        },
        "intervals": {
            "total": 290,
            "countries": [],
            "schemata": [
                {
                    "name": "Payment",
                    "count": 290,
                    "label": "Payment",
                    "plural": "Payments",
                }
            ],
        },
        "entity_count": 474,
    }

    # the statistics cover the filtered result, not the whole input
    result = runner.invoke(cli, ["-i", in_uri, "-q", "filter:schema=Person", "--stats"])
    assert result.exit_code == 0
    assert orjson.loads(result.output)["entity_count"] == 22

    # ... and go wherever `-o` points
    result = runner.invoke(cli, ["-i", in_uri, "--stats", "-o", "-"])
    assert result.exit_code == 0
    assert orjson.loads(result.output)["entity_count"] == 474


def test_cli_stats_store(fixtures_path: Path, tmp_path: Path):
    # a store computes its statistics itself (the sql backends compile them
    # into the query instead of streaming every entity into this process) and
    # agrees with the in-memory collector
    in_uri = str(fixtures_path / "donations.ijson")
    store_uri = f"sqlite:///{tmp_path}/stats.db"
    assert runner.invoke(cli, ["-i", in_uri, "-o", store_uri]).exit_code == 0

    def _stats(*args: str) -> dict:
        result = runner.invoke(cli, [*args, "--stats"])
        assert result.exit_code == 0
        data = orjson.loads(result.output)
        data["countries"] = sorted(data["countries"])
        for part in ("things", "intervals"):
            data[part]["countries"] = sorted(
                data[part]["countries"], key=lambda x: x["code"]
            )
            data[part]["schemata"] = sorted(
                data[part]["schemata"], key=lambda x: x["name"]
            )
        return data

    assert _stats("-i", store_uri) == _stats("-i", in_uri)
    assert _stats("-i", store_uri, "-q", "filter:schema=Person") == _stats(
        "-i", in_uri, "-q", "filter:schema=Person"
    )


def test_cli_aggregation(fixtures_path: Path, tmp_path: Path):
    configure_logging()

    # aggregations ride on the query string: `metric:<func>=<field>` + `facet`
    # in the Aleph dialect, `sum(...)` / `aggregate(...)` in rql. Fields take
    # the wire spelling (`properties.<name>`, `group.<name>`, bare meta / year).
    # An aggregating query outputs its result *instead of* the entities.
    in_uri = str(fixtures_path / "donations.ijson")
    result = runner.invoke(cli, ["-i", in_uri, "-q", "metric:sum=properties.amountEur"])
    assert result.exit_code == 0
    assert orjson.loads(result.output) == {"sum": {"properties.amountEur": 40589689.15}}
    # a projection doesn't hide the aggregated property
    q = "metric:sum=properties.amountEur&select=properties.name"
    result = runner.invoke(cli, ["-i", in_uri, "-q", q])
    assert orjson.loads(result.output) == {"sum": {"properties.amountEur": 40589689.15}}

    # the same as rql
    result = runner.invoke(cli, ["-i", in_uri, "--rql", "sum(properties.amountEur)"])
    assert result.exit_code == 0
    assert orjson.loads(result.output) == {"sum": {"properties.amountEur": 40589689.15}}

    expected = {
        "max": {"properties.name": "YOC AG"},
        "groups": {
            "properties.country": {
                "max": {
                    "properties.name": {
                        "de": "YOC AG",
                        "cy": "Schoeller Holdings Ltd.",
                        "gb": "Matthias Rath Limited",
                        "lu": "Eurolottoclub AG",
                    }
                }
            }
        },
    }
    result = runner.invoke(
        cli,
        ["-i", in_uri, "-q", "metric:max=properties.name&facet=properties.country"],
    )
    assert result.exit_code == 0
    assert orjson.loads(result.output) == expected

    result = runner.invoke(
        cli,
        ["-i", in_uri, "--rql", "aggregate(properties.country,max(properties.name))"],
    )
    assert result.exit_code == 0
    assert orjson.loads(result.output) == expected

    # filter and aggregation in one string
    result = runner.invoke(
        cli, ["-i", in_uri, "-q", "filter:schema=Payment&metric:count=id"]
    )
    assert result.exit_code == 0
    assert orjson.loads(result.output) == {"count": {"id": 290}}

    # a store computes the aggregation itself (the sql backends compile it
    # into the query), and `-o` takes the result
    store_uri = f"sqlite:///{tmp_path}/agg.db"
    out = tmp_path / "agg.json"
    result = runner.invoke(cli, ["-i", in_uri, "-o", store_uri])
    assert result.exit_code == 0
    result = runner.invoke(
        cli,
        [
            "-i",
            store_uri,
            "-q",
            "filter:schema=Payment&metric:sum=properties.amountEur",
            "-o",
            str(out),
        ],
    )
    assert result.exit_code == 0
    assert orjson.loads(out.read_text()) == {
        "sum": {"properties.amountEur": 40589689.15}
    }
    result = runner.invoke(
        cli,
        [
            "-i",
            store_uri,
            "-q",
            "metric:max=properties.name&facet=properties.country",
        ],
    )
    assert result.exit_code == 0
    assert orjson.loads(result.output) == expected

    # known divergence: a `limit` slices what the in-memory aggregator sees,
    # while a backend aggregation describes the whole matching set (the api
    # semantics - `limit` is a page size there, and facets/metrics cover the
    # result, not the page)
    agg_limit = "filter:schema=Payment&metric:count=id&limit=10"
    result = runner.invoke(cli, ["-i", in_uri, "-q", agg_limit])
    assert orjson.loads(result.output) == {"count": {"id": 10}}
    result = runner.invoke(cli, ["-i", store_uri, "-q", agg_limit])
    assert orjson.loads(result.output) == {"count": {"id": 290}}

    # a facet filter and offset are kept, from a file and from a store
    filtered = "metric:count=id&facet=properties.country&facet_filter=count:id:gt:3"
    for uri in (in_uri, store_uri):
        result = runner.invoke(cli, ["-i", uri, "-q", filtered])
        assert result.exit_code == 0
        res = orjson.loads(result.output)
        assert list(res["groups"]["properties.country"]["count"]["id"]) == ["de"]
        assert res["totals"] == {"properties.country": 1}
        paged = f"{filtered}&facet_offset:properties.country=1"
        result = runner.invoke(cli, ["-i", uri, "-q", paged])
        assert "groups" not in orjson.loads(result.output)
        # a facet param may refer to the aggregation of another query string
        split = ["-q", "facet_filter=count:id:gt:3"]
        split += ["--rql", "aggregate(properties.country,count(id))"]
        result = runner.invoke(cli, ["-i", uri, *split])
        assert result.exit_code == 0
        assert orjson.loads(result.output) == res
    result = runner.invoke(cli, ["-i", in_uri, "-q", "facet_filter=count:id:gt:3"])
    assert result.exit_code == 1

    # ... while a query without an aggregation still writes entities
    result = runner.invoke(cli, ["-i", in_uri, "-q", "filter:schema=Payment"])
    assert result.exit_code == 0
    assert len(_get_lines(result.output)) == 290


def test_cli_generate(fixtures_path: Path):
    configure_logging()

    # dataset
    uri = str(fixtures_path / "dataset.yml")
    res = runner.invoke(cli, ["dataset", "generate", "-i", uri])
    res = orjson.loads(res.stdout.split("\n")[-1])  # FIXME logging
    assert DatasetModel(**res)

    # catalog
    uri = str(fixtures_path / "catalog.yml")
    res = runner.invoke(cli, ["catalog", "generate", "-i", uri])
    res = orjson.loads(res.stdout.split("\n")[-1])  # FIXME logging
    assert Catalog(**res)


def test_cli_fragments_iterate_fragments(tmp_path: Path):
    from ftmq.store.fragments import get_fragments

    configure_logging()

    uri = f"sqlite:///{tmp_path / 'fragments.db'}"
    get_fragments.cache_clear()
    dataset = get_fragments("my_dataset", database_uri=uri)

    # key1 has two un-merged fragments, key2 one, key3 one with a custom origin
    dataset.put({"id": "key1", "schema": "Person", "properties": {"name": ["Alice"]}})
    dataset.put(
        {"id": "key1", "schema": "Person", "properties": {"lastName": ["Smith"]}},
        fragment="f",
    )
    dataset.put({"id": "key2", "schema": "Person", "properties": {"name": ["Bob"]}})
    dataset.put(
        {"id": "key3", "schema": "Company", "properties": {"name": ["ACME"]}},
        fragment="2",
        origin="test_o",
    )
    dataset.store.close()
    get_fragments.cache_clear()

    result = runner.invoke(
        cli, ["fragments", "iterate-fragments", "-i", uri, "-d", "my_dataset"]
    )
    assert result.exit_code == 0, result.output
    lines = _get_lines(result.output)

    # unaggregated: 4 raw fragments (key1 appears twice, not merged)
    assert len(lines) == 4
    fragments = [orjson.loads(li) for li in lines]
    ids = sorted(f["id"] for f in fragments)
    assert ids == ["key1", "key1", "key2", "key3"]
    assert all(f["datasets"] == ["my_dataset"] for f in fragments)
    assert {f["schema"] for f in fragments} == {"Company", "Person"}
    assert {f["fragment"] for f in fragments} == {"2", "default", "f"}

    # origin is passed through for the fragment that has one
    by_id = {}
    for f in fragments:
        by_id.setdefault(f["id"], []).append(f)
    assert by_id["key3"][0]["origin"] == "test_o"

    # contrast: regular `iterate` aggregates key1's fragments into one entity
    get_fragments.cache_clear()
    result = runner.invoke(cli, ["fragments", "iterate", "-i", uri, "-d", "my_dataset"])
    assert result.exit_code == 0, result.output
    entities = []
    for li in _get_lines(result.output):
        try:
            data = orjson.loads(li)
        except orjson.JSONDecodeError:
            continue  # skip interleaved log lines
        if isinstance(data, dict) and data.get("id"):
            entities.append(data)
    assert sorted(e["id"] for e in entities) == ["key1", "key2", "key3"]
    key1 = next(e for e in entities if e["id"] == "key1")
    assert key1["properties"].get("name") == ["Alice"]
    assert key1["properties"].get("lastName") == ["Smith"]


def test_cli_statements_cast_types(tmp_path: Path):
    configure_logging()

    stmts = [
        Statement(
            entity_id="pay-1",
            prop=prop,
            schema="Payment",
            value=value,
            dataset="donations",
        )
        for prop, value in (
            ("amountEur", "1,000.50"),
            ("date", "2023-01-01"),
            ("amountEur", "not-a-number"),
        )
    ]
    in_uri = tmp_path / "statements.csv"
    with open(in_uri, "wb") as fh:
        write_statements(fh, "csv", stmts)

    out_uri = tmp_path / "typed.csv"
    result = runner.invoke(
        cli, ["statements", "cast-types", "-i", str(in_uri), "-o", str(out_uri)]
    )
    assert result.exit_code == 0, result.output
    with open(out_uri, "rb") as fh:
        res = list(read_statements(fh, "csv"))
    assert [s.value for s in res] == ["1000.50", "2023-01-01", "not-a-number"]
    assert [s.original_value for s in res] == ["1,000.50", None, None]

    # unparseable values can be dropped, and other formats round-trip
    out_uri = tmp_path / "typed.json"
    result = runner.invoke(
        cli,
        [
            "statements",
            "cast-types",
            "-i",
            str(in_uri),
            "-o",
            str(out_uri),
            "--output-format",
            "json",
            "--drop-invalid",
        ],
    )
    assert result.exit_code == 0, result.output
    with open(out_uri, "rb") as fh:
        res = list(read_statements(fh, "json"))
    assert [s.value for s in res] == ["1000.50", "2023-01-01"]

    # only the given types are cast
    result = runner.invoke(
        cli,
        ["statements", "cast-types", "-i", str(in_uri), "-t", "date"],
    )
    assert result.exit_code == 0, result.output
    assert "1,000.50" in result.output

    result = runner.invoke(
        cli, ["statements", "cast-types", "-i", str(in_uri), "--output-format", "xml"]
    )
    assert result.exit_code == 1


def test_cli_select(fixtures_path: Path):
    """A query string is a whole query, so its `select` projection has to
    survive the CLI's reassembly of `-q` / `--rql` into one query."""
    in_uri = str(fixtures_path / "eu_authorities.ftm.json")

    def props(*args: str) -> dict:
        result = runner.invoke(cli, ["-i", in_uri, *args])
        assert result.exit_code == 0, result.output
        return orjson.loads(_get_lines(result.output)[0])["properties"]

    full = props("-q", "filter:schema=PublicBody&limit=1")
    assert len(full) > 2

    # aleph params, rql, and both at once (they union)
    assert props(
        "-q",
        "filter:schema=PublicBody&limit=1&select=properties.name&select=group.countries",
    ) == {"name": full["name"], "jurisdiction": full["jurisdiction"]}
    assert props(
        "--rql", "and(eq(schema,PublicBody),select(properties.name))", "-q", "limit=1"
    ) == {"name": full["name"]}
    assert props(
        "--rql",
        "select(properties.name)",
        "-q",
        "filter:schema=PublicBody&limit=1&select=group.countries",
    ) == {"name": full["name"], "jurisdiction": full["jurisdiction"]}


def test_cli_statements_read_write(tmp_path, eu_authorities):
    """Statements go out of a store into a stream, and back into another."""
    source = f"sqlite:///{tmp_path}/source.db"
    smart_write_proxies(source, eu_authorities[:5], dataset="eu_authorities")

    dump = tmp_path / "dump.csv"
    result = runner.invoke(cli, ["statements", "read", "-i", source, "-o", str(dump)])
    assert result.exit_code == 0, result.output
    with open(dump, "rb") as fh:
        statements = list(read_statements(fh, "csv"))
    assert len(statements) > 5
    assert {s.dataset for s in statements} == {"eu_authorities"}

    # json as well
    dump_json = tmp_path / "dump.json"
    result = runner.invoke(
        cli,
        [
            "statements",
            "read",
            "-i",
            source,
            "-o",
            str(dump_json),
            "--output-format",
            "json",
        ],
    )
    assert result.exit_code == 0, result.output
    with open(dump_json, "rb") as fh:
        assert len(list(read_statements(fh, "json"))) == len(statements)

    # an unknown format exits non-zero, as for `cast-types`
    result = runner.invoke(
        cli, ["statements", "read", "-i", source, "--output-format", "xml"]
    )
    assert result.exit_code == 1

    # and the dump loads into another store unchanged
    target = f"sqlite:///{tmp_path}/target.db"
    result = runner.invoke(cli, ["statements", "write", "-i", str(dump), "-o", target])
    assert result.exit_code == 0, result.output
    assert {s.id for s in smart_read_statements(target)} == {s.id for s in statements}


def test_cli_statements_resolve_roundtrip(tmp_path):
    """The documented pipeline: dump, apply the resolver, load back in place."""
    from nomenklatura.db import Session, get_engine
    from nomenklatura.judgement import Judgement
    from nomenklatura.resolver import Resolver

    from ftmq.store import get_store
    from ftmq.store.base import get_linker
    from ftmq.util import make_dataset

    # a dedupe decision, exported the way `nomenklatura dump-resolver` does
    edges = tmp_path / "resolver.ijson"
    with Session(get_engine(f"sqlite:///{tmp_path}/resolver.db")) as session:
        resolver = Resolver[StatementEntity](session, create=True)
        canonical = str(
            resolver.decide("rt-left", "rt-right", Judgement.POSITIVE, user="test")
        )
        resolver.dump(edges)
    linker = get_linker(edges)

    # an unresolved store: its statements carry their own ids
    store_uri = f"sqlite:///{tmp_path}/roundtrip.db"
    dataset = make_dataset("roundtrip")
    proxies = [
        make_entity(
            {
                "id": "rt-left",
                "schema": "Person",
                "properties": {"name": ["Jane Doe"], "country": ["de"]},
            },
            StatementEntity,
            dataset,
        ),
        make_entity(
            {"id": "rt-right", "schema": "Person", "properties": {"name": ["J. Doe"]}},
            StatementEntity,
            dataset,
        ),
    ]
    smart_write_proxies(store_uri, proxies, dataset="roundtrip")
    before = {s.id for s in smart_read_statements(store_uri)}

    # 1. dump
    dump = tmp_path / "statements.csv"
    result = runner.invoke(
        cli, ["statements", "read", "-i", store_uri, "-o", str(dump)]
    )
    assert result.exit_code == 0, result.output

    # 2. stamp the canonical ids on - what `nomenklatura apply-statements` does
    resolved = tmp_path / "resolved.csv"
    with open(dump, "rb") as fh:
        stamped = [linker.apply_statement(s) for s in read_statements(fh, "csv")]
    with open(resolved, "wb") as fh:
        write_statements(fh, "csv", stamped)

    # 3. load back into the same store
    result = runner.invoke(
        cli, ["statements", "write", "-i", str(resolved), "-o", store_uri]
    )
    assert result.exit_code == 0, result.output

    # in place: the same rows, now carrying the canonical id
    after = list(smart_read_statements(store_uri))
    assert {s.id for s in after} == before
    assert {s.canonical_id for s in after} == {canonical}

    # and the store now serves the merged entity
    store = get_store(store_uri, dataset="roundtrip", linker=linker)
    view = store.default_view()
    entity = view.get_entity(canonical)
    assert entity is not None
    assert entity.id == canonical
    assert sorted(entity.get("name")) == ["J. Doe", "Jane Doe"]
    assert entity.get("country") == ["de"]
    assert entity.extra_referents == {"rt-left", "rt-right"}

    # a query returns one entity, not one per referent
    entities = list(view.query(Query().where(P(name="Jane Doe"))))
    assert len(entities) == 1
    assert entities[0].id == canonical
