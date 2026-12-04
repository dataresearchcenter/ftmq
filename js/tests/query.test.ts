import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";

import {
  A,
  Agg,
  C,
  G,
  M,
  not,
  P,
  Query,
  QueryError,
  refFromWire,
  Year,
} from "../query/index.js";

interface Case {
  name: string;
  dict: Record<string, any>;
  params: Record<string, string[]> | null;
  string: string | null;
  rql: string | null;
  params_dict: Record<string, any> | null;
  rql_dict: Record<string, any> | null;
}

const cases: Case[] = JSON.parse(
  readFileSync("js/tests/fixtures/query_cases.json", "utf-8"),
);

// key-sorted JSON, for order-independent structural comparison
const canon = (value: unknown): string =>
  JSON.stringify(value, (_key, v) =>
    v && typeof v === "object" && !Array.isArray(v)
      ? Object.fromEntries(
          Object.keys(v as Record<string, unknown>)
            .sort()
            .map((k) => [k, (v as Record<string, unknown>)[k]]),
        )
      : v,
  );

// sort `and` / `or` children recursively: TS and Python order trees differently
function norm(value: any): any {
  if (Array.isArray(value)) return value.map(norm);
  if (value && typeof value === "object") {
    const out: Record<string, any> = {};
    for (const key of Object.keys(value)) {
      let v = norm(value[key]);
      if ((key === "and" || key === "or") && Array.isArray(v)) {
        v = [...v].sort((a, b) =>
          canon(a) < canon(b) ? -1 : canon(a) > canon(b) ? 1 : 0,
        );
      }
      out[key] = v;
    }
    return out;
  }
  return value;
}

// cross-language parity: every Python fixture round-trips through the TS Query
for (const c of cases) {
  test(`parity: ${c.name}`, () => {
    const fromDict = Query.fromDict(c.dict);

    // dict round-trips losslessly (order-independent)
    assert.deepEqual(norm(fromDict.toDict()), norm(c.dict), "dict");

    if (c.params !== null) {
      // serialize byte-parity (sorted keys / values)
      assert.deepEqual(fromDict.toParams(), c.params, "toParams");
      assert.equal(fromDict.toString(), c.string, "toString");
      // parity against Python's re-parsed dict (params lose per-metric groups)
      assert.deepEqual(
        norm(Query.fromParams(c.params).toDict()),
        norm(c.params_dict),
        "fromParams",
      );
      assert.deepEqual(
        norm(Query.fromString(c.string as string).toDict()),
        norm(c.params_dict),
        "fromString",
      );
    }

    if (c.rql !== null) {
      const expected = norm(c.rql_dict);
      // rql child order is not canonical: compare the parsed trees
      assert.deepEqual(
        norm(Query.fromRql(fromDict.toRql()).toDict()),
        expected,
        "toRql roundtrip",
      );
      assert.deepEqual(
        norm(Query.fromRql(c.rql).toDict()),
        expected,
        "fromRql",
      );
    }
  });
}

test("builder composes a nested tree", () => {
  const q = new Query()
    .where(M({ schema: "Person" }))
    .where(G({ countries: "de" }).or(G({ countries: "at" })))
    .where(not(P({ name__ilike: "jane" })))
    .orderBy(P("name"), { ascending: false })
    .slice(0, 25);
  assert.equal(q.limit, 25);
  assert.equal(q.offset, 0);
  assert.deepEqual([...q.schemata], ["Person"]);
  assert.deepEqual([...q.countries].sort(), ["at", "de"]);
  // nested OR is not flat-expressible as Aleph params
  assert.throws(() => q.toParams(), QueryError);
});

test("toRequestParams falls back to rql for a nested tree", () => {
  const q = new Query().where(
    G({ countries: "de" }).or(G({ countries: "at" })),
  );
  const params = q.toRequestParams();
  assert.equal(
    params.get("rql"),
    "or(eq(group.countries,de),eq(group.countries,at))",
  );
});

test("toRequestParams uses flat aleph params for a flat tree", () => {
  const q = new Query()
    .where(M({ schema: "Person" }), P({ name__ilike: "jane" }))
    .slice(0, 10);
  const params = q.toRequestParams();
  assert.equal(params.get("filter:schema"), "Person");
  assert.equal(params.get("filter:ilike:properties.name"), "jane");
  assert.equal(params.get("limit"), "10");
  assert.equal(params.get("rql"), null);
});

test("sort addresses a property by reference", () => {
  const q = new Query().orderBy(P("name"), { ascending: false });
  assert.equal(q.toDict().order_by, "-properties.name");
  assert.deepEqual(q.toParams().sort, ["properties.name:desc"]);
  assert.equal(q.toRequestParams().get("sort"), "properties.name:desc");
  assert.equal(Query.fromDict(q.toDict()).toString(), q.toString());
  assert.throws(() => Query.fromParams({ sort: ["name:desc"] }), QueryError);
});

test("aggregate node builds specs and round-trips via dict", () => {
  const q = new Query()
    .where(M({ schema: "Payment" }))
    .aggregate(
      A({ sum: P("amountEur"), by: P("beneficiary") }),
      A({ count: M("id") }),
    );
  assert.deepEqual(norm(Query.fromDict(q.toDict()).toDict()), norm(q.toDict()));
  assert.equal(q.aggregations.length, 2);
});

// mirrors `test_dedupe` in tests/test_query.py
test("a repeated condition is held once", () => {
  const single = new Query().where(P({ name: "x" })).toDict();
  const q = new Query().where(P({ name: "x" }), P({ name: "x" }));
  assert.deepEqual(q.toDict(), single);
  assert.equal(q.toRql(), "eq(properties.name,x)");
  assert.deepEqual(q.toParams(), { "filter:properties.name": ["x"] });
  assert.deepEqual(
    new Query()
      .where(P({ name: "x" }))
      .where(P({ name: "x" }))
      .toDict(),
    single,
  );

  // a duplicate across nesting levels: the sub-group is spliced in first
  const a = P({ name: "x" });
  const b = M({ schema: "Person" });
  const and = new Query().where(a.and(b)).toDict();
  assert.deepEqual(new Query().where(a.and(b).and(a)).toDict(), and);
  assert.deepEqual(new Query().where(a).where(a, b).toDict(), and);
  assert.deepEqual(
    new Query().where(a.or(b).or(a)).toDict(),
    new Query().where(a.or(b)).toDict(),
  );

  // `__in` alternatives in another order are the same condition
  const leaves = (query: Query) => [...(query.q as any).iterLeaves()].length;
  assert.equal(
    leaves(
      new Query().where(
        P({ name__in: ["a", "b"] }),
        P({ name__in: ["b", "a"] }),
      ),
    ),
    1,
  );

  // distinct conditions stay: distinct values, families and a negation
  assert.equal(
    leaves(new Query().where(P({ name: "x" }), P({ name: "y" }))),
    2,
  );
  assert.equal(
    leaves(new Query().where(P({ topics: "x" }), G({ topics: "x" }))),
    2,
  );
  assert.equal(
    leaves(new Query().where(P({ name: "x" }), not(P({ name: "x" })))),
    2,
  );
});

test("invalid comparator throws QueryError", () => {
  assert.throws(() => M({ schema__bogus: "x" }), QueryError);
});

// mirrors `test_agg_refs` in tests/test_aggregation.py
test("a family marker with a bare field name builds a reference", () => {
  assert.equal(P("amountEur").wire, "properties.amountEur");
  assert.equal(G("countries").wire, "group.countries");
  assert.equal(M("dataset").wire, "dataset");
  assert.equal(C("origin").wire, "context.origin");
  assert.equal(Year().wire, "year");
  assert.equal(Year(P("date")).wire, "year.properties.date");
  assert.equal(Year("date").wire, "year.properties.date");
  assert.equal(
    refFromWire("year.properties.date").wire,
    "year.properties.date",
  );
  assert.throws(() => Year(G("dates")), QueryError);
  assert.throws(() => refFromWire("year.group.dates"), QueryError);
  assert.throws(() => refFromWire("year.year.properties.date"), QueryError);
  // `topics` is both a property and a group: the marker disambiguates
  assert.equal(P("topics").wire, "properties.topics");
  assert.equal(G("topics").wire, "group.topics");
  assert.throws(() => M("nope"), QueryError);
});

test("the year is a facet, not a filter field", () => {
  for (const field of ["year", "year.properties.date"]) {
    for (const key of [`filter:${field}`, `exclude:${field}`]) {
      assert.throws(() => Query.fromParams({ [key]: ["2011"] }), QueryError);
    }
  }
});

// mirrors `test_aggregate_params` in tests/test_query.py; no fixture, since
// `toParams` always emits a metric
test("a bare facet groups an entity count", () => {
  const q = Query.fromParams({ facet: ["dataset"] });
  assert.deepEqual(
    q.aggregations.map((a) => a.key()),
    [new Agg("count", M("id"), [M("dataset")]).key()],
  );
  // ... but a query with no facet at all still has no aggregations
  assert.deepEqual(
    Query.fromParams({ "filter:schema": ["Payment"] }).aggregations,
    [],
  );
});

test("select builds a projection alongside the filter tree", () => {
  const q = new Query()
    .where(M({ schemata: "Document" }))
    .select(P("title"))
    .select(P("title"), P("fileName"));
  // deduped and ordered by wire spelling, as in Python
  assert.deepEqual(
    q.selection.map((r) => r.wire),
    ["properties.fileName", "properties.title"],
  );
  assert.deepEqual(q.toDict().select, [
    "properties.fileName",
    "properties.title",
  ]);
  assert.deepEqual(q.toParams().select, [
    "properties.fileName",
    "properties.title",
  ]);
  assert.equal(
    q.toRql(),
    "and(eq(schemata,Document),select(properties.fileName,properties.title))",
  );
  assert.deepEqual(
    Query.fromRql(q.toRql()).selection.map((r) => r.wire),
    ["properties.fileName", "properties.title"],
  );
  // a projection rides on the api request params too
  assert.equal(
    q.toRequestParams().getAll("select").join(","),
    "properties.fileName,properties.title",
  );
  // no projection serializes nothing
  assert.equal("select" in new Query().where(P({ name: "x" })).toDict(), false);
  // only a property or a property-type group projects, on every surface
  for (const ref of [M("dataset"), C("origin"), Year(), Year(P("date"))]) {
    assert.throws(() => new Query().select(ref), QueryError);
    assert.throws(() => Query.fromDict({ select: [ref.wire] }), QueryError);
    assert.throws(() => Query.fromParams({ select: [ref.wire] }), QueryError);
    assert.throws(() => Query.fromRql(`select(${ref.wire})`), QueryError);
  }
  assert.deepEqual(
    new Query().select(G("countries")).selection.map((r) => r.wire),
    ["group.countries"],
  );
});

test("facetSize sets the buckets of a facet", () => {
  const q = new Query()
    .aggregate(A({ sum: P("amountEur"), by: P("beneficiary") }))
    .facetSize(P("beneficiary"), 3);
  assert.deepEqual(q.toParams()["facet_size:properties.beneficiary"], ["3"]);
  assert.equal(
    q.toRequestParams().get("facet_size:properties.beneficiary"),
    "3",
  );
  for (const size of [0, 1.5, 1e15]) {
    assert.throws(() => q.facetSize(P("beneficiary"), size), QueryError);
  }
  for (const values of [["x"], ["1", "2"], ["²"], ["9".repeat(16)], [""]]) {
    assert.throws(
      () => Query.fromParams({ facet: ["year"], "facet_size:year": values }),
      QueryError,
    );
  }
});

test("limit and offset params are plain counts", () => {
  const q = Query.fromParams({ limit: ["5"], offset: ["10"] });
  assert.deepEqual(q.toDict(), { limit: 5, offset: 10 });
  assert.deepEqual(
    Query.fromParams({ limit: [""], offset: [""] }).toDict(),
    {},
  );
  for (const key of ["limit", "offset"]) {
    for (const value of ["-1", "x", "1.5", "²", "9".repeat(20)]) {
      assert.throws(() => Query.fromParams({ [key]: [value] }), QueryError);
    }
  }
});

test("facetFilter keeps the buckets whose metric passes", () => {
  const q = new Query()
    .aggregate(A({ sum: P("amountEur"), by: P("beneficiary") }))
    .facetFilter({ sum: P("amountEur"), gte: 1000000, lt: "2500.5" });
  const wires = [
    "sum:properties.amountEur:gte:1000000",
    "sum:properties.amountEur:lt:2500.5",
  ];
  assert.deepEqual(q.toParams().facet_filter, wires);
  assert.deepEqual(q.toRequestParams().getAll("facet_filter"), wires);
  assert.deepEqual(q.toDict().facet_filter, wires);
  assert.deepEqual(Query.fromString(q.toString()).toDict(), q.toDict());
  assert.deepEqual(Query.fromDict(q.toDict()).toDict(), q.toDict());
  // chained calls accumulate, a repeated bound is kept once
  const again = q.facetFilter({ sum: P("amountEur"), gte: "1000000" });
  assert.deepEqual(again.toDict(), q.toDict());
  // a number is spelled as in python: a whole one as an int, no exponent
  for (const [bound, wire] of [
    [10.0, "10"],
    [0.00005, "0.00005"],
    [1.5e-7, "0.00000015"],
    [-5e-7, "-0.0000005"],
  ] as [number, string][]) {
    assert.equal(
      q.facetFilter({ sum: P("amountEur"), gt: bound }).facetFilters[0].value,
      wire,
    );
  }
  assert.throws(() => q.facetFilter({ sum: P("amountEur") }), QueryError);
  assert.throws(
    () => q.facetFilter({ sum: P("amountEur"), max: P("amountEur"), gte: 1 }),
    QueryError,
  );
  // not a plain decimal, or outside sql's bigint
  for (const bound of [
    "1e6",
    "abc",
    "",
    "١٢٣",
    Infinity,
    1e20,
    1e21,
    "9".repeat(19),
  ]) {
    assert.throws(
      () => q.facetFilter({ sum: P("amountEur"), gte: bound }),
      QueryError,
    );
  }
  for (const wire of [
    "sum:properties.amountEur:eq:1",
    "sum:properties.amountEur:1",
    "sum:properties.amountEur:gte:1:2",
  ]) {
    assert.throws(() => Query.fromParams({ facet_filter: [wire] }), QueryError);
  }
});

test("facetOffset pages through the buckets of a facet", () => {
  const q = new Query()
    .aggregate(A({ sum: P("amountEur"), by: P("beneficiary") }))
    .facetOffset(P("beneficiary"), 50);
  assert.deepEqual(q.toParams()["facet_offset:properties.beneficiary"], ["50"]);
  assert.equal(
    q.toRequestParams().get("facet_offset:properties.beneficiary"),
    "50",
  );
  assert.deepEqual(q.toDict().facet_offset, {
    "properties.beneficiary": 50,
  });
  // zero is the default and is dropped
  const first = q.facetOffset(P("beneficiary"), 0);
  assert.deepEqual(first.facetOffsets, {});
  assert.equal("facet_offset" in first.toDict(), false);
  for (const offset of [-1, 1.5, 1e15]) {
    assert.throws(() => q.facetOffset(P("beneficiary"), offset), QueryError);
  }
  for (const values of [["x"], ["-1"], ["1", "2"], ["²"], ["9".repeat(20)]]) {
    assert.throws(
      () => Query.fromParams({ facet: ["year"], "facet_offset:year": values }),
      QueryError,
    );
  }
});

test("orderFacets ranks facet buckets by a metric", () => {
  const q = new Query()
    .aggregate(A({ sum: P("amountEur"), by: P("beneficiary") }))
    .orderFacets({ sum: P("amountEur") });
  assert.deepEqual(q.toParams().facet_sort, ["sum:properties.amountEur"]);
  assert.equal(
    q.toRequestParams().get("facet_sort"),
    "sum:properties.amountEur",
  );
  const asc = q.orderFacets({ sum: P("amountEur"), ascending: true });
  assert.equal(asc.toDict().facet_sort, "sum:properties.amountEur:asc");
  assert.equal(
    Query.fromString(asc.toString()).facetSort?.wire,
    asc.facetSort?.wire,
  );
  assert.throws(() => q.orderFacets({}), QueryError);
  assert.throws(
    () => Query.fromParams({ facet_sort: ["sum:properties.amountEur:up"] }),
    QueryError,
  );
});
