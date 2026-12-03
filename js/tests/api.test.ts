import assert from "node:assert/strict";
import { test } from "node:test";

import Api from "../api/index.js";
import { Query } from "../query/index.js";

// a fake `/entities` endpoint serving the requested page of `total` entities
function fakeEntities(total: number): typeof fetch {
  return (async (input: string | URL | Request) => {
    const url = new URL(String(input));
    const offset = Number(url.searchParams.get("offset") ?? 0);
    const limit = Number(url.searchParams.get("limit"));
    const size = Math.max(0, Math.min(limit, total - offset));
    const results = Array.from({ length: size }, (_, i) => ({
      id: `e${offset + i}`,
      schema: "Thing",
      properties: {},
    }));
    const next = offset + size < total ? "next" : null;
    return new Response(JSON.stringify({ results, next }));
  }) as typeof fetch;
}

test("getEntitiesAll advances by the results returned", async () => {
  const realFetch = globalThis.fetch;
  globalThis.fetch = fakeEntities(250);
  try {
    // unauthenticated, the requested 500 is clamped to a page of 100
    const api = new Api("http://api.test");
    const entities = await api.getEntitiesAll(new Query().slice(0, 500));
    assert.equal(entities.length, 250);
    assert.equal(new Set(entities.map((e) => e.id)).size, 250);
  } finally {
    globalThis.fetch = realFetch;
  }
});

test("network methods send the slots and the interval filters", async () => {
  const realFetch = globalThis.fetch;
  const urls: URL[] = [];
  const page = { via: [], results: [], entities: {}, total: 0 };
  globalThis.fetch = (async (input: string | URL | Request) => {
    urls.push(new URL(String(input)));
    return new Response(JSON.stringify(page));
  }) as typeof fetch;
  try {
    const api = new Api("http://api.test", "secret");
    const query = Query.fromString(
      "filter:schema=ProjectParticipant&exclude:properties.role=Lead",
    ).slice(0, 10);
    const via = [
      "ProjectParticipant:participant",
      "ProjectParticipant:project",
    ] as const;
    const res = await api.getNeighbors("org-1", query, { via });
    assert.deepEqual(res, page);
    await api.getPairs(query, { via });
    await api.getEgoNetwork("org-1", query, { via, size: 5 });

    const [neighbors, pairs, ego] = urls;
    assert.equal(neighbors.pathname, "/network/neighbors/org-1");
    assert.equal(pairs.pathname, "/network/pairs");
    assert.equal(ego.pathname, "/network/ego/org-1");
    for (const url of urls) {
      const params = url.searchParams;
      assert.equal(params.get("via"), via.join(","));
      assert.equal(params.get("filter:schema"), "ProjectParticipant");
      assert.equal(params.get("exclude:properties.role"), "Lead");
      assert.equal(params.get("limit"), "10");
      assert.equal(params.get("api_key"), "secret");
    }
    assert.equal(neighbors.searchParams.get("size"), null);
    assert.equal(ego.searchParams.get("size"), "5");
  } finally {
    globalThis.fetch = realFetch;
  }
});
