import {
  Agg,
  type AggFunc,
  aggregationsFromDict,
  aggregationsToDict,
  AGG_FUNCS,
  FACET_FILTER_OPS,
  FacetFilter,
  type FacetFilterSpec,
  FacetOrder,
  type FacetSortSpec,
  uniqueAggs,
  type ANode,
} from "./aggregations.js";
import {
  aggregationsToParams,
  exprToParams,
  type Params,
  paramsToAggregations,
  paramsToExpr,
  paramsToSelection,
  paramsToString,
  selectionToParams,
  stringToParams,
} from "./aleph.js";
import { QueryError } from "./exceptions.js";
import { AND, combine, Expr } from "./nodes.js";
import { refFromWire, type Ref } from "./refs.js";
import { parseRqlQuery, toRql } from "./rql.js";
import { byString } from "./util.js";

interface Slice {
  start: number;
  stop: number | null;
}

// a count on the wire (limit, offset, facet size / offset): ascii digits, few
// enough to be exact as a number
const COUNT = /^[0-9]{1,15}$/;
const MAX_COUNT = 10 ** 15 - 1;

/** The count a param holds (`limit`, `facet_size:<field>`, ...), `null` if absent or empty. */
function count(items: Params, key: string): number | null {
  const values = items[key] ?? [];
  if (values.length > 1) {
    throw new QueryError(`\`${key}\` takes a single value: \`${values}\``);
  }
  if (!values[0]) return null;
  if (!COUNT.test(values[0])) {
    throw new QueryError(`Invalid \`${key}\`: \`${values[0]}\``);
  }
  return parseInt(values[0], 10);
}

function makeSlice(limit: number | null, offset: number | null): Slice | null {
  if (limit === null && !offset) return null;
  const start = offset || 0;
  return { start, stop: limit !== null ? start + limit : null };
}

/** A single-property ordering: `new Sort(P("date"))`. */
export class Sort {
  readonly ref: Ref;
  readonly ascending: boolean;

  constructor(ref: Ref, ascending = true) {
    this.ref = ref;
    this.ascending = ascending;
  }

  /** The field's wire spelling, prefixed `-` when descending. */
  serialize(): string {
    return this.ascending ? this.ref.wire : `-${this.ref.wire}`;
  }

  static deserialize(value: string): Sort {
    const ascending = !value.startsWith("-");
    return new Sort(refFromWire(ascending ? value : value.slice(1)), ascending);
  }
}

export type ParamsInput = URLSearchParams | Record<string, string | string[]>;

function normalizeParams(args: ParamsInput): Params {
  const items: Params = {};
  if (
    typeof URLSearchParams !== "undefined" &&
    args instanceof URLSearchParams
  ) {
    for (const key of new Set(args.keys())) items[key] = args.getAll(key);
  } else {
    for (const [key, value] of Object.entries(args)) {
      items[key] = Array.isArray(value) ? value.map(String) : [String(value)];
    }
  }
  return items;
}

interface QueryInit {
  q?: Expr | null;
  aggregations?: Agg[];
  sort?: Sort | null;
  slice?: Slice | null;
  selection?: Ref[];
  facetSort?: FacetOrder | null;
  facetSizes?: Record<string, number>;
  facetFilters?: FacetFilter[];
  facetOffsets?: Record<string, number>;
}

/** Facet sizes keyed by wire spelling, in sorted key order. */
function sortedSizes(sizes: Record<string, number>): Record<string, number> {
  return Object.fromEntries(
    Object.keys(sizes)
      .sort(byString)
      .map((k) => [k, sizes[k]]),
  );
}

/** Facet offsets in sorted key order, without the default zero. */
function sortedOffsets(
  offsets: Record<string, number>,
): Record<string, number> {
  return sortedSizes(
    Object.fromEntries(Object.entries(offsets).filter(([, n]) => n !== 0)),
  );
}

/** Dedupe and order facet filters by their wire spelling, as the Python side does. */
function uniqueFilters(filters: FacetFilter[]): FacetFilter[] {
  const seen = new Map<string, FacetFilter>();
  for (const f of filters) seen.set(f.wire, f);
  return [...seen.values()].sort((a, b) => byString(a.wire, b.wire));
}

/** The `<name>:<field>=N` params, e.g. `facet_size:properties.beneficiary=50`. */
function facetNumbers(items: Params, name: string): Record<string, number> {
  const numbers: Record<string, number> = {};
  for (const key of Object.keys(items)) {
    if (!key.startsWith(`${name}:`)) continue;
    const number = count(items, key);
    if (number === null) throw new QueryError(`Invalid \`${key}\`: no value`);
    numbers[refFromWire(key.slice(name.length + 1)).wire] = number;
  }
  return numbers;
}

/** Dedupe and order refs by their wire spelling, as the Python side does. */
function uniqueRefs(refs: Ref[]): Ref[] {
  const seen = new Map<string, Ref>();
  for (const ref of refs) seen.set(ref.wire, ref);
  return [...seen.values()].sort((a, b) => byString(a.wire, b.wire));
}

/** A filter over FtM entities, mirroring the Python `ftmq.Query` serialization. */
export class Query {
  q: Expr | null;
  aggregations: Agg[];
  sort: Sort | null;
  sliceRange: Slice | null;
  selection: Ref[];
  facetSort: FacetOrder | null;
  facetSizes: Record<string, number>;
  facetFilters: FacetFilter[];
  facetOffsets: Record<string, number>;

  constructor(init: QueryInit = {}) {
    this.q = init.q ?? null;
    this.aggregations = uniqueAggs(init.aggregations ?? []);
    this.sort = init.sort ?? null;
    this.sliceRange = init.slice ?? null;
    this.selection = uniqueRefs(init.selection ?? []);
    for (const ref of this.selection) {
      if (ref.family !== "P" && ref.family !== "G") {
        throw new QueryError(
          `Cannot select \`${ref.wire}\`: only a property (\`P\`) or ` +
            "property-type group (`G`) can be projected",
        );
      }
    }
    this.facetSort = init.facetSort ?? null;
    this.facetSizes = sortedSizes(init.facetSizes ?? {});
    this.facetFilters = uniqueFilters(init.facetFilters ?? []);
    this.facetOffsets = sortedOffsets(init.facetOffsets ?? {});
  }

  private chain(patch: QueryInit): Query {
    return new Query({
      q: patch.q !== undefined ? patch.q : this.q,
      aggregations:
        patch.aggregations !== undefined
          ? patch.aggregations
          : this.aggregations,
      sort: patch.sort !== undefined ? patch.sort : this.sort,
      slice: patch.slice !== undefined ? patch.slice : this.sliceRange,
      selection:
        patch.selection !== undefined ? patch.selection : this.selection,
      facetSort:
        patch.facetSort !== undefined ? patch.facetSort : this.facetSort,
      facetSizes:
        patch.facetSizes !== undefined ? patch.facetSizes : this.facetSizes,
      facetFilters:
        patch.facetFilters !== undefined
          ? patch.facetFilters
          : this.facetFilters,
      facetOffsets:
        patch.facetOffsets !== undefined
          ? patch.facetOffsets
          : this.facetOffsets,
    });
  }

  /** AND another set of `M` / `P` / `G` / `C` nodes into the query. */
  where(...nodes: Expr[]): Query {
    const next = combine(nodes, AND);
    if (next === null) return this.chain({});
    const q = this.q === null ? next : this.q.and(next);
    return this.chain({ q });
  }

  /** Sort by a single property: `q.orderBy(P("date"), { ascending: false })`. */
  orderBy(ref: Ref, { ascending = true }: { ascending?: boolean } = {}): Query {
    return this.chain({ sort: new Sort(ref, ascending) });
  }

  /** Slice the result set (`q.slice(offset, offset + limit)`). */
  slice(start = 0, stop: number | null = null): Query {
    return this.chain({ slice: { start, stop } });
  }

  /** Add aggregation projections to the query. */
  aggregate(...nodes: ANode[]): Query {
    const aggs = [...this.aggregations];
    for (const node of nodes) aggs.push(...node.aggs);
    return this.chain({ aggregations: uniqueAggs(aggs) });
  }

  /** Rank facet buckets by a grouped metric: `q.orderFacets({ sum: P("amountEur") })`. */
  orderFacets(spec: FacetSortSpec): Query {
    const funcs = (Object.keys(spec) as (AggFunc | "ascending")[]).filter(
      (key) => key !== "ascending" && spec[key] !== undefined,
    ) as AggFunc[];
    if (funcs.length !== 1) {
      throw new QueryError("Facet sort takes exactly one `func: ref` pair");
    }
    const [func] = funcs;
    const facetSort = new FacetOrder(func, spec[func] as Ref, !!spec.ascending);
    return this.chain({ facetSort });
  }

  /** Set how many buckets a facet returns: `q.facetSize(P("beneficiary"), 50)`. */
  facetSize(ref: Ref, size: number): Query {
    if (!Number.isInteger(size) || size < 1 || size > MAX_COUNT) {
      throw new QueryError(
        `Invalid facet size for \`${ref.wire}\`: \`${size}\``,
      );
    }
    return this.chain({ facetSizes: { ...this.facetSizes, [ref.wire]: size } });
  }

  /** Keep the facet buckets whose grouped metric passes the bounds:
   * `q.facetFilter({ sum: P("amountEur"), gte: 1000000 })`. Chained calls AND. */
  facetFilter(spec: FacetFilterSpec): Query {
    const funcs = [...AGG_FUNCS].filter((func) => spec[func] !== undefined);
    if (funcs.length !== 1) {
      throw new QueryError("Facet filter takes exactly one `func: ref` pair");
    }
    const [func] = funcs;
    const filters = FACET_FILTER_OPS.filter((op) => spec[op] !== undefined).map(
      (op) => new FacetFilter(func, spec[func] as Ref, op, spec[op]!),
    );
    if (!filters.length) {
      throw new QueryError(
        "Facet filter takes a bound: `gt`, `gte`, `lt` or `lte`",
      );
    }
    return this.chain({ facetFilters: [...this.facetFilters, ...filters] });
  }

  /** Skip the first (ranked) buckets of a facet: `q.facetOffset(P("beneficiary"), 50)`. */
  facetOffset(ref: Ref, offset: number): Query {
    if (!Number.isInteger(offset) || offset < 0 || offset > MAX_COUNT) {
      throw new QueryError(
        `Invalid facet offset for \`${ref.wire}\`: \`${offset}\``,
      );
    }
    return this.chain({
      facetOffsets: { ...this.facetOffsets, [ref.wire]: offset },
    });
  }

  /** Project matching entities to the given `P` / `G` refs (not a filter). */
  select(...refs: Ref[]): Query {
    return this.chain({ selection: uniqueRefs([...this.selection, ...refs]) });
  }

  get limit(): number | null {
    if (this.sliceRange === null) return null;
    const { start, stop } = this.sliceRange;
    if (start && stop) return stop - start;
    return stop === null ? null : stop;
  }

  get offset(): number | null {
    if (this.sliceRange === null) return null;
    return this.sliceRange.start || 0;
  }

  private leafValues(
    predicate: (leaf: { family: string; field: string }) => boolean,
  ): Set<string> {
    const names = new Set<string>();
    if (this.q) {
      for (const leaf of this.q.iterLeaves()) {
        if (predicate(leaf)) {
          const value = leaf.value;
          if (Array.isArray(value)) value.forEach((v) => names.add(v));
          else if (typeof value === "string") names.add(value);
        }
      }
    }
    return names;
  }

  get datasets(): Set<string> {
    return this.leafValues((l) => l.family === "M" && l.field === "dataset");
  }

  get schemata(): Set<string> {
    return this.leafValues(
      (l) =>
        l.family === "M" && (l.field === "schema" || l.field === "schemata"),
    );
  }

  get countries(): Set<string> {
    return this.leafValues((l) => l.family === "G" && l.field === "countries");
  }

  toDict(): Record<string, any> {
    const data: Record<string, any> = {};
    if (this.q && !this.q.isEmpty) data.q = this.q.toDict();
    if (this.sort) data.order_by = this.sort.serialize();
    if (this.sliceRange) {
      data.limit = this.limit;
      data.offset = this.offset;
    }
    if (this.aggregations.length) {
      data.aggregations = aggregationsToDict(this.aggregations);
    }
    if (this.facetSort) data.facet_sort = this.facetSort.wire;
    if (Object.keys(this.facetSizes).length) data.facet_size = this.facetSizes;
    if (this.facetFilters.length) {
      data.facet_filter = this.facetFilters.map((f) => f.wire);
    }
    if (Object.keys(this.facetOffsets).length) {
      data.facet_offset = this.facetOffsets;
    }
    if (this.selection.length) {
      data.select = this.selection.map((ref) => ref.wire);
    }
    return data;
  }

  static fromDict(data: Record<string, any>): Query {
    const q = data.q ? Expr.fromDict(data.q) : null;
    let sort: Sort | null = null;
    if (data.order_by) {
      sort = Sort.deserialize(String(data.order_by));
    }
    const slice = makeSlice(data.limit ?? null, data.offset ?? null);
    const aggregations = data.aggregations
      ? aggregationsFromDict(data.aggregations)
      : [];
    const selection = (data.select ?? []).map((f: string) =>
      refFromWire(String(f)),
    );
    const facetSort = data.facet_sort
      ? FacetOrder.fromWire(String(data.facet_sort))
      : null;
    const facetSizes = data.facet_size ?? {};
    const facetFilters = (data.facet_filter ?? []).map((f: string) =>
      FacetFilter.fromWire(String(f)),
    );
    const facetOffsets = data.facet_offset ?? {};
    return new Query({
      q,
      sort,
      slice,
      aggregations,
      selection,
      facetSort,
      facetSizes,
      facetFilters,
      facetOffsets,
    });
  }

  /** The facet params: `facet_sort`, `facet_size:`, `facet_filter`, `facet_offset:`. */
  private facetParams(): Params {
    const params: Params = {};
    if (this.facetSort) params.facet_sort = [this.facetSort.wire];
    for (const [field, size] of Object.entries(this.facetSizes)) {
      params[`facet_size:${field}`] = [String(size)];
    }
    if (this.facetFilters.length) {
      params.facet_filter = this.facetFilters.map((f) => f.wire);
    }
    for (const [field, offset] of Object.entries(this.facetOffsets)) {
      params[`facet_offset:${field}`] = [String(offset)];
    }
    return params;
  }

  toParams(): Params {
    const params: Params = { ...exprToParams(this.q) };
    if (this.aggregations.length) {
      Object.assign(params, aggregationsToParams(this.aggregations));
    }
    Object.assign(params, this.facetParams());
    Object.assign(params, selectionToParams(this.selection));
    if (this.sort) {
      const direction = this.sort.ascending ? "asc" : "desc";
      params.sort = [`${this.sort.ref.wire}:${direction}`];
    }
    if (this.sliceRange) {
      if (this.offset) params.offset = [String(this.offset)];
      if (this.limit !== null) params.limit = [String(this.limit)];
    }
    return params;
  }

  static fromParams(args: ParamsInput): Query {
    const items = normalizeParams(args);
    const q = paramsToExpr(items);
    const aggs = paramsToAggregations(items);
    let sort: Sort | null = null;
    if (items.sort) {
      if (items.sort.length > 1) {
        throw new QueryError("Multi-field sort is not supported");
      }
      const value = items.sort[0];
      const idx = value.indexOf(":");
      const field = idx < 0 ? value : value.slice(0, idx);
      const direction = idx < 0 ? "" : value.slice(idx + 1);
      sort = new Sort(refFromWire(field), direction !== "desc");
    }
    let facetSort: FacetOrder | null = null;
    if (items.facet_sort) {
      if (items.facet_sort.length > 1) {
        throw new QueryError("Multi-field facet sort is not supported");
      }
      facetSort = FacetOrder.fromWire(items.facet_sort[0]);
    }
    const facetFilters = (items.facet_filter ?? []).map((f) =>
      FacetFilter.fromWire(f),
    );
    const slice = makeSlice(count(items, "limit"), count(items, "offset"));
    return new Query({
      q,
      sort,
      slice,
      aggregations: aggs,
      selection: paramsToSelection(items),
      facetSort,
      facetSizes: facetNumbers(items, "facet_size"),
      facetFilters,
      facetOffsets: facetNumbers(items, "facet_offset"),
    });
  }

  toString(): string {
    return paramsToString(this.toParams());
  }

  static fromString(value: string): Query {
    const s = value.startsWith("?") ? value.slice(1) : value;
    return Query.fromParams(stringToParams(s));
  }

  toRql(): string {
    return toRql(this.q, this.aggregations, this.selection);
  }

  static fromRql(value: string): Query {
    const [q, aggregations, selection] = parseRqlQuery(value);
    return new Query({ q, aggregations, selection });
  }

  /** Api request params: flat Aleph params, or `rql=` for a nested tree. */
  toRequestParams(): URLSearchParams {
    let params: Params;
    try {
      params = { ...exprToParams(this.q) };
    } catch (error) {
      if (!(error instanceof QueryError)) throw error;
      params = {};
      if (this.q && !this.q.isEmpty) params.rql = [toRql(this.q, [])];
    }
    if (this.aggregations.length) {
      Object.assign(params, aggregationsToParams(this.aggregations));
    }
    Object.assign(params, this.facetParams());
    Object.assign(params, selectionToParams(this.selection));
    if (this.sort) {
      const direction = this.sort.ascending ? "asc" : "desc";
      params.sort = [`${this.sort.ref.wire}:${direction}`];
    }
    if (this.sliceRange) {
      if (this.offset) params.offset = [String(this.offset)];
      if (this.limit !== null) params.limit = [String(this.limit)];
    }
    const usp = new URLSearchParams();
    for (const key of Object.keys(params).sort(byString)) {
      for (const value of params[key]) usp.append(key, value);
    }
    return usp;
  }
}
