import { QueryError } from "./exceptions.js";
import { refFromWire, type Ref } from "./refs.js";
import { byString, ensureList } from "./util.js";

export type AggFunc = "min" | "max" | "sum" | "avg" | "count";
export const AGG_FUNCS = new Set<AggFunc>([
  "min",
  "max",
  "sum",
  "avg",
  "count",
]);

/** An immutable aggregation spec: a function over a ref, optionally grouped. */
export class Agg {
  readonly func: AggFunc;
  readonly ref: Ref;
  readonly groups: Ref[];

  constructor(func: AggFunc, ref: Ref, groups: Ref[] = []) {
    if (!AGG_FUNCS.has(func)) {
      throw new QueryError(`Invalid aggregation function: \`${func}\``);
    }
    this.func = func;
    this.ref = ref;
    this.groups = [...groups].sort((a, b) => byString(a.wire, b.wire));
  }

  /** The wire spelling of the aggregated field. */
  get field(): string {
    return this.ref.wire;
  }

  /** A stable identity key for de-duplication. */
  key(): string {
    return `${this.func}:${this.field}:${this.groups.map((g) => g.wire).join(",")}`;
  }
}

/** An aggregation node: `A({ sum: P("amountEur"), by: G("countries") })`. */
export interface ANode {
  aggs: Agg[];
}

export type ASpec = { by?: Ref | Ref[] } & Partial<
  Record<AggFunc, Ref | Ref[]>
>;

export function A(spec: ASpec): ANode {
  const groups = ensureList(spec.by) as Ref[];
  const aggs: Agg[] = [];
  for (const func of ["min", "max", "sum", "avg", "count"] as AggFunc[]) {
    const refs = spec[func];
    if (refs === undefined) continue;
    for (const ref of ensureList(refs) as Ref[]) {
      aggs.push(new Agg(func, ref, groups));
    }
  }
  if (aggs.length === 0) {
    throw new QueryError("Empty aggregation: pass at least one `func=<ref>`");
  }
  return { aggs };
}

/** De-duplicate aggregation specs by identity. */
export function uniqueAggs(aggs: Agg[]): Agg[] {
  const seen = new Map<string, Agg>();
  for (const agg of aggs) seen.set(agg.key(), agg);
  return [...seen.values()];
}

/** Serialize specs to the `toDict` shape: sorted `{func, field, by?}` items. */
export function aggregationsToDict(aggs: Agg[]): Record<string, any>[] {
  const sorted = [...aggs].sort(
    (a, b) =>
      byString(a.func, b.func) ||
      byString(a.field, b.field) ||
      byString(
        a.groups.map((g) => g.wire).join(","),
        b.groups.map((g) => g.wire).join(","),
      ),
  );
  return sorted.map((agg) => {
    const spec: Record<string, any> = { func: agg.func, field: agg.field };
    if (agg.groups.length) spec.by = agg.groups.map((g) => g.wire);
    return spec;
  });
}

/** Rebuild specs from `aggregationsToDict` output. */
export function aggregationsFromDict(data: Record<string, any>[]): Agg[] {
  return data.map(
    (spec) =>
      new Agg(
        spec.func as AggFunc,
        refFromWire(String(spec.field)),
        ensureList(spec.by).map((g) => refFromWire(String(g))),
      ),
  );
}

/** Ranks facet buckets by a grouped metric: `<func>:<field>[:asc]`. */
export class FacetOrder {
  readonly func: AggFunc;
  readonly ref: Ref;
  readonly ascending: boolean;

  constructor(func: AggFunc, ref: Ref, ascending = false) {
    if (!AGG_FUNCS.has(func)) {
      throw new QueryError(`Invalid aggregation function: \`${func}\``);
    }
    this.func = func;
    this.ref = ref;
    this.ascending = ascending;
  }

  /** E.g. `sum:properties.amountEur` or `count:id:asc`. */
  get wire(): string {
    const wire = `${this.func}:${this.ref.wire}`;
    return this.ascending ? `${wire}:asc` : wire;
  }

  /** Parse the wire spelling (`:desc` is accepted too). */
  static fromWire(value: string): FacetOrder {
    const [func, field = "", direction = "", ...rest] = value.split(":");
    if (rest.length || !["", "asc", "desc"].includes(direction)) {
      throw new QueryError(
        `Invalid facet sort: \`${value}\` - expected \`<func>:<field>[:asc]\``,
      );
    }
    return new FacetOrder(
      func as AggFunc,
      refFromWire(field),
      direction === "asc",
    );
  }
}

/** `orderFacets` input: one `func: ref` pair plus the direction. */
export type FacetSortSpec = { ascending?: boolean } & Partial<
  Record<AggFunc, Ref>
>;

export type FacetFilterOp = "gt" | "gte" | "lt" | "lte";
export const FACET_FILTER_OPS: FacetFilterOp[] = ["gt", "gte", "lt", "lte"];
// a facet filter's bound: a plain decimal, spelled the same in python and js,
// its integer part inside sql's bigint
const THRESHOLD = /^-?[0-9]{1,18}(\.[0-9]+)?$/;

/** A number without the exponent javascript spells a small one with. */
function plainDecimal(value: number): string {
  const [mantissa, exponent] = String(value).split("e-");
  if (exponent === undefined) return mantissa;
  const digits = mantissa.replace(/[-.]/g, "");
  return `${value < 0 ? "-" : ""}0.${"0".repeat(Number(exponent) - 1)}${digits}`;
}

/** Keeps the facet buckets whose grouped metric passes a bound: `<func>:<field>:<op>:<value>`. */
export class FacetFilter {
  readonly func: AggFunc;
  readonly ref: Ref;
  readonly op: FacetFilterOp;
  readonly value: string;

  constructor(
    func: AggFunc,
    ref: Ref,
    op: FacetFilterOp,
    value: number | string,
  ) {
    if (!AGG_FUNCS.has(func)) {
      throw new QueryError(`Invalid aggregation function: \`${func}\``);
    }
    if (!FACET_FILTER_OPS.includes(op)) {
      throw new QueryError(
        `Invalid facet filter comparator: \`${op}\` - one of (${FACET_FILTER_OPS.join(", ")})`,
      );
    }
    const bound =
      typeof value === "number" ? plainDecimal(value) : String(value);
    if (!THRESHOLD.test(bound)) {
      throw new QueryError(
        `Invalid facet filter bound: \`${value}\` - not a plain decimal of at most 18 integer digits`,
      );
    }
    this.func = func;
    this.ref = ref;
    this.op = op;
    this.value = bound;
  }

  /** E.g. `sum:properties.amountEur:gte:1000000`. */
  get wire(): string {
    return `${this.func}:${this.ref.wire}:${this.op}:${this.value}`;
  }

  /** Parse the wire spelling. */
  static fromWire(value: string): FacetFilter {
    const parts = value.split(":");
    if (parts.length !== 4) {
      throw new QueryError(
        `Invalid facet filter: \`${value}\` - expected \`<func>:<field>:<op>:<value>\``,
      );
    }
    const [func, field, op, bound] = parts;
    return new FacetFilter(
      func as AggFunc,
      refFromWire(field),
      op as FacetFilterOp,
      bound,
    );
  }
}

/** `facetFilter` input: one `func: ref` pair and at least one bound. */
export type FacetFilterSpec = Partial<Record<FacetFilterOp, number | string>> &
  Partial<Record<AggFunc, Ref>>;
