import type { IEntityDatum } from "@opensanctions/followthemoney";

import type { IDatasetStats } from "./model.js";

/** Non-query request params: response-shaping flags and the `q` search term. */
export interface IRetrieveParams {
  readonly nested?: boolean;
  readonly featured?: boolean;
  readonly dehydrate?: boolean;
  readonly dehydrate_nested?: boolean;
  readonly stats?: boolean;
  readonly q?: string;
}

// ungrouped aggregations, Aleph `metrics`: `{prop: {func: value}}`
export type IMetrics = {
  readonly [prop: string]: { readonly [func: string]: number };
};

// a facet bucket: its entity `count` and its `metrics`
export interface IFacetValue {
  readonly value: string;
  readonly label: string;
  readonly count: number;
  readonly metrics: IMetrics;
}

// grouped aggregations, Aleph `facets`: the top buckets (a page of them with
// `facet_offset`), `total` distinct values or, under a `facet_filter`, passing buckets
export type IFacets = {
  readonly [field: string]: {
    readonly values: IFacetValue[];
    readonly total: number;
  };
};

// the api echoes back the canonical query serialization (`Query.toDict`)
export type IQueryDict = Record<string, any>;

/** The list / search response, matching the OpenAleph api v2 envelope. */
export interface IEntitiesResult {
  readonly status: string;
  readonly results: IEntityDatum[];
  readonly total: number;
  readonly total_type: string;
  readonly page: number;
  readonly pages: number;
  readonly limit: number;
  readonly offset: number;
  readonly next: string | null;
  readonly previous: string | null;
  readonly facets: IFacets;
  readonly metrics: IMetrics;
  readonly filters: Record<string, string[]>;
  readonly query_q: string | null;
  // ftmq extensions (additive)
  readonly query: IQueryDict;
  readonly stats: IDatasetStats | null;
  readonly links: Record<string, string>;
}

export interface IAutocompleteItem {
  readonly id: string;
  readonly name: string;
}

export interface IAutocompleteResult {
  readonly candidates: IAutocompleteItem[];
}

/** Params of the `/network` endpoints, besides the query that filters the intervals. */
export interface INetworkParams {
  /** two slots `<schema>:<property>`: link the entities of the first by the entities of the second they share */
  readonly via?: readonly [string, string];
  /** ego network: the number of neighbors */
  readonly size?: number;
}

/** Two entities, the number of entities they share and the first of their ids. */
export interface INetworkLink {
  readonly source: string;
  readonly target: string;
  readonly count: number;
  readonly shared: string[];
}

/**
 * Network links, with the (dehydrated) entities they connect by id. A link to
 * an id the store has no entity for has no entry in `entities`.
 */
export interface INetworkResult {
  readonly via: [string, string];
  readonly results: INetworkLink[];
  readonly entities: Partial<Record<string, IEntityDatum>>;
}

/** A page of network links. */
export interface INetworkPage extends INetworkResult {
  readonly total: number;
  readonly limit: number;
  readonly offset: number;
}
