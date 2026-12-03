import type { IEntityDatum } from "@opensanctions/followthemoney";

import { Query } from "../query/index.js";
import type { ICatalog, IDataset } from "./model.js";
import type {
  IAutocompleteResult,
  IEntitiesResult,
  INetworkPage,
  INetworkParams,
  INetworkResult,
  IRetrieveParams,
} from "./types.js";
import { clampLimit } from "./util.js";

type ApiError = {
  detail: string[];
};

// non-query request params, as sent
type IRequestParams = IRetrieveParams | { via?: string; size?: number };

function networkParams(params: INetworkParams): IRequestParams {
  return { via: params.via?.join(","), size: params.size };
}

export * from "./model.js";
export * from "./types.js";
export * from "./util.js";

export default class Api {
  private endpoint: string;
  private api_key?: string;

  constructor(endpoint: string, api_key?: string) {
    this.endpoint = endpoint;
    this.api_key = api_key;
  }

  async getCatalog(opts: RequestInit = {}): Promise<ICatalog> {
    return await this.get("catalog", opts);
  }

  async getDataset(dataset: string, opts: RequestInit = {}): Promise<IDataset> {
    return await this.get(`catalog/${dataset}`, opts);
  }

  async getEntity(
    id: string,
    retrieve: IRetrieveParams = { nested: true },
    opts: RequestInit = {},
  ): Promise<IEntityDatum> {
    return await this.get(`entities/${id}`, opts, undefined, retrieve);
  }

  /** Fetch entities for a query (`retrieve.q` runs a full-text search). */
  async getEntities(
    query: Query = new Query(),
    retrieve: IRetrieveParams = {},
    opts: RequestInit = {},
  ): Promise<IEntitiesResult> {
    return await this.get("entities", opts, query, retrieve);
  }

  async getEntitiesAll(
    query: Query = new Query(),
    retrieve: IRetrieveParams = {},
  ): Promise<IEntityDatum[]> {
    const limit = query.limit ?? 100;
    let offset = query.offset ?? 0;
    let entities: IEntityDatum[] = [];
    for (;;) {
      const res = await this.getEntities(
        query.slice(offset, offset + limit),
        retrieve,
      );
      entities = [...entities, ...res.results];
      if (!res.next || res.results.length === 0) return entities;
      offset += res.results.length; // the api may clamp the limit
    }
  }

  async autocomplete(
    q: string,
    opts: RequestInit = {},
  ): Promise<IAutocompleteResult> {
    return await this.get("autocomplete", opts, undefined, { q });
  }

  /** Entities that share the most with an entity; the query filters the intervals. */
  async getNeighbors(
    id: string,
    query: Query = new Query(),
    params: INetworkParams = {},
    opts: RequestInit = {},
  ): Promise<INetworkPage> {
    const path = `network/neighbors/${id}`;
    return await this.get(path, opts, query, networkParams(params));
  }

  /** Pairs of entities that share the most; the query filters the intervals. */
  async getPairs(
    query: Query = new Query(),
    params: INetworkParams = {},
    opts: RequestInit = {},
  ): Promise<INetworkPage> {
    return await this.get("network/pairs", opts, query, networkParams(params));
  }

  /** An entity, its top neighbors and the links among them. */
  async getEgoNetwork(
    id: string,
    query: Query = new Query(),
    params: INetworkParams = {},
    opts: RequestInit = {},
  ): Promise<INetworkResult> {
    const path = `network/ego/${id}`;
    return await this.get(path, opts, query, networkParams(params));
  }

  onNotFound(error: ApiError): any {
    const errorMsg = error.detail.join("; ");
    console.log("404 NOT FOUND", errorMsg);
    throw new Error(errorMsg);
  }

  onError(status: number, error: ApiError): any {
    const errorMsg = error.detail.join("; ");
    console.log(status, errorMsg);
    throw new Error(errorMsg);
  }

  // the query (see `Query.toRequestParams`), retrieve params and api key
  private params(
    query?: Query,
    retrieve: IRequestParams = {},
  ): URLSearchParams {
    let params = new URLSearchParams();
    if (query) {
      const authenticated = !!this.api_key;
      const limit = clampLimit(query.limit, authenticated);
      const offset = query.offset ?? 0;
      params = query.slice(offset, offset + limit).toRequestParams();
    }
    for (const [key, value] of Object.entries(retrieve)) {
      if (value !== undefined) params.set(key, String(value));
    }
    // server-side only: the api key lifts the public limits
    if (this.api_key) params.set("api_key", this.api_key);
    return params;
  }

  async get(
    path: string,
    opts: RequestInit = {},
    query?: Query,
    retrieve: IRequestParams = {},
  ): Promise<any> {
    const url = `${this.endpoint}/${path}?${this.params(query, retrieve)}`;
    const res = await fetch(url, opts);
    if (res.ok) {
      return await res.json();
    }
    if (res.status >= 400 && res.status < 600) {
      const error = await res.json();
      if (res.status === 404) {
        this.onNotFound(error);
      } else {
        this.onError(res.status, error);
      }
    }
  }
}

// typed fetchers for a full url
async function fetcher(url: string, opts: RequestInit = {}): Promise<any> {
  const res = await fetch(url, opts);
  if (res.ok) {
    return await res.json();
  }
  throw new Error(`Fetch error: ${res.status} ${res.statusText}`);
}

export async function getCatalog(
  url: string,
  opts: RequestInit = {},
): Promise<ICatalog> {
  return fetcher(url, opts);
}

export async function getDataset(
  url: string,
  opts: RequestInit = {},
): Promise<IDataset> {
  return fetcher(url, opts);
}

export async function getEntity(
  url: string,
  opts: RequestInit = {},
): Promise<IEntityDatum> {
  return fetcher(url, opts);
}
