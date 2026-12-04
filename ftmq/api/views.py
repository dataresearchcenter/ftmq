from functools import cache

from anystore.decorators import anycache
from anystore.store import Store
from anystore.store import get_store as get_anystore
from anystore.util import make_data_checksum
from fastapi import HTTPException, Request
from fastapi.responses import RedirectResponse
from followthemoney import StatementEntity, ValueEntity, registry

from ftmq.api.query import RetrieveParams, build_query, params_from_request
from ftmq.api.serialize import (
    AutocompleteResponse,
    EntitiesResponse,
    EntityResponse,
    NetworkPage,
    NetworkResponse,
    with_bucket_counts,
)
from ftmq.api.settings import settings
from ftmq.api.store import (
    get_catalog,
    get_dataset,
    get_entities,
    get_entity,
    get_existing_ids,
    get_loader,
    get_lookup_ids,
    get_network,
    get_projection,
    get_store,
    get_view,
    shape,
)
from ftmq.model import Catalog, Dataset
from ftmq.network import Link, Projection, edge_slots
from ftmq.query import Query, QueryError
from ftmq.search.store import get_store as get_search_store
from ftmq.util import get_dehydrated_entity, must_str


def get_cache_key(request: Request, *args, **kwargs) -> str | None:
    if not settings.use_cache:
        return None
    url = request.url
    return f"{url.hostname}{url.path}/{make_data_checksum(url.query)}"


@cache
def get_cache() -> Store:
    return get_anystore(**settings.cache.model_dump())


def get_nested(
    entities: list[StatementEntity | ValueEntity], params: RetrieveParams
) -> list:
    """The entities the given ones reference, to inline with `nested=true`."""
    if not params.nested:
        return []
    ids = [
        value
        for entity in entities
        for prop, value in entity.itervalues()
        if prop.type == registry.entity
    ]
    adjacents = get_loader().get_many(StatementEntity, ids).values()
    if params.dehydrate_nested:
        return [get_dehydrated_entity(e) for e in adjacents]
    return list(adjacents)


@anycache(store=get_cache(), key_func=get_cache_key, model=Catalog)
def dataset_list(request: Request) -> Catalog:
    catalog = get_catalog()
    for dataset in catalog.datasets:
        dataset.apply_stats(get_view(dataset.name).stats())
    return catalog


@anycache(store=get_cache(), key_func=get_cache_key, model=Dataset)
def dataset_detail(request: Request, name: str) -> Dataset:
    dataset = get_dataset(name)
    dataset.apply_stats(get_view(name).stats())
    return dataset


@anycache(store=get_cache(), key_func=get_cache_key, model=EntitiesResponse)
def entity_list(
    request: Request,
    retrieve_params: RetrieveParams,
    authenticated: bool | None = False,
) -> EntitiesResponse:
    view = get_view()
    try:
        query = build_query(request, authenticated)
        q = request.query_params.get("q")
        if q:
            # full-text search: dehydrated hits, no aggregations / stats
            if len(q) < settings.min_search_length:
                raise HTTPException(400, [f"Invalid search query: `{q}`"])
            hits = [e.to_proxy() for e in get_search_store().search(q, query)]
            offset = query.offset or 0
            return EntitiesResponse.from_view(
                request=request,
                entities=hits[offset : offset + (query.limit or 0)],
                query=query,
                total=len(hits),
                query_q=q,
            )
        ids = None if retrieve_params.stats else get_lookup_ids(query)
        if ids is not None:
            ids = get_existing_ids(ids)
            offset = query.offset or 0
            # only the page through the loader, which may hold it already
            page = ids[offset : offset + (query.limit or 0)]
            found = get_loader().get_many(StatementEntity, page).values()
            shaped = [shape(e, retrieve_params) for e in found]
            return EntitiesResponse.from_view(
                request=request,
                entities=shaped,
                query=query,
                adjacents=get_nested(shaped, retrieve_params),
                total=len(ids),
            )
        entities: list[StatementEntity | ValueEntity] = []
        # `limit=0` asks for aggregations / stats only
        if query.limit != 0:
            entities = [shape(e, retrieve_params) for e in view.query(query)]
        stats = view.stats(query) if retrieve_params.stats else None
        return EntitiesResponse.from_view(
            request=request,
            entities=entities,
            query=query,
            adjacents=get_nested(entities, retrieve_params),
            stats=stats,
            total=stats.entity_count if stats else view.count(query),
            aggregations=view.aggregations(with_bucket_counts(query)),
        )
    except QueryError as e:
        raise HTTPException(400, detail=[str(e)])


@anycache(store=get_cache(), key_func=get_cache_key, model=EntityResponse)
def entity_response(
    request: Request,
    entity_id: str,
    retrieve_params: RetrieveParams,
) -> EntityResponse:
    entity = get_entity(entity_id, retrieve_params)
    adjacents = get_nested([entity], retrieve_params)
    return EntityResponse.from_proxy(entity, adjacents)


def entity_detail(
    request: Request,
    entity_id: str,
    retrieve_params: RetrieveParams,
) -> EntityResponse | RedirectResponse:
    entity = entity_response(request, entity_id, retrieve_params)
    if entity.id != entity_id:  # merged into another entity
        path = f"{request.url.path.rsplit('/', 1)[0]}/{entity.id}"
        response = RedirectResponse(str(request.url.replace(path=path)))
        response.headers["X-Entity-ID"] = entity.id
        response.headers["X-Entity-Schema"] = entity.schema_
        return response
    return entity


@anycache(store=get_cache(), key_func=get_cache_key, model=AutocompleteResponse)
def autocomplete(request: Request, q: str) -> AutocompleteResponse:
    if len(q) < settings.min_search_length:
        raise HTTPException(400, [f"Invalid search query: `{q}`"])
    store = get_search_store()
    return AutocompleteResponse(candidates=store.autocomplete(q))


def get_via(request: Request, via: str | None) -> tuple[str, str]:
    """The two slots of a network request: `via=<slot>,<slot>`, or else the edge
    schema of a single `filter:schema`."""
    if via:
        slots = via.split(",")
        if len(slots) != 2:
            raise HTTPException(400, [f"Invalid via: `{via}` - need two slots"])
        return slots[0], slots[1]
    schemata = params_from_request(request).get("filter:schema", [])
    if len(schemata) == 1:
        try:
            return edge_slots(schemata[0])
        except ValueError:
            pass
    raise HTTPException(
        400,
        [
            "Missing `via=<slot>,<slot>`, e.g. "
            "`via=ProjectParticipant:participant,ProjectParticipant:project`"
        ],
    )


def get_network_projection(
    request: Request, via: str | None, authenticated: bool | None
) -> tuple[Query, tuple[str, str], Projection]:
    try:
        query = build_query(request, authenticated)
        slots = get_via(request, via)
        return query, slots, get_projection(query, slots)
    except QueryError as e:
        raise HTTPException(400, detail=[str(e)])


def get_node(entity_id: str) -> str:
    """The canonical id of a thing in the network."""
    node = get_store().linker.get_canonical(entity_id)
    network = get_network()
    try:
        network.get_thing(node)
    except KeyError:
        raise HTTPException(404, detail=[f"Entity `{entity_id}` not in the network."])
    return node


def get_link_entities(links: list[Link], *ids: str) -> dict[str, EntityResponse]:
    ids_ = {*ids, *(link.source for link in links), *(link.target for link in links)}
    return {must_str(e.id): EntityResponse.from_proxy(e) for e in get_entities(ids_)}


@anycache(store=get_cache(), key_func=get_cache_key, model=NetworkPage)
def network_neighbors(
    request: Request,
    entity_id: str,
    via: str | None = None,
    authenticated: bool | None = False,
) -> NetworkPage:
    node = get_node(entity_id)
    query, slots, projection = get_network_projection(request, via, authenticated)
    offset = query.offset or 0
    page = projection.neighbors(node, query.limit, offset, settings.network_shared)
    return NetworkPage(
        via=list(slots),
        results=page.results,
        entities=get_link_entities(page.results, node),
        total=page.total,
        limit=query.limit or 0,
        offset=offset,
    )


@anycache(store=get_cache(), key_func=get_cache_key, model=NetworkPage)
def network_pairs(
    request: Request,
    via: str | None = None,
    authenticated: bool | None = False,
) -> NetworkPage:
    query, slots, projection = get_network_projection(request, via, authenticated)
    offset = query.offset or 0
    try:
        page = projection.pairs(
            query.limit,
            offset,
            settings.network_shared,
            max_pairs=settings.network_max_pairs,
        )
    except QueryError as e:
        raise HTTPException(400, detail=[str(e)])
    return NetworkPage(
        via=list(slots),
        results=page.results,
        entities=get_link_entities(page.results),
        total=page.total,
        limit=query.limit or 0,
        offset=offset,
    )


@anycache(store=get_cache(), key_func=get_cache_key, model=NetworkResponse)
def network_ego(
    request: Request,
    entity_id: str,
    via: str | None = None,
    size: int | None = None,
    authenticated: bool | None = False,
) -> NetworkResponse:
    node = get_node(entity_id)
    _, slots, projection = get_network_projection(request, via, authenticated)
    size = settings.network_ego_size if size is None else size
    if not authenticated:
        size = min(size, settings.network_ego_size)
    results = projection.ego(node, size)
    return NetworkResponse(
        via=list(slots),
        results=results,
        entities=get_link_entities(results, node),
    )
