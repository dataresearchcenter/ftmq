from collections.abc import Iterable, Iterator
from functools import cache
from threading import Lock
from typing import TYPE_CHECKING, Literal, TypeAlias

import orjson
from anystore.interface import Loader
from anystore.logging import get_logger
from anystore.store import get_store as get_anystore
from fastapi import HTTPException
from followthemoney import Statement, StatementEntity, ValueEntity

from ftmq.api.settings import settings
from ftmq.model import Catalog, Dataset
from ftmq.network import Network, Projection
from ftmq.query import M, Query
from ftmq.query.leaves import EntityIdLeaf, IdLeaf
from ftmq.store import Store
from ftmq.store import get_store as _get_store
from ftmq.store.base import View, get_linker
from ftmq.store.sql import SQLQueryView
from ftmq.util import get_dehydrated_entity, get_featured_entity, must_str

if TYPE_CHECKING:
    from ftmq.api.query import RetrieveParams

log = get_logger(__name__)

# ids per `IN (...)` list: databases cap the variables of a statement
ENTITIES_BATCH = 500


def get_store_datasets() -> set[str]:
    """The dataset names the configured store actually holds."""
    try:
        return set(get_store().scope.leaf_names)
    except Exception as e:
        # the catalog is built at import: an unreachable store must not fail it
        log.error(f"Cannot read datasets from store: `{e}`", store=settings.store_uri)
        return set()


@cache
def get_catalog() -> Catalog:
    """The catalog of queryable datasets, reconciled with the store.

    A dataset in the store but missing from `settings.catalog` is added as a
    bare entry, so every stored dataset is queryable.
    """
    catalog = Catalog()
    if settings.catalog is not None:
        catalog = Catalog._from_uri(settings.catalog)
    undeclared = get_store_datasets() - catalog.names
    if undeclared:
        if catalog.names:
            log.warning(
                f"Datasets in store but not in catalog: `{', '.join(sorted(undeclared))}`",
                catalog=settings.catalog,
            )
        catalog.datasets = catalog.datasets + [
            Dataset(name=name, title=name) for name in sorted(undeclared)
        ]
    return catalog


@cache
def get_dataset(name: str) -> Dataset:
    catalog = get_catalog()
    dataset = catalog.get(name)
    if dataset is None:
        raise HTTPException(404, detail=[f"Dataset `{name}` not found."])
    return dataset


@cache
def get_store(dataset: str | None = None) -> Store:
    # unset, the store falls back to a resolver table in its own database
    linker = get_linker(settings.resolver_uri) if settings.resolver_uri else None
    # scoped by name, not by the catalog model
    return _get_store(uri=settings.store_uri, dataset=dataset, linker=linker)


def shape(
    proxy: StatementEntity, params: "RetrieveParams"
) -> StatementEntity | ValueEntity:
    """Dehydrate an entity, or reduce it to its featured properties, as asked."""
    if params.dehydrate:
        return get_dehydrated_entity(proxy)
    if params.featured:
        return get_featured_entity(proxy)
    return proxy


@cache
def get_view(dataset: str | None = None) -> View:
    return get_store(dataset).default_view()


def _fetch_entity(entity_id: str) -> StatementEntity | None:
    return get_view().get_entity(entity_id)


def _fetch_entities(ids: list[str]) -> dict[str, StatementEntity]:
    """The entities of the given canonical ids, where the view has one."""
    view = get_view()
    if not isinstance(view, SQLQueryView):
        # by id: a filter would read every entity of the store
        found = {id_: view.get_entity(id_) for id_ in ids}
        return {id_: e for id_, e in found.items() if e is not None}
    entities: dict[str, StatementEntity] = {}
    for i in range(0, len(ids), ENTITIES_BATCH):
        query = Query().where(M(canonical_id__in=ids[i : i + ENTITIES_BATCH]))
        entities.update((must_str(e.id), e) for e in view.query(query))
    return entities


def _dump_entity(entity: StatementEntity) -> bytes:
    # the statements, not `to_dict()`: datasets and referents derive from them
    return orjson.dumps([stmt.to_dict() for stmt in entity.statements])


def _load_entity(data: bytes) -> StatementEntity:
    store = get_store()
    statements = (Statement.from_dict(stmt) for stmt in orjson.loads(data))
    entity = StatementEntity.from_statements(store.dataset, statements)
    if entity.id is not None:
        # as `Store.assemble`: the linker knows referents the statements don't
        entity.extra_referents.update(store.linker.get_referents(entity.id))
    return entity


@cache
def get_loader() -> Loader:
    """Entities by canonical id, cached per request (`LoaderScope`) and, with
    `use_cache`, under the `loader/` prefix of the api cache."""
    store = None
    if settings.use_cache:
        store = get_anystore(**settings.cache.model_dump())
    loader = Loader(store)
    loader.register(
        StatementEntity,
        # a key prefix, not a sub-path of the cache uri: a sql uri has none
        namespace="loader/StatementEntity",
        fetch_many=_fetch_entities,
        serialize=_dump_entity,
        deserialize=_load_entity,
    )(_fetch_entity)
    return loader


def get_entity(
    entity_id: str, params: "RetrieveParams"
) -> StatementEntity | ValueEntity:
    """The entity by id, or by a referent id the store's linker resolves."""
    # the statements of a resolved store carry the canonical id
    loader = get_loader()
    proxy = loader.get(StatementEntity, get_store().linker.get_canonical(entity_id))
    proxy = proxy or loader.get(StatementEntity, entity_id)
    if proxy is None:
        raise HTTPException(404, detail=[f"Entity `{entity_id}` not found."])
    return shape(proxy, params)


def get_lookup_ids(query: Query) -> list[str] | None:
    """The canonical ids a query only looks up (`filter:id=`), in the order the
    store pages them; `None` for any other query."""
    root = query.q
    if root is None or query.aggregations or query.sort or query.selection:
        return None
    if root.negated or len(root.children) != 1:
        return None
    leaf = root.children[0]
    # an `entity_id` is a referent, not the canonical id
    if not isinstance(leaf, IdLeaf) or isinstance(leaf, EntityIdLeaf):
        return None
    if leaf.comparator == "eq":
        return [leaf.value]
    if leaf.comparator == "in":
        return sorted(leaf.value)
    return None


def get_existing_ids(ids: list[str]) -> list[str]:
    """Those of the given canonical ids the view has an entity for, in their order."""
    view = get_view()
    if not isinstance(view, SQLQueryView):
        return [id_ for id_ in ids if view.has_entity(id_)]
    found: set[str] = set()
    for i in range(0, len(ids), ENTITIES_BATCH):
        query = Query().where(M(canonical_id__in=ids[i : i + ENTITIES_BATCH]))
        rows = view.store._execute(view._sql(query).canonical_ids)
        found.update(row[0] for row in rows)
    return [id_ for id_ in ids if id_ in found]


def get_entities(ids: Iterable[str]) -> list[ValueEntity]:
    """The dehydrated entities of the given canonical ids, where the view has one."""
    found = get_loader().get_many(StatementEntity, sorted(set(ids)))
    return [get_dehydrated_entity(e) for e in found.values()]


_network_lock = Lock()


@cache
def _get_network() -> Network:
    if settings.network_uri:
        return Network.load(settings.network_uri)
    return Network.from_view(get_view())


def get_network() -> Network:
    """The network of the store's Interval entities, loaded or built once."""
    with _network_lock:
        return _get_network()


def get_interval_ids(query: Query) -> Iterator[str]:
    """The ids of the Interval entities matching a query."""
    view = get_view()
    query = query.where(M(schemata="Interval"))
    if isinstance(view, SQLQueryView):
        for row in view.store._execute(view._sql(query).canonical_ids):
            yield row[0]
    else:
        for entity in view.query(query):
            yield str(entity.id)


def get_projection(query: Query, via: tuple[str, str]) -> Projection:
    """The network projection over two slots, of the intervals matching a query.

    Raises:
        QueryError: For an unknown slot.
    """
    network = get_network()
    for slot in via:
        # reject an unknown slot before the id query
        network.get_slot(slot)
    mask = None
    if query.q is not None:
        # the filter tree only: every matching interval, not a page of them
        mask = network.mask(get_interval_ids(Query(q=query.q)))
    return network.project(via, mask)


# cache at boot time
catalog = get_catalog()
Datasets: TypeAlias = Literal[tuple(catalog.names or ["default"])]  # type: ignore[valid-type]
