"""
A network of the things that Interval entities reference, as a sparse array.

Every entity-typed value of an Interval entity is one cell `(thing, interval,
slot)` of a boolean sparse array, where the slot is `<schema>:<property>` (e.g.
`ProjectParticipant:participant`). Two slots link the things of the first to
the things of the second they share an interval with; the one-mode projection
of these links onto the first slot (`project`) ranks neighbors, pairs and ego
networks.
"""

from array import array
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass, field
from itertools import groupby
from operator import attrgetter
from typing import TYPE_CHECKING, Any, Self, TypeAlias

import numpy as np
import numpy.typing as npt
from anystore.store import get_store as get_anystore
from anystore.types import Uri
from followthemoney import model
from followthemoney.schema import Schema
from followthemoney.types import registry
from scipy import sparse  # type: ignore[import-untyped]

from ftmq.query import M, Query, QueryError
from ftmq.query.refs import GroupRef
from ftmq.store.sql import SQLQueryView

if TYPE_CHECKING:
    from ftmq.store.base import View

Cell: TypeAlias = tuple[str, str, str]
Mask: TypeAlias = npt.NDArray[np.bool_]

FORMAT_VERSION = 1
CELLS = "network.npz"
IDS = "ids.npz"
INTERVALS = Query().where(M(schemata="Interval")).select(GroupRef("entities"))


@dataclass
class Link:
    """Two things and the number of things they share (`shared`: their ids)."""

    source: str
    target: str
    count: int
    shared: list[str] = field(default_factory=list)


@dataclass
class LinkPage:
    total: int
    results: list[Link]


def make_slot(schema: str, prop: str) -> str:
    return f"{schema}:{prop}"


def edge_slots(schema: str | Schema) -> tuple[str, str]:
    """The source and target slots of an edge schema.

    Example:
        ```python
        edge_slots("ProjectParticipant")
        # ("ProjectParticipant:participant", "ProjectParticipant:project")
        ```

    Raises:
        ValueError: If the schema is not an edge schema.
    """
    s = model.get(schema)
    if s is None or not s.edge or s.source_prop is None or s.target_prop is None:
        raise ValueError(f"Not an edge schema: `{schema}`")
    return make_slot(s.name, s.source_prop.name), make_slot(s.name, s.target_prop.name)


def _entity_schema(schemata: set[str]) -> str:
    """The schema of an entity whose statements carry these schemata."""
    names = iter(schemata)
    schema = next(names)
    for name in names:
        schema = model.common_schema(schema, name).name
    return schema


def iter_cells(view: "View") -> Iterator[Cell]:
    """The `(thing, interval, slot)` cells of a view's Interval entities.

    A sql store is read as raw statements, with the thing ids resolved through
    its linker; other stores via their entities.
    """
    if isinstance(view, SQLQueryView):
        store = view.store
        rows = store._execute(view._sql(INTERVALS).statements)
        # ordered by canonical id: the rows of an entity follow each other
        for interval, group in groupby(rows, key=attrgetter("canonical_id")):
            stmts = list(group)
            # the entity's schema: some of its statements may carry a parent's
            schema = _entity_schema({stmt.schema for stmt in stmts})
            for stmt in stmts:
                if stmt.prop_type == registry.entity.name:
                    thing = store.linker.get_canonical(stmt.value)
                    yield thing, interval, make_slot(schema, stmt.prop)
        return
    for entity in view.query(INTERVALS):
        for prop, value in entity.itervalues():
            if prop.type == registry.entity:
                yield value, str(entity.id), make_slot(entity.schema.name, prop.name)


def _encode(ids: Iterable[str]) -> npt.NDArray[np.bytes_]:
    return np.array([i.encode() for i in ids], dtype=np.bytes_)


def _lookup(array: npt.NDArray[np.bytes_], keys: npt.NDArray[np.bytes_]) -> Any:
    """Positions of `keys` in the sorted `array`, -1 where missing."""
    if not len(array):
        return np.full(len(keys), -1)
    pos = np.minimum(np.searchsorted(array, keys), len(array) - 1)
    return np.where(array[pos] == keys, pos, -1)


def _page(limit: int | None, offset: int) -> slice:
    if offset < 0 or (limit is not None and limit < 0):
        raise QueryError(f"Invalid page: limit `{limit}`, offset `{offset}`")
    return slice(offset, None if limit is None else offset + limit)


class _Axis:
    """The ids of one axis of the cells, coded in order of appearance."""

    def __init__(self) -> None:
        self.ids: dict[str, int] = {}
        self.codes = array("q")

    def add(self, id_: str) -> None:
        self.codes.append(self.ids.setdefault(id_, len(self.ids)))

    def sorted(self) -> tuple[npt.NDArray[np.bytes_], Any]:
        """The sorted ids, and the position of each cell among them."""
        ids = _encode(self.ids)
        order = np.argsort(ids)
        positions = np.empty(len(order), dtype=np.int64)
        positions[order] = np.arange(len(order))
        return ids[order], positions[np.frombuffer(self.codes, dtype=np.int64)]


class Network:
    """Things and the Interval entities that reference them, by slot.

    `cells` is a boolean sparse array of things x intervals x slots; `things`
    and `intervals` hold the sorted ids of its first two axes as UTF-8 bytes,
    `slot_names` the names of the third.
    """

    def __init__(
        self,
        cells: Any,
        things: npt.NDArray[np.bytes_],
        intervals: npt.NDArray[np.bytes_],
        slot_names: list[str],
    ) -> None:
        self.cells = cells
        self.things = things
        self.intervals = intervals
        self.slot_names = slot_names

    def __repr__(self) -> str:
        return (
            f"<Network cells={self.cells.nnz} things={len(self.things)} "
            f"intervals={len(self.intervals)} slots={len(self.slot_names)}>"
        )

    @classmethod
    def from_cells(cls, cells: Iterable[Cell]) -> Self:
        """Build from `(thing, interval, slot)` cells; duplicates count once."""
        things, intervals, slots = _Axis(), _Axis(), _Axis()
        for thing, interval, slot in cells:
            things.add(thing)
            intervals.add(interval)
            slots.add(slot)
        thing_ids, rows = things.sorted()
        interval_ids, cols = intervals.sorted()
        slot_names, codes = slots.sorted()
        shape = (len(thing_ids), len(interval_ids), len(slot_names))
        data = np.ones(len(rows), dtype=bool)
        coo = sparse.coo_array((data, (rows, cols, codes)), shape=shape)
        coo.sum_duplicates()
        return cls(coo, thing_ids, interval_ids, [s.decode() for s in slot_names])

    @classmethod
    def from_view(cls, view: "View") -> Self:
        """Build from the Interval entities of a store view.

        Example:
            ```python
            from ftmq.store import get_store

            network = Network.from_view(get_store("lake+./data").default_view())
            ```
        """
        return cls.from_cells(iter_cells(view))

    def save(self, uri: Uri) -> None:
        """Write `network.npz` (the cells, `scipy.sparse.save_npz`) and
        `ids.npz` (the ids of their axes) into a directory.

        Args:
            uri: Local path or any anystore uri (`s3://bucket/network`)
        """
        store = get_anystore(uri)
        # an interrupted save must not leave new cells next to the old ids
        store.delete(IDS, ignore_errors=True)
        with store.open(CELLS, "wb") as fh:
            sparse.save_npz(fh, self.cells)
        with store.open(IDS, "wb") as fh:
            np.savez_compressed(
                fh,
                version=FORMAT_VERSION,
                things=self.things,
                intervals=self.intervals,
                slots=np.array(self.slot_names, dtype=str),
            )

    @classmethod
    def load(cls, uri: Uri) -> Self:
        """Load a saved network.

        Args:
            uri: Local path or any anystore uri (`s3://bucket/network`)

        Raises:
            ValueError: For another format version, or cells that don't match
                the ids.
        """
        store = get_anystore(uri)
        with store.open(IDS) as fh, np.load(fh) as ids:
            version = ids["version"] if "version" in ids else None
            if version != FORMAT_VERSION:
                raise ValueError(f"Unsupported network format: `{version}`")
            things, intervals, slots = ids["things"], ids["intervals"], ids["slots"]
        with store.open(CELLS) as fh:
            cells = sparse.load_npz(fh)
        if cells.shape != (len(things), len(intervals), len(slots)):
            raise ValueError(f"Network cells don't match their ids: `{uri}`")
        return cls(cells, things, intervals, [str(s) for s in slots])

    def get_thing(self, thing_id: str) -> int:
        """The row of a thing.

        Raises:
            KeyError: If the id is not a thing of the network.
        """
        pos = int(_lookup(self.things, _encode([thing_id]))[0])
        if pos < 0:
            raise KeyError(thing_id)
        return pos

    def get_thing_ids(self, rows: Iterable[int]) -> list[str]:
        return [bytes(self.things[r]).decode() for r in rows]

    def get_slot(self, slot: str) -> int:
        """The position of a slot on the slot axis.

        Raises:
            QueryError: If the network has no such slot.
        """
        try:
            return self.slot_names.index(slot)
        except ValueError:
            raise QueryError(
                f"Unknown slot: `{slot}` - available: `{', '.join(self.slot_names)}`"
            ) from None

    def mask(self, interval_ids: Iterable[str]) -> Mask:
        """A mask over the intervals; ids that are not intervals are ignored."""
        pos = _lookup(self.intervals, _encode(interval_ids))
        mask = np.zeros(len(self.intervals), dtype=bool)
        mask[pos[pos >= 0]] = True
        return mask

    def incidence(self, slot: str, mask: Mask | None = None) -> Any:
        """Things x intervals of one slot, as a sparse matrix (intervals not in
        the mask dropped)."""
        matrix = self.cells[:, :, self.get_slot(slot)].tocsr()
        return matrix if mask is None else matrix[:, mask]

    def project(self, via: Sequence[str], mask: Mask | None = None) -> "Projection":
        """Project the things of slot `via[0]` over the things of slot `via[1]`
        they share an interval with.

        Example:
            ```python
            projection = network.project(
                ("ProjectParticipant:participant", "ProjectParticipant:project")
            )
            projection.neighbors("org-1")  # orgs that share projects with org-1
            ```

        Args:
            via: Two slot names (`<schema>:<property>`)
            mask: Only use these intervals (see `mask`)

        Returns:
            The projection, to rank neighbors and pairs on

        Raises:
            QueryError: For other than two slots, or an unknown slot.
        """
        if len(via) != 2:
            raise QueryError(f"Need two slots, got: `{', '.join(via)}`")
        a, b = via
        # a boolean product: linked or not, however many intervals link them
        links = self.incidence(a, mask) @ self.incidence(b, mask).T
        return Projection(self, links.astype(np.int32).tocsr())


class Projection:
    """The one-mode projection of the links between two slots onto the first.

    `matrix` links the things of the first slot to the things of the second
    one. Two things of the first slot are neighbors if they are linked to the
    same things of the second slot (`shared`).
    """

    def __init__(self, network: Network, matrix: Any) -> None:
        self.network = network
        self.matrix = matrix

    def _rank(self, row: int) -> tuple[Any, Any]:
        """The neighbors of a row and their counts, the most shared first."""
        res = (self.matrix[[row]] @ self.matrix.T).tocoo()
        keep = res.col != row
        nodes, counts = res.col[keep], res.data[keep]
        order = np.lexsort((nodes, -counts))
        return nodes[order], counts[order]

    def _shared(self, source: int, target: int, cap: int) -> list[str]:
        if cap <= 0:
            return []
        both = self.matrix[[source]].multiply(self.matrix[[target]])
        return self.network.get_thing_ids(np.sort(both.indices)[:cap])

    def _link(self, source: int, target: int, count: int, shared: int) -> Link:
        source_id, target_id = self.network.get_thing_ids([source, target])
        return Link(
            source_id, target_id, int(count), self._shared(source, target, shared)
        )

    def neighbors(
        self,
        thing_id: str,
        limit: int | None = None,
        offset: int = 0,
        shared: int = 10,
    ) -> LinkPage:
        """The things that share the most with a thing.

        Args:
            thing_id: The thing
            limit: Page size
            offset: Page offset
            shared: Number of shared ids per link

        Returns:
            A page of links from the thing to its neighbors

        Raises:
            KeyError: If the id is not a thing of the network.
            QueryError: For a negative limit or offset.
        """
        page = _page(limit, offset)
        row = self.network.get_thing(thing_id)
        nodes, counts = self._rank(row)
        results = [
            self._link(row, n, c, shared) for n, c in zip(nodes[page], counts[page])
        ]
        return LinkPage(total=len(nodes), results=results)

    def pairs(
        self,
        limit: int | None = None,
        offset: int = 0,
        shared: int = 10,
        max_pairs: int | None = None,
    ) -> LinkPage:
        """All pairs of neighbors, the most shared first.

        Args:
            limit: Page size
            offset: Page offset
            shared: Number of shared ids per link
            max_pairs: Refuse to rank more candidate pairs than this

        Returns:
            A page of links between neighbors

        Raises:
            QueryError: If there are more than `max_pairs` candidate pairs, or
                for a negative limit or offset.
        """
        page = _page(limit, offset)
        degrees = self.matrix.count_nonzero(axis=0).astype(np.int64)
        candidates = int((degrees * (degrees - 1) // 2).sum())
        if max_pairs is not None and candidates > max_pairs:
            raise QueryError(
                f"Too many pairs to rank ({candidates} > {max_pairs}): narrow the filter"
            )
        p = sparse.triu(self.matrix @ self.matrix.T, k=1).tocoo()
        order = np.lexsort((p.col, p.row, -p.data))
        top = order[page]
        results = [
            self._link(r, c, n, shared)
            for r, c, n in zip(p.row[top], p.col[top], p.data[top])
        ]
        return LinkPage(total=len(order), results=results)

    def ego(self, thing_id: str, size: int = 25) -> list[Link]:
        """A thing, its top `size` neighbors and the links among all of them.

        Raises:
            KeyError: If the id is not a thing of the network.
        """
        row = self.network.get_thing(thing_id)
        nodes = np.concatenate([[row], self._rank(row)[0][:size]])
        sub = self.matrix[nodes]
        w = sparse.triu(sub @ sub.T, k=1).tocoo()
        sources, targets = nodes[w.row], nodes[w.col]
        order = np.lexsort((targets, sources, -w.data))
        return [
            self._link(sources[i], targets[i], w.data[i], 0) for i in order.tolist()
        ]
