# Networks

`ftmq.network` loads the entity references of a store's Interval entities into a sparse array, to find the entities that share the most: the organizations that most often work on projects together, the projects with the most participants in common, the companies paid by the same payers.

## The model

Every entity-typed value of an Interval entity (any schema descending from `Interval`: `ProjectParticipant`, `Payment`, `Ownership`, ...) is one cell `(thing, interval, slot)` of a boolean sparse array of things x intervals x slots (a scipy `coo_array`), where the slot is `<schema>:<property>`, with the schema of the interval entity:

| thing | interval | slot |
|---|---|---|
| `org-a` | `pp-1` | `ProjectParticipant:participant` |
| `project-1` | `pp-1` | `ProjectParticipant:project` |
| `org-b` | `pp-2` | `ProjectParticipant:participant` |
| `project-1` | `pp-2` | `ProjectParticipant:project` |
| `org-a` | `pay-1` | `Payment:beneficiary` |
| `project-1` | `pay-1` | `Payment:project` |

An interval with several entity properties, or a property with several values, gives a cell per value. Every entity property is a slot, not only an edge's source and target: `Payment:project` is a slot like `Payment:payer`.

## Projections and neighbors

Two slots `via=(a, b)` link each thing of slot `a` to the things of slot `b` it shares an interval with: a two-mode network, e.g. organizations and their projects. Its one-mode projection onto slot `a` ([`Network.project`][ftmq.network.Network.project]) connects two things of slot `a` that are linked to the same things of slot `b`, weighted by how many they share (their common neighbors in the two-mode network):

- `neighbors(id)`: the neighbors of a thing in the projection, the most shared first
- `pairs()`: all pairs of neighbors, the most shared first
- `ego(id, size)`: a thing, its top `size` neighbors and every link among them

Each link carries the number of shared things (`count`) and the first of their ids (`shared`). A thing counts once per shared thing, however many intervals link them. For an edge schema, [`edge_slots`][ftmq.network.edge_slots] gives its source and target slots; swap them to project onto the other side, e.g. the projects that share the most participants.

```python
from ftmq.network import Network, edge_slots
from ftmq.query import M, P, Query
from ftmq.store import get_store

view = get_store("lake+./data").default_view()
network = Network.from_view(view)

# only the intervals a query matches
q = Query().where(M(schema="ProjectParticipant"), ~P(role="Responsible department"))
mask = network.mask(e.id for e in view.query(q))

projection = network.project(edge_slots("ProjectParticipant"), mask)
projection.neighbors("org-a", limit=10)
# LinkPage(total=166, results=[Link(source="org-a", target="org-b", count=12, shared=[...]), ...])
projection.pairs(limit=10)
projection.ego("org-a", size=25)

# the projects that share the most participants
network.project(("ProjectParticipant:project", "ProjectParticipant:participant"), mask)
```

[`Projection.pairs`][ftmq.network.Projection.pairs] takes a `max_pairs` guard: a thing of slot `b` linked to `n` things of slot `a` makes `n * (n - 1) / 2` candidate pairs, so a payer of 10,000 beneficiaries alone makes 50M. Nothing is kept between calls: ranking a million pairs takes about 150 ms and 60 MB.

## Build and serve

`ftmq network build` writes the network of a store into a directory (a local path or any [anystore](https://docs.investigraph.dev/lib/anystore/) uri, e.g. `s3://bucket/network`): `network.npz`, the cells in scipy's sparse format (`scipy.sparse.load_npz` reads it), and `ids.npz`, the ids of their axes:

```bash
ftmq network build -i lake+./data -o ./network
```

The things are the ids the store's resolver maps the references to. A network for an api with `FTMQ_API_RESOLVER_URI` has to be built with that resolver (`--resolver-uri`), or merged entities stay apart:

```bash
ftmq network build -i lake+./data -o ./network --resolver-uri ./resolver.json
```

[`Network.load`][ftmq.network.Network.load] reads both into memory, e.g. once per [api](./api.md#networks) worker with `FTMQ_API_NETWORK_URI`, and refuses cells that don't fit their ids (the two files of different builds). Rebuild the network together with its store; a network that doesn't match its store gives wrong counts, and nothing checks this at load.

Ids are held as sorted fixed-width byte strings, padded to the longest id, so a single very long id inflates the memory. For scale: 3.7M statements (51k things, 269k intervals, 5 slots) make 676k cells, built in about 10 s into 9.5 MB of files that load in 0.15 s into about 50 MB of memory.
