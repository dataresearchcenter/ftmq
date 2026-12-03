import shutil
from pathlib import Path

import numpy as np
import pytest
from followthemoney import StatementEntity

from ftmq.network import Link, Network, edge_slots
from ftmq.query import QueryError
from ftmq.store import get_store
from ftmq.util import make_entity

PARTICIPANTS = edge_slots("ProjectParticipant")
PROJECTS = PARTICIPANTS[::-1]


def make(id_: str, schema: str, **props: list[str]) -> StatementEntity:
    data = {"id": id_, "schema": schema, "properties": props}
    return make_entity(data, StatementEntity, "test")


def participant(id_: str, orgs: list[str], project: str) -> StatementEntity:
    return make(id_, "ProjectParticipant", participant=orgs, project=[project])


ENTITIES = [
    participant("pp1", ["a"], "p1"),
    participant("pp2", ["b"], "p1"),
    participant("pp3", ["c"], "p1"),
    participant("pp4", ["a"], "p2"),
    participant("pp5", ["b"], "p2"),
    # a second participation of a in p2 counts once
    make("pp6", "ProjectParticipant", participant=["a"], project=["p2"], role=["x"]),
    participant("pp7", ["c"], "p3"),
    # two participants in one interval: a cell each
    participant("pp8", ["d", "e"], "p4"),
    make("pay1", "Payment", beneficiary=["a"], project=["p1"]),
    make("x", "Person", name=["Jane"]),
]


def build(uri: str) -> Network:
    store = get_store(uri, dataset="test")
    with store.writer() as writer:
        for entity in ENTITIES:
            writer.add_entity(entity)
    return Network.from_view(store.default_view())


@pytest.fixture(scope="module")
def network() -> Network:
    return build("memory://")


def links(page) -> list[tuple[str, str, int]]:
    return [(link.source, link.target, link.count) for link in page]


def test_network_build(network: Network, tmp_path: Path):
    assert network.slot_names == [
        "Payment:beneficiary",
        "Payment:project",
        "ProjectParticipant:participant",
        "ProjectParticipant:project",
    ]
    assert network.cells.shape == (9, 9, 4)
    assert network.cells.nnz == 19
    assert len(network.intervals) == 9
    assert network.get_thing_ids(range(len(network.things))) == [
        "a",
        "b",
        "c",
        "d",
        "e",
        "p1",
        "p2",
        "p3",
        "p4",
    ]
    # the sql store is read as raw statements: same network
    sql = build(f"sqlite:///{tmp_path}/network.db")
    assert np.array_equal(sql.cells.coords, network.cells.coords)
    assert np.array_equal(sql.things, network.things)
    assert np.array_equal(sql.intervals, network.intervals)
    assert sql.slot_names == network.slot_names


def test_network_entity_schema(tmp_path: Path):
    # an interval emitted with a parent and a child schema is one Trip
    event = {"organizer": ["o1"], "involved": ["x1"]}
    data = [
        {"id": "ev1", "schema": "Event", "properties": event},
        {"id": "ev1", "schema": "Trip", "properties": {"involved": ["x2"]}},
    ]
    for uri in ("memory://", f"sqlite:///{tmp_path}/trips.db"):
        store = get_store(uri, dataset="trips")
        with store.writer() as writer:
            for item in data:
                writer.add_entity(make_entity(item, StatementEntity, "trips"))
        network = Network.from_view(store.default_view())
        assert network.slot_names == ["Trip:involved", "Trip:organizer"]
        links = network.project(("Trip:organizer", "Trip:involved"))
        assert links.matrix.nnz == 2


def test_network_neighbors(network: Network):
    participants = network.project(PARTICIPANTS)
    page = participants.neighbors("a")
    assert page.total == 2
    assert page.results == [Link("a", "b", 2, ["p1", "p2"]), Link("a", "c", 1, ["p1"])]
    assert participants.neighbors("d").results == [Link("d", "e", 1, ["p4"])]
    page = participants.neighbors("a", limit=1, offset=1)
    assert page.total == 2
    assert links(page.results) == [("a", "c", 1)]
    assert participants.neighbors("a", shared=1).results[0].shared == ["p1"]
    assert participants.neighbors("a", shared=0).results[0].shared == []
    # a thing without links in these slots
    assert participants.neighbors("p1").total == 0

    projects = network.project(PROJECTS)
    assert projects.neighbors("p1").results == [
        Link("p1", "p2", 2, ["a", "b"]),
        Link("p1", "p3", 1, ["c"]),
    ]

    # any two slots of an interval, not only an edge's source and target
    payments = network.project(("Payment:beneficiary", "Payment:project"))
    assert payments.matrix.nnz == 1

    with pytest.raises(KeyError):
        participants.neighbors("unknown")
    with pytest.raises(QueryError):
        network.project(("ProjectParticipant:participant", "Foo:bar"))
    with pytest.raises(QueryError):
        network.project(("ProjectParticipant:participant",))
    # a negative page would slice from the end
    with pytest.raises(QueryError):
        participants.neighbors("a", limit=-1)
    with pytest.raises(QueryError):
        participants.neighbors("a", offset=-1)


def test_network_pairs(network: Network):
    participants = network.project(PARTICIPANTS)
    page = participants.pairs()
    assert page.total == 4
    assert links(page.results) == [
        ("a", "b", 2),
        ("a", "c", 1),
        ("b", "c", 1),
        ("d", "e", 1),
    ]
    assert page.results[0].shared == ["p1", "p2"]
    assert links(participants.pairs(limit=1, offset=1).results) == [("a", "c", 1)]
    assert links(network.project(PROJECTS).pairs().results) == [
        ("p1", "p2", 2),
        ("p1", "p3", 1),
    ]
    # p1 has 3 participants, p2 and p4 two each: 3 + 1 + 1 candidate pairs
    participants.pairs(max_pairs=5)
    with pytest.raises(QueryError):
        participants.pairs(max_pairs=4)
    with pytest.raises(QueryError):
        participants.pairs(limit=-1)
    with pytest.raises(QueryError):
        participants.pairs(offset=-1)


def test_network_ego(network: Network):
    participants = network.project(PARTICIPANTS)
    assert links(participants.ego("a", size=1)) == [("a", "b", 2)]
    assert links(participants.ego("a")) == [("a", "b", 2), ("a", "c", 1), ("b", "c", 1)]
    assert participants.ego("a", size=0) == []
    assert all(link.shared == [] for link in participants.ego("a"))


def test_network_mask(network: Network):
    mask = network.mask(["pp1", "pp2", "pp3", "unknown"])
    assert mask.sum() == 3
    participants = network.project(PARTICIPANTS, mask)
    assert links(participants.neighbors("a").results) == [("a", "b", 1), ("a", "c", 1)]
    assert network.project(PARTICIPANTS, network.mask([])).matrix.nnz == 0


def test_network_edge_slots():
    assert edge_slots("Payment") == ("Payment:payer", "Payment:beneficiary")
    with pytest.raises(ValueError):
        edge_slots("Person")
    with pytest.raises(ValueError):
        edge_slots("Unknown")


def test_network_save_load(network: Network, tmp_path: Path, monkeypatch):
    network.save(tmp_path / "network")
    loaded = Network.load(tmp_path / "network")
    assert sorted(p.name for p in (tmp_path / "network").iterdir()) == [
        "ids.npz",
        "network.npz",
    ]
    assert np.array_equal(loaded.cells.coords, network.cells.coords)
    assert loaded.slot_names == network.slot_names
    for slots in (PARTICIPANTS, PROJECTS):
        assert loaded.project(slots).pairs() == network.project(slots).pairs()

    empty = Network.from_cells([])
    empty.save(tmp_path / "empty")
    empty = Network.load(tmp_path / "empty")
    assert len(empty.things) == 0
    assert empty.mask(["x"]).sum() == 0

    # any anystore uri
    network.save("memory://network")
    loaded = Network.load("memory://network")
    assert np.array_equal(loaded.cells.coords, network.cells.coords)
    assert np.array_equal(loaded.things, network.things)

    # cells of one build with the ids of another
    shutil.copy(tmp_path / "empty" / "ids.npz", tmp_path / "network" / "ids.npz")
    with pytest.raises(ValueError):
        Network.load(tmp_path / "network")

    np.savez(tmp_path / "network" / "ids.npz", version=0)
    with pytest.raises(ValueError):
        Network.load(tmp_path / "network")

    # an interrupted save leaves no ids to read the new cells with
    def interrupt(*args, **kwargs):
        raise KeyboardInterrupt

    monkeypatch.setattr(np, "savez_compressed", interrupt)
    with pytest.raises(KeyboardInterrupt):
        network.save(tmp_path / "network")
    with pytest.raises(FileNotFoundError):
        Network.load(tmp_path / "network")
