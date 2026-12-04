import numpy as np
import pytest
from followthemoney import StatementEntity

from ftmq.network import Network
from ftmq.store import get_store
from ftmq.util import make_entity

pytest.importorskip("fastapi")

ALLIANZ_SE = "efccc434cdf141c7ba6f6e539bb6b42ecd97c368"
ALLIANZ_DE = "8359642c7532dbc8979be55bd1e793e8278b3416"
BMW = "21cc81bf3b960d2847b66c6c862e7aa9b5e4f487"
CDU = "c326dd8021ee75fe9608f31ecb4e2e7388144102"
FDP = "783d918df9f9178400d6b3386439ab3b3679979c"
PAYMENTS = "filter:schema=Payment"


@pytest.fixture
def network_api(api_client, monkeypatch):
    """The api client with a fresh network and no response cache."""
    from ftmq.api import store
    from ftmq.api.settings import settings

    monkeypatch.setattr(settings, "use_cache", False)
    store._get_network.cache_clear()
    yield api_client
    store._get_network.cache_clear()


def check_network(client):
    res = client.get(f"/network/neighbors/{ALLIANZ_SE}?{PAYMENTS}&limit=3")
    assert res.status_code == 200
    data = res.json()
    # the edge default of a single schema filter
    assert data["via"] == ["Payment:payer", "Payment:beneficiary"]
    assert data["total"] == 70
    assert data["limit"] == 3
    first = data["results"][0]
    assert first["source"] == ALLIANZ_SE
    assert first["target"] == ALLIANZ_DE
    assert first["count"] == 5
    assert len(first["shared"]) == 5
    assert data["entities"][ALLIANZ_DE]["caption"] == "Allianz Deutschland AG"
    assert data["entities"][ALLIANZ_SE]["caption"] == "Allianz SE"
    # dehydrated, with their own datasets
    assert data["entities"][ALLIANZ_SE]["datasets"] == ["donations"]
    assert CDU not in data["entities"]  # shared ids are not inlined

    res = client.get(f"/network/neighbors/{ALLIANZ_SE}?{PAYMENTS}&offset=1&limit=1")
    data = res.json()
    assert [(r["target"], r["count"]) for r in data["results"]] == [(BMW, 4)]

    res = client.get(
        f"/network/neighbors/{CDU}?via=Payment:beneficiary,Payment:payer&limit=2"
    )
    data = res.json()
    assert data["total"] == 4
    assert (data["results"][0]["target"], data["results"][0]["count"]) == (FDP, 14)

    res = client.get(f"/network/pairs?{PAYMENTS}&limit=1")
    data = res.json()
    assert data["total"] == 1496
    first = data["results"][0]
    assert (first["source"], first["target"], first["count"]) == (
        ALLIANZ_DE,
        ALLIANZ_SE,
        5,
    )

    res = client.get("/network/pairs?via=Payment:beneficiary,Payment:payer&limit=1")
    data = res.json()
    assert data["total"] == 10
    first = data["results"][0]
    assert (first["source"], first["target"], first["count"]) == (FDP, CDU, 14)

    res = client.get(f"/network/ego/{ALLIANZ_SE}?{PAYMENTS}&size=3")
    data = res.json()
    assert len(data["entities"]) == 4
    assert len(data["results"]) == 6
    assert all(r["shared"] == [] for r in data["results"])


def test_api_network(network_api):
    check_network(network_api)


def test_api_network_load(network_api, tmp_path, monkeypatch):
    from ftmq.api import store
    from ftmq.api.settings import settings

    Network.from_view(store.get_view()).save(tmp_path / "network")
    monkeypatch.setattr(settings, "network_uri", str(tmp_path / "network"))
    check_network(network_api)

    # a network that doesn't load is not the client's error
    np.savez(tmp_path / "network" / "ids.npz", version=0)
    store._get_network.cache_clear()
    with pytest.raises(ValueError):
        network_api.get(f"/network/pairs?{PAYMENTS}")
    # ... nor a missing node, on the routes looking one up
    np.savez(tmp_path / "network" / "ids.npz", version=1)
    store._get_network.cache_clear()
    with pytest.raises(KeyError):
        network_api.get(f"/network/neighbors/{ALLIANZ_SE}?{PAYMENTS}")


def test_api_network_params(network_api, monkeypatch):
    from ftmq.api.settings import settings

    monkeypatch.setattr(settings, "network_ego_size", 2)
    url = f"/network/ego/{ALLIANZ_SE}?{PAYMENTS}&size=10"
    assert len(network_api.get(url).json()["entities"]) == 3
    res = network_api.get(f"{url}&api_key=secret-key-for-build")
    assert len(res.json()["entities"]) == 11

    # a filter narrows the intervals: no payment of 1 EUR, no links
    res = network_api.get(
        f"/network/neighbors/{ALLIANZ_SE}?{PAYMENTS}&filter:properties.amountEur=1"
    )
    assert res.json()["total"] == 0

    monkeypatch.setattr(settings, "network_max_pairs", 10)
    res = network_api.get(f"/network/pairs?{PAYMENTS}")
    assert res.status_code == 400

    res = network_api.get(f"/network/neighbors/eu-authorities-acer?{PAYMENTS}")
    assert res.status_code == 404
    res = network_api.get(f"/network/neighbors/{ALLIANZ_SE}?via=Payment:payer")
    assert res.status_code == 400
    res = network_api.get(f"/network/neighbors/{ALLIANZ_SE}?via=Payment:payer,Foo:bar")
    assert res.status_code == 400
    res = network_api.get(f"/network/neighbors/{ALLIANZ_SE}")
    assert res.status_code == 400
    res = network_api.get(f"/network/neighbors/{ALLIANZ_SE}?filter:schema=Person")
    assert res.status_code == 400
    res = network_api.get(f"/network/pairs?{PAYMENTS}&filter:properties.foo=bar")
    assert res.status_code == 400
    res = network_api.get(f"/network/pairs?{PAYMENTS}&filter:dataset=unknown")
    assert res.status_code == 422

    # a negative page would slice from the end, past the public limit
    for page in ("limit=-1", "offset=-5", "limit=x"):
        res = network_api.get(f"/network/pairs?{PAYMENTS}&{page}")
        assert res.status_code == 400
        res = network_api.get(f"/network/neighbors/{ALLIANZ_SE}?{PAYMENTS}&{page}")
        assert res.status_code == 400
        assert network_api.get(f"/entities?{page}").status_code == 400


def test_api_network_entities(network_api, monkeypatch):
    from ftmq.api import store

    # sql: fetched in batches of ids
    monkeypatch.setattr(store, "ENTITIES_BATCH", 2)
    res = network_api.get(f"/network/ego/{ALLIANZ_SE}?{PAYMENTS}&size=3")
    assert len(res.json()["entities"]) == 4

    # other stores: by id; a dangling reference has no entity
    memory = get_store("memory://", dataset="network_entities")
    with memory.writer() as writer:
        data = {"id": "a", "schema": "Person", "properties": {"name": ["Jane"]}}
        writer.add_entity(make_entity(data, StatementEntity, "network_entities"))
    monkeypatch.setattr(store, "get_view", memory.default_view)
    assert [e.id for e in store.get_entities(["a", "dangling"])] == ["a"]
