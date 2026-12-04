from anystore.util import clean_dict
from followthemoney import ValueEntity
from followthemoney.dataset.catalog import DataCatalog as NKCatalog
from followthemoney.dataset.dataset import Dataset as NKDataset

from ftmq.model import Catalog, Dataset, EntityModel
from ftmq.util import make_entity


def test_model_catalog_full(fixtures_path):
    # ftmq vs. nomenklatura

    catalog = Catalog(datasets=[Dataset(name="test")])
    assert isinstance(catalog.datasets[0], Dataset)
    assert NKDataset(catalog.datasets[0].model_dump())
    assert NKCatalog(NKDataset, clean_dict(catalog.model_dump()))
    assert len(catalog.names) == 1
    assert isinstance(catalog.names, set)
    assert "test" in catalog.names

    catalog = Catalog.from_yaml_uri(fixtures_path / "catalog.yml")
    assert catalog.name == "catalog"
    assert catalog.title == "A nice catalog"
    assert len(catalog.datasets) == 7
    ds = catalog.datasets[0]
    assert ds.name == "eu_transparency_register"
    assert ds.title == "EU Transparency Register"
    # local overwrite:
    assert ds.maintainer.name == "||)·|()"
    assert len(catalog.names) == 7


def test_model_catalog_iterate(fixtures_path):
    catalog = Catalog.from_yaml_uri(fixtures_path / "catalog_small.yml")
    tested = False
    for proxy in catalog.iterate():
        assert isinstance(proxy, ValueEntity)
        tested = True
        break
    assert tested


def test_model_dataset_opensanctions(fixtures_path):
    # an entry of the opensanctions catalog (its `index.json` plus `collections`)
    ds = Dataset(from_uri=str(fixtures_path / "opensanctions_dataset.json"))
    assert ds.name == "us_ofac_sdn"
    assert ds.type == "source"
    assert "sanctions" in ds.collections
    assert ds.data is not None
    assert ds.data.format == "XML"
    assert ds.data.url.endswith("sdn_advanced.xml")
    assert ds.last_change is not None
    assert ds.last_change < ds.updated_at
    assert ds.target_count and ds.target_count < ds.entity_count
    assert ds.issue_count == 0
    assert ds.issue_levels == {}
    assert ds.result == "success"
    assert ds.delta_url is not None
    assert ds.delta_url.endswith(f"/{ds.version}/delta.json")
    for url in (ds.index_url, ds.issues_url, ds.statistics_url):
        assert url is not None and url.startswith("https://")
    # round trip, and still a valid followthemoney dataset
    assert Dataset(**ds.model_dump()) == ds
    assert NKDataset(ds.model_dump()).name == ds.name


def test_model_proxy():
    data = {
        "id": "foo-1",
        "schema": "LegalEntity",
        "properties": {"name": ["Jane Doe"]},
    }
    entity = EntityModel(**data)
    proxy = make_entity(data, ValueEntity)
    assert entity.to_proxy() == proxy == EntityModel.from_proxy(proxy).to_proxy()

    data["properties"]["addressEntity"] = ["addr"]
    address = {
        "id": "addr",
        "schema": "Address",
    }
    adjacents = [make_entity(address, ValueEntity)]
    entity = EntityModel.from_proxy(make_entity(data, ValueEntity), adjacents=adjacents)
    assert isinstance(entity.properties["addressEntity"][0], EntityModel)

    # empty properties
    data.pop("properties")
    entity = EntityModel(**data)
    assert entity.properties == {}
    proxy = make_entity(data, ValueEntity)
    assert entity.to_proxy() == proxy == EntityModel.from_proxy(proxy).to_proxy()
