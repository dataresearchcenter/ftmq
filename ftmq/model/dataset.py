from datetime import datetime
from typing import Literal

from anystore.io import logged_items
from anystore.types import HttpUrlStr
from followthemoney.dataset import DataPublisher
from followthemoney.dataset.dataset import DatasetModel as _DatasetModel
from followthemoney.dataset.util import DateTimeISO, Url
from pydantic import AnyUrl
from rigour.mime.types import FTM

from ftmq.model.mixins import BaseModel
from ftmq.model.stats import DatasetStats
from ftmq.types import Entities

ContentType = Literal["documents", "structured", "mixed"]


class DataSource(BaseModel):
    """The source data a dataset is made from."""

    url: Url
    format: str | None = None


class Dataset(BaseModel, _DatasetModel):
    prefix: str | None = None
    maintainer: DataPublisher | None = None
    stats: DatasetStats = DatasetStats()
    git_repo: AnyUrl | None = None
    content_type: ContentType | None = None
    uri: str | None = None

    # published by OpenSanctions in a dataset's `index.json`
    type: str | None = None
    """`source`, `collection` or `external`"""
    collections: list[str] = []
    """The collections this dataset is part of"""
    data: DataSource | None = None
    last_change: DateTimeISO | None = None
    """The most recent change of an entity"""
    target_count: int | None = None
    issue_count: int | None = None
    issue_levels: dict[str, int] = {}
    result: str | None = None
    """The outcome of the last export run, `success` or `failure`"""
    index_url: Url | None = None
    issues_url: Url | None = None
    statistics_url: Url | None = None
    delta_url: Url | None = None
    """`{"versions": {<version>: <url>}}` of the recent delta files, read them
    with `smart_read_proxies(..., delta_op=...)`"""

    def iterate(self) -> Entities:
        from ftmq.io import smart_read_proxies  # FIXME circular import

        for resource in self.resources:
            if resource.mime_type == FTM and resource.url:
                yield from logged_items(
                    smart_read_proxies(str(resource.url)),
                    "Read",
                    1_000,
                    uri=resource.url,
                    item_name="Proxy",
                    dataset=self.name,
                )

    def apply_stats(self, stats: DatasetStats) -> None:
        self.entity_count = stats.entity_count
        self.thing_count = stats.things.total
        self.stats = stats


class Catalog(BaseModel):
    name: str = "catalog"
    title: str = "Catalog"
    datasets: list[Dataset] = []
    updated_at: datetime | None = None
    description: str | None = None
    maintainer: DataPublisher | None = None
    publisher: DataPublisher | None = None
    url: HttpUrlStr | None = None
    uri: str | None = None
    logo_url: HttpUrlStr | None = None
    git_repo: AnyUrl | None = None

    def iterate(self) -> Entities:
        for dataset in self.datasets:
            yield from dataset.iterate()

    def get(self, name: str) -> Dataset | None:
        """Get a dataset by name from this catalog."""
        for dataset in self.datasets:
            if dataset.name == name:
                return dataset
        return None

    @property
    def names(self) -> set[str]:
        """Get the names of all datasets in the catalog."""
        return {d.name for d in self.datasets}
