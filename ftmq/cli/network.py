"""
`ftmq network` - build the network of a store's Interval entities.
"""

from typing import Annotated

import typer
from anystore.cli import ErrorHandler
from anystore.logging import get_logger
from nomenklatura import settings as nk_settings

from ftmq.network import Network
from ftmq.store import get_store
from ftmq.store.base import get_linker

log = get_logger(__name__)

network_cli = typer.Typer(no_args_is_help=True)


@network_cli.command("build")
def cli_network_build(
    input_uri: Annotated[
        str, typer.Option("-i", "--input-uri", help="store input uri")
    ] = nk_settings.DB_URL,
    output_uri: Annotated[
        str, typer.Option("-o", "--output-uri", help="output directory or uri")
    ] = "network",
    resolver_uri: Annotated[
        str | None,
        typer.Option(
            "--resolver-uri",
            help="resolver uri (sql database or edge dump) the entity references "
            "are resolved with, defaults to the store's own resolver",
        ),
    ] = None,
) -> None:
    """
    Build the network of a store's Interval entities into a directory, for the
    api to load (`FTMQ_API_NETWORK_URI`). An api with `FTMQ_API_RESOLVER_URI`
    needs the network built with the same `--resolver-uri`.
    """
    with ErrorHandler():
        linker = get_linker(resolver_uri) if resolver_uri else None
        store = get_store(input_uri, linker=linker)
        network = Network.from_view(store.default_view())
        network.save(output_uri)
        log.info(
            "Built network.",
            uri=output_uri,
            cells=network.cells.nnz,
            things=len(network.things),
            intervals=len(network.intervals),
            slots=network.slot_names,
        )
