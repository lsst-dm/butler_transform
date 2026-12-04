import asyncio

import click

from lsst.butler_transform.export._provenance_finder import ProvenanceFinder
from lsst.butler_transform.utils.butler_thread_pool import ButlerThreadPool


@click.command()
@click.argument("butler_repo")
@click.argument("collections", nargs=-1)
def search_provenance_for_runs(butler_repo: str, collections: tuple[str]) -> None:
    async def run():
        async with ButlerThreadPool.from_config(butler_repo, max_connections=16) as pool:
            async with ProvenanceFinder(pool, "run_provenance") as finder:
                await finder.add_collections(collections)
            print(finder.get_runs_found())

    asyncio.run(run())


if __name__ == "__main__":
    search_provenance_for_runs()
