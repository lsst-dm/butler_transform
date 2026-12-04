import asyncio
from collections.abc import AsyncGenerator, Iterable
from concurrent.futures import ProcessPoolExecutor
from contextlib import asynccontextmanager
from typing import Self

from anyio import AsyncContextManagerMixin, create_task_group

from lsst.daf.butler import Butler, DatasetRef
from lsst.pipe.base.quantum_graph import ProvenanceQuantumGraphReader
from lsst.resources import ResourcePath

from ..utils.butler_pool import ButlerPool
from ..utils.mp_context import get_clean_mp_context


class ProvenanceFinder(AsyncContextManagerMixin):
    """Recursively searches Quantum Provenance Graph files to find all the runs
    referenced by datasets in the graph.
    """

    def __init__(self, butler_pool: ButlerPool, provenance_dataset_type: str):
        self._butler_pool = butler_pool
        self._provenance_dataset_type = provenance_dataset_type
        self._seen_runs = set[str]()
        self._started_count = 0
        self._finished_count = 0
        self.started = False
        self.finished = False

    @asynccontextmanager
    async def __asynccontextmanager__(self) -> AsyncGenerator[Self]:
        if self.started:
            raise AssertionError("ProvenanceFinder instance should only be used once.")
        with ProcessPoolExecutor(max_workers=32, mp_context=get_clean_mp_context()) as process_pool:
            self._process_pool = process_pool
            async with create_task_group() as tg:
                self.started = True
                self._task_group = tg
                yield self
        self.finished = True

    def get_runs_found(self) -> set[str]:
        """
        Returns the list of run collections referenced by provenance files
        found during the search.

        Notes
        -----
        This includes the runs found by recursively scanning the provenance
        files found in the initial collections, plus the runs containing the
        initial provenance files that seeded the search.
        """
        if not self.finished:
            raise AssertionError("ProvenanceFinder has not finished running yet.")
        return set(self._seen_runs)

    async def add_collections(self, initial_collections: Iterable[str]) -> None:
        """Start the search for run collections by adding a list of collections
        to search for provenance files.

        Notes
        -----
        This may be called more than once, and is safe to call even after the
        search has already started.

        The search takes into account only provenance files found in these
        collections -- no other datasets are used to find runs to seed the
        search. (In other words -- all RUN collections in the input collections
        will be searched, but TAGGED and CALIBRATION collections are not unless
        they directly contain provenance datasets.)
        """
        if not self.started:
            raise AssertionError("ProvenanceFinder context manager has not been entered.")
        provenance_refs = await self._butler_pool.run_with_butler(
            _find_provenance_datasets, self._provenance_dataset_type, list(initial_collections)
        )
        runs = [ref.run for ref in provenance_refs]
        await self._enqueue_runs(runs)

    async def _enqueue_runs(self, run_collections: Iterable[str]) -> None:
        new_runs = set(run_collections) - self._seen_runs
        self._seen_runs.update(new_runs)
        if len(new_runs) > 0:
            print(f"Found new runs: {new_runs}")
            provenance_refs = await self._butler_pool.run_with_butler(
                _find_provenance_datasets, self._provenance_dataset_type, run_collections
            )
            uris = await self._butler_pool.run_with_butler(_get_provenance_uris, provenance_refs)
            for uri in uris:
                self._started_count += 1
                self._task_group.start_soon(self._find_runs_in_file, uri)

    async def _find_runs_in_file(self, uri: ResourcePath) -> None:
        print(f"Searching {uri} for runs.")
        runs_found = await asyncio.get_running_loop().run_in_executor(
            self._process_pool, _find_runs_in_file_sync, uri
        )
        await self._enqueue_runs(runs_found)
        self._finished_count += 1
        print(f"Done searching {uri} for runs. {self._finished_count}/{self._started_count}")


def _find_runs_in_file_sync(uri: ResourcePath) -> set[str]:
    with ProvenanceQuantumGraphReader.open(uri) as reader:
        runs_found = set[str]()
        for dataset in reader.fetch_all_datasets():
            run = dataset.run
            if run not in runs_found:
                runs_found.add(run)
    return runs_found


def _find_provenance_datasets(
    butler: Butler, provenance_dataset_type: str, collections: Iterable[str]
) -> list[DatasetRef]:
    return butler.query_datasets(
        provenance_dataset_type, collections, find_first=False, limit=None, explain=False
    )


def _get_provenance_uris(butler: Butler, refs: list[DatasetRef]) -> list[ResourcePath]:
    output: list[ResourcePath] = []
    for ref, uris in butler.get_many_uris(refs).items():
        if uris.primaryURI is None:
            raise LookupError(f"No file available for provenance dataset {ref}")
        output.append(uris.primaryURI)

    return output
