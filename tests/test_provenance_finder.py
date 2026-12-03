from __future__ import annotations

import tempfile
import unittest
from unittest.mock import call, patch

from provenance_test_utils import STEP2A_RUNS, STEP2B_RUNS, STEP5_ATTEMPT2_RUNS, ingest_provenance_file

from lsst.butler_transform.export._provenance_finder import ProvenanceFinder
from lsst.butler_transform.utils.butler_thread_pool import ButlerThreadPool
from lsst.daf.butler import Butler, CollectionType
from lsst.resources import ResourcePath


class TestProvenanceFinder(unittest.IsolatedAsyncioTestCase):
    """Tests for ProvenanceFinder.

    Only step2a, step2b and step5-attempt2 have provenance files, so the
    search stops at any other run.
    """

    def setUp(self) -> None:
        self.repo = self.enterContext(tempfile.TemporaryDirectory())
        Butler.makeRepo(self.repo)
        with Butler.from_config(self.repo, writeable=True) as butler:
            for run in STEP2A_RUNS | STEP2B_RUNS | STEP5_ATTEMPT2_RUNS:
                butler.collections.register(run)
            butler.collections.register("chain", CollectionType.CHAINED)
            butler.collections.redefine_chain("chain", ["HSC/runs/RC2/step2b"])

            # Ingest each provenance file into the run that it describes, and
            # remember where it ended up in the repo.
            self.provenance_uris: dict[str, ResourcePath] = {}
            for filename, run in [
                ("step2a.qg", "HSC/runs/RC2/step2a"),
                ("step2b.qg", "HSC/runs/RC2/step2b"),
                ("step5-attempt2.qg", "HSC/runs/RC2/step5-attempt2"),
            ]:
                ref = ingest_provenance_file(butler, filename, run)
                self.provenance_uris[run] = butler.getURI(ref)

    async def test_recursive_search(self) -> None:
        """Starting from step2b finds step2a via step2b's provenance, then
        step1 (and the calib/skymap runs) via step2a's provenance.
        """
        async with ButlerThreadPool.from_config(self.repo, 4) as butler_pool:
            finder = ProvenanceFinder(butler_pool, "run_provenance")
            # Record which provenance files are read, while still reading them.
            with patch.object(
                finder, "_find_runs_in_file", wraps=finder._find_runs_in_file
            ) as find_runs_in_file:
                async with finder:
                    await finder.add_collections(["HSC/runs/RC2/step2b"])

        self.assertEqual(finder.get_runs_found(), STEP2B_RUNS | STEP2A_RUNS)
        # Each provenance file is read exactly once.
        self.assertEqual(find_runs_in_file.await_count, 2)
        find_runs_in_file.assert_has_awaits(
            [
                call(self.provenance_uris["HSC/runs/RC2/step2b"]),
                call(self.provenance_uris["HSC/runs/RC2/step2a"]),
            ],
            any_order=True,
        )

    async def test_search_through_chain(self) -> None:
        """Provenance in a child of a chained collection is found."""
        async with ButlerThreadPool.from_config(self.repo, 4) as butler_pool:
            finder = ProvenanceFinder(butler_pool, "run_provenance")
            async with finder:
                await finder.add_collections(["chain"])

        self.assertEqual(finder.get_runs_found(), STEP2B_RUNS | STEP2A_RUNS)

    async def test_no_provenance(self) -> None:
        """Collections without provenance datasets find nothing."""
        async with ButlerThreadPool.from_config(self.repo, 4) as butler_pool:
            finder = ProvenanceFinder(butler_pool, "run_provenance")
            with patch.object(
                finder, "_find_runs_in_file", wraps=finder._find_runs_in_file
            ) as find_runs_in_file:
                async with finder:
                    await finder.add_collections(["HSC/runs/RC2/step1", "HSC/misc"])

        self.assertEqual(finder.get_runs_found(), set())
        find_runs_in_file.assert_not_awaited()

    async def test_add_collections_multiple_times(self) -> None:
        """add_collections can be called repeatedly, including with runs that
        have already been found, without re-reading any provenance file.
        """
        async with ButlerThreadPool.from_config(self.repo, 4) as butler_pool:
            finder = ProvenanceFinder(butler_pool, "run_provenance")
            with patch.object(
                finder, "_find_runs_in_file", wraps=finder._find_runs_in_file
            ) as find_runs_in_file:
                async with finder:
                    await finder.add_collections(["HSC/runs/RC2/step2b"])
                    await finder.add_collections(["HSC/runs/RC2/step5-attempt2"])
                    await finder.add_collections(["HSC/runs/RC2/step2a", "HSC/runs/RC2/step2b"])

        self.assertEqual(finder.get_runs_found(), STEP2B_RUNS | STEP2A_RUNS | STEP5_ATTEMPT2_RUNS)
        self.assertEqual(find_runs_in_file.await_count, 3)
        find_runs_in_file.assert_has_awaits(
            [
                call(self.provenance_uris["HSC/runs/RC2/step2b"]),
                call(self.provenance_uris["HSC/runs/RC2/step2a"]),
                call(self.provenance_uris["HSC/runs/RC2/step5-attempt2"]),
            ],
            any_order=True,
        )

    async def test_misuse(self) -> None:
        """Using the finder outside its intended lifecycle raises."""
        async with ButlerThreadPool.from_config(self.repo, 4) as butler_pool:
            finder = ProvenanceFinder(butler_pool, "run_provenance")

            # Not started yet.
            with self.assertRaises(AssertionError):
                finder.get_runs_found()
            with self.assertRaises(AssertionError):
                await finder.add_collections(["HSC/runs/RC2/step2b"])

            async with finder:
                await finder.add_collections(["HSC/runs/RC2/step2b"])
                # Search hasn't finished yet.
                with self.assertRaises(AssertionError):
                    finder.get_runs_found()

            # Finished, so this works now.
            self.assertIn("HSC/runs/RC2/step1", finder.get_runs_found())

            # An instance can only be used once.
            with self.assertRaises(AssertionError):
                async with finder:
                    pass
