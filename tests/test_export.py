# This file is part of daf_butler.
#
# Developed for the LSST Data Management System.
# This product includes software developed by the LSST Project
# (http://www.lsst.org).
# See the COPYRIGHT file at the top-level directory of this distribution
# for details of code ownership.
#
# This software is dual licensed under the GNU General Public License and also
# under a 3-clause BSD license. Recipients may choose which of these licenses
# to use; please see the files gpl-3.0.txt and/or bsd_license.txt,
# respectively.  If you choose the GPL option then the following text applies
# (but note that there is still no warranty even if you opt for BSD instead):
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <http://www.gnu.org/licenses/>.from collections.abc import Iterable

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from provenance_test_utils import STEP2A_RUNS, STEP2B_RUNS, STEP5_ATTEMPT2_RUNS, ingest_provenance_file
from pyarrow.parquet import read_table

from lsst.butler_transform.export.export_data_release import export_data_release
from lsst.butler_transform.importer.import_data_release import DataReleaseImportInfo, import_data_release
from lsst.butler_transform.utils.butler_process_pool import ButlerProcessPool
from lsst.daf.butler import (
    Butler,
    CollectionType,
    DatasetAssociation,
    DatasetType,
    MissingDatasetTypeError,
    Timespan,
)


class TestDatasetExport(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.repo = self.enterContext(tempfile.TemporaryDirectory())
        Butler.makeRepo(self.repo)
        with Butler.from_config(self.repo, writeable=True) as butler:
            butler.import_(filename="resource://lsst.daf.butler/tests/registry_data/lsstcam-subset.yaml")

    async def test_dataset_release_export(self) -> None:
        butler: Butler = self.enterContext(Butler.from_config(self.repo, writeable=True, run="runs/abc"))
        # Set up a second run collection, a tagged collection, and a chained
        # collection to use for testing collection export.
        butler.collections.register("runs/def")
        butler.collections.register("tag", CollectionType.TAGGED, doc="this is a collection")
        butler.collections.register("calib", CollectionType.CALIBRATION)
        butler.collections.register("top_level_chain", CollectionType.CHAINED)
        butler.collections.register("nested_chain", CollectionType.CHAINED)
        butler.collections.redefine_chain("top_level_chain", ["runs/abc", "nested_chain"])
        butler.collections.redefine_chain("nested_chain", ["tag", "calib"])
        dt1 = DatasetType("dt1", ["instrument", "visit"], "int", universe=butler.dimensions)
        dt2 = DatasetType("dt2", ["instrument", "detector"], "int", universe=butler.dimensions)
        dt3 = DatasetType("dt3", ["instrument", "detector"], "int", universe=butler.dimensions)
        dt4 = DatasetType(
            "dt4", ["instrument", "detector"], "int", universe=butler.dimensions, isCalibration=True
        )
        butler.registry.registerDatasetType(dt1)
        butler.registry.registerDatasetType(dt2)
        butler.registry.registerDatasetType(dt3)
        butler.registry.registerDatasetType(dt4)

        ref1 = butler.put(1, "dt1", {"instrument": "LSSTCam", "visit": 2025120200439})
        # ref2 will be looked up only by the tagged collection, because its run collection "runs/def"
        # is not in the collection chain.
        ref2 = butler.put(20, "dt1", {"instrument": "LSSTCam", "visit": 2025120200440}, run="runs/def")
        butler.registry.associate("tag", [ref2])
        ref3 = butler.put(3, "dt2", {"instrument": "LSSTCam", "detector": 10})
        # ref4 is in the tagged collection "tag", but it will not be exported
        # because it is shadowed by ref1, which appears earlier in the collection chain.
        ref4 = butler.put(4, "dt1", {"instrument": "LSSTCam", "visit": 2025120200439}, run="runs/def")
        butler.registry.associate("tag", [ref4])
        ref5 = butler.put(5, "dt4", {"instrument": "LSSTCam", "detector": 10})
        certification_timespan = Timespan.from_day_obs(20260225)
        butler.registry.certify("calib", [ref5], certification_timespan)
        # Same data ID as ref5, but a different calibration timespan.
        ref6 = butler.put(6, "dt4", {"instrument": "LSSTCam", "detector": 10}, run="runs/def")
        second_certification_timespan = Timespan.from_day_obs(20250101)
        butler.registry.certify("calib", [ref6], second_certification_timespan)
        # Set up runs that are not in any of the input collections, and can
        # only be found by following provenance files.  runs/abc's provenance
        # references the step2b runs, which leads to step2a's provenance and
        # the step2a runs.  runs/def's provenance references the
        # step5-attempt2 runs.
        provenance_only_runs = STEP2A_RUNS | STEP2B_RUNS | STEP5_ATTEMPT2_RUNS
        for run in provenance_only_runs:
            butler.collections.register(run)
        prov1 = ingest_provenance_file(butler, "step2b.qg", "runs/abc")
        prov2 = ingest_provenance_file(butler, "step5-attempt2.qg", "runs/def")
        prov_step2a = ingest_provenance_file(butler, "step2a.qg", "HSC/runs/RC2/step2a")
        prov_step2b = ingest_provenance_file(butler, "step2b.qg", "HSC/runs/RC2/step2b")
        prov_step5_attempt2 = ingest_provenance_file(
            butler, "step5-attempt2.qg", "HSC/runs/RC2/step5-attempt2"
        )
        # Config datasets are exported from every run found, including runs
        # only reachable via provenance.  "calibrate_config" matches the
        # pattern but has no datasets, so it should be left out entirely.
        isr_config = DatasetType("isr_config", butler.dimensions.empty, "int")
        butler.registry.registerDatasetType(isr_config)
        butler.registry.registerDatasetType(DatasetType("calibrate_config", butler.dimensions.empty, "int"))
        config1 = butler.put(100, isr_config)
        config2 = butler.put(200, isr_config, run="HSC/runs/RC2/step2a")

        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir_path = Path(tmpdir)
            async with ButlerProcessPool.from_config(self.repo, 16) as butler_pool:
                # dt2 is passed as a glob to verify that we expand globs.  We do
                # not explicitly pass in the collection "runs/def", instead using a
                # tagged collection to pull in "ref2".
                await export_data_release(
                    butler_pool,
                    tmpdir_path,
                    ["dt1", "d*2", "dt3", "dt4"],
                    "run_provenance",
                    ["top_level_chain"],
                    additional_provenance_dataset_types=["*_config"],
                )

            dt1_datasets = read_table(tmpdir_path.joinpath("dt1.datasets.parquet")).to_pylist()
            dt1_datasets.sort(key=lambda row: row["visit"])
            self.assertEqual(len(dt1_datasets), 2)
            self.assertEqual(dt1_datasets[0]["dataset_id"], ref1.id)
            self.assertEqual(dt1_datasets[0]["run"], "runs/abc")
            self.assertEqual(dt1_datasets[0]["instrument"], "LSSTCam")
            self.assertEqual(dt1_datasets[0]["visit"], 2025120200439)
            self.assertEqual(dt1_datasets[1]["dataset_id"], ref2.id)
            self.assertEqual(dt1_datasets[1]["run"], "runs/def")
            self.assertEqual(dt1_datasets[1]["instrument"], "LSSTCam")
            self.assertEqual(dt1_datasets[1]["visit"], 2025120200440)

            dt2_datasets = read_table(tmpdir_path.joinpath("dt2.datasets.parquet")).to_pylist()
            self.assertEqual(len(dt2_datasets), 1)
            self.assertEqual(dt2_datasets[0]["dataset_id"], ref3.id)
            self.assertEqual(dt2_datasets[0]["run"], "runs/abc")
            self.assertEqual(dt2_datasets[0]["instrument"], "LSSTCam")
            self.assertEqual(dt2_datasets[0]["detector"], 10)

            # Dataset types with no datasets are omitted from the export.
            for empty_dataset_type in ["dt3", "calibrate_config"]:
                for suffix in ["datasets", "datastore", "association"]:
                    self.assertFalse(tmpdir_path.joinpath(f"{empty_dataset_type}.{suffix}.parquet").exists())

            config_datasets = read_table(tmpdir_path.joinpath("isr_config.datasets.parquet")).to_pylist()
            self.assertCountEqual(
                [(row["run"], row["dataset_id"]) for row in config_datasets],
                [("runs/abc", config1.id), ("HSC/runs/RC2/step2a", config2.id)],
            )

            provenance_datasets = read_table(
                tmpdir_path.joinpath("run_provenance.datasets.parquet")
            ).to_pylist()
            self.assertCountEqual(
                [(row["run"], row["dataset_id"]) for row in provenance_datasets],
                [
                    ("runs/abc", prov1.id),
                    # The "prov2" dataset was not in a run referenced by the
                    # input collections directly -- there are datasets in
                    # "runs/def" referenced via a tagged collection, so this
                    # should get pulled in implicitly.
                    ("runs/def", prov2.id),
                    # These are only reachable by following provenance files.
                    ("HSC/runs/RC2/step2a", prov_step2a.id),
                    ("HSC/runs/RC2/step2b", prov_step2b.id),
                    ("HSC/runs/RC2/step5-attempt2", prov_step5_attempt2.id),
                ],
            )

            dt1_datastore = read_table(tmpdir_path.joinpath("dt1.datastore.parquet")).to_pylist()
            dt1_datastore.sort(key=lambda row: row["path"])
            self.assertEqual(len(dt1_datastore), 2)
            self.assertEqual(dt1_datastore[0]["datastore_name"], "FileDatastore@<butlerRoot>")
            self.assertEqual(dt1_datastore[0]["dataset_id"], ref1.id)
            self.assertEqual(dt1_datastore[0]["path"], str(butler.getURI(ref1)))
            self.assertEqual(dt1_datastore[0]["formatter"], "lsst.daf.butler.formatters.json.JsonFormatter")
            self.assertEqual(dt1_datastore[0]["storage_class"], "int")
            self.assertIsNone(dt1_datastore[0]["component"])
            self.assertEqual(dt1_datastore[0]["file_size"], 1)
            self.assertIsNone(dt1_datastore[0]["checksum"])
            self.assertEqual(dt1_datastore[1]["datastore_name"], "FileDatastore@<butlerRoot>")
            self.assertEqual(dt1_datastore[1]["dataset_id"], ref2.id)
            self.assertEqual(dt1_datastore[1]["path"], str(butler.getURI(ref2)))
            self.assertEqual(dt1_datastore[1]["formatter"], "lsst.daf.butler.formatters.json.JsonFormatter")
            self.assertEqual(dt1_datastore[1]["storage_class"], "int")
            self.assertIsNone(dt1_datastore[1]["component"])
            self.assertEqual(dt1_datastore[1]["file_size"], 2)
            self.assertIsNone(dt1_datastore[1]["checksum"])

            dt2_datastore = read_table(tmpdir_path.joinpath("dt2.datastore.parquet")).to_pylist()
            self.assertEqual(len(dt2_datastore), 1)
            self.assertEqual(dt2_datastore[0]["datastore_name"], "FileDatastore@<butlerRoot>")
            self.assertEqual(dt2_datastore[0]["dataset_id"], ref3.id)
            self.assertEqual(dt2_datastore[0]["path"], str(butler.getURI(ref3)))
            self.assertEqual(dt2_datastore[0]["formatter"], "lsst.daf.butler.formatters.json.JsonFormatter")
            self.assertEqual(dt2_datastore[0]["storage_class"], "int")
            self.assertIsNone(dt2_datastore[0]["component"])
            self.assertEqual(dt2_datastore[0]["file_size"], 1)
            self.assertIsNone(dt2_datastore[0]["checksum"])

            # Check export of int and string values for dimension
            # records.
            instrument_records = read_table(tmpdir_path.joinpath("instrument.dimension.parquet")).to_pylist()
            self.assertEqual(len(instrument_records), 1)
            self.assertEqual(instrument_records[0]["name"], "LSSTCam")
            self.assertEqual(instrument_records[0]["visit_max"], 6050123199999)
            self.assertEqual(instrument_records[0]["visit_system"], 2)
            self.assertEqual(instrument_records[0]["exposure_max"], 6050123199999)
            self.assertEqual(instrument_records[0]["detector_max"], 1000)
            self.assertEqual(instrument_records[0]["class_name"], "lsst.obs.lsst.LsstCam")

            # Check export of time values in dimension records.
            dayobs_records = read_table(tmpdir_path.joinpath("day_obs.dimension.parquet")).to_pylist()
            self.assertEqual(len(dayobs_records), 1)
            self.assertEqual(dayobs_records[0]["instrument"], "LSSTCam")
            self.assertEqual(dayobs_records[0]["id"], 20251202)
            self.assertEqual(dayobs_records[0]["timespan"].nsec[0], 1764676800000000000)
            self.assertEqual(dayobs_records[0]["timespan"].nsec[1], 1764763200000000000)

            # Check export of regions in dimension records.
            visit_detector_regions = read_table(
                tmpdir_path.joinpath("visit_detector_region.dimension.parquet")
            ).to_pylist()
            records = [
                x for x in visit_detector_regions if x["detector"] == 10 and x["visit"] == 2025120200439
            ]
            self.assertEqual(len(records), 1)
            region = bytes.fromhex(
                "70aec07aff7aa1c9bfa3fd86c15619e63fbc3e491b343de6bf044adf7d4116cabfc67e3cb2bc23e63ffccfb0fc572ae6bfcc8d75f09fc6c9bf028d3797543be63faedbfdf98518e6bf0d0ea2dbce51c9bf8d5d2fb5ed30e63fc2eb4fce632be6bf"
            )
            self.assertEqual(records[0]["region"].encode(), region)

            # Check export of collections.
            full_collection_table = read_table(tmpdir_path.joinpath("collections.parquet")).to_pylist()
            provenance_runs = [c for c in full_collection_table if c["name"] in provenance_only_runs]
            collection_table = [c for c in full_collection_table if c["name"] not in provenance_only_runs]
            self.assertCountEqual([c["name"] for c in provenance_runs], provenance_only_runs)
            for c in provenance_runs:
                self.assertEqual(c["type"], 1)
                self.assertEqual(c["children"], [])
            collection_table.sort(key=lambda c: c["name"])
            self.assertEqual(len(collection_table), 6)
            self.assertEqual(collection_table[0]["name"], "calib")
            self.assertEqual(collection_table[0]["type"], 4)
            self.assertEqual(collection_table[0]["doc"], "")
            self.assertEqual(collection_table[0]["children"], [])
            self.assertEqual(collection_table[1]["name"], "nested_chain")
            self.assertEqual(collection_table[1]["type"], 3)
            self.assertEqual(collection_table[1]["doc"], "")
            self.assertEqual(collection_table[1]["children"], ["tag", "calib"])
            self.assertEqual(collection_table[2]["name"], "runs/abc")
            self.assertEqual(collection_table[2]["type"], 1)
            self.assertEqual(collection_table[2]["doc"], "")
            self.assertEqual(collection_table[2]["children"], [])
            # runs/def was not given in the list of input collections, but it
            # should have been pulled in because one of the datasets in the
            # input tagged collection references it.
            self.assertEqual(collection_table[3]["name"], "runs/def")
            self.assertEqual(collection_table[3]["type"], 1)
            self.assertEqual(collection_table[3]["doc"], "")
            self.assertEqual(collection_table[3]["children"], [])
            self.assertEqual(collection_table[4]["name"], "tag")
            self.assertEqual(collection_table[4]["type"], 2)
            self.assertEqual(collection_table[4]["doc"], "this is a collection")
            self.assertEqual(collection_table[4]["children"], [])
            self.assertEqual(collection_table[5]["name"], "top_level_chain")
            self.assertEqual(collection_table[5]["type"], 3)
            self.assertEqual(collection_table[5]["doc"], "")
            self.assertEqual(collection_table[5]["children"], ["runs/abc", "nested_chain"])

            # Check export of dataset associations
            dt1_associations = read_table(tmpdir_path.joinpath("dt1.association.parquet")).to_pylist()
            self.assertEqual(len(dt1_associations), 1)
            self.assertEqual(dt1_associations[0]["dataset_id"], ref2.id)
            self.assertEqual(dt1_associations[0]["run"], "runs/def")
            self.assertEqual(dt1_associations[0]["instrument"], "LSSTCam")
            self.assertEqual(dt1_associations[0]["visit"], 2025120200440)
            self.assertEqual(dt1_associations[0]["collection"], "tag")
            self.assertEqual(dt1_associations[0]["timespan"], Timespan(None, None))
            dt2_associations = read_table(tmpdir_path.joinpath("dt2.association.parquet")).to_pylist()
            self.assertEqual(dt2_associations, [])
            dt4_associations = read_table(tmpdir_path.joinpath("dt4.association.parquet")).to_pylist()
            dt4_associations.sort(key=lambda x: x["run"])
            self.assertEqual(len(dt4_associations), 2)
            self.assertEqual(dt4_associations[0]["dataset_id"], ref5.id)
            self.assertEqual(dt4_associations[0]["run"], "runs/abc")
            self.assertEqual(dt4_associations[0]["instrument"], "LSSTCam")
            self.assertEqual(dt4_associations[0]["detector"], 10)
            self.assertEqual(dt4_associations[0]["collection"], "calib")
            self.assertEqual(dt4_associations[0]["timespan"], certification_timespan)
            self.assertEqual(dt4_associations[1]["dataset_id"], ref6.id)
            self.assertEqual(dt4_associations[1]["run"], "runs/def")
            self.assertEqual(dt4_associations[1]["instrument"], "LSSTCam")
            self.assertEqual(dt4_associations[1]["detector"], 10)
            self.assertEqual(dt4_associations[1]["collection"], "calib")
            self.assertEqual(dt4_associations[1]["timespan"], second_certification_timespan)

            # Import to a new repo and make sure it round-trips.
            import_repo = self.enterContext(tempfile.TemporaryDirectory())
            Butler.makeRepo(import_repo)
            await import_data_release(import_repo, DataReleaseImportInfo(tmpdir_path))
            with Butler.from_config(import_repo) as import_butler:
                for dimension in butler.dimensions.elements:
                    if dimension.has_own_table:
                        self.assertCountEqual(
                            butler.query_dimension_records(dimension.name, explain=False),
                            import_butler.query_dimension_records(dimension.name, explain=False),
                        )
                self.assertCountEqual(
                    butler.collections.query_info("*", include_doc=True),
                    import_butler.collections.query_info("*", include_doc=True),
                )

                for dataset_type in ["dt1", "dt2", "dt4", "isr_config"]:
                    self.assertEqual(
                        import_butler.get_dataset_type(dataset_type), butler.get_dataset_type(dataset_type)
                    )
                for dataset_type in ["dt3", "calibrate_config"]:
                    with self.assertRaises(MissingDatasetTypeError):
                        import_butler.get_dataset_type(dataset_type)
                for ref in [ref1, ref2, ref3, config1, config2]:
                    self.assertEqual(import_butler.get_dataset(ref.id), ref)

                # Check import of tag and calibration collections.
                self.assertEqual(import_butler.query_datasets("dt1", "tag"), [ref2])
                self.assertEqual(
                    sorted(
                        import_butler.registry.queryDatasetAssociations("dt4", "calib"),
                        key=lambda x: x.timespan,
                    ),
                    [
                        DatasetAssociation(ref6, "calib", second_certification_timespan),
                        DatasetAssociation(ref5, "calib", certification_timespan),
                    ],
                )
                # Check import of chained collections
                self.assertEqual(
                    import_butler.collections.get_info("top_level_chain").children,
                    ("runs/abc", "nested_chain"),
                )
                self.assertEqual(
                    import_butler.collections.get_info("nested_chain").children, ("tag", "calib")
                )

                # The export process implicitly converts URIs to absolute
                # paths, so these gets use files from their original location
                # in the original Butler.
                self.assertEqual(import_butler.get(ref1), 1)
                self.assertEqual(import_butler.get(ref2), 20)
                self.assertEqual(import_butler.get(ref3), 3)
                for ref in [prov1, prov2, prov_step2a, prov_step2b, prov_step5_attempt2]:
                    self.assertEqual(import_butler.get_dataset(ref.id), ref)
                    self.assertEqual(import_butler.getURI(ref), butler.getURI(ref))
