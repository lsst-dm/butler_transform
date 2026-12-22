"""Shared test data for tests that need real provenance files.

The files in ``tests/data/provenance`` were produced by the RC2 mock pipeline
in ci_middleware (``data/RC2/<step>-prov.qg``).
"""

from __future__ import annotations

from pathlib import Path

from lsst.daf.butler import Butler, DataCoordinate, DatasetRef, DatasetType, FileDataset
from lsst.pipe.base.quantum_graph.formatter import ProvenanceFormatter

PROVENANCE_DIR = Path(__file__).parent / "data" / "provenance"

# The runs referenced by the datasets in each provenance file.
STEP2A_RUNS = {
    "HSC/runs/RC2/step2a",
    "HSC/runs/RC2/step1",
    "HSC/calib/unbounded",
    "HSC/calib/versioned",
    "skymaps",
}
STEP2B_RUNS = {"HSC/runs/RC2/step2b", "HSC/runs/RC2/step2a", "HSC/misc"}
STEP5_ATTEMPT2_RUNS = {"HSC/runs/RC2/step5-attempt2", "HSC/runs/RC2/step5-attempt1"}


def ingest_provenance_file(butler: Butler, filename: str, run: str) -> DatasetRef:
    """Ingest a file from ``PROVENANCE_DIR`` as a ``run_provenance`` dataset in
    ``run``, which must already exist.

    The dataset type definition matches the one used by pipe_base's
    ``ingest_graph``.
    """
    dataset_type = DatasetType("run_provenance", butler.dimensions.empty, "ProvenanceQuantumGraph")
    butler.registry.registerDatasetType(dataset_type)
    ref = DatasetRef(dataset_type, DataCoordinate.make_empty(butler.dimensions), run=run)
    butler.ingest(
        FileDataset(refs=[ref], path=str(PROVENANCE_DIR / filename), formatter=ProvenanceFormatter),
        transfer="copy",
    )
    return ref
