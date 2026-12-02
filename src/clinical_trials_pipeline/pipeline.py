import json
import logging
import os
import tempfile
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from clinical_trials_pipeline.extract import fetch_studies
from clinical_trials_pipeline.settings import DATA_DIR
from clinical_trials_pipeline.transform import (
    standardize_snapshot,
    validate_parquet,
)

logger = logging.getLogger(__name__)


def extract_studies(run_id: str) -> str:
    manifest = fetch_studies(run_id, DATA_DIR)
    return str(manifest)


def standardize_studies(run_id: str) -> str:
    manifest_path = DATA_DIR / "raw" / run_id / "manifest.json"
    output_path = DATA_DIR / "standardized" / run_id / "studies.parquet"
    if not manifest_path.exists():
        raise FileNotFoundError(f"Raw manifest does not exist: {manifest_path}")
    standardize_snapshot(manifest_path, output_path)
    return str(output_path)


def validate_studies(run_id: str) -> str:
    input_path = DATA_DIR / "standardized" / run_id / "studies.parquet"
    if not input_path.exists():
        raise FileNotFoundError(f"Standardized Parquet file does not exist: {input_path}")
    report = validate_parquet(input_path)
    report_path = DATA_DIR / "quality" / run_id / "report.json"
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    if not report["passed"]:
        raise ValueError(
            f"Quality checks failed for {len(report['errors'])} issue(s): "
            + "; ".join(report["errors"][:20])
        )
    return str(report_path)


def _atomic_parquet(table: pa.Table, output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    file_descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{output_path.stem}-",
        suffix=".parquet",
        dir=output_path.parent,
    )
    os.close(file_descriptor)
    try:
        pq.write_table(table, temporary_name, compression="zstd")
        os.replace(temporary_name, output_path)
    except Exception:
        if os.path.exists(temporary_name):
            os.unlink(temporary_name)
        raise


def build_products(run_id: str) -> list[str]:
    source_path = DATA_DIR / "standardized" / run_id / "studies.parquet"
    report_path = DATA_DIR / "quality" / run_id / "report.json"
    if not source_path.exists():
        raise FileNotFoundError(f"Standardized Parquet file does not exist: {source_path}")
    if not report_path.exists():
        raise FileNotFoundError(f"Quality report does not exist: {report_path}")
    report = json.loads(report_path.read_text(encoding="utf-8"))
    if not report.get("passed"):
        raise ValueError(f"Refusing to model data with failed quality checks: {report_path}")

    source = pq.read_table(source_path)
    products_dir = DATA_DIR / "products"
    studies_path = products_dir / "studies.parquet"
    interventions_path = products_dir / "interventions.parquet"

    _atomic_parquet(source, studies_path)
    intervention_rows = []
    for study in source.select(["nct_id", "interventions"]).to_pylist():
        for intervention in study["interventions"] or []:
            intervention_rows.append(
                {
                    "nct_id": study["nct_id"],
                    "intervention_type": intervention["type"],
                    "intervention_name": intervention["name"],
                }
            )
    intervention_table = pa.Table.from_pylist(
        intervention_rows,
        schema=pa.schema(
            [
                ("nct_id", pa.string()),
                ("intervention_type", pa.string()),
                ("intervention_name", pa.string()),
            ]
        ),
    )
    _atomic_parquet(intervention_table, interventions_path)
    logger.info("Published curated products in %s", products_dir)
    return [str(studies_path), str(interventions_path)]
