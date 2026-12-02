import json

import pyarrow as pa
import pyarrow.parquet as pq

from clinical_trials_pipeline import pipeline
from clinical_trials_pipeline.transform import STUDY_SCHEMA, standardize_study


def test_modeling_publishes_study_and_intervention_products(tmp_path, monkeypatch):
    run_id = "20261202T000000"
    monkeypatch.setattr(pipeline, "DATA_DIR", tmp_path)
    source_path = tmp_path / "standardized" / run_id / "studies.parquet"
    source_path.parent.mkdir(parents=True)
    study = standardize_study(
        {
            "protocolSection": {
                "identificationModule": {
                    "nctId": "NCT01234567",
                    "briefTitle": "Hemochromatosis study",
                },
                "statusModule": {"overallStatus": "COMPLETED"},
                "armsInterventionsModule": {
                    "interventions": [{"type": "DRUG", "name": "Example treatment"}]
                },
            }
        }
    )
    pq.write_table(
        pa.Table.from_pylist([study], schema=STUDY_SCHEMA),
        source_path,
    )
    report_path = tmp_path / "quality" / run_id / "report.json"
    report_path.parent.mkdir(parents=True)
    report_path.write_text(
        json.dumps({"passed": True, "record_count": 1, "errors": []}),
        encoding="utf-8",
    )

    product_paths = pipeline.build_products(run_id)

    studies = pq.read_table(product_paths[0])
    interventions = pq.read_table(product_paths[1]).to_pylist()
    assert studies.num_rows == 1
    assert interventions == [
        {
            "nct_id": "NCT01234567",
            "intervention_type": "DRUG",
            "intervention_name": "Example treatment",
        }
    ]
