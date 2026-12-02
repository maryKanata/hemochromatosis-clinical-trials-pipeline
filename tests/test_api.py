import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from fastapi import HTTPException

from clinical_trials_pipeline import api
from clinical_trials_pipeline.transform import STUDY_SCHEMA, standardize_study


def test_root_describes_api_and_links_to_endpoints():
    response = api.root()

    assert response["message"] == "Hemochromatosis Clinical Trials API"
    assert response["endpoints"] == {
        "docs": "/docs",
        "health": "/health",
        "studies": "/studies",
        "interventions": "/interventions",
        "metrics": "/metrics",
    }


def test_api_serves_curated_studies_interventions_and_metrics(tmp_path, monkeypatch):
    monkeypatch.setattr(api, "DATA_DIR", tmp_path)
    products_dir = tmp_path / "products"
    products_dir.mkdir()
    study = standardize_study(
        {
            "protocolSection": {
                "identificationModule": {
                    "nctId": "NCT01234567",
                    "briefTitle": "Hemochromatosis study",
                },
                "statusModule": {"overallStatus": "COMPLETED"},
                "conditionsModule": {"conditions": ["Hemochromatosis"]},
                "designModule": {"phases": ["PHASE2"]},
                "armsInterventionsModule": {
                    "interventions": [{"type": "DRUG", "name": "Example treatment"}]
                },
            }
        }
    )
    pq.write_table(
        pa.Table.from_pylist([study], schema=STUDY_SCHEMA),
        products_dir / "studies.parquet",
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "nct_id": "NCT01234567",
                    "intervention_type": "DRUG",
                    "intervention_name": "Example treatment",
                }
            ],
            schema=pa.schema(
                [
                    ("nct_id", pa.string()),
                    ("intervention_type", pa.string()),
                    ("intervention_name", pa.string()),
                ]
            ),
        ),
        products_dir / "interventions.parquet",
    )

    studies = api.list_studies(
        status="completed",
        condition="hemochromatosis",
        limit=100,
        offset=0,
    )
    interventions = api.list_interventions(
        study_id="nct01234567",
        limit=100,
        offset=0,
    )
    metrics = api.get_metrics()

    assert studies["items"][0]["nct_id"] == "NCT01234567"
    assert studies["items"][0]["interventions"][0]["name"] == "Example treatment"
    assert interventions["items"][0]["intervention_name"] == "Example treatment"
    assert metrics["total_studies"] == 1
    assert metrics["by_status"][0]["overall_status"] == "COMPLETED"
    assert metrics["by_phase"][0]["phase"] == "PHASE2"


def test_api_reports_missing_curated_product(tmp_path, monkeypatch):
    monkeypatch.setattr(api, "DATA_DIR", tmp_path)

    with pytest.raises(HTTPException) as error:
        api.list_studies()

    assert error.value.status_code == 503


def test_api_studies_support_limit_and_offset(tmp_path, monkeypatch):
    monkeypatch.setattr(api, "DATA_DIR", tmp_path)
    products_dir = tmp_path / "products"
    products_dir.mkdir()
    studies = [
        standardize_study(
            {
                "protocolSection": {
                    "identificationModule": {
                        "nctId": f"NCT0000000{number}",
                        "briefTitle": f"Study {number}",
                    },
                    "statusModule": {"overallStatus": "COMPLETED"},
                }
            }
        )
        for number in range(1, 4)
    ]
    pq.write_table(
        pa.Table.from_pylist(studies, schema=STUDY_SCHEMA),
        products_dir / "studies.parquet",
    )

    response = api.list_studies(limit=1, offset=1)

    assert response["items"][0]["nct_id"] == "NCT00000002"
    assert response["limit"] == 1
    assert response["offset"] == 1
