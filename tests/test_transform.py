import json

from clinical_trials_pipeline.transform import standardize_study, validate_rows
from clinical_trials_pipeline.transform import (
    standardize_snapshot,
    validate_parquet,
)


def sample_study():
    return {
        "protocolSection": {
            "identificationModule": {
                "nctId": "NCT01234567",
                "briefTitle": "Study of hereditary hemochromatosis",
                "officialTitle": "A study title",
            },
            "statusModule": {
                "overallStatus": "COMPLETED",
                "startDateStruct": {"date": "2022-01"},
                "studyFirstPostDateStruct": {"date": "2021"},
            },
            "designModule": {
                "studyType": "INTERVENTIONAL",
                "phases": ["PHASE2"],
                "enrollmentInfo": {"count": 42, "type": "ACTUAL"},
            },
            "conditionsModule": {"conditions": ["Hemochromatosis"]},
            "armsInterventionsModule": {
                "interventions": [{"type": "DRUG", "name": "Example treatment"}]
            },
            "sponsorCollaboratorsModule": {
                "leadSponsor": {"name": "Example sponsor"}
            },
        }
    }


def test_standardize_study_maps_nested_api_fields():
    row = standardize_study(sample_study())

    assert row["nct_id"] == "NCT01234567"
    assert row["start_date"] == "2022-01"
    assert row["enrollment_count"] == 42
    assert row["conditions"] == ["Hemochromatosis"]
    assert row["interventions"] == [
        {"type": "DRUG", "name": "Example treatment"}
    ]
    assert validate_rows([row]) == []


def test_validation_reports_duplicate_ids_invalid_dates_and_enrollment():
    row = standardize_study(sample_study())
    row["start_date"] = "2022-13-40"
    row["enrollment_raw"] = "-1"
    row["enrollment_count"] = -1

    errors = validate_rows([row, row])

    assert any("invalid start_date" in error for error in errors)
    assert any("enrollment must not be negative" in error for error in errors)
    assert any("duplicate nct_id" in error for error in errors)


def test_snapshot_is_standardized_to_parquet_and_validated(tmp_path):
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    (raw_dir / "page-0001.json").write_text(
        json.dumps({"studies": [sample_study()]}),
        encoding="utf-8",
    )
    manifest_path = raw_dir / "manifest.json"
    manifest_path.write_text(
        json.dumps({"pages": ["page-0001.json"], "record_limit": 100}),
        encoding="utf-8",
    )
    output_path = tmp_path / "standardized" / "studies.parquet"

    record_count = standardize_snapshot(manifest_path, output_path)
    report = validate_parquet(output_path)

    assert record_count == 1
    assert report == {"record_count": 1, "passed": True, "errors": []}


def test_empty_dataset_fails_quality_validation():
    assert validate_rows([]) == ["dataset is empty"]
