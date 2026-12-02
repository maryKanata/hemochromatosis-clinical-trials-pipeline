import json
import logging
import re
from datetime import date
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)

STUDY_SCHEMA = pa.schema(
    [
        ("nct_id", pa.string()),
        ("brief_title", pa.string()),
        ("official_title", pa.string()),
        ("overall_status", pa.string()),
        ("study_type", pa.string()),
        ("phases", pa.list_(pa.string())),
        ("conditions", pa.list_(pa.string())),
        (
            "interventions",
            pa.list_(pa.struct([("type", pa.string()), ("name", pa.string())])),
        ),
        ("start_date", pa.string()),
        ("primary_completion_date", pa.string()),
        ("completion_date", pa.string()),
        ("study_first_posted", pa.string()),
        ("last_update_posted", pa.string()),
        ("enrollment_count", pa.int64()),
        ("enrollment_raw", pa.string()),
        ("enrollment_type", pa.string()),
        ("lead_sponsor", pa.string()),
    ]
)
DATE_FIELDS = (
    "start_date",
    "primary_completion_date",
    "completion_date",
    "study_first_posted",
    "last_update_posted",
)
NCT_ID_PATTERN = re.compile(r"^NCT\d{8}$")
DATE_PATTERN = re.compile(r"^\d{4}(?:-\d{2}(?:-\d{2})?)?$")


def _module(study: dict[str, Any], name: str) -> dict[str, Any]:
    protocol = study.get("protocolSection") or {}
    value = protocol.get(name) or {}
    return value if isinstance(value, dict) else {}


def _date_value(module: dict[str, Any], field: str) -> str | None:
    date_struct = module.get(field) or {}
    if isinstance(date_struct, dict):
        value = date_struct.get("date")
        return str(value).strip() if value else None
    return None


def _enrollment_value(design: dict[str, Any]) -> tuple[int | None, str | None]:
    enrollment = design.get("enrollmentInfo") or {}
    raw_value = enrollment.get("count")
    if raw_value is None:
        return None, None
    raw = str(raw_value).strip()
    try:
        return int(raw), raw
    except (TypeError, ValueError):
        return None, raw


def standardize_study(study: dict[str, Any]) -> dict[str, Any]:
    identification = _module(study, "identificationModule")
    status = _module(study, "statusModule")
    design = _module(study, "designModule")
    conditions_module = _module(study, "conditionsModule")
    intervention_module = _module(study, "armsInterventionsModule")
    sponsor_module = _module(study, "sponsorCollaboratorsModule")
    enrollment_count, enrollment_raw = _enrollment_value(design)

    interventions = []
    for intervention in intervention_module.get("interventions") or []:
        if isinstance(intervention, dict):
            interventions.append(
                {
                    "type": intervention.get("type"),
                    "name": intervention.get("name"),
                }
            )

    study_dates = {
        "start_date": _date_value(status, "startDateStruct"),
        "primary_completion_date": _date_value(
            status, "primaryCompletionDateStruct"
        ),
        "completion_date": _date_value(status, "completionDateStruct"),
        "study_first_posted": _date_value(status, "studyFirstPostDateStruct"),
        "last_update_posted": _date_value(status, "studyLastUpdatePostDateStruct"),
    }
    return {
        "nct_id": identification.get("nctId"),
        "brief_title": identification.get("briefTitle"),
        "official_title": identification.get("officialTitle"),
        "overall_status": status.get("overallStatus"),
        "study_type": design.get("studyType"),
        "phases": design.get("phases") or [],
        "conditions": conditions_module.get("conditions") or [],
        "interventions": interventions,
        **study_dates,
        "enrollment_count": enrollment_count,
        "enrollment_raw": enrollment_raw,
        "enrollment_type": (design.get("enrollmentInfo") or {}).get("type"),
        "lead_sponsor": (sponsor_module.get("leadSponsor") or {}).get("name"),
    }


def _raw_studies(manifest_path: Path) -> list[dict[str, Any]]:
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    raw_dir = manifest_path.parent
    studies = []
    for page_name in manifest["pages"]:
        payload = json.loads((raw_dir / page_name).read_text(encoding="utf-8"))
        studies.extend(payload.get("studies", []))
    return studies[: manifest["record_limit"]]


def standardize_snapshot(manifest_path: Path, output_path: Path) -> int:
    studies = [standardize_study(item) for item in _raw_studies(manifest_path)]
    output_path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pylist(studies, schema=STUDY_SCHEMA)
    pq.write_table(table, output_path, compression="zstd")
    logger.info("Standardized %s records to %s", len(studies), output_path)
    return len(studies)


def _valid_date(value: str) -> bool:
    if not DATE_PATTERN.fullmatch(value):
        return False
    try:
        if len(value) == 4:
            date(int(value), 1, 1)
        elif len(value) == 7:
            date.fromisoformat(f"{value}-01")
        else:
            date.fromisoformat(value)
    except ValueError:
        return False
    return True


def validate_rows(rows: list[dict[str, Any]]) -> list[str]:
    errors = []
    seen_ids = set()
    if not rows:
        errors.append("dataset is empty")
    for index, row in enumerate(rows):
        prefix = f"row {index}"
        nct_id = row.get("nct_id")
        if not isinstance(nct_id, str) or not NCT_ID_PATTERN.fullmatch(nct_id):
            errors.append(f"{prefix}: invalid or missing nct_id {nct_id!r}")
        elif nct_id in seen_ids:
            errors.append(f"{prefix}: duplicate nct_id {nct_id}")
        else:
            seen_ids.add(nct_id)

        for field in ("brief_title", "overall_status"):
            if not isinstance(row.get(field), str) or not row[field].strip():
                errors.append(f"{prefix}: missing required {field}")

        for field in DATE_FIELDS:
            value = row.get(field)
            if value is not None and not _valid_date(value):
                errors.append(f"{prefix}: invalid {field} {value!r}")

        raw_enrollment = row.get("enrollment_raw")
        enrollment = row.get("enrollment_count")
        if raw_enrollment is not None:
            try:
                parsed_enrollment = int(raw_enrollment)
            except (TypeError, ValueError):
                errors.append(f"{prefix}: enrollment is not an integer {raw_enrollment!r}")
            else:
                if parsed_enrollment < 0:
                    errors.append(f"{prefix}: enrollment must not be negative")
                if enrollment != parsed_enrollment:
                    errors.append(f"{prefix}: enrollment_count does not match enrollment")
    return errors


def validate_parquet(input_path: Path) -> dict[str, Any]:
    table = pq.read_table(input_path)
    rows = table.to_pylist()
    errors = validate_rows(rows)
    report = {
        "record_count": len(rows),
        "passed": not errors,
        "errors": errors,
    }
    if errors:
        logger.error("Quality checks failed for %s issue(s)", len(errors))
    else:
        logger.info("Quality checks passed for %s records", len(rows))
    return report
