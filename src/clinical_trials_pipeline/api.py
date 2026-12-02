from pathlib import Path
from typing import Any

import duckdb
from fastapi import FastAPI, HTTPException, Query

from clinical_trials_pipeline.settings import DATA_DIR

app = FastAPI(
    title="Clinical Trials Data API",
    description="Read-only access to curated hemochromatosis study products.",
    version="1.0.0",
)

API_ENDPOINTS = {
    "docs": "/docs",
    "health": "/health",
    "studies": "/studies",
    "interventions": "/interventions",
    "metrics": "/metrics",
}


def _product_path(name: str) -> Path:
    path = DATA_DIR / "products" / name
    if not path.is_file():
        raise HTTPException(
            status_code=503,
            detail="Curated data is not available yet. Run the Airflow pipeline first.",
        )
    return path


def _query(sql: str, parameters: list[Any]) -> list[dict[str, Any]]:
    connection = duckdb.connect(":memory:")
    try:
        cursor = connection.execute(sql, parameters)
        columns = [description[0] for description in cursor.description]
        return [dict(zip(columns, row)) for row in cursor.fetchall()]
    except duckdb.Error as exc:
        raise HTTPException(status_code=500, detail="Unable to query curated data") from exc
    finally:
        connection.close()


@app.get("/")
def root() -> dict[str, Any]:
    return {
        "message": "Hemochromatosis Clinical Trials API",
        "description": "Explore curated ClinicalTrials.gov study data.",
        "endpoints": API_ENDPOINTS,
    }


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/studies")
def list_studies(
    status: str | None = None,
    condition: str | None = None,
    limit: int = Query(default=100, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
) -> dict[str, Any]:
    studies_path = _product_path("studies.parquet")
    rows = _query(
        """
        SELECT nct_id, brief_title, official_title, overall_status, study_type,
               phases, conditions, interventions, start_date, primary_completion_date,
               completion_date, study_first_posted, last_update_posted,
               enrollment_count, enrollment_type, lead_sponsor
        FROM read_parquet(?)
        WHERE (? IS NULL OR lower(overall_status) = lower(?))
          AND (? IS NULL OR list_contains(
              list_transform(conditions, condition_name -> lower(condition_name)),
              lower(?)
          ))
        ORDER BY nct_id
        LIMIT ? OFFSET ?
        """,
        [str(studies_path), status, status, condition, condition, limit, offset],
    )
    return {"items": rows, "limit": limit, "offset": offset}


@app.get("/interventions")
def list_interventions(
    study_id: str | None = None,
    limit: int = Query(default=100, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
) -> dict[str, Any]:
    interventions_path = _product_path("interventions.parquet")
    rows = _query(
        """
        SELECT nct_id, intervention_type, intervention_name
        FROM read_parquet(?)
        WHERE (? IS NULL OR nct_id = ?)
        ORDER BY nct_id, intervention_name
        LIMIT ? OFFSET ?
        """,
        [
            str(interventions_path),
            study_id.upper() if study_id else None,
            study_id.upper() if study_id else None,
            limit,
            offset,
        ],
    )
    return {"items": rows, "limit": limit, "offset": offset}


@app.get("/studies/{nct_id}")
def get_study(nct_id: str) -> dict[str, Any]:
    studies_path = _product_path("studies.parquet")
    rows = _query(
        "SELECT * FROM read_parquet(?) WHERE nct_id = ?",
        [str(studies_path), nct_id.upper()],
    )
    if not rows:
        raise HTTPException(status_code=404, detail="Study not found")
    return rows[0]


@app.get("/metrics")
def get_metrics() -> dict[str, Any]:
    studies_path = _product_path("studies.parquet")
    total = _query("SELECT count(*) AS total FROM read_parquet(?)", [str(studies_path)])[0][
        "total"
    ]
    statuses = _query(
        """
        SELECT overall_status, count(*) AS study_count
        FROM read_parquet(?)
        GROUP BY overall_status
        ORDER BY study_count DESC, overall_status
        """,
        [str(studies_path)],
    )
    phases = _query(
        """
        SELECT phase, count(DISTINCT nct_id) AS study_count
        FROM read_parquet(?) CROSS JOIN UNNEST(phases) AS phase_rows(phase)
        GROUP BY phase
        ORDER BY study_count DESC, phase
        """,
        [str(studies_path)],
    )
    return {"total_studies": total, "by_status": statuses, "by_phase": phases}
