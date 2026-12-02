# Hemochromatosis clinical trials pipeline

A lightweight, local-first data engineering project built around the public
ClinicalTrials.gov API. Airflow orchestrates ingestion, standardization,
validation, and curation. FastAPI exposes the curated Parquet data as a
read-only API, with an optional Vercel deployment and no separate frontend.

## Architecture

```text
ClinicalTrials.gov API v2
          |
          v
   Airflow DAG (daily, one run at a time)
          |
          +--> extract --> data/raw/<run_id>/
          |
          +--> standardize --> data/standardized/<run_id>/
          |
          +--> validate --> data/quality/<run_id>/report.json
          |
          +--> model --> data/products/*.parquet
                              |
                              v
                       FastAPI (read-only)
                       /studies, /interventions,
                       /metrics
```

The pipeline searches for **hemochromatosis** studies. Raw API responses are
retained as JSON snapshots. Standardized and curated products are Parquet files,
and DuckDB powers the API queries without a separate database server.

## Assumptions and limitations

- The source query is the ClinicalTrials.gov condition search for
  `hemochromatosis`. The standardized condition filter in the API is an
  exact-name, case-insensitive match, not a fuzzy or synonym search.
- Extraction is capped at 1,000 studies by default. When additional pages
  exist at the cap, the raw manifest records `truncated: true`; increase
  `CLINICAL_TRIALS_MAX_STUDIES` to fetch more.
- API endpoints read the latest successfully published products; they do not
  trigger a pipeline run. `/studies` and `/interventions` use `limit` and
  `offset` for pagination.
-   Airflow runs in standalone mode with SQLite and the SequentialExecutor for a
  simple local setup.
- The API container mounts curated data read-only. The pipeline publishes
  products on the shared local `data/` volume.
- Airflow runs in standalone mode with SQLite and the SequentialExecutor for a
  simple local setup.

## Requirements

- Docker Desktop with Docker Compose
- Python 3.11+ and pip (only needed to run tests locally)

All runtime components are free and can run on a laptop. Airflow uses its
single-node `standalone` mode with SQLite and the SequentialExecutor. This is
for a small interview project, not a production deployment.

## Run locally

```powershell
docker compose up --build
```

- Airflow: <http://localhost:8080>
- API docs: <http://localhost:8000/docs>

Airflow standalone prints its generated login credentials in its startup logs:

```powershell
docker compose logs airflow
```

Trigger a run from the Airflow UI, or from another terminal:

```powershell
docker compose exec airflow airflow dags trigger clinical_trials_pipeline
```

The API starts before the first pipeline run. Until curated data exists, it
returns HTTP 503 with an explanatory message. Output files are written under
`data/`, shared with the API container as read-only data.

Stop the services with `Ctrl+C`, or run `docker compose down`. The `data/`
directory is retained between runs.

## API

- `GET /health` — process health
- `GET /studies?status=RECRUITING&condition=hemochromatosis&limit=100&offset=0`
- `GET /studies/{nct_id}` — one study by its ClinicalTrials.gov identifier
- `GET /interventions?study_id=NCT01234567` — curated intervention rows
- `GET /metrics` — study totals, status counts, and phase counts

Condition filtering is a case-insensitive exact match against the standardized
condition names. Status filtering is case-insensitive.

## Deploy the API to Vercel

The FastAPI application can be deployed as a Python Function without adding a
frontend. The curated Parquet products in `data/products/` are included in the
deployment bundle; raw source snapshots and intermediate pipeline data remain
untracked. The deployed API reads this snapshot and does not run Airflow.

1. Push this repository to your GitHub account.
2. In Vercel, import the repository and deploy with the project root as the
   root directory. Vercel detects `requirements.txt` and the root `app.py`.
3. Check `/health`, `/metrics`, and `/docs` on the deployment URL.

The bundled products are a snapshot. To refresh the hosted API data, update the
curated Parquet products and redeploy. The local Airflow pipeline remains
separate from Vercel.

## Pipeline and data quality

1. **Ingestion:** fetches a bounded number of matching studies and saves each
   unmodified API page plus a manifest under `data/raw/<run_id>/`.
2. **Standardization:** extracts a stable set of fields and writes a typed
   Parquet file under `data/standardized/<run_id>/`.
3. **Quality:** checks required identifiers, unique IDs, required title/status,
   date formats, and non-negative numeric enrollment. A failed check fails the
   Airflow task and includes its errors in the task log.
4. **Modeling and curation:** creates `studies.parquet` and
   `interventions.parquet` under `data/products/`. Product writes are atomic so
   API readers do not observe a partially written file.
5. **Consumption:** FastAPI queries those Parquet products with DuckDB.

The default extraction limit is 1,000 studies. Set
`CLINICAL_TRIALS_MAX_STUDIES` on the Airflow service to adjust it. A manifest
records whether a result was truncated.

## Run tests locally

From the project directory in PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements-dev.txt
python -m pytest
```

ClinicalTrials.gov records describe registered studies; they are not patient
records and do not necessarily represent published results.
