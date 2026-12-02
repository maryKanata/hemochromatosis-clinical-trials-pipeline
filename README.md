# Hemochromatosis clinical trials pipeline

A lightweight, local-first data engineering project built around the public
ClinicalTrials.gov API. Airflow orchestrates ingestion, standardization,
validation, and curation. FastAPI exposes the curated Parquet data as a
read-only API, with an optional Vercel deployment and no separate frontend.

## Value proposition

This project turns public clinical-trial registry records into consistent,
quality-checked data products that are straightforward to explore and reuse.
It demonstrates an end-to-end data engineering workflow, from paginated source
ingestion and data-quality gates to analytical models and an API, using free,
lightweight tools that can run locally.

The result is useful both as an interview project and as a small example of how
researchers or analysts could browse registered hemochromatosis studies without
handling the source API's nested response format themselves. It reports what is
registered in the source; it does not assess treatment effectiveness or provide
medical guidance.

## Architecture

```text
ClinicalTrials.gov API v2
          |
          v
   Airflow DAG (daily at 06:00 UTC, one active run)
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
- Airflow runs in standalone mode with SQLite and the SequentialExecutor.
- The API container mounts curated data read-only. The pipeline publishes
  products on the shared local `data/` volume.

## Requirements

- Docker Desktop with Docker Compose
- Python 3.11+ and pip (only needed to run tests locally)

The application stack uses free and open-source components and can run on a
laptop. Airflow uses single-node `standalone` mode with SQLite and the
SequentialExecutor.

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

## Consumption: what you can explore

The API is the consumption layer: it serves JSON from two curated Parquet
products, so consumers can inspect individual records or get a compact overview
without downloading or transforming the source data.

| Endpoint | What it provides |
| --- | --- |
| `GET /studies` | A paginated list of studies; optionally filter by status and exact condition name. Each result includes titles, status, study type, phases, conditions, interventions, dates, enrollment, and lead sponsor. |
| `GET /studies/{nct_id}` | One complete standardized study record, identified by its ClinicalTrials.gov NCT ID. |
| `GET /interventions` | Intervention type and name linked to each study; optionally filter by study ID. |
| `GET /metrics` | Total study count plus counts grouped by overall status and phase. |
| `GET /health` | A simple check that the API process is responding. |

For example, `/studies?status=RECRUITING&condition=hemochromatosis&limit=5`
returns a JSON object with an `items` array and pagination metadata. `/metrics`
returns aggregate counts that can be used for a quick snapshot of the curated
dataset. Interactive endpoint documentation is available at `/docs`.

Condition filtering is a case-insensitive exact match against the standardized
condition names. Status filtering is case-insensitive.

## Deploy the API to Vercel

The FastAPI application can be deployed as a Python Function without adding a
frontend. The curated Parquet products in `data/products/` are included in the
deployment bundle. Raw source snapshots and intermediate pipeline data are
gitignored and are not part of the repository-based deployment. The deployed
API reads this snapshot and does not run Airflow.

1. Push this repository to your GitHub account.
2. In Vercel, import the repository and deploy with the project root as the
   root directory. Vercel uses `pyproject.toml` for the Python dependencies
   and the root `app.py` as the FastAPI entrypoint. The API dependency pins are
   kept aligned with `requirements-api.txt` for local installs.
3. Check `/health`, `/metrics`, and `/docs` on the deployment URL.

The current production API is available at
<https://hemochromatosis-clinical-trials-pip.vercel.app>. Its interactive
documentation is at <https://hemochromatosis-clinical-trials-pip.vercel.app/docs>.

The bundled products are a snapshot. A push to the connected GitHub repository
triggers a deployment, but it does not run the Airflow pipeline. To refresh the
hosted API data, run the local pipeline, commit the updated curated Parquet
products, and push them. Airflow remains separate from Vercel.

## Pipeline and data quality

1. **Ingestion:** fetches a bounded number of matching studies and saves each
   unmodified API page plus a manifest under `data/raw/<run_id>/`.
2. **Standardization:** extracts a stable set of fields and writes a typed
   Parquet file under `data/standardized/<run_id>/`.
3. **Quality:** checks required identifiers, unique IDs, required title/status,
   date formats, and non-negative numeric enrollment. A failed check fails the
   Airflow task and includes its errors in the task log.
4. **Modeling and curation:** creates `studies.parquet` and
   `interventions.parquet` under `data/products/`. Each product file is written
   atomically so API readers do not observe a partially written Parquet file.
5. **Consumption:** FastAPI queries those Parquet products with DuckDB and
   returns study records, intervention rows, and summary counts as JSON.

The DAG runs daily at 06:00 UTC, with catchup disabled and at most one active
run. It can also be triggered manually from the Airflow UI or CLI. Failed tasks
are retried once after five minutes. The default extraction limit is 1,000
studies. Set `CLINICAL_TRIALS_MAX_STUDIES` on the Airflow service to adjust it.
A manifest records whether a result was truncated.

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
