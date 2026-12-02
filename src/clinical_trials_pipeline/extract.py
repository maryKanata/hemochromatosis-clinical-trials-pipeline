import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from clinical_trials_pipeline.settings import API_BASE_URL, MAX_STUDIES

logger = logging.getLogger(__name__)
PAGE_SIZE_LIMIT = 1000
REQUEST_TIMEOUT_SECONDS = 60


def fetch_studies(run_id: str, data_dir: Path) -> Path:
    if MAX_STUDIES < 1:
        raise ValueError("CLINICAL_TRIALS_MAX_STUDIES must be at least 1")

    raw_dir = data_dir / "raw" / run_id
    raw_dir.mkdir(parents=True, exist_ok=True)
    page_size = min(PAGE_SIZE_LIMIT, MAX_STUDIES)
    page_token = None
    pages = []
    total_studies = 0
    truncated = False

    while total_studies < MAX_STUDIES:
        params = {
            "query.cond": "hemochromatosis",
            "pageSize": str(page_size),
            "format": "json",
        }
        if page_token:
            params["pageToken"] = page_token
        url = f"{API_BASE_URL}?{urlencode(params)}"
        request = Request(
            url,
            headers={"User-Agent": "clinical-trials-data-engineering-project/1.0"},
        )
        try:
            with urlopen(request, timeout=REQUEST_TIMEOUT_SECONDS) as response:
                response_body = response.read()
            payload = json.loads(response_body)
        except (
            HTTPError,
            URLError,
            TimeoutError,
            UnicodeDecodeError,
            json.JSONDecodeError,
        ) as exc:
            raise RuntimeError(f"ClinicalTrials.gov request failed: {exc}") from exc

        if not isinstance(payload, dict):
            raise ValueError("ClinicalTrials.gov response is not a JSON object")
        studies = payload.get("studies", [])
        if not isinstance(studies, list):
            raise ValueError("ClinicalTrials.gov response field 'studies' is not a list")
        page_number = len(pages) + 1
        page_path = raw_dir / f"page-{page_number:04d}.json"
        page_path.write_bytes(response_body)
        pages.append(page_path.name)
        total_studies += len(studies)
        page_token = payload.get("nextPageToken")
        if not page_token:
            break
        if total_studies >= MAX_STUDIES:
            truncated = True
            logger.warning(
                "Study limit of %s reached; additional API results were not fetched",
                MAX_STUDIES,
            )
            break

    manifest = {
        "query": "hemochromatosis",
        "fetched_at": datetime.now(timezone.utc).isoformat(),
        "record_limit": MAX_STUDIES,
        "study_count": min(total_studies, MAX_STUDIES),
        "truncated": truncated,
        "pages": pages,
    }
    manifest_path = raw_dir / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    logger.info("Saved %s study records to %s", manifest["study_count"], raw_dir)
    return manifest_path
