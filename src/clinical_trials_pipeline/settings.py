import os
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = Path(os.environ.get("CLINICAL_TRIALS_DATA_DIR", PROJECT_ROOT / "data"))
MAX_STUDIES = int(os.environ.get("CLINICAL_TRIALS_MAX_STUDIES", "1000"))
API_BASE_URL = "https://clinicaltrials.gov/api/v2/studies"
