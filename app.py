import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))

from clinical_trials_pipeline.api import app

__all__ = ["app"]
