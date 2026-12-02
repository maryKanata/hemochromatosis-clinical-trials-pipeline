import json
from pathlib import Path
import tomllib


PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_vercel_function_includes_curated_products():
    vercel_config = json.loads((PROJECT_ROOT / "vercel.json").read_text())

    assert vercel_config["functions"]["app.py"]["includeFiles"] == (
        "{data/products/*.parquet,src/clinical_trials_pipeline/**/*.py}"
    )
    assert (PROJECT_ROOT / "data" / "products" / "studies.parquet").is_file()
    assert (PROJECT_ROOT / "data" / "products" / "interventions.parquet").is_file()


def test_vercel_dependencies_and_entrypoint_exist():
    assert (PROJECT_ROOT / "requirements.txt").is_file()
    assert (PROJECT_ROOT / "app.py").is_file()

    project = tomllib.loads((PROJECT_ROOT / "pyproject.toml").read_text())
    api_requirements = [
        line.strip()
        for line in (PROJECT_ROOT / "requirements-api.txt").read_text().splitlines()
        if line.strip()
    ]

    assert project["project"]["dependencies"] == api_requirements
