import json
from io import BytesIO
from urllib.error import URLError
from urllib.parse import parse_qs, urlparse

import pytest

from clinical_trials_pipeline import extract


class MockResponse(BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


def api_page(studies, next_page_token=None):
    payload = {"studies": studies}
    if next_page_token:
        payload["nextPageToken"] = next_page_token
    return json.dumps(payload).encode()


def test_fetch_studies_saves_raw_pages_and_follows_pagination(tmp_path, monkeypatch):
    monkeypatch.setattr(extract, "MAX_STUDIES", 3)
    responses = [
        api_page([{"id": 1}, {"id": 2}], "next-page"),
        api_page([{"id": 3}]),
    ]
    requested_urls = []

    def mock_urlopen(request, timeout):
        requested_urls.append(request.full_url)
        assert timeout == extract.REQUEST_TIMEOUT_SECONDS
        return MockResponse(responses.pop(0))

    monkeypatch.setattr(extract, "urlopen", mock_urlopen)

    manifest_path = extract.fetch_studies("test-run", tmp_path)

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest["study_count"] == 3
    assert manifest["truncated"] is False
    assert len(manifest["pages"]) == 2
    assert len(responses) == 0
    second_query = parse_qs(urlparse(requested_urls[1]).query)
    assert second_query["pageToken"] == ["next-page"]
    assert json.loads(
        (manifest_path.parent / manifest["pages"][0]).read_text(encoding="utf-8")
    )["studies"] == [{"id": 1}, {"id": 2}]


def test_fetch_studies_surfaces_request_failure(tmp_path, monkeypatch):
    monkeypatch.setattr(extract, "MAX_STUDIES", 2)

    def fail_request(*_args, **_kwargs):
        raise URLError("network unavailable")

    monkeypatch.setattr(extract, "urlopen", fail_request)

    with pytest.raises(RuntimeError, match="network unavailable"):
        extract.fetch_studies("failed-run", tmp_path)

    assert not (tmp_path / "raw" / "failed-run" / "manifest.json").exists()


def test_fetch_studies_marks_truncation_at_exact_limit(tmp_path, monkeypatch):
    monkeypatch.setattr(extract, "MAX_STUDIES", 2)
    monkeypatch.setattr(
        extract,
        "urlopen",
        lambda *_args, **_kwargs: MockResponse(
            api_page([{"id": 1}, {"id": 2}], "more-results")
        ),
    )

    manifest_path = extract.fetch_studies("truncated-run", tmp_path)

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest["study_count"] == 2
    assert manifest["truncated"] is True
