from __future__ import annotations

import json
from collections.abc import Callable

import httpx
import pytest

from dlh_ingest.config import Settings
from dlh_ingest.sources.base import RunContext


@pytest.fixture
def settings(tmp_path) -> Settings:
    return Settings(local_output_dir=str(tmp_path / "landing"), http_retries=2)


@pytest.fixture
def make_ctx(settings) -> Callable[..., RunContext]:
    def _make(handler, **kwargs) -> RunContext:
        client = httpx.Client(transport=httpx.MockTransport(handler))
        return RunContext(settings=kwargs.pop("settings", settings), client=client, **kwargs)

    return _make


def ckan_response(resources: list[dict]) -> httpx.Response:
    return httpx.Response(200, text=json.dumps({"success": True, "result": {"resources": resources}}))
