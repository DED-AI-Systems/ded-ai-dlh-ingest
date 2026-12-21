"""Cliente mínimo da Action API do CKAN (portais de dados abertos da ANEEL e da CCEE)."""

from __future__ import annotations

from typing import Any

import httpx

from dlh_ingest.http import with_retry


class CkanError(RuntimeError):
    pass


class CkanClient:
    def __init__(self, base_url: str, client: httpx.Client, *, retries: int = 4):
        self.base_url = base_url.rstrip("/")
        self.client = client
        self.retries = retries

    def action(self, name: str, **params: Any) -> Any:
        url = f"{self.base_url}/api/3/action/{name}"

        def call() -> Any:
            resp = self.client.get(url, params=params, headers={"Accept": "application/json"})
            if resp.status_code == 403:
                raise CkanError(
                    f"{url} respondeu 403: o portal bloqueou o IP de origem. Peça a liberação "
                    "ao portal (a CCEE informa um Error Code na página de bloqueio)."
                )
            resp.raise_for_status()
            try:
                body = resp.json()
            except ValueError as exc:
                raise CkanError(
                    f"{url} não respondeu JSON (HTTP {resp.status_code}); "
                    "o portal pode estar bloqueando o IP de origem"
                ) from exc
            if not body.get("success"):
                raise CkanError(f"{name} falhou: {body.get('error')}")
            return body["result"]

        return with_retry(call, attempts=self.retries, what=f"CKAN {name}")

    def package_show(self, package_id: str) -> dict[str, Any]:
        return self.action("package_show", id=package_id)
