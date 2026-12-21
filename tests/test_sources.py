from __future__ import annotations

from datetime import date

import httpx
import pytest

from conftest import ckan_response
from dlh_ingest.sources.aneel_tarifas import AneelTarifas
from dlh_ingest.sources.base import months_back, parse_ref
from dlh_ingest.sources.ccee_consumo_horario import CceeConsumoHorario
from dlh_ingest.sources.ckan import CkanError
from dlh_ingest.sources.rfb_cnpj import RfbCnpj, entity_of, parse_propfind


def propfind(href: str, children: list[tuple[str, bool, int | None]]) -> str:
    def resp(h, is_dir, size):
        rt = "<d:resourcetype><d:collection/></d:resourcetype>" if is_dir else "<d:resourcetype/>"
        extra = f"<d:getcontentlength>{size}</d:getcontentlength>" if size else ""
        return (
            f"<d:response><d:href>{h}</d:href><d:propstat><d:prop>{rt}{extra}"
            f"<d:getetag>&quot;etag-{h.rsplit('/', 1)[-1]}&quot;</d:getetag>"
            "</d:prop></d:propstat></d:response>"
        )

    body = resp(href, True, None) + "".join(
        resp(href + name + ("/" if d else ""), d, s) for name, d, s in children
    )
    return f'<?xml version="1.0"?><d:multistatus xmlns:d="DAV:">{body}</d:multistatus>'


def test_helpers():
    assert parse_ref("2026-11") == date(2026, 11, 1)
    with pytest.raises(ValueError):
        parse_ref("202611")
    assert months_back(date(2026, 2, 10), 3) == [date(2026, 2, 1), date(2026, 1, 1), date(2025, 12, 1)]
    assert entity_of("Estabelecimentos7.zip") == "estabelecimentos"
    assert entity_of("Simples.zip") == "simples"


def test_parse_propfind():
    xml = propfind("/public.php/webdav/x/", [("A0.zip", False, 10)])
    entries = parse_propfind(xml)
    assert entries[1].name == "A0.zip" and entries[1].size == 10 and entries[1].etag == "etag-A0.zip"
    assert entries[0].is_dir


def rfb_handler(request: httpx.Request) -> httpx.Response:
    assert request.method == "PROPFIND"
    assert request.headers["authorization"].startswith("Basic ")
    path = request.url.path
    if path.endswith("/CNPJ/"):
        return httpx.Response(
            207,
            text=propfind(
                path, [("2026-11", True, None), ("2026-12", True, None), ("cnpj.tar.gz", False, 5)]
            ),
        )
    if path.endswith("/CNPJ/2026-12/") or path.endswith("/CNPJ/2026-11/"):
        return httpx.Response(
            207,
            text=propfind(
                path,
                [
                    ("Empresas0.zip", False, 100),
                    ("Socios1.zip", False, 50),
                    ("Cnaes.zip", False, 7),
                    ("LAYOUT.pdf", False, 3),
                ],
            ),
        )
    return httpx.Response(404)


def test_rfb_latest_month(make_ctx):
    items = RfbCnpj().plan(make_ctx(rfb_handler))
    assert {i.entidade for i in items} == {"cnpj_empresas", "cnpj_socios", "cnpj_cnaes"}
    assert all(i.dt == date(2026, 12, 1) and i.fonte == "rfb" for i in items)
    emp = next(i for i in items if i.filename == "Empresas0.zip")
    assert emp.url.endswith("/Dados/Cadastros/CNPJ/2026-12/Empresas0.zip")
    assert emp.version == "etag-Empresas0.zip:100"


def test_rfb_ref_and_entity_filter(make_ctx):
    items = RfbCnpj().plan(make_ctx(rfb_handler, ref="2026-11", entities=["socios"]))
    assert [i.filename for i in items] == ["Socios1.zip"]
    assert items[0].dt == date(2026, 11, 1)


CCEE_RESOURCES = [
    {
        "id": f"id{m}",
        "name": f"consumo_horario_perfil_agente_2026{m:02d}",
        "format": "GZIP",
        "url": f"https://pda-download.ccee.org.br/{m}/content",
        "last_modified": f"2026-{m:02d}-20T00:00:00",
    }
    for m in range(1, 11)
] + [{"id": "dict", "name": "Dicionário", "format": "PDF", "url": "https://x/d.pdf"}]


def test_ccee_last_months(make_ctx):
    ctx = make_ctx(lambda r: ckan_response(CCEE_RESOURCES))
    items = CceeConsumoHorario().plan(ctx)
    assert [i.dt for i in items] == [date(2026, 8, 1), date(2026, 9, 1), date(2026, 10, 1)]
    assert items[-1].filename == "consumo_horario_perfil_agente_202610.csv.gz"
    assert items[-1].entidade == "consumo_horario_perfil_agente"


def test_ccee_ref_missing(make_ctx):
    ctx = make_ctx(lambda r: ckan_response(CCEE_RESOURCES), ref="2026-12")
    with pytest.raises(RuntimeError, match="ainda não publicou"):
        CceeConsumoHorario().plan(ctx)


def test_ccee_blocked_page_is_clear_error(make_ctx):
    ctx = make_ctx(lambda r: httpx.Response(200, text="<h1>CCEE</h1> acesso bloqueado"))
    with pytest.raises(CkanError, match="não respondeu JSON"):
        CceeConsumoHorario().plan(ctx)


def test_aneel_picks_format(make_ctx, settings):
    base = "https://dadosabertos.aneel.gov.br/dataset/x/resource"
    resources = [
        {"id": "pdf", "name": "Dicionário de dados", "format": "PDF", "url": f"{base}/1/download/dd.pdf"},
        {
            "id": "csv",
            "name": "tarifas-homologadas-distribuidoras-energia-eletrica.csv",
            "format": "CSV",
            "url": f"{base}/2/download/tarifas-homologadas-distribuidoras-energia-eletrica.csv",
            "last_modified": "2026-12-18T10:11:12.123456",
            "size": 123,
        },
        {
            "id": "pq",
            "name": "tarifas-homologadas-distribuidoras-energia-eletrica.parquet",
            "format": "PARQUET",
            "url": f"{base}/3/download/t.parquet",
            "last_modified": "2026-12-18T10:00:00",
        },
    ]
    [item] = AneelTarifas().plan(make_ctx(lambda r: ckan_response(resources)))
    assert item.filename == "tarifas-homologadas-distribuidoras-energia-eletrica.csv"
    assert item.dt == date(2026, 12, 18)
    assert item.version == "csv:2026-12-18T10:11:12.123456:123"


def test_aneel_dt_uses_brasilia_date(make_ctx):
    # 01:30 UTC de 21/12 ainda é 20/12 em Brasília (22:30, UTC-3).
    base = "https://dadosabertos.aneel.gov.br/dataset/x/resource"
    resources = [
        {
            "id": "csv",
            "name": "tarifas-homologadas-distribuidoras-energia-eletrica.csv",
            "format": "CSV",
            "url": f"{base}/2/download/t.csv",
            "last_modified": "2026-12-21T01:30:00",
            "size": 1,
        },
    ]
    [item] = AneelTarifas().plan(make_ctx(lambda r: ckan_response(resources)))
    assert item.dt == date(2026, 12, 20)


def test_timeutil_is_utc_minus_3():
    from datetime import UTC, datetime

    from dlh_ingest.timeutil import now, to_local

    assert now().utcoffset().total_seconds() == -3 * 3600
    assert to_local(datetime(2026, 12, 21, 20, 0, tzinfo=UTC)).isoformat() == "2026-12-21T17:00:00-03:00"


def test_local_iso_converts_source_timestamps():
    from dlh_ingest.timeutil import local_iso

    assert local_iso("Sun, 13 Dec 2026 18:32:24 GMT") == "2026-12-13T15:32:24-03:00"
    assert local_iso("2026-12-18T10:11:12") == "2026-12-18T07:11:12-03:00"
    assert local_iso(None) is None and local_iso("xyz") == "xyz"
