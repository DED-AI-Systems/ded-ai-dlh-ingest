"""dlh-ingest hub: conexão do DED AI Hub lida do banco do Hub (role hub_pipeline) até a landing.

Precisa de um Postgres de teste e do pacote do Hub (ded-ai-dlh-hub/backend) instalado:

    HUB_TEST_DATABASE_URL=postgresql+psycopg://postgres@127.0.0.1:5432/hub_teste \\
    HUB_REPO=../ded-ai-dlh-hub pytest tests/test_hub.py
"""

from __future__ import annotations

import json
import os
import sqlite3
from pathlib import Path

import pytest

PG = os.environ.get("HUB_TEST_DATABASE_URL", "")
HUB_REPO = Path(os.environ.get("HUB_REPO", Path(__file__).resolve().parents[2] / "ded-ai-dlh-hub"))

pytestmark = [
    pytest.mark.skipif(not PG, reason="defina HUB_TEST_DATABASE_URL"),
    pytest.mark.skipif(not (HUB_REPO / "supabase" / "ORDEM.txt").exists(), reason="defina HUB_REPO"),
]

ORG = "10000000-0000-0000-0000-00000000000a"


def _pipeline_url(url: str) -> str:
    """Mesma conexão, mas com a role hub_pipeline (as permissões de produção)."""
    sep = "&" if "?" in url else "?"
    return f"{url}{sep}options=-c%20role%3Dhub_pipeline"


@pytest.fixture
def hub_db(monkeypatch):
    pytest.importorskip("hub")
    from sqlalchemy import create_engine, text

    admin = create_engine(PG)
    sql = HUB_REPO / "supabase"
    with admin.begin() as conn:
        conn.execute(text('drop schema if exists "HubDedAI" cascade'))
        raw = conn.connection.driver_connection
        raw.execute((sql / "testes" / "shim_supabase.sql").read_text())
        conn.execute(text("delete from vault.secrets"))
        conn.execute(text("delete from auth.users"))
        for f in [x.strip() for x in (sql / "ORDEM.txt").read_text().splitlines()]:
            if f and not f.startswith("#"):
                raw.execute((sql / f).read_text())
    monkeypatch.setenv("HUB_DATABASE_URL", _pipeline_url(PG))
    from hub.config import settings
    from hub.db import _factory, engine

    for cached in (settings, engine, _factory):
        cached.cache_clear()
    yield admin
    for cached in (settings, engine, _factory):
        cached.cache_clear()


def _conexao(admin, tmp_path: Path, destino: str = "dedai_lakehouse") -> tuple[str, str]:
    from sqlalchemy import text

    db = tmp_path / "erp.sqlite"
    with sqlite3.connect(db) as c:
        c.execute("create table clientes (id integer primary key, nome text, email text, cpf text)")
        c.executemany(
            "insert into clientes values (?, ?, ?, ?)",
            [
                (1, "Ana", "ana@exemplo.com.br", "123.456.789-09"),
                (2, "Bruno", "bruno@exemplo.com.br", "987.654.321-00"),
            ],
        )
    with admin.begin() as conn:
        conn.execute(
            text(
                """insert into "HubDedAI".organizacoes (id, nome, status) values (:o, 'Padaria São João', 'ativa')"""
            ),
            {"o": ORG},
        )
        f = conn.execute(
            text("""insert into "HubDedAI".fontes (organizacao_id, nome, conector, config)
                    values (:o, 'ERP', 'sqlite', cast(:c as jsonb)) returning id"""),
            {"o": ORG, "c": json.dumps({"path": str(db)})},
        ).scalar()
        d = conn.execute(
            text(
                """insert into "HubDedAI".destinos (organizacao_id, nome, conector) values (:o, 'Lake', :k) returning id"""
            ),
            {"o": ORG, "k": destino},
        ).scalar()
        streams = [{"name": "clientes", "selected": True, "sync_mode": "full_refresh", "primary_key": ["id"]}]
        c = conn.execute(
            text("""insert into "HubDedAI".conexoes (organizacao_id, nome, fonte_id, destino_id, streams, politica_pii)
                    values (:o, 'Clientes ERP', :f, :d, cast(:s as jsonb), 'hash') returning id"""),
            {"o": ORG, "f": f, "d": d, "s": json.dumps(streams)},
        ).scalar()
        dag = conn.execute(
            text("""select dag_id from "HubDedAI".processos where conexao_id = :c"""), {"c": c}
        ).scalar()
        e = conn.execute(
            text(
                """insert into "HubDedAI".execucoes (conexao_id, gatilho) values (:c, 'agenda') returning id"""
            ),
            {"c": c},
        ).scalar()
        conn.execute(
            text("""select "HubDedAI".pipeline_abrir(:d, 'scheduled__t', :e, 'agenda')"""), {"d": dag, "e": e}
        )
    return str(c), str(e)


def test_ingest_hub_landing_com_lgpd(hub_db, tmp_path):
    import pyarrow.parquet as pq
    from sqlalchemy import text

    from dlh_ingest.hub import run_hub
    from dlh_ingest.storage import LocalSink

    _, e = _conexao(hub_db, tmp_path)
    assert run_hub(e, LocalSink(tmp_path / "landing")) == 0

    parts = list((tmp_path / "landing" / "hub").rglob("part-*.parquet"))
    assert len(parts) == 1
    folder = parts[0].parent
    assert folder.name.startswith("run=") and folder.parent.name.startswith("dt=")
    assert folder.parents[2].name.startswith("clientes_erp_") and folder.parents[3].name.startswith(
        "padaria_sao_joao_"
    )
    table = pq.read_table(parts[0])
    assert table.num_rows == 2
    assert "ana@exemplo.com.br" not in table["email"].to_pylist()  # LGPD antes da landing
    manifest = json.loads((folder / "_manifest.json").read_text())
    assert manifest["totals"]["rows"] == 2 and manifest["hub"]["execucao"] == e
    assert {c["name"] for c in manifest["contract"]["schema"] if c["pii"]} >= {"email", "cpf"}

    with hub_db.connect() as conn:
        st, linhas, detalhe, log = conn.execute(
            text("""select status, linhas, detalhe, log from "HubDedAI".execucao_etapas
                    where execucao_id = :e and etapa = 'ingest'"""),
            {"e": e},
        ).one()
    assert st == "ok" and linhas == 2 and detalhe["clientes"]["arquivos"] == 1
    assert "2 linhas" in log


def test_ingest_hub_falha_conta_na_etapa(hub_db, tmp_path):
    from sqlalchemy import text

    from dlh_ingest.hub import run_hub
    from dlh_ingest.storage import LocalSink

    c, e = _conexao(hub_db, tmp_path)
    with hub_db.begin() as conn:
        conn.execute(text("""update "HubDedAI".fontes set config = '{"path": "/nao/existe.sqlite"}'"""))
    assert run_hub(e, LocalSink(tmp_path / "landing")) == 1
    with hub_db.connect() as conn:
        st, erro = conn.execute(
            text(
                """select status, erro from "HubDedAI".execucao_etapas where execucao_id = :e and etapa = 'ingest'"""
            ),
            {"e": e},
        ).one()
    assert st == "falhou" and erro
