"""Ingestão das conexões do DED AI Hub (hub.dedai.com.br): o job lê a conexão no banco do Hub.

    dlh-ingest hub --execucao <uuid>

O Airflow (DAG hub_<conexão>, gerada do banco do Hub) chama este comando no AWS Batch. O job:

1. lê no banco do Hub (role hub_pipeline) a execução, a conexão, a fonte e as credenciais da
   fonte (Vault, pela função ler_segredo);
2. lê cada stream selecionado com o conector do Hub (bancos, arquivos, APIs, SaaS, dados
   públicos), a partir do estado incremental gravado;
3. aplica a política de dados pessoais (LGPD) da conexão antes de gravar: dado pessoal cru
   nunca chega à landing;
4. grava Parquet na landing, numa pasta da organização (layout em hub.pipeline) com o
   manifesto da execução (contrato do schema, LGPD, estado antes/depois, arquivos e SHA-256);
5. grava o novo estado incremental e conta linhas, bytes e o log na etapa "ingest" do Hub.

O refine (dlh-refine hub) leva da landing para o bronze e entrega no destino da conexão.
"""

from __future__ import annotations

import hashlib
import io
import json
import logging
import os

import pyarrow as pa
import pyarrow.parquet as pq

from dlh_ingest.runinfo import run_ref
from dlh_ingest.storage import Sink
from dlh_ingest.timeutil import now

log = logging.getLogger("dlh_ingest.hub")

ROWS_PER_FILE = 1_000_000


def _parquet(table: pa.Table) -> bytes:
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="zstd")
    return buf.getvalue()


class _StreamFiles:
    """Junta os blocos lidos e grava um Parquet a cada ROWS_PER_FILE linhas."""

    def __init__(self, sink: Sink, folder: str, source_url: str, extra: dict):
        self.sink, self.folder, self.source_url, self.extra = sink, folder, source_url, extra
        self.pending: list[pa.Table] = []
        self.pending_rows = 0
        self.files: list[dict] = []
        self.schema: pa.Schema | None = None

    def add(self, table: pa.Table) -> None:
        if self.schema is None:
            self.schema = table.schema
        self.pending.append(table)
        self.pending_rows += table.num_rows
        if self.pending_rows >= ROWS_PER_FILE:
            self.flush()

    def flush(self) -> None:
        if not self.pending:
            return
        table = pa.concat_tables(self.pending, promote_options="permissive")
        self.schema = pa.unify_schemas([self.schema, table.schema], promote_options="permissive")
        self.pending, self.pending_rows = [], 0
        data = _parquet(table)
        name = f"part-{len(self.files):05d}.parquet"
        sha = hashlib.sha256(data).hexdigest()
        self.sink.put_stream(
            f"{self.folder}/{name}", [data], version=sha, source_url=self.source_url, extra=self.extra
        )
        self.files.append({"name": name, "rows": table.num_rows, "bytes": len(data), "sha256": sha})

    @property
    def rows(self) -> int:
        return sum(f["rows"] for f in self.files)

    @property
    def bytes(self) -> int:
        return sum(f["bytes"] for f in self.files)


def run_hub(execucao_id: str, sink: Sink, *, tentativa: int = 1) -> int:
    """Executa a etapa ingest de uma execução do Hub. Código de saída: 0 ok/pulado, 1 erro."""
    from hub.connectors.base import ConnectorError, StreamSpec, arrow_type_name
    from hub.db import session_scope
    from hub.engine.frescor import Frescor
    from hub.engine.runner import build_source, check_organization, org_salt
    from hub.governance import pii
    from hub.models import EstadoStream
    from hub.pipeline import carregar, conexao_prefix, etapa, run_folder, selected_streams, stream_slug

    with session_scope() as s:
        e = carregar(s, execucao_id)
        if e.status not in ("pendente", "executando"):
            log.warning("execução %s está %s: nada a fazer", e.id, e.status)
            return 0
        conn = e.conexao
        source = None
        try:
            with etapa(s, e.id, "ingest", tentativa) as et:
                check_organization(conn)
                streams = selected_streams(conn)
                if not streams:
                    raise ConnectorError("A conexão não tem streams selecionados.")
                source = build_source(s, conn.fonte)
                salt = org_salt(conn)
                dt = now().date().isoformat()
                base = conexao_prefix(conn)
                ref = run_ref()
                extra = {
                    "hub-execucao": str(e.id),
                    "hub-conexao": str(conn.id),
                    "hub-organizacao": str(conn.organizacao_id),
                    "git-commit": ref["git_commit"] or "",
                    "job-version": ref["version"],
                }
                log.info(
                    "conexão %s (%s): %s, %d streams → %s",
                    conn.nome,
                    conn.organizacao.nome,
                    conn.fonte.conector,
                    len(streams),
                    sink.describe(base),
                )

                for st in streams:
                    spec = StreamSpec(
                        name=st["name"],
                        sync_mode=st.get("sync_mode", "full_refresh"),
                        cursor=st.get("cursor"),
                        primary_key=list(st.get("primary_key") or []),
                    )
                    row = s.get(EstadoStream, (conn.id, spec.name))
                    before = dict(row.estado) if row and spec.sync_mode == "incremental" else {}
                    folder = f"{base}{stream_slug(spec.name)}/dt={dt}/{run_folder(e.id)}"
                    files = _StreamFiles(sink, folder, f"hub://{conn.fonte.conector}/{spec.name}", extra)
                    detected: dict[str, str] = {}
                    applied: dict[str, str] = {}
                    new_state = None
                    frescor = Frescor(spec.cursor)
                    desde = f" a partir de {before}" if before else ""
                    log.info("[%s] lendo (%s)%s", spec.name, spec.sync_mode, desde)
                    for batch in source.read(spec, before):
                        if batch.state is not None:
                            new_state = batch.state
                        table = batch.table
                        if table.num_columns == 0 or table.num_rows == 0:
                            continue
                        frescor.observar(table)  # antes da LGPD: a coluna de data pode sair na política
                        if not detected:
                            detected = pii.detect(table)
                            if detected:
                                log.info(
                                    "[%s] dados pessoais: %s",
                                    spec.name,
                                    ", ".join(f"{k} ({v})" for k, v in detected.items()),
                                )
                        table, now_applied = pii.apply(
                            table, detected, conn.politica_pii, conn.excecoes_pii or {}, salt, spec.name
                        )
                        applied.update(now_applied)
                        files.add(table)
                    files.flush()
                    fresco = frescor.resultado()

                    manifest = {
                        "manifest_version": "1.0",
                        "hub": {
                            "execucao": str(e.id),
                            "conexao": str(conn.id),
                            "conexao_nome": conn.nome,
                            "organizacao": str(conn.organizacao_id),
                            "organizacao_slug": conn.organizacao.slug,
                            "conexao_slug": conn.slug,
                        },
                        "stream": {
                            "name": spec.name,
                            "slug": stream_slug(spec.name),
                            "sync_mode": spec.sync_mode,
                            "cursor": spec.cursor,
                            "primary_key": spec.primary_key,
                            "source_connector": conn.fonte.conector,
                        },
                        "dt": dt,
                        "written_at": now().isoformat(),
                        "state": {"before": before, "after": new_state},
                        "freshness": fresco,
                        "contract": {
                            "schema": [
                                {
                                    "name": f.name,
                                    "type": arrow_type_name(f.type),
                                    "pii": f.name in detected and applied.get(f.name) != "drop",
                                    "pii_kind": detected.get(f.name),
                                    "pii_policy": applied.get(f.name),
                                }
                                for f in (files.schema or pa.schema([]))
                            ]
                        },
                        "totals": {"rows": files.rows, "bytes": files.bytes, "files": len(files.files)},
                        "files": files.files,
                        "run": {**ref, "airflow_run": os.environ.get("AIRFLOW_RUN_ID", "")},
                    }
                    body = json.dumps(manifest, ensure_ascii=False, indent=2)
                    sink.write_text(f"{folder}/_manifest.json", body)

                    # Estado só depois que a landing confirmou: se algo falhar antes, a próxima
                    # execução relê a partir do estado anterior.
                    if new_state is not None and spec.sync_mode == "incremental":
                        if row is None:
                            s.add(EstadoStream(conexao_id=conn.id, stream=spec.name, estado=new_state))
                        else:
                            row.estado = new_state
                        s.commit()
                    et.linhas += files.rows
                    et.bytes += files.bytes
                    et.detalhe[spec.name] = {
                        "linhas": files.rows,
                        "bytes": files.bytes,
                        "arquivos": len(files.files),
                        "local": sink.describe(folder),
                        "pii": {k: {"tipo": detected[k], "politica": v} for k, v in applied.items()},
                        "estado": new_state,
                        "frescor": fresco,
                    }
                    log.info("[%s] %d linhas em %d arquivo(s)", spec.name, files.rows, len(files.files))
        except Exception:
            return 1
        finally:
            if source is not None:
                source.close()
    return 0
