"""Metadados de execução e de código gravados nos manifestos (linhagem e auditoria).

- code: versão do pacote, commit/branch do git, repositório, imagem e data do build.
  Na imagem, vêm das variáveis DLH_GIT_* / DLH_BUILD_DATE / DLH_IMAGE (build args do
  GitHub Actions). Rodando local, o commit e a branch saem do próprio git.
- run: identificação da execução no AWS Batch (variáveis AWS_BATCH_* que o Batch injeta)
  e no Airflow (AIRFLOW_* que o batch_job() da DAG passa no submit), host e início.
"""

from __future__ import annotations

import os
import platform
import socket
import subprocess
import uuid
from functools import lru_cache
from importlib import metadata
from pathlib import Path

from dlh_ingest import __version__
from dlh_ingest.timeutil import now

PACKAGE = "dlh-ingest"
REPOSITORY = "DED-AI-Systems/ded-ai-dlh-ingest"
LIBRARIES = ["httpx", "boto3"]


def _env(name: str) -> str | None:
    value = os.environ.get(name, "").strip()
    return value or None


def _git(*args: str) -> str | None:
    try:
        out = subprocess.run(
            ["git", *args], cwd=Path(__file__).parent, capture_output=True, text=True, timeout=5, check=True
        )
    except OSError, subprocess.SubprocessError:
        return None
    return out.stdout.strip() or None


def _lib_version(name: str) -> str | None:
    try:
        return metadata.version(name)
    except metadata.PackageNotFoundError:
        return None


@lru_cache(maxsize=1)
def code_info() -> dict:
    commit = _env("DLH_GIT_COMMIT") or _git("rev-parse", "HEAD")
    dirty = None
    if not _env("DLH_GIT_COMMIT") and commit:
        dirty = bool(_git("status", "--porcelain"))
    return {
        "package": PACKAGE,
        "version": __version__,
        "git_repository": _env("DLH_GIT_REPOSITORY") or REPOSITORY,
        "git_commit": commit,
        "git_ref": _env("DLH_GIT_REF") or _git("rev-parse", "--abbrev-ref", "HEAD"),
        "git_dirty": dirty,
        "image": _env("DLH_IMAGE"),
        "build_date": _env("DLH_BUILD_DATE"),
        "python": platform.python_version(),
        "libraries": {lib: _lib_version(lib) for lib in LIBRARIES},
    }


@lru_cache(maxsize=1)
def run_info() -> dict:
    batch_job_id = _env("AWS_BATCH_JOB_ID")
    airflow_run_id = _env("AIRFLOW_RUN_ID")
    return {
        "batch_id": batch_job_id or uuid.uuid4().hex,
        "trigger": "airflow" if airflow_run_id else ("aws_batch" if batch_job_id else "local"),
        "started_at": now().isoformat(),
        "host": socket.gethostname(),
        "aws_batch": {
            "job_id": batch_job_id,
            "attempt": _env("AWS_BATCH_JOB_ATTEMPT"),
            "job_queue": _env("AWS_BATCH_JQ_NAME"),
            "compute_environment": _env("AWS_BATCH_CE_NAME"),
        }
        if batch_job_id
        else None,
        "airflow": {
            "dag_id": _env("AIRFLOW_DAG_ID"),
            "run_id": airflow_run_id,
            "task_id": _env("AIRFLOW_TASK_ID"),
            "try_number": _env("AIRFLOW_TRY_NUMBER"),
        }
        if airflow_run_id
        else None,
    }


def run_ref() -> dict:
    """Resumo da execução para gravar junto de cada arquivo."""
    run, code = run_info(), code_info()
    return {
        "batch_id": run["batch_id"],
        "airflow_run_id": (run["airflow"] or {}).get("run_id"),
        "git_commit": code["git_commit"],
        "version": code["version"],
    }
