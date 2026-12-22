"""Linha de comando.

    dlh-ingest list
    dlh-ingest run --all                       # padrão da imagem (CMD)
    dlh-ingest run --source rfb_cnpj --ref 2026-11 --entity empresas --entity socios
    dlh-ingest run --source aneel_tarifas --dry-run
    dlh-ingest hub --execucao <uuid>           # conexão do DED AI Hub (lê o banco do Hub)

Localmente, as variáveis vêm do .env da pasta atual (veja .env.example).

Código de saída: 0 se todas as fontes terminaram sem erro, 1 caso contrário. As demais
fontes continuam rodando quando uma falha.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys

from dlh_ingest import __version__
from dlh_ingest.config import Settings, load_dotenv
from dlh_ingest.http import build_client
from dlh_ingest.runner import run_source
from dlh_ingest.sources import SOURCES, RunContext
from dlh_ingest.storage import build_sink
from dlh_ingest.timeutil import from_timestamp

log = logging.getLogger("dlh_ingest")


class JsonFormatter(logging.Formatter):
    """Uma linha JSON por log: fácil de filtrar no CloudWatch Logs Insights."""

    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "ts": from_timestamp(record.created).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        if record.exc_info:
            payload["exc"] = self.formatException(record.exc_info)
        return json.dumps(payload, ensure_ascii=False)


def setup_logging(level: str, fmt: str) -> None:
    handler = logging.StreamHandler(sys.stdout)
    if fmt == "json":
        formatter: logging.Formatter = JsonFormatter()
    else:
        formatter = logging.Formatter("%(asctime)s %(levelname)-7s %(name)s: %(message)s")
        formatter.converter = lambda seconds: from_timestamp(seconds).timetuple()  # UTC-3
    handler.setFormatter(formatter)
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(level.upper())
    for noisy in ("botocore", "boto3", "s3transfer", "urllib3", "httpx", "httpcore"):
        logging.getLogger(noisy).setLevel(logging.WARNING)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="dlh-ingest", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--version", action="version", version=__version__)
    parser.add_argument("--log-level", default="INFO")
    parser.add_argument("--log-format", choices=["json", "text"], default="json")
    parser.add_argument(
        "--env-file",
        default=".env",
        help="arquivo .env para rodar localmente (padrão: .env, se existir; '' desliga)",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("list", help="lista as fontes disponíveis")

    run = sub.add_parser("run", help="extrai uma ou mais fontes para a landing")
    target = run.add_mutually_exclusive_group(required=True)
    target.add_argument(
        "--all", action="store_true", help="todas as fontes (ou só as de INGEST_SOURCES, se definida)"
    )
    target.add_argument(
        "--source",
        action="append",
        choices=sorted(SOURCES),
        dest="sources",
        help="fonte a executar; pode repetir",
    )
    run.add_argument(
        "--ref",
        help="referência YYYY-MM (rfb_cnpj, ccee_consumo_horario) ou AAAA-Tn (pgfn_divida_ativa)",
    )
    run.add_argument(
        "--entity",
        action="append",
        default=[],
        dest="entities",
        help="filtra entidades (ex.: rfb_cnpj: empresas, socios); pode repetir",
    )
    run.add_argument("--force", action="store_true", help="regrava mesmo se a origem não mudou")
    run.add_argument("--dry-run", action="store_true", help="só mostra o que seria baixado")

    hub = sub.add_parser("hub", help="ingere uma execução de conexão do DED AI Hub (lê o banco do Hub)")
    hub.add_argument("--execucao", required=True, help="id da execução no Hub (o Airflow passa)")
    tentativa = int(os.environ.get("AIRFLOW_TRY_NUMBER") or 1)
    hub.add_argument("--tentativa", type=int, default=tentativa, help=argparse.SUPPRESS)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.env_file:
        load_dotenv(args.env_file)
    setup_logging(args.log_level, args.log_format)

    if args.command == "list":
        for name, cls in sorted(SOURCES.items()):
            print(f"{name:24} {cls.description}")
        return 0

    settings = Settings.from_env()
    if args.command == "hub":
        if not os.environ.get("HUB_DATABASE_URL"):
            log.error("defina HUB_DATABASE_URL (banco do Hub, role hub_pipeline)")
            return 2
        from dlh_ingest.hub import run_hub

        return run_hub(args.execucao, build_sink(settings), tentativa=args.tentativa)

    names = args.sources or settings.enabled_sources or sorted(SOURCES)
    unknown = [n for n in names if n not in SOURCES]
    if unknown:
        log.error("fontes desconhecidas: %s (disponíveis: %s)", unknown, sorted(SOURCES))
        return 2

    sink = build_sink(settings)
    results = []
    with build_client(settings) as client:
        ctx = RunContext(settings=settings, client=client, ref=args.ref, entities=args.entities)
        for name in names:
            log.info("iniciando %s", name)
            result = run_source(SOURCES[name](), ctx, sink, force=args.force, dry_run=args.dry_run)
            log.info("resumo %s", json.dumps(result.as_dict(), ensure_ascii=False))
            results.append(result)

    failed = [r.source for r in results if not r.ok]
    if failed:
        log.error("fontes com erro: %s", failed)
        return 1
    return 0
