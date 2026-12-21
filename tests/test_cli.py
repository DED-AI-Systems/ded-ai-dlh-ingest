from __future__ import annotations

import pytest

from dlh_ingest.cli import main


def test_list(capsys):
    assert main(["list"]) == 0
    out = capsys.readouterr().out
    for name in ("rfb_cnpj", "ccee_consumo_horario", "aneel_tarifas"):
        assert name in out


def test_run_requires_destination(monkeypatch):
    monkeypatch.delenv("LANDING_BUCKET", raising=False)
    monkeypatch.delenv("LOCAL_OUTPUT_DIR", raising=False)
    with pytest.raises(SystemExit, match="LANDING_BUCKET"):
        main(["--env-file", "", "run", "--source", "aneel_tarifas", "--dry-run"])


def test_star_means_all(monkeypatch):
    from dlh_ingest.config import Settings

    monkeypatch.setenv("RFB_CNPJ_ENTITIES", "*")
    monkeypatch.setenv("INGEST_SOURCES", " rfb_cnpj , aneel_tarifas ")
    s = Settings.from_env()
    assert s.rfb_cnpj_entities == []
    assert s.enabled_sources == ["rfb_cnpj", "aneel_tarifas"]


def test_load_dotenv(tmp_path, monkeypatch):
    from dlh_ingest.config import load_dotenv

    env = tmp_path / ".env"
    env.write_text(
        '# comentário\nA_DLH=1\nexport B_DLH="dois"\nC_DLH=ja-definido\n\nsem-igual\n', encoding="utf-8"
    )
    monkeypatch.delenv("A_DLH", raising=False)
    monkeypatch.delenv("B_DLH", raising=False)
    monkeypatch.setenv("C_DLH", "ambiente")
    assert sorted(load_dotenv(env)) == ["A_DLH", "B_DLH"]
    import os

    assert os.environ["A_DLH"] == "1" and os.environ["B_DLH"] == "dois" and os.environ["C_DLH"] == "ambiente"
    assert load_dotenv(tmp_path / "nao-existe") == []
