# Imagem do job ded-ai-dlh-ingest (fonte → landing).
# Base oficial pelo ECR Public (sem limite de pulls do Docker Hub), Python 3.14.
# 3.14 e não 3.15: os drivers dos bancos das conexões do Hub (MySQL, SQL Server, Oracle) ainda
# não têm wheel para 3.15. Fixe a versão: um rebuild não deve trocar o Python sem querer.
ARG PYTHON_VERSION=3.14

# ---- build: instala as dependências travadas num venv ----
FROM public.ecr.aws/docker/library/python:${PYTHON_VERSION}-slim AS build

ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

RUN python -m venv /opt/venv
ENV PATH=/opt/venv/bin:$PATH

WORKDIR /src
# Dependências primeiro: mudar só o código não invalida esta camada.
COPY requirements.txt .
RUN pip install -r requirements.txt

# Conexões do DED AI Hub (dlh-ingest hub): pacote do Hub com os conectores e os drivers dos bancos.
# HUB_REF = branch, tag ou commit do ded-ai-dlh-hub. Repositório privado: o workflow passa um token
# só de leitura como secret de build (id=github_token); nada fica gravado na imagem.
ARG HUB_REF=main
RUN apt-get update && apt-get install -y --no-install-recommends git gcc freetds-dev \
    && rm -rf /var/lib/apt/lists/*
RUN --mount=type=secret,id=github_token \
    if [ -s /run/secrets/github_token ]; then \
      git config --global url."https://x-access-token:$(tr -d '[:space:]' < /run/secrets/github_token)@github.com/".insteadOf "https://github.com/"; \
    fi \
    && pip install "ded-ai-dlh-hub[bancos] @ git+https://github.com/DED-AI-Systems/ded-ai-dlh-hub.git@${HUB_REF}#subdirectory=backend" \
    && rm -f /root/.gitconfig

COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-deps .

# ---- runtime ----
FROM public.ecr.aws/docker/library/python:${PYTHON_VERSION}-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PATH=/opt/venv/bin:$PATH

# libsybdb5: runtime do driver de SQL Server das conexões do Hub.
RUN apt-get update && apt-get install -y --no-install-recommends libsybdb5 && rm -rf /var/lib/apt/lists/*
COPY --from=build /opt/venv /opt/venv

# Rastreabilidade: o GitHub Actions passa commit, branch, repositório, data e imagem.
# Viram labels OCI e variáveis DLH_* que os manifestos (_manifest.json) gravam.
ARG GIT_COMMIT=""
ARG GIT_REF=""
ARG GIT_REPOSITORY="DED-AI-Systems/ded-ai-dlh-ingest"
ARG BUILD_DATE=""
ARG IMAGE=""
LABEL org.opencontainers.image.title="ded-ai-dlh-ingest" \
      org.opencontainers.image.source="https://github.com/${GIT_REPOSITORY}" \
      org.opencontainers.image.revision="${GIT_COMMIT}" \
      org.opencontainers.image.ref.name="${GIT_REF}" \
      org.opencontainers.image.created="${BUILD_DATE}"
ENV DLH_GIT_COMMIT="${GIT_COMMIT}" \
    DLH_GIT_REF="${GIT_REF}" \
    DLH_GIT_REPOSITORY="${GIT_REPOSITORY}" \
    DLH_BUILD_DATE="${BUILD_DATE}" \
    DLH_IMAGE="${IMAGE}" \
    DLH_TIMEZONE="America/Sao_Paulo"

USER 1000
WORKDIR /tmp

# Padrão da task ECS: todas as fontes (ou só as de INGEST_SOURCES).
# O Airflow pode sobrescrever: ["dlh-ingest", "run", "--source", "rfb_cnpj"]
# ou, nas conexões do Hub:      ["dlh-ingest", "hub", "--execucao", "<uuid>"]
CMD ["dlh-ingest", "run", "--all"]
