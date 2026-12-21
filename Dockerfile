# Imagem do job ded-ai-dlh-ingest (fonte → landing).
# Base oficial pelo ECR Public (sem limite de pulls do Docker Hub), Python 3.15.
# Fixe a versão: um rebuild não deve trocar o Python sem querer.
ARG PYTHON_VERSION=3.15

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

COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-deps .

# ---- runtime ----
FROM public.ecr.aws/docker/library/python:${PYTHON_VERSION}-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PATH=/opt/venv/bin:$PATH

COPY --from=build /opt/venv /opt/venv

USER 1000
WORKDIR /tmp

# Padrão da task ECS: todas as fontes (ou só as de INGEST_SOURCES).
# O Airflow pode sobrescrever: ["dlh-ingest", "run", "--source", "rfb_cnpj"]
CMD ["dlh-ingest", "run", "--all"]
