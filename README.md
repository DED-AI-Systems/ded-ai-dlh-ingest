# ded-ai-dlh-ingest

Job **ingest** do DED AI Data Lakehouse: extrai dados de fontes externas e integrações
e grava os arquivos **originais** na landing (S3). Conversão para Parquet fica com o
`ded-ai-dlh-refine`.

A infraestrutura (ECR, AWS Batch `ce_ingest` / `jq_ingest` / `jd_ingest`, roles, logs e os
parâmetros SSM do job) fica no
[`ded-ai-infra`](https://github.com/DED-AI-Systems/ded-ai-infra), stack `terraform/ingest`.
Este repositório só publica **o que roda** nela.

```mermaid
flowchart LR
    RFB[RFB · CNPJ<br/>WebDAV Nextcloud] --> J
    CCEE[CCEE · consumo horário<br/>CKAN] --> J
    ANEEL[ANEEL · tarifas homologadas<br/>CKAN] --> J
    J[AWS Batch jq_ingest / jd_ingest<br/>Fargate Spot] -->|streaming, multipart| L[(S3 ded-ai-dlh-landing)]
    AF[Airflow dlh_daily] -->|BatchOperator| J
```

## Fontes

| Fonte (`--source`) | Origem | Frequência | Landing |
|---|---|---|---|
| `rfb_cnpj` | Receita Federal, dados abertos do CNPJ (`arquivos.receitafederal.gov.br`, pasta `Dados/Cadastros/CNPJ/<YYYY-MM>`) | mensal, ~8 GB | `rfb/cnpj_<entidade>/dt=<YYYY-MM-01>/<Arquivo>.zip` |
| `ccee_consumo_horario` | Dados Abertos CCEE, dataset `consumo_horario_perfil_agente` | mensal (reconfere os 3 últimos) | `ccee/consumo_horario_perfil_agente/dt=<YYYY-MM-01>/<recurso>.csv.gz` |
| `aneel_tarifas` | Dados Abertos ANEEL, dataset `tarifas-distribuidoras-energia-eletrica` | snapshot (dt = data da atualização na ANEEL) | `aneel/tarifas_homologadas_distribuidoras/dt=<data>/<arquivo>.csv` |

Entidades do CNPJ: `empresas`, `estabelecimentos`, `socios`, `simples`, `cnaes`,
`motivos`, `municipios`, `naturezas`, `paises`, `qualificacoes`.

### Idempotência

Cada objeto guarda a versão da origem no metadado `source-version` (ETag/tamanho no
WebDAV, `id`/`last_modified` no CKAN). Se a versão não mudou, o arquivo é pulado, então
o Airflow pode rodar o job todo dia: o CNPJ só baixa quando sai um mês novo.
`--force` regrava mesmo assim.

### Manifesto da partição

Cada partição da landing tem um `_manifest.json`
(`<fonte>/<entidade>/dt=YYYY-MM-DD/_manifest.json`) com a origem, a versão, o tamanho e
qual execução gravou cada arquivo:

```json
{
  "fonte": "rfb", "entidade": "cnpj_cnaes", "dt": "2026-12-01",
  "source": "rfb_cnpj",
  "updated_at": "2026-12-21T17:01:43-03:00",
  "batch_id": "<ID do job no AWS Batch>",
  "files": {
    "Cnaes.zip": {
      "version": "f949685510cb5b9951416f252e35c051:22078",
      "size": 22078,
      "source_url": "https://arquivos.receitafederal.gov.br/.../2026-12/Cnaes.zip",
      "ingested_at": "2026-12-21T17:01:43-03:00",
      "batch_id": "<ID do job no AWS Batch>"
    }
  }
}
```

Ele só é regravado quando algum arquivo da partição muda (ou ainda não existe).
Todos os horários (manifesto e logs) ficam em horário de Brasília (UTC-3, `America/Sao_Paulo`),
mesmo com o container rodando em UTC; `DLH_TIMEZONE` muda o fuso. Arquivos
que já estavam na landing antes do manifesto entram com `ingested_at` e `batch_id` nulos.
O refine ignora arquivos que começam com `_` e grava o próprio `_manifest.json` no bronze,
com o `batch_id` dele: os dois juntos dão a rastreabilidade da fonte até o bronze.

Os downloads vão direto para o S3 em streaming (upload multipart), sem passar pelo disco
do job: o `Estabelecimentos0.zip` tem mais de 2 GB e cabe num job de 1 GB de memória.

### CCEE: acesso bloqueado

O portal da CCEE tem firewall próprio e pode responder **403 "acesso bloqueado"** para
alguns IPs (aconteceu nos testes fora da AWS). O job identifica-se com um User-Agent
próprio e **não** tenta contornar o bloqueio: se ocorrer na AWS, abra um chamado na CCEE
com o *Error Code* da página e o IP de saída do job. As outras fontes continuam rodando
e o job termina com código 1, para o Airflow sinalizar.

## Estrutura

```
src/dlh_ingest/
├── cli.py                  # dlh-ingest list | run
├── config.py               # variáveis de ambiente
├── http.py                 # cliente httpx + retry com backoff
├── runner.py               # planeja → pula o que não mudou → baixa → grava
├── manifest.py             # _manifest.json por partição da landing
├── storage.py              # S3Sink (produção) e LocalSink (desenvolvimento)
└── sources/
    ├── base.py             # contrato Source / DownloadItem
    ├── ckan.py             # cliente da Action API do CKAN
    ├── rfb_cnpj.py
    ├── ccee_consumo_horario.py
    └── aneel_tarifas.py
.github/workflows/
├── ci.yml                  # ruff + pytest + build da imagem (sem AWS)
└── image.yml               # build e push no ECR ded-ai-dlh-ingest (latest e <sha>)
```

## Uso

```text
dlh-ingest list
dlh-ingest run --all                                   # CMD da imagem
dlh-ingest run --source rfb_cnpj --ref 2026-11 --entity empresas --entity socios
dlh-ingest run --source aneel_tarifas --dry-run
```

No Airflow (`ded-ai-dlh-airflow`):

```python
batch_job("ingest", "ingest")  # jq_ingest / jd_ingest, todas as fontes
batch_job("ingest_cnpj", "ingest", ["dlh-ingest", "run", "--source", "rfb_cnpj"])  # uma fonte
```

### Variáveis de ambiente

Em produção **todas** vêm do SSM Parameter Store. A stack `terraform/ingest` do
`ded-ai-infra` cria os parâmetros e os injeta no job (campo `secrets` do job definition
`jd_ingest`). O Batch lê o SSM a cada execução: mudar um valor vale no próximo job, sem
deploy.

| Variável | Parâmetro SSM | Padrão | Uso |
|---|---|---|---|
| `LANDING_BUCKET` | `/ded-ai-dlh/s3/landing/bucket` | — | bucket da landing |
| `CONFIG_BUCKET` | `/ded-ai-dlh/s3/config/bucket` | — | bucket de configuração |
| `INGEST_SOURCES` | `/ded-ai-dlh/ingest/sources` | todas | fontes do `run --all`, separadas por vírgula |
| `RFB_CNPJ_ENTITIES` | `/ded-ai-dlh/ingest/rfb-cnpj-entities` | `*` (todas) | entidades do CNPJ, separadas por vírgula |
| `RFB_CNPJ_SHARE_TOKEN` | `/ded-ai-dlh/ingest/rfb-cnpj-share-token` | `gn672Ad4CF8N6TK` | token do compartilhamento público da RFB |
| `CCEE_MONTHS_BACK` | `/ded-ai-dlh/ingest/ccee-months-back` | `3` | quantos meses recentes da CCEE reconferir |
| `ANEEL_TARIFAS_FORMAT` | `/ded-ai-dlh/ingest/aneel-tarifas-format` | `CSV` | `CSV` ou `PARQUET` |

O SSM não aceita valor vazio, por isso `*` significa "sem filtro". Para mudar um valor,
altere `ingest_config` no `variables.tf` da stack e aplique (ou, para um teste rápido,
`aws ssm put-parameter --overwrite`, que o próximo apply do Terraform desfaz).

Só no desenvolvimento, sem SSM (vão no `.env`, veja `.env.example`):

| Variável | Padrão | Uso |
|---|---|---|
| `LOCAL_OUTPUT_DIR` | — | grava em disco em vez do S3 |
| `HTTP_TIMEOUT_S` / `HTTP_RETRIES` | `120` / `4` | timeout e tentativas por arquivo |
| `S3_CHUNK_MB` / `S3_CONCURRENCY` | `64` / `4` | parte do multipart e paralelismo (memória ≈ produto) |

## Adicionando uma fonte

1. Crie `src/dlh_ingest/sources/<nome>.py` com uma subclasse de `Source` cujo `plan()`
   devolve a lista de `DownloadItem` (fonte, entidade, dt, arquivo, URL e versão).
   Portais CKAN podem reaproveitar o `CkanClient`.
2. Registre a classe em `sources/__init__.py`.
3. Escreva os testes com `httpx.MockTransport` (veja `tests/test_sources.py`).

## Rodando no AWS Batch

```powershell
aws batch submit-job --job-name ingest-manual --job-queue jq_ingest --job-definition jd_ingest
aws batch submit-job --job-name cnpj-manual --job-queue jq_ingest --job-definition jd_ingest `
  --container-overrides 'command=["dlh-ingest","run","--source","rfb_cnpj"]'
```

Logs em `/ecs/ded-ai-dlh-ingest`.

## Desenvolvimento

```powershell
py -3.15 -m venv .venv
.venv\Scripts\Activate.ps1
pip install -e ".[dev]"
ruff check . ; ruff format --check . ; pytest -q

copy .env.example .env      # grava em .\landing; ajuste à vontade
dlh-ingest --log-format text run --all
```

Dependências da imagem ficam travadas em `requirements.txt`:

```powershell
uv pip compile pyproject.toml --python-version 3.15 -o requirements.txt
```

## Publicação da imagem

O `image.yml` roda a cada push na branch principal que mexa no código, nas dependências
ou no Dockerfile (ou manualmente em **Actions → Run workflow**) e publica
`ded-ai-dlh-ingest:latest` e `:<sha>`. O job definition `jd_ingest` usa `latest`, e cada job
baixa a imagem de novo.

### Configuração (uma vez)

Tudo no `ded-ai-infra`:

1. **Role do GitHub Actions:** aplique o bootstrap (como administrador). Ele cria a role
   `ded-ai-dlh-github-ingest` (`bootstrap/github-jobs.tf`), que só aceita tokens deste
   repositório e só pode enviar imagens para o ECR `ded-ai-dlh-ingest`. Fica no bootstrap
   porque o boundary das roles de workload só permite *baixar* imagens.
   `terraform output github_job_role_arns` mostra o ARN.
2. **Stack `terraform/ingest`:** cria o ECR, o compute environment `ce_ingest`, a fila
   `jq_ingest`, o job definition `jd_ingest`, as roles, o log group e
   os parâmetros `/ded-ai-dlh/ingest/*`.
3. **Variável deste repositório:** *Settings → Secrets and variables → Actions →
   Variables*, `AWS_ROLE_ARN` = `github_job_role_arns["ingest"]` do bootstrap.

Para subir a imagem à mão:

```powershell
$repo = aws ecr describe-repositories --repository-names ded-ai-dlh-ingest --query "repositories[0].repositoryUri" --output text
aws ecr get-login-password | docker login --username AWS --password-stdin $repo.Split('/')[0]
docker build -t "${repo}:latest" .
docker push "${repo}:latest"
```
