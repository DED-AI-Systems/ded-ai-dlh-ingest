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
| `pgfn_divida_ativa` | PGFN, dívida ativa da União (`dadosabertos.pgfn.gov.br/<AAAA>_trimestre_<NN>`): sistemas SIDA (não previdenciário), previdenciário e FGTS | trimestral, ~1,5 GB | `pgfn/divida_ativa_<sistema>/dt=<AAAA-MM-01>/<Arquivo>.zip` (dt = último mês do trimestre) |

Entidades do CNPJ: `empresas`, `estabelecimentos`, `socios`, `simples`, `cnaes`,
`motivos`, `municipios`, `naturezas`, `paises`, `qualificacoes`.

Dívida ativa (`pgfn_divida_ativa`): os débitos com a Receita que não são pagos são inscritos
em dívida ativa da União pela PGFN, que publica a base a cada trimestre. Entidades:
`nao_previdenciario` (SIDA, ~1,4 GB), `previdenciario` e `fgts`. Cada ZIP traz CSVs latin1
com `;` e cabeçalho, com pessoa física e jurídica juntas (coluna `TIPO_PESSOA`) e CPF
parcialmente mascarado pela PGFN. A landing guarda o arquivo oficial; o recorte de pessoa
física é do refine. `--ref` aceita `2026-T3` ou um mês do trimestre (`2026-09`).

### Idempotência

Cada objeto guarda a versão da origem no metadado `source-version` (ETag/tamanho no
WebDAV, `id`/`last_modified` no CKAN). Se a versão não mudou, o arquivo é pulado, então
o Airflow pode rodar o job todo dia: o CNPJ só baixa quando sai um mês novo.
`--force` regrava mesmo assim.

### Arquivo idêntico é ignorado

Além da versão da origem, o conteúdo é comparado pelo **SHA-256** com a última cópia
guardada do mesmo arquivo (lida dos manifestos da landing):

| Situação | O que acontece | Resumo do log |
|---|---|---|
| Versão da origem igual à gravada | Não baixa | `skipped` |
| Nova versão da origem, mesmo conteúdo, mesma partição | Dados intactos; o manifesto registra a nova versão e `checked_at` | `unchanged` |
| Partição nova com conteúdo igual ao da última cópia (ex.: tabela de países igual no mês seguinte) | O objeto recém-baixado é apagado; o manifesto da partição registra `identical_to` com a chave da cópia original e `stored: false`. As próximas execuções nem baixam enquanto a versão da origem não mudar | `identical` |
| Conteúdo diferente | Grava normalmente | `written` |

`--force` desliga a deduplicação e grava assim mesmo. Uma partição só com arquivos
idênticos fica apenas com o `_manifest.json`, e o refine não cria nada para ela (o dado já
está no bronze, na partição da cópia original).

> O CSV de tarifas da ANEEL traz a data de geração (`DatGeracaoConjuntoDados`) em todas as
> linhas, então o conteúdo muda todo dia mesmo sem tarifa nova, e a comparação por SHA-256
> não o considera idêntico.

### Manifesto da partição (metadados)

Cada partição da landing tem um `_manifest.json`
(`<fonte>/<entidade>/dt=YYYY-MM-DD/_manifest.json`, formato `manifest_version` 2.0):

| Seção | Conteúdo |
|---|---|
| `dataset` | `id` (`landing.<fonte>.<entidade>`), fonte, entidade, `dt`, URI da partição |
| `contract` | contrato da fonte: `id`, `version`, publicador, URL, licença, frequência, formato do arquivo |
| `last_run` | execução que alterou a partição: `batch_id`, `trigger` (airflow, aws_batch ou local), início, host, `aws_batch` (job, tentativa, fila, compute environment), `airflow` (DAG, run, task, tentativa) |
| `last_code` | pacote e versão, repositório, `git_commit`, `git_ref`, `git_dirty` (local), imagem, data do build, Python e bibliotecas |
| `totals` | arquivos e bytes da partição |
| `files.<arquivo>` | versão na origem, `bytes`, **`sha256`**, URL, `source_metadata` (recurso do CKAN, ETag e caminho do WebDAV, licença, `last_modified`), `ingested_at` e `run` (batch_id, run do Airflow, commit, versão) de quem gravou |

- O SHA-256 é calculado durante o próprio download, e o upload no S3 usa o checksum
  SHA-256 nativo (`ChecksumAlgorithm`) para conferir cada parte.
- Cada objeto também leva no S3 os metadados `source-version`, `source-url`, `batch-id`,
  `git-commit` e `job-version`.
- O manifesto só é regravado quando algum arquivo da partição muda. Um arquivo que não
  mudou mantém o histórico de quem o gravou. Manifestos do formato antigo são migrados.
- Todos os horários ficam em UTC-3 (`America/Sao_Paulo`), inclusive os `last_modified`
  vindos da origem; `DLH_TIMEZONE` muda o fuso.
- Commit, branch, imagem e data do build chegam na imagem como build args do
  `image.yml` (labels OCI + variáveis `DLH_*`). Rodando local, saem do próprio git.
- O refine ignora arquivos que começam com `_` e copia daqui a origem de cada arquivo
  para o manifesto do bronze (linhagem ponta a ponta).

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
├── dedup.py                # ignora arquivo idêntico (SHA-256) à última cópia
├── manifest.py             # _manifest.json por partição da landing
├── runinfo.py              # metadados de execução (Batch, Airflow) e de código (git, imagem)
├── timeutil.py             # horários em UTC-3 (America/Sao_Paulo)
├── storage.py              # S3Sink (produção) e LocalSink (desenvolvimento)
└── sources/
    ├── base.py             # contrato Source / DownloadItem
    ├── ckan.py             # cliente da Action API do CKAN
    ├── rfb_cnpj.py
    ├── ccee_consumo_horario.py
    ├── aneel_tarifas.py
    └── pgfn_divida_ativa.py
.github/workflows/
├── ci.yml                  # ruff + pytest + build da imagem (sem AWS)
└── image.yml               # build e push no ECR ded-ai-dlh-ingest (latest e <sha>)
```

## Uso

```text
dlh-ingest list
dlh-ingest run --all                                   # CMD da imagem
dlh-ingest run --source rfb_cnpj --ref 2026-11 --entity empresas --entity socios
dlh-ingest run --source pgfn_divida_ativa --ref 2026-T3 --entity fgts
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
| `PGFN_DIVIDA_ATIVA_ENTITIES` | `/ded-ai-dlh/ingest/pgfn-divida-ativa-entities` | `*` (todas) | sistemas da dívida ativa: `nao_previdenciario`, `previdenciario`, `fgts` |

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

## Conexões do DED AI Hub

`dlh-ingest hub --execucao <uuid>`: lê a conexão, a fonte e as credenciais no banco do Hub, aplica a LGPD e grava Parquet na landing (`hub/<org>/<conexão>/<stream>/dt=.../run=.../`). O Airflow chama este comando nas DAGs `hub_*`, geradas do banco do Hub
(ver ded-ai-dlh-airflow). Precisa de `HUB_DATABASE_URL` (role `hub_pipeline`, do SSM) e do
pacote do Hub, que a imagem instala do GitHub (`HUB_REF`; segredo `HUB_REPO_TOKEN` no repositório,
token só de leitura do ded-ai-dlh-hub). Cada etapa aparece no painel em Processos, com linhas,
log e erro.

Testes: `HUB_TEST_DATABASE_URL=postgresql+psycopg://postgres@localhost:5432/hub_teste HUB_REPO=../ded-ai-dlh-hub pytest`
