# Data Platform - SQL Server to Databricks Lakehouse Migration

## Credit & Risk Domain

Protótipo de migração de um Data Warehouse SQL Server on-premises para Databricks Lakehouse na AWS, focado no domínio de **Crédito e Risco** de uma instituição financeira.

---

## Arquitetura

```
┌──────────────────┐     ┌──────────────────────────────────────────────────┐
│   SQL Server     │     │           Databricks Lakehouse (AWS)             │
│   DW On-Premises │     │                                                  │
│                  │     │  ┌──────────┐  ┌──────────┐  ┌──────────┐       │
│  dbo.Customer    │────▶│  │  Bronze   │─▶│  Silver  │─▶│   Gold   │       │
│  dbo.Account     │     │  │  (Raw)   │  │ (Clean)  │  │(Analytics│       │
│  dbo.LoanContract│     │  └──────────┘  └──────────┘  └──────────┘       │
│  dbo.Payment*    │     │                                                  │
│  dbo.CreditScore │     │  Unity Catalog: lakehouse_finance_dev            │
│  dbo.Branch      │     │  Schemas: bronze_credit │ silver_credit │ gold   │
│  dbo.Product     │     │                                                  │
└──────────────────┘     └──────────────────────────────────────────────────┘
```

### Medallion Architecture

| Camada  | Schema          | Descrição                                              |
|---------|-----------------|--------------------------------------------------------|
| Bronze  | `bronze_credit` | Dados brutos ingeridos via Auto Loader. Sem transformação. |
| Silver  | `silver_credit` | Dados limpos, padronizados, deduplicados. SCD Type 2.    |
| Gold    | `gold_credit`   | Tabelas analíticas para consumo por BI e times de risco. |

### Tabela Gold Principal

**`gold_credit.customer_credit_risk_snapshot`**

| Coluna                      | Descrição                                  |
|-----------------------------|--------------------------------------------|
| `customer_id`               | ID do cliente                              |
| `cpf`                       | CPF padronizado (11 dígitos)               |
| `full_name`                 | Nome completo                              |
| `total_active_contracts`    | Total de contratos ativos                  |
| `total_outstanding_balance` | Saldo devedor total                        |
| `avg_days_overdue`          | Atraso médio (dias)                        |
| `overdue_installments`      | Parcelas em atraso                         |
| `latest_credit_score`       | Último score de crédito                    |
| `risk_classification`       | Classificação de risco (LOW→CRITICAL)      |
| `reference_date`            | Data de referência do snapshot             |

---

## Estrutura do Repositório

```
data-platform-devin-lab/
├── src/
│   ├── dlt_pipelines/           # Pipelines DLT (Bronze, Silver, Gold)
│   │   ├── bronze_ingestion.py
│   │   ├── silver_transformations.py
│   │   └── gold_analytics.py
│   ├── schemas/                 # Schemas das tabelas de origem
│   │   └── source_schemas.py
│   ├── data_generator/          # Gerador de dados sintéticos
│   │   └── synthetic_data.py
│   └── utils/                   # Utilitários
│       ├── audit.py             # Colunas de auditoria
│       ├── constants.py         # Constantes e configuração
│       ├── data_quality.py      # Regras de qualidade (DLT Expectations)
│       └── transformations.py   # Transformações (SCD2, dedup, etc.)
├── tests/
│   ├── conftest.py              # Fixtures PySpark
│   └── unit/                    # Testes unitários
│       ├── test_audit.py
│       ├── test_data_quality.py
│       ├── test_schemas.py
│       └── test_transformations.py
├── docs/
│   ├── migration_mapping.md     # Mapeamento source → target
│   ├── architecture_decisions.md # ADRs
│   └── risks_and_mitigation.md  # Riscos e mitigação
├── databricks/
│   ├── workflows/               # Configuração de jobs/pipelines
│   │   ├── dlt_credit_risk_pipeline.json
│   │   └── job_credit_risk_daily.json
│   └── notebooks/               # Notebooks auxiliares
│       ├── run_data_generator.py
│       └── data_quality_report.py
├── .github/workflows/ci.yml    # CI/CD
├── pyproject.toml               # Configuração do projeto
└── README.md
```

---

## Tecnologias

- **Databricks** (Unity Catalog, DLT / Lakeflow Declarative Pipelines)
- **Delta Lake** (ACID transactions, time travel, schema enforcement)
- **PySpark** (transformações distribuídas)
- **Auto Loader** (cloudFiles) para ingestão incremental
- **GitHub Actions** (CI/CD)
- **Python 3.10+**

---

## Pré-requisitos

- Python 3.10+
- Java 17+ (para PySpark local)
- Databricks workspace com Unity Catalog habilitado
- AWS S3 para landing zone

---

## Setup Local (Desenvolvimento e Testes)

```bash
# Clonar o repositório
git clone https://github.com/edmicar/data-platform-devin-lab.git
cd data-platform-devin-lab

# Criar virtual environment
python -m venv .venv
source .venv/bin/activate

# Instalar dependências
pip install -e ".[dev]"

# Executar testes
pytest tests/unit/ -v

# Executar lint
ruff check src/ tests/
ruff format --check src/ tests/
```

---

## Execução no Databricks

### 1. Configurar Unity Catalog

```sql
-- Criar catalog
CREATE CATALOG IF NOT EXISTS lakehouse_finance_dev;

-- Criar schemas
CREATE SCHEMA IF NOT EXISTS lakehouse_finance_dev.bronze_credit;
CREATE SCHEMA IF NOT EXISTS lakehouse_finance_dev.silver_credit;
CREATE SCHEMA IF NOT EXISTS lakehouse_finance_dev.gold_credit;
```

### 2. Gerar Dados Sintéticos

Execute o notebook `databricks/notebooks/run_data_generator.py` para popular a landing zone.

### 3. Configurar Pipeline DLT

Importe `databricks/workflows/dlt_credit_risk_pipeline.json` no Databricks Workflows.

### 4. Executar Pipeline

Execute o pipeline DLT. As tabelas serão criadas automaticamente:
- `lakehouse_finance_dev.bronze_credit.raw_*`
- `lakehouse_finance_dev.silver_credit.*`
- `lakehouse_finance_dev.gold_credit.customer_credit_risk_snapshot`

---

## Data Quality (DLT Expectations)

| Regra                     | Tabela             | Expressão                                    |
|---------------------------|--------------------|----------------------------------------------|
| `valid_customer_id`       | Customer           | `customer_id IS NOT NULL`                    |
| `valid_contract_id`       | LoanContract       | `contract_id IS NOT NULL`                    |
| `valid_amount_paid`       | PaymentTransaction | `amount_paid >= 0`                           |
| `valid_score_range`       | CreditScoreHistory | `score_value >= 0 AND score_value <= 1000`   |
| `valid_contract_status`   | LoanContract       | `contract_status IN ('ACTIVE', ...)`         |

Veja `src/utils/data_quality.py` para a lista completa.

---

## SCD Type 2

Implementado para:
- **Customer**: rastreia mudanças de endereço, status, renda
- **CreditScoreHistory**: rastreia evolução do score ao longo do tempo

Colunas SCD:
- `effective_start_date` / `effective_end_date`
- `is_current` (boolean)
- `record_hash` (MD5 para detecção de mudanças)

---

## Colunas de Auditoria

| Coluna                 | Camada        | Descrição                              |
|------------------------|---------------|----------------------------------------|
| `ingestion_timestamp`  | Bronze/Silver | Timestamp de ingestão                  |
| `source_system`        | Bronze/Silver | Sistema de origem (SQLSERVER_DW_CREDIT)|
| `batch_id`             | Bronze        | ID do lote de ingestão                 |
| `source_file_name`     | Bronze        | Nome do arquivo de origem              |
| `record_hash`          | Silver        | Hash MD5 para change detection         |
| `effective_start_date` | Silver (SCD2) | Início da validade do registro         |
| `effective_end_date`   | Silver (SCD2) | Fim da validade do registro            |
| `is_current`           | Silver (SCD2) | Registro atual (true/false)            |

---

## CI/CD

O pipeline CI/CD (GitHub Actions) executa:
1. **Lint**: Ruff linter + formatter check
2. **Type Check**: MyPy
3. **Testes Unitários**: pytest com PySpark

---

## Licença

MIT
