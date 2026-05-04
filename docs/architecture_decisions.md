# Decisões Arquiteturais (ADR)

## ADR-001: Uso de Medallion Architecture (Bronze/Silver/Gold)

**Status**: Aprovado

**Contexto**: A migração de SQL Server para Lakehouse requer uma arquitetura que permita ingestão incremental, transformação em etapas, e reutilização de dados por múltiplos consumidores.

**Decisão**: Adotar Medallion Architecture com 3 camadas:
- **Bronze**: dados brutos, imutáveis, com auditoria
- **Silver**: dados limpos, padronizados, deduplicados
- **Gold**: tabelas analíticas prontas para consumo

**Justificativa**:
- Separação clara de responsabilidades
- Rastreabilidade completa (lineage)
- Permite reprocessamento sem perda de dados originais
- Padrão recomendado pela Databricks

---

## ADR-002: Unity Catalog como Camada de Governança

**Status**: Aprovado

**Contexto**: O ambiente on-premises usa AD + controles manuais para governança de dados. Precisamos de uma solução centralizada e escalável.

**Decisão**: Utilizar Unity Catalog com catalog `lakehouse_finance_dev` e schemas segregados por camada.

**Justificativa**:
- Governança centralizada (permissões, lineage, auditoria)
- Data discovery integrado
- Row-level e column-level security
- Compatível com regulamentações LGPD/BACEN

---

## ADR-003: DLT (Lakeflow Declarative Pipelines) para Orquestração

**Status**: Aprovado

**Contexto**: Substituir SSIS e Stored Procedures por uma solução de ETL moderna, declarativa e com qualidade de dados integrada.

**Decisão**: Usar DLT com Python API para definir pipelines declarativos.

**Justificativa**:
- Declarativo: foco na lógica, não na orquestração
- Data quality nativo (Expectations)
- Gestão automática de dependências entre tabelas
- Suporte a streaming e batch
- Integração nativa com Unity Catalog

---

## ADR-004: SCD Type 2 para Customer e CreditScoreHistory

**Status**: Aprovado

**Contexto**: O time de risco precisa rastrear mudanças históricas em dados de clientes e scores de crédito para análises temporais e compliance.

**Decisão**: Implementar SCD Type 2 com colunas `effective_start_date`, `effective_end_date`, `is_current`, e `record_hash` para detecção de mudanças.

**Justificativa**:
- Requisito regulatório (BACEN Resolução 4.893)
- Permite análise de evolução de risco ao longo do tempo
- `record_hash` (MD5) para detecção eficiente de mudanças
- Demais tabelas usam SCD Type 1 (sobrescreve) por não terem requisito de histórico

---

## ADR-005: Auto Loader (cloudFiles) para Ingestão

**Status**: Aprovado

**Contexto**: Os dados extraídos do SQL Server são depositados como Parquet files em S3. Precisamos de ingestão incremental e resiliente.

**Decisão**: Usar Auto Loader (`cloudFiles`) com schema inference para ingestão na camada Bronze.

**Justificativa**:
- Processamento incremental automático (only new files)
- Schema evolution built-in
- Checkpointing automático
- Escalável para volumes grandes
- Rescue data column para dados com schema inesperado

---

## ADR-006: Delta Lake como Formato de Armazenamento

**Status**: Aprovado

**Contexto**: Precisamos de um formato de dados que suporte transações ACID, time travel, e schema enforcement.

**Decisão**: Utilizar Delta Lake para todas as camadas.

**Justificativa**:
- ACID transactions (consistência em caso de falha)
- Time travel (auditoria e rollback)
- Schema enforcement e evolution
- Optimize e Z-Order para performance
- Change Data Feed para downstream consumers

---

## ADR-007: Dados Sintéticos com Faker (pt_BR)

**Status**: Aprovado

**Contexto**: Para desenvolvimento e testes, precisamos de dados realistas sem usar dados de produção (LGPD).

**Decisão**: Gerar dados sintéticos com Faker usando locale `pt_BR`, com volumes e distribuições que simulam um cenário real.

**Justificativa**:
- Compliance LGPD (nenhum dado real)
- CPFs, nomes e endereços realistas
- Distribuições estatísticas configuráveis
- Reprodutível (seed fixo)

---

## ADR-008: Classificação de Risco por Faixas de Score

**Status**: Aprovado

**Contexto**: O time de risco precisa de uma classificação padronizada para decisões de crédito.

**Decisão**: Classificação baseada em faixas de score de crédito:

| Faixa Score | Classificação |
|-------------|---------------|
| 800-1000    | LOW           |
| 600-799     | MEDIUM        |
| 400-599     | HIGH          |
| 200-399     | VERY_HIGH     |
| 0-199       | CRITICAL      |

**Justificativa**:
- Alinhado com padrões de mercado brasileiro (Serasa, SPC)
- Faixas revisáveis por parametrização
- Utilizado tanto na Silver (CreditScoreHistory) quanto na Gold (snapshot)

---

## ADR-009: Estratégia de Testes

**Status**: Aprovado

**Decisão**:
- **Testes unitários**: PySpark local com pytest, testando transformações, audit, data quality
- **Testes de integração**: Executados no Databricks com dados sintéticos
- **CI/CD**: GitHub Actions com lint (Ruff), type check (MyPy), e pytest

**Justificativa**:
- Testes locais rápidos para feedback imediato
- Testes de integração validam o pipeline completo no ambiente real
- CI/CD garante qualidade antes do merge
