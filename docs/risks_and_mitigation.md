# Riscos e Estratégias de Mitigação

## Visão Geral

Este documento cataloga os riscos identificados para o projeto de migração SQL Server → Databricks Lakehouse no domínio de Crédito e Risco, com estratégias de mitigação para cada um.

---

## Riscos Técnicos

### RT-001: Incompatibilidade de Tipos de Dados

| Item        | Descrição                                                                |
|-------------|--------------------------------------------------------------------------|
| **Risco**   | Diferenças entre tipos SQL Server (NVARCHAR, MONEY, DATETIME2) e Delta Lake |
| **Impacto** | Alto — perda de precisão, truncamento, falhas de ingestão                |
| **Prob.**   | Média                                                                    |
| **Mitigação** | Schemas explícitos em `source_schemas.py` com mapeamento detalhado. Uso de `DecimalType(18,2)` para valores monetários. Testes de schema validation. |

### RT-002: Volume de Dados na Migração Inicial (Full Load)

| Item        | Descrição                                                                |
|-------------|--------------------------------------------------------------------------|
| **Risco**   | Full load de tabelas grandes (PaymentTransaction, PaymentSchedule) pode causar timeouts ou OOM |
| **Impacto** | Alto — falha na migração inicial                                         |
| **Prob.**   | Média                                                                    |
| **Mitigação** | Particionamento por data na extração. Ingestão em batches via Auto Loader. Configuração de cluster com autoscale (1-4 workers). Monitoramento de memória. |

### RT-003: Schema Evolution no Fonte

| Item        | Descrição                                                                |
|-------------|--------------------------------------------------------------------------|
| **Risco**   | Alterações no schema SQL Server (colunas novas, tipos alterados) sem comunicação |
| **Impacto** | Médio — pipeline falha ou dados incorretos                               |
| **Prob.**   | Alta (comum em ambientes on-premises)                                    |
| **Mitigação** | Auto Loader com `cloudFiles.inferColumnTypes=true` e rescue data column. Alertas no DLT event log. Schema contracts no Silver. |

### RT-004: Perda de Dados no SCD Type 2

| Item        | Descrição                                                                |
|-------------|--------------------------------------------------------------------------|
| **Risco**   | Lógica de merge SCD2 pode perder versões intermediárias se a frequência de ingestão for menor que a frequência de mudanças |
| **Impacto** | Alto — perda de histórico regulatório                                    |
| **Prob.**   | Baixa (ingestão diária, mudanças pouco frequentes)                       |
| **Mitigação** | Change Data Capture (CDC) no SQL Server como source. Manter Bronze imutável como backup. Delta Lake time travel para recovery. `record_hash` para detecção precisa de mudanças. |

### RT-005: Qualidade de Dados no Fonte

| Item        | Descrição                                                                |
|-------------|--------------------------------------------------------------------------|
| **Risco**   | Dados do SQL Server com problemas de qualidade (NULLs, valores fora de range, duplicatas) |
| **Impacto** | Médio — propagação de erros para Gold                                    |
| **Prob.**   | Alta                                                                     |
| **Mitigação** | DLT Expectations em todas as camadas. Quarantine tables para registros rejeitados. Monitoramento via `data_quality_report.py`. Alertas por email em caso de anomalias. |

---

## Riscos Operacionais

### RO-001: Conectividade SQL Server → AWS

| Item        | Descrição                                                                |
|-------------|--------------------------------------------------------------------------|
| **Risco**   | Latência ou instabilidade na conexão VPN/Direct Connect entre on-premises e AWS |
| **Impacto** | Alto — falha na extração de dados                                        |
| **Prob.**   | Média                                                                    |
| **Mitigação** | Extração assíncrona para S3 via SSIS/ADF antes do pipeline DLT. Retry automático. Landing zone como buffer. Monitoramento de rede. |

### RO-002: Custos de Infraestrutura

| Item        | Descrição                                                                |
|-------------|--------------------------------------------------------------------------|
| **Risco**   | Custos inesperados de compute (Databricks DBU) e storage (S3)            |
| **Impacto** | Médio — estouro de orçamento                                            |
| **Prob.**   | Média                                                                    |
| **Mitigação** | Uso de SPOT instances com fallback. Autoscale com limites. Compactação e otimização Delta. Monitoramento de custos via tags. Ambiente dev separado de prod. |

### RO-003: Disponibilidade do Pipeline

| Item        | Descrição                                                                |
|-------------|--------------------------------------------------------------------------|
| **Risco**   | Falhas no pipeline DLT impactam a disponibilidade de dados para BI e times de risco |
| **Impacto** | Alto — decisões de crédito baseadas em dados desatualizados              |
| **Prob.**   | Baixa                                                                    |
| **Mitigação** | Retry automático (2 retries por task). Alertas por email. SLA de 6h para refresh diário. Dashboard de monitoramento. Fallback para dados do dia anterior. |

---

## Riscos de Governança e Compliance

### RG-001: LGPD — Dados Pessoais (CPF, Nome, Email)

| Item        | Descrição                                                                |
|-------------|--------------------------------------------------------------------------|
| **Risco**   | Exposição de dados pessoais sensíveis (CPF, nome, email) sem controles adequados |
| **Impacto** | Crítico — multas LGPD, dano reputacional                                |
| **Prob.**   | Média                                                                    |
| **Mitigação** | Unity Catalog com column-level security para CPF e dados pessoais. Row-level security por branch/região. Logs de acesso auditáveis. Mascaramento dinâmico para ambientes não-produção. |

### RG-002: BACEN — Rastreabilidade de Decisões de Crédito

| Item        | Descrição                                                                |
|-------------|--------------------------------------------------------------------------|
| **Risco**   | Incapacidade de rastrear o score e classificação de risco que fundamentaram uma decisão de crédito |
| **Impacto** | Alto — não-conformidade regulatória                                      |
| **Prob.**   | Baixa (mitigado pelo SCD Type 2)                                        |
| **Mitigação** | SCD Type 2 para Customer e CreditScoreHistory. Delta Lake time travel. Colunas de auditoria em todas as camadas. Lineage via Unity Catalog. |

### RG-003: Segregação de Ambientes

| Item        | Descrição                                                                |
|-------------|--------------------------------------------------------------------------|
| **Risco**   | Dados de produção acessíveis em ambiente de desenvolvimento              |
| **Impacto** | Alto — violação LGPD                                                     |
| **Prob.**   | Média                                                                    |
| **Mitigação** | Catalogs separados por ambiente (`_dev`, `_staging`, `_prod`). Dados sintéticos para dev/test. Unity Catalog permissions por workspace. |

---

## Riscos de Migração

### RM-001: Divergência de Resultados

| Item        | Descrição                                                                |
|-------------|--------------------------------------------------------------------------|
| **Risco**   | Resultados analíticos no Lakehouse diferem dos resultados no SQL Server DW |
| **Impacto** | Alto — perda de confiança dos usuários                                   |
| **Prob.**   | Alta                                                                     |
| **Mitigação** | Período de running paralelo (dual-run) com comparação automatizada. Reconciliation reports diários. Validação por amostragem com o time de negócio. Documentação das transformações aplicadas. |

### RM-002: Resistência dos Usuários

| Item        | Descrição                                                                |
|-------------|--------------------------------------------------------------------------|
| **Risco**   | Times de BI e risco resistem à mudança de ferramentas e processos        |
| **Impacto** | Médio — atraso na adoção                                                 |
| **Prob.**   | Alta                                                                     |
| **Mitigação** | Treinamentos hands-on. Documentação clara. Suporte dedicado nas primeiras semanas. Quick wins (performance, self-service). |

---

## Matriz de Riscos

| ID     | Risco                          | Prob.  | Impacto  | Prioridade |
|--------|--------------------------------|--------|----------|------------|
| RT-001 | Incompatibilidade de tipos     | Média  | Alto     | Alta       |
| RT-002 | Volume full load               | Média  | Alto     | Alta       |
| RT-003 | Schema evolution               | Alta   | Médio    | Alta       |
| RT-004 | Perda SCD2                     | Baixa  | Alto     | Média      |
| RT-005 | Qualidade de dados             | Alta   | Médio    | Alta       |
| RO-001 | Conectividade                  | Média  | Alto     | Alta       |
| RO-002 | Custos                         | Média  | Médio    | Média      |
| RO-003 | Disponibilidade                | Baixa  | Alto     | Média      |
| RG-001 | LGPD                           | Média  | Crítico  | Crítica    |
| RG-002 | BACEN rastreabilidade           | Baixa  | Alto     | Média      |
| RG-003 | Segregação de ambientes        | Média  | Alto     | Alta       |
| RM-001 | Divergência de resultados      | Alta   | Alto     | Crítica    |
| RM-002 | Resistência dos usuários       | Alta   | Médio    | Alta       |
