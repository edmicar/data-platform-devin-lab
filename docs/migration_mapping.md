# Mapeamento de Migração: SQL Server → Databricks Lakehouse

## Visão Geral

| Item               | Origem (SQL Server)         | Destino (Databricks)                           |
|--------------------|-----------------------------|-------------------------------------------------|
| **Server**         | SQL Server 2019 on-premises | Databricks on AWS                               |
| **Database**       | CreditRiskDW                | Unity Catalog: `lakehouse_finance_dev`          |
| **Schema**         | dbo                         | `bronze_credit` / `silver_credit` / `gold_credit` |
| **Storage**        | SQL Server tables           | Delta Lake (S3)                                 |
| **ETL**            | SSIS / Stored Procedures    | DLT (Lakeflow Declarative Pipelines)            |
| **Governança**     | Manual / AD                 | Unity Catalog                                   |
| **Versionamento**  | Nenhum                      | GitHub + CI/CD                                  |

---

## Mapeamento de Tabelas

### Customer

| Origem (SQL Server)          | Bronze                              | Silver                             | Observação               |
|------------------------------|--------------------------------------|------------------------------------|--------------------------|
| `dbo.Customer.CustomerID`    | `raw_customer.customer_id`          | `customer.customer_id`            | PK, NOT NULL             |
| `dbo.Customer.CPF`           | `raw_customer.cpf`                  | `customer.cpf`                    | Padronizado 11 dígitos   |
| `dbo.Customer.FullName`      | `raw_customer.full_name`            | `customer.full_name`              | UPPER + TRIM             |
| `dbo.Customer.DateOfBirth`   | `raw_customer.date_of_birth`        | `customer.date_of_birth`          |                          |
| `dbo.Customer.Gender`        | `raw_customer.gender`               | `customer.gender`                 | UPPER                    |
| `dbo.Customer.MaritalStatus` | `raw_customer.marital_status`       | `customer.marital_status`         | UPPER                    |
| `dbo.Customer.Email`         | `raw_customer.email`                | `customer.email`                  |                          |
| `dbo.Customer.Phone`         | `raw_customer.phone_number`         | `customer.phone_number`           |                          |
| `dbo.Customer.Address*`      | `raw_customer.address_*`            | `customer.address_*`              | UPPER city/state         |
| `dbo.Customer.IncomeBracket` | `raw_customer.income_bracket`       | `customer.income_bracket`         |                          |
| `dbo.Customer.EmployStatus`  | `raw_customer.employment_status`    | `customer.employment_status`      | UPPER                    |
| `dbo.Customer.Status`        | `raw_customer.customer_status`      | `customer.customer_status`        | Validado contra lista    |
| —                            | `ingestion_timestamp`               | `record_hash`                     | Colunas de auditoria     |
| —                            | `source_system`, `batch_id`         | `effective_start/end_date`        | SCD Type 2               |
| —                            | `source_file_name`                  | `is_current`                      |                          |

### Account

| Origem                       | Bronze                   | Silver              |
|------------------------------|--------------------------|---------------------|
| `dbo.Account.AccountID`     | `raw_account.account_id` | `account.account_id`|
| `dbo.Account.CustomerID`    | `customer_id`            | `customer_id`       |
| `dbo.Account.BranchID`      | `branch_id`              | `branch_id`         |
| `dbo.Account.AccountNumber` | `account_number`         | `account_number`    |
| `dbo.Account.AccountType`   | `account_type`           | `account_type`      |
| `dbo.Account.Status`        | `account_status`         | `account_status`    |
| `dbo.Account.Balance`       | `current_balance`        | `current_balance`   |

### LoanContract

| Origem                             | Bronze                        | Silver                    |
|-------------------------------------|-------------------------------|---------------------------|
| `dbo.LoanContract.ContractID`     | `raw_loan_contract.contract_id`| `loan_contract.contract_id`|
| `dbo.LoanContract.AccountID`      | `account_id`                  | `account_id`              |
| `dbo.LoanContract.ProductID`      | `product_id`                  | `product_id`              |
| `dbo.LoanContract.PrincipalAmount`| `principal_amount`            | `principal_amount`        |
| `dbo.LoanContract.InterestRate`   | `interest_rate`               | `interest_rate`           |
| `dbo.LoanContract.Status`         | `contract_status`             | `contract_status`         |
| `dbo.LoanContract.OutstandingBal` | `outstanding_balance`         | `outstanding_balance`     |

### PaymentSchedule

| Origem                              | Bronze              | Silver               |
|--------------------------------------|----------------------|----------------------|
| `dbo.PaymentSchedule.ScheduleID`   | `schedule_id`        | `schedule_id`        |
| `dbo.PaymentSchedule.ContractID`   | `contract_id`        | `contract_id`        |
| `dbo.PaymentSchedule.InstallNumber`| `installment_number` | `installment_number` |
| `dbo.PaymentSchedule.DueDate`      | `due_date`           | `due_date`           |
| `dbo.PaymentSchedule.TotalDue`     | `total_due`          | `total_due`          |
| `dbo.PaymentSchedule.Status`       | `schedule_status`    | `schedule_status`    |

### PaymentTransaction

| Origem                                 | Bronze              | Silver               |
|-----------------------------------------|----------------------|----------------------|
| `dbo.PaymentTransaction.TransactionID`| `transaction_id`     | `transaction_id`     |
| `dbo.PaymentTransaction.ScheduleID`  | `schedule_id`        | `schedule_id`        |
| `dbo.PaymentTransaction.ContractID`  | `contract_id`        | `contract_id`        |
| `dbo.PaymentTransaction.PaymentDate` | `payment_date`       | `payment_date`       |
| `dbo.PaymentTransaction.AmountPaid`  | `amount_paid`        | `amount_paid`        |
| `dbo.PaymentTransaction.DaysOverdue` | `days_overdue`       | `days_overdue`       |
| `dbo.PaymentTransaction.Status`      | `transaction_status` | `transaction_status` |

### CreditScoreHistory

| Origem                                 | Bronze               | Silver                   |
|------------------------------------------|------------------------|--------------------------|
| `dbo.CreditScoreHistory.ScoreID`       | `score_id`            | `score_id`               |
| `dbo.CreditScoreHistory.CustomerID`    | `customer_id`         | `customer_id`            |
| `dbo.CreditScoreHistory.ScoreDate`     | `score_date`          | `score_date`             |
| `dbo.CreditScoreHistory.ScoreValue`    | `score_value`         | `score_value`            |
| `dbo.CreditScoreHistory.Provider`      | `score_provider`      | `score_provider`         |
| `dbo.CreditScoreHistory.RiskCategory`  | `risk_category`       | `risk_category`          |
| —                                        | —                      | `effective_start/end_date`|
| —                                        | —                      | `is_current`             |

### Branch

| Origem                     | Bronze        | Silver        |
|------------------------------|---------------|---------------|
| `dbo.Branch.BranchID`      | `branch_id`   | `branch_id`   |
| `dbo.Branch.BranchCode`    | `branch_code` | `branch_code` |
| `dbo.Branch.BranchName`    | `branch_name` | `branch_name` |
| `dbo.Branch.Region`        | `region`      | `region`      |
| `dbo.Branch.Status`        | `branch_status`| `branch_status`|

### Product

| Origem                      | Bronze          | Silver          |
|-------------------------------|-----------------|-----------------|
| `dbo.Product.ProductID`     | `product_id`    | `product_id`    |
| `dbo.Product.ProductCode`   | `product_code`  | `product_code`  |
| `dbo.Product.ProductName`   | `product_name`  | `product_name`  |
| `dbo.Product.Category`      | `product_category`| `product_category`|
| `dbo.Product.Status`        | `product_status`| `product_status`|

---

## Regras de Transformação por Camada

### Bronze → Silver

| Transformação           | Descrição                                           |
|-------------------------|-----------------------------------------------------|
| Padronização de strings | UPPER + TRIM em campos de texto                     |
| Padronização CPF        | Remove formatação, garante 11 dígitos zero-padded   |
| Deduplicação            | Window function por chave primária, mantém mais recente |
| Validação de domínio    | DLT Expectations para status, ranges, NOT NULL      |
| Colunas de auditoria    | `record_hash`, `ingestion_timestamp`, `source_system` |
| SCD Type 2              | Customer e CreditScoreHistory                       |

### Silver → Gold

| Transformação           | Descrição                                           |
|-------------------------|-----------------------------------------------------|
| Agregação de contratos  | Conta contratos ativos, soma saldo devedor          |
| Cálculo de atrasos      | Média de dias de atraso, contagem de parcelas overdue |
| Score mais recente       | Window function para obter último score por cliente |
| Classificação de risco  | Derivada do score (LOW→CRITICAL)                    |
| Snapshot                | `reference_date = current_date()`                   |
