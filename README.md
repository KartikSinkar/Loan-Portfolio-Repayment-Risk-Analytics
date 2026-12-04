# Loan Portfolio & Repayment Risk Analytics

### An end-to-end banking data engineering project built with Databricks, PySpark and Delta Lake

I built this project to create a reliable, automated data pipeline that turns separate customer, loan, repayment and collection files into clean, business-ready loan risk analytics.

The project follows the **Medallion Architecture (Bronze → Silver → Gold)**. I use **Lakeflow Spark Declarative Pipelines** to build the data layers, **Databricks Workflows** to orchestrate the execution, and a **three-page Databricks AI/BI Dashboard** to present the results.

> **In simple terms:** I take four raw CSV files, preserve the original data, clean and validate it, calculate loan and repayment risk metrics, and make the final insights available through a dashboard.

---

## At a glance

| Area | Details |
|---|---|
| Project type | End-to-end Data Engineering and Analytics |
| Business domain | Banking – Loan Portfolio and Repayment Risk |
| Platform | Databricks |
| Processing | PySpark |
| Storage | Delta Lake |
| Ingestion | Auto Loader (`cloudFiles`) |
| Architecture | Medallion Architecture |
| Pipeline | Lakeflow Spark Declarative Pipelines (SDP) |
| Orchestration | Databricks Workflows |
| Reporting | Databricks AI/BI Dashboard |
| Source data | 4 synthetic CSV files |
| Reporting period | Data available through 30 June 2026 |

## The business problem

A retail bank operates across **Hyderabad, Kolkata and Ahmedabad** and offers home, personal, auto, education and business loans. Its customer, loan, EMI repayment and collection follow-up information is stored in separate files.

When these files are handled manually, it becomes difficult to answer important questions:

- How many EMIs are overdue, how long have they been overdue, and how much money is outstanding?
- Which branches and loan types carry the highest repayment risk?
- Are collection calls, messages and visits helping customers make payments?
- Which collection agents are getting better outcomes?
- Can the bank trust the numbers when source files contain duplicates, missing values, invalid dates and inconsistent amounts?

I designed the pipeline to prepare trusted records and answer these questions through analytics rather than relying on manual file-by-file reporting.

## What I built

1. **Ingested four CSV files** into Databricks using Auto Loader.
2. **Created the Bronze layer** to preserve source records with ingestion metadata.
3. **Built the Silver layer** to standardize data, apply validation rules, detect duplicates, and separate valid and rejected records.
4. **Created four Gold analytics tables** for portfolio, repayment, overdue aging and collection performance.
5. **Configured a Lakeflow SDP pipeline** to manage dependencies between the data layers.
6. **Orchestrated the pipeline and validation task** using Databricks Workflows.
7. **Built a three-page AI/BI Dashboard** to make the final metrics easier to understand.

## Solution architecture

![End-to-end solution architecture](assets/architecture_medallion.png)

The data moves through three layers:

| Layer | What I do | Output |
|---|---|---|
| **Bronze** | Ingest the raw CSV data and preserve its original values. Add ingestion timestamp and source file information. | 4 raw Delta streaming tables |
| **Silver** | Clean text, convert dates and numeric fields, validate business rules, detect duplicate keys, and split valid from rejected records. | Validated, valid and rejected datasets |
| **Gold** | Join the trusted data and calculate business-level portfolio, repayment, overdue and collection metrics. | 4 analytics tables |

![Medallion architecture](assets/medallion_layers.png)

### Dataset relationships

The four source datasets are connected through customer and loan identifiers:

![Relationships between customers, loans, repayments and collections](assets/dataset_relationships.png)

- `customers.customer_id` → `loans.customer_id`
- `loans.loan_id` → `repayments.loan_id`
- `loans.loan_id` → `collections.loan_id`

A customer can have multiple loans. Each loan can have multiple EMI repayment records and multiple collection follow-ups.

---

## Source data

I worked with four synthetic CSV files. They were created for this project and **do not contain real customer information**.

| File | Rows | Columns | What it contains |
|---|---:|---:|---|
| `customers.csv` | 610 | 9 | Customer details, income, credit score and registration information |
| `loans.csv` | 685 | 11 | Loan accounts, branch, loan type, amount, interest rate and status |
| `repayments.csv` | 4,241 | 9 | EMI due dates, payment dates, amounts, payment modes and repayment status |
| `collections.csv` | 507 | 6 | Collection follow-ups, contact channels, agents and contact outcomes |

The dataset intentionally includes quality issues such as duplicate IDs, missing values, invalid dates, invalid amounts and repayment status mismatches. I used these cases to test the validation and rejection logic.

## How I implemented the pipeline

### 1. Bronze – raw data ingestion

I used **Auto Loader (`cloudFiles`)** to read the four CSV files from the Databricks landing Volume.

In this layer, I:
- Kept the original source columns as strings.
- Avoided trimming or changing the source values.
- Added `ingestion_timestamp`.
- Added `source_file_name`.
- Stored each input as a Delta streaming table.

The four Bronze tables are:

- `bronze_customers`
- `bronze_loans`
- `bronze_repayments`
- `bronze_collections`

![Bronze ingestion flow](assets/bronze_ingestion_flow.png)

**Bronze layer execution evidence:**

![Bronze tables in Databricks](assets/loan_bronze_01.png)

### 2. Silver – cleansing and data quality validation

In Silver, I prepared the source records for reliable analysis. I used reusable PySpark helper functions for text cleaning, safe date conversion, safe numeric conversion, duplicate detection and validation.

My main transformations included:
- Trimming unnecessary spaces and standardizing text values.
- Converting dates and numeric columns into suitable data types.
- Checking required IDs and allowed values.
- Validating loan amounts, interest rates, EMI amounts and credit scores.
- Checking that repayment status matches the payment date and amount.
- Detecting duplicate business keys. All occurrences of a duplicate key are rejected.
- Capturing rejection reasons in `validation_reason` and a rejection timestamp in `rejected_timestamp`.

For each source dataset, I created:
- A **validated** table containing all records with validation status and reasons.
- A **valid** table containing records that pass the rules.
- A **rejected** table containing records that fail one or more rules.

![Silver validation pattern](assets/silver_validation_flow.png)

**Silver layer execution evidence:**

![Silver pipeline tables in Databricks](assets/loan_silver_02.png)

#### Data quality results

| Dataset | Bronze records | Valid records | Rejected records |
|---|---:|---:|---:|
| Customers | 610 | 568 | 42 |
| Loans | 685 | 640 | 45 |
| Repayments | 4,241 | 4,162 | 79 |
| Collections | 507 | 479 | 28 |

I also checked the reconciliation rule:

**Bronze records = Valid records + Rejected records**

This helps confirm that records are accounted for instead of silently disappearing during cleaning.

### 3. Gold – business-ready loan risk analytics

I created four Gold tables using the validated Silver data.

| Gold table | What it helps analyse |
|---|---|
| `gold_portfolio_summary` | Loan counts, disbursed amount, monthly EMI and loan status by month, branch and loan type |
| `gold_repayment_performance` | EMIs due, on-time payments, late and partial payments, collection efficiency and outstanding amount |
| `gold_overdue_aging` | Overdue loans and amounts by branch, loan type, credit band and days-past-due bucket |
| `gold_collection_performance` | Collection contacts, outcomes, resolution rate and engagement rate by agent and branch |

The overdue aging logic groups unpaid EMIs at loan level, calculates days past due from the oldest unpaid EMI, and assigns an aging bucket:

- `DPD_0_30`
- `DPD_31_60`
- `DPD_61_90`
- `DPD_90_PLUS`

For this dataset, the report date is **30 June 2026**.

![Gold table lineage](assets/gold_table_lineage.png)

---

## Pipeline and orchestration

### Lakeflow Spark Declarative Pipelines

I used Lakeflow SDP to define the Bronze, Silver and Gold datasets. It resolves the dependencies between the tables and runs them in the required order.

![Lakeflow pipeline dependency graph](assets/pipeline_dependency_graph.png)

**Full pipeline execution evidence:**

![Full pipeline in Databricks](assets/loan_full_pipeline.png)

### Databricks Workflows

I used a Databricks Workflow named `banking_analytics_workflow` to coordinate the execution:

1. Run the Loan Portfolio & Repayment Risk Analytics pipeline.
2. Run the validation task after the pipeline succeeds.
3. Confirm that the workflow completes successfully.

![Workflow task design](assets/workflow_design.png)

**Workflow execution evidence:**

![Databricks Workflow run](assets/orchestration_or_workflow.png)

---

## Dashboard – Loan Portfolio and Repayment Analytics

I created a **three-page Databricks AI/BI Dashboard** using the Gold tables. The dashboard is designed to help a viewer understand the portfolio, repayment performance and overdue risk without having to inspect the raw data.

### Page 1 – Portfolio Overview

This page presents:
- Total loans
- Total disbursed amount
- Active loans
- Defaulted loans
- Monthly disbursement trend
- Loan distribution by type
- Disbursed amount by branch
- Loan status split

![Portfolio Overview dashboard](assets/portfolio_overview_page1.png)

### Page 2 – Repayment Performance

This page presents:
- EMIs due
- On-time rate
- Collection efficiency
- Outstanding amount
- Collection efficiency trend
- Outstanding amount by branch and loan type
- EMI status split

![Repayment Performance dashboard](assets/repayment_performance_page2.png)

### Page 3 – Overdue Risk and Collections

This page presents:
- Overdue loans and overdue amount
- Overdue amount above 90 days
- Resolution rate
- Overdue amount by aging bucket, branch, loan type and credit band
- Collection outcomes by agent

![Overdue Risk and Collections dashboard](assets/overdue_risk_and_collections-page3.png)

The documentation also includes the planned dashboard layout:

![Dashboard layout](assets/dashboard_layout_design.png)

---

## Key results and business insights

The following figures are based on the supplied synthetic dataset and the project documentation.

| Metric | Result |
|---|---:|
| Valid loans | 640 |
| Total disbursed amount | ₹827,555,000.00 |
| Active loans | 601 |
| Closed loans | 13 |
| Defaulted loans | 26 |
| Valid EMI records | 4,162 |
| On-time repayment rate | 73.62% |
| Collection efficiency | 86.59% |
| Total outstanding EMI amount | ₹18,093,456.01 |
| Overdue loans | 254 |
| Valid collection contacts | 479 |

### What stood out to me

- **Long-pending dues need attention:** ₹13,849,983.58 is in the 90+ days aging bucket, representing **76.55% of the overdue amount**.
- **Kolkata has the highest outstanding amount:** ₹8,206,110.68 across the branch view.
- **Business loans are a major contributor:** Kolkata business loans have ₹4,643,214.79 outstanding in the documented analysis.
- **Collection follow-ups show room for improvement:** 112 contacts resulted in a paid outcome, giving a resolution rate of 23.38%.
- **Some records remain unassigned in branch or credit-band analysis:** rejected or unmatched source records can appear under `UNKNOWN`. This makes data quality and record relationships important to the final business view.

These results help demonstrate how a data pipeline can turn operational records into insights that risk and collection teams can investigate.

## Repository structure

The project package is organised as follows:

```text
Loan Portfolio & Repayment Risk Analytics/
│
├── data/
│   ├── customers.csv
│   ├── loans.csv
│   ├── repayments.csv
│   └── collections.csv
│
├── pipeline/
│   ├── Bronze_layer.py
│   ├── Silver_layer.py
│   └── Gold_Layer.py
│
├── docs/
│   └── Source_data_profiling_loan.ipynb
│
├── validation/
│   └── banking_validation.sql.ipynb
│
├── dashboard/
│   └── Loan Portfolio and Repayment Analytics Dashboard.pdf
│
└── screenshots/
    ├── loan_bronze_01.png
    ├── loan_silver_02.png
    ├── loan_full_pipeline.png
    ├── orchestration_or_workflow.png
    ├── portfolio_overview_page1.png
    ├── repayment_performance_page2.png
    └── overdue_risk_and_collections-page3.png
```

## How to run the project

The project is designed to run in a Databricks workspace with the required permissions for Unity Catalog, Volumes, Lakeflow Spark Declarative Pipelines, Workflows and AI/BI Dashboards.

### Step 1 – Prepare the Databricks environment

Create the catalog, schemas and landing Volume:

```sql
CREATE CATALOG IF NOT EXISTS banking;

CREATE SCHEMA IF NOT EXISTS banking.default;

CREATE SCHEMA IF NOT EXISTS banking.banking_schema;

CREATE VOLUME IF NOT EXISTS banking.banking_schema.landing;
```

Upload the four CSV files from the `data/` folder into:

```text
/Volumes/banking/banking_schema/landing/
```

### Step 2 – Profile the source data

Run `docs/Source_data_profiling_loan.ipynb` to inspect the files, row counts, schemas, sample records and missing values before processing.

### Step 3 – Configure and run the Lakeflow pipeline

Use the Python definitions in the `pipeline/` folder:

- `Bronze_layer.py`
- `Silver_layer.py`
- `Gold_Layer.py`

Add the source definitions to the Lakeflow Spark Declarative Pipelines configuration in Databricks and set:

- **Target catalog:** `banking`
- **Target schema:** `default`
- **Source path:** `/Volumes/banking/banking_schema/landing/`

Run the pipeline and confirm that the Bronze, Silver and Gold datasets are created.

### Step 4 – Validate the output

Run `validation/banking_validation.sql.ipynb` to check the output tables and record counts. Review rejected records and confirm the Bronze-to-Silver reconciliation.

### Step 5 – Run the workflow

Create or run the Databricks Workflow `banking_analytics_workflow`. Configure the validation task to run after the pipeline task succeeds.

### Step 6 – Review the dashboard

Open the Databricks AI/BI Dashboard and connect the four Gold tables to the relevant dashboard pages and visualisations.

> **Note:** The report date in the overdue aging logic is set to `2026-06-30` to match the supplied dataset. Update it when processing a newer reporting period. The Silver date parsing expects `yyyy-MM-dd`.

---

## Tools and technologies

- **Databricks** – Unified platform for data engineering and analytics.
- **PySpark** – Data ingestion, transformation, validation and aggregation.
- **Delta Lake** – Storage format for the pipeline tables.
- **Auto Loader** – Incremental file ingestion from the landing Volume.
- **Lakeflow Spark Declarative Pipelines** – Declarative pipeline definitions and dependency management.
- **Databricks Workflows** – Pipeline orchestration and validation task execution.
- **Databricks AI/BI Dashboard** – Visual reporting and business insights.
- **Python / SQL** – Supporting implementation and validation.

## What I learned

While working on this project, I got practical experience with how a data engineering workflow is structured from raw files to business reporting. I strengthened my understanding of:

- Building a multi-layer Medallion data architecture.
- Ingesting CSV files with Auto Loader.
- Using PySpark for data cleaning, safe type conversion and validation.
- Handling duplicates and separating valid and rejected records.
- Creating aggregated Gold tables for business reporting.
- Understanding table dependencies in Lakeflow SDP.
- Orchestrating pipeline execution with Databricks Workflows.
- Connecting curated data to an AI/BI Dashboard.
- Reconciling records and checking whether the reported metrics match the processed data.

## Project scope and assumptions

To keep the project focused, I worked with a file-based batch pipeline and synthetic data. This project does **not** implement credit scoring, loan approval models, machine learning/default prediction, real-time payment tracking, Kafka streaming, complex change data capture or regulatory provisioning calculations.

The overdue analysis uses unpaid EMI amounts because the supplied dataset does not include outstanding loan principal. The report date is fixed at 30 June 2026, and the source date format is expected to be `yyyy-MM-dd`.

---

## Final workflow

```text
4 CSV Source Files
        │
        ▼
Bronze – Raw Ingestion with Auto Loader
        │
        ▼
Silver – Cleaning, Validation & Rejected Records
        │
        ▼
Gold – Loan Portfolio & Repayment Risk Analytics
        │
        ▼
Lakeflow Spark Declarative Pipelines
        │
        ▼
Databricks Workflows
        │
        ▼
Databricks AI/BI Dashboard
```

## Closing note

This project helped me understand how separate banking datasets can be transformed into reliable and useful business information through a structured data engineering pipeline. I focused on building each layer clearly, validating the data instead of blindly trusting it, and presenting the final results in a dashboard that makes the key risk areas easier to identify.

**Thanks for taking the time to explore my project!**
