# QUICKCART – SETUP INSTRUCTIONS

## Project Environment Setup Guide

This document explains how to prepare the development environment and run the QuickCart data processing project.

---

## 1. Prerequisites

Install the following software before running the project.

| Software | Purpose |
|---|---|
| Python | Execute Python and PySpark code |
| Java JDK | Required by Apache Spark |
| Apache Spark / PySpark | Distributed data processing |
| Visual Studio Code | Development environment |
| Git | Version control |
| Power BI Desktop | Dashboard development |
| SQL environment | SQL validation and queries |

## 2. Verify Python Installation

Open Command Prompt or the VS Code terminal.

Run:

```bash
python --version
```

Verify that Python is available.

## 3. Verify Java Installation

Run:

```bash
java -version
```

Java must be installed and available through the system PATH.

## 4. Clone the GitHub Repository

Open a terminal and run:

```bash
git clone https://github.com/TwinkleMes/QuickCart_Large_Scale_Data_Processing_PySpark.git
```

Navigate into the project directory:

```bash
cd QuickCart_Large_Scale_Data_Processing_PySpark
```

If the repository URL changes, use the actual GitHub repository URL.

## 5. Open the Project in VS Code

Run:

```bash
code .
```

Alternatively:

1. Open Visual Studio Code.
2. Select File.
3. Select Open Folder.
4. Choose the QuickCart project folder.

## 6. Create a Python Virtual Environment

Run:

```bash
python -m venv venv
```

Activate the environment on Windows Command Prompt:

```bash
venv\Scripts\activate
```

Activate the environment in PowerShell:

```powershell
.\venv\Scripts\Activate.ps1
```

After activation, the terminal should display the virtual environment name.

## 7. Install Project Dependencies

Upgrade pip:

```bash
python -m pip install --upgrade pip
```

Install the project requirements:

```bash
pip install -r requirements.txt
```

The requirements file should contain the dependencies used by the implementation.

Example dependencies:

```text
pyspark==4.2.0
pandas
numpy
pyyaml
```

Use the versions tested by the team when finalizing the environment.

## 8. Verify PySpark Installation

Run:

```bash
python -c "import pyspark; print(pyspark.__version__)"
```

To verify SparkSession creation, run:

```bash
python -c "from pyspark.sql import SparkSession; spark = SparkSession.builder.appName('QuickCartTest').master('local[*]').getOrCreate(); print(spark.version); spark.stop()"
```

If SparkSession starts successfully, the local Spark environment is working.

## 9. Verify Project Dataset Structure

The raw datasets should be organized as follows:

```text
data/
└── raw/
    ├── batch_01/
    │   ├── orders.csv
    │   ├── customers.csv
    │   ├── products.csv
    │   ├── payments.csv
    │   └── deliveries.csv
    │
    └── batch_02/
        ├── orders.csv
        ├── customers.csv
        ├── products.csv
        ├── payments.csv
        └── deliveries.csv
```

Check that all required CSV files are present before running ingestion.

## 10. Configure Project Paths

Open:

```text
config/config.yaml
```

The configuration should define the raw data locations, output locations, batch names and other project settings.

Example:

```yaml
project:
  name: QuickCart
  environment: local

spark:
  app_name: QuickCartDataPipeline
  master: local[*]

paths:
  raw_data: data/raw
  output_data: outputs
  logs: logs

batches:
  - batch_01
  - batch_02
```

Ensure that the paths match the actual project folder structure.

## 11. Run the Data Processing Pipeline

From the project root directory, execute:

```bash
python src/main.py
```

The main script should coordinate the configured ingestion, cleaning, integration, analytics and storage steps.

If the project uses separate scripts or notebook execution, follow the execution order documented in `docs/execution_guide.md`.

## 12. Expected Output Structure

After successful execution, the output folders should contain the generated datasets.

```text
outputs/
├── cleaned/
│   ├── orders/
│   ├── customers/
│   ├── products/
│   ├── payments/
│   └── deliveries/
│
├── rejected/
│   ├── invalid_records/
│   ├── duplicate_records/
│   ├── unmatched_records/
│   └── quality_issues/
│
├── curated/
│   ├── integrated_orders/
│   ├── daily_sales/
│   ├── monthly_sales/
│   ├── category_performance/
│   ├── channel_performance/
│   ├── top_products/
│   ├── top_customers/
│   ├── customer_lifetime_spend/
│   ├── payment_summary/
│   └── delivery_summary/
│
└── parquet/
    └── sales_by_month/
```

These folders are expected output locations. They will be populated when the corresponding pipeline stages execute successfully.

## 13. SQL Validation Setup

Open the SQL environment selected by the team.

Use the scripts available in:

```text
sql/
```

Execute the scripts in the documented order.

The SQL validation process should check:

- Duplicate records
- Missing values
- Unmatched records
- Revenue calculations
- Category-wise revenue
- Record reconciliation

Ensure the SQL source tables or curated outputs are available before executing the queries.

## 14. Power BI Setup

1. Install and open Power BI Desktop.
2. Select Get Data.
3. Choose the appropriate source format.
4. Connect to the curated output datasets.
5. Load the required analytical tables.
6. Verify data types and relationships.
7. Create the revenue overview.
8. Add top product and customer visuals.
9. Add payment and delivery visuals.
10. Save the dashboard as a `.pbix` file.

Use the actual curated output paths generated by the project.

## 15. GitHub Version Control

Check the current changes:

```bash
git status
```

Add project files:

```bash
git add .
```

Commit the changes:

```bash
git commit -m "Complete QuickCart data engineering implementation"
```

Push the changes:

```bash
git push
```

Use the correct branch and repository permissions.

## 16. Troubleshooting

### Issue 1: Python is not recognized

Check whether Python is installed and added to the system PATH.

### Issue 2: Java is not recognized

Check Java installation and the JAVA_HOME and PATH environment variables.

### Issue 3: PySpark installation error

Verify the Python version, PySpark version and dependency compatibility.

### Issue 4: SparkSession fails to start

Check Java availability, Spark configuration and the terminal error message.

### Issue 5: CSV file not found

Verify the working directory and configured file paths.

### Issue 6: Memory error

Reduce local processing size or partitions for testing, and review memory-intensive transformations.

### Issue 7: Power BI cannot locate output files

Verify that the Parquet or other curated output files have been generated and that the selected paths are correct.

## 17. Final Verification Checklist

- [ ] Python installed
- [ ] Java installed
- [ ] VS Code installed
- [ ] Git installed
- [ ] Virtual environment created
- [ ] Dependencies installed
- [ ] PySpark import verified
- [ ] SparkSession tested
- [ ] All five source datasets available
- [ ] Batch 1 and Batch 2 folders verified
- [ ] Configuration paths checked
- [ ] Main pipeline executed
- [ ] Clean and rejected outputs checked
- [ ] Curated outputs checked
- [ ] Parquet files verified
- [ ] SQL validation completed
- [ ] Power BI dashboard connected
- [ ] GitHub changes committed and pushed

---

**Project:** QuickCart – Large-Scale Data Processing Using PySpark

**Development Environment:** VS Code

**Processing Technology:** Apache Spark / PySpark

**Validation:** SQL

**Visualization:** Power BI
