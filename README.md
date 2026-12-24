
# 🛒 QuickCart – PySpark Data Engineering & Analytics Project

## 📌 Project Overview

QuickCart is a data engineering and analytics project developed as part of a team hackathon.

The project uses **Python, PySpark, MySQL Workbench, and Power BI** to process, clean, validate, analyze, and visualize e-commerce data.

The main objective is to transform raw e-commerce datasets into meaningful business insights through distributed data processing, SQL analysis, and interactive dashboards.

---

## 🎯 Project Objectives

- Ingest multiple e-commerce CSV datasets.
- Clean and validate raw data.
- Identify missing values, duplicates, and invalid records.
- Perform data joins across multiple datasets.
- Analyze sales, customers, products, and orders.
- Implement PySpark window functions.
- Process incremental datasets.
- Demonstrate performance optimization techniques.
- Perform SQL validation and business analysis.
- Build an interactive Power BI dashboard.

---

## 🛠️ Technologies Used

| Technology | Purpose |
|---|---|
| Python | Programming language |
| PySpark | Big data processing |
| Pandas | Supporting data handling |
| MySQL Workbench | SQL validation and business queries |
| Power BI | Data visualization and dashboard |
| VS Code | Development environment |
| Git & GitHub | Version control and collaboration |

---

## 📂 Project Structure

```text
QuickCart-PySpark-Hackathon/
│
├── data/
│   ├── raw/
│   ├── batch1/
│   ├── batch2/
│   ├── cleaned/
│   ├── rejected/
│   └── incremental/
│
├── src/
│   ├── 01_ingestion.py
│   ├── 02_data_cleaning.py
│   ├── 03_data_validation.py
│   ├── 04_data_joins.py
│   ├── 05_sales_analytics.py
│   ├── 06_window_functions.py
│   ├── 07_incremental_processing.py
│   └── 08_performance_optimization.py
│
├── notebooks/
│   ├── data_exploration.ipynb
│   ├── pyspark_analysis.ipynb
│   └── performance_testing.ipynb
│
├── sql/
│   ├── validation_queries.sql
│   └── business_queries.sql
│
├── output/
│   ├── parquet/
│   ├── reports/
│   └── quality_reports/
│
├── screenshots/
│   ├── data_cleaning/
│   ├── joins_and_analytics/
│   ├── sql_validation/
│   ├── power_bi_dashboard/
│   ├── performance_testing/
│   └── troubleshooting/
│
├── architecture/
│   ├── architecture_diagram.png
│   └── workflow_diagram.png
│
├── dashboard/
│   └── QuickCart_Dashboard.pbix
│
├── testing/
│   ├── test_data_quality.py
│   ├── test_joins.py
│   ├── test_aggregations.py
│   └── test_results.md
│
├── troubleshooting/
│   ├── issue1_data_skew.md
│   ├── issue2_small_files.md
│   └── issue3_join_multiplication.md
│
├── docs/
│   ├── final_report.md
│   ├── individual_contributions.md
│   ├── demo_script.md
│   └── setup_instructions.md
│
├── README.md
└── requirements.txt
```

---

## 📊 Dataset Description

The project uses five main e-commerce datasets:

| Dataset | Description |
|---|---|
| Customers | Customer details and segments |
| Orders | Order transactions and sales |
| Products | Product names, categories, and prices |
| Payments | Payment information and status |
| Deliveries | Delivery details and status |

### Batch Processing

- **Batch 1:** Initial e-commerce dataset.
- **Batch 2:** Additional customer, order, payment, and delivery records.
- **Incremental Processing:** Combines new records with existing data while handling schema differences and duplicate records.

The product master dataset from Batch 1 is reused during incremental processing.

---

## ⚙️ Project Workflow

```text
             RAW CSV DATASETS
                    |
                    v
              DATA INGESTION
                    |
                    v
              DATA CLEANING
                    |
                    v
             DATA VALIDATION
                    |
             +------+------+
             |             |
             v             v
        CLEANED DATA   REJECTED DATA
             |
             v
           DATA JOINS
             |
             v
        SALES ANALYTICS
             |
             v
       WINDOW FUNCTIONS
             |
             v
    INCREMENTAL PROCESSING
             |
             v
    PERFORMANCE OPTIMIZATION
             |
             v
       MYSQL VALIDATION
             |
             v
       BUSINESS ANALYSIS
             |
             v
       POWER BI DASHBOARD
             |
             v
          FINAL REPORT
```

---

## 🔍 Implementation Modules

### 1. Data Ingestion
- Reads multiple CSV datasets.
- Loads customer, order, product, payment, and delivery data.

### 2. Data Cleaning
- Handles missing values.
- Removes duplicate records where applicable.
- Standardizes data for further processing.

### 3. Data Validation
- Checks primary key uniqueness.
- Identifies null values.
- Checks invalid numeric values.
- Generates data quality reports.
- Separates rejected records.

### 4. Data Joins
- Joins customers and orders.
- Joins orders and products.
- Integrates payment and delivery information.
- Creates a consolidated dataset for analytics.

### 5. Sales Analytics
Generates:
- Daily sales.
- Monthly sales.
- Category-wise sales.
- Channel-wise sales.
- Customer lifetime spending.

### 6. Window Functions
Implements:
- Top products by category.
- Top customers by city.
- Running daily revenue.
- Latest order per customer.

### 7. Incremental Processing
- Processes Batch 2 data.
- Handles differences in column structure.
- Uses schema-aware union operations.
- Handles duplicate records.
- Produces updated incremental datasets.

### 8. Performance Optimization
Demonstrates:
- Broadcast joins.
- Data caching.
- Adaptive Query Execution.
- Execution time comparison.

Performance results are documented in `output/reports/performance_report.txt`.

### 9. SQL Validation
Uses MySQL Workbench to:
- Check record counts.
- Identify duplicate IDs.
- Check null primary keys.
- Identify invalid records.
- Validate relationships between tables.

### 10. Business Analysis
Uses SQL queries to analyze:
- Total revenue.
- Total orders.
- Top-selling products.
- Category-wise sales.
- City-wise sales.
- Customer spending.
- Payment and delivery status.

### 11. Power BI Dashboard
Provides business-focused visualization of sales, customers, products, and order performance.

---

## 📈 Generated Outputs

The project generates the following analytical reports:

| Report | Description |
|---|---|
| daily_sales.csv | Daily sales analysis |
| monthly_sales.csv | Monthly sales analysis |
| category_sales.csv | Category-wise sales |
| channel_sales.csv | Channel-wise sales |
| customer_lifetime_spend.csv | Customer spending |
| top_products_by_category.csv | Top products by category |
| top_customers_by_city.csv | Top customers by city |
| running_daily_revenue.csv | Running revenue |
| latest_customer_orders.csv | Latest customer orders |
| quickcart_joined.csv | Consolidated joined dataset |
| performance_report.txt | Performance comparison |

Data quality results are available in:

`output/quality_reports/data_quality_report.csv`

---

## 👥 Team Members and Contributions

| Member | Responsibility |
|---|---|
| Twinkle | Data ingestion, cleaning, and validation |
| Kaviya | Data joins, sales analytics, window functions, incremental processing, and performance optimization |
| Trisha | SQL validation and business analysis |
| Pujitha | Power BI dashboard and documentation |

All members collaborate through the shared GitHub repository.

---

## 💻 Installation and Setup

### Prerequisites

- Python 3.10
- Java compatible with the installed PySpark version
- MySQL Workbench
- Power BI Desktop
- Visual Studio Code
- Git

### Step 1: Clone the Repository

```bash
git clone https://github.com/kaviya625/QuickCart-PySpark-Hackathon.git
```

### Step 2: Navigate to the Project

```bash
cd QuickCart-PySpark-Hackathon
```

### Step 3: Install Dependencies

```bash
python -m pip install -r requirements.txt
```

### Step 4: Run PySpark Modules

Run the scripts in the appropriate workflow order:

```bash
python src/01_ingestion.py
python src/02_data_cleaning.py
python src/03_data_validation.py
python src/04_data_joins.py
python src/05_sales_analytics.py
python src/06_window_functions.py
python src/07_incremental_processing.py
python src/08_performance_optimization.py
```

Ensure the required input datasets are present in the expected folders before running each script.

### Step 5: SQL Analysis

1. Import the CSV datasets into MySQL Workbench.
2. Create and select the `quickcart` database.
3. Execute `sql/validation_queries.sql`.
4. Execute `sql/business_queries.sql`.

### Step 6: Power BI

Open the dashboard file:

`dashboard/QuickCart_Dashboard.pbix`

Configure data source paths if required.

---

## 🧪 Testing

The project includes testing scripts for:

- Data quality.
- Data joins.
- Aggregations.

Test files are available in the `testing/` folder.

---

## 🚀 Expected Outcomes

- Cleaned and validated e-commerce datasets.
- Consolidated joined dataset.
- Sales and customer analytics reports.
- Incremental data processing outputs.
- Performance testing results.
- SQL validation and business insights.
- Interactive Power BI dashboard.

---

## 🔮 Future Enhancements

- Automate scheduled batch processing.
- Integrate real-time streaming data.
- Use cloud-based data storage.
- Implement advanced predictive analytics.
- Improve large-scale distributed processing.
- Deploy dashboards for business users.

---

## 📌 Conclusion

QuickCart demonstrates an end-to-end e-commerce data engineering and analytics workflow using PySpark, Python, MySQL, and Power BI.

The project transforms raw transactional data into structured datasets and business insights through data cleaning, validation, joining, analytics, incremental processing, and visualization.

---

## 🔗 GitHub Repository

https://github.com/kaviya625/QuickCart-PySpark-Hackathon

**Developed as part of the QuickCart PySpark Hackathon.**
