# QUICKCART – INDIVIDUAL CONTRIBUTIONS

## Team Project Responsibilities

**Project:** QuickCart – End-to-End Data Engineering, SQL Validation & Power BI Analytics

This document describes the responsibilities assigned to each team member during project development.

---

## 1. Twinkle – PySpark Data Ingestion and Data Cleaning

**Development Environment:** VS Code

### Responsibilities

- Load all five CSV datasets using PySpark.
- Create and configure SparkSession.
- Define explicit schemas for orders, customers, products, payments and deliveries.
- Inspect data types, column names and row counts.
- Identify missing and null values.
- Detect duplicate records.
- Validate quantities, prices and discounts.
- Identify malformed dates and invalid records.
- Separate clean and rejected datasets.
- Record rejection reasons for invalid records.

### Expected Deliverables

- SparkSession implementation
- Schema definition files
- Data ingestion scripts
- Data quality validation scripts
- Cleaned datasets
- Rejected datasets
- Ingestion and data quality documentation

---

## 2. Kaviya – Data Integration and Advanced Analytics

**Development Environment:** VS Code

### Responsibilities

- Integrate orders, customers, products, payments and deliveries.
- Perform appropriate joins using business keys.
- Handle unmatched records.
- Check join cardinality and prevent unintended row multiplication.
- Calculate gross amount, discount and net sales.
- Perform daily and monthly revenue aggregations.
- Implement PySpark Window functions.
- Identify the top 10 products.
- Identify the top 10 customers.
- Calculate customer lifetime spend.
- Identify repeat customers.
- Prepare analytical outputs for downstream reporting.

### Expected Deliverables

- Data integration scripts
- Join validation logic
- Sales calculation scripts
- Business analytics scripts
- Window function implementations
- Curated analytical datasets
- Integration and analytics documentation

---

## 3. Trisha – SQL Validation and Business Queries

**Development Environment:** SQL

### Responsibilities

- Create SQL tables or query the curated project outputs.
- Write duplicate detection queries.
- Validate missing records.
- Identify unmatched records.
- Calculate revenue by date.
- Calculate revenue by product category.
- Verify PySpark results using SQL.
- Perform reconciliation checks.
- Organize SQL scripts.
- Capture screenshots of executed SQL queries and their results.

### Expected Deliverables

- SQL table definitions where required
- Duplicate detection queries
- Missing and unmatched record queries
- Revenue analysis queries
- PySpark and SQL comparison queries
- SQL validation documentation
- SQL execution screenshots

---

## 4. Pujitha – Power BI Dashboard and Documentation

**Development Environment:** Power BI and Documentation Tools

### Responsibilities

- Connect Power BI to curated project outputs.
- Import the required analytical datasets.
- Prepare the semantic model and relationships.
- Create a revenue overview dashboard.
- Visualize top-performing products.
- Visualize top customers.
- Create payment analysis visuals.
- Create delivery analysis visuals.
- Prepare the project architecture diagram.
- Compile the final project report.
- Prepare the GitHub README.
- Organize project documentation.

### Expected Deliverables

- Power BI semantic model
- Revenue dashboard
- Product and customer visuals
- Payment and delivery visuals
- Architecture diagram
- Final project report
- GitHub README
- Project documentation

---

## 5. Team Collaboration

All team members are responsible for:

- Maintaining their assigned project files.
- Using Git and GitHub for version control.
- Communicating integration requirements.
- Reviewing shared outputs.
- Supporting project testing.
- Participating in the final demonstration.
- Explaining their individual implementation and contribution.

## 6. Responsibility Summary

| Member | Primary Responsibility | Main Tools |
|---|---|---|
| Twinkle | Data ingestion and cleaning | Python, PySpark, VS Code |
| Kaviya | Integration and advanced analytics | Python, PySpark, VS Code |
| Trisha | SQL validation and business queries | SQL |
| Pujitha | Power BI and documentation | Power BI, Markdown |

## 7. Contribution Verification

Individual contributions should be supported by actual project evidence, including:

- GitHub commits
- Source code files
- SQL query files
- Power BI dashboard files
- Documentation files
- Screenshots of completed work

The final contribution record should reflect the work actually completed by each member.
