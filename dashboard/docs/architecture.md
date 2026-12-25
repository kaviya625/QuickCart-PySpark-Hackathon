flowchart TB
  SRC["1. Source CSVs: orders, customers, products, payments, deliveries<br/>batch1 Jan-Sep and batch2 Oct 2026"]
  SRC --> ING["2. PySpark ingestion"]
  ING --> DQ["3. Data quality: parse dates, validate, remove duplicates"]
  DQ -->|failed rows + reason| REJ[(rejected_orders)]
  DQ -->|clean rows| INT["4. Integration: broadcast joins to masters; payments and deliveries reduced to one row per order"]
  INT --> CUR[("5. Curated Parquet (star schema): 3 facts, 3 dimensions")]
  CUR --> VAL["6. Validation: reconciliation and join checks"]
  CUR --> PBI["7. Power BI semantic model (import)"]
  REJ --> PBI
  PBI --> R1[Revenue Overview]
  PBI --> R2[Top Products and Customers]
  PBI --> R3[Payments and Delivery]
