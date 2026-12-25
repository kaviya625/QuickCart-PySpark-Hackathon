# QuickCart: PySpark Analytics Pipeline and Power BI Dashboard

QuickCart is a multi-channel e-commerce company. This project turns its order, customer, product,
payment and delivery CSVs into curated Parquet tables and a Power BI dashboard.
All data is synthetic (seed 42).

## Architecture
```mermaid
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
```

## Repository layout
| Path | Contents |
|---|---|
| `src/build_bi_tables.py` | PySpark job: CSV to curated star schema, with validation |
| `src/make_pbip.py` | Generates the Power BI project |
| `src/make_previews.py` | Static previews of the dashboard pages |
| `powerbi/QuickCart.pbip` | Power BI project (open this) |
| `curated/bi/` | Parquet tables that Power BI reads |
| `curated/bi_report.json` | Metrics and reconciliation counts |
| `docs/` | Architecture diagram, previews, project report |

## Run
Needs Python 3.10+, Java 17+ and Power BI Desktop (Windows).
```
pip install pyspark matplotlib
python src/build_bi_tables.py --data <folder containing batch1 and batch2> --out curated
```
The job overwrites its output, so rerunning it does not duplicate rows.

## Open the dashboard
1. In Power BI Desktop, under File > Options > Preview features, enable **Power BI Project (.pbip)**, **TMDL** and **PBIR** if they are listed. Restart.
2. Open `powerbi/QuickCart.pbip`.
3. Transform data > Edit parameters > set **DataFolder** to the full path of `curated\bi`.
4. Click **Refresh**.

## Dashboard pages
| Page | Shows |
|---|---|
| Revenue Overview | Net sales, orders, AOV, discount, monthly and running revenue, channel, category, city |
| Top Products and Customers | Top 10 products (category slicer), top 10 customers (city slicer), orders, spend, latest order |
| Payments and Delivery | Payment status and method, delivery status, delivery days, rejected rows |

![Revenue preview](docs/preview_revenue.png)
![Products and customers preview](docs/preview_products_customers.png)
![Payments and delivery preview](docs/preview_payments_delivery.png)

*These images are drawn from the same curated data with Python. They are not Power BI screenshots.*

## Headline results
- Net sales ₹54.07 Cr across 57,394 orders (Jan to Oct 2026)
- 131,500 source rows = 126,820 accepted + 4,680 rejected
- Payment success 89.7% of orders, delivered 84.4%, average 4.00 delivery days

## Data rules
- Net sales = quantity × unit_price − discount.
- Order-line key is (order_id, product_id). Exact copies keep one row; conflicting versions are all quarantined.
- A unit price above 10× list price is quarantined as suspect.
- An order counts as SUCCESS if any payment succeeded, so retries and split payments count once.
- Duplicate customer or product IDs keep one row (latest batch first).

## Contribution
**Pujitha: Power BI dashboard and documentation** (curated Power BI tables, revenue dashboard, top products and customers,
payment and delivery visuals, architecture diagram, project report, README).
