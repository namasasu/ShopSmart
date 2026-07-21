# ShopSmart Data Pipeline

## Overview

The ShopSmart Data Pipeline is a production-grade Databricks Lakeflow Spark Declarative Pipeline (SDP) that unifies retail data from multiple source systems into a curated data lakehouse. The pipeline implements the Medallion Architecture (Bronze → Silver → Gold) to progressively transform raw data into analytics-ready datasets and ML features.

**Pipeline ID:** `4a194eed-eb44-426d-9c9d-b2fc2ef9f1b0`  
**Catalog:** `workspace` / `shopsmart`  
**Runtime:** Serverless with Photon acceleration  
**Orchestration:** Lakeflow triggered updates

## Architecture

```
Bronze Layer (Raw Data)          Silver Layer (Cleaned)           Gold Layer (Analytics & ML)
├── SAP ERP                      ├── customers                    ├── customer_features
│   ├── customers_sap_raw        ├── products                     ├── product_affinity
│   ├── pos_transactions_raw     ├── transactions                 ├── product_performance
│   └── materials_master_raw     └── loyalty_transactions         ├── sales_daily_agg
├── E-Commerce (MySQL)                                            └── transaction_fraud_features
│   ├── ecom_customers_raw
│   └── ecom_orders_raw
└── Loyalty SaaS (Fivetran)
    └── loyalty_members_raw
```

### Data Flow

1. **Bronze Layer**: Raw data ingestion from source systems via CDC (Qlik Replicate) and batch snapshots (Fivetran)
2. **Silver Layer**: Unified, cleansed, and conformed dimensions and facts with SCD Type 2 history tracking
3. **Gold Layer**: Business-level aggregations and ML feature engineering for analytics and data science

## Data Sources

| Source System | Integration Method | Tables | Update Frequency |
|---------------|-------------------|--------|------------------|
| SAP ERP | Qlik Replicate CDC | Customers, POS Transactions, Materials Master | Real-time CDC |
| E-Commerce (MySQL) | Qlik Replicate CDC | Customers, Orders | Real-time CDC |
| Xtreme Loyalty SaaS | Fivetran | Loyalty Members | Daily snapshot |

## Pipeline Structure

```
shopsmart_data_pipeline_ed4d33d8/
├── README.md                          # This file
├── transformations/                   # Pipeline source code
│   ├── bronze/                        # Raw data ingestion (7 tables)
│   │   ├── sap_customers.py
│   │   ├── sap_pos_transactions.py
│   │   ├── sap_materials_master.py
│   │   ├── ecom_customers.py
│   │   ├── ecom_orders.py
│   │   └── loyalty_members.py
│   ├── silver/                        # Unified and cleansed (4 tables)
│   │   ├── customers.py               # SCD Type 2 customer master
│   │   ├── products.py
│   │   ├── transactions.py            # Unified POS + E-commerce
│   │   └── loyalty_transactions.py
│   └── gold/                          # Analytics and ML features (5 tables)
│       ├── customer_features.py       # RFM and churn features
│       ├── product_affinity.py        # Recommendation features
│       ├── product_performance.py     # Sales analytics
│       ├── sales_daily_agg.py         # Daily aggregates
│       └── transaction_fraud_features.py
└── docs/                              # Documentation
    ├── ANALYST_ONBOARDING_CHECKLIST.md
    ├── DATA_ANALYST_OBJECTIVES_TOGAF.md
    └── DATA_ENGINEER_ONBOARDING_CHECKLIST.md
```

## Datasets

### Bronze Layer (Raw Ingestion)

| Dataset | Description | Source | Type |
|---------|-------------|--------|------|
| `customers_sap_raw` | Raw customer master data | SAP ERP via Qlik Replicate | Materialized View |
| `ecom_customers_raw` | Raw e-commerce customers | MySQL via Qlik Replicate | Materialized View |
| `ecom_orders_raw` | Raw e-commerce orders | MySQL via Qlik Replicate | Materialized View |
| `loyalty_members_raw` | Raw loyalty member data | Xtreme Loyalty via Fivetran | Materialized View |
| `materials_master_raw` | Raw product/materials master | SAP ERP daily snapshot | Materialized View |
| `pos_transactions_raw` | Raw POS transactions | SAP ERP via Qlik Replicate | Materialized View |

### Silver Layer (Cleansed & Unified)

| Dataset | Description | Features | Type |
|---------|-------------|----------|------|
| `customers` | Unified customer master | SCD Type 2 history tracking | Materialized View |
| `products` | Cleansed product master | From SAP materials master | Materialized View |
| `transactions` | Unified transactions | POS + E-commerce combined | Materialized View |
| `loyalty_transactions` | Loyalty member transactions | Points calculation, tier enrichment | Materialized View |

### Gold Layer (Analytics & ML)

| Dataset | Description | Use Case | Type |
|---------|-------------|----------|------|
| `customer_features` | Customer RFM features | Churn prediction, CLV modeling | Materialized View |
| `product_affinity` | Product co-purchase patterns | Recommendation models | Materialized View |
| `product_performance` | Product-level sales metrics | Sales analytics | Materialized View |
| `sales_daily_agg` | Daily sales aggregations | Business reporting, dashboards | Materialized View |
| `transaction_fraud_features` | Transaction features | Fraud detection models | Materialized View |

## Technical Specifications

**Framework:** Databricks Lakeflow Spark Declarative Pipelines (SDP)  
**Language:** Python (PySpark)  
**Compute:** Serverless with Photon acceleration  
**Publishing Mode:** Default (Unity Catalog)  
**Development Mode:** Production  
**Channel:** CURRENT (latest DBR)

### Key Features

* **Data Quality:** Expectations-based validation on all silver and gold datasets
* **SCD Type 2:** Customer dimension tracks historical changes with validity timestamps
* **Incremental Processing:** Materialized views with automatic refresh optimization
* **Serverless:** Auto-scaling compute with Photon for optimal performance and cost

## Usage

### Running the Pipeline

**Via Databricks UI:**
1. Navigate to the pipeline page (click pipeline name above)
2. Click "Start" to run the full pipeline
3. Or click "Refresh Selected" to run specific datasets
4. Monitor progress in the update history panel

### Querying Data

All datasets are published to Unity Catalog and can be queried via SQL or PySpark:

```sql
-- Silver layer: Customer master with SCD Type 2 history
SELECT * FROM shopsmart.silver.customers
WHERE is_current = true;

-- Gold layer: ML features for churn prediction
SELECT 
  member_id,
  recency_days,
  rfm_score,
  value_segment,
  is_at_risk
FROM workspace.default.customer_features
WHERE is_at_risk = true;

-- Gold layer: Daily sales aggregations
SELECT 
  sales_date,
  channel,
  SUM(total_sales_amount) as revenue
FROM shopsmart.gold.sales_daily_agg
GROUP BY sales_date, channel
ORDER BY sales_date DESC;
```

```python
# PySpark
from pyspark.sql import SparkSession

# Read gold layer features
customer_features = spark.read.table("workspace.default.customer_features")

# Filter at-risk customers
at_risk = customer_features.filter("is_at_risk = true")
at_risk.display()
```

## Development Workflow

### Making Changes

1. **Edit transformation code** in the `transformations/` directory
2. **Run a dry run** to validate syntax and dependencies
3. **Test with selective refresh** on affected datasets
4. **Monitor data quality** via expectation metrics
5. **Commit changes** to version control

### Adding New Datasets

1. Create a new `.py` file in the appropriate layer (`bronze/`, `silver/`, or `gold/`)
2. Use `@dp.materialized_view()` decorator for batch datasets
3. Add data quality expectations with `@dp.expect_all()`
4. Reference upstream datasets via `spark.read.table()`
5. Run the pipeline to materialize the new dataset

**Example:**
```python
from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(
    name="my_new_dataset",
    comment="Description of the dataset",
    table_properties={"quality": "gold", "domain": "analytics"}
)
@dp.expect_all({
    "valid_id": "id IS NOT NULL",
    "positive_amount": "amount > 0"
})
def my_new_dataset():
    source_data = spark.read.table("shopsmart.silver.source_table")
    return source_data.filter(F.col("is_active") == True)
```

### Best Practices

* ✅ Follow the Medallion Architecture: Bronze → Silver → Gold
* ✅ Add data quality expectations on all silver and gold datasets
* ✅ Use descriptive dataset names and comments
* ✅ Avoid `.collect()` or eager operations in dataset definitions
* ✅ Use window functions instead of aggregations that require `.collect()`
* ✅ Test changes with selective refresh before full pipeline runs
* ✅ Document complex transformations with inline comments

## Data Quality & Monitoring

### Expectations

All silver and gold datasets include data quality expectations:

* **valid_member**: `member_id IS NOT NULL`
* **positive_transactions**: `total_transactions > 0`
* **valid_dates**: Date range validations
* **referential_integrity**: Foreign key checks

Expectations are logged but do not fail the pipeline by default. Monitor violation metrics in the pipeline UI.

### Monitoring Checklist

- [ ] Check latest update status in pipeline UI
- [ ] Review expectation violation metrics
- [ ] Validate row counts against source systems
- [ ] Verify SCD Type 2 history is updating correctly
- [ ] Monitor pipeline runtime trends

## Troubleshooting

### Common Issues

**Issue: Pipeline fails with "UNRESOLVED_COLUMN" error**
* Check that upstream datasets exist and have the expected schema
* Verify column names match exactly (case-sensitive)
* Run upstream datasets first if dependencies are not materialized

**Issue: Slow pipeline execution**
* Consider liquid clustering on frequently filtered columns
* Review Photon acceleration settings (enabled by default)
* Check for `.collect()` or eager operations in dataset code

**Issue: Data quality violations**
* Review expectation metrics in the pipeline UI
* Query the source data to identify root cause
* Adjust expectations or fix upstream data quality issues

## Support & Contact

**Pipeline Owner:** tatendanamasasu514@gmail.com  
**Documentation:** See `/docs` folder for onboarding checklists

## References

* [Databricks Lakeflow Spark Declarative Pipelines Documentation](https://docs.databricks.com/delta-live-tables/index.html)
* [Medallion Architecture Best Practices](https://www.databricks.com/glossary/medallion-architecture)
* [Unity Catalog Documentation](https://docs.databricks.com/data-governance/unity-catalog/index.html)

---

**Last Updated:** July 21, 2026  
**Version:** 1.0.0
