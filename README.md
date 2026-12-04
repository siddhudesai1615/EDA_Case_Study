# Indian E-commerce Exploratory Data Analysis (EDA)

[![Python](https://img.shields.io/badge/Python-3.10%2B-blue)](https://www.python.org/)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-PySpark-orange)](https://spark.apache.org/)
[![Platform](https://img.shields.io/badge/Platform-Databricks-red)](https://www.databricks.com/)

An end-to-end exploratory data analysis project on Indian e-commerce transactions. The project uses **PySpark** to inspect, clean, standardize and analyse a large transaction dataset, then uses **Pandas, Matplotlib and Seaborn** to prepare visual summaries.

The analysis focuses on operational and commercial questions around product returns, delivery performance, payment methods, regional revenue, product categories, customer segments, seasonality and anomalous transactions.

> **Important:** The main notebook is configured for a Databricks Unity Catalog Volume. The raw CSV is not included in this GitHub repository, so the path and access to the dataset must be configured before running it elsewhere.

## Contents

- [Project overview](#project-overview)
- [Business objectives and questions](#business-objectives-and-questions)
- [Dataset overview](#dataset-overview)
- [Technology stack](#technology-stack)
- [Repository structure](#repository-structure)
- [Workflow and implementation](#workflow-and-implementation)
- [Business analysis](#business-analysis)
- [Reported findings](#reported-findings-in-the-notebook)
- [How to run](#how-to-run)
- [Important implementation notes](#important-implementation-notes)
- [Limitations and future improvements](#limitations-and-future-improvements)

## Project overview

E-commerce businesses generate transaction data that can be used to understand customer behaviour, revenue performance and operational efficiency. However, raw transaction data may contain duplicate records, inconsistent text, mixed date formats, invalid values and missing information.

This project follows a data-analysis workflow:

1. Load the transaction data into a Spark DataFrame.
2. Inspect the dataset structure, schema, size and descriptive statistics.
3. Profile missing values, blank values, special missing-value tokens and duplicates.
4. Clean and standardize the data using PySpark.
5. Validate the cleaned data and save reusable outputs.
6. Answer business questions using aggregations, derived metrics and visualizations.
7. Summarize findings and limitations.

The project is designed to demonstrate scalable data preparation and business-focused EDA rather than machine-learning model development.

## Business objectives and questions

The notebook organises the analysis into eight business areas.

| Area | Business question | Main measures |
|---|---|---|
| A. Returns | Where are returns occurring, and what reasons are reported? | Return rate, return reason, days to return |
| B. Delivery | How consistently are orders delivered on time? | Delivery days, on-time percentage, state and category |
| C. Payments | How are customers paying, and does payment mode relate to returns? | Payment mix, COD share, return rate |
| D. Regions | Which states contribute revenue and customers? | Revenue, AOV, customer count, return rate |
| E. Categories | Which product categories contribute most to business performance? | Net revenue, revenue share, ratings, shipping cost |
| F. Customer segments | Do customer segments and loyalty membership show different behaviour? | AOV, repeat purchase, CLV and customer metrics |
| G. Time series | Are there growth patterns or seasonal effects? | Monthly revenue, YoY growth, day-of-week and return trends |
| H. Anomalies | Are extreme values potentially invalid or operationally unusual? | Extreme prices, long deliveries, long sessions, zero-GST orders |

These questions turn a general EDA exercise into a business investigation: each analysis is intended to help explain a measurable business outcome.

## Dataset overview

The main notebook reads a CSV named `ecommerce-transactions-raw.csv`.

The notebook's documented final summary describes:
- Approximately **2.03 million raw rows**.
- Approximately **2.0 million rows after deduplication**.
- A transaction period covering **2022–2024**.
- A source CSV of approximately **500 MB**.

The figures above are the values documented in the notebook's cleaning and conclusion sections. Re-run the notebook against the source data to verify them in your environment.

### Main fields used in the analysis

The notebook references the following fields. This is a functional grouping based on how the columns are used in the code, not a complete data dictionary supplied by the dataset provider.

| Category | Fields referenced |
|---|---|
| Transaction identifiers | `transaction_id`, `transaction_date`, `transaction_year`, `transaction_month`, `transaction_dow` |
| Customer and geography | `user_id`, `buyer_state`, `customer_segment`, `loyalty_member` |
| Seller and product | `seller_state`, `product_category`, `sub_category`, `product_price`, `quantity` |
| Order value and charges | `discount_percent`, `final_price`, `order_value`, `revenue_with_gst`, `gst_amount`, `shipping_cost` |
| Payment and order status | `payment_mode`, `order_status` |
| Delivery | `delivery_date`, `delivery_days`, `is_delivered`, `is_monsoon` |
| Returns and refunds | `return_flag`, `return_date`, `return_reason`, `days_to_return`, `refund_amount` |
| Ratings and engagement | `seller_rating`, `customer_rating`, `has_reviews`, `session_duration_min` |
| Device information | `device_type`, `browser_type` |

The exact meaning, units, allowed values and business definitions of each field should be confirmed against the original dataset documentation.

## Technology stack

| Tool / library | Purpose |
|---|---|
| Python | Main programming language |
| Databricks | Notebook execution environment and data storage integration |
| Apache Spark / PySpark | Distributed data loading, cleaning, aggregation and analysis |
| Spark SQL functions (`pyspark.sql.functions`) | Column transformations, conditional logic and aggregations |
| Spark Window functions | Ranking, partitioned calculations and time-based comparisons |
| Pandas | Converting aggregated results into local DataFrames for plotting |
| NumPy | Numerical support |
| Matplotlib | Plot creation and formatting |
| Seaborn | Statistical and categorical visualizations |

## Repository structure

```text
EDA_Case_Study/
│
├── Indian Ecommerce EDA Capstone.ipynb
│   └── Main notebook: data profiling, cleaning and business analysis
│
├── New Notebook 2026-12-03 01_20_31.ipynb
│   └── Scratch notebook (currently contains only a NumPy import)
│
└── README.md
    └── Project documentation
```

The repository currently contains the notebooks and this documentation. The raw dataset is not tracked in the repository.

## Workflow and implementation

### 1. Imports and Spark setup

The main notebook imports:
- `pyspark.sql.functions` as `F`
- PySpark data types as `T`
- Spark `Window`
- Pandas and NumPy
- Matplotlib and Seaborn

These libraries support distributed transformations and analysis, followed by local plotting of suitably aggregated results.

### 2. Data loading

The notebook points to a Databricks Volume:

```python
path = "/Volumes/eda-analysis/raw/eda/ecommerce-transactions-raw.csv"

df = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("inferSchema", "false")
    .option("mode", "PERMISSIVE")
    .load(path)
)
```

The CSV is loaded with its header row. Schema inference is disabled in the main ingestion step so that the cleaning pipeline can explicitly standardize and cast columns.

The notebook also contains an earlier exploratory read using `inferSchema=True`. The later explicit-schema approach is the one used by the documented cleaning pipeline.

### 3. Initial data inspection

The notebook uses Spark operations to inspect:
- Sample records with `display()` and `limit()`.
- Column names and total number of columns.
- Data types with `printSchema()`.
- Descriptive statistics with `describe()`.
- Total row count and column count.

This establishes the shape and structure of the source data before making changes.

### 4. Data-quality profiling

The notebook checks several types of data-quality issues.

**Null values**

It counts null values by column using `isNull()` and conditional aggregations.

**Blank strings**

It checks empty and whitespace-only values using comparisons and `trim()`.

**Special missing-value tokens**

It checks text tokens such as `NA`, `N/A`, `null` and `none`, after trimming and converting values to lowercase.

**Duplicate records**

It investigates:
- Exact duplicate rows across all columns.
- Repeated `transaction_id` values.
- The number of duplicate groups.
- The number of records involved in duplicate groups.

This distinction matters: two rows can be identical, or the same transaction identifier can appear in rows that are not identical.

### 5. Data cleaning pipeline

The main notebook documents a five-phase cleaning process.

#### Phase 1 — Deduplication

The notebook removes exact duplicate rows and then duplicate transaction identifiers:

```python
df_dedup = (
    df
    .dropDuplicates()
    .dropDuplicates(["transaction_id"])
)
```

The resulting DataFrame is cached to reduce repeated processing of the large source file.

The notebook reports that approximately 30,000 duplicate rows were removed, reducing the dataset from approximately 2.03 million to 2.0 million records.

**Important:** `dropDuplicates(["transaction_id"])` keeps one row for each identifier, but does not define which conflicting record should be retained. For production use, a deterministic rule based on ingestion time, update time or record quality would be safer.

#### Phase 2 — Standardization and type casting

The notebook:
- Trims whitespace from categorical columns.
- Standardizes descriptive categories using title case.
- Standardizes state codes and payment modes using uppercase.
- Parses dates in multiple formats.
- Converts numeric columns to appropriate numeric types.
- Normalizes flag columns to `0` and `1`, while preserving nulls.

Date parsing attempts multiple formats, including ISO dates, ISO timestamps, `dd/MM/yyyy`, `dd-MM-yyyy` and `MM/dd/yyyy`.

Examples of columns explicitly cast include product price, discount, final price, ratings, GST, shipping cost, refund amount, session duration, user ID, quantity and delivery days.

#### Phase 3 — Logical consistency

The documented cleaning checklist includes:
- Treating impossible delivery dates as null.
- Recalculating `final_price` and `delivery_days`.
- Imputing invalid discount values using a category-level median.

The objective is to make related fields agree with each other rather than simply filling missing values.

#### Phase 4 — Missing values and outliers

The notebook's documented decisions include:

| Field / issue | Treatment |
|---|---|
| Missing payment mode | Retained as `UNKNOWN` |
| Missing seller rating | Imputed using category median |
| Missing customer rating | Imputed using category median |
| Missing delivery date for undelivered orders | Retained as a valid undelivered condition and represented using `is_delivered` |
| Missing loyalty membership | Kept as null |
| Bot-like long sessions | Flagged rather than automatically deleted |
| Extreme values | Evaluated using anomaly flags and business context |

Preserving meaningful unknown or not-yet-observed values is preferable to blindly replacing every null with an average.

#### Phase 5 — Validation and export

The notebook builds a before-and-after quality report for selected columns and checks consistency between `return_flag` and `return_date`.

It then attempts to save the cleaned dataset as:
- A Delta table: `eda-analysis.raw.ecommerce_transactions_cleaned`
- A CSV output directory: `/Volumes/eda-analysis/raw/eda/ecommerce-transactions-cleaned/`

The Delta write is wrapped in exception handling, with CSV export as the separate output step.

### 6. Business analysis on the cleaned data

All eight business-analysis sections use the cleaned DataFrame, `df_clean`.

#### A. Return analysis

The notebook investigates:
- Return rate by product category.
- Most common return reasons overall and by category.
- Return rate by buyer state.
- Seller rating versus return rate.
- Average days to return and the 80th percentile of days to return.

A return rate is calculated as:

```python
F.avg("return_flag") * 100
```

This calculation assumes `return_flag` is consistently encoded as 0 or 1 and that nulls have been handled appropriately.

#### B. Delivery performance

The notebook defines **on-time delivery as delivery within 7 days**.

It analyses:
- On-time percentage by buyer state.
- Average delivery days by product category.
- Same-state versus cross-state delivery.
- Monsoon (June–September) versus the rest of the year.
- Correlation between delivery duration and customer rating.

This helps identify possible operational differences across geography, product types and seasons.

#### C. Payment mode analysis

The notebook studies:
- Payment-mode mix by state.
- Payment-mode mix by customer segment.
- Payment-mode mix by device type.
- Return rate by payment mode.
- A scenario estimating potential cash-handling savings if a portion of COD orders shifted to UPI.

`UNKNOWN` payment modes are excluded from payment-mix percentages.

The COD-to-UPI savings calculation is a scenario estimate based on assumed savings of ₹50–₹100 per shifted transaction. It should be interpreted as an assumption-based estimate, not a measured saving from actual operating costs.

#### D. Regional performance

The notebook compares states using:
- Revenue including GST.
- Net revenue / order value.
- Number of orders.
- Average order value (AOV).
- Distinct customer count.
- Return rate.
- Revenue per customer.

This helps assess revenue contribution and whether performance is concentrated in a small number of states.

#### E. Category performance

The category scorecard compares:
- Net revenue.
- AOV.
- Return rate.
- Average customer rating.
- Average shipping cost.
- Average discount percentage.
- Revenue share.

It also plots monthly revenue trends for the top three revenue categories.

The notebook explicitly notes that profit margin cannot be calculated without a cost-of-goods field.

#### F. Customer segmentation and lifetime value

The business-analysis overview identifies segmentation and LTV as a separate analysis area. The stated comparison dimensions include customer segment and loyalty membership, with measures such as AOV, repeat-purchase rate and customer lifetime value.

Interpretation of CLV depends on the precise formula and observation window used in the notebook. It should not be treated as profit-based lifetime value unless customer-level costs and margins are available.

#### G. Time series and seasonality

The notebook analyses:
- Monthly revenue by year.
- Year-over-year revenue growth.
- Order and customer counts by year.
- Day-of-week order and revenue patterns.
- Monthly return-rate patterns.

The monthly revenue trend is plotted using Matplotlib, and a Spark window function with `lag()` is used to calculate year-over-year growth.

#### H. Outliers and anomalies

The notebook investigates:
- Extreme product prices (flagged above ₹500,000).
- Deliveries taking more than 30 days.
- Sessions longer than 600 minutes.
- Orders with zero GST.

The goal is to distinguish plausible high values from data-quality problems. An unusual value is not automatically an error; it should be checked against the product category and business rules.

## Reported findings in the notebook

The final conclusion section of the notebook documents the following results. These are **the notebook's reported findings**, not independently verified results from a fresh execution in this documentation process.

| Area | Finding reported by the notebook |
|---|---|
| Dataset size | Approximately 2.03M raw rows and 2.0M cleaned rows |
| Return behaviour | Return rates are approximately 15% across the dimensions examined |
| Regional revenue | Maharashtra is reported as the leading state, with approximately ₹1.74B revenue |
| Revenue concentration | The top two states contribute approximately 27% of revenue |
| Customer segments | Basic, Standard and Premium segments show similar reported AOV and return behaviour |
| Loyalty | The notebook reports no measurable uplift for loyalty members |
| Growth | Monthly revenue is described as broadly flat, with approximately 0% YoY growth |
| Seasonality | No meaningful day-of-week or monthly return seasonality is reported |
| Anomalies | The conclusion reports zero flagged extreme prices, deliveries over 30 days, bot-like sessions and zero-GST orders remaining after cleaning |

### Main interpretation

The notebook's central conclusion is that the dataset behaves like **near-uniform synthetic data**. Many segments show very similar outcomes, and the patterns expected by the original problem assumptions are not visible.

This is an important EDA result: an analyst should report what the data supports, rather than force the analysis to confirm an expected business story.

The notebook recommends validating these conclusions against real transactional data before making operational or marketing decisions.

## How to run

### Option 1 — Run in Databricks (recommended)

The notebook uses Databricks-specific functionality such as `display()`, `dbutils.fs` and Unity Catalog Volume paths.

1. Create or open a Databricks workspace.
2. Upload `Indian Ecommerce EDA Capstone.ipynb` into the workspace.
3. Make the source CSV available at:

   ```text
   /Volumes/eda-analysis/raw/eda/ecommerce-transactions-raw.csv
   ```

4. Ensure the catalog, schema, Volume and permissions are configured, or update the notebook path to match your own Volume.
5. Attach the notebook to a cluster with a compatible Databricks Runtime and PySpark.
6. Install Seaborn if it is not already available:

   ```python
   %pip install seaborn
   ```

7. Run the notebook from top to bottom.
8. Review the data-quality report, business-analysis tables and plots.
9. Confirm that the Delta table and CSV output were written successfully.

### Option 2 — Local Jupyter environment

The notebook is not directly portable to plain Jupyter without changes. It depends on a running Spark environment and Databricks-specific APIs.

For a local setup, install the required packages:

```bash
python -m venv venv
```

Activate the environment on Windows:

```bash
venv\Scripts\activate
```

Activate it on macOS/Linux:

```bash
source venv/bin/activate
```

Install the core libraries:

```bash
pip install pyspark pandas numpy matplotlib seaborn jupyter
```

Start Jupyter:

```bash
jupyter notebook
```

Before running locally, make these changes:
- Replace the Databricks Volume path with the local CSV path.
- Configure a local Spark session.
- Replace `display()` with `show()` or notebook display alternatives.
- Replace `dbutils.fs.ls()` with local filesystem operations.
- Replace the Unity Catalog Delta table write with a local Delta setup or Parquet/CSV output.
- Configure compatible Java and Spark versions.

## Important implementation notes

1. **The dataset is external to this repository.** A clone alone is not enough to reproduce the analysis; access to the CSV is required.
2. **The main notebook's saved execution counts are zero and its code-cell outputs are not committed.** The reported final findings are written in the notebook's conclusion, but a reader should execute it to reproduce the tables and charts.
3. **The scratch notebook is not part of the analysis workflow.** `New Notebook 2026-12-03 01_20_31.ipynb` currently contains only a NumPy import and an empty cell.
4. **Spark-to-Pandas conversion should be limited to aggregated data.** Calling `toPandas()` on a large, unaggregated dataset can exhaust driver memory.
5. **Duplicate transaction handling should be deterministic.** If duplicate IDs have conflicting values, define a rule for which record to retain.
6. **Re-check calculated business metrics.** Confirm the definitions of revenue, order value, GST, AOV, repeat purchase and CLV before using them in a business presentation.
7. **Validate the anomaly flags.** The final conclusion reports zero anomalies remaining, but the business meaning of each flag and the cleaning logic should be reviewed to ensure legitimate records were not removed or altered.

## Limitations and future improvements

### Current limitations

- The raw dataset and a data dictionary are not included in the repository.
- The notebook depends on Databricks-specific paths and APIs.
- No `requirements.txt` or environment lock file is currently present.
- The notebook is large and combines data profiling, cleaning and business analysis in one file.
- Profitability cannot be measured without product cost or cost-of-goods data.
- The notebook's conclusion identifies the dataset as synthetic or near-uniform, limiting the extent to which findings can be generalized to real e-commerce operations.
- The analysis is descriptive; correlation and group comparisons alone do not establish causation.

### Recommended improvements

1. Add a data dictionary with column definitions, units, allowed values and null semantics.
2. Add a `requirements.txt` or environment file with tested package versions.
3. Add a small, redistributable sample dataset or a documented data-access procedure.
4. Separate the notebook into stages such as `01_data_profiling`, `02_data_cleaning` and `03_business_analysis`.
5. Make the input and output paths configurable rather than hard-coded.
6. Add automated quality checks for unique transaction IDs, valid date relationships, non-negative quantities and financial calculations.
7. Use deterministic deduplication with a documented record-priority rule.
8. Add confidence intervals or suitable statistical tests before claiming that group differences are absent.
9. Include chart images or a concise exported report so that GitHub visitors can quickly understand the results.
10. Add a clear project summary and a reproducible execution guide to the repository landing page.

## Conclusion

This project demonstrates a practical EDA workflow using PySpark for large-scale transaction data. It combines data-quality profiling, multi-phase cleaning, Spark aggregations, window functions and visual analysis to investigate e-commerce returns, delivery, payments, regional performance, product categories, customer segments and seasonality.

The strongest analytical lesson is that **good EDA does not mean finding a positive trend in every chart**. It means checking data quality, defining metrics carefully, testing assumptions and communicating honestly when the dataset does not support the expected business narrative.

---

**Repository:** https://github.com/siddhudesai1615/EDA_Case_Study  
**Main notebook:** `Indian Ecommerce EDA Capstone.ipynb`
