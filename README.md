# 🔥 kindling

Small utilities to get your Spark going. Helpers and decorators for **Spark Declarative Pipelines (SDP)** and **Databricks Lakeflow**.

## Installation

```bash
pip install git+https://github.com/YOUR_USERNAME/kindling.git
```

On Databricks, add the same URL as a pip dependency in your pipeline environment or `%pip install` it in a notebook. `pyspark` is not pinned as a dependency — the cluster runtime provides it. For local development:

```bash
pip install "kindling[spark] @ git+https://github.com/YOUR_USERNAME/kindling.git"
```

## Decorators

### `@dp.seed`

Register a static seed file (CSV, JSON, Parquet, ...) as a pipeline-scoped temporary view — dbt-seed style. The view is tracked in the SDP dependency graph and readable from any downstream flow.

```python
from pyspark import pipelines as dp
import kindling.decorators  # attaches dp.seed

# View name derived from the function name
@dp.seed(path="/Volumes/main/ref/country_codes.csv")
def country_codes():
    ...

# Explicit name + reader options
@dp.seed(path="/Volumes/main/ref/rates.json", name="fx_rates", multiLine=True)
def rates():
    ...

# Optional transform: accept the loaded DataFrame, return a DataFrame
@dp.seed(path="/Volumes/main/ref/skus.csv", name="active_skus")
def skus(df):
    return df.filter("status = 'active'")

# Use it downstream like any other dataset
@dp.materialized_view
def enriched_orders():
    return spark.table("orders").join(spark.table("active_skus"), "sku_id")
```

The reader format is inferred from the file extension (CSV defaults to `header=true, inferSchema=true`); override with `format=` and pass any Spark reader options as keyword arguments.

If you prefer not to monkey-patch `dp`, import the decorator directly:

```python
from kindling.decorators import seed

@seed(path="/Volumes/main/ref/country_codes.csv")
def country_codes():
    ...
```

## Compatibility

- Apache Spark ≥ 4.1 (`pyspark.pipelines`)
- Databricks Lakeflow Spark Declarative Pipelines
- On the legacy Databricks `dlt` module, swap `dp.temporary_view` for `dlt.view` in `kindling/decorators/seed.py`

## License

MIT
