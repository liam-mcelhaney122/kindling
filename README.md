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

Register a static seed file (CSV, JSON, Parquet, ...) as a pipeline-scoped dataset — dbt-seed style. The dataset is tracked in the SDP dependency graph and readable from any downstream flow. By default it's registered as a temporary view; pass `table_type=` to register it as a table or materialized view instead.

```python
from pyspark import pipelines as dp
import kindling.decorators  # attaches dp.seed
from kindling.decorators import TableType

# View name derived from the function name, registered as a temp view (default)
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

# Register as a table or materialized view instead of a temp view
@dp.seed(path="/Volumes/main/ref/skus.csv", table_type=TableType.MATERIALIZED_VIEW)
def skus_mv():
    ...

# Use it downstream like any other dataset
@dp.materialized_view
def enriched_orders():
    return spark.table("orders").join(spark.table("active_skus"), "sku_id")
```

The reader format is inferred from the file extension (CSV defaults to `header=true, inferSchema=true`); override with `format=` and pass any Spark reader options as keyword arguments.

`table_type` accepts a `TableType`: `TEMP_VIEW` (default), `TABLE`, or `MATERIALIZED_VIEW`.

### `dp.distinct_on`

Assert that a pipeline table is distinct on a set of columns. Registers a companion check dataset (a materialized view by default) that groups the table by the given columns and fails the pipeline update if any key combination appears more than once. When the check passes the dataset is empty; when it fails it contains the offending keys and their row counts.

```python
from pyspark import pipelines as dp
import kindling.decorators  # attaches dp.distinct_on

@dp.materialized_view
def orders():
    ...

# Fails the pipeline if (order_id, line_id) is not unique in `orders`.
# Registers a materialized view named `orders_distinct_on`.
dp.distinct_on("orders", ["order_id", "line_id"])

# Custom check name / dataset type
dp.distinct_on("orders", ["order_id"], name="orders_pk_check", table_type=TableType.TABLE)
```

On Databricks Lakeflow the check is enforced with a `@dp.expect_or_fail` expectation, so violations show up in the pipeline event log like any other expectation. On OSS Spark (no expectations API yet) violations are raised with `raise_error`, which likewise fails the update.

The check defaults to a materialized view rather than a temporary view — temp views may never be evaluated if nothing downstream reads them, so a materialized view guarantees the check actually runs.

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
