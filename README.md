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

### `@dp.api_source`

Register a REST API endpoint as a pipeline dataset. The connection pulls the data down (auth, retries, pagination, JSON/JSONL/CSV parsing), loads it into a DataFrame, and registers it in the SDP dependency graph — optionally passing the DataFrame through your function for transformation first.

```python
from pyspark import pipelines as dp
import kindling.decorators  # attaches dp.api_source
from kindling.http import HttpConnectionFactory, PageNumberPaginator

factory = HttpConnectionFactory()

auth = factory.create_auth(username="my_username", password="my_password")

connection = factory.create_connection(
    base_url="https://api.example.com",
    auth=auth,
)

# Simplest form: dataset name derived from the function name
@dp.api_source(connection=connection, endpoint="/v1/users")
def users():
    ...

# Paginated endpoint with a JSON envelope + a transform
@dp.api_source(
    connection=connection,
    endpoint="/v1/orders",
    record_path="data.items",
    paginator=PageNumberPaginator(size_param="per_page", page_size=100),
)
def orders(df):
    return df.filter("status = 'complete'")

# Use it downstream like any other dataset
@dp.materialized_view
def order_totals():
    return spark.table("orders").groupBy("customer_id").sum("amount")
```

By default the dataset is registered with `dp.table`; pass `kind="materialized_view"` or `kind="temporary_view"` to change that. An explicit `schema=` (DDL string or `StructType`) is recommended for production pipelines and required if the endpoint can return zero rows.

#### Authentication

`create_auth` picks the right strategy from the credentials you pass:

```python
factory.create_auth(username="u", password="p")                  # HTTP Basic
factory.create_auth(token="eyJ...")                              # Bearer token
factory.create_auth(api_key="k", api_key_name="X-API-Key")       # API key header
factory.create_auth(api_key="k", api_key_name="api_key",
                    api_key_location="query")                    # API key query param
factory.create_auth(token_url="https://auth.example.com/token",  # OAuth2 client
                    client_id="cid", client_secret="sec",        # credentials, with
                    scope="read:orders")                         # caching + refresh
```

For custom token logic, inject a token provider — any zero-argument callable (or object with `get_token()`) works, so you can plug in Databricks secrets, cloud metadata services, or an internal STS:

```python
def fetch_token():
    return dbutils.secrets.get("my-scope", "api-token")

auth = factory.create_auth(token_provider=fetch_token)
```

The token is cached and automatically refreshed when the API returns a 401. You can also implement `kindling.http.AuthStrategy` directly for fully custom schemes (request signing, custom headers, ...) and pass the instance as `auth=`.

#### Pagination

Built-in strategies cover the common schemes; subclass `Paginator` for anything exotic:

```python
from kindling.http import (
    PageNumberPaginator,   # ?page=1&per_page=100
    OffsetPaginator,       # ?offset=0&limit=100
    CursorPaginator,       # next cursor read from the response body
    LinkHeaderPaginator,   # Link: <...>; rel="next"  (GitHub style)
)

CursorPaginator(cursor_param="cursor", cursor_path="meta.next_cursor")
```

`max_records=` / `max_pages=` cap how much is pulled. Connections retry transient failures (429/5xx) with exponential backoff and respect `Retry-After`.

## Compatibility

- Apache Spark ≥ 4.1 (`pyspark.pipelines`)
- Databricks Lakeflow Spark Declarative Pipelines
- On the legacy Databricks `dlt` module, swap `dp.temporary_view` for `dlt.view` in `kindling/decorators/seed.py`

## License

MIT
