"""``@dp.api_source`` — register a REST API endpoint as a pipeline dataset.

Point the decorator at an :class:`~kindling.http.HttpConnection` and an
endpoint, and the response records are pulled down, loaded into a DataFrame,
and registered in the SDP dependency graph like any other table.

Usage
-----
::

    from pyspark import pipelines as dp
    import kindling.decorators  # attaches dp.api_source
    from kindling.http import HttpConnectionFactory, PageNumberPaginator

    factory = HttpConnectionFactory()
    auth = factory.create_auth(username="my_username", password="my_password")
    connection = factory.create_connection(base_url="https://api.example.com", auth=auth)

    # 1. Simplest form: dataset name comes from the function name
    @dp.api_source(connection=connection, endpoint="/v1/users")
    def users():
        ...

    # 2. Paginated endpoint with an envelope + a transform: if the function
    #    accepts one argument it receives the DataFrame and must return one.
    @dp.api_source(
        connection=connection,
        endpoint="/v1/orders",
        record_path="data.items",
        paginator=PageNumberPaginator(size_param="per_page", page_size=100),
    )
    def orders(df):
        return df.filter("status = 'complete'")
"""

import functools
import inspect
import json

from pyspark import pipelines as dp
from pyspark.sql import SparkSession

from kindling.http.connection import HttpConnection
from kindling.http.pagination import Paginator

_REGISTRARS = {
    "table": lambda: dp.table,
    "materialized_view": lambda: dp.materialized_view,
    "temporary_view": lambda: dp.temporary_view,
}


def _records_to_dataframe(spark, records, schema):
    """Load parsed API records into a DataFrame.

    With an explicit schema this is a direct ``createDataFrame``. Without
    one, records are round-tripped through the Spark JSON reader so nested
    objects and mixed types get proper schema inference; on runtimes without
    a driver SparkContext (Spark Connect / serverless) it falls back to
    ``createDataFrame`` inference.
    """
    if schema is not None:
        return spark.createDataFrame(records, schema=schema)
    if not records:
        raise ValueError(
            "API returned no records and no `schema` was provided; "
            "a schema is required to create an empty DataFrame."
        )
    try:
        lines = [json.dumps(record, default=str) for record in records]
        return spark.read.json(spark.sparkContext.parallelize(lines))
    except Exception:
        return spark.createDataFrame(records)


def api_source(connection: HttpConnection, endpoint: str = "", *, name: str = None,
               params: dict = None, method: str = "GET", paginator: Paginator = None,
               record_path: str = None, format: str = "auto", schema=None,
               max_records: int = None, max_pages: int = None, comment: str = None,
               kind: str = "table", **request_kwargs):
    """Register a REST API endpoint as a dataset in the pipeline.

    Parameters
    ----------
    connection : HttpConnection
        Connection created via :class:`~kindling.http.HttpConnectionFactory`.
    endpoint : str
        Path relative to the connection's base URL (or an absolute URL).
    name : str, optional
        Dataset name. Defaults to the decorated function's name.
    params : dict, optional
        Query parameters for the request.
    method : str
        HTTP method, default ``GET``.
    paginator : Paginator, optional
        Pagination strategy (page-number, offset, cursor, Link-header, or
        custom). A single request is made when omitted.
    record_path : str, optional
        Dot-separated path to the record list inside a JSON envelope.
    format : str
        Payload format: ``"json"``, ``"jsonl"``, ``"csv"``, or ``"auto"``.
    schema : optional
        Explicit Spark schema (DDL string or StructType). Recommended for
        production pipelines; required if the endpoint may return no rows.
    max_records, max_pages : int, optional
        Safety limits on how much data to pull.
    comment : str, optional
        Comment attached to the dataset.
    kind : str
        How to register the dataset: ``"table"`` (default),
        ``"materialized_view"``, or ``"temporary_view"``.
    **request_kwargs
        Extra keyword arguments forwarded to the underlying HTTP request
        (e.g. ``json=`` for a POST body).
    """
    if not isinstance(connection, HttpConnection):
        raise TypeError(
            "@dp.api_source requires a `connection` built by HttpConnectionFactory "
            f"(an HttpConnection); got {type(connection).__name__}."
        )
    if kind not in _REGISTRARS:
        raise ValueError(f"kind must be one of {sorted(_REGISTRARS)}, got {kind!r}.")

    def decorator(func):
        dataset_name = name or func.__name__
        wants_df = len(inspect.signature(func).parameters) >= 1

        @functools.wraps(func)
        def load():
            spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
            records = connection.fetch_records(
                endpoint, params=params, method=method, paginator=paginator,
                record_path=record_path, format=format, max_records=max_records,
                max_pages=max_pages, **request_kwargs,
            )
            df = _records_to_dataframe(spark, records, schema)
            if wants_df:
                result = func(df)
                if result is None:
                    raise ValueError(
                        f"API source transform '{func.__name__}' accepted a DataFrame "
                        "but returned None; it must return a DataFrame."
                    )
                return result
            return df

        # Rename so SDP derives the correct dataset name even if `name` was omitted.
        load.__name__ = dataset_name

        kwargs = {"name": dataset_name}
        if comment is not None:
            kwargs["comment"] = comment

        return _REGISTRARS[kind]()(**kwargs)(load)

    return decorator


# Attach to the pipelines module so it can be used as @dp.api_source(...)
dp.api_source = api_source
