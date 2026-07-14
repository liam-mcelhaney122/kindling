"""``@dp.seed`` — register a static seed file as a pipeline dataset.

dbt-seed style: point the decorator at a CSV/JSON/Parquet file and it becomes
a pipeline-scoped dataset (a temporary view by default), tracked in the SDP
dependency graph and readable from any downstream flow via ``spark.table(name)``.

Usage
-----
::

    from pyspark import pipelines as dp
    import kindling.decorators  # attaches dp.seed
    from kindling.decorators import TableType

    # 1. Simplest form: view name comes from the function name, registered
    #    as a temporary view (the default)
    @dp.seed(path="/Volumes/main/ref/country_codes.csv")
    def country_codes():
        ...

    # 2. Explicit name + reader options
    @dp.seed(path="/Volumes/main/ref/rates.json", name="fx_rates", multiLine=True)
    def rates():
        ...

    # 3. Optional transform: if the function accepts one argument it
    #    receives the loaded DataFrame and must return a DataFrame.
    @dp.seed(path="/Volumes/main/ref/skus.csv", name="active_skus")
    def skus(df):
        return df.filter("status = 'active'")

    # 4. Materialize as a table or materialized view instead of a temp view
    @dp.seed(path="/Volumes/main/ref/skus.csv", table_type=TableType.TABLE)
    def skus_table():
        ...
"""

import functools
import inspect
import os

from pyspark import pipelines as dp
from pyspark.sql import SparkSession

from kindling.decorators.table_types import DECORATOR_BY_TABLE_TYPE, TableType

# Backwards-compatible alias; the enum now lives in table_types and is shared
# across decorators.
SeedTableType = TableType

# Map file extensions to Spark reader formats and sensible default options.
_FORMAT_BY_EXT = {
    ".csv": ("csv", {"header": "true", "inferSchema": "true"}),
    ".tsv": ("csv", {"header": "true", "inferSchema": "true", "sep": "\t"}),
    ".json": ("json", {}),
    ".jsonl": ("json", {}),
    ".ndjson": ("json", {}),
    ".parquet": ("parquet", {}),
    ".orc": ("orc", {}),
    ".avro": ("avro", {}),
    ".txt": ("text", {}),
}


def _infer_format(path: str):
    ext = os.path.splitext(path.rstrip("/"))[1].lower()
    if ext in _FORMAT_BY_EXT:
        return _FORMAT_BY_EXT[ext]
    # Directories / extensionless paths default to parquet, Spark's native format.
    return "parquet", {}


def seed(
    path: str,
    name: str = None,
    format: str = None,
    comment: str = None,
    table_type: TableType = TableType.TEMP_VIEW,
    **options,
):
    """Register a static file as a dataset in the pipeline.

    Parameters
    ----------
    path : str
        Path to the seed file or directory (e.g. a UC Volume, DBFS, or s3:// path).
    name : str, optional
        Name of the dataset. Defaults to the decorated function's name.
    format : str, optional
        Spark reader format. Inferred from the file extension when omitted.
    comment : str, optional
        Comment attached to the dataset.
    table_type : TableType, optional
        Kind of pipeline dataset to register the seed as. Defaults to
        ``TableType.TEMP_VIEW``.
    **options
        Additional options passed to the Spark reader (e.g. ``header=False``,
        ``sep=";"``, ``multiLine=True``).
    """
    if not path:
        raise ValueError("@dp.seed requires a non-empty `path`.")

    if not isinstance(table_type, TableType):
        raise ValueError(
            f"@dp.seed `table_type` must be a TableType, got {table_type!r}."
        )

    inferred_format, default_options = _infer_format(path)
    reader_format = format or inferred_format
    reader_options = {**default_options, **{k: str(v) for k, v in options.items()}}

    def decorator(func):
        view_name = name or func.__name__
        wants_df = len(inspect.signature(func).parameters) >= 1

        @functools.wraps(func)
        def load():
            spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
            df = spark.read.format(reader_format).options(**reader_options).load(path)
            if wants_df:
                result = func(df)
                if result is None:
                    raise ValueError(
                        f"Seed transform '{func.__name__}' accepted a DataFrame "
                        "but returned None; it must return a DataFrame."
                    )
                return result
            return df

        # Rename so SDP derives the correct view name even if `name` was omitted.
        load.__name__ = view_name

        kwargs = {"name": view_name}
        if comment is not None:
            kwargs["comment"] = comment

        return DECORATOR_BY_TABLE_TYPE[table_type](**kwargs)(load)

    return decorator


# Attach to the pipelines module so it can be used as @dp.seed(...)
dp.seed = seed
