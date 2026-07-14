"""``dp.distinct_on`` — assert a pipeline table is distinct on a set of columns.

Registers a companion check dataset (a materialized view by default) that
groups the source table by the given columns and fails the pipeline update if
any key combination appears more than once. When the check passes, the dataset
is empty; when it fails, it contains the offending key values and their row
counts for debugging.

On Databricks Lakeflow, the check is enforced with a ``@dp.expect_or_fail``
expectation, so violations surface in the pipeline event log like any other
expectation. On OSS Spark (which has no expectations API yet), violations are
raised with ``raise_error`` instead, which likewise fails the update.

Usage
-----
::

    from pyspark import pipelines as dp
    import kindling.decorators  # attaches dp.distinct_on

    @dp.materialized_view
    def orders():
        ...

    # Fails the pipeline if (order_id, line_id) is not unique in `orders`.
    dp.distinct_on("orders", ["order_id", "line_id"])
"""

from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from kindling.decorators.table_types import DECORATOR_BY_TABLE_TYPE, TableType

_EXPECTATION_NAME = "distinct_on"


def distinct_on(
    table: str,
    columns,
    name: str = None,
    comment: str = None,
    table_type: TableType = TableType.MATERIALIZED_VIEW,
):
    """Register a check dataset asserting `table` is distinct on `columns`.

    Parameters
    ----------
    table : str
        Name of the pipeline dataset to check (as readable via ``spark.table``).
    columns : list[str]
        Columns defining the granularity the table must be distinct on.
    name : str, optional
        Name of the check dataset. Defaults to ``{table}_distinct_on``.
    comment : str, optional
        Comment attached to the check dataset.
    table_type : TableType, optional
        Kind of pipeline dataset to register the check as. Defaults to
        ``TableType.MATERIALIZED_VIEW`` — temporary views may never be
        evaluated if nothing downstream reads them, so a materialized view is
        the safe default to guarantee the check actually runs.
    """
    if not table:
        raise ValueError("dp.distinct_on requires a non-empty `table`.")
    if not columns or not all(isinstance(c, str) and c for c in columns):
        raise ValueError(
            "dp.distinct_on requires a non-empty list of column names, "
            f"got {columns!r}."
        )
    if not isinstance(table_type, TableType):
        raise ValueError(
            f"dp.distinct_on `table_type` must be a TableType, got {table_type!r}."
        )

    columns = list(columns)
    check_name = name or f"{table.replace('.', '_')}_distinct_on"
    check_comment = comment or (
        f"Distinctness check: '{table}' must be unique on ({', '.join(columns)}). "
        "Non-empty output means duplicate keys."
    )
    expect_or_fail = getattr(dp, "expect_or_fail", None)

    def check():
        spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
        duplicates = (
            spark.table(table)
            .groupBy(*columns)
            .agg(F.count(F.lit(1)).alias("row_count"))
            .filter(F.col("row_count") > 1)
        )
        if expect_or_fail is not None:
            # Rows only exist for violated keys, so the expectation fails
            # exactly when the table is not distinct.
            return duplicates
        # OSS fallback: raise_error only evaluates on violation rows, and it
        # lives in the output projection so it can't be pruned away.
        message = F.concat(
            F.lit(f"distinct_on violation in '{table}': key ("),
            F.concat_ws(", ", *[F.col(c).cast("string") for c in columns]),
            F.lit(") has row_count="),
            F.col("row_count").cast("string"),
        )
        return duplicates.select(
            *columns,
            "row_count",
            F.raise_error(message).cast("string").alias("violation"),
        )

    check.__name__ = check_name

    dataset_decorator = DECORATOR_BY_TABLE_TYPE[table_type](
        name=check_name, comment=check_comment
    )
    if expect_or_fail is not None:
        check = expect_or_fail(_EXPECTATION_NAME, "row_count = 1")(check)
    dataset_decorator(check)


# Attach to the pipelines module so it can be used as dp.distinct_on(...)
dp.distinct_on = distinct_on
