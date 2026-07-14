"""Shared pipeline dataset type enum used by kindling decorators."""

from enum import Enum

from pyspark import pipelines as dp


class TableType(Enum):
    """Pipeline dataset type a kindling dataset can be registered as."""

    TEMP_VIEW = "temp_view"
    TABLE = "table"
    MATERIALIZED_VIEW = "materialized_view"


DECORATOR_BY_TABLE_TYPE = {
    TableType.TEMP_VIEW: dp.temporary_view,
    TableType.TABLE: dp.table,
    TableType.MATERIALIZED_VIEW: dp.materialized_view,
}
