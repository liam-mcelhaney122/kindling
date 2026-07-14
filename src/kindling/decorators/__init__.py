"""Pipeline decorators.

Importing this module registers the custom decorators onto the
``pyspark.pipelines`` module, so after::

    from pyspark import pipelines as dp
    import kindling.decorators  # noqa: F401

you can write ``@dp.seed(...)`` and ``dp.distinct_on(...)`` directly.
"""

from kindling.decorators.distinct_on import distinct_on
from kindling.decorators.seed import SeedTableType, seed
from kindling.decorators.table_types import TableType

__all__ = ["seed", "distinct_on", "TableType", "SeedTableType"]
