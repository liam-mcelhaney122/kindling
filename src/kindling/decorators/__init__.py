"""Pipeline decorators.

Importing this module registers the custom decorators onto the
``pyspark.pipelines`` module, so after::

    from pyspark import pipelines as dp
    import kindling.decorators  # noqa: F401

you can write ``@dp.seed(...)`` directly.
"""

from kindling.decorators.seed import seed

__all__ = ["seed"]
