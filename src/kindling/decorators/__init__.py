"""Pipeline decorators.

Importing this module registers the custom decorators onto the
``pyspark.pipelines`` module, so after::

    from pyspark import pipelines as dp
    import kindling.decorators  # noqa: F401

you can write ``@dp.seed(...)`` and ``@dp.api_source(...)`` directly.
"""

from kindling.decorators.api_source import api_source
from kindling.decorators.seed import seed

__all__ = ["api_source", "seed"]
