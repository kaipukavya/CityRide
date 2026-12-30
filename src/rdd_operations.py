"""Small-sample RDD fundamentals demonstration."""

from pyspark.sql import DataFrame


def demonstrate_rdd_operations(trips: DataFrame) -> int:
    """Demonstrate RDD transformations and actions on at most 20 records."""
    # collect() is limited to a deliberately small sample, never the full dataset.
    sample = trips.limit(20).select("PULocationID").collect()
    parallelized = trips.sparkSession.sparkContext.parallelize(sample)
    mapped = parallelized.map(lambda row: (row[0], 1))
    filtered = mapped.filter(lambda item: item[0] is not None)
    flattened = filtered.flatMap(lambda item: [item[0], item[1]])
    count = flattened.count()
    items = flattened.take(10)
    print("RDD demonstration - sampled items:", items)
    print("RDD demonstration - count:", count)
    return count

