#!/usr/bin/env python3
"""AC verification: spark.sql('select 1') over gRPC succeeds."""
import sys

from pyspark.sql import SparkSession

DEFAULT_PORT = 15002


def main() -> None:
    host = sys.argv[1] if len(sys.argv) > 1 else "localhost"
    port = int(sys.argv[2]) if len(sys.argv) > 2 else DEFAULT_PORT
    spark = SparkSession.builder.remote(f"sc://{host}:{port}").getOrCreate()
    result = spark.sql("select 1 as val").collect()
    assert result[0]["val"] == 1, f"unexpected result: {result}"
    print(f"OK — spark.sql('select 1') returned {result[0]['val']} via sc://{host}:{port}")
    spark.stop()


if __name__ == "__main__":
    main()
