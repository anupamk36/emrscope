"""Executed by spark-submit on EMR, not imported by the dashboard."""
import json
import sys


def equivalent(left, right):
    return (left.schema == right.schema and left.exceptAll(right).isEmpty()
            and right.exceptAll(left).isEmpty())


def main():
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("EMRScope output validation").getOrCreate()
    for pair in json.loads(sys.argv[1]):
        frames = [spark.read.format(pair["format"]).option("mode", "FAILFAST").load(uri)
                  for uri in pair["paths"]]
        if not frames[0].schema.fields:
            raise ValueError("Cannot establish the output schema")
        if not equivalent(*frames):
            raise ValueError("Output schema or records differ")
    spark.stop()


if __name__ == "__main__":
    main()
