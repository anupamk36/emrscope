from emrscope.collect.sparksubmit import parse_spark_submit_args


def test_spark_submit_parsing():
    args = ["--class", "X", "--conf", "spark.a=1", "--num-executors", "3",
            "--executor-memory", "8g", "app.jar", "--foo", "bar"]
    assert parse_spark_submit_args(args) == {
        "spark.a": "1", "spark.executor.instances": "3", "spark.executor.memory": "8g"}


def test_string_and_equals_forms():
    assert parse_spark_submit_args("--conf=spark.b=x=y --driver-cores 2 --executor-cores 4") == {
        "spark.b": "x=y", "spark.driver.cores": "2", "spark.executor.cores": "4"}
