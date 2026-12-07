def test_spark_session(spark):
    df = spark.range(5)

    assert df.count() == 5