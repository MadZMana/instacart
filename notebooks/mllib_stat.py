"""Wrapper ANOVATest & FValueTest untuk PySpark.

Kelas ini ada di Spark MLlib (Scala: org.apache.spark.ml.stat.ANOVATest) tetapi
TIDAK diekspos di pyspark.ml.stat (Python hanya punya ChiSquareTest, Correlation,
KolmogorovSmirnovTest, Summarizer). Wrapper ini memanggil versi JVM-nya langsung,
dengan antarmuka sama seperti ChiSquareTest.test().

Pemakaian (dari notebook di folder notebooks/):
    from mllib_stat import ANOVATest
    res = ANOVATest.test(df, "features", "label")            # 1 baris: pValues, degreesOfFreedom, fValues
    res = ANOVATest.test(df, "features", "label", flatten=True)  # 1 baris per fitur

Syarat: featuresCol = Vector (fitur kontinu), labelCol = numerik (kategori/cluster, mis. double).
"""
from pyspark.sql import DataFrame, SparkSession


def _run(scala_obj, dataset, featuresCol, labelCol, flatten):
    spark = SparkSession.getActiveSession() or dataset.sparkSession
    jvm = spark.sparkContext._jvm
    obj = getattr(jvm.org.apache.spark.ml.stat, scala_obj)
    jdf = obj.test(dataset._jdf, featuresCol, labelCol, flatten)
    return DataFrame(jdf, spark)


class ANOVATest:
    """One-way ANOVA F-test: fitur kontinu vs label kategorikal."""
    @staticmethod
    def test(dataset, featuresCol, labelCol, flatten=False):
        return _run("ANOVATest", dataset, featuresCol, labelCol, flatten)


class FValueTest:
    """F-test regresi: fitur kontinu vs label kontinu."""
    @staticmethod
    def test(dataset, featuresCol, labelCol, flatten=False):
        return _run("FValueTest", dataset, featuresCol, labelCol, flatten)
