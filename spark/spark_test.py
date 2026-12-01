import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("SmartParkingTest")
    .master("local[*]")
    .getOrCreate()
)

print("Spark Version:", spark.version)

data = [
    (1, "Occupied"),
    (2, "Vacant"),
    (3, "Occupied")
]

df = spark.createDataFrame(data, ["spot_id", "status"])

df.show()

spark.stop()
