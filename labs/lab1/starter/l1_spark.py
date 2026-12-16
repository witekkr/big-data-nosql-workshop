from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from common import COLUMNS, ZONES, date_range, files

spark = None


def prepare():
    global spark
    spark = (
        SparkSession.builder.master("local[*]")
        .appName("L1-benchmark")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def query(n):
    start, end = date_range(n)
    trips = spark.read.parquet(*files(n)).select(*COLUMNS)
    zones = spark.read.csv(str(ZONES), header=True).select(
        F.col("LocationID").cast("int").alias("LocationID"), "Borough"
    )
    pickup = F.col("tpep_pickup_datetime")
    return (
        trips
        .where((F.col("fare_amount") > 0) & (F.col("trip_distance") > 0))
        .where((pickup >= F.lit(str(start)).cast("timestamp_ntz"))
               & (pickup < F.lit(str(end)).cast("timestamp_ntz")))
        .join(F.broadcast(zones), trips["PULocationID"] == zones["LocationID"])
        .groupBy("Borough", F.hour(pickup).alias("hour"))
        .agg(F.count("*").alias("trips"), F.avg("fare_amount").alias("avg_fare"))
        .orderBy("Borough", "hour")
        .toPandas()
    )