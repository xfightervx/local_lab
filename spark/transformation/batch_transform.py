"""
In this file we apply the transformation we defined in the tranforamtions module to another just define the class and add it to the 
tranformations array below to be applied
"""
from pyspark.sql import SparkSession
from transformations import SpeedTranfromation,TimeFeaturesTransforamtion,FateMetricTranfromation
from utils_helper import readFromDb,writeToDb,markTreated
from dotenv import load_dotenv
import os

def get_conf()-> dict:
    load_dotenv(".env")
    return {
        "POSTGRES_HOST": os.getenv("POSTGRES_HOST", "localhost"),
        "POSTGRES_PORT": os.getenv("POSTGRES_PORT", "5432"),
        "POSTGRES_DB": os.getenv("ANALYTICS_DB","analytics"),
        "WAREHOUSE_DB": os.getenv("WAREHOUSE_DB", "warehouse"),
        "WAREHOUSE_TABLE": os.getenv("WAREHOUSE_TABLE", "rides_enriched"),
        "POSTGRES_USER": os.getenv("POSTGRES_USER", "dev"),
        "POSTGRES_PASSWORD": os.getenv("POSTGRES_PASSWORD", "postgres"),
    }

spark = (
    SparkSession.builder
    .appName("Batch tranformations")
    .config("spark.cores.max", "4")
    .getOrCreate()
)
conf = get_conf()
# cached so the ride_ids we mark as treated are the same rows we transformed
df = readFromDb(spark, conf).cache()

if df.isEmpty():
    print("no untreated rides, nothing to do")
    spark.stop()
    raise SystemExit(0)

ride_ids = [r.ride_id for r in df.select("ride_id").collect()]

transformations = [FateMetricTranfromation(),SpeedTranfromation()]


for t in transformations:
    df = t.apply(df)

writeToDb(df , conf)
markTreated(ride_ids, conf)

spark.stop()