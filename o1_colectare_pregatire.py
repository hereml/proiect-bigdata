
import os
import urllib.request
from functools import reduce

from pyspark.sql import SparkSession, functions as F

# Perioada analizată: ian-iun 2024 vs ian-iun 2025 (înainte/după taxa de congestie)
PERIOADE = [(2024, m) for m in range(1, 7)] + [(2025, m) for m in range(1, 7)]
BASE = "https://d37ci6vzurychx.cloudfront.net"
RAW_DIR = "data/raw"
CLEAN_DIR = "data/clean"
os.makedirs(RAW_DIR, exist_ok=True)

# Aducerea la o schemă comună, uniformizăm coloanele pentru a combina fișierele
SCHEMA = {
    "VendorID": "int",
    "tpep_pickup_datetime": "timestamp",
    "tpep_dropoff_datetime": "timestamp",
    "passenger_count": "int",
    "trip_distance": "double",
    "RatecodeID": "int",
    "store_and_fwd_flag": "string",
    "PULocationID": "int",
    "DOLocationID": "int",
    "payment_type": "int",
    "fare_amount": "double",
    "extra": "double",
    "mta_tax": "double",
    "tip_amount": "double",
    "tolls_amount": "double",
    "improvement_surcharge": "double",
    "total_amount": "double",
    "congestion_surcharge": "double",
    "Airport_fee": "double",
    "cbd_congestion_fee": "double",         
}

PAYMENT_TYPES = {0: "Flex Fare", 1: "Credit card", 2: "Cash", 3: "No charge",
                 4: "Dispute", 5: "Unknown", 6: "Voided trip"}


#  1. Colectarea datelor
def descarca(url: str, dest: str) -> str:
    if not os.path.exists(dest):
        print(f"[DOWNLOAD] {url}")
        urllib.request.urlretrieve(url, dest)
    else:
        print(f"[EXISTĂ]   {dest}")
    return dest


fisiere = [
    descarca(f"{BASE}/trip-data/yellow_tripdata_{an}-{m:02d}.parquet",
             f"{RAW_DIR}/yellow_tripdata_{an}-{m:02d}.parquet")
    for an, m in PERIOADE
]
zone_csv = descarca(f"{BASE}/misc/taxi_zone_lookup.csv", f"{RAW_DIR}/taxi_zone_lookup.csv")

spark = (
    SparkSession.builder
    .appName("NYC_Taxi_O1")
    .config("spark.driver.memory", "5g")              
    .config("spark.sql.session.timeZone", "UTC")     
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")


def citeste_luna(path: str):
    """Citește un fișier lunar și îl aduce la schema comună."""
    df = spark.read.parquet(path)
    coloane = {c.lower(): c for c in df.columns}
    return df.select([
        (F.col(coloane[c.lower()]) if c.lower() in coloane else F.lit(None)).cast(t).alias(c)
        for c, t in SCHEMA.items()
    ])


raw = reduce(lambda a, b: a.unionByName(b), [citeste_luna(f) for f in fisiere])
zones = (spark.read.option("header", True).option("inferSchema", True).csv(zone_csv)
         .withColumnRenamed("LocationID", "location_id"))

n_raw = raw.count()
print(f"Înregistrări brute: {n_raw:,}")

#  2. Curățarea datelor
durata_min = (F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime")) / 60

df = (
    raw.dropDuplicates()
    .withColumn("trip_duration_min", F.round(durata_min, 2))
    .filter(F.concat_ws("-", F.year("tpep_pickup_datetime"), F.month("tpep_pickup_datetime"))
              .isin([f"{an}-{m}" for an, m in PERIOADE]))
    .filter(F.col("trip_duration_min").between(1, 240))                    
    .filter((F.col("trip_distance") > 0) & (F.col("trip_distance") < 100))  
    .filter((F.col("fare_amount") > 0) & (F.col("total_amount") > 0) & (F.col("total_amount") < 1000))
    .filter(F.col("passenger_count").isNull() | F.col("passenger_count").between(1, 6))
    .filter(F.col("PULocationID").between(1, 263) & F.col("DOLocationID").between(1, 263))
    .filter(F.col("RatecodeID").isNull() | F.col("RatecodeID").between(1, 6))
)

# 3. Generarea atributelor noi
payment_map = F.create_map(*[x for k, v in PAYMENT_TYPES.items() for x in (F.lit(k), F.lit(v))])

df = (
    df
    .withColumn("avg_speed_mph", F.round(F.col("trip_distance") / (F.col("trip_duration_min") / 60), 2))
    .filter(F.col("avg_speed_mph") < 80)
    .withColumn("tip_pct", F.round(F.col("tip_amount") / F.col("fare_amount") * 100, 2))
    .withColumn("payment_type_desc", payment_map[F.col("payment_type")])
    .withColumn("pickup_date", F.to_date("tpep_pickup_datetime"))
    .withColumn("pickup_hour", F.hour("tpep_pickup_datetime"))
    .withColumn("pickup_dow", F.dayofweek("tpep_pickup_datetime"))         
    .withColumn("is_weekend", F.col("pickup_dow").isin(1, 7))
    .withColumn("year", F.year("tpep_pickup_datetime"))
    .withColumn("month", F.month("tpep_pickup_datetime"))
)

z = F.broadcast(zones)
df = (
    df.join(z.select(F.col("location_id").alias("PULocationID"),
                     F.col("Borough").alias("pu_borough"),
                     F.col("Zone").alias("pu_zone"),
                     F.col("service_zone").alias("pu_service_zone")), "PULocationID", "left")
      .join(z.select(F.col("location_id").alias("DOLocationID"),
                     F.col("Borough").alias("do_borough"),
                     F.col("Zone").alias("do_zone"),
                     F.col("service_zone").alias("do_service_zone")), "DOLocationID", "left")
)

df.cache()
n_clean = df.count()

# 4. Raport de calitate
eliminate = n_raw - n_clean
print(f"Înregistrări curate: {n_clean:,}  |  eliminate: {eliminate:,} ({eliminate / n_raw:.2%})")

nulls = df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns]).first().asDict()
raport = spark.createDataFrame(
    [("raw_rows", n_raw), ("clean_rows", n_clean), ("removed_rows", eliminate)]
    + [(f"nulls_{c}", int(v or 0)) for c, v in nulls.items()],
    ["metric", "value"],
)
raport.toPandas().to_csv("data/raport_calitate_O1.csv", index=False)
df.groupBy("year", "month").count().orderBy("year", "month").show()

#  5. Salvarea datelor
(df.repartition("year", "month")
   .write.mode("overwrite")
   .partitionBy("year", "month")
   .parquet(f"{CLEAN_DIR}/yellow_trips"))

zones.write.mode("overwrite").parquet(f"{CLEAN_DIR}/taxi_zones")

print("O1 finalizat ->", os.path.abspath(CLEAN_DIR))
spark.stop()
