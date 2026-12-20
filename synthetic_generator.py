# VoltGrid synthetic data generator (PySpark, Databricks/Glue)
# Scale: 2000 stations, 8000 chargers, 500k customers, 1M sessions/day default
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.getActiveSession() or SparkSession.builder.appName(
    "voltgrid-synthetic-generator"
).getOrCreate()

N_STATIONS = 2000
N_CHARGERS = 8000
N_CUSTOMERS = 500000
N_SESSIONS = 1000000
BRONZE = "s3://voltgrid-bronze"

cities = [("Sydney","NSW"),("Melbourne","VIC"),("Brisbane","QLD"),("Perth","WA"),
          ("Adelaide","SA"),("Geelong","VIC"),("Canberra","ACT"),("Hobart","TAS")]
city_expr = F.element_at(F.array(*[F.lit(c[0]) for c in cities]), (F.rand()*len(cities)+1).cast("int"))

stations = (spark.range(1, N_STATIONS+1)
    .withColumn("station_id", F.concat(F.lit("ST"), F.lpad(F.col("id").cast("string"), 5, "0")))
    .withColumn("station_name", F.concat(F.lit("VoltGrid Station "), F.col("id").cast("string")))
    .withColumn("city", city_expr)
    .withColumn("state", F.lit("NSW"))
    .withColumn("franchise_id", F.concat(F.lit("FR"), (F.rand()*200+1).cast("int").cast("string")))
    .withColumn("opened_date", F.lit("2024-01-01"))
    .withColumn("status", F.lit("ACTIVE"))
    .drop("id"))
stations.write.format("delta").mode("overwrite").save(f"{BRONZE}/synthetic/stations/")
print("stations", stations.count())

chargers = (spark.range(1, N_CHARGERS+1)
    .withColumn("charger_id", F.concat(F.lit("CH"), F.lpad(F.col("id").cast("string"), 6, "0")))
    .withColumn("station_id", F.concat(F.lit("ST"), F.lpad((F.rand()*N_STATIONS+1).cast("int").cast("string"), 5, "0")))
    .withColumn("charger_type", F.element_at(F.array(F.lit("AC"), F.lit("DC_FAST"), F.lit("DC_ULTRA")), (F.rand()*3+1).cast("int")))
    .withColumn("power_kw", F.when(F.col("charger_type")=="AC", 22).when(F.col("charger_type")=="DC_FAST", 150).otherwise(350))
    .withColumn("connector_type", F.lit("CCS2"))
    .withColumn("status", F.lit("ACTIVE"))
    .drop("id"))
chargers.write.format("delta").mode("overwrite").save(f"{BRONZE}/synthetic/chargers/")
print("chargers", chargers.count())

sessions = (spark.range(1, N_SESSIONS+1)
    .withColumn("session_id", F.concat(F.lit("SES-SYN-"), F.lpad(F.col("id").cast("string"), 8, "0")))
    .withColumn("station_id", F.concat(F.lit("ST"), F.lpad((F.pow(F.rand(),2)*N_STATIONS+1).cast("int").cast("string"), 5, "0")))
    .withColumn("station_name", F.lit("Synthetic Station"))
    .withColumn("city", city_expr)
    .withColumn("state", F.lit("NSW"))
    .withColumn("charger_type", F.element_at(F.array(F.lit("AC Level 2"), F.lit("DC Fast"), F.lit("DC Ultra")), (F.rand()*3+1).cast("int")))
    .withColumn("customer_id", F.concat(F.lit("CUST"), F.lpad((F.rand()*N_CUSTOMERS+1).cast("int").cast("string"), 7, "0")))
    .withColumn("start_time", F.expr("timestamp'2026-10-13 00:00:00' + make_interval(0,0,0,0,0,0,cast(rand()*86400 as int))"))
    .withColumn("energy_kwh", F.round(F.rand()*70+5, 2))
    .withColumn("end_time", F.expr("start_time + make_interval(0,0,0,0,0,cast(rand()*50+10 as int),0)"))
    .withColumn("amount_aud", F.round(F.col("energy_kwh")*0.62, 2))
    .withColumn("payment_status", F.when(F.rand()<0.95, "PAID").otherwise("FAILED"))
    .drop("id"))
# gadbad: 1% duplicate, 0.5% kharab
dup = sessions.sample(0.01)
bad = (sessions.sample(0.005)
       .withColumn("energy_kwh", F.when(F.rand()<0.5, F.lit(None).cast("double")).otherwise(F.lit(-5.0))))
all_sessions = sessions.unionByName(dup).unionByName(bad)
all_sessions.write.mode("overwrite").option("header", True).csv(f"{BRONZE}/synthetic/charging_sessions_2026-10-13/")
print("sessions total (dup+bad ke saath)", all_sessions.count())
print("GENERATOR DONE")
