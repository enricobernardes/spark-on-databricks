# Databricks notebook source
# MAGIC %md
# MAGIC # Which taxi ride pays more per minute?
# MAGIC A driver sells time. **Which hour and which ride length bring more money per minute behind the wheel?**
# MAGIC
# MAGIC Real New York taxi trips, from the sample that comes with Databricks (`samples.nyctaxi.trips`). Three layers: bronze, silver (clean, with a reason for every rejected row) and gold.

# COMMAND ----------

from pyspark.sql import functions as F

SOURCE, TARGET = "samples.nyctaxi.trips", "workspace.default"

bronze = spark.table(SOURCE)
print("trips:", bronze.count())
display(bronze.limit(5))

# COMMAND ----------

# MAGIC %md ## Silver: clean, and keep the reason for every rejected trip

# COMMAND ----------

checked = (bronze
    .withColumn("minutes", (F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime")) / 60)
    .withColumn("reason", F.when(F.col("minutes") < 1, "less than 1 minute")
                           .when(F.col("minutes") > 180, "more than 3 hours")
                           .when(F.col("trip_distance") <= 0, "no distance")
                           .when(F.col("fare_amount") <= 0, "no fare")))
rejected = checked.where("reason is not null")
silver = (checked.where("reason is null")
    .withColumn("hour", F.hour("tpep_pickup_datetime"))
    .withColumn("weekend", F.dayofweek("tpep_pickup_datetime").isin(1, 7))
    .withColumn("ride", F.when(F.col("trip_distance") < 1, "1. under 1 mile").when(F.col("trip_distance") < 3, "2. 1 to 3 miles")
                         .when(F.col("trip_distance") < 8, "3. 3 to 8 miles").otherwise("4. 8 miles or more")))
silver.drop("reason").write.mode("overwrite").saveAsTable(f"{TARGET}.taxi_silver")
rejected.write.mode("overwrite").saveAsTable(f"{TARGET}.taxi_rejected")
display(rejected.groupBy("reason").count())

# COMMAND ----------

# MAGIC %md ## Quality check: nothing lost on the way

# COMMAND ----------

b = bronze.agg(F.count("*").alias("n"), F.round(F.sum("fare_amount"), 2).alias("money")).first()
s = spark.table(f"{TARGET}.taxi_silver").agg(F.count("*").alias("n"), F.round(F.sum("fare_amount"), 2).alias("money")).first()
r = spark.table(f"{TARGET}.taxi_rejected").agg(F.count("*").alias("n"), F.round(F.coalesce(F.sum("fare_amount"), F.lit(0)), 2).alias("money")).first()
assert b.n == s.n + r.n, "rows do not match"
assert abs(b.money - s.money - r.money) < 0.05, "money does not match"
print(f"ok: {b.n} trips = {s.n} kept + {r.n} rejected | US$ {b.money} = {s.money} + {r.money}")

# COMMAND ----------

# MAGIC %md ## Gold: money per minute, by hour and by ride length

# COMMAND ----------

def per_minute(col):
    return (spark.table(f"{TARGET}.taxi_silver").groupBy(col)
            .agg(F.count("*").alias("trips"), F.round(F.sum("fare_amount") / F.sum("minutes"), 2).alias("usd_per_minute"),
                 F.round(F.avg("minutes"), 1).alias("avg_minutes")).orderBy(col))
by_hour, by_ride = per_minute("hour"), per_minute("ride")
by_hour.write.mode("overwrite").saveAsTable(f"{TARGET}.taxi_gold_hour")
display(by_hour)   # chart: bar, x = hour, y = usd_per_minute
display(by_ride)

# COMMAND ----------

# MAGIC %md ## Same answer in SQL

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT hour, count(*) AS trips, round(sum(fare_amount) / sum(minutes), 2) AS usd_per_minute
# MAGIC FROM workspace.default.taxi_silver GROUP BY hour ORDER BY usd_per_minute DESC LIMIT 5
