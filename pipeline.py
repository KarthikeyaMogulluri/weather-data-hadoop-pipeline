from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, avg, max as _max, min as _min, round as _round,
    month, desc, when, count
)
import matplotlib.pyplot as plt
import matplotlib
matplotlib.use('Agg')
import os

# ── Start Spark ──────────────────────────────────────────────────────────────
spark = SparkSession.builder \
    .appName("WeatherDataPipeline") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

os.makedirs("outputs", exist_ok=True)

# ── Load Data ────────────────────────────────────────────────────────────────
df = spark.read.csv("data/weather_data.csv", header=True, inferSchema=True)

print("=" * 55)
print("  WEATHER DATA HADOOP-STYLE PIPELINE")
print("=" * 55)
print(f"\nTotal Records Loaded: {df.count()}")
df.printSchema()

# ── Step 1: Data Cleaning ────────────────────────────────────────────────────
print("\n[STEP 1] Data Cleaning")
df = df.dropna()
df = df.filter(col("temperature_c").between(-10, 55))
df = df.filter(col("humidity_pct").between(0, 100))
print(f"  Records after cleaning: {df.count()}")

# ── Step 2: City-wise Average Temperature ────────────────────────────────────
print("\n[STEP 2] Average Temperature by City:")
city_temp = df.groupBy("city") \
    .agg(
        _round(avg("temperature_c"), 2).alias("avg_temp"),
        _round(_max("temperature_c"), 2).alias("max_temp"),
        _round(_min("temperature_c"), 2).alias("min_temp")
    ).orderBy(desc("avg_temp"))
city_temp.show()

# ── Step 3: Monthly Weather Trends ───────────────────────────────────────────
print("\n[STEP 3] Monthly Average Temperature Across All Cities:")
monthly_temp = df.withColumn("month", month("date")) \
    .groupBy("month") \
    .agg(_round(avg("temperature_c"), 2).alias("avg_temp")) \
    .orderBy("month")
monthly_temp.show()

# ── Step 4: Rainfall Analysis ────────────────────────────────────────────────
print("\n[STEP 4] Total Rainfall by City:")
rainfall = df.groupBy("city") \
    .agg(_round(avg("rainfall_mm"), 2).alias("avg_rainfall")) \
    .orderBy(desc("avg_rainfall"))
rainfall.show()

# ── Step 5: Weather Condition Distribution ───────────────────────────────────
print("\n[STEP 5] Weather Condition Frequency:")
conditions = df.groupBy("condition") \
    .agg(count("*").alias("count")) \
    .orderBy(desc("count"))
conditions.show()

# ── Step 6: Heat Index Classification ───────────────────────────────────────
print("\n[STEP 6] Heat Classification per Record:")
df = df.withColumn("heat_category",
    when(col("temperature_c") >= 35, "Extreme Heat")
    .when(col("temperature_c") >= 30, "Hot")
    .when(col("temperature_c") >= 22, "Warm")
    .otherwise("Cool")
)
df.groupBy("heat_category").count().orderBy("heat_category").show()

# ── Charts ───────────────────────────────────────────────────────────────────
city_pd = city_temp.toPandas()
monthly_pd = monthly_temp.toPandas()
rainfall_pd = rainfall.toPandas()
conditions_pd = conditions.toPandas()

# Chart 1 — Avg Temp by City
plt.figure(figsize=(8, 5))
plt.bar(city_pd["city"], city_pd["avg_temp"], color="#DD8452")
plt.title("Average Temperature by City (2024)", fontsize=14, fontweight='bold')
plt.xlabel("City")
plt.ylabel("Temperature (°C)")
plt.tight_layout()
plt.savefig("outputs/city_temperature.png")
plt.close()

# Chart 2 — Monthly Trend
month_names = {1:"Jan",2:"Feb",3:"Mar",4:"Apr",5:"May",6:"Jun"}
monthly_pd["month_name"] = monthly_pd["month"].map(month_names)
plt.figure(figsize=(8, 5))
plt.plot(monthly_pd["month_name"], monthly_pd["avg_temp"], marker='o', color="#C44E52", linewidth=2)
plt.fill_between(range(len(monthly_pd)), monthly_pd["avg_temp"], alpha=0.2, color="#C44E52")
plt.title("Monthly Average Temperature Trend", fontsize=14, fontweight='bold')
plt.xlabel("Month")
plt.ylabel("Temperature (°C)")
plt.xticks(range(len(monthly_pd)), monthly_pd["month_name"])
plt.tight_layout()
plt.savefig("outputs/monthly_temperature.png")
plt.close()

# Chart 3 — Rainfall by City
plt.figure(figsize=(8, 5))
plt.bar(rainfall_pd["city"], rainfall_pd["avg_rainfall"], color="#4C72B0")
plt.title("Average Rainfall by City (mm)", fontsize=14, fontweight='bold')
plt.xlabel("City")
plt.ylabel("Rainfall (mm)")
plt.tight_layout()
plt.savefig("outputs/city_rainfall.png")
plt.close()

# Chart 4 — Condition Pie Chart
plt.figure(figsize=(7, 7))
plt.pie(conditions_pd["count"], labels=conditions_pd["condition"], autopct="%1.1f%%", startangle=140)
plt.title("Weather Condition Distribution", fontsize=14, fontweight='bold')
plt.tight_layout()
plt.savefig("outputs/weather_conditions.png")
plt.close()

print("\n  Charts saved to outputs/ folder")
print("\n  Pipeline completed successfully!")
spark.stop()
