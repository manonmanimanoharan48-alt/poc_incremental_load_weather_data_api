#!/usr/bin/env python
# coding: utf-8

# ## POCHourlyIncrementNotebook
# 
# null

# ##### **Step 1 — Setup Spark Session**

# 

# In[1]:


# Welcome to your new notebook
# Type here in the cell editor to add code!
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
import requests, json
from datetime import datetime

spark = SparkSession.builder \
    .appName("WeatherIncrementalHourlyAgg") \
    .getOrCreate()


# In[2]:


pip install pycountry


# ##### **FabricLogger Class**

# In[3]:


import os
class FabricLogger:
    """
    A production-ready logger for Microsoft Fabric PySpark notebooks.
    ✅ Writes INFO and ERROR logs
    ✅ Rotates logs daily
    ✅ Allows reading and filtering logs
    """

    def __init__(self, base_log_dir="/lakehouse/default/Files/logs/"):
        self.base_log_dir = base_log_dir
        os.makedirs(self.base_log_dir, exist_ok=True)
        self.log_file = self._get_daily_log_file()

    def _get_daily_log_file(self):
        """Generate today's log file name dynamically."""
        today = datetime.now().strftime("%Y-%m-%d")
        return os.path.join(self.base_log_dir, f"fabric_log_{today}.txt")

    def _write_log(self, level, message):
        """Internal: Write a log entry to today’s log file."""
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        entry = f"[{timestamp}] [{level}] {message}\n"

        # Append entry to today’s log
        with open(self._get_daily_log_file(), "a") as f:
            f.write(entry)

    def info(self, message):
        """Write an INFO log."""
        self._write_log("INFO", message)

    def error(self, message):
        """Write an ERROR log."""
        self._write_log("ERROR", message)

    def read_logs(self, date=None, level_filter=None, tail=None):
        """
        Read log entries.
        - date: specific date in YYYY-MM-DD format (default = today)
        - level_filter: filter by 'INFO' or 'ERROR'
        - tail: number of last lines to show
        """
        if not date:
            date = datetime.now().strftime("%Y-%m-%d")

        log_file = os.path.join(self.base_log_dir, f"fabric_log_{date}.txt")

        if not os.path.exists(log_file):
            print(f"⚠️ No log file found for {date}")
            return

        with open(log_file, "r") as f:
            lines = f.readlines()

        if level_filter:
            lines = [l for l in lines if f"[{level_filter}]" in l]

        if tail:
            lines = lines[-tail:]

        print(f"📄 Logs from {log_file}:")
        for line in lines:
            print(line.strip())

    def list_log_files(self):
        """List all log files in the directory."""
        files = sorted(os.listdir(self.base_log_dir))
        for f in files:
            print(f)


# ##### **Step 2 — Fetch New Weather Data**

# In[4]:


from pyspark.sql import functions as F
import pycountry
from pyspark.sql.types import *
from notebookutils import variableLibrary


# Initialize logger
logger = FabricLogger()

# Get the variable library
config_lib = variableLibrary.getLibrary("POCVariableLibrary")
# Access a specific variable
API_KEY = config_lib.hourlyIncrementDevAPIKey
print(f"API_KEY -->{API_KEY}")

#API_KEY = "f20f64c78f0f45ba47620065f236a6d5"
cities = ["London", "New York", "Tokyo", "Sydney", "Mumbai"]

def fetch_weather(city, max_retries=3):
        # Construct the API URL with city and API key formatted for geo json output.
        url = f"http://api.openweathermap.org/data/2.5/weather?q={city}&appid={API_KEY}&units=metric"
        for attempt in range(1, max_retries):
            try:
                # Make the GET request to fetch data
                response = requests.get(url)
                # Check if the request was successful
                if response.status_code == 200:
                    data = response.json()
                    logger.info(f"Weather data successfully fetched for city :{city} and attemps is {attempt}")
                    return {
                        "city": city,
                        "temperature": data["main"]["temp"],
                        "humidity": data["main"]["humidity"],
                        "timestamp": datetime.utcfromtimestamp(data["dt"]).strftime("%Y-%m-%d %H:%M:%S"),
                        "load_time": datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S"),  # for incremental control
                        "description": data['weather'][0]['description'],
                        "sunrise": datetime.utcfromtimestamp(data["sys"]["sunrise"]).strftime("%Y-%m-%d %H:%M:%S"),
                        "windspeed": data["wind"]["speed"],
                        "timezone" : data["timezone"],
                        "countrycode" :data["sys"]["country"]
                    }
                else:
                    logger.error(f"Failed to fetch weather data. Status code:{city} , response code: {response.status_code}")
                    #To stop the SparkSession.
                    mssparkutils.session.stop()
                    return {}
            except Exception as e:
                logger.info(f"Attempt {attempt + 1} failed: {e}")
                if attempt < max_retries - 1:
                    delay = initial_delay * (backoff_factor ** attempt)
                    logger.info(f"Retrying in {delay} seconds...")
                    time.sleep(delay)
                else:
                    logger.error("Max retries reached. Giving up.")
                    raise  # Re-raise the last exception if all retries fail
new_data = [fetch_weather(c) for c in cities]

#create schema for dataframe
dfSchema = StructType([StructField("city", StringType(), True)\
                    ,StructField("temperature", DoubleType(), True)\
                        ,StructField("timestamp", StringType(), True)\
                        ,StructField("load_time", StringType(), True)\
                        ,StructField("description", StringType(), True)\
                        ,StructField("sunrise", StringType(), True)\
                        ,StructField("windspeed", DoubleType(), True)\
                        ,StructField("timezone", LongType(), True)\
                        ,StructField("countrycode", StringType(), True)\
                        ,StructField("humidity", IntegerType(), True)])
new_df = spark.createDataFrame(new_data, schema = dfSchema)
   
# Convert offset in seconds → UTC±HH:MM
new_df = new_df.withColumn(
    "timezone_readable",
    F.format_string(
        "UTC%+03d:%02d",
        (F.col("timezone") / 3600).cast("int"),
        (F.abs(F.col("timezone") % 3600) / 60).cast("int")
    )
)
new_df = new_df.withColumn("event_time", to_timestamp(col("timestamp")))
new_df= new_df.drop("timeZone")
new_df= new_df.withColumnRenamed("timezone_readable", "timeZone")

# Create Python dictionary mapping
country_dict = {c.alpha_2: c.name for c in pycountry.countries}

# Broadcast mapping to all Spark workers
broadcast_country_map = spark.sparkContext.broadcast(country_dict)
# Define a UDF to map code → name
@F.udf("string")
def get_country_name(code):
    return broadcast_country_map.value.get(code, "Unknown")

# Apply it
new_df = new_df.withColumn("country", get_country_name(F.col("countrycode")))


# ##### **Step 3 — Incremental Load into Bronze (Delta Table)**

# In[5]:


from delta.tables import DeltaTable

bronze_path = "Tables/bronze/weather_data"
watermark_table_path = "Tables/bronze/watermark_table"

# Check if the Bronze table exists
if DeltaTable.isDeltaTable(spark, bronze_path):
    bronze_tbl = DeltaTable.forPath(spark, bronze_path)
    wat_mark_tb= DeltaTable.forPath(spark, watermark_table_path)
        
    # Find max timestamp in existing watermark table.
    last_watermark = wat_mark_tb.toDF().filter(col("TableName") == 'weather_data').select("WatermarkValue").collect()[0][0]
    print(f"Last watermark -->: {last_watermark}")
    incremental_df = new_df.filter(col("timestamp") > last_watermark)
    #max_ts = bronze_tbl.toDF().agg(max("timestamp")).collect()[0][0]
    #incremental_df = new_df.filter(col("timestamp") > lit(max_ts))
else:
    incremental_df = new_df

# Add partition columns -> only add partition to more than 10 records.
incremental_df = (
    incremental_df
        .withColumn("year", year("timestamp"))
        .withColumn("month", month("timestamp"))
)

try:
    # Append new data
    incremental_df.write.format("delta").partitionBy("year", "month").mode("append").save(bronze_path)
    logger.info(f"Data appended successfully in bronze path.")
except Exception as e:
    logger.error(f"Error occurred while appending data into bronze path: {str(e)}")

# Update watermark
new_watermark = incremental_df.agg({"timestamp": "max"}).collect()[0][0]
if new_watermark is None:
    logger.info(f"Latest watermark is empty.")
    print("Latest watermark is empty.")
else:
    logger.info(f"Latest watermark -->{new_watermark}")
    spark.sql(f"UPDATE bronze.watermark_table SET WatermarkValue = '{new_watermark}' WHERE TableName = 'weather_data'")


# ##### **Step 4 — Perform Hourly Aggregation (Silver Layer)**

# In[6]:


from pyspark.sql.functions import round, col
try:
    bronze_df = spark.read.format("delta").load(bronze_path)
except Exception as e:
    logger.error(f"Error occurred while reading data from bronze path: {str(e)}")
silver_df = (
         bronze_df
        .withColumn("event_time", to_timestamp("timestamp"))
        .groupBy(
            "city",
            window(col("event_time"), "1 hour")
        )
        .agg(
            avg("temperature").alias("avg_temperature"),
            max("temperature").alias("max_temperature"),
            avg("humidity").alias("avg_humidity"),
            avg("windspeed").alias("avg_windspeed"),
            count("*").alias("record_count")
        )
        .select(
            col("city"),
            col("window.start").alias("hour_start"),
            col("window.end").alias("hour_end"),
            "avg_temperature", "avg_humidity", "avg_windspeed", "max_temperature","record_count"
        )
    )

silver_df = silver_df.withColumn("avg_temperature", round(silver_df["avg_temperature"], 2))
silver_df = silver_df.withColumn("avg_windspeed", round(silver_df["avg_windspeed"], 2))
silver_df = silver_df.withColumn("avg_humidity", round(silver_df["avg_humidity"], 2))


# ##### **Step 5 — Merge Incremental Aggregation into Silver Table**

# In[7]:


silver_path = "Tables/silver/weather_hourly"
if DeltaTable.isDeltaTable(spark, silver_path):
    silver_tbl = DeltaTable.forPath(spark, silver_path)
    silver_tbl.alias("tgt").merge(
        silver_df.alias("src"),
        "tgt.city = src.city AND tgt.hour_start = src.hour_start"
    ).whenMatchedUpdate(set={
        "avg_temperature": "src.avg_temperature",
        "max_temperature": "src.max_temperature",
        "avg_humidity": "src.avg_humidity",
        "avg_windspeed": "src.avg_windspeed",
        "record_count": "src.record_count"
    }).whenNotMatchedInsertAll().execute()
else:
    try:
        logger.info("Performing initial data load on silver path.")
        silver_df.write.format("delta").mode("overwrite").save(silver_path)
    except Exception as e:
        logger.error(f"Error occurred while writing data from silver path: {str(e)}")


# In[8]:


# Optimize table for faster read and merge performance
#spark.sql(f"OPTIMIZE delta.`{silver_path}`ZORDER BY (city)")
try:
    spark.read.format("delta").load(silver_path).orderBy(asc("city"), desc("hour_start")).show(truncate=False)
except Exception as e:
    logger.error(f"Error occurred while reading data from silver path: {str(e)}")


# ##### **Read and Inspect Logs**

# In[9]:


# Read today’s logs
#logger.read_logs()
# Read ERROR logs only
#logger.read_logs(level_filter="ERROR")
# Show last 5 log lines
#logger.read_logs(tail=5)
# Read logs from a specific date (e.g., yesterday)
#logger.read_logs(date="2025-11-06")
# List all log files available
#logger.list_log_files()

