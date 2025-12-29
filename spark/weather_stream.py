from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, struct, to_json, array
from pyspark.sql.types import *

# 1. Initialize Spark Session
spark = SparkSession.builder \
    .appName("WeatherSparkStreaming") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# 2. Define Schema to match the Producer's JSON
schema = StructType([
    StructField("region", StringType()),
    StructField("timestamp", LongType()),
    StructField("temp", DoubleType()),
    StructField("feels_like", DoubleType()),
    StructField("humidity", IntegerType()),
    StructField("pressure", IntegerType()),
    StructField("wind_speed", DoubleType()),
    StructField("wind_deg", IntegerType()),
    StructField("visibility", IntegerType())
])

# 3. Read from Kafka (weather-raw)
raw_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "weather-raw") \
    .option("startingOffsets", "latest") \
    .load()

# 4. Parse JSON Data
parsed_df = raw_df.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

# 5. Select Specific Features
features_df = parsed_df.select(
    col("region"),
    col("timestamp"),
    col("temp"),
    col("feels_like"),
    col("humidity"),
    col("wind_speed"),
    col("wind_deg"),
    col("visibility"),
    col("pressure")
)

# 6. Format Output Structure (Array of features)
output_df = features_df.selectExpr(
    "region",
    "timestamp",
    """
    array(
      temp,
      feels_like,
      humidity,
      wind_speed,
      wind_deg,
      visibility,
      pressure
    ) as feature_row
    """
)
# 7. Write to Kafka (weather-clean)
query = output_df.selectExpr(
    "region AS key",               
    "to_json(struct(*)) AS value"
).writeStream \
 .format("kafka") \
 .option("kafka.bootstrap.servers", "kafka:9092") \
 .option("topic", "weather-clean") \
 .option("checkpointLocation", "/tmp/weather-checkpoint") \
 .outputMode("append") \
 .start()

query.awaitTermination()