"""
Spark Structured Streaming джоб для ДЗ-6.

Пайплайн:
  Kafka(building_sensors_zhuk_liudmyla)
   -> parseJSON(sensor_id, timestamp, temperature, humidity)
   -> watermark(10s) + window(1 min, slide 30 s)
   -> avg(temperature), avg(humidity)
   -> crossJoin зі статичним DF з alerts_conditions.csv
   -> filter: t_avg у [temperature_min; temperature_max]
              АБО h_avg у [humidity_min; humidity_max]
              (-999 означає «цей бік ігнорується»)
   -> Kafka(alerts_zhuk_liudmyla) + console sink (для демо-скриншотів)

Запуск через run.sh — він передає потрібні --packages та виставляє JAVA_HOME.
"""
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType
)

from config import (
    BOOTSTRAP_SERVERS,
    TOPIC_SENSORS,
    TOPIC_ALERTS,
    WINDOW_DURATION,
    SLIDING_INTERVAL,
    WATERMARK_DURATION,
)

HERE = Path(__file__).resolve().parent


def build_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("goit-de-hw-06")
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )


def load_alerts_conditions(spark: SparkSession):
    """Читаємо alerts_conditions.csv як статичний DataFrame."""
    schema = StructType([
        StructField("id", IntegerType(), nullable=False),
        StructField("humidity_min", DoubleType(), nullable=False),
        StructField("humidity_max", DoubleType(), nullable=False),
        StructField("temperature_min", DoubleType(), nullable=False),
        StructField("temperature_max", DoubleType(), nullable=False),
        StructField("code", IntegerType(), nullable=False),
        StructField("message", StringType(), nullable=False),
    ])

    return (
        spark.read
        .option("header", "true")
        .schema(schema)
        .csv(str(HERE / "alerts_conditions.csv"))
    )


def main() -> None:
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    # ---- 1. Вхідний потік з Kafka ------------------------------------------
    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
        .option("subscribe", TOPIC_SENSORS)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    sensor_schema = StructType([
        StructField("sensor_id", StringType(), nullable=False),
        StructField("timestamp", StringType(), nullable=False),
        StructField("temperature", DoubleType(), nullable=False),
        StructField("humidity", DoubleType(), nullable=False),
    ])

    parsed = (
        raw.selectExpr("CAST(value AS STRING) AS json")
        .select(F.from_json("json", sensor_schema).alias("d"))
        .select(
            F.col("d.sensor_id").alias("sensor_id"),
            F.to_timestamp("d.timestamp").alias("event_ts"),
            F.col("d.temperature").alias("temperature"),
            F.col("d.humidity").alias("humidity"),
        )
    )

    # ---- 2. Sliding-window агрегація ---------------------------------------
    aggregated = (
        parsed
        .withWatermark("event_ts", WATERMARK_DURATION)
        .groupBy(F.window("event_ts", WINDOW_DURATION, SLIDING_INTERVAL))
        .agg(
            F.avg("temperature").alias("t_avg"),
            F.avg("humidity").alias("h_avg"),
        )
    )

    # ---- 3. Статичний DF з умовами -----------------------------------------
    conditions = load_alerts_conditions(spark)
    print("[streaming] alerts_conditions:")
    conditions.show(truncate=False)

    # ---- 4. Cross join + фільтр --------------------------------------------
    # -999 означає «цей бік умови не перевіряємо», тож замінимо на ±Infinity
    SENTINEL = -999.0
    BIG = 1e9

    conditions_bounded = (
        conditions
        .withColumn(
            "temperature_min",
            F.when(F.col("temperature_min") == SENTINEL, F.lit(-BIG))
             .otherwise(F.col("temperature_min")),
        )
        .withColumn(
            "temperature_max",
            F.when(F.col("temperature_max") == SENTINEL, F.lit(BIG))
             .otherwise(F.col("temperature_max")),
        )
        .withColumn(
            "humidity_min",
            F.when(F.col("humidity_min") == SENTINEL, F.lit(-BIG))
             .otherwise(F.col("humidity_min")),
        )
        .withColumn(
            "humidity_max",
            F.when(F.col("humidity_max") == SENTINEL, F.lit(BIG))
             .otherwise(F.col("humidity_max")),
        )
    )

    alerts = (
        aggregated.crossJoin(F.broadcast(conditions_bounded))
        .where(
            (F.col("t_avg").between(F.col("temperature_min"), F.col("temperature_max")))
            & (F.col("h_avg").between(F.col("humidity_min"), F.col("humidity_max")))
        )
        .select(
            F.struct(
                F.col("window.start").cast("string").alias("start"),
                F.col("window.end").cast("string").alias("end"),
            ).alias("window"),
            F.round("t_avg", 2).cast("string").alias("t_avg"),
            F.round("h_avg", 2).cast("string").alias("h_avg"),
            F.col("code").cast("string").alias("code"),
            F.col("message"),
            F.current_timestamp().cast("string").alias("timestamp"),
        )
    )

    # ---- 5. Запис в Kafka + console (для скриншотів) -----------------------
    kafka_payload = alerts.select(
        F.to_json(F.struct("*")).alias("value")
    )

    q_console = (
        alerts.writeStream
        .outputMode("append")
        .format("console")
        .option("truncate", "false")
        .option("numRows", 20)
        .trigger(processingTime="15 seconds")
        .start()
    )

    q_kafka = (
        kafka_payload.writeStream
        .outputMode("append")
        .format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
        .option("topic", TOPIC_ALERTS)
        .option("checkpointLocation", str(HERE / "checkpoints" / "alerts"))
        .trigger(processingTime="15 seconds")
        .start()
    )

    print(f"[streaming] subscribed: {TOPIC_SENSORS}")
    print(f"[streaming] publishing alerts to: {TOPIC_ALERTS}")
    print(f"[streaming] window={WINDOW_DURATION} slide={SLIDING_INTERVAL} "
          f"watermark={WATERMARK_DURATION}")
    print("[streaming] Ctrl+C to stop.\n")

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
