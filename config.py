"""
Спільна конфігурація для ДЗ-6.
Перевикористовуємо Kafka, запущений в ДЗ-5 (docker compose) і топік
building_sensors_zhuk_liudmyla. Вихідний (alert) топік — новий.
"""
import os

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

NAME_SUFFIX = "_zhuk_liudmyla"

TOPIC_SENSORS = f"building_sensors{NAME_SUFFIX}"     # вхід (від producer.py)
TOPIC_ALERTS = f"alerts{NAME_SUFFIX}"                 # вихід Spark-джобу

# Вікно агрегації (за ТЗ)
WINDOW_DURATION = "1 minute"
SLIDING_INTERVAL = "30 seconds"
WATERMARK_DURATION = "10 seconds"

# Інтервал генерації у producer.py
PRODUCE_INTERVAL_SEC = 1.5

# Діапазон згенерованих показників
TEMPERATURE_RANGE = (25.0, 45.0)
HUMIDITY_RANGE = (15.0, 85.0)
