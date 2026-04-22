"""
Допоміжний consumer — читає топік alerts_zhuk_liudmyla й друкує на екран.
Потрібен для скриншота «відфільтровані дані були послані у відповідний топік».
"""
import json

from kafka import KafkaConsumer

from config import BOOTSTRAP_SERVERS, TOPIC_ALERTS


def main() -> None:
    consumer = KafkaConsumer(
        TOPIC_ALERTS,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id="hw06-alert-consumer",
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )
    print(f"[alert-consumer] Слухаю: {TOPIC_ALERTS}\n")
    try:
        for record in consumer:
            print(f"[{record.topic}] {record.value}")
    except KeyboardInterrupt:
        print("\n[alert-consumer] Зупинено користувачем.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
