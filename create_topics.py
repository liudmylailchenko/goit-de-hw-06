"""
Створює вхідний та вихідний топіки (якщо їх ще немає).
Використовуємо той самий building_sensors_zhuk_liudmyla, що й у ДЗ-5, плюс
новий alerts_zhuk_liudmyla для виходу Spark-джобу.
"""
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from config import BOOTSTRAP_SERVERS, NAME_SUFFIX, TOPIC_SENSORS, TOPIC_ALERTS


def main() -> None:
    admin_client = KafkaAdminClient(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        client_id="hw06-admin",
    )

    for topic_name in (TOPIC_SENSORS, TOPIC_ALERTS):
        try:
            admin_client.create_topics(
                new_topics=[NewTopic(name=topic_name, num_partitions=2, replication_factor=1)],
                validate_only=False,
            )
            print(f"Створено топік: {topic_name}")
        except TopicAlreadyExistsError:
            print(f"Топік уже існує: {topic_name}")

    print(f"\nТопіки з суфіксом {NAME_SUFFIX}:")
    [print(t) for t in admin_client.list_topics() if NAME_SUFFIX in t]
    admin_client.close()


if __name__ == "__main__":
    main()
