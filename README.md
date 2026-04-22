# goit-de-hw-06

Домашнє завдання 6 з курсу Data Engineering (GoIT Neoversity).
Тема: **Spark Structured Streaming + Apache Kafka**.

Завдання: читати потік даних з датчиків (той самий топік `building_sensors_zhuk_liudmyla`, що й у ДЗ-5), рахувати ковзне середнє температури/вологості (sliding window), крос-джоїнити з правилами з `alerts_conditions.csv` і постити алерти у вихідний топік `alerts_zhuk_liudmyla`.

## Структура проєкту

```
goit-de-hw-06/
├── config.py             # bootstrap, імена топіків, параметри вікна
├── alerts_conditions.csv # правила алертів (id, мін/макс по humidity/temperature, code, message)
├── create_topics.py      # створити вхідний і вихідний топіки
├── producer.py           # імітує один датчик (копія з ДЗ-5)
├── streaming.py          # Spark Structured Streaming — основний код
├── alert_consumer.py     # простий consumer вихідного топіку (для демонстрації)
├── run.sh                # хелпер: setup/producer/streaming/alerts/…
├── requirements.txt      # pyspark==3.5.3 + kafka-python
├── screenshots/
│   ├── p1_producers.png  # два producer'и одночасно пишуть у building_sensors (склеєно з двох терміналів)
│   └── p2_alerts.png     # alert_consumer.py — отримане повідомлення з alerts_*
└── README.md
```

## Передумови

- **Docker** з Kafka з ДЗ-5 (можна перевикористати docker-compose там же).
- **Python 3.9+**, **Java 17** (із ДЗ-3/4; `openjdk@17` через Homebrew).

## Запуск

### 0. Підняти Kafka (якщо не піднято)

```bash
bash run.sh kafka-up      # cd ../goit-de-hw-05 && docker compose up -d
```

### 1. Створити топіки (вхід + вихід)

```bash
bash run.sh setup
```

Створюються (або reuse) `building_sensors_zhuk_liudmyla` і новий `alerts_zhuk_liudmyla`.

### 2. Датчики (у двох або більше терміналах)

Terminal A:
```bash
bash run.sh producer
```
Terminal B (інший термінал):
```bash
bash run.sh producer
```

Кожен запуск — окремий `sensor-xxxxxxxx`, пише у `building_sensors_zhuk_liudmyla` раз на 1.5 с.

### 3. Streaming-джоб

Terminal C:
```bash
bash run.sh streaming
```

При першому запуску `pyspark` через `--packages` завантажить Kafka-конектор `spark-sql-kafka-0-10_2.12:3.5.3` у `~/.ivy2/` (1-2 хвилини), потім стартує Streaming-застосунок.
У консоль друкуються мікропартії з алертами (`console` sink), одночасно ті самі записи пишуться у Kafka-топік `alerts_zhuk_liudmyla`.

### 4. Consumer вихідних алертів

Terminal D:
```bash
bash run.sh alerts
```

Підписується на `alerts_zhuk_liudmyla` і друкує кожне повідомлення — зручно для перевірки та скриншота.

## Пайплайн у `streaming.py`

1. **Read**: `readStream.format("kafka").option("subscribe", "building_sensors_...")`.
2. **Parse**: `value AS STRING` → `from_json` за схемою `sensor_id, timestamp, temperature, humidity` → приведення `event_ts` до `timestamp`.
3. **Window aggregation**: `withWatermark("event_ts", "10 seconds")` → `groupBy(window("event_ts", "1 minute", "30 seconds"))` → `avg(temperature)`, `avg(humidity)`.
4. **Load rules**: `alerts_conditions.csv` зчитаний як статичний DataFrame. Сентинел `-999` замінюється на `±1e9`, щоб `BETWEEN` коректно ігнорував відповідну сторону умови.
5. **Cross join**: агрегований стрім × `broadcast(conditions_bounded)` → фільтр `t_avg BETWEEN temperature_min AND temperature_max AND h_avg BETWEEN humidity_min AND humidity_max`.
6. **Output**: одночасно дві приймачі — `console` (для візуалізації в скриншоті) і `kafka` у топік `alerts_zhuk_liudmyla`.

Формат повідомлення у Kafka:
```json
{
  "window": {"start": "2026-04-22 10:30:00", "end": "2026-04-22 10:31:00"},
  "t_avg": "42.35",
  "h_avg": "57.80",
  "code": "104",
  "message": "It's too hot",
  "timestamp": "2026-04-22 10:30:43.128"
}
```

## Скриншоти

- `screenshots/p1_producers.png` — горизонтально склеєні два термінали з незалежно запущеними `producer.py` (sensor-`52a4f332` і sensor-`be9dd3c7`). Timestamp'и подій перекриваються (≈15:40:40–15:40:42 UTC), тож продюсери працювали одночасно й обоє публікували у `building_sensors_zhuk_liudmyla`.
- `screenshots/p2_alerts.png` — `alert_consumer.py` підписаний на `alerts_zhuk_liudmyla` і приймає повідомлення про алерт `code=102 "It's too wet"`: підтвердження, що Spark-джоб запускав фільтр і слав результат у вихідний топік.
