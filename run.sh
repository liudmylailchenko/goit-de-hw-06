#!/usr/bin/env bash
# Хелпер для ДЗ-6.
# Використання:
#   bash run.sh setup     # Python venv + створити топіки (Kafka очікується вже піднятим з ДЗ-5)
#   bash run.sh topics    # лише перевірити/створити топіки
#   bash run.sh producer  # один датчик (як у ДЗ-5)
#   bash run.sh streaming # PySpark streaming джоб (основний код)
#   bash run.sh alerts    # споживач вихідного топіку (для скриншота)
#   bash run.sh kafka-up  # ⇢ cd ../goit-de-hw-05 && docker compose up -d
#   bash run.sh kafka-down

set -e
cd "$(dirname "$0")"

VENV=".venv"
KAFKA_CONNECTOR="org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"

activate_venv() {
  if [ ! -d "$VENV" ]; then
    python3 -m venv "$VENV"
    # shellcheck disable=SC1091
    source "$VENV/bin/activate"
    pip install --quiet --upgrade pip
    pip install --quiet -r requirements.txt
  else
    # shellcheck disable=SC1091
    source "$VENV/bin/activate"
  fi
}

export_java() {
  if command -v brew >/dev/null 2>&1 && brew --prefix openjdk@17 >/dev/null 2>&1; then
    export JAVA_HOME="$(brew --prefix openjdk@17)"
    export PATH="$JAVA_HOME/bin:$PATH"
  fi
  export SPARK_LOCAL_IP=127.0.0.1
  export SPARK_LOCAL_HOSTNAME=localhost
}

case "${1:-}" in
  setup)
    activate_venv
    python create_topics.py
    ;;
  topics)
    activate_venv
    python create_topics.py
    ;;
  producer)
    activate_venv
    python producer.py
    ;;
  streaming|stream)
    activate_venv
    export_java
    # --packages авто-завантажить Kafka-конектор у ~/.ivy2 при першому запуску
    export PYSPARK_SUBMIT_ARGS="--packages ${KAFKA_CONNECTOR} pyspark-shell"
    python streaming.py
    ;;
  alerts|consumer)
    activate_venv
    python alert_consumer.py
    ;;
  kafka-up)
    cd ../goit-de-hw-05
    docker compose up -d
    ;;
  kafka-down)
    cd ../goit-de-hw-05
    docker compose down
    ;;
  *)
    echo "Usage: bash run.sh {setup|topics|producer|streaming|alerts|kafka-up|kafka-down}"
    exit 1
    ;;
esac
