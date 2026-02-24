"""Инициализация топиков Kafka при запуске pipeline.

Скрипт создаёт все необходимые топики с параметрами репликации,
соответствующими режиму запуска (single или cluster).
Запускается как init-контейнер перед стартом сервисов pipeline.
"""

import os
import sys
import time

from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka.error import KafkaException

# ============================================================
# Считываем конфигурацию из переменных окружения
# ============================================================

KAFKA_BOOTSTRAP_SERVERS: str = os.environ.get(
    "KAFKA_BOOTSTRAP_SERVERS", "kafka-1:9092"
)
KAFKA_MODE: str = os.environ.get("KAFKA_MODE", "single")

# ============================================================
# Параметры репликации в зависимости от режима запуска
# ============================================================

if KAFKA_MODE == "cluster":
    # Кластерный режим: высокая надёжность с тремя репликами
    REPLICATION_FACTOR: int = 3
    MIN_INSYNC_REPLICAS: int = 2
    ACKS: str = "all"
else:
    # Одиночный режим: минимальная конфигурация для разработки
    REPLICATION_FACTOR = 1
    MIN_INSYNC_REPLICAS = 1
    ACKS = "1"

NUM_PARTITIONS: int = 3

# Имена всех топиков pipeline
TOPIC_NAMES: list[str] = [
    "raw-data",
    "processed-data",
    "ml-results",
    "viz-data",
    "alerts",
]

# Код ошибки Kafka: топик уже существует (не является ошибкой)
TOPIC_ALREADY_EXISTS_CODE: int = 36


def wait_for_kafka(
    admin: AdminClient,
    max_retries: int = 30,
    delay_sec: float = 5.0,
) -> bool:
    """Ожидает доступности Kafka брокера с повторными попытками.

    Args:
        admin: административный клиент Kafka
        max_retries: максимальное число попыток подключения
        delay_sec: пауза между попытками в секундах

    Returns:
        True если брокер доступен, False если попытки исчерпаны
    """
    print("Ожидание готовности Kafka...")

    for attempt in range(1, max_retries + 1):
        try:
            # list_topics с коротким таймаутом — надёжный способ проверки
            metadata = admin.list_topics(timeout=5)
            if metadata is not None:
                print(
                    f"Kafka готова! "
                    f"(попытка {attempt}/{max_retries})"
                )
                return True
        except Exception as exc:
            print(
                f"  Попытка {attempt}/{max_retries}: Kafka недоступна — {exc}"
            )

        if attempt < max_retries:
            time.sleep(delay_sec)

    return False


def create_topics(admin: AdminClient) -> None:
    """Создаёт все топики pipeline с нужными параметрами репликации.

    Топики, которые уже существуют, пропускаются без ошибки.

    Args:
        admin: административный клиент Kafka
    """
    print(
        f"Создание топиков "
        f"(RF={REPLICATION_FACTOR}, ISR={MIN_INSYNC_REPLICAS}, partitions=3)..."
    )

    # Получаем список уже существующих топиков
    existing_topics: set[str] = set()
    try:
        metadata = admin.list_topics(timeout=10)
        existing_topics = set(metadata.topics.keys())
    except Exception as exc:
        print(f"Предупреждение: не удалось получить список топиков — {exc}")

    # Формируем список топиков для создания
    new_topics: list[NewTopic] = []
    for topic_name in TOPIC_NAMES:
        if topic_name in existing_topics:
            print(f"  Топик '{topic_name}' уже существует")
            continue

        new_topic = NewTopic(
            topic=topic_name,
            num_partitions=NUM_PARTITIONS,
            replication_factor=REPLICATION_FACTOR,
            config={
                "min.insync.replicas": str(MIN_INSYNC_REPLICAS),
                # Автоматическое создание топиков отключено — только явное
                "cleanup.policy": "delete",
                # Хранить данные 24 часа
                "retention.ms": str(24 * 60 * 60 * 1000),
            },
        )
        new_topics.append(new_topic)

    if not new_topics:
        # Все топики уже существуют — ничего создавать не нужно
        return

    # Отправляем запрос на создание топиков
    futures = admin.create_topics(new_topics)

    # Обрабатываем результаты создания
    for topic_name, future in futures.items():
        try:
            # Блокируем выполнение до завершения операции
            future.result()
            print(
                f"  Топик '{topic_name}' создан "
                f"(RF={REPLICATION_FACTOR}, min.insync={MIN_INSYNC_REPLICAS})"
            )
        except KafkaException as exc:
            # Проверяем код ошибки: 36 = TopicAlreadyExists
            kafka_error = exc.args[0]
            if kafka_error.code() == TOPIC_ALREADY_EXISTS_CODE:
                print(f"  Топик '{topic_name}' уже существует")
            else:
                print(
                    f"  Ошибка создания топика '{topic_name}': {exc}"
                )
                raise
        except Exception as exc:
            print(f"  Непредвиденная ошибка при создании топика '{topic_name}': {exc}")
            raise


def main() -> None:
    """Точка входа: ждёт Kafka, создаёт топики, выводит итоговую конфигурацию."""
    print("=" * 60)
    print("  Инициализация топиков Kafka")
    print("=" * 60)
    print(f"Режим запуска: {KAFKA_MODE}")
    print(f"Подключение к Kafka: {KAFKA_BOOTSTRAP_SERVERS}")

    # Создаём административный клиент
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})

    # Ожидаем готовности Kafka
    kafka_ready = wait_for_kafka(admin, max_retries=30, delay_sec=5.0)
    if not kafka_ready:
        print(
            f"Ошибка: не удалось подключиться к Kafka по адресу "
            f"'{KAFKA_BOOTSTRAP_SERVERS}' после 30 попыток. "
            f"Проверьте настройки брокера."
        )
        sys.exit(1)

    # Создаём топики
    try:
        create_topics(admin)
    except Exception as exc:
        print(f"Критическая ошибка при создании топиков: {exc}")
        sys.exit(1)

    print("Все топики успешно инициализированы!")
    print("")
    print("Конфигурация:")
    print(f"  Режим: {KAFKA_MODE}")
    print(f"  Replication Factor: {REPLICATION_FACTOR}")
    print(f"  min.insync.replicas: {MIN_INSYNC_REPLICAS}")
    print(f"  acks (для продюсеров): {ACKS}")
    print("=" * 60)


if __name__ == "__main__":
    main()
