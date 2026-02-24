"""Обёртка над клиентом Kafka (confluent-kafka).

Предоставляет фабричные функции для создания продюсеров, консьюмеров
и административного клиента, а также вспомогательные утилиты.
"""

import time

from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient

from .config import ConsumerConfig, ProducerConfig


def create_producer(config: ProducerConfig) -> Producer:
    """Создаёт и возвращает настроенный экземпляр Kafka Producer.

    Args:
        config: конфигурация продюсера

    Returns:
        Готовый к использованию объект Producer
    """
    producer_config = {
        "bootstrap.servers": config.kafka.bootstrap_servers,
        "client.id": config.client_id,
        "acks": config.kafka.acks,
        "retries": 5,
        "retry.backoff.ms": 500,
        "delivery.timeout.ms": 30000,
    }
    return Producer(producer_config)


def create_consumer(config: ConsumerConfig) -> Consumer:
    """Создаёт и возвращает настроенный экземпляр Kafka Consumer.

    Args:
        config: конфигурация консьюмера

    Returns:
        Готовый к использованию объект Consumer
    """
    consumer_config = {
        "bootstrap.servers": config.kafka.bootstrap_servers,
        "group.id": config.group_id,
        "auto.offset.reset": config.auto_offset_reset,
        "enable.auto.commit": True,
        "session.timeout.ms": 30000,
    }
    return Consumer(consumer_config)


def create_admin_client(bootstrap_servers: str) -> AdminClient:
    """Создаёт и возвращает административный клиент Kafka.

    Args:
        bootstrap_servers: адрес(а) Kafka брокеров

    Returns:
        Экземпляр AdminClient для управления топиками и конфигурацией
    """
    return AdminClient({"bootstrap.servers": bootstrap_servers})


def delivery_report(err, msg) -> None:
    """Коллбэк для обработки отчётов о доставке сообщений.

    Вызывается брокером Kafka после попытки доставки каждого сообщения.
    Выводит сообщение только при ошибке доставки (для уменьшения шума в логах).

    Args:
        err: объект ошибки или None при успешной доставке
        msg: объект сообщения с метаданными о доставке
    """
    if err is not None:
        print(
            f"[ОШИБКА ДОСТАВКИ] Топик '{msg.topic()}' "
            f"[партиция {msg.partition()}]: {err}"
        )


def wait_for_kafka(
    bootstrap_servers: str,
    max_retries: int = 30,
    delay: float = 5.0,
) -> bool:
    """Ожидает доступности Kafka брокера, повторяя попытки подключения.

    Использует AdminClient для проверки доступности кластера.
    Возвращает True при успешном соединении, False если исчерпано
    максимальное число попыток.

    Args:
        bootstrap_servers: адрес(а) Kafka брокеров
        max_retries: максимальное количество попыток подключения
        delay: задержка в секундах между попытками

    Returns:
        True если подключение установлено, False если попытки исчерпаны
    """
    print(f"Проверка доступности Kafka по адресу: {bootstrap_servers}")

    for attempt in range(1, max_retries + 1):
        try:
            admin = create_admin_client(bootstrap_servers)
            # list_topics с небольшим таймаутом — самый надёжный способ проверки
            metadata = admin.list_topics(timeout=5)
            if metadata is not None:
                print(
                    f"Kafka доступна! Подключение установлено "
                    f"(попытка {attempt}/{max_retries})"
                )
                return True
        except Exception as exc:
            print(
                f"Ожидание Kafka... (попытка {attempt}/{max_retries}): {exc}"
            )

        if attempt < max_retries:
            time.sleep(delay)

    print(
        f"Не удалось подключиться к Kafka после {max_retries} попыток. "
        f"Проверьте настройки брокера: {bootstrap_servers}"
    )
    return False
