"""Базовые классы продюсера и консьюмера Kafka.

Определяет абстрактный интерфейс и общую логику для конкретных реализаций
сервисов pipeline обнаружения мошенничества.
"""

import json
import logging
from abc import ABC, abstractmethod

from confluent_kafka import KafkaError

from .config import ConsumerConfig, ProducerConfig
from .kafka import create_consumer, create_producer, delivery_report
from .logging_utils import setup_logger


class BaseProducer(ABC):
    """Абстрактный базовый класс для продюсеров Kafka.

    Инкапсулирует логику создания соединения, сериализации сообщений,
    подсчёта статистики и корректного завершения работы.
    """

    def __init__(self, config: ProducerConfig) -> None:
        """Инициализирует продюсера с заданной конфигурацией.

        Args:
            config: конфигурация продюсера
        """
        self._config = config
        self._producer = create_producer(config)
        self._logger: logging.Logger = setup_logger(self.__class__.__name__)
        self._sent_count: int = 0
        self._error_count: int = 0

    def produce(self, topic: str, value: dict, key: str | None = None) -> bool:
        """Сериализует словарь и отправляет сообщение в указанный топик.

        Args:
            topic: название топика Kafka
            value: данные сообщения в виде словаря (будут сериализованы в JSON)
            key: необязательный ключ сообщения для партиционирования

        Returns:
            True при успешной постановке в очередь, False при ошибке
        """
        try:
            serialized_value = json.dumps(value, ensure_ascii=False).encode("utf-8")
            encoded_key = key.encode("utf-8") if key is not None else None

            self._producer.produce(
                topic=topic,
                value=serialized_value,
                key=encoded_key,
                callback=delivery_report,
            )
            # Обрабатываем накопившиеся события доставки без блокировки
            self._producer.poll(0)
            self._sent_count += 1
            return True

        except BufferError:
            self._logger.error(
                "Очередь продюсера переполнена. Ожидание освобождения буфера..."
            )
            self._producer.flush()
            self._error_count += 1
            return False

        except Exception as exc:
            self._logger.error(
                f"Ошибка при отправке сообщения в топик '{topic}': {exc}"
            )
            self._error_count += 1
            return False

    def flush(self) -> None:
        """Блокирует выполнение до тех пор, пока все сообщения не будут доставлены."""
        self._producer.flush()

    @abstractmethod
    def run(self) -> None:
        """Основной цикл работы продюсера. Должен быть реализован в подклассе."""
        raise NotImplementedError("Метод run() должен быть реализован в подклассе")

    def close(self) -> None:
        """Сбрасывает буфер и завершает работу продюсера."""
        self.flush()
        self._logger.info("Продюсер завершил работу")

    def _stats(self) -> dict:
        """Возвращает статистику работы продюсера.

        Returns:
            Словарь с количеством отправленных сообщений и ошибок
        """
        return {
            "messages_sent": self._sent_count,
            "errors": self._error_count,
        }


class BaseConsumer(ABC):
    """Абстрактный базовый класс для консьюмеров Kafka.

    Инкапсулирует логику подключения к топикам, основной цикл опроса
    и корректное завершение работы.
    """

    def __init__(self, config: ConsumerConfig, topics: list[str]) -> None:
        """Инициализирует консьюмера и подписывается на указанные топики.

        Args:
            config: конфигурация консьюмера
            topics: список названий топиков для подписки
        """
        self._config = config
        self._consumer = create_consumer(config)
        self._topics = topics
        self._logger: logging.Logger = setup_logger(self.__class__.__name__)

        self._consumer.subscribe(topics)
        self._logger.info(
            f"Консьюмер подписан на топики: {', '.join(topics)}"
        )

    @abstractmethod
    def process_message(self, message: dict) -> dict | None:
        """Обрабатывает одно сообщение из топика. Должен быть реализован в подклассе.

        Args:
            message: десериализованное содержимое сообщения

        Returns:
            Результат обработки или None, если сообщение пропускается
        """

    def run(self) -> None:
        """Запускает основной цикл опроса топиков Kafka.

        Непрерывно опрашивает брокер, десериализует сообщения и передаёт их
        в process_message(). Завершается при нажатии Ctrl+C.
        """
        self._logger.info("Консьюмер запущен. Ожидание сообщений...")
        try:
            while True:
                msg = self._consumer.poll(1.0)

                if msg is None:
                    # Таймаут опроса истёк — нет новых сообщений
                    continue

                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        # Достигнут конец партиции — это штатная ситуация
                        self._logger.debug(
                            f"Достигнут конец партиции {msg.partition()} "
                            f"топика '{msg.topic()}'"
                        )
                    else:
                        self._logger.error(
                            f"Ошибка Kafka при чтении из топика '{msg.topic()}': "
                            f"{msg.error()}"
                        )
                    continue

                try:
                    raw_value = msg.value()
                    if raw_value is None:
                        self._logger.warning(
                            f"Получено пустое сообщение из топика '{msg.topic()}'"
                        )
                        continue

                    decoded = json.loads(raw_value.decode("utf-8"))
                    self.process_message(decoded)

                except json.JSONDecodeError as exc:
                    self._logger.error(
                        f"Ошибка десериализации JSON сообщения "
                        f"из топика '{msg.topic()}': {exc}"
                    )
                except Exception as exc:
                    self._logger.error(
                        f"Непредвиденная ошибка при обработке сообщения "
                        f"из топика '{msg.topic()}': {exc}"
                    )

        except KeyboardInterrupt:
            self._logger.info(
                "Получен сигнал завершения (Ctrl+C). Останавливаем консьюмер..."
            )
        finally:
            self.close()

    def close(self) -> None:
        """Закрывает соединение с Kafka и освобождает ресурсы."""
        self._consumer.close()
        self._logger.info("Консьюмер завершил работу")
