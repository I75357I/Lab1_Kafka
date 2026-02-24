"""Продюсер транзакций для топика raw-data.

Читает транзакции из Parquet-файла и публикует их в Kafka
с заданной скоростью и стартовой позицией, определяемой зерном генератора.
"""

import random
import time
from datetime import datetime

import pandas as pd

from services.common.base import BaseProducer
from services.common.config import ProducerConfig, TopicConfig


class TransactionProducer(BaseProducer):
    """Продюсер транзакций из Parquet-датасета в топик raw-data.

    Поддерживает три режима скорости отправки:
    - ``fixed``: фиксированная задержка между сообщениями
    - ``random``: случайная задержка в заданном диапазоне
    - ``burst``: без задержки, максимальная скорость

    Args:
        config: конфигурация продюсера с параметрами датасета и скорости
    """

    def __init__(self, config: ProducerConfig) -> None:
        """Инициализирует продюсера, загружает датасет и устанавливает стартовую позицию.

        Args:
            config: конфигурация продюсера
        """
        super().__init__(config)
        # Загружаем датасет транзакций из Parquet-файла
        self._df: pd.DataFrame = self._load_dataset()
        # Вычисляем стартовую позицию на основе зерна генератора
        self._index: int = (config.producer_seed * 1000) % len(self._df)
        self._logger.info(
            f"Стартовая позиция в датасете: {self._index} "
            f"(зерно={config.producer_seed}, "
            f"всего строк={len(self._df)})"
        )

    def _load_dataset(self) -> pd.DataFrame:
        """Загружает Parquet-файл с транзакциями в датафрейм.

        Returns:
            Датафрейм с транзакциями

        Raises:
            SystemExit: если файл не найден или повреждён
        """
        data_path = self._config.data_path
        try:
            df = pd.read_parquet(data_path)
            self._logger.info(
                f"Загружено {len(df)} транзакций из {data_path}"
            )
            return df
        except FileNotFoundError:
            self._logger.error(
                f"Файл с данными не найден: {data_path}. "
                f"Убедитесь, что данные смонтированы в контейнер."
            )
            raise
        except Exception as exc:
            self._logger.error(
                f"Ошибка при загрузке датасета из {data_path}: {exc}"
            )
            raise

    def _next_transaction(self) -> dict:
        """Возвращает следующую транзакцию из датасета и сдвигает индекс.

        Индекс циклически обходит датасет: при достижении конца
        начинает сначала.

        Returns:
            Словарь с полями транзакции, приведёнными к нужным типам
        """
        row = self._df.iloc[self._index]
        # Циклический переход к следующей строке
        self._index = (self._index + 1) % len(self._df)

        # Обрабатываем event_time — может быть строкой, datetime или Timestamp
        event_time_raw = row.get("event_time", "")
        if isinstance(event_time_raw, (pd.Timestamp, datetime)):
            event_time_str = event_time_raw.isoformat()
        else:
            event_time_str = str(event_time_raw)

        return {
            "transaction_id": str(row.get("transaction_id", "")),
            "event_time": event_time_str,
            "amount": float(row.get("amount", 0.0)),
            "merchant_category": str(row.get("merchant_category", "")),
            "country": str(row.get("country", "")),
            "device_risk_score": float(row.get("device_risk_score", 0.0)),
            "is_fraud": int(row.get("is_fraud", 0)),
        }

    def _sleep_between_messages(self) -> None:
        """Реализует паузу между отправками в зависимости от режима скорости.

        Режимы:
        - ``fixed``: спит ровно ``sleep_ms`` миллисекунд
        - ``random``: спит случайное время от ``sleep_ms_min`` до ``sleep_ms_max``
        - ``burst`` (и всё остальное): без паузы
        """
        mode = self._config.speed_mode

        if mode == "fixed":
            time.sleep(self._config.sleep_ms / 1000.0)
        elif mode == "random":
            delay_ms = random.uniform(
                self._config.sleep_ms_min,
                self._config.sleep_ms_max,
            )
            time.sleep(delay_ms / 1000.0)
        # В режиме "burst" (или любом неизвестном) паузы нет

    def run(self) -> None:
        """Запускает бесконечный цикл публикации транзакций в Kafka.

        Каждые 100 сообщений выводит статистику скорости отправки.
        Корректно обрабатывает KeyboardInterrupt и завершает работу.
        """
        self._logger.info(
            f"Продюсер {self._config.client_id} запущен | "
            f"Режим скорости: {self._config.speed_mode} | "
            f"Топик: {TopicConfig.RAW_DATA}"
        )

        # Счётчики для расчёта скорости
        message_count: int = 0
        speed_window_start: float = time.monotonic()
        speed_window_count: int = 0

        try:
            while True:
                # Получаем следующую транзакцию из датасета
                transaction = self._next_transaction()

                # Публикуем в топик raw-data, ключ — ID транзакции
                self.produce(
                    topic=TopicConfig.RAW_DATA,
                    value=transaction,
                    key=transaction["transaction_id"],
                )

                message_count += 1
                speed_window_count += 1

                # Каждые 100 сообщений логируем статистику
                if message_count % 100 == 0:
                    elapsed = time.monotonic() - speed_window_start
                    speed = speed_window_count / elapsed if elapsed > 0 else 0.0

                    self._logger.info(
                        f"Продюсер {self._config.client_id} | "
                        f"Отправлено: {message_count} | "
                        f"Режим: {self._config.speed_mode} | "
                        f"Скорость: {speed:.1f} msg/s"
                    )

                    # Сбрасываем счётчик окна скорости
                    speed_window_start = time.monotonic()
                    speed_window_count = 0

                # Пауза между сообщениями согласно режиму скорости
                self._sleep_between_messages()

        except KeyboardInterrupt:
            self._logger.info(
                f"Продюсер {self._config.client_id} получил сигнал завершения. "
                f"Всего отправлено: {message_count} сообщений."
            )
        finally:
            # Гарантированно сбрасываем буфер перед выходом
            self.close()
