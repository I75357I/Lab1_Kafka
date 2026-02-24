"""Консьюмер-процессор данных: валидирует и обогащает транзакции.

Читает сырые транзакции из топика raw-data, валидирует их через Pydantic,
вычисляет производные признаки и публикует обогащённые записи
в топик processed-data.
"""

import json
from datetime import datetime
from math import log1p

from pydantic import BaseModel, ConfigDict, ValidationError

from services.common.base import BaseConsumer
from services.common.config import ConsumerConfig, ProducerConfig, TopicConfig
from services.common.kafka import create_producer


class RawTransaction(BaseModel):
    """Модель сырой транзакции, полученной из топика raw-data.

    Используется для валидации входящих сообщений. Лишние поля игнорируются.

    Attributes:
        transaction_id: уникальный идентификатор транзакции
        event_time: время события в формате ISO 8601
        amount: сумма транзакции в валюте
        merchant_category: категория торговца
        country: страна проведения транзакции
        device_risk_score: оценка риска устройства (0.0 — 1.0)
        is_fraud: метка мошенничества (0 или 1)
    """

    model_config = ConfigDict(extra="ignore")

    transaction_id: str
    event_time: str
    amount: float
    merchant_category: str
    country: str
    device_risk_score: float
    is_fraud: int


class ProcessedTransaction(BaseModel):
    """Модель обогащённой транзакции для публикации в топик processed-data.

    Содержит все поля RawTransaction плюс производные признаки,
    вычисленные на основе времени события и суммы.

    Attributes:
        transaction_id: уникальный идентификатор транзакции
        event_time: время события в формате ISO 8601
        amount: сумма транзакции
        merchant_category: категория торговца
        country: страна проведения транзакции
        device_risk_score: оценка риска устройства
        is_fraud: метка мошенничества
        hour: час события (0—23)
        day_of_week: день недели (0=понедельник, 6=воскресенье)
        is_night: True если транзакция совершена ночью (00:00—05:59)
        amount_log: логарифм суммы — log1p(amount) для нормализации
    """

    model_config = ConfigDict(extra="ignore")

    transaction_id: str
    event_time: str
    amount: float
    merchant_category: str
    country: str
    device_risk_score: float
    is_fraud: int
    hour: int
    day_of_week: int
    is_night: bool
    amount_log: float


class DataProcessorConsumer(BaseConsumer):
    """Консьюмер для валидации и обогащения транзакций.

    Подписывается на топик raw-data, для каждого сообщения:
    1. Валидирует структуру через RawTransaction (Pydantic v2)
    2. Извлекает временные признаки из event_time
    3. Вычисляет логарифм суммы
    4. Публикует ProcessedTransaction в топик processed-data

    Args:
        config: конфигурация консьюмера
    """

    def __init__(self, config: ConsumerConfig) -> None:
        """Инициализирует консьюмер и создаёт даунстрим продюсер.

        Args:
            config: конфигурация консьюмера
        """
        super().__init__(config, [TopicConfig.RAW_DATA])

        # Создаём продюсер для публикации обработанных транзакций
        downstream_config = ProducerConfig(
            kafka=config.kafka,
            client_id="data-processor-producer",
        )
        self._downstream_producer = create_producer(downstream_config)
        self._logger.info(
            f"Даунстрим продюсер создан для топика: {TopicConfig.PROCESSED_DATA}"
        )

    def process_message(self, message: dict) -> dict | None:
        """Валидирует, обогащает транзакцию и публикует результат.

        Алгоритм:
        1. Валидация входных данных через RawTransaction
        2. Парсинг event_time и вычисление временных признаков
        3. Построение ProcessedTransaction с производными признаками
        4. Публикация в топик processed-data

        Args:
            message: десериализованное тело сообщения из raw-data

        Returns:
            Словарь с обогащёнными данными транзакции или None при ошибке
        """
        # Шаг 1: Валидация входящего сообщения
        try:
            raw = RawTransaction(**message)
        except ValidationError as exc:
            transaction_id = message.get("transaction_id", "<неизвестно>")
            self._logger.warning(
                f"Ошибка валидации транзакции {transaction_id}: {exc}"
            )
            return None

        # Шаг 2: Парсинг временной метки события
        try:
            event_dt = datetime.fromisoformat(raw.event_time)
        except ValueError as exc:
            self._logger.warning(
                f"Некорректный формат event_time для транзакции "
                f"{raw.transaction_id}: '{raw.event_time}' — {exc}"
            )
            # Используем текущее время как запасной вариант
            event_dt = datetime.now()

        # Шаг 3: Вычисляем производные признаки
        hour = event_dt.hour
        day_of_week = event_dt.weekday()
        # Ночное время: с 00:00 до 05:59 включительно
        is_night = hour in range(0, 6)
        # Логарифмическое преобразование суммы для нормализации
        amount_log = log1p(raw.amount)

        # Шаг 4: Строим обогащённую транзакцию
        processed = ProcessedTransaction(
            transaction_id=raw.transaction_id,
            event_time=raw.event_time,
            amount=raw.amount,
            merchant_category=raw.merchant_category,
            country=raw.country,
            device_risk_score=raw.device_risk_score,
            is_fraud=raw.is_fraud,
            hour=hour,
            day_of_week=day_of_week,
            is_night=is_night,
            amount_log=amount_log,
        )

        # Преобразуем в словарь для сериализации
        result = processed.model_dump()

        # Шаг 5: Публикуем в топик processed-data
        try:
            serialized = json.dumps(result, ensure_ascii=False).encode("utf-8")
            self._downstream_producer.produce(
                topic=TopicConfig.PROCESSED_DATA,
                value=serialized,
                key=raw.transaction_id.encode("utf-8"),
            )
            # Обрабатываем события доставки без блокировки
            self._downstream_producer.poll(0)
        except Exception as exc:
            self._logger.error(
                f"Ошибка публикации обработанной транзакции "
                f"{raw.transaction_id} в {TopicConfig.PROCESSED_DATA}: {exc}"
            )

        return result

    def run(self) -> None:
        """Запускает основной цикл консьюмера с логированием старта.

        Переопределяет BaseConsumer.run() для добавления стартового сообщения.
        """
        self._logger.info(
            f"Сервис обработки данных запущен | "
            f"Группа: {self._config.group_id} | "
            f"Чтение из топика: {TopicConfig.RAW_DATA} | "
            f"Запись в топик: {TopicConfig.PROCESSED_DATA}"
        )
        # Делегируем основной цикл родительскому классу
        super().run()
