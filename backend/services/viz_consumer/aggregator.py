"""Консьюмер агрегации метрик для визуализации.

Читает результаты инференса из топика ml-results, накапливает их
в скользящем временном окне и публикует агрегированные метрики
в топик viz-data для отображения на дашборде.
"""

import json
from collections import Counter
from datetime import datetime
from typing import Any

from services.common.base import BaseConsumer
from services.common.config import ConsumerConfig, ProducerConfig, TopicConfig
from services.common.db import DatabaseManager
from services.common.kafka import create_producer


class VizAggregatorConsumer(BaseConsumer):
    """Консьюмер агрегации метрик по временным окнам для визуализации.

    Накапливает результаты инференса из ml-results в буфере и по истечении
    временного окна (по умолчанию 30 секунд) вычисляет агрегированные метрики:
    - скорость обработки событий
    - среднюю и максимальную вероятность мошенничества
    - количество алертов
    - топ стран и категорий мерчантов по числу транзакций

    Args:
        config: конфигурация консьюмера
    """

    def __init__(self, config: ConsumerConfig) -> None:
        """Инициализирует консьюмер агрегации, БД и даунстрим продюсер.

        Args:
            config: конфигурация консьюмера
        """
        super().__init__(config, [TopicConfig.ML_RESULTS])

        # Подключаемся к базе данных для хранения метрик
        self._db = DatabaseManager(config.db_path)

        # Создаём продюсер для публикации агрегированных метрик
        downstream_config = ProducerConfig(
            kafka=config.kafka,
            client_id="viz-aggregator-producer",
        )
        self._downstream_producer = create_producer(downstream_config)

        # Буфер для событий текущего временного окна
        self._window: list[dict[str, Any]] = []
        # Время начала текущего окна
        self._window_start: datetime = datetime.now()
        # Размер окна агрегации в секундах
        self._window_size_sec: int = 30

        self._logger.info(
            f"Консьюмер агрегации инициализирован | "
            f"Окно агрегации: {self._window_size_sec} сек | "
            f"Чтение из: {TopicConfig.ML_RESULTS} | "
            f"Запись в: {TopicConfig.VIZ_DATA}"
        )

    def process_message(self, message: dict) -> dict | None:
        """Добавляет сообщение в буфер и при необходимости сбрасывает окно.

        Не производит немедленного вывода для каждого сообщения.
        Агрегация выполняется только по истечении временного окна.

        Args:
            message: десериализованный результат инференса из ml-results

        Returns:
            Всегда возвращает None — вывод происходит только при сбросе окна
        """
        # Добавляем сообщение в буфер текущего окна
        self._window.append(message)

        # Проверяем, не истекло ли временное окно
        elapsed = (datetime.now() - self._window_start).total_seconds()
        if elapsed >= self._window_size_sec:
            # Сбрасываем накопленное окно и вычисляем агрегаты
            self._flush_window()
            # Обнуляем буфер и сбрасываем таймер
            self._window = []
            self._window_start = datetime.now()

        return None

    def _flush_window(self) -> None:
        """Вычисляет агрегированные метрики по текущему окну и публикует их.

        Если буфер пуст, ничего не публикует.
        Сохраняет метрики в БД и публикует в топик viz-data.
        """
        events_count = len(self._window)

        # Нет смысла агрегировать пустое окно
        if events_count == 0:
            self._logger.debug(
                "Окно агрегации пустое — пропускаем публикацию метрик."
            )
            return

        # Время начала окна для записи в БД
        window_start_str = self._window_start.isoformat()
        window_end_str = datetime.now().isoformat()

        # Скорость обработки: событий в секунду
        events_per_sec: float = events_count / self._window_size_sec

        # Извлекаем вероятности мошенничества из всех событий окна
        fraud_probas = [
            float(msg.get("fraud_proba", 0.0))
            for msg in self._window
        ]
        avg_fraud_proba: float = sum(fraud_probas) / len(fraud_probas)
        max_fraud_proba: float = max(fraud_probas)

        # Считаем алерты: события с fraud_proba >= 0.7
        alert_count: int = sum(
            1 for p in fraud_probas if p >= 0.7
        )

        # Топ-5 стран по количеству транзакций
        country_counts = Counter(
            str(msg.get("country", "")) for msg in self._window
        )
        top_countries: dict[str, int] = dict(country_counts.most_common(5))

        # Топ-5 категорий мерчантов по количеству транзакций
        category_counts = Counter(
            str(msg.get("merchant_category", "")) for msg in self._window
        )
        top_categories: dict[str, int] = dict(category_counts.most_common(5))

        # Собираем итоговый словарь метрик
        metrics: dict[str, Any] = {
            "window_start": window_start_str,
            "window_end": window_end_str,
            "events_count": events_count,
            "events_per_sec": round(events_per_sec, 2),
            "avg_fraud_proba": round(avg_fraud_proba, 4),
            "max_fraud_proba": round(max_fraud_proba, 4),
            "alert_count": alert_count,
            "top_countries": top_countries,
            "top_categories": top_categories,
        }

        # Сохраняем метрики в базу данных
        # DatabaseManager.save_metrics ожидает top_countries/top_categories как JSON-строки
        db_metrics = {
            **metrics,
            "top_countries": json.dumps(top_countries, ensure_ascii=False),
            "top_categories": json.dumps(top_categories, ensure_ascii=False),
        }
        try:
            self._db.save_metrics(db_metrics)
        except Exception as exc:
            self._logger.error(f"Ошибка сохранения метрик в БД: {exc}")

        # Публикуем агрегированные метрики в топик viz-data
        try:
            serialized = json.dumps(metrics, ensure_ascii=False).encode("utf-8")
            self._downstream_producer.produce(
                topic=TopicConfig.VIZ_DATA,
                value=serialized,
            )
            self._downstream_producer.poll(0)
        except Exception as exc:
            self._logger.error(
                f"Ошибка публикации метрик в {TopicConfig.VIZ_DATA}: {exc}"
            )

        self._logger.info(
            f"Агрегация | "
            f"Событий: {events_count} | "
            f"{events_per_sec:.1f} msg/s | "
            f"Алертов: {alert_count}"
        )
