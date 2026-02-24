"""ML консьюмер: инференс модели обнаружения мошенничества.

Читает обработанные транзакции из топика processed-data,
выполняет инференс ML-модели, публикует результаты в ml-results
и генерирует алерты в топик alerts при превышении порога вероятности.
"""

import json
import sys
import time
from typing import Any

import joblib
import pandas as pd

from services.common.base import BaseConsumer
from services.common.config import MLConsumerConfig, ProducerConfig, TopicConfig
from services.common.db import DatabaseManager
from services.common.kafka import create_producer

# Список признаков в порядке, соответствующем обучению модели
_FEATURE_COLUMNS: list[str] = [
    "amount",
    "amount_log",
    "device_risk_score",
    "hour",
    "day_of_week",
    "is_night",
    "merchant_category",
    "country",
]


class MLInferenceConsumer(BaseConsumer):
    """Консьюмер для инференса ML-модели обнаружения мошенничества.

    Для каждой транзакции из processed-data:
    1. Подготавливает признаки в виде DataFrame
    2. Вызывает model.predict_proba() для получения вероятности мошенничества
    3. Публикует расширенный результат в ml-results
    4. Сохраняет инференс в базу данных
    5. При превышении порога генерирует алерт в топик alerts

    Args:
        config: конфигурация ML консьюмера с путями к модели и БД
    """

    def __init__(self, config: MLConsumerConfig) -> None:
        """Инициализирует ML консьюмер: загружает модель, создаёт БД и продюсеры.

        Args:
            config: конфигурация ML консьюмера

        Raises:
            SystemExit: если файл модели не найден
        """
        super().__init__(config, [TopicConfig.PROCESSED_DATA])

        # Загружаем ML-модель из файла
        self._model = self._load_model(config.model_path)

        # Подключаемся к базе данных для сохранения результатов
        self._db = DatabaseManager(config.db_path)

        # Порог вероятности для генерации алертов
        self._alert_threshold: float = config.alert_threshold

        # Создаём продюсеры для результатов и алертов
        results_producer_config = ProducerConfig(
            kafka=config.kafka,
            client_id="ml-consumer-results-producer",
        )
        self._results_producer = create_producer(results_producer_config)

        alerts_producer_config = ProducerConfig(
            kafka=config.kafka,
            client_id="ml-consumer-alerts-producer",
        )
        self._alerts_producer = create_producer(alerts_producer_config)

        # Счётчики для статистики
        self._processed_count: int = 0
        self._alert_count: int = 0
        self._fraud_proba_sum: float = 0.0

        self._logger.info(
            f"ML консьюмер инициализирован | "
            f"Порог алертов: {self._alert_threshold} | "
            f"БД: {config.db_path}"
        )

    def _load_model(self, model_path: str) -> Any:
        """Загружает обученную ML-модель из файла joblib.

        Args:
            model_path: путь к файлу модели в формате joblib

        Returns:
            Загруженная модель с методом predict_proba

        Raises:
            SystemExit: если файл модели не найден
        """
        try:
            model = joblib.load(model_path)
            self._logger.info(f"Модель загружена из {model_path}")
            return model
        except FileNotFoundError:
            self._logger.error(
                f"Файл модели не найден: {model_path}. "
                f"Убедитесь что модель обучена и смонтирована в /app/artifacts/."
            )
            sys.exit(1)
        except Exception as exc:
            self._logger.error(
                f"Ошибка загрузки модели из {model_path}: {exc}"
            )
            sys.exit(1)

    def _prepare_features(self, data: dict) -> pd.DataFrame:
        """Подготавливает признаки для инференса модели.

        Формирует DataFrame с колонками в том же порядке, что при обучении.
        Поле is_night преобразуется в числовой тип (int).

        Args:
            data: словарь с полями обработанной транзакции

        Returns:
            DataFrame с одной строкой и признаками для predict_proba
        """
        # Собираем признаки в правильном порядке
        features = {
            "amount": float(data.get("amount", 0.0)),
            "amount_log": float(data.get("amount_log", 0.0)),
            "device_risk_score": float(data.get("device_risk_score", 0.0)),
            "hour": int(data.get("hour", 0)),
            "day_of_week": int(data.get("day_of_week", 0)),
            # is_night может быть bool или int, модель ожидает числовой тип
            "is_night": int(bool(data.get("is_night", False))),
            "merchant_category": str(data.get("merchant_category", "")),
            "country": str(data.get("country", "")),
        }

        # Создаём DataFrame с именованными колонками
        return pd.DataFrame([features], columns=_FEATURE_COLUMNS)

    def process_message(self, message: dict) -> dict | None:
        """Выполняет ML-инференс для одной транзакции и публикует результат.

        Алгоритм:
        1. Подготовка признаков как DataFrame
        2. Вызов model.predict_proba() и извлечение P(fraud)
        3. Формирование результата с fraud_proba, pred_label, inference_time
        4. Публикация в ml-results и сохранение в БД
        5. При fraud_proba >= alert_threshold — публикация алерта

        Args:
            message: десериализованное сообщение из топика processed-data

        Returns:
            Словарь с результатами инференса или None при ошибке
        """
        # Замеряем время инференса
        t_start = time.perf_counter()

        try:
            # Шаг 1: Подготовка признаков
            X = self._prepare_features(message)

            # Шаг 2: Предсказание вероятности мошенничества
            # predict_proba возвращает [[p_legit, p_fraud]]
            fraud_proba: float = float(self._model.predict_proba(X)[0, 1])
        except Exception as exc:
            self._logger.error(
                f"Ошибка инференса для транзакции "
                f"{message.get('transaction_id', '<неизвестно>')}: {exc}"
            )
            return None

        # Время выполнения инференса в секундах
        inference_time = time.perf_counter() - t_start

        # Шаг 3: Бинарная метка — порог 0.5
        pred_label: int = 1 if fraud_proba >= 0.5 else 0

        # Строим результирующий словарь на основе входных данных
        result: dict = {
            **message,
            "fraud_proba": round(fraud_proba, 6),
            "pred_label": pred_label,
            "inference_time": round(inference_time, 6),
        }

        # Шаг 4: Публикуем результат в топик ml-results
        try:
            serialized = json.dumps(result, ensure_ascii=False).encode("utf-8")
            transaction_key = str(result.get("transaction_id", "")).encode("utf-8")
            self._results_producer.produce(
                topic=TopicConfig.ML_RESULTS,
                value=serialized,
                key=transaction_key,
            )
            self._results_producer.poll(0)
        except Exception as exc:
            self._logger.error(
                f"Ошибка публикации результата инференса в "
                f"{TopicConfig.ML_RESULTS}: {exc}"
            )

        # Сохраняем инференс в базу данных
        try:
            self._db.save_inference(result)
        except Exception as exc:
            self._logger.error(
                f"Ошибка сохранения инференса в БД: {exc}"
            )

        # Шаг 5: Генерируем алерт при превышении порога
        if fraud_proba >= self._alert_threshold:
            self._send_alert(result)

        # Обновляем счётчики статистики
        self._processed_count += 1
        self._fraud_proba_sum += fraud_proba

        # Каждые 100 сообщений выводим сводку
        if self._processed_count % 100 == 0:
            avg_proba = self._fraud_proba_sum / self._processed_count
            self._logger.info(
                f"ML консьюмер | "
                f"Обработано: {self._processed_count} | "
                f"Алертов: {self._alert_count} | "
                f"Ср.fraud_proba: {avg_proba:.3f}"
            )

        return result

    def _send_alert(self, result: dict) -> None:
        """Публикует алерт о подозрительной транзакции в топик alerts.

        Args:
            result: словарь с результатом инференса, включая fraud_proba
        """
        alert_data: dict = {
            "transaction_id": result.get("transaction_id", ""),
            "fraud_proba": result.get("fraud_proba", 0.0),
            "pred_label": result.get("pred_label", 1),
            "amount": result.get("amount", 0.0),
            "merchant_category": result.get("merchant_category", ""),
            "country": result.get("country", ""),
            "event_time": result.get("event_time", ""),
            "device_risk_score": result.get("device_risk_score", 0.0),
        }

        # Публикуем алерт в Kafka
        try:
            serialized = json.dumps(alert_data, ensure_ascii=False).encode("utf-8")
            transaction_key = str(result.get("transaction_id", "")).encode("utf-8")
            self._alerts_producer.produce(
                topic=TopicConfig.ALERTS,
                value=serialized,
                key=transaction_key,
            )
            self._alerts_producer.poll(0)
        except Exception as exc:
            self._logger.error(
                f"Ошибка публикации алерта в {TopicConfig.ALERTS}: {exc}"
            )

        # Сохраняем алерт в базу данных
        try:
            self._db.save_alert(alert_data)
        except Exception as exc:
            self._logger.error(
                f"Ошибка сохранения алерта в БД: {exc}"
            )

        self._alert_count += 1
        self._logger.warning(
            f"АЛЕРТ! Транзакция {result.get('transaction_id')} | "
            f"fraud_proba={result.get('fraud_proba', 0.0):.4f} | "
            f"Сумма: {result.get('amount', 0.0):.2f} | "
            f"Страна: {result.get('country', '')} | "
            f"Категория: {result.get('merchant_category', '')}"
        )
