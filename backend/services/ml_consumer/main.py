"""Точка входа для сервиса ML-инференса обнаружения мошенничества.

Инициализирует конфигурацию, проверяет наличие файла модели
и запускает MLInferenceConsumer для обработки транзакций из processed-data.
"""

import os
import sys

from services.common.config import MLConsumerConfig
from services.common.logging_utils import setup_logger
from services.ml_consumer.inference import MLInferenceConsumer

# Логгер для точки входа
_logger = setup_logger("ml_consumer.main")


def main() -> None:
    """Запускает ML консьюмер для инференса модели обнаружения мошенничества.

    Проверяет наличие файла модели, загружает конфигурацию и запускает
    бесконечный цикл чтения и обработки транзакций из processed-data.
    """
    _logger.info("=" * 60)
    _logger.info("  ML Консьюмер — инференс модели мошенничества")
    _logger.info("=" * 60)

    # Загружаем конфигурацию из переменных окружения
    config = MLConsumerConfig(group_id="ml-consumer-group")

    _logger.info("Конфигурация загружена:")
    _logger.info(f"  Kafka брокеры: {config.kafka.bootstrap_servers}")
    _logger.info(f"  Режим Kafka: {config.kafka.mode}")
    _logger.info(f"  Группа консьюмеров: {config.group_id}")
    _logger.info(f"  Путь к модели: {config.model_path}")
    _logger.info(f"  Порог алертов: {config.alert_threshold}")
    _logger.info(f"  База данных: {config.db_path}")

    # Проверяем наличие файла модели до создания консьюмера
    if not os.path.isfile(config.model_path):
        _logger.error(
            f"Файл модели не найден: '{config.model_path}'. "
            f"Убедитесь, что обученная модель смонтирована в /app/artifacts/."
        )
        print(
            f"ОШИБКА: Файл модели не найден: {config.model_path}\n"
            f"Пожалуйста, убедитесь что model.joblib доступен в контейнере.",
            file=sys.stderr,
        )
        sys.exit(1)

    _logger.info(f"Файл модели найден: {config.model_path}")

    # Создаём и запускаем ML консьюмер
    try:
        consumer = MLInferenceConsumer(config)
        _logger.info(
            "ML консьюмер создан. Ожидание транзакций из processed-data..."
        )
        consumer.run()
    except KeyboardInterrupt:
        _logger.info(
            "Получен сигнал прерывания. Завершение ML консьюмера."
        )
    except Exception as exc:
        _logger.error(
            f"Критическая ошибка в ML консьюмере: {exc}"
        )
        sys.exit(1)


if __name__ == "__main__":
    main()
