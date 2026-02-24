"""Точка входа для сервиса агрегации метрик для визуализации.

Инициализирует конфигурацию консьюмера и запускает VizAggregatorConsumer,
который читает результаты инференса из ml-results и публикует
агрегированные метрики в viz-data.
"""

import sys

from services.common.config import ConsumerConfig
from services.common.logging_utils import setup_logger
from services.viz_consumer.aggregator import VizAggregatorConsumer

# Логгер для точки входа
_logger = setup_logger("viz_consumer.main")


def main() -> None:
    """Запускает сервис агрегации метрик для дашборда визуализации.

    Загружает конфигурацию из переменных окружения с group_id
    «viz-consumer-group» и запускает VizAggregatorConsumer.
    """
    _logger.info("=" * 60)
    _logger.info("  Сервис агрегации метрик для визуализации")
    _logger.info("=" * 60)

    # Загружаем конфигурацию с фиксированным group_id
    config = ConsumerConfig(group_id="viz-consumer-group")

    _logger.info("Конфигурация загружена:")
    _logger.info(f"  Kafka брокеры: {config.kafka.bootstrap_servers}")
    _logger.info(f"  Режим Kafka: {config.kafka.mode}")
    _logger.info(f"  Группа консьюмеров: {config.group_id}")
    _logger.info(f"  База данных: {config.db_path}")

    # Создаём и запускаем консьюмер агрегации
    try:
        consumer = VizAggregatorConsumer(config)
        _logger.info(
            "Консьюмер агрегации создан. "
            "Ожидание результатов инференса из ml-results..."
        )
        consumer.run()
    except KeyboardInterrupt:
        _logger.info(
            "Получен сигнал прерывания. Завершение сервиса агрегации метрик."
        )
    except Exception as exc:
        _logger.error(
            f"Критическая ошибка в сервисе агрегации метрик: {exc}"
        )
        sys.exit(1)


if __name__ == "__main__":
    main()
