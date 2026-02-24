"""Точка входа для сервиса обработки и валидации транзакций.

Инициализирует конфигурацию консьюмера и запускает DataProcessorConsumer,
который читает сырые транзакции из raw-data и публикует обработанные
в processed-data.
"""

import sys

from services.common.config import ConsumerConfig
from services.common.logging_utils import setup_logger
from services.data_processor.processor import DataProcessorConsumer

# Логгер для точки входа
_logger = setup_logger("data_processor.main")


def main() -> None:
    """Запускает сервис обработки транзакционных данных.

    Загружает конфигурацию из переменных окружения с group_id
    «data-processor-group» и запускает DataProcessorConsumer.
    """
    _logger.info("=" * 60)
    _logger.info("  Сервис обработки данных запускается")
    _logger.info("=" * 60)

    # Загружаем конфигурацию с фиксированным group_id для этого сервиса
    config = ConsumerConfig(group_id="data-processor-group")

    _logger.info("Конфигурация загружена:")
    _logger.info(f"  Kafka брокеры: {config.kafka.bootstrap_servers}")
    _logger.info(f"  Режим Kafka: {config.kafka.mode}")
    _logger.info(f"  Группа консьюмеров: {config.group_id}")
    _logger.info(f"  Сброс смещения: {config.auto_offset_reset}")

    # Создаём и запускаем консьюмер-процессор
    try:
        consumer = DataProcessorConsumer(config)
        _logger.info("Консьюмер создан. Ожидание сообщений из raw-data...")
        consumer.run()
    except KeyboardInterrupt:
        _logger.info(
            "Получен сигнал прерывания. Завершение сервиса обработки данных."
        )
    except Exception as exc:
        _logger.error(
            f"Критическая ошибка в сервисе обработки данных: {exc}"
        )
        sys.exit(1)


if __name__ == "__main__":
    main()
