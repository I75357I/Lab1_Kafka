"""Точка входа для сервиса продюсера транзакций.

Инициализирует конфигурацию, проверяет наличие файла с данными,
запускает продюсер транзакций и обеспечивает корректное завершение.
"""

import sys

from services.common.config import ProducerConfig
from services.common.logging_utils import setup_logger
from services.producer.producer import TransactionProducer

# Логгер для точки входа
_logger = setup_logger("producer.main")


def main() -> None:
    """Запускает сервис продюсера транзакций.

    Загружает конфигурацию из переменных окружения, проверяет доступность
    файла с данными и запускает бесконечный цикл публикации транзакций.
    """
    _logger.info("=" * 60)
    _logger.info("  Сервис продюсера транзакций запускается")
    _logger.info("=" * 60)

    # Загружаем конфигурацию из переменных окружения
    config = ProducerConfig()

    _logger.info(f"Конфигурация загружена:")
    _logger.info(f"  Kafka брокеры: {config.kafka.bootstrap_servers}")
    _logger.info(f"  Режим Kafka: {config.kafka.mode}")
    _logger.info(f"  ID клиента: {config.client_id}")
    _logger.info(f"  Режим скорости: {config.speed_mode}")
    _logger.info(f"  Файл данных: {config.data_path}")
    _logger.info(f"  Зерно генератора: {config.producer_seed}")

    # Проверяем наличие файла с данными до создания продюсера
    import os
    if not os.path.isfile(config.data_path):
        _logger.error(
            f"Ошибка: файл с данными не найден по пути '{config.data_path}'. "
            f"Убедитесь, что Parquet-файл с транзакциями смонтирован "
            f"в директорию /app/data/ контейнера."
        )
        print(
            f"ОШИБКА: Файл данных не найден: {config.data_path}\n"
            f"Пожалуйста, убедитесь что файл transactions.parquet "
            f"доступен в контейнере.",
            file=sys.stderr,
        )
        sys.exit(1)

    _logger.info(f"Файл данных найден: {config.data_path}")

    # Создаём и запускаем продюсер
    try:
        producer = TransactionProducer(config)
        _logger.info("Продюсер создан успешно. Начинаем отправку транзакций...")
        producer.run()
    except KeyboardInterrupt:
        _logger.info("Получен сигнал прерывания. Завершение работы продюсера.")
    except Exception as exc:
        _logger.error(f"Критическая ошибка в сервисе продюсера: {exc}")
        sys.exit(1)


if __name__ == "__main__":
    main()
