"""Конфигурационные классы для сервисов Kafka pipeline.

Все настройки читаются из переменных окружения с разумными значениями по умолчанию.
"""

import os
from dataclasses import dataclass, field


@dataclass
class KafkaConfig:
    """Конфигурация подключения к Kafka брокеру.

    Attributes:
        bootstrap_servers: адрес(а) Kafka брокеров через запятую
        mode: режим работы — 'single' (один брокер) или 'cluster' (кластер)
    """

    bootstrap_servers: str = field(
        default_factory=lambda: os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka-1:9092")
    )
    mode: str = field(
        default_factory=lambda: os.environ.get("KAFKA_MODE", "single")
    )

    @property
    def acks(self) -> str:
        """Возвращает настройку подтверждений в зависимости от режима.

        В кластерном режиме требует подтверждения от всех реплик ('all'),
        в одиночном режиме — только от лидера ('1').
        """
        return "all" if self.mode == "cluster" else "1"

    @property
    def replication_factor(self) -> int:
        """Возвращает коэффициент репликации в зависимости от режима.

        В кластерном режиме — 3 реплики, в одиночном — 1.
        """
        return 3 if self.mode == "cluster" else 1

    @property
    def min_insync_replicas(self) -> int:
        """Возвращает минимальное число синхронных реплик в зависимости от режима.

        В кластерном режиме — 2, в одиночном — 1.
        """
        return 2 if self.mode == "cluster" else 1


class TopicConfig:
    """Константы для названий топиков Kafka и настроек партиционирования."""

    RAW_DATA: str = "raw-data"
    PROCESSED_DATA: str = "processed-data"
    ML_RESULTS: str = "ml-results"
    VIZ_DATA: str = "viz-data"
    ALERTS: str = "alerts"

    ALL_TOPICS: list[str] = [
        RAW_DATA,
        PROCESSED_DATA,
        ML_RESULTS,
        VIZ_DATA,
        ALERTS,
    ]

    NUM_PARTITIONS: int = 3


@dataclass
class ProducerConfig:
    """Конфигурация продюсера Kafka.

    Attributes:
        kafka: настройки подключения к Kafka
        client_id: идентификатор клиента продюсера
        speed_mode: режим скорости отправки — 'fixed' (фиксированный) или 'random' (случайный)
        sleep_ms: задержка в миллисекундах между сообщениями (для режима 'fixed')
        sleep_ms_min: минимальная задержка в мс (для режима 'random')
        sleep_ms_max: максимальная задержка в мс (для режима 'random')
        producer_seed: зерно генератора случайных чисел для воспроизводимости
        data_path: путь к файлу с транзакциями в формате Parquet
    """

    kafka: KafkaConfig = field(default_factory=KafkaConfig)
    client_id: str = field(
        default_factory=lambda: os.environ.get("CLIENT_ID", "producer-1")
    )
    speed_mode: str = field(
        default_factory=lambda: os.environ.get("SPEED_MODE", "fixed")
    )
    sleep_ms: int = field(
        default_factory=lambda: int(os.environ.get("SLEEP_MS", "100"))
    )
    sleep_ms_min: int = field(
        default_factory=lambda: int(os.environ.get("SLEEP_MS_MIN", "50"))
    )
    sleep_ms_max: int = field(
        default_factory=lambda: int(os.environ.get("SLEEP_MS_MAX", "200"))
    )
    producer_seed: int = field(
        default_factory=lambda: int(os.environ.get("PRODUCER_SEED", "42"))
    )
    data_path: str = field(
        default_factory=lambda: os.environ.get("DATA_PATH", "/app/data/transactions.parquet")
    )


@dataclass
class ConsumerConfig:
    """Конфигурация консьюмера Kafka.

    Attributes:
        kafka: настройки подключения к Kafka
        group_id: идентификатор группы консьюмеров
        auto_offset_reset: стратегия сброса смещения при первом подключении
        db_path: путь к файлу базы данных SQLite
    """

    kafka: KafkaConfig = field(default_factory=KafkaConfig)
    group_id: str = field(
        default_factory=lambda: os.environ.get("CONSUMER_GROUP_ID", "default-group")
    )
    auto_offset_reset: str = "earliest"
    db_path: str = field(
        default_factory=lambda: os.environ.get("DB_PATH", "/app/db/pipeline.db")
    )


@dataclass
class MLConsumerConfig(ConsumerConfig):
    """Конфигурация консьюмера с поддержкой ML-модели.

    Расширяет ConsumerConfig параметрами для загрузки модели
    и настройки порога срабатывания алертов.

    Attributes:
        model_path: путь к файлу обученной модели в формате joblib
        alert_threshold: порог вероятности мошенничества для генерации алерта
    """

    model_path: str = field(
        default_factory=lambda: os.environ.get("MODEL_PATH", "/app/artifacts/model.joblib")
    )
    alert_threshold: float = field(
        default_factory=lambda: float(os.environ.get("ALERT_THRESHOLD", "0.7"))
    )
