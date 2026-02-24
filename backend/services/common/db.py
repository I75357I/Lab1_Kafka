"""Менеджер базы данных SQLite для хранения результатов pipeline.

Обеспечивает потокобезопасный доступ к базе данных, хранение результатов
инференса ML-модели, алертов о мошенничестве и метрик производительности.
"""

import json
import sqlite3
import threading
from pathlib import Path

from .logging_utils import setup_logger


class DatabaseManager:
    """Менеджер базы данных SQLite для pipeline обнаружения мошенничества.

    Все операции записи защищены мьютексом для обеспечения потокобезопасности
    в многопоточных сервисах.
    """

    def __init__(self, db_path: str) -> None:
        """Инициализирует менеджер базы данных.

        Создаёт директорию для файла базы данных при необходимости,
        устанавливает соединение и инициализирует схему таблиц.

        Args:
            db_path: полный путь к файлу базы данных SQLite
        """
        self._logger = setup_logger(self.__class__.__name__)
        self._db_path = db_path
        self._lock = threading.Lock()

        # Создаём директорию для базы данных, если она не существует
        db_dir = Path(db_path).parent
        db_dir.mkdir(parents=True, exist_ok=True)
        self._logger.info(f"Директория базы данных: {db_dir}")

        self._connection = sqlite3.connect(
            db_path,
            check_same_thread=False,
        )
        self._connection.row_factory = sqlite3.Row
        self._logger.info(f"Подключение к базе данных установлено: {db_path}")

        self._init_tables()

    def _init_tables(self) -> None:
        """Создаёт все необходимые таблицы, если они ещё не существуют."""
        with self._lock:
            cursor = self._connection.cursor()

            cursor.executescript("""
                CREATE TABLE IF NOT EXISTS inferences (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    transaction_id TEXT NOT NULL,
                    event_time TEXT,
                    amount REAL,
                    merchant_category TEXT,
                    country TEXT,
                    device_risk_score REAL,
                    fraud_proba REAL,
                    pred_label INTEGER,
                    is_fraud INTEGER,
                    created_at TEXT DEFAULT (datetime('now'))
                );

                CREATE TABLE IF NOT EXISTS alerts (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    transaction_id TEXT NOT NULL,
                    fraud_proba REAL,
                    event_time TEXT,
                    merchant_category TEXT,
                    country TEXT,
                    amount REAL,
                    created_at TEXT DEFAULT (datetime('now'))
                );

                CREATE TABLE IF NOT EXISTS metrics (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    window_start TEXT,
                    events_count INTEGER,
                    events_per_sec REAL,
                    avg_fraud_proba REAL,
                    max_fraud_proba REAL,
                    alert_count INTEGER,
                    top_countries TEXT,
                    top_categories TEXT,
                    created_at TEXT DEFAULT (datetime('now'))
                );
            """)

            self._connection.commit()
            self._logger.info("Таблицы базы данных инициализированы")

    def save_inference(self, data: dict) -> None:
        """Сохраняет результат инференса ML-модели в таблицу inferences.

        Args:
            data: словарь с ключами transaction_id, event_time, amount,
                  merchant_category, country, device_risk_score,
                  fraud_proba, pred_label, is_fraud
        """
        sql = """
            INSERT INTO inferences (
                transaction_id, event_time, amount, merchant_category,
                country, device_risk_score, fraud_proba, pred_label, is_fraud
            ) VALUES (
                :transaction_id, :event_time, :amount, :merchant_category,
                :country, :device_risk_score, :fraud_proba, :pred_label, :is_fraud
            )
        """
        with self._lock:
            try:
                self._connection.execute(sql, data)
                self._connection.commit()
            except sqlite3.Error as exc:
                self._logger.error(
                    f"Ошибка при сохранении результата инференса "
                    f"(transaction_id={data.get('transaction_id')}): {exc}"
                )
                raise

    def save_alert(self, data: dict) -> None:
        """Сохраняет алерт о мошенничестве в таблицу alerts.

        Args:
            data: словарь с ключами transaction_id, fraud_proba, event_time,
                  merchant_category, country, amount
        """
        sql = """
            INSERT INTO alerts (
                transaction_id, fraud_proba, event_time,
                merchant_category, country, amount
            ) VALUES (
                :transaction_id, :fraud_proba, :event_time,
                :merchant_category, :country, :amount
            )
        """
        with self._lock:
            try:
                self._connection.execute(sql, data)
                self._connection.commit()
            except sqlite3.Error as exc:
                self._logger.error(
                    f"Ошибка при сохранении алерта "
                    f"(transaction_id={data.get('transaction_id')}): {exc}"
                )
                raise

    def save_metrics(self, data: dict) -> None:
        """Сохраняет агрегированные метрики в таблицу metrics.

        Args:
            data: словарь с ключами window_start, events_count, events_per_sec,
                  avg_fraud_proba, max_fraud_proba, alert_count,
                  top_countries (JSON-строка), top_categories (JSON-строка)
        """
        sql = """
            INSERT INTO metrics (
                window_start, events_count, events_per_sec,
                avg_fraud_proba, max_fraud_proba, alert_count,
                top_countries, top_categories
            ) VALUES (
                :window_start, :events_count, :events_per_sec,
                :avg_fraud_proba, :max_fraud_proba, :alert_count,
                :top_countries, :top_categories
            )
        """
        with self._lock:
            try:
                self._connection.execute(sql, data)
                self._connection.commit()
            except sqlite3.Error as exc:
                self._logger.error(
                    f"Ошибка при сохранении метрик "
                    f"(window_start={data.get('window_start')}): {exc}"
                )
                raise

    def get_recent_inferences(self, limit: int = 100) -> list[dict]:
        """Возвращает последние N записей из таблицы inferences.

        Args:
            limit: максимальное количество возвращаемых записей

        Returns:
            Список словарей с данными об инференсах, отсортированных
            по убыванию времени создания
        """
        sql = """
            SELECT * FROM inferences
            ORDER BY created_at DESC
            LIMIT ?
        """
        with self._lock:
            cursor = self._connection.execute(sql, (limit,))
            rows = cursor.fetchall()
        return [dict(row) for row in rows]

    def get_recent_alerts(self, limit: int = 50) -> list[dict]:
        """Возвращает последние N алертов из таблицы alerts.

        Args:
            limit: максимальное количество возвращаемых записей

        Returns:
            Список словарей с данными об алертах, отсортированных
            по убыванию времени создания
        """
        sql = """
            SELECT * FROM alerts
            ORDER BY created_at DESC
            LIMIT ?
        """
        with self._lock:
            cursor = self._connection.execute(sql, (limit,))
            rows = cursor.fetchall()
        return [dict(row) for row in rows]

    def get_recent_metrics(self, limit: int = 100) -> list[dict]:
        """Возвращает последние N записей метрик из таблицы metrics.

        Args:
            limit: максимальное количество возвращаемых записей

        Returns:
            Список словарей с метриками, отсортированных
            по убыванию времени создания
        """
        sql = """
            SELECT * FROM metrics
            ORDER BY created_at DESC
            LIMIT ?
        """
        with self._lock:
            cursor = self._connection.execute(sql, (limit,))
            rows = cursor.fetchall()
        return [dict(row) for row in rows]

    def get_fraud_rate_by_country(self) -> list[dict]:
        """Возвращает статистику мошенничества, сгруппированную по странам.

        Returns:
            Список словарей с полями: country, total (всего транзакций),
            fraud_count (количество мошеннических), fraud_rate (доля мошеннических)
        """
        sql = """
            SELECT
                country,
                COUNT(*) AS total,
                SUM(CASE WHEN is_fraud = 1 THEN 1 ELSE 0 END) AS fraud_count,
                ROUND(
                    CAST(SUM(CASE WHEN is_fraud = 1 THEN 1 ELSE 0 END) AS REAL)
                    / NULLIF(COUNT(*), 0),
                    4
                ) AS fraud_rate
            FROM inferences
            GROUP BY country
            ORDER BY fraud_count DESC
        """
        with self._lock:
            cursor = self._connection.execute(sql)
            rows = cursor.fetchall()
        return [dict(row) for row in rows]

    def get_fraud_rate_by_category(self) -> list[dict]:
        """Возвращает статистику мошенничества, сгруппированную по категориям мерчантов.

        Returns:
            Список словарей с полями: merchant_category, total,
            fraud_count, fraud_rate
        """
        sql = """
            SELECT
                merchant_category,
                COUNT(*) AS total,
                SUM(CASE WHEN is_fraud = 1 THEN 1 ELSE 0 END) AS fraud_count,
                ROUND(
                    CAST(SUM(CASE WHEN is_fraud = 1 THEN 1 ELSE 0 END) AS REAL)
                    / NULLIF(COUNT(*), 0),
                    4
                ) AS fraud_rate
            FROM inferences
            GROUP BY merchant_category
            ORDER BY fraud_count DESC
        """
        with self._lock:
            cursor = self._connection.execute(sql)
            rows = cursor.fetchall()
        return [dict(row) for row in rows]

    def get_throughput_stats(self) -> dict:
        """Возвращает сводную статистику производительности pipeline.

        Рассчитывает общее число событий, алертов, мошеннических транзакций,
        общую долю мошенничества и число событий за последнюю минуту.

        Returns:
            Словарь с ключами: total_events, total_alerts, total_fraud,
            fraud_rate, events_last_minute
        """
        with self._lock:
            # Общая статистика по инференсам
            cursor = self._connection.execute("""
                SELECT
                    COUNT(*) AS total_events,
                    SUM(CASE WHEN is_fraud = 1 THEN 1 ELSE 0 END) AS total_fraud,
                    ROUND(
                        CAST(SUM(CASE WHEN is_fraud = 1 THEN 1 ELSE 0 END) AS REAL)
                        / NULLIF(COUNT(*), 0),
                        4
                    ) AS fraud_rate
                FROM inferences
            """)
            row = cursor.fetchone()
            total_events = row["total_events"] or 0
            total_fraud = row["total_fraud"] or 0
            fraud_rate = row["fraud_rate"] or 0.0

            # Число алертов
            cursor = self._connection.execute("SELECT COUNT(*) AS cnt FROM alerts")
            total_alerts = cursor.fetchone()["cnt"] or 0

            # События за последнюю минуту
            cursor = self._connection.execute("""
                SELECT COUNT(*) AS cnt
                FROM inferences
                WHERE created_at >= datetime('now', '-1 minute')
            """)
            events_last_minute = cursor.fetchone()["cnt"] or 0

        return {
            "total_events": total_events,
            "total_alerts": total_alerts,
            "total_fraud": total_fraud,
            "fraud_rate": fraud_rate,
            "events_last_minute": events_last_minute,
        }

    def close(self) -> None:
        """Закрывает соединение с базой данных."""
        with self._lock:
            self._connection.close()
        self._logger.info("База данных закрыта")
