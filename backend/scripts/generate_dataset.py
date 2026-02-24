"""
Скрипт генерации реалистичного датасета транзакций для обнаружения мошенничества.

Генерирует набор данных с ~1% уровнем мошенничества, учитывая страновые риски,
категории мерчантов, время суток и устройственные риск-факторы.
"""

import argparse
import uuid
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


# --- Константы ---

COUNTRIES = ["RU", "US", "DE", "CN", "BR", "NG", "UA", "PL", "KZ", "UZ"]
COUNTRY_WEIGHTS = [0.35, 0.25, 0.12, 0.10, 0.06, 0.03, 0.04, 0.02, 0.02, 0.01]

HIGH_RISK_COUNTRIES = ["NG", "UA", "BR", "CN"]

MERCHANT_CATEGORIES = [
    "groceries",
    "electronics",
    "entertainment",
    "travel",
    "restaurants",
    "crypto",
    "gambling",
    "luxury",
]
CATEGORY_WEIGHTS = [0.25, 0.18, 0.15, 0.12, 0.12, 0.08, 0.06, 0.04]

HIGH_RISK_CATEGORIES = ["crypto", "gambling"]
MEDIUM_RISK_CATEGORIES = ["electronics", "luxury", "travel"]

# Временной диапазон — последние 180 дней
TIME_RANGE_DAYS = 180


def parse_args() -> argparse.Namespace:
    """Разбор аргументов командной строки."""
    parser = argparse.ArgumentParser(
        description="Генерация датасета транзакций для обнаружения мошенничества"
    )
    parser.add_argument(
        "--rows",
        type=int,
        default=450_000,
        help="Количество строк в датасете (по умолчанию: 450000)",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Зерно генератора случайных чисел (по умолчанию: 42)",
    )
    parser.add_argument(
        "--output",
        type=str,
        default="/app/data/transactions.parquet",
        help="Путь для сохранения файла (по умолчанию: /app/data/transactions.parquet)",
    )
    return parser.parse_args()


def generate_transaction_ids(n_rows: int, rng: np.random.Generator) -> list[str]:
    """Генерация уникальных UUID идентификаторов транзакций."""
    # uuid4 не зависит от rng, но воспроизводимость обеспечена через seed при других признаках
    return [str(uuid.uuid4()) for _ in range(n_rows)]


def generate_timestamps(n_rows: int, rng: np.random.Generator) -> np.ndarray:
    """
    Генерация временных меток транзакций за последние 180 дней.

    Возвращает массив unix-timestamp в секундах, отсортированный по возрастанию.
    """
    now = datetime.utcnow()
    start = now - timedelta(days=TIME_RANGE_DAYS)

    start_ts = start.timestamp()
    end_ts = now.timestamp()

    # Случайные метки времени в диапазоне
    timestamps = rng.uniform(start_ts, end_ts, n_rows)
    timestamps.sort()
    return timestamps


def timestamps_to_iso(timestamps: np.ndarray) -> list[str]:
    """Преобразование unix-timestamp в строки формата ISO 8601."""
    return [
        datetime.utcfromtimestamp(float(ts)).strftime("%Y-%m-%dT%H:%M:%S")
        for ts in timestamps
    ]


def compute_fraud_probabilities(
    n_rows: int,
    amounts: np.ndarray,
    countries: np.ndarray,
    categories: np.ndarray,
    timestamps: np.ndarray,
    risk_scores: np.ndarray,
) -> np.ndarray:
    """
    Вычисление вероятностей мошенничества с учётом множества факторов.

    Целевой общий уровень мошенничества: ~1%.

    Args:
        n_rows: Количество транзакций.
        amounts: Массив сумм транзакций.
        countries: Массив кодов стран.
        categories: Массив категорий мерчантов.
        timestamps: Массив unix-timestamp.
        risk_scores: Массив риск-оценок устройств.

    Returns:
        Массив вероятностей мошенничества в диапазоне [0, 0.4].
    """
    # Временная доля (0 = начало периода, 1 = конец)
    t_min = timestamps.min()
    t_max = timestamps.max()
    time_fraction = (timestamps - t_min) / (t_max - t_min + 1e-9)

    # Базовая вероятность с временным дрейфом (0.5% → 0.8%)
    base_p = 0.005 + 0.003 * time_fraction

    # Фактор суммы (нормализованный логарифм)
    amount_normalized = np.log1p(amounts) / np.log1p(50000.0)
    amount_factor = 1.0 + 3.0 * (amount_normalized ** 2)  # от 1x до 4x

    # Страновой фактор риска
    country_factor = np.where(np.isin(countries, HIGH_RISK_COUNTRIES), 2.5, 1.0)

    # Категорийный фактор риска
    cat_factor = np.ones(n_rows, dtype=float)
    cat_factor[np.isin(categories, MEDIUM_RISK_CATEGORIES)] = 2.0
    cat_factor[np.isin(categories, HIGH_RISK_CATEGORIES)] = 4.0

    # Фактор времени суток: ночные часы (0-6) множитель 1.8
    hours = np.array(
        [datetime.utcfromtimestamp(float(ts)).hour for ts in timestamps],
        dtype=float,
    )
    hour_factor = np.where(hours < 6, 1.8, 1.0)

    # Фактор риск-оценки устройства (нелинейный)
    risk_factor = 1.0 + 4.0 * (risk_scores ** 2)

    # Итоговая вероятность мошенничества
    fraud_p = (
        base_p
        * amount_factor
        * country_factor
        * cat_factor
        * hour_factor
        * risk_factor
    )

    # Ограничение сверху — не более 40%
    fraud_p = np.clip(fraud_p, 0.0, 0.4)
    return fraud_p


def generate_dataset(n_rows: int, seed: int, output_path: str) -> None:
    """
    Основная функция генерации датасета транзакций.

    Args:
        n_rows: Количество строк в датасете.
        seed: Зерно генератора случайных чисел.
        output_path: Путь для сохранения parquet-файла.
    """
    print(f"Начало генерации датасета: {n_rows} строк...")

    rng = np.random.default_rng(seed)

    print("Генерация признаков...")

    # Временные метки (отсортированы по возрастанию)
    timestamps = generate_timestamps(n_rows, rng)
    event_times = timestamps_to_iso(timestamps)

    # Суммы транзакций: логнормальное распределение, диапазон [1; 50000]
    amounts = np.exp(rng.normal(4.5, 1.5, n_rows))
    amounts = np.clip(amounts, 1.0, 50_000.0)
    amounts = np.round(amounts, 2)

    # Страны с весами
    country_weights_norm = np.array(COUNTRY_WEIGHTS) / np.sum(COUNTRY_WEIGHTS)
    countries = rng.choice(COUNTRIES, size=n_rows, p=country_weights_norm)

    # Категории мерчантов с весами
    category_weights_norm = np.array(CATEGORY_WEIGHTS) / np.sum(CATEGORY_WEIGHTS)
    categories = rng.choice(
        MERCHANT_CATEGORIES, size=n_rows, p=category_weights_norm
    )

    # Риск-оценка устройства: бета-распределение (скошено к нулю)
    device_risk_scores = rng.beta(1.5, 8, n_rows)
    device_risk_scores = np.round(device_risk_scores, 4)

    print("Вычисление вероятностей мошенничества...")

    fraud_probabilities = compute_fraud_probabilities(
        n_rows=n_rows,
        amounts=amounts,
        countries=countries,
        categories=categories,
        timestamps=timestamps,
        risk_scores=device_risk_scores,
    )

    # Генерация меток мошенничества по вероятностям
    random_draws = rng.uniform(0.0, 1.0, n_rows)
    is_fraud = (random_draws < fraud_probabilities).astype(int)

    print("Формирование датафрейма...")

    # UUID идентификаторы транзакций
    transaction_ids = generate_transaction_ids(n_rows, rng)

    df = pd.DataFrame(
        {
            "transaction_id": transaction_ids,
            "event_time": event_times,
            "amount": amounts,
            "merchant_category": categories,
            "country": countries,
            "device_risk_score": device_risk_scores,
            "is_fraud": is_fraud,
        }
    )

    # --- Статистика ---
    total = len(df)
    fraud_count = int(df["is_fraud"].sum())
    fraud_rate = fraud_count / total * 100
    mean_amount = float(df["amount"].mean())
    country_dist = df["country"].value_counts()

    print("Статистика датасета:")
    print(f"  Всего транзакций: {total}")
    print(f"  Мошеннических: {fraud_count} ({fraud_rate:.2f}%)")
    print(f"  Средняя сумма: {mean_amount:.2f}")
    print("  Распределение по странам:")
    print(country_dist.to_string())

    # --- Сохранение ---
    output = Path(output_path)
    output.parent.mkdir(parents=True, exist_ok=True)

    print(f"Сохранение в {output_path}...")

    table = pa.Table.from_pandas(df, preserve_index=False)
    pq.write_table(table, str(output))

    print("Датасет успешно сохранён!")


def main() -> None:
    """Точка входа скрипта."""
    args = parse_args()
    generate_dataset(
        n_rows=args.rows,
        seed=args.seed,
        output_path=args.output,
    )


if __name__ == "__main__":
    main()
