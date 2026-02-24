"""
Скрипт обучения модели машинного обучения для обнаружения мошеннических транзакций.

Использует HistGradientBoostingClassifier из scikit-learn с временным разбиением
на обучающую и валидационную выборки. Сохраняет модель и метрики качества.
"""

import argparse
import json
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import (
    average_precision_score,
    confusion_matrix,
    f1_score,
    precision_score,
    recall_score,
    roc_auc_score,
)
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler
from sklearn.utils.class_weight import compute_sample_weight


def parse_args() -> argparse.Namespace:
    """Разбор аргументов командной строки."""
    parser = argparse.ArgumentParser(
        description="Обучение модели обнаружения мошенничества на транзакционных данных"
    )
    parser.add_argument(
        "--data",
        type=str,
        default="/app/data/transactions.parquet",
        help="Путь к parquet-файлу с транзакциями (по умолчанию: /app/data/transactions.parquet)",
    )
    parser.add_argument(
        "--output-dir",
        type=str,
        default="/app/artifacts",
        help="Директория для сохранения артефактов модели (по умолчанию: /app/artifacts)",
    )
    parser.add_argument(
        "--test-size",
        type=float,
        default=0.2,
        help="Доля данных для валидационной выборки (по умолчанию: 0.2)",
    )
    return parser.parse_args()


def load_data(data_path: str) -> pd.DataFrame:
    """
    Загрузка датасета из parquet-файла.

    Args:
        data_path: Путь к parquet-файлу.

    Returns:
        Загруженный датафрейм.
    """
    print(f"Загрузка датасета из {data_path}...")
    df = pd.read_parquet(data_path)
    print(f"Загружено {len(df)} строк")
    return df


def prepare_features(df: pd.DataFrame) -> pd.DataFrame:
    """
    Извлечение и формирование признаков из сырых данных.

    Добавляет столбцы:
    - hour: час из временной метки
    - day_of_week: день недели (0=понедельник, 6=воскресенье)
    - is_night: бинарный признак ночного времени (0-5 часов включительно)
    - amount_log: логарифм суммы транзакции

    Args:
        df: Исходный датафрейм с транзакциями.

    Returns:
        Датафрейм с добавленными признаками.
    """
    df = df.copy()

    # Парсинг временных признаков
    dt_series = pd.to_datetime(df["event_time"])
    hour = dt_series.dt.hour
    day_of_week = dt_series.dt.dayofweek

    df["hour"] = hour.values
    df["day_of_week"] = day_of_week.values

    # Ночной признак: часы от 0 до 5 включительно
    df["is_night"] = hour.isin(range(0, 6)).astype(int).values

    # Логарифм суммы (сглаживание правосторонней асимметрии)
    df["amount_log"] = np.log1p(df["amount"])

    return df


def time_based_split(
    df: pd.DataFrame, test_size: float
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Временное разбиение датафрейма на обучающую и валидационную выборки.

    Данные сортируются по event_time. Последние test_size * 100% строк
    уходят в валидацию — это предотвращает утечку данных из будущего.

    Args:
        df: Датафрейм, отсортированный или нет по времени.
        test_size: Доля строк для валидационной выборки (0 < test_size < 1).

    Returns:
        Кортеж (train_df, val_df).
    """
    # Сортировка по времени гарантирует корректное временное разбиение
    df_sorted = df.sort_values("event_time").reset_index(drop=True)
    split_idx = int(len(df_sorted) * (1.0 - test_size))
    train_df = df_sorted.iloc[:split_idx].copy()
    val_df = df_sorted.iloc[split_idx:].copy()
    return train_df, val_df


def build_pipeline(
    numerical_features: list[str],
    categorical_features: list[str],
) -> Pipeline:
    """
    Построение sklearn-пайплайна с препроцессором и классификатором.

    Числовые признаки масштабируются StandardScaler.
    Категориальные признаки кодируются OneHotEncoder.
    Классификатор — HistGradientBoostingClassifier.

    Args:
        numerical_features: Список числовых признаков.
        categorical_features: Список категориальных признаков.

    Returns:
        Сконфигурированный Pipeline.
    """
    preprocessor = ColumnTransformer(
        transformers=[
            ("num", StandardScaler(), numerical_features),
            (
                "cat",
                OneHotEncoder(handle_unknown="ignore", sparse_output=False),
                categorical_features,
            ),
        ]
    )

    # HistGradientBoostingClassifier не поддерживает class_weight напрямую;
    # баланс классов обеспечивается через sample_weight при вызове fit()
    pipeline = Pipeline(
        [
            ("preprocessor", preprocessor),
            (
                "classifier",
                HistGradientBoostingClassifier(
                    max_iter=200,
                    max_depth=6,
                    learning_rate=0.05,
                    min_samples_leaf=50,
                    random_state=42,
                ),
            ),
        ]
    )
    return pipeline


def evaluate_at_threshold(
    y_true: np.ndarray,
    y_prob: np.ndarray,
    threshold: float,
) -> dict[str, float]:
    """
    Вычисление метрик качества при заданном пороге классификации.

    Args:
        y_true: Истинные метки классов (0/1).
        y_prob: Предсказанные вероятности положительного класса.
        threshold: Порог для бинаризации вероятностей.

    Returns:
        Словарь с precision, recall и f1-score.
    """
    y_pred = (y_prob >= threshold).astype(int)
    return {
        "precision": float(precision_score(y_true, y_pred, zero_division=0)),
        "recall": float(recall_score(y_true, y_pred, zero_division=0)),
        "f1": float(f1_score(y_true, y_pred, zero_division=0)),
    }


def train_and_evaluate(
    data_path: str,
    output_dir: str,
    test_size: float,
) -> None:
    """
    Полный цикл обучения: загрузка, подготовка, обучение, оценка и сохранение.

    Args:
        data_path: Путь к parquet-файлу с данными.
        output_dir: Директория для сохранения модели и метрик.
        test_size: Доля данных для валидации.
    """
    # --- Загрузка данных ---
    df = load_data(data_path)

    print("Подготовка признаков...")
    df = prepare_features(df)

    # Определение признаков
    numerical_features: list[str] = [
        "amount",
        "amount_log",
        "device_risk_score",
        "hour",
        "day_of_week",
        "is_night",
    ]
    categorical_features: list[str] = ["merchant_category", "country"]
    all_features: list[str] = numerical_features + categorical_features
    target: str = "is_fraud"

    # --- Временное разбиение ---
    print("Разделение на обучающую/валидационную выборки (по времени)...")
    train_df, val_df = time_based_split(df, test_size)

    n_train = len(train_df)
    n_val = len(val_df)
    train_fraud_rate = train_df[target].mean() * 100
    val_fraud_rate = val_df[target].mean() * 100

    print(f"  Обучение: {n_train} строк (fraud rate: {train_fraud_rate:.2f}%)")
    print(f"  Валидация: {n_val} строк (fraud rate: {val_fraud_rate:.2f}%)")

    X_train = train_df[all_features]
    y_train = train_df[target].values
    X_val = val_df[all_features]
    y_val = val_df[target].values

    # --- Построение пайплайна ---
    pipeline = build_pipeline(numerical_features, categorical_features)

    # Взвешивание выборок для компенсации дисбаланса классов
    sample_weight = compute_sample_weight("balanced", y_train)

    print("Обучение модели (HistGradientBoostingClassifier)...")
    pipeline.fit(X_train, y_train, classifier__sample_weight=sample_weight)

    # --- Оценка на валидационной выборке ---
    print("Оценка на валидационной выборке...")
    y_prob = pipeline.predict_proba(X_val)[:, 1]

    roc_auc = float(roc_auc_score(y_val, y_prob))
    pr_auc = float(average_precision_score(y_val, y_prob))

    print(f"  ROC-AUC: {roc_auc:.4f}")
    print(f"  PR-AUC: {pr_auc:.4f}")

    # Матрица ошибок при пороге 0.5
    y_pred_05 = (y_prob >= 0.5).astype(int)
    cm = confusion_matrix(y_val, y_pred_05)
    print("  Confusion Matrix:")
    print(cm)

    # Метрики при пороге 0.5
    metrics_05 = evaluate_at_threshold(y_val, y_prob, threshold=0.5)
    print(f"  Precision @ 0.5: {metrics_05['precision']:.4f}")
    print(f"  Recall @ 0.5: {metrics_05['recall']:.4f}")
    print(f"  F1 @ 0.5: {metrics_05['f1']:.4f}")

    # Метрики при пороге 0.3
    metrics_03 = evaluate_at_threshold(y_val, y_prob, threshold=0.3)

    # --- Формирование словаря метрик ---
    metrics: dict = {
        "roc_auc": roc_auc,
        "pr_auc": pr_auc,
        "confusion_matrix": cm.tolist(),
        "threshold_0_5": {
            "precision": metrics_05["precision"],
            "recall": metrics_05["recall"],
            "f1": metrics_05["f1"],
        },
        "threshold_0_3": {
            "precision": metrics_03["precision"],
            "recall": metrics_03["recall"],
            "f1": metrics_03["f1"],
        },
        "dataset_info": {
            "n_train": n_train,
            "n_val": n_val,
            "train_fraud_rate_pct": round(train_fraud_rate, 4),
            "val_fraud_rate_pct": round(val_fraud_rate, 4),
        },
    }

    # --- Сохранение артефактов ---
    output = Path(output_dir)
    output.mkdir(parents=True, exist_ok=True)

    model_path = output / "model.joblib"
    metrics_path = output / "metrics.json"

    print(f"Сохранение модели в {model_path}...")
    joblib.dump(pipeline, str(model_path))

    print(f"Сохранение метрик в {metrics_path}...")
    with open(metrics_path, "w", encoding="utf-8") as f:
        json.dump(metrics, f, ensure_ascii=False, indent=2)

    print("Обучение завершено успешно!")


def main() -> None:
    """Точка входа скрипта."""
    args = parse_args()
    train_and_evaluate(
        data_path=args.data,
        output_dir=args.output_dir,
        test_size=args.test_size,
    )


if __name__ == "__main__":
    main()
