# Kafka Fraud Detection Pipeline

Потоковый pipeline обнаружения мошеннических транзакций на базе Apache Kafka (KRaft, без ZooKeeper).

**Поток данных:**
```
producer → raw-data → data-processor → processed-data → ml-consumer → ml-results → viz-consumer → SQLite
                                                                                                      ↓
                                                                                              Streamlit dashboard
```

**Стек:** Python 3.11 · Apache Kafka (bitnami, KRaft) · scikit-learn · SQLite · Streamlit + Plotly · Docker Compose

---

## Структура проекта

```
hw1_lab1/
├── docker-compose.yml          # оркестрация (profiles: single, cluster)
├── Makefile                    # команды запуска
├── .env.example                # пример переменных окружения
│
├── notebooks/
│   ├── eda.ipynb               # разведочный анализ датасета
│   ├── kafka_real_results.png  # результаты замеров
│   └── kafka_rf_minisr.png
│
├── frontend/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── streamlit_app.py        # дашборд мониторинга (localhost:8501)
│
└── backend/
    ├── requirements.txt        # зависимости для локального запуска скриптов
    ├── data/                   # transactions.parquet генерируется: make gen
    ├── artifacts/
    │   ├── model.joblib        # обученная модель (переобучить: make train)
    │   └── metrics.json        # метрики модели
    ├── scripts/
    │   ├── generate_dataset.py # генерация 450k транзакций
    │   └── train_model.py      # обучение HistGradientBoostingClassifier
    └── services/
        ├── common/             # общая библиотека для всех сервисов
        │   ├── config.py       # конфигурация через env vars
        │   ├── kafka.py        # базовый producer/consumer
        │   ├── db.py           # работа с SQLite
        │   ├── base.py         # базовый класс сервиса
        │   └── logging_utils.py
        ├── kafka_init/         # инициализация топиков Kafka
        │   ├── Dockerfile
        │   └── init_topics.py
        ├── producer/           # читает parquet, шлёт транзакции в raw-data
        │   ├── Dockerfile
        │   ├── main.py
        │   └── producer.py
        ├── data_processor/     # нормализация и обогащение → processed-data
        │   ├── Dockerfile
        │   ├── main.py
        │   └── processor.py
        ├── ml_consumer/        # ML-инференс → ml-results + alerts
        │   ├── Dockerfile
        │   ├── main.py
        │   └── inference.py
        └── viz_consumer/       # агрегация метрик → SQLite
            ├── Dockerfile
            ├── main.py
            └── aggregator.py
```

---

## Быстрый старт

### Предварительные требования

- Docker + Docker Compose
- Python 3.11+ и зависимости из `backend/requirements.txt` (только для `make gen` / `make train`)

### 1. Генерация датасета и обучение модели

```bash
pip install -r backend/requirements.txt

make gen    # генерация 450k транзакций → backend/data/transactions.parquet
make train  # обучение модели → backend/artifacts/model.joblib
```

> `model.joblib` уже включён в репозиторий, шаг `make train` можно пропустить.

### 2. Запуск — режим Single (1 брокер)

```bash
make up-single
```

### 3. Запуск — режим Cluster (3 брокера)

```bash
make up-cluster
```

### 4. Дашборд

```
http://localhost:8501
```

Обновляется каждую секунду в реальном времени.

### 5. Остановка

```bash
make down   # остановить сервисы (volumes сохраняются)
make clean  # полная очистка: контейнеры + volumes + сети
```

---

## Конфигурация Kafka

| Параметр | Single | Cluster |
|---|---|---|
| Брокеров | 1 | 3 |
| Replication Factor | 1 | 3 |
| min.insync.replicas | 1 | 2 |
| Producer acks | 1 | all |
| Партиций на топик | 3 | 3 |

### Топики

| Топик | Назначение |
|---|---|
| `raw-data` | сырые транзакции от producer |
| `processed-data` | обогащённые транзакции от data-processor |
| `ml-results` | результаты ML-инференса |
| `alerts` | транзакции с fraud_proba > threshold |
| `viz-data` | агрегированные метрики для дашборда |

---

## Эксперимент: ISR, RF и acks

Демонстрация отказоустойчивости в cluster режиме.

### Сценарий

```bash
# 1. Запуск кластера
make up-cluster

# 2. Проверка начального состояния (ISR: 1,2,3)
docker exec -it kafka-1 kafka-topics.sh --describe --topic raw-data --bootstrap-server localhost:9092

# 3. Останавливаем один брокер
docker stop kafka-2
# Через 10-15 сек ISR изменится на: 1,3

# 4. Останавливаем ещё один
docker stop kafka-3
# ISR: 1 — producer с acks=all получит NOT_ENOUGH_REPLICAS, запись остановится

# 5. Восстановление
docker start kafka-2
docker start kafka-3
# ISR вернётся к 1,2,3 через ~15-30 сек
```

### Результаты

| Активных брокеров | ISR size | acks=1 | acks=all (min.isr=2) |
|---|---|---|---|
| 3 | 3 | OK | OK |
| 2 (упал 1) | 2 | OK | OK — 2 >= min.isr |
| 1 (упали 2) | 1 | OK | NOT_ENOUGH_REPLICAS |

**acks=1** — подтверждение только от лидера. Высокая пропускная способность, но возможна потеря данных при падении лидера до репликации.

**acks=all** — подтверждение от всех реплик в ISR. Гарантирует durability, но блокирует запись если `ISR size < min.insync.replicas`.

**Вывод:** `acks=all` + `min.insync.replicas=2` при RF=3 даёт оптимальный баланс: переживает отказ одного брокера без потери данных.

---

## Скорость продюсера

Задаётся переменной `SPEED_MODE`:

| Режим | Описание | Параметры |
|---|---|---|
| `fixed` | фиксированная задержка | `SLEEP_MS` |
| `random` | случайная задержка | `SLEEP_MS_MIN`, `SLEEP_MS_MAX` |
| `burst` | без задержки | — |

```bash
SPEED_MODE=burst make up-single
SPEED_MODE=random SLEEP_MS_MIN=10 SLEEP_MS_MAX=50 make up-cluster
```

---

## ML-модель

**Алгоритм:** `HistGradientBoostingClassifier` (scikit-learn)

Выбран за нативную поддержку пропущенных значений, встроенную обработку категориальных признаков и высокую скорость обучения на датасетах >400k строк.

**Признаки:**

| Признак | Тип | Описание |
|---|---|---|
| `amount` | float | сумма транзакции |
| `amount_log` | float | log(amount) — нормализация распределения |
| `device_risk_score` | float | риск-скор устройства (0–1) |
| `hour` | int | час транзакции (0–23) |
| `day_of_week` | int | день недели (0–6) |
| `is_night` | bool | ночная транзакция (23:00–06:00) |
| `merchant_category` | str | категория торговца |
| `country` | str | страна |

**Порог алерта:** `ALERT_THRESHOLD=0.7` (настраивается через env). Транзакции выше порога попадают в топик `alerts` и подсвечиваются на дашборде.
