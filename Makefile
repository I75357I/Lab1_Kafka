.PHONY: up-single up-cluster down gen train logs ps clean help

# Режим single: 1 брокер, RF=1
up-single:
	KAFKA_MODE=single \
	KAFKA_BOOTSTRAP_SERVERS=kafka-1:9092 \
	KAFKA_CONTROLLER_BOOTSTRAP_SERVERS=kafka-1:9093 \
	KAFKA_INITIAL_CONTROLLERS=1@kafka-1:9093:bcdefghijklmnopqrstuvw \
	docker compose --profile single up --build -d
	@echo "Pipeline запущен в режиме single (1 брокер, RF=1)"

# Режим cluster: 3 брокера, RF=3
up-cluster:
	KAFKA_MODE=cluster \
	KAFKA_BOOTSTRAP_SERVERS=kafka-1:9092,kafka-2:9092,kafka-3:9092 \
	KAFKA_CONTROLLER_BOOTSTRAP_SERVERS=kafka-1:9093,kafka-2:9093,kafka-3:9093 \
	KAFKA_INITIAL_CONTROLLERS=1@kafka-1:9093:bcdefghijklmnopqrstuvw,2@kafka-2:9093:cdefghijklmnopqrstuvwx,3@kafka-3:9093:defghijklmnopqrstuvwxy \
	docker compose --profile cluster up --build -d
	@echo "Pipeline запущен в режиме cluster (3 брокера, RF=3)"

# Генерация датасета
gen:
	docker run --rm \
	  -v "$(PWD)/backend/data:/app/data" \
	  -v "$(PWD)/backend/scripts:/app/scripts" \
	  python:3.11-slim \
	  bash -c "pip install pandas numpy pyarrow -q && python /app/scripts/generate_dataset.py --output /app/data/transactions.parquet"
	@echo "Датасет сгенерирован!"

# Обучение модели
train:
	docker run --rm \
	  -v "$(PWD)/backend/data:/app/data" \
	  -v "$(PWD)/backend/artifacts:/app/artifacts" \
	  -v "$(PWD)/backend/scripts:/app/scripts" \
	  python:3.11-slim \
	  bash -c "pip install pandas numpy pyarrow scikit-learn joblib -q && python /app/scripts/train_model.py"
	@echo "Модель обучена и сохранена!"

# Остановка всех сервисов
down:
	docker compose --profile single --profile cluster down
	@echo "Все сервисы остановлены"

# Просмотр логов
logs:
	docker compose --profile single --profile cluster logs -f --tail=100

# Статус контейнеров
ps:
	docker compose --profile single --profile cluster ps

# Полная очистка
clean:
	docker compose --profile single --profile cluster down -v --remove-orphans
	@echo "Все контейнеры и тома удалены"

# Помощь
help:
	@echo "Доступные команды:"
	@echo "  make gen          - Сгенерировать датасет (450k транзакций)"
	@echo "  make train        - Обучить ML модель"
	@echo "  make up-single    - Запустить pipeline в режиме single (1 брокер)"
	@echo "  make up-cluster   - Запустить pipeline в режиме cluster (3 брокера)"
	@echo "  make down         - Остановить все сервисы"
	@echo "  make logs         - Просмотр логов"
	@echo "  make ps           - Статус контейнеров"
	@echo "  make clean        - Полная очистка"
