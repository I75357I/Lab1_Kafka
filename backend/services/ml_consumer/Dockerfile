FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir confluent-kafka==2.3.0 pydantic==2.5.0 pandas==2.2.3 "numpy>=2.0.0,<3" scikit-learn==1.7.2 joblib==1.5.3 "pyarrow>=16.0.0"

COPY services/ /app/services/

ENV PYTHONPATH=/app

CMD ["python", "-m", "services.ml_consumer.main"]
