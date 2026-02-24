FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir confluent-kafka==2.3.0 pydantic==2.5.0 pandas==2.1.3 numpy==1.26.2 pyarrow==14.0.1

COPY services/ /app/services/

ENV PYTHONPATH=/app

CMD ["python", "-m", "services.data_processor.main"]
