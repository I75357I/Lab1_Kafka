FROM python:3.11-slim
WORKDIR /app
RUN pip install --no-cache-dir confluent-kafka==2.3.0
COPY init_topics.py /app/init_topics.py
CMD ["python", "/app/init_topics.py"]
