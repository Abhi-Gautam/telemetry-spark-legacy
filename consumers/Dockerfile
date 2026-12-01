FROM python:3.12-slim
RUN pip install --no-cache-dir confluent-kafka==2.6.1
COPY mock_consumer.py /app/mock_consumer.py
ENTRYPOINT ["python3", "/app/mock_consumer.py"]
