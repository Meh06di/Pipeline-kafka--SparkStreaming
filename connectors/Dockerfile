FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1

WORKDIR /app

RUN apt-get update && apt-get install -y \
    curl \
    && rm -rf /var/lib/apt/lists/*


RUN pip install --no-cache-dir \
    kafka-python \
    requests

COPY weather-producer.py .

CMD ["python", "weather-producer.py"]
