FROM apache/spark:3.5.2

WORKDIR /app

USER root

COPY --chown=185:185 weather_stream.py /app/weather_stream.py

USER 185