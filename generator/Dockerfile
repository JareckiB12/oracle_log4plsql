FROM python:3.12-slim

WORKDIR /app

RUN pip install --no-cache-dir oracledb==2.5.1

COPY generator.py /app/generator.py

ENTRYPOINT ["python", "-u", "/app/generator.py"]
