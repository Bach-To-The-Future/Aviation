FROM python:3.12-slim

RUN apt-get update && apt-get install -y netcat-openbsd && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir \
    boto3==1.37.27 \
    minio==7.2.16 \
    faker==30.8.0 \
    kafka-python==2.2.15
    
WORKDIR /app