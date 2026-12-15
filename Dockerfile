ARG BASE_IMAGE=python:3.12.12-slim-bookworm
FROM ${BASE_IMAGE}
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /work
RUN apt-get update && apt-get install -y --no-install-recommends fonts-dejavu-core poppler-utils && rm -rf /var/lib/apt/lists/*
COPY requirements.txt /tmp/stream-requirements.txt
RUN pip install --no-cache-dir -r /tmp/stream-requirements.txt
ENTRYPOINT ["python"]
