FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /workspace
COPY pyproject.toml ./
COPY app ./app
COPY services ./services
COPY tests ./tests
COPY schemas ./schemas
RUN pip install --no-cache-dir ".[test]"

