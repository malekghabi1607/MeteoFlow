FROM python:3.12.12-slim-bookworm

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY requirements.txt ./
RUN python -m pip install --no-cache-dir -r requirements.txt \
    && groupadd --system meteoflow \
    && useradd --system --gid meteoflow meteoflow \
    && install -d -o meteoflow -g meteoflow /app/data/raw
COPY src ./src
COPY scripts/check-infrastructure.py ./scripts/
USER meteoflow
