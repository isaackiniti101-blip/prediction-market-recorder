FROM python:3.12-slim AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir .

RUN useradd --create-home --uid 10001 recorder \
    && mkdir -p /data \
    && chown recorder:recorder /data
USER recorder

ENV RIKA_DATA_DIR=/data
STOPSIGNAL SIGTERM
ENTRYPOINT ["rika-recorder"]
