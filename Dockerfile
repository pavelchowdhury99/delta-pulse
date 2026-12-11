# syntax=docker/dockerfile:1
FROM python:3.11-slim

WORKDIR /app

COPY pyproject.toml .
RUN --mount=type=cache,target=/root/.cache/pip pip install .

COPY delta_pulse/ ./delta_pulse/
COPY scripts/ ./scripts/

EXPOSE 8080

CMD ["python", "-m", "delta_pulse.main"]
