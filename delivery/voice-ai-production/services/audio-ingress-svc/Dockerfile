FROM python:3.11-slim AS builder
WORKDIR /build
RUN pip install --no-cache poetry
COPY requirements.txt .

FROM python:3.11-slim AS runtime
RUN adduser --uid 1000 --disabled-password appuser
WORKDIR /app
COPY --from=builder /build/requirements.txt .
RUN pip install --no-cache -r requirements.txt
COPY --chown=appuser:appuser main.py .
USER appuser
EXPOSE 8001
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8001", "--workers", "2"]
