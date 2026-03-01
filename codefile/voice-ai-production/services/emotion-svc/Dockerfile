FROM python:3.11-slim
RUN adduser --uid 1000 --disabled-password appuser
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY --chown=appuser:appuser main.py .
RUN mkdir -p /tmp/tts_cache /models && chown -R appuser:appuser /tmp/tts_cache /models
USER appuser
EXPOSE 8003wsl --update
CMD ["python", "main.py"]
