FROM python:3.11-slim

WORKDIR /app
COPY requirements.txt pyproject.toml ./
RUN pip install --no-cache-dir -r requirements.txt

COPY src/ ./src/
COPY registry/ ./registry/
ENV PYTHONPATH=/app/src
ENV DSP_REGISTRY_DIR=/app/registry/features

EXPOSE 8000
CMD ["uvicorn", "dsp.serving.app:app", "--host", "0.0.0.0", "--port", "8000"]
