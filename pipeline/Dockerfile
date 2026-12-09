ARG PYTHON_IMAGE=python:3.12.12-slim-bookworm
FROM ${PYTHON_IMAGE}

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIPELINE_OUTPUT_DIR=/output
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 \
    && rm -rf /var/lib/apt/lists/*
COPY requirements.txt /app/requirements.txt
RUN python -m pip install --no-cache-dir -r requirements.txt
COPY pipeline /app/pipeline
COPY utils /app/utils
COPY training/tests/test_filter.py /app/training/tests/test_filter.py
COPY training/checkpoint_4_pipeline /app/training/checkpoint_4_pipeline
COPY data/stream_sessions.csv data/sessions_train.csv /app/data/
RUN mkdir -p /output
ENTRYPOINT ["python"]
CMD ["-m", "pipeline.test.evaluate", "--mode", "clock", "--output-root", "/output"]
