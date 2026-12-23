FROM python:3.15-slim

WORKDIR /app

RUN mkdir -p /polars_scratch && chmod 777 /polars_scratch
ENV POLARS_TEMP_DIR=/polars_scratch
ENV PYTHONPATH=/app

# Dependencies. Installed before any source is copied so that a source-only
# change doesn't invalidate the pip layer.
COPY docker_requirements/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Shared libraries
COPY --link projects/_98_hackathon/fargate/utils /app/projects/_98_hackathon/fargate/utils
COPY --link projects/_01_ingest/cqc_api/fargate/utils/postcode_matcher.py /app/projects/_01_ingest/cqc_api/fargate/utils/postcode_matcher.py
COPY --link polars_utils /app/polars_utils
COPY --link utils/file_utils.py /app/utils/file_utils.py
COPY --link utils/column_names /app/utils/column_names/
COPY --link utils/column_values /app/utils/column_values/
COPY --link utils/value_labels /app/utils/value_labels

# Copy python jobs to WORKDIR
COPY --link projects/_98_hackathon/fargate/_01_worker_turnover.py /app/_01_worker_turnover.py

ENTRYPOINT ["python"]
