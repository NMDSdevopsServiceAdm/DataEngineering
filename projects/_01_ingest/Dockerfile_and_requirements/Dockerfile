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
COPY --link polars_utils polars_utils
COPY --link utils/file_utils.py utils/file_utils.py
COPY --link utils/column_names utils/column_names
COPY --link utils/column_values utils/column_values
COPY --link utils/value_labels/ons_pd utils/value_labels/ons_pd
COPY --link projects/_01_ingest/ascwds/fargate/utils projects/_01_ingest/ascwds/fargate/utils
COPY --link projects/_01_ingest/capacity_tracker/fargate/utils projects/_01_ingest/capacity_tracker/fargate/utils
COPY --link projects/_01_ingest/cqc_pir/fargate/utils projects/_01_ingest/cqc_pir/fargate/utils

# Copy python jobs to WORKDIR
COPY --link projects/_01_ingest/cqc_pir/fargate/*.py .
COPY --link projects/_01_ingest/ascwds/fargate/*.py .
COPY --link projects/_01_ingest/capacity_tracker/fargate/*.py .
COPY --link projects/_01_ingest/ons_pd/fargate/*.py .
COPY --link projects/_01_ingest/direct_payment_recipients/fargate/*.py .

ENTRYPOINT ["python"]
