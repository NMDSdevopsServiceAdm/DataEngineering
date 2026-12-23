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
COPY --link utils/file_utils.py /app/utils/file_utils.py
COPY --link utils/column_names /app/utils/column_names/
COPY --link utils/column_values /app/utils/column_values/
COPY --link utils/value_labels /app/utils/value_labels
COPY --link projects/_02_sfc_internal/utils /app/projects/_02_sfc_internal/utils

# Copy python jobs to WORKDIR
COPY --link projects/_02_sfc_internal/_01_cqc_ratings/fargate/*.py .
COPY --link projects/_02_sfc_internal/_01_cqc_ratings/fargate/utils /app/projects/_02_sfc_internal/_01_cqc_ratings/fargate/utils
COPY --link projects/_02_sfc_internal/_02_cqc_coverage/fargate/*.py .
COPY --link projects/_02_sfc_internal/_02_cqc_coverage/fargate/utils /app/projects/_02_sfc_internal/_02_cqc_coverage/fargate/utils
COPY --link projects/_02_sfc_internal/_03_reconciliation/fargate/*.py .

ENTRYPOINT ["python"]
