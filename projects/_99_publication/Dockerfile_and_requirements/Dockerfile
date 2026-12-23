FROM python:3.15-slim
WORKDIR /app
RUN mkdir -p /polars_scratch && chmod 777 /polars_scratch
ENV POLARS_TEMP_DIR=/polars_scratch
ENV PYTHONPATH=/app

# Dependencies. Installed before any source is copied so that a source-only
# change doesn't invalidate the pip layer.
COPY docker_requirements/requirements.txt .
COPY projects/_99_publication/Dockerfile_and_requirements/requirements-extra.txt .
RUN pip install --no-cache-dir -r requirements.txt -r requirements-extra.txt

# Shared libraries
COPY --link polars_utils /app/polars_utils
COPY --link utils/file_utils.py /app/utils/file_utils.py
COPY --link scripts/update_run_log.py /app/scripts/update_run_log.py
COPY --link schemas/archive_run_log_schema_polars.py /app/schemas/archive_run_log_schema_polars.py
COPY --link utils/column_names /app/utils/column_names/
COPY --link utils/column_values /app/utils/column_values/
COPY --link utils/value_labels /app/utils/value_labels/
COPY --link projects/_99_publication/monthly_tracker_filled_posts/fargate/utils /app/projects/_99_publication/monthly_tracker_filled_posts/fargate/utils
COPY --link projects/_99_publication/monthly_tracker_filled_posts/templates /app/projects/_99_publication/monthly_tracker_filled_posts/templates

# Copy all python jobs to WORKDIR
COPY --link projects/_99_publication/monthly_tracker_filled_posts/fargate/*.py .

ENTRYPOINT ["python"]
