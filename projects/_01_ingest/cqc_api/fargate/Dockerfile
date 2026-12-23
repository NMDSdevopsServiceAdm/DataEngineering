FROM python:3.15-slim

WORKDIR /app

RUN mkdir -p /polars_scratch && chmod 777 /polars_scratch
ENV POLARS_TEMP_DIR=/polars_scratch
ENV PYTHONPATH=/app

# Dependencies. Installed before any source is copied so that a source-only
# change doesn't invalidate the pip layer.
COPY docker_requirements/requirements.txt .
COPY projects/_01_ingest/cqc_api/fargate/requirements-extra.txt .
RUN pip install --no-cache-dir -r requirements.txt -r requirements-extra.txt

# Shared libraries
COPY --link polars_utils polars_utils
COPY --link utils/file_utils.py utils/file_utils.py
COPY --link projects/_01_ingest/cqc_api/fargate/utils projects/_01_ingest/cqc_api/fargate/utils
COPY --link projects/_01_ingest/cqc_api/utils/cqc_api.py projects/_01_ingest/cqc_api/utils/cqc_api.py
COPY --link projects/_01_ingest/cqc_api/utils/validate_cqc_locations.py projects/_01_ingest/cqc_api/utils/validate_cqc_locations.py
COPY --link schemas/cqc_locations_schema_polars.py schemas/cqc_locations_schema_polars.py
COPY --link schemas/cqc_provider_schema_polars.py schemas/cqc_provider_schema_polars.py
COPY --link utils/column_names utils/column_names
COPY --link utils/column_values utils/column_values
COPY --link utils/value_labels utils/value_labels
COPY --link utils/aws_secrets_manager_utilities.py utils/aws_secrets_manager_utilities.py
COPY --link utils/cqc_local_authority_provider_ids.py utils/cqc_local_authority_provider_ids.py

# Copy all python jobs to WORKDIR
COPY --link projects/_01_ingest/cqc_api/fargate/*.py .

ENTRYPOINT ["python"]
