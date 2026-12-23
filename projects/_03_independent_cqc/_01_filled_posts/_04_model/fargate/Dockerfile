FROM python:3.15-slim

WORKDIR /app

RUN mkdir -p /polars_scratch && chmod 777 /polars_scratch
ENV POLARS_TEMP_DIR=/polars_scratch
ENV PYTHONPATH=/app

# Dependencies. Installed before any source is copied so that a source-only
# change doesn't invalidate the pip layer.
COPY docker_requirements/requirements.txt .
COPY projects/_03_independent_cqc/_01_filled_posts/_04_model/fargate/requirements-extra.txt .
RUN pip install --no-cache-dir -r requirements.txt -r requirements-extra.txt

# Shared libraries
COPY --link polars_utils /app/polars_utils
COPY --link utils/file_utils.py /app/utils/file_utils.py
COPY --link projects/_03_independent_cqc/utils /app/projects/_03_independent_cqc/utils
COPY --link projects/_03_independent_cqc/_01_filled_posts/_04_model/utils /app/projects/_03_independent_cqc/_01_filled_posts/_04_model/utils
COPY --link projects/_03_independent_cqc/_01_filled_posts/_04_model/registry/model_registry.py /app/projects/_03_independent_cqc/_01_filled_posts/_04_model/registry/model_registry.py
COPY --link utils/column_names /app/utils/column_names/
COPY --link utils/column_values /app/utils/column_values/

# Copy all python jobs to WORKDIR
COPY --link projects/_03_independent_cqc/_01_filled_posts/_04_model/fargate/*.py .

ENTRYPOINT ["python"]
