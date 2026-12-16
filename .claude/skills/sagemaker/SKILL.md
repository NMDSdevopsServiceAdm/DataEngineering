---
name: sagemaker
description: Use when creating or editing a Jupyter notebook for the `data-engineering-notebook` SageMaker instance, or when asked to "compare two outputs", "diff old vs new dataset", "write an ad-hoc notebook", or "plot/chart/visualise" results in a notebook. General guidance for ad-hoc notebooks, including deriving the branch's S3 paths and personalising an existing notebook.
---

# SageMaker notebooks

Ad-hoc analysis runs as Jupyter notebooks on the `data-engineering-notebook` SageMaker instance (launch steps in `NOTEBOOKS.md`). The instance has Polars and matplotlib (`conda_python3` kernel; Polars comes from conda, so avoid very new Polars APIs). Notebooks stay self-contained: they don't import this repo.

Notebooks are **not committed**. They live on the instance. Claude can't reach AWS or the instance: it writes the `.ipynb` locally, the user uploads and runs it. Never run a notebook against AWS from here.

## Where notebooks are saved

`notebooks/<ticket>/<name>.ipynb` in this repo's working folder. `notebooks/` and `*.ipynb` are gitignored, so nothing is committed. Always tell the user the full path of the file written.

## Start

1. Ask: "Does a similar notebook already exist on the instance?"
   - **Yes (repeat work):** the user downloads it from SageMaker into `notebooks/<ticket>/`. Claude reads it and personalises it: paths, parameters, column names, title. Keep its structure.
   - **No:** write a fresh notebook following the structure below.
2. Use the current ticket branch if there is one (`new-ticket` creates it). Only if you're on `main` and the work needs branch data, ask whether to create one (`<trello-number>-<short-description>`, ≤16 characters).
   - A branch's bucket exists only once a commit is pushed (CI builds it and copies only the datasets listed under `copy-main-data` in `.circleci/config.yml`; read anything else from main's bucket, or run the step function first), and its new outputs only after the step function has run on it. If the branch isn't pushed yet, push it (`git commit --allow-empty -m "<trello-number> - Start branch"` if nothing is committed; `commit-push`). Once CI has finished, the user runs the step function and the notebook points at the output it creates.
   - Default to the branch's `sfc-<workspace>-datasets` bucket. Use `sfc-main-datasets` only for main's data, e.g. as the source side of a comparison.

## Deriving S3 paths

Write real paths into the parameters cell, not placeholders. Derive the bucket name even if the branch isn't pushed yet.

- **Bucket:** `sfc-<workspace>-datasets`, where the workspace is the git branch lowercased with each run of non-alphanumerics replaced by one `-` (30 characters max). Main is `sfc-main-datasets`.
- **Layout:** `s3://<bucket>/domain=<domain>/dataset=<dataset>/` (some datasets add `version=<x>/`). Find `<domain>`, `<dataset>` and any version by searching `domain=` in `terraform/pipeline/step-functions/` (`dynamic/*.json` and top-level files). Paths use `${dataset_bucket_uri}` for the bucket; flag names vary, and values can sit on their own line.
- **Output prefix:** the step function's destination path for the stage being analysed. For comparisons, source = main's bucket, compare = the branch's.
- If a notebook writes anything, it writes only to the output location named in its parameters cell.

## Structure

1. **Title cell** (markdown): `# ` title and what it does.
2. **Parameters**: a markdown cell explaining each parameter, then **one** code cell holding every S3 path, setting and column name, including derived names (e.g. `f"{VALUE_COLUMN}_before"`). No path or column name is written anywhere else. Include `STORAGE_OPTIONS = None` when Polars reads S3 directly.
3. **Setup**: imports and display settings.
4. **Analysis**: a brief markdown cell before each code cell saying what it does and/or how to read its output. Order follows the flow of the analysis.

**Split into several notebooks** when the work has distinct stages or a decision point (e.g. explore, decide, then apply). Each notebook should run top to bottom without skipping cells, and stay short enough that a decision isn't buried halfway down. Say in the title cell which notebook comes next and what to decide before running it.

## Rules

- **Lazy.** `pl.scan_*`, never `pl.read_*`; select only needed columns early; `.collect()` or `sink_*` once, on small results (aggregates, counts). See CLAUDE.md "Scale is the top constraint"; check `polars-streaming-check` and `over-vs-join` before relying on streaming or rewriting `.over()`.
- **Column names are constants in the parameters cell.** Exception to CLAUDE.md's `utils/column_names` rule, because the repo isn't importable on the instance. Define each once; never inline a column-name string in analysis cells.
- **Tables and charts.** Use matplotlib where a chart clarifies a result (trends, distributions); see the `dataviz` skill. Plot collected aggregates (`.to_list()`), never raw rows; keep the table alongside. Title and labelled axes on every chart, consistent colours per series, end the cell with `plt.show()`.
- **Don't paste credentials, access keys or AWS account IDs into a notebook**: it may be shared on the instance. Bucket names and S3 paths are fine.
- **Stopping the instance** isn't required (Claude can't do it, and the lifecycle config stops it after an hour idle), but stopping it when finished is good practice.

## Writing the `.ipynb`

No notebook editor is available, so write nbformat-4 JSON (a short throwaway script that builds the cell list and `json.dumps` it works well; don't keep the script), with a `conda_python3` kernelspec. Before handing over, check the JSON loads and every code cell parses; run the cells locally against small synthetic parquet files only if the logic is complex. The user then runs it on the instance.
