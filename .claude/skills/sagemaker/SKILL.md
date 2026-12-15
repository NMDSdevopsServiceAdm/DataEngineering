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
2. Ask: "Does this need its own dev environment (branch data copied from main)?" A pushed branch builds its own buckets and copies main's datasets in (`copy-main-data` in `.circleci/config.yml`); an unpushed one has none.
   - **Yes:** create the branch (`<trello-number>-<short-description>`, ≤16 characters), `git commit --allow-empty -m "<trello-number> - Start branch"` and push it (`commit-push`), so the environment builds while the notebook is written.
   - **No** (e.g. reading main's datasets only): no branch or commit.

## Deriving S3 paths

Write real paths into the parameters cell; don't leave placeholders for the user to fill in.

- **Bucket:** `sfc-<branch>-datasets` for the current git branch (`sfc-main-datasets` for main). The bucket name comes from the Terraform workspace, which lowercases the branch and replaces non-alphanumerics with `-` (30 characters max); check the CI/CD output if unsure.
- **Layout:** `s3://<bucket>/domain=<domain>/dataset=<dataset>/` (some datasets add `version=<x>/`). Take `<domain>` and `<dataset>` from the step function's `--source` / `--destination` arguments in `terraform/pipeline/step-functions/` (`dynamic/*.json` and the top-level files).
- **Output prefix:** the step function's `--destination` for the stage being analysed. For comparisons, source = main's bucket, compare = the branch's.
- A notebook's own results go to the output location named in the parameters cell and nowhere else; say so in the title cell.

## Structure

1. **Title cell** (markdown): `# ` title, what it does, "Before running", where it writes.
2. **Parameters**: a markdown cell explaining each parameter, then **one** code cell tagged `parameters` holding every S3 path, setting and column name, including derived names (e.g. `f"{VALUE_COLUMN}_before"`). No path or column name is written anywhere else. Include `STORAGE_OPTIONS = None` when Polars reads S3 directly.
3. **Setup**: imports and display settings.
4. **Analysis sections**: a markdown cell (what it does, how to read the result) before **every** code cell. Never two code cells in a row.
5. **Results**: small summary tables last.

## Rules

- **Lazy.** `pl.scan_*`, never `pl.read_*`; select only needed columns early; `.collect()` or `sink_*` once, on small results (aggregates, counts). See CLAUDE.md "Scale is the top constraint"; check `polars-streaming-check` and `over-vs-join` before relying on streaming or rewriting `.over()`.
- **Column names are constants in the parameters cell.** Exception to CLAUDE.md's `utils/column_names` rule, because the repo isn't importable on the instance. Define each once; never inline a column-name string in analysis cells.
- **Markdown before every code cell**, explaining how to read each output, not just what the code does.
- **No saved outputs**: clear all outputs, plots included, before handing over.
- **Tables and charts.** Use matplotlib where a chart clarifies a result (trends, distributions); see the `dataviz` skill. Plot collected aggregates (`.to_list()`), never raw rows; keep the table alongside. Title and labelled axes on every chart, consistent colours per series, end the cell with `plt.show()`.
- **Concise.** No dead code, empty or duplicate cells; as few words as possible. Functions only for logic worth naming.
- **Output.** `print(...)` when a cell shows several tables; a bare last expression for a single one.
- **Re-scanning is fine.** Don't materialise a joined intermediate just to avoid it.
- **Don't paste credentials, access keys or AWS account IDs into a notebook**: it may be shared on the instance. Bucket names and S3 paths are fine.
- **Stopping the instance** isn't required (Claude can't do it, and the lifecycle config stops it after an hour idle), but stopping it when finished is good practice.

## Writing the `.ipynb`

No notebook editor is available, so write nbformat-4 JSON (a short throwaway script that builds the cell list and `json.dumps` it works well; don't keep the script). Use 1-space indent, trailing newline, `conda_python3` kernelspec, `cell-00`, `cell-01`, … ids, and the `parameters` tag on the parameters cell.

Before handing over, run every code cell locally with `uv run python` against small synthetic parquet files in a temp folder, overriding only the parameters-cell values (nothing touches AWS). The user then confirms it on the instance against a small dataset.
