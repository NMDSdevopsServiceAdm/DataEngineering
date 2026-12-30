# Archiving and publication

**WORK IN PROGRESS**

## Monthly process: automatic and manual steps

Manual steps are marked in **bold**. Run log steps use `scripts/update_run_log.sh`; the detail is in `scripts/update_run_log_runbook.md`.

| # | Step | Trigger |
|---|---|---|
| 1 | Estimates pipeline runs | Automatic: four times a month |
| 2 | Archive and validate the run | Automatic: end of the estimates pipeline |
| 3 | `Publication-Assessment`: prepare the run, build assessment data and workbook | Automatic in `main`. **Manual on a branch, or if a second run overlapped it: start it with `{"run_number": N}`** |
| 4 | **Review the run's assessment workbook** | Manual (analysts) |
| 5 | **Approve the run** (`approved`) | Manual: `bash scripts/update_run_log.sh` |
| 6 | **Select the run for publication** (`selected_for_publication`) | Manual: same script, by the 15th |
| 7 | Promote the run to long-term storage | Automatic: part of step 6 |
| 8 | **Cut the release tag, then merge the `rel-<tag>` CHANGELOG PR** | Manual: the script prompts, the PR merge is by hand |
| 9 | **Start `Publication-Output` with `{"run_number": N}`** | Manual: the script offers to start it |
| 10 | Build the output dataset and data download workbook, then reconcile | Automatic: inside `Publication-Output` |
| 11 | **Publish the output** on the 15th at 09:30 | Manual |
| 12 | **Mark the run `locally_checked`** | Manual: process not yet written |

Before the first manual step each session: set `$Env:HOME`, run `aws-mfa` and `uv sync` (see the runbook's Prerequisites).
Before the first run in a new environment: upload `skills_for_care_logo.png` (see [Publishing a run](#publishing-a-run)).

## Archiving

### Frequency
The job role estimates pipeline runs four times per month, the first on or as close as possible to the 1st.
Each run calculates estimates across all time.
Archiving is the final stage of that pipeline (`Ind-CQC-Filled-Post-Estimates` step function), so it needs no manual trigger.

### What is archived
Each run is archived as three datasets in the datasets bucket (`sfc-<workspace>-datasets`):

| Dataset | Content | Kept |
|---|---|---|
| `domain=03_ind_cqc/dataset=01_filled_posts_08_archived_job_role_estimates/` | Job role estimates | About 60 days, unless promoted |
| `domain=03_ind_cqc/dataset=01_filled_posts_08_archived_job_role_estimates_metadata/` | Metadata used to merge and filter the estimates | About 60 days, unless promoted |
| `domain=03_ind_cqc/dataset=01_filled_posts_08_archived_job_role_estimates_run_log/` | One row per run, holding its flags | Permanently |

Only the columns listed in `JOB_ROLE_ESTIMATES_ARCHIVE_COLUMNS` and `JOB_ROLE_METADATA_ARCHIVE_COLUMNS` are archived (`archive_job_role_estimates.py`).
Each dataset is partitioned on `archive_date` (`yyyy-mm-dd`) and `run_number`.
`run_number` is one counter across all dates: 1 more than the highest run number already archived.
The older workplace level estimates are archived separately by `archive_filled_posts_estimates.py` and are not part of this process.

### Run log
The run log row records the archive time, the latest import date of each source dataset and the `commit_sha` of the deployed code.
Every flag (`approved`, `selected_for_publication`, `reconciled`, `locally_checked`, `promoted`) starts `False` and `tag`, `promoted_at` and `reconciled_at` start empty.
`promoted` and `reconciled` are set automatically; the others are set by hand.
Later steps set them: see [Assessment of readiness](#assessment-of-readiness) and [Publishing a run](#publishing-a-run).

### Validation
Three validation tasks run after the archive (`validate_archive_job_role_estimates.py`), one per dataset. Reports are written to the matching `..._validation` dataset.
- Estimates and metadata: expected schema, row count equal to the source, unique and non-null keys, and this run's partition present in both.
- Run log: expected schema, one row for the run, default flags, `commit_sha` set, and the same run number in all three datasets.

### If archiving fails
- **Run numbers have diverged**: the estimates and metadata archives disagree on the highest run number, so the next archive raises an error. Check the partitions in S3 by hand; the recovery process is not yet written.
- **A validation task fails**: read its report and fix the cause before approving the run.

## Publication

### Preparation
The `Publication-Assessment` step function starts automatically when the estimates pipeline succeeds, and prepares the run it has just archived.
Preparation merges the archived job role estimates and metadata, and filters the data to import dates from April six financial years ago onwards, then each quarter up to the start of the previous financial year, then each month for within the previous and current financial years.
The prepared data is stored per run, partitioned on archive date and run number, so a run can still be published after later runs have been archived.
The assessment data is then built from the prepared run. The assessment data is used to decide whether a run is approved for publication. It holds unfiltered filled post estimates as well as estimates filtered to where external data for benchmarking is available.
It is aggregated into high level groupings by region, service and job role.
It is partitioned on archive date and run number, so every assessed run is kept. Rebuilding a run replaces that run's partition only.
The same step fills the assessment workbook from the assessment data and saves `monthly_tracking_summary_<archive_date>_<run_number>.xlsx` under `dataset=monthly_tracker_filled_posts_02_assessment_workbook/`, which the publication crawler excludes.
Every run gets a workbook, so each candidate can be reviewed before it is approved. Workbooks are removed after about two months.

### Assessment of readiness
We look at the cumulative percentage change in filled posts per month over time, using the run's assessment workbook.
We benchmark our trend against external data.
We investigate and resolve irregularities until we are satisfied the outputs are accurate.
Assessing a run and approving it are separate: assessing is the review, approving is our decision that the run is accurate.
We record approval by setting `approved` for the run in the run log with `scripts/update_run_log.sh` (see `scripts/update_run_log_runbook.md`).
We must publish an output on the 15th of each month at 09:30, unless that is outside working time, upon which we will publish as soon as possible afterwards.

### Publishing a run
Several runs can be approved in a month, so choosing the one to publish is a separate decision and a separate run log update.
Select it with `scripts/update_run_log.sh`, setting `selected_for_publication`.
Only an approved run archived since the 1st of the month can be selected, and selecting another run moves the selection.
The script can then start the `Publication-Output` step function with `{"run_number": N}`; otherwise start it by hand with that input.
It builds an output dataset from the assessment data, then a data download Excel workbook from that output dataset. The Excel workbook has four tables; T0 to T3.
T0 (filled posts) and T1 (% change in filled posts) hold every job group and role. T2 (location count) and T3 (% change in location count) hold "All job roles" rows only.
The output dataset and workbook are only built for a selected run, so the step function fails without a `run_number`.
The data download Excel workbook is saved as `monthly_tracker_data_download_<archive_date>_<run_number>.xlsx` under `dataset=monthly_tracker_filled_posts_03_output_workbook/`, which the publication crawler excludes.
The workbook's Frontpage logo is read from `publication/logo/skills_for_care_logo.png` in the pipeline resources bucket; the job fails if it is missing or empty, so upload it before the first run.
The reconciliation step reads the workbook back and checks its T0 to T3 tables against the prepared values (with their `[s]` and `[x]` labels and rounding). It also checks the archive's filled posts totals for each period, job role and job group.
To change a workbook's layout or wording, see `projects/_99_publication/monthly_tracker_filled_posts/MAINTAINING_WORKBOOKS.md`.

If a second estimates run finishes while `Publication-Assessment` is still running for the previous run, the assessment step may read the other run's prepared data.
Start `Publication-Assessment` again with that run's `run_number` to build its assessment data.

### Long term storage
When a run is selected for publication the archived output used to make it is copied into a long-term storage bucket.
The run log is not copied; the one beside the rolling archive is the only record of a run's flags.
Archived data in the holding bucket that was never selected is removed after about two months.
