# Changelog

All notable changes to this project will be documented in this file.


## [Unreleased]

### Added
- Added a rule to Employment Status cleaning that nulls counts for organisations where "other" is 50% or more of staff (excluding Shared Lives workplaces).
- Added a rule to Employment Status cleaning that nulls counts for workplaces with unstable employee share, using each workplace's median employees share.
- Added a rule to Employment Status cleaning that nulls counts for a single workplace-month with 10 or more staff whose employees share is 50 or more percentage points below its workplace's median.
- Added rate columns for the rolling average to Starters, Leavers and Vacancies cleaning, null for workplaces under 10 or job roles under 1 estimated employees.
- Added 12-month rolling starter, turnover and vacancy rates, pooled across workplaces by job role, primary service type and region, to Starters, Leavers and Vacancies imputation.
- Added short-term imputed starter, turnover and vacancy rates to Starters, Leavers and Vacancies imputation, filling each workplace job role's known rate along the rolling average within 2 years of, or 5 years between, known rates.


### Changed
- Upgraded Polars to 2.2.0, pointblank to 1.4.0 and great-tables to 1.3.0, replacing the deprecated `cut` with `bin_intervals` and making tests independent of join row order.
- Validation reports now fail the task when a pointblank step cannot be evaluated, instead of passing it silently.
- Upgraded the AWS Terraform provider to `~> 6.58.0` and the error notification Lambda to the `python3.15` runtime.
- Removed committed SageMaker notebooks and their tests; the sagemaker skill is now general guidance.


### Improved
- Removed repeated Categorical/Enum casts from the ind CQC merge and job role estimates jobs; each column is now cast once, in the clean job that creates it.
- Cast number of beds, total staff, worker records, job role counts and care home status count to Int16 where they are created. Grouped providers and archived job role metadata history need a one-off migration to the new types.
- Job role estimate validations now scan data lazily instead of loading the whole table.
- Job role estimate validation distinct-count and fewer-nulls checks, and ASC-WDS worker raw validation's distinct-count check, now read only their own columns.
- Replaced stage-local out-of-range nulling helpers (capacity tracker, ASC-WDS workplace) with shared `null_outside_bounds` expression in `polars_utils`.


### Fixed
- Fixed the job role rolling ratio sometimes being a tiny negative number by summing as Float64 and clipping to 0 to 1.
- Fixed ASC-WDS worker raw data validation running out of memory by scanning the data lazily.
- Fixed the CQC locations delta flatten validation failing the task by removing its invalid `relationships_types` check, as that column legitimately holds nulls and empty lists.
- Fixed the CQC API delta download jobs failing when nested struct fields from the API were missing or in a different order to the schema.


## [v2026.11.0] - 15/12/2026

### Added
- Added latitude and longitude to the merged and monthly coverage datasets, with validation checks.
- Added `provider_id`, `current_region`, `current_cssr` and `primary_service_type` to the SLV estimates dataset, with validation checks.
- Added validation of the monthly coverage dataset to the SfC-Internal step function.
- Added validation of the Flatten CQC Ratings data requests and benchmarks outputs to the SfC-Internal step function.
- Added validation of the three Reconciliation outputs to the SfC-Internal step function.
- Added a `catch-up` skill that summarises merged work over a date range for an engineer returning from leave, focused on new and changed shared functions.
- Added `current_cssr` to the Employment Status merged dataset, with a validation check.
- Extended the Hackathon Worker Turnover train split to 1 October 2025, with `is_leaver` and `turnover_rate` set to null in the train split from 1 December 2024.
- Added a "Comp prev publication - JR" sheet to the Monthly Tracker assessment workbook, comparing previous and current publication percentage changes by job role; the existing sheet is now "Comp prev publication - MS".
- Added imputed hourly pay minus National Living Wage and days sick (straight-line between known values, then carried forward and back) to the Hackathon Worker Turnover job.
- Added a student destination to the Hackathon Worker Turnover job holding the test split without `is_leaver` or `turnover_rate`; the test split now holds only its key columns, `is_leaver` and `turnover_rate`. Each dataset has its own validation script.
- Added years in role and years in sector, at the establishment's latest save date (null when the start is after it), to the Hackathon Worker Turnover job output.
- Added `keep_value_if_changed_expr` to `cleaning_utils`, an expression that keeps a value only on the import date that first shows its change date. The Hackathon Worker Turnover job uses it for `hourly_pay` and `days_sick`, and no longer includes `pay_save_date`.
- Added a shared hackathon scoring function that checks students' predictions and returns worker-level (AUC, Brier score) and workplace-level (mean absolute error of leave rate, for workplaces with at least 10 scored workers) scores against the held-back test answers.
- Added organisation ID and training flag (with labels) to the Hackathon Worker Turnover output.
- Added CSSR and region, matched from the workplace postcode to the ONS postcode directory, to the Hackathon Worker Turnover job output.
- Added `keep_value_if_changed_expr` to `cleaning_utils`, an expression that keeps a value only on the import date that first shows its change date. The Hackathon Worker Turnover job uses it for `hourly_pay` and `days_sick`, and no longer includes `pay_save_date`.
- Added age imputation to the Hackathon Worker Turnover job, with the source of each age.
- Added ethnicity and within/outside adult social care source of recruitment group labels, imputed, to the Hackathon Worker Turnover job output and its validation.
- Added a guide to maintaining the Monthly Tracker workbooks, and documented where to find them.
- Added a train/holdout/test `split` column to the Hackathon Worker Turnover job, with each split written separately and the train and test splits validated.
- Added a validation job for the Hackathon Worker Turnover output.
- Added the National Living Wage rate at each snapshot, and hourly pay minus it, to the Hackathon Worker Turnover job.
- Added `hourly_pay_minus_nlw_clean` to the Hackathon Worker Turnover job, the pay difference from the National Living Wage with negative values and values above the 99th percentile for its import date and job role set to null.
- Added a `_labels` column for 9 coded raw worker columns (not nationality or country of birth) to the Hackathon Worker Turnover job output; unmapped codes keep their raw code.
- Added `hours` and `hourly_pay` columns to the Hackathon Worker Turnover job, replacing the raw hourly rate, salary, contracted hours and average hours columns.
- Added previous run April and short-term cumulative percentage changes, and their differences from the current run, to the Monthly Tracker assessment.
- Added job group rollup rows to the Monthly Tracker assessment data, validated against the "All job roles" rows and ignored by the reconciliation check.
- Added a job group comparison against the promoted archive to the Monthly Tracker reconciliation check.
- The publication output job builds the data download workbook and saves it to S3, and the reconciliation check compares it with the prepared tables.
- Added nationality and country of birth groups (British or UK, EEA, Non-EEA) to the Hackathon Worker Turnover job output.
- Added a headcount reconciliation gap and tolerance flag to the Hackathon Worker Turnover job; gaps outside tolerance are not valid for analysis.
- Added an `age_clean` column to the Hackathon Worker Turnover job, nulling ages of 80 or more and ages 3 or more years from the worker's median implied birth year; ages are imputed from it.

### Changed
- Upgraded Python from 3.11 to 3.15, with the dependency pins it needs (numpy, pandas, pyarrow, scikit-learn, pyyaml).
- Upgraded Polars to 2.2.0, pointblank to 1.4.0 and great-tables to 1.3.0, keeping rounding half away from zero and making tests independent of join row order.
- Upgraded the AWS Terraform provider to `~> 6.58.0` and the error notification Lambda to the `python3.15` runtime.
- Removed the unused imputed_pir_filled_posts_model column, its imputation and validation from the Independent CQC pipeline.
- Recoded ASC-WDS workplace starters, leavers and vacancies job role values of -1 or null to 0 where the matching total is 0 or more.
- Standardised CQC rating labels in Flatten CQC Ratings, nulled "Regulations met" and "Not all regulations met", and raised an error before writing if any rating is unknown.
- Removed PySpark references from documentation, Claude skills, the PR template (removing the two old templates) and the `.show()` pre-commit message.
- Removed PySpark references from documentation, Claude skills, the PR template and the `.show()` pre-commit message.
- Removed unused PySpark utility functions, schemas and their tests and test data.
- Updated the archiving and publication guide and tightened the Monthly Tracker workbook guide.
- Replaced the PySpark CQC ratings job with the Polars version in SfC-Internal, removing the Glue job.
- The Monthly Tracker data download workbook now shows filled posts and their percentage change (T0, T1) for every job group and role; location counts are on a new T2 and their percentage change on a new T3, both for all job roles only.
- Updated the SageMaker skill to encourage matplotlib plots in notebooks, asks up front whether the work needs a branch (pushed with an empty commit so its dev environment builds), and trimmed it to what Claude needs.
- Selected, renamed and ordered the Hackathon Worker Turnover output columns (dropping the rest), and limited every split to rows valid for analysis.
- Removed the Hackathon Worker Turnover validation jobs and their tests, and the validation step from its state machine; the state machine is now the filter job then the crawler.
- Renamed the Hackathon Worker Turnover datasets: `worker_turnover_test` is now `worker_turnover_answers` and `worker_turnover_student` is now `worker_turnover_predict`. The holdout dataset and its validation are removed, and `split` values are now `train` and `predict`.
- Filled null worker attributes in the Hackathon Worker Turnover job from the same worker's other import dates.
- Updated the `pytest-pattern` skill and STYLEGUIDE.md so tests for functions that only add columns derive the input by dropping the new columns from the expected data.
- Replaced negative (not known/recorded) values and the not known, not disclosed and unknown codes in the Hackathon Worker Turnover job's raw worker columns with null.
- Monthly Tracker cumulative percentage change is now null for each group's baseline period, so the data download workbook shows [x] (the assessment workbook is also affected).
- The assessment workbook's "Comp prev publication" sheet shows percentage changes instead of filled post counts.
- Replaced negative (not known/recorded) values in the Hackathon Worker Turnover job's raw worker columns with null.
- Publication output rows list England, Eastern and East Midlands first, then the other regions alphabetically, with main services in their published order.
- Removed the location-level permanent and temporary ratio rule from the Employment Status clean job; the organisation-level rule now needs 10 or more staff.

### Improved
- Moved `create_standard_ratings_dataset` and `add_location_id_hash` into the CQC ratings utils module alongside the other flattening helpers.
- Dropped unneeded columns from the hackathon worker turnover output at their last use.
- Made the Trello cards skill ask clarifying questions before drafting cards.
- Removed the pyspark and pydeequ dependencies, Spark CircleCI steps, Spark test fixture and unused Glue job infrastructure.
- Improved the `flatten_cqc_ratings` job test with a mocked call-check test that each stage receives the previous stage's output.

### Fixed
- Fixed the Flatten CQC Ratings good or outstanding flag so null-rated rows no longer set a location's flag to 0.
- Fixed the latest CQC rating flag so "Current" wins over "Historic" on tied dates.
- Fixed duplicate rows in cleaned filled posts when care-home rows contained nulls, by replacing the winsorization anti-join with a filter.
- Fixed implausible start dates in the Hackathon Worker Turnover job: mistyped centuries are corrected, and dates after the import date or implying a start age under 16 are nulled before and after imputation. Removed `startage` from the output.


## [v2026.10.0] - 09/11/2026

### Added
- Added 25 raw ASC-WDS worker columns to the Hackathon Worker Turnover job output, with start and pay dates as dates.
- Added a cleaned main service ID (nulls filled from other import dates) to the cleaned ASC-WDS workplace data, now used by the Hackathon Worker Turnover job in place of the worker data's main service type ID.
- Added run log runbook guidance for fixing AWS permissions errors.
- Added an `establishment_active` flag, with months since last save at each snapshot, to the Hackathon Worker Turnover job, and carried the save date through the cleaned ASC-WDS worker data.
- Added main service type ID to the cleaned ASC-WDS worker data, and a `main_service_type` recode to the Hackathon Worker Turnover job, which now also drops workers without a location ID.
- Added an `is_leaver` flag to the Hackathon Worker Turnover job, true when a worker is absent from the snapshot 12 months later (null if none exists).
- Added an `establishment_in_both_snapshots` flag to the Hackathon Worker Turnover job; `is_leaver` is null where it is false.
- Added `turnover_rate`, `plausible_turnover` and `valid_for_analysis` to the Hackathon Worker Turnover job; a turnover rate of 0 (no leavers in the year) or 1 (everyone left) is implausible.
- Added share scoring (error, Brier, top 1, skill, coverage) to model evaluation utils.
- Added a manually-run Hackathon Worker Turnover Step Function that filters the cleaned ASC-WDS worker data to permanent and temporary workers, keeping the earliest file in each month from January 2020, then crawls the output.
- The assessment job fills the assessment workbook and saves it to S3.
- Added the mapping of assessment data to the Comp prev publication and comparison sheets of the assessment workbook.
- Added the mapping of assessment data to the Filled posts sheet of the assessment workbook.
- Added a writer that fills the assessment workbook template and fails if the template or written cells do not match the cell map.
- Added cumulative percentage change columns for the filtered filled posts of each comparison term to the assessment data.
- Added estimated starters, leavers and vacancies counts, with source columns, to the Starters, Leavers and Vacancies Pipeline estimate step in place of estimated rates. The merge step now also carries the employment status estimate source column.
- Added estimated starter, turnover and vacancy rates with source columns to the Starters, Leavers and Vacancies Pipeline.
- Added a period label column (e.g. "Mar 2026") to the prepared publication data, used by the download tables.
- Added a one-row count of all reconciliation potentials (workplaces that could be matched to CQC if they fixed their location ID).
- Added validation of the job role estimates archive run log.
- Added validation of the monthly tracker assessment data.
- Added validation of the monthly tracker prepared publication data.
- Added a full-month period label (e.g. "March 2026") to the monthly tracker publication data.
- Added a builder for the public monthly statistics download workbook: pages written from `templates/output_workbook_pages.yaml`, plus gptables T0, T1 and T2 sheets with `< 10` shown for suppressed filled posts.
- Extended the run log update script to select a run for publication and start Publication-Output for it, set the `reconciled` and `locally_checked` flags, and list the month's runs.
- Added a builder for the public monthly statistics download workbook: pages written from `templates/workbook_pages.yaml`, plus gptables T0, T1 and T2 sheets with `< 10` shown for suppressed filled posts.
- Mapped unfiltered Capacity Tracker posts and location counts to the assessment workbook's "No filters - long term" sheet.
- The assessment workbook writer now fills the B7 heading and B14 criteria note on the long term comparison sheet, and the B7 heading on the No filters sheet.
- Added the previously published run's filled posts and the percentage change from them to the assessment data.
- Added a 60-day expiration rule to the job role archive's rolling estimates and metadata datasets; the run log is unaffected.
- Added 60-day expiration rules to the publication prepared data, assessed data, validation reports and workbooks; `_03_output` is unaffected.
- Added a long-term archive S3 bucket for promoted job role archive runs, with a bucket policy denying object deletion to everyone except the Admin role.
- Added a CircleCI workflow that, once approved, tags the selected and reconciled run's commit `vYYYY.MM.N`, records the tag in the archive run log, and opens a PR moving that commit's CHANGELOG entries under the version.
- Extended the run log update script to automatically copy a selected run's estimates and metadata into the long-term archive bucket, setting a new `promoted` flag.
- Extended the run log update script to automatically copy a selected run's estimates, metadata and run log into the long-term archive bucket, setting a new `promoted` flag.
- Added a Publication-Output step that waits for a run to be promoted, reconciles the public output's total filled posts with the promoted archive's, and sets `reconciled` and `reconciled_at` in the run log.
- Extended the run log update script to cut the release tag `vYYYY.MM.N` on a selected run's commit, record the tag in the run log and open a PR moving that commit's CHANGELOG entries under the version; a branch bucket only prints what it would do.
- Added a GitHub Action that merges PRs labelled `ready-to-merge` to main one at a time, waiting for the previous prod deploy.

### Changed
- Included all job role and job group rows, with a job role column, in the monthly tracker output.
- Extended the Publication-Output reconciliation to compare filled posts for each period and job role, failing with the role and period named when a role differs or is in only one source.
- Changed the Trello card drafting skill to ask open questions first, label cards by dependency tier, and start each description with /new-ticket.
- Assessment percentage change columns are now Float64 to reduce rounding drift.
- Changed the assessment workbook titles to show the run number, and excluded the workbook folder from the publication Glue crawler.
- Converted the CQC ratings assessment flattening to Polars.
- Converted the CQC ratings overall-data check to Polars.
- Converted the CQC ratings standard dataset creation and location ID hashing to Polars.
- Converted the CQC ratings formatting steps to Polars.
- Converted the merging of CQC ratings to Polars.
- Converted the CQC ratings benchmark dataset creation to Polars.
- Changed the period label column names to `period_label_short` and `period_label_long`, so output column names change.
- Changed the assessment template to fixed "Cumulative % change" table headings, no longer written per run.
- Removed the unused GitHub merge queue CircleCI workflow and `gh-readonly-queue` branch exclusions.
- Renamed employment status and SLV columns to one naming scheme (`ascwds_`/`estimated_` prefix, `emp_stat_`, `pct`, ordered stage suffixes), so output column names change.
- Changed the run log update script to default to the `run-log-updater` role for the main bucket.
- Changed the DPR dataset version to be set once in a Terraform variable instead of hardcoded in the DPR step functions.
- Stopped copying the run log into the long-term archive bucket; Publication-Output now waits for the run's metadata there.
- Renamed the SLV step function to Ind-CQC-EmpStat-SLV and reordered it so worker and workplace data are prepared in separate branches, workplace data is validated, and the SLV counts steps are no longer run.
- Changed the download workbook to build its T0, T1 and T2 sheets from the single publication output table.
- Standardised `coalesce_with_source_labels` so values are always Float32 and the source column is cast to its Enum where one exists.
- Renamed publication and assessment columns to shorter names without the workbook prefixes or `_term` suffix.
- Changed Publication-Output to write one download table of rounded filled posts, location counts and percentage changes from the assessed data, instead of three tables.
- Renamed the employment status deduplicated count columns to `_clean` in the clean step instead of copying them, so no `_dedup` columns are output.
- Made the raw column optional in `update_filtering_rule` (now `uncapped_col_name`, only needed when winsorizing) and updated all callers.
- Partitioned the publication assessment data by archive date and run number so each assessed run is kept.
- Split the starters, leavers and vacancies filtering rule into one class per metric, each with its own allowed values.
- Changed SLV cleaning to deduplicate raw starters, leavers and vacancies, then create cleaned columns and filtering rules, with matching validation.
- Replaced the monthly tracker assessment's CT period percentage change columns with cumulative and April-on-April percentage change columns for filled posts and location counts, and added an unfiltered long-term CT total with its cumulative change.
- Split the monthly tracker publication into `Publication-Assessment`, which starts when filled post estimates succeed, and `Publication-Output`, which builds the public data for a selected `run_number`.
- Changed the SLV turnover, starter and vacancy rates to use the final employment status estimates (`estimated_employees`) instead of raw counts, reading only the needed columns in the SLV merge and running the employment status steps first in Ind-CQC-SLV.
- Changed filled posts model training to score each model with 5-fold cross-validation and save a full set of metrics. Models now fitted on all training rows instead of an 80/20 split. Known values are ASC-WDS for care homes and ASC-WDS plus PIR for non-res, so the `metrics` in `metadata.json` aren't comparable with earlier runs.
- Reduced the monthly data kept in the publication pipeline to the previous financial year onwards.
- Changed the CircleCI archive sample seed to also sync archive run 2 of 2026-10-15 for the job role estimates and metadata.
- Changed the CircleCI archive sample seed to sync only run 2 of 2026-10-15 of the run log.
- Changed the reconciliation potentials count to exclude deregistered CQC locations without a successor.
- Changed the suppressed filled posts label in the public monthly workbook from `< 10` to `[s]`.
- Tidied monthly tracker publication columns: added a rounded filled posts column, and removed the Tableau label (`_formatted`) columns from the publication output and the formatted percentage columns from the T1/T2 download tables.
- Removed the `cqc_location_import_date_abbreviated` and `cqc_location_import_date_full` columns from the monthly tracker publication output.
- Changed ASC-WDS workplace cleaning to null starters, leavers and vacancies job role columns where their total is not known, and to cast the totals to integers.
- Changed the Trello card drafting skill to start each card with a TODO and to rename "Summary" to "The problem to solve".
- Changed the merge-when-ready GitHub Action to run from `main` rather than the labelled PR's copy of the script and workflow.
- Cast the CQC location ID to `LocationCatType` in each ingest clean job and removed the later casts that only existed because it arrived as a string.
- Cast the ASC-WDS establishment ID to `EstablishmentCatType` in the workplace and worker clean jobs, validated in both, and removed the later casts that only existed because it arrived as a string.
- Renamed the Sub ICB areas based on the May 2026 ONS Postcode Directory.
- Renamed the filled posts, total employed, location count and cumulative percentage change publication columns to the `<filtered/unfiltered>_<short/medium/long>_<ct/sfc>_<measure>` pattern, and prefixed the remaining filled posts and location count columns with `filtered_` or `unfiltered_`.
- Changed the merge-when-ready GitHub Action to delete the branch and destroy its dev environment after merging.

### Improved
- Split the assessment workbook helpers into text, values and writer modules, with no change to the workbook produced.
- Rounded percentage values and removed decimals from count tables before writing them to the assessment workbook.
- Replaced the literal table headings in the assessment cell map with shared column value classes.
- Removed two Polars warnings from the filtering rule update and the ASC-WDS workplace duplicate cleaning.
- Renamed the monthly tracker workbook modules and template to `output_` and `assessment_` prefixes, and shared the period month, templates folder, column width and workbook-open test helpers between them.
- Removed redundant starters, leavers and vacancies bounding from the ASC-WDS workplace cleaning job.


### Fixed
- Fixed run promotion leaving an empty write-check test object in the long-term archive bucket on every run.
- Fixed SLV deduplication keeping repeated values at workplaces where a job role stays blank.

- Fixed the monthly tracker publication's same service type filter to check each term's window, not the whole history.
- Fixed a flaky thread-count test in the run diagnostics tests.
- Fixed ASC-WDS workplace cleaning to null all starters, leavers or vacancies job roles when the total or any role is negative or 999.
- Fixed the CQC API delta downloads failing on short CQC outages: requests now retry for up to 30 minutes in main and about a minute in other workspaces (`CQC_API_RETRY_BUDGET_SECONDS`, set in Terraform) and the Step Function retries failed download tasks.


## [v2026.09.0] - 13/10/2026

### Added
- Added scripts to mark a run as approved in the job role estimates archive run log, and copied the run log into branch dataset buckets in CircleCI.
- Moved the job role estimates archive and its two validations from the standalone Ind-CQC-Archive step function into the Independent CQC filled posts estimates step function, and removed Ind-CQC-Archive.
- Added a Polars scaffold for the CQC ratings flatten job, run in SfC-Internal alongside the PySpark job. It writes to separate `_polars` datasets and its failure doesn't stop the other jobs.
- Added a run log table to the job role estimates archive, recording one row per run.
- Added validation checks for columns that are created but never checked, across the Independent CQC filled posts, employment status, starters/leavers/vacancies, CQC locations/providers ingest, CQC PIR, Capacity Tracker, ONS postcode directory and direct payment recipients validators.
- Added a `col_vals_in_set`/distinct-count validation check for ASC-WDS workplace `region_id`, the one ASC-WDS-adjacent categorical column that previously had no validation backing it.
- Joined worker-derived employment status counts into the SLV merge step, collapsing worker job roles to the published scheme already used by workplace and job-role-estimate data, and applying the same null-location and date-reduction filtering `_00_prepare_workplace` already uses so the worker and workplace import dates line up for the join.
- Added has_continuous_data_since_date to publication cleaning utils. It flags locations with capacity tracker data as either a care home or non-res at all periods from a given date onwards. The two capacity tracker columns are coalesced then checked for completeness.
- Added a capacity tracker dispersion filter to publication cleaning utils. It flags locations whose capacity tracker employee numbers swing more than two standard deviations from the national average swing over a given period, so unusually volatile locations can be excluded. Care home and non-residential locations are each compared only against locations of their own type, and locations with no capacity tracker data (or too few import dates to judge) in the period are excluded too.
- Added an aggregation step to the publication clean job that collapses location-level rows up to one row per import date, job role, region and service type, summing filled posts and counting distinct locations. It also produces three independent assessment aggregates (one per long/medium/short term sampling window) over only the rows passing that window's consistent service, dispersion and has-data filters, summing filled posts, counting distinct locations, and summing capacity tracker total employed. This aggregated output is now the publication clean job's sink target.
- Added period-on-period and cumulative percentage change columns for capacity tracker total employed to the publication clean job, calculated per region, job role and service type over each of the long, medium and short term assessment windows.
- Added rollup rows to the publication clean job for "England", "All CQC locations", "All CQC care homes" and "All job roles", so the Tableau and Excel downloads can offer them as top-level filter options.
- Added a clean step to the employment status pipeline that deduplicates the 5 employment status count columns as a single unit (a row is only treated as repeated if all 5 are unchanged) and adds a percentage-share column per employment status, via two new reusable `_03_independent_cqc` project-level utilities intended for future gender/ethnicity breakdowns too. Extended its validation from a row-count-only check to also cover the 10 new columns.
- Added display-formatted columns to the publication clean job: each filled posts aggregate gets a comma-formatted or millions-abbreviated string (e.g. "800,000" or "1.175m"), and the import date gets abbreviated and full month-year string formats (e.g. "Jan 2026" and "January 2026").
- Added a data-quality cleaning step for the SLV clean job that nulls ASCWDS's `999` "not known" code in starters/leavers/vacancies and records why in a filtering-rule column per metric.
- Joined cleaned PIR (staff leavers, staff vacancies) and Capacity Tracker (agency hours, plus care home agency headcounts) data into the employment status merge step, so it's available for checking SLV and employment status estimates.
- Added a modelling dataset builder to investigate employment status models.
- Added short-term imputation and a rolling average to the employment status impute job: each location and job role's 5 employment status percentages are imputed by interpolating gaps of up to 5 years and carrying the first/last known value up to 2 years beyond the known range, then smoothed into a 6-month rolling average per primary service type, region and job role, with each location counted equally. Region is now carried through from the job role metadata at the merge step. Validation covers region completeness and expected values, that imputed and rolling average percentages fall between 0 and 1, that the rolling average has no nulls, and that both sum to 1.
- Added project-level model evaluation utilities to `_03_independent_cqc` (location cross-validation folds, a never-submitted flag and a period-to-period jumpiness measure) for the filled posts and employment status models to share.
- Added `lookback_cap_filter_expr` (12-year cap, 6-month buffer) for job-role-estimates, replacing quarterly sampling; moved `reduced_data_filter_expr` to publication's own utils as its last remaining user.
- Added a new "Estimate SLV counts" stage to the Ind-CQC-SLV state machine (`_05_estimate_counts`), with its own row-count validation step. The stage is currently a placeholder pass-through pending the starters/leavers/vacancies count derivation logic.
- Added project-level group-share aggregation and R²/MAE scoring utilities to `_03_independent_cqc`, for any categorical breakdown model.
- Added group-level totals scoring (R² and weighted absolute % error) to the project-level model evaluation utilities, for scoring filled posts model predictions.
- Added a project-level utility that nulls chosen columns for groups where a subset's share of the group total is too low, for reuse across categorical breakdowns.
- Added a Polars scaffold for the `_02_cqc_coverage` project (pass-through job plus placeholder helper functions) and wired it to run in parallel to the existing PySpark coverage pipeline for output comparison.
- Ported the `_02_cqc_coverage` Polars job's core merge logic from its PySpark placeholders: ASC-WDS purge-date flagging and deduplication, the aligned-date join of ASC-WDS data onto CQC locations, the in-ASC-WDS flag, merged-coverage deduplication, the latest-current-CQC-rating join, the provider-name join, and the reduced (latest-import-month) output, which now really filters instead of passing the full dataset through.
- Added the locality manager dashboard columns (LA coverage, month-on-month change, new registrations) to the `_02_cqc_coverage` Polars job, completing its PySpark-to-Polars port.
- Added T0/T1/T2 data-download tables (estimated filled posts and CQC locations, and their annual/monthly percentage change) to the publication clean job, one row per financial year historically and per month for the current financial year.
- Ported the `_02_cqc_coverage` Polars job's core merge logic from its PySpark placeholders: ASC-WDS purge-date flagging and deduplication, the aligned-date join of ASC-WDS data onto CQC locations, the in-ASC-WDS flag, merged-coverage deduplication, the latest-current-CQC-rating join, the provider-name join, and the reduced (latest-import-month) output, which now really filters instead of passing the full dataset through. Also narrowed its 4 source reads to the same curated column lists the PySpark version selects, instead of reading every column from each source.
- Added a `_clean` copy of each deduplicated employment status count and a data-quality cleaning step for the EmpStat clean job that nulls a location's or org's employment status counts (and their percentage-share columns) where too few of their reported staff have a recorded permanent/temporary status to trust the split, and records why in a filtering-rule column.
- Migrated the `_02_cqc_coverage` job's core merge logic (ASC-WDS purge-date handling, the aligned-date join, deduplication, the latest-CQC-rating and provider-name joins, and the latest-month output) from PySpark to Polars, running in parallel to the existing pipeline for output comparison.
- Added a data-quality cleaning step for the EmpStat clean job that nulls an org's permanent, temporary, bank-or-pool, agency and other employment status counts (and their percentage-share columns) where too few of its reported staff have a recorded permanent/temporary status to trust the split, and records why in a filtering-rule column.
- Added a step to the EmpStat clean job that creates a `_clean` copy of each deduplicated employment status count, with a filtering-rule column recording whether each row is populated or missing data.
- Added a `check-main-tip` job at the start of the prod plan, approval, apply and dependency deploy group that fails a main pipeline whose commit is no longer the tip of `main`, so an older pipeline reaching the group after a newer one cannot apply its older plan or sync older code.
- Added controlled rounding (banded, rounding half away from zero) for estimated filled posts and 1dp percentage formatting for annual/monthly change, applied to the publication clean job's T0/T1/T2 download tables, for parity with the manually-published reference's own rounding convention.
- Added a `merge-queue-checks` CircleCI workflow (lint and tests only, no deploy) for GitHub merge queue branches, kept those branches out of the dev deploy workflow and the dev-environment delete hook, and serialised the prod terraform plan, approval, apply and dependency deploy so overlapping merges to main cannot collide on the state lock, with a gate that fails a main pipeline whose prod deploy was skipped or cancelled instead of reporting it as success.
- Added full imputation to the employment status impute job, filling remaining gaps by carrying each location and job role's known percentages along the rolling averages, with validation of the result. Renamed the short-term imputed percentage columns to `*_imputed_for_trendline`.
- Added published label classes and column names for the publication outputs, and used them in the publication clean job.
- Added a `sagemaker` skill with notebook templates for comparing outputs, comparing data before and after a filter and scoring rolling-average durations, plus a setup notebook that keeps them up to date on the SageMaker instance.

- Added a shared definition of the rows a filled posts model trains on, now used by the model training job.
- Added filled posts model cross-validation helpers: out-of-fold predictions from a model spec and non-res size bands.
- Added financial year, row-level, per-period bias and bias slope scoring to the project-level model evaluation utilities.
- Added utilities to score filled posts models on held-out locations and save the metrics beside a model run. Not yet used by any job.
- Added the assessment workbook template for the monthly tracker publication, with a cell map and tests that check it.

### Changed
- Replaced the employment status magic-number split with estimated percentages (cleaned, then imputed, then rolling average), their source, and estimated counts and employees. Removed the rates CSV input.
- The CQC PIR and ONS postcode directory ingests now start the Ind CQC filled posts estimates pipeline on success.
- Changed the job group labels (`JobGroupLabels`) from snake_case to human-readable values, e.g. "direct_care" to "Direct care", so `main_job_group_labels` data values change on every run.
- Added the Excel packages `gptables`, `xlsxwriter`, `pandas`, `numpy`, `openpyxl` and `pyarrow` to the publication Fargate image, and extended the Docker pin test to cover every `requirements-extra.txt`.
- Added a `trello-cards` Claude Code skill that drafts paste-ready Trello cards from a plan or a one-line idea.
- Restructured the Direct Payment Recipients pipeline to match Independent CQC: numbered job and dataset names, parallel validation, and error notification with an always-run crawler.
- Converted the split PA filled posts into ICB areas step of the Direct Payment Recipients pipeline from PySpark to Polars.
- Added `number_of_beds_at_provider` to the grouped providers output dataset.
- Increased the upper limit of CT combined trendline validation from 2.0 to 2.5.
- Changed employment status count deduplication to judge staleness per workplace and import date rather than per job role: counts are only nulled when no job role changed.
- Consolidated ASC-WDS code-label vocabulary (7 workplace/worker columns) into a single Python source of truth, retiring `data_labels_lookup.csv`.
- Moved the 9 ASC-WDS `ColumnValues` classes (main job role, employment status, establishment type, parent permission, is parent, main service id, registration type) plus `PublishedJobRoleLabels` (moved alongside them to avoid a circular import, since it subclasses `MainJobRoleLabels`) from `categorical_column_values.py` into `ascwds_labelled_vocab.py`, so that module owns the classes as well as their code-to-label dicts, and retired reconciliation's own hand-rolled `region_id` label dict in favour of the shared one, which also now labels the `-1` ("not known") region_id code that dict never covered - previously left as the raw `-1` in the reconciliation report. Also removed the unused `estimate_filled_posts_geography_labels_dict`.
- Migrated the reconciliation job (CQC deregistration reports for ASC-WDS singles/subs and parent accounts) from PySpark/Glue to Polars on the `_02_sfc_internal` shared Fargate task, folding its Dockerfile into that project's shared `Dockerfile_and_requirements` image alongside `cqc_coverage`, renumbering its folder to `_03_reconciliation`, and removing the old Glue job, its PySpark code, and their tests/fixtures.
- Migrated the SfC Internal coverage job (merged coverage dataset, including the locality manager dashboard columns) from PySpark/Glue to Polars/ECS at its existing dataset paths, replacing the old Glue job and removing its PySpark code, Glue Terraform resources, and now-orphaned shared utils/fixtures. Outputs were compared against the previous PySpark version's output in Athena and matched exactly before cutover.
- Moved the starters/leavers/vacancies (SLV) pipeline from its own `_07_workforce_characteristics` project into `_03_independent_cqc` as `_03_starters_leavers_vacancies`, and folded its deployment onto IND CQC's existing shared Fargate task, retiring the separate ECS task, ECR repo and Docker image it used to run on.
- Split the SLV pipeline into two sibling pipelines under `_03_independent_cqc`: `_02_employment_status` (worker-derived data) and `_03_starters_leavers_vacancies` (workplace-derived data), each with their own prepare/merge/clean/impute/estimate stages, with SLV's merge consuming employment status's cleaned output.
- Merged the two DPR ingestion jobs (survey and external) into a single Polars job on the shared `_01_ingest` Fargate task, taking `--source`, `--dataset` (`survey`/`external`), and `--destination` as run-time arguments instead of hardcoding the destination path in Terraform each year, and removed the now-unused PySpark CSV-reading utilities and their tests/fixtures, since this was the last remaining PySpark CSV ingestion in the repo. Added a manually-started `Ingest-DPR-Data` step function to replace the deleted Glue jobs' manual-run trigger point.
- Cut over the CQC PIR clean and validate-cleaned jobs from PySpark/Glue to Polars/pointblank on the shared `_01_ingest` Fargate task, replacing the old Glue jobs and their Step Function wiring entirely. Outputs were compared against the previous PySpark version's output in Athena and matched exactly before cutover.
- Carried `care_home_status_count` through the job role archive and publication merge jobs, and added a `consistent_service` boolean column to the publication clean job that is true when a location has always had the same care home status.
- Reshaped the SLV pipeline's aggregated employment status data from one row per employment status into one row per location, establishment, import date and job role, with a worker count column per employment status, replacing the pass-through placeholder. Updated its validation's expected row count to match the new grain.
- Removed 18 unused helper functions across `utils/`, `polars_utils/` and a couple of project-specific `fargate/utils` modules that had no call sites outside their own tests, along with their dedicated tests and any fixture data/schemas used only by those tests. Also removed 50 orphaned test fixture rows/schemas across the repo's `unittest_data` files that were no longer referenced by any test.
- Sourced the SLV clean job's employees column from the ASC-WDS worker file (permanent plus temporary employment status counts) instead of the workplace job-role data, and narrowed the ingest job-role selector/bounding to only starters/leavers/vacancies now that employees no longer needs bounding there (it's a mandatory field with no -1/-2 "not known" sentinel); added explicit null handling in the SLV clean job's rate calculations for employees-is-zero cases.
- Removed the unused `student` employment status value from `EmploymentStatusLabels`/`EmploymentStatusID`, confirmed absent from production ASC-WDS worker data, consolidated the SLV employment-status pivot onto a single label list, and added a full-coverage validation check for the cleaned employment status columns.
- Renamed the job role filled posts estimate columns so the final, most-accurate estimate has the short canonical name.
- Moved the temporary employment-status-rates split from the employment status pipeline's merge stage to its estimate stage, along with its validation checks, so it runs closer to where its output is used.
- Consolidated and reorganised the SLV/employment-status column-name classes in `ind_cqc_pipeline_columns.py`.
- Moved `EmploymentStatusRatesColumns` (renamed `EmploymentStatusMagicNumberRateColumns`) into the shared `ind_cqc_pipeline_columns.py`, alongside the other column-name classes.
- Replaced the job role archive validation's single "at least 1 row" check with schema, row-count-against-source, and primary-key uniqueness/completeness checks scoped to just the newly-written partition for each output (estimates and metadata), plus a cross-output check confirming both outputs received the same run's partition.
- Moved the filled posts models' date-index step into a shared, reusable `_03_independent_cqc` utility (`add_date_index`).
- Serialised the dev CircleCI image build, terraform plan/apply and environment destroy per branch, and added a job that fails a pipeline whose apply didn't run.
- Moved the `_03_independent_cqc` Dockerfile out of `_01_filled_posts` and up to the project level (`projects/_03_independent_cqc/Dockerfile_and_requirements/`), as the image also builds the employment status and starters/leavers/vacancies jobs. Updated the path in `docker-bake.hcl`; the Dockerfile itself is unchanged.
- Changed SLV starters/leavers/vacancies deduplication to judge staleness per workplace and import date rather than per job role, independently per metric, via a new `independent` mode on the shared `remove_repeated_values_over_time_as_group` utility that batches all three metrics into one pass.
- Replaced the PySpark DPR prepare and merge Glue jobs with one Polars Fargate step, and removed the intermediate `_prepared` datasets and the remaining PySpark DPR code.
- Moved the extrapolation, interpolation and imputation utilities, with their tests and test data, to the project-level `_03_independent_cqc` utils.
- Added run selection to the publication merge step: start Publication with `{"run_number": N}` to merge that archived job role estimates run, or with no input for the latest run. The resolved run is logged.

### Improved
- Selected key question ratings by name in both current and historic CQC ratings, raising an error if a name is repeated within a list.
- Confirmed the DPR extrapolation ratio model doesn't depend on input row order, with tests that feed it reversed and interleaved rows, and added a validation check that estimated DPR data has one row per LA area and year, which the model relies on.
- Combined the three near-identical CI scripts that decide whether a push should seed the raw bucket, seed the archive sample data or run the CQC integration tests into one `scripts/select_ci_gate.py`, so adding a new gate is one entry in its list of trigger paths. Added a test that fails if a trigger path no longer exists in the repo, so a renamed file can't leave a gate silently never firing.
- Reduced the IND CQC filled posts model features validation's memory use by scanning the wide imputed comparison dataset lazily, so only the columns its expected row count needs are read.
- Tidied the direct payment recipients folder names, test layout, test names and docstrings to match the rest of the pipeline. No behaviour change.
- Sped up the publication clean job by computing its cleaned data once instead of for every rollup and output table.
- Changed the direct payment recipients ratio, proportion and estimate columns from Float64 to Float32, halving their memory use.
- Renamed the direct payment recipients columns to shorter, lower snake_case names, dropping `estimated` from mid-stage columns. Estimate, summary and ICB output columns and the estimate source label `proportion_employing_staff` change, so downstream readers need the new names.


### Fixed
- Fixed the IND CQC filled posts model's `get_run_number` to paginate through all S3 objects under a model root instead of only the first page, so it no longer silently undercounts (and risks reusing/overwriting a run number) once a model root passes 1000 objects.
- Fixed the Glue crawler module's `table_prefix` so Athena table names no longer start with a digit (which Athena/Presto can't query unquoted), by adding a leading underscore ahead of the numbered domain prefix.
- Fixed the `_02_employment_status`/`_03_starters_leavers_vacancies` pipelines' `_00_prepare_worker`/`_00_prepare_workplace` and their validate jobs to reduce ASCWDS import dates to those already CQC-matched in the job role metadata, instead of an independent hardcoded quarterly/earliest-file-per-month rule that could disagree with the metadata match and cause the merge step to silently miss rows.
- Fixed the grouped providers output marking a location as fixed when its data was only deduplicated, moving fixed dates forward on every run, taking the latest snapshot from the latest flagged month instead of the latest month, and leaving fixed dates empty in months with no flagged location.
- Fixed the SLV clean job computing turnover/starter/vacancy rates before deduplicating starters, leavers and vacancies, which could change a location's rate even when the underlying deduplicated figure hadn't changed; rates are now calculated from the deduplicated columns.
- Fixed `care_home` being downgraded from its `CareHomeEnumType` to a generic `Categorical` in the job role estimates merge metadata, an oversight from when the metadata schema was set up; it's now cast to the correct type at source, and its validation schema check updated to match.
- Fixed the Ind-CQC-Archive step function hardcoding the branch-bucket-only `main_`-prefixed job role estimates/metadata dataset names, which would have broken it in production; it now uses the same workspace-aware dataset name locals as the other step functions.
- Fixed stale Capacity Tracker S3 upload trigger prefixes that no longer matched the real raw dataset names, which meant the pipeline could never be triggered automatically by a new upload.
- Fixed the publication clean job's monthly percentage change being computed month-over-month instead of cumulatively against the financial-year start, which caused it to drift from the published reference beyond the first month of each financial year.
- Fixed job role estimates metadata validation to stop excluding `contained_invalid_missing_data_code`, a workaround for data the lookback cap now retains.
- Fixed the IND CQC filled posts model's predict step to stop with an error showing both feature lists when the saved model's features differ from the model registry, rather than risk silently misaligned predictions. Also stopped its features validation requiring `posts_rolling_average_model` for the non-res with dormancy model, which doesn't use it, and made the care home check name the bed features that column was standing in for.
- Fixed the Windows setup and deploy docs causing Terraform and MFA command-line errors: the `HOME` step no longer needs a hand-typed username, the two conflicting `non-prod` AWS profiles are now a single Terraform-compatible one (no `mfa_serial`), broken links to the setup guide are corrected, and the Terraform install step now matches the version CircleCI uses.
- Fixed the delete-development-environments GitHub workflow to pass the deleted branch name to its log step through an environment variable instead of splicing it into the shell command (a branch name containing `$(...)` could run code on the runner), and to skip tag deletes, which have no development environment to destroy.
- Fixed validation report summaries showing the step and table icons as raw SVG text. `great-tables` is now pinned to 0.23.0 in the Fargate image requirements and `pyproject.toml`, after the unpinned dependency picked up 1.0.0, which HTML-escapes unformatted table cells. Added tests that the report icons are not escaped and that every pin in the Docker requirements matches `pyproject.toml`.
- Fixed over-counting of capacity tracker total employed in the monthly tracker publication aggregation.


## [v2026.08.1] - 11/09/2026

### Added
- Added a Polars clean job for ASCWDS worker data (`clean_ascwds_worker_data.py`) on the shared `_01_ingest` Fargate task, mirroring the existing workplace clean job, with job-role labels now sourced from the shared `data_labels_lookup.csv` lookup instead of a static Python dict.
- Partitioned the job role archive job's outputs (estimates, metadata, geography) by `archive_date` and `run_number`, with `run_number` a single counter that increases by 1 every run (never resetting) and is shared across all three outputs, raising an error if the outputs ever disagree on the existing run_number.
- Added turnover, starter, and vacancy rate columns to the SLV clean job, derived from the employees, starters, leavers, and vacancies counts; the new rate columns are deduplicated over time alongside the existing counts.
- Added a Polars/pointblank validate job for cleaned ASCWDS worker data (`validate_clean_ascwds_worker_data.py`) on the shared `_01_ingest` Fargate task, mirroring the existing workplace validate job. Wired into the Transform ASCWDS Step Function immediately after the Polars worker clean job, alongside the existing Glue-based worker validate job.
- Added the ASCWDS worker employment status column to the Polars worker clean and validate jobs, labelled via the shared `data_labels_lookup.csv` lookup.
- Added a `cutoff_date` parameter to `reduced_data_filter_expr` (Polars Utils) that acts as a hard floor beneath its existing quarterly-sampling tier, and used it in the publication job role clean job so published data keeps full history for 2 financial years, quarterly snapshots back to 6 financial years, and nothing older than that.
- Renamed the SLV pipeline's `_00_prepare` job (and its utils/validate/tests) to `_00_prepare_workplace`, and added a new `_00_prepare_worker` job (with utils, validate, and tests) running in parallel, as a placeholder pass-through ahead of employment status aggregation logic.


### Changed
- Nested the independent CQC filled posts pipeline (merge, clean, impute, model, workplace estimates, job role estimates, archive) under a new `_01_filled_posts` folder within `_03_independent_cqc`, renumbering the workplace/job role estimate and archive stages (`_06`/`_07`/`_09` to `_05`/`_06`/`_07`) to close the existing `_05`/`_08` gap, ahead of upcoming employment status and starters/leavers/vacancies sibling pipelines; updated all imports, the Dockerfile paths and `docker-bake.hcl` accordingly, with no behaviour change.
- Implemented the employment status aggregation logic in the SLV pipeline's `_00_prepare_worker` job, collapsing worker-level rows to one row per location, establishment, import date, job role and employment status with a worker count column, replacing the pass-through placeholder. Its validation was updated to match.
- Renamed S3 dataset domains to a project-numbered scheme (e.g. `01_cqc`, `03_ind_cqc`), consolidating related Glue crawlers and moving validation reports to live alongside the dataset they validate instead of a separate domain; removed the filled posts step function's diagnostics stage ahead of its codebase removal elsewhere, renumbering the archive stage from `08` to `07`, and renamed the job role sub-stage datasets to a `06_job_roles_0N_<task>` format. The externally-managed raw bucket upload prefixes are unaffected.
- Renumbered the publication stage from `_08_publication` to `_99_publication` so it always sorts and runs last, and renamed its `_01_job_role_estimates` product folder to `monthly_tracker_filled_posts` to match the published product; job scripts, Docker image, ECR repo, Terraform resources and S3 dataset paths (`monthly_tracker_filled_posts_01_merge`/`_02_clean`) were updated to match.
- Duplicate-establishment nulling in the ASCWDS workplace clean job now checks whether a known duplicate group is still submitting identical data for a given import date before nulling it, instead of nulling unconditionally for every establishment on the list.
- Cut over the ASCWDS worker clean and validate jobs from PySpark/Glue to Polars/pointblank on the shared `_01_ingest` Fargate task, replacing the old Glue jobs and their Step Function wiring entirely. Outputs were compared against the previous PySpark version's output in Athena and matched exactly before cutover.

- Updated publication step function merge job data sources to match sample archive data folder structure.

- Updated polars (1.41.2 -> 1.44.1) and pointblank (0.24.0 -> 0.26.0), fixing a `.pivot()` performance regression and an 8-11x slowdown on per-row LazyFrame validation that were present at the old pins.

- Joined job role metadata to job role estimates in publication merge job.

- Changed the job-role geography archive to key on `location_id` instead of `id_per_locationid_import_date`, sourced directly from the independent CQC filled posts estimates dataset and deduplicated to one row per location.

- Joined the geography data to the job role estimates in the publication merge job.
- Removed the concept of a geography archive and added current geography columns to metadata archive instead.

- Job role estimates for the dates between and beyond a workplace's own submissions now follow the trend of similar workplaces, instead of repeating the last submitted job role split unchanged.

- Changed `MainJobRoleLabels` and `PublishedJobRoleLabels` values from snake_case codes (e.g. `senior_management`) to human-readable text (e.g. `Senior management`).

- Removed the independent CQC diagnostics stage (`_08_diagnostics`) along with its Glue jobs and Step Function wiring.


### Improved
- Stopped the shared extrapolation and interpolation models recomputing the same window functions several times over. The first submission date and the previous and next submission dates are now read back as columns instead of having their expressions repeated, taking the job role imputation from 15 window evaluations to 10 with no change to its output.
- Removed dead PySpark-era ONS Postcode Directory test fixtures and a stale empty test package left over from earlier PySpark-to-Polars cutovers.


### Fixed
- Fixed `is_unique_worker_data` comparing a `Date` column against string dates from `exclusions.json`, meaning known duplicate worker rows were never actually excluded.
- Fixed ASCWDS SLV job role columns incorrectly nulling legitimate zero values during cleaning, while keeping employees counts bounded to at least 1 to avoid a divide-by-zero in downstream turnover/vacancy rate calculations.


## [v2026.08.0] - 03/09/2026

### Added
- Migrated the Capacity Tracker ingest stage (ingest, clean, and validate jobs) from PySpark/Glue to Polars/pointblank on the shared `_01_ingest` Fargate task, replacing the old Glue jobs and their Step Function wiring entirely. Outputs were compared against the previous PySpark version's in Athena and matched exactly before cutover.
- Added a per-branch raw data landing bucket (mirroring prod's `sfc-data-engineering-raw`), seeded at deploy time from a new curated sample bucket in main (`sfc-main-sample-raw-data`), so raw ingest steps and their EventBridge triggers can be tested end-to-end on a branch. The seed step now only runs (and only triggers the ingest Step Functions) when a push actually touches ingest-related paths, so unrelated branches skip it on their first deploy.

- Added a Terraform-managed sample raw-data bucket (`sfc-main-sample-raw-data`) in `main`, with cross-account read access, as a curated source for non-prod branches to seed their own raw buckets from.

- Added a reusable `RunDiagnostics` utility to Polars Utils, capturing memory, thread, and Polars streaming-fallback evidence for a job run, with each sample written durably to S3 so evidence survives an out-of-memory kill.

- Added an `oom-diagnostics` Claude Code skill documenting how to run `RunDiagnostics` via a throwaway Fargate task, choose a sampling interval, and read back its S3 output.

- Extracted the independent CQC clean job's repeated-value deduplication into a reusable `remove_repeated_values_over_time` function in Polars Utils (generalised to multiple columns and configurable partition/date columns), and used it in the SLV clean job to deduplicate starters, leavers and vacancies over time.

- Implemented `apply_employment_status_magic_numbers` in the SLV merge job: splits the job-role filled-post estimate into 5 estimated-employment-status components using the CSV rates loaded previously, plus a estimated employees column. Added validation to check the split columns are non-negative, don't exceed the source estimate, and sum back to it within a relative tolerance. This is a temporary stopgap ahead of a dedicated employment status estimation pipeline, expected to be removed within a few months.

- Added a git union merge driver for `CHANGELOG.md` so concurrent branches appending changelog entries no longer conflict on merge.

- Added a new `_08_publication` project, with placeholder merge/clean Polars scripts and their tests, its own Docker image and ECR repo, a dedicated Glue crawler, and a standalone Step Function (with error handling and crawler running) to run them, ready for the real publication logic to land into.
- Added an archive job and validation for the independent CQC filled posts by job role estimates, wired into the standalone job role step function (`Ind-CQC-Filled-Post-Estimates-By-Role`) after the existing job role estimate validation. This is a minimal starting template (straight load-and-save, no filtering/partitioning yet), deliberately kept out of the main pipeline until partitioning is in place, ahead of a future rework of the job-role dataset shape.

- Added a `sprint-review` Claude Code skill that drafts a "what did we ship" executive summary for sprint review, one headline per roadmap item, gathered from merged PRs and matching CHANGELOG entries (full detail available on request).
- Added projects/ARCHIVING_AND_PUBLICATION.md. A work-in-progress template documenting the archiving and publication process for job role estimates. Document will be amended as that process is built out.

- Added syncing of dummy sample job-role archive data (`domain=sample_archive_data` in the main datasets bucket) into a branch's own dataset bucket via `copy-main-data`, gated so it only runs for branches that touch the archive stage.

- Gated `test-cqc-integration` on dev branches so it only runs when a push touches CQC-ingestion-related code, instead of hitting the live CQC API on every branch push. `main` always runs it, matching the existing bake-target/raw-bucket-seed gating pattern (`decide-bake-and-seed`).
- Updated select_archive_sample_seed.py to trigger sample archive sync on changes inside _08_publication. Added a crawler for the sample_archive_data domain.

- Decomposed the `_08_publication` merge and clean jobs' placeholder `main()` functions into named placeholder sub-functions (join, capacity-tracker filter, and TODO's for aggregation and percentage change columns), scaffolding the shape of the future real logic ahead of implementation.

- Added a comment-cleanup step to the `open-pr` Claude Code skill, so verbose or stale code comments in the diff are trimmed before the correctness review and PR creation.

### Changed
- Migrated the ONS Postcode Directory ingest and raw-data validation jobs from PySpark/Glue to Polars/pointblank on the shared `_01_ingest` Fargate task, replacing the old Glue jobs and their step function wiring. Drops runtime delimiter-sniffing and multi-file directory ingestion in favour of a fixed comma delimiter and single-file-per-run, matching the source format and the existing per-object EventBridge trigger.
- Migrated the ONS Postcode Directory clean and cleaned-data validation jobs from PySpark/Glue to Polars/pointblank on the shared `_01_ingest` Fargate task, replacing the old Glue jobs and their step function wiring.
- Removed the unused generic CSV/SPSS-to-parquet ingest Glue jobs, their Terraform module definitions, and the now-unused SPSS job estimates schema and its test.
- Removed the archived PySpark CQC bulk-download scripts (`archived_bulk_download_cqc_locations.py`, `archived_bulk_download_cqc_providers.py`), superseded by the active Polars/Fargate CQC ingest jobs, along with the orphaned `PROVIDER_SCHEMA` (`schemas/cqc_provider_schema.py`) that only the providers script used.
- Split the non-prod raw bucket's seed-gating decision from one bucket-wide flag into one per ingest domain (ASCWDS, Capacity Tracker, CQC PIR, ONS PD), so a push touching only one domain's ingest code reseeds and re-triggers only that domain's Step Function instead of all five.
- Consolidated the `ascwds` Fargate task onto the generic `_01_ingest` image/task (introduced for CQC PIR), removing the `ascwds`-specific ECR repo, Dockerfile, and `docker-bake` target.
- Migrated the CQC PIR ingest and raw-data validation jobs from PySpark/Glue to Polars/pointblank on a new shared `_01_ingest` Fargate task, replacing the old Glue jobs and their step function wiring. Reads the raw CSV with `utf8-lossy` encoding, since supplier PIR files are frequently not valid UTF-8.
- Migrated the ASCWDS raw ingest and raw-data validation jobs from PySpark/Glue to Polars/pointblank on the shared `_01_ingest` Fargate task, replacing the old Glue jobs and their step function wiring.
- Replaced `docker login` with the AWS ECR credential helper (checksum-verified before use) in the `task-containerisation` CircleCI job, so the ECR auth token is no longer written to the job container's disk unencrypted.
- Disabled S3 versioning on the pipeline resources bucket in non-prod environments, matching the datasets bucket's existing behaviour.
- Re-enabled the rolling-average imputation calls in the Polars impute job (disabled since an earlier OOM investigation traced the real cause elsewhere), and added the corresponding `posts_rolling_average_model` range validation to match the PySpark job.

- Limited how long the ASC-WDS job role rolling ratio carries a workplace's known job role split: up to 2 years past their last submission (extrapolation), with gaps of up to 5 years filled in between (interpolation), instead of repeating it forever. Each workplace also now counts once towards the ratio regardless of size. Job role estimates for workplaces with submitted data are unaffected.

- Removed split_dataset_for_imputation. `model_extrapolation`/`model_interpolation` gained an optional `group_columns` parameter (defaulting to `[location_id]`). So all rows get sent to imputation, the calculations are applied over the group-columns, and then only specific rows (care home or not care home) get the coalesced results of imputation.

- Removed the legacy PySpark impute and estimate-filled-posts jobs now that their Polars replacements are signed off, and dropped the `polars` suffix from their S3 paths and step-function state names now that only one implementation remains.
- sfc_internal data now includes workplaces exceeding their *active* purge date. The merge coverage job adds a boolean column removed_by_purge_date_filter. The in_ascwds column now takes that filter into account. The reconciliation job also creates removed_by_purge_date_filter then filters upon it to remove purged workplaces.

- Known duplicate ASC-WDS establishment submissions now have their numeric data (staff counts, starters, leavers, vacancies, job role figures) nulled instead of the whole row being removed, so the workplace and its non-numeric metadata are retained. Also removed an orphaned, never-called duplicate implementation of this exclusion logic and its backing config entry.
- Reduced the job role archive job to only the columns actually needed, and split its single output into three column-scoped archives (estimates, metadata, geography), each independently validated in parallel.

### Improved
- Cast low-cardinality, repeatedly-keyed columns to Categorical/Enum across the ASCWDS workplace, CQC locations/providers, and IND CQC merge jobs, fixing a `care_home` join-key mismatch along the way.

- Narrowed dtypes (Categorical/Enum/Float32) for columns feeding the independent CQC estimate archive jobs, casting each at its true point of creation to reduce long-term storage cost, and simplified the job-role reconciliation check to a 2dp-rounded range check.

- Added a `col_schema_match` check to the independent CQC clean and estimate validation jobs, catching future dtype regressions on the narrowed columns at the earliest validation step.

- Removed a dead `lf.sort()` call (its result was never reassigned) in model_interpolation. Converted the module's remaining sorts to `over(..., order_by=...)`, measured as using much less peak memory than sorting.

### Fixed
- Fixed Step Functions executions not actually stopping their underlying ECS task on manual stop, due to a missing IAM permission, and added a safety net to force-stop orphaned ECS tasks and Glue crawlers before a branch's infrastructure is destroyed in CI.
- Fixed the CQC API integration tests failing the whole CI pipeline during a CQC API outage: the tests now skip instead of fail on a recognised outage signature, and were split into their own non-blocking CircleCI job.

- Fixed the ascwds_job_role_ratios_merged validation check to cover all three coalesce source branches, instead of relying on incidental equality for one of them.

- Fixed the ascwds_for_sfc_internal validation job failing schema match after `workplace_last_active_date` and `purge_date` were added to its output columns without updating the expected schema.

- Removed pycache files accidentally committed to the repo, and added `__pycache__/` to `.gitignore` to stop it happening again.

- Narrowed the non-prod raw bucket seed gate to the specific files that actually read, write, or validate raw data, instead of whole ingest project directories, so unrelated changes elsewhere in an ingest domain (tests, downstream clean jobs) no longer trigger an unnecessary reseed. Also fixed a redeploy failure where the ASCWDS ingest job's fixed sample-data output partition collided with its own previous run's output, by clearing that partition before each reseed.
- Fixed the job role estimates pipeline crashing in prod with a `FileNotFoundError`: the merge, validation, and archive steps hardcoded a non-prod-only comparison dataset name for the estimated filled posts source, which CI only ever populates on branches other than `main`. The dataset name is now workspace-aware, matching the pattern already used for the sibling job-role datasets.

## [v2026.07.0] - 17/08/2026

### Added
- Added the missing validation checks to the imputed independent CQC pointblank validation job, covering the imputed and capacity tracker model columns, the rate of change trendlines, and the relationship between `careHome` and `primary_service_type`.

- Added a validation check that `ascwds_job_role_rolling_ratio` sums to 1 across job roles within each primary service type, size group and import date group.

- Joined job role estimates with metadata (on `id_per_locationid_import_date`) in the SLV merge job.

- Added `new-ticket`, `commit-push`, and `open-pr` Claude Code skills to run the ticket workflow (branch → SPEC → commits → PR) consistently, and an output-style guideline in CLAUDE.md. Trimmed the existing skills to cross-reference CLAUDE.md/PR templates instead of restating them, and updated remaining `pipenv` mentions to their `uv` equivalents.

- Added a skeleton `_00_prepare` task (with validation) ahead of the merge step in the SLV pipeline, and rewired the merge step to read its output.

- Added loading of `employee_status_rates.csv` into the SLV merge job, assumed pre-trimmed to the current weighting year and required columns, ready for future use in splitting job-role filled-post estimates by employment status. Column names are defined in `EmploymentStatusRatesColumns`.

- Added `discover_combined_schema` function in Polars Utils to generate combined schema from a partitioned dataset.

- Added workplace and worker datasets to syncing to branch.

- Added placeholders to slv prepare job, a utils script for prep with placeholders and tests placeholders.

- Added merge_job_role_columns function to polars_utils > cleaning_utils and called it in clean_ascwds_workplace job.

- Converted merge_ascwds_and_pir_filled_post_submissions to polars.

- Added `PublishedJobRoleLabels` categorical values class defining the canonical set of published ASC-WDS job role labels.

- Added `relabel_job_role_columns` to the SLV prepare job, renaming merged `jrNN` job role columns to their published labels, and matching validation checks confirming no leftover `jrNN` columns remain and every published job role label has a column. Also added the SLV prepare job's Dockerfile `COPY` for `utils/value_labels/ascwds_worker`, needed by the new relabelling import but missing from the image.

- Added a reusable `not_null_filter_expr` to Polars Utils, and used it in the SLV prepare step to exclude ASCWDS workplace records for non-CQC locations (null `location_id`).

- Added `reshape_job_role_cols_to_rows` to the SLV prepare job, reshaping wide per-job-role columns into one row per establishment/date/job-role label, wired in after job-role relabelling; updated the merge step and prepare validation to match the new long-format output.

- Joined employees/starters/leavers/vacancies onto the job role estimates in the SLV merge job. Since the two datasets use different job-role taxonomies (37 granular ASC-WDS roles vs. 15 published roles), job role estimates are first collapsed onto the published roles before joining. Updated the merge validation's expected row count to account for the collapse.

### Changed
- Reduced CircleCI credit consumption in `task-containerisation`. A new `decide-images` job works out which `docker-bake` targets a push changed, deriving each target's trigger paths from its Dockerfile's own `COPY` sources, and includes any target with no image in ECR under the branch tag yet. `task-containerisation` then skips entirely when nothing relevant changed, and otherwise bakes only the affected targets instead of all seven. Also removed Docker Layer Caching from the job: measurement showed it's billed as a flat ~200-credit surcharge for being declared, regardless of whether it does anything, so dropping it saves roughly 90% of the job's cost on both build and skip paths. Applies to branch builds only; merges to main still build everything. Also reordered all seven fargate Dockerfiles to install dependencies before copying job source, so a source-only change no longer invalidates the `pip install` layer. Deduplicated the branch-name-sanitising logic that was copy-pasted across five CircleCI steps into a single shared command, and fixed a shell-injection risk in `terraform-destroy`'s use of it: a crafted branch name could previously break out of a quoted shell string spliced from CircleCI pipeline parameters, so that value is now passed through the step's `environment:` key instead, which is never re-parsed as shell syntax.

- Moved the `CategoricalColumnTypes` polars dtype constants from the Estimate Filled Posts by Job Role fargate job into Polars Utils, so they're available repo-wide without importing from that project.

- Updated polars to 1.41.2 and pointblank to 0.24.0, and reworked `split_dataset_for_imputation` to use a semi/anti join instead of an `.over()`-based window filter, avoiding both a polars optimiser crash on the newer version and reducing peak memory under the streaming engine. Fargate Docker requirements are now split between a shared `docker_requirements/requirements.txt` for deps common to every project and small per-project `requirements-extra.txt` files for the two projects with additional deps (cqc_api; _04_model), instead of one shared file installing every project's deps everywhere.

- Pull clean workplace columns into merge job within SLV pipeline.

- Updated references from workplace data for 'reconciliation' process to 'SfC internal' as the dataset is used in multiple jobs

- Removed PySpark version of `clean_ascwds_workplace_data.py` and replaced with the Polars version in the pipeline

- Refactored bounding of total staff and worker record columns in `clean_ascwds_workplace.py` and added logic for bounding SLV columns.

- Get Workplace data schema from `discover_combined_schema` within Clean Workplace Job. Updated tests for the same.

- Renamed 'slv' datasets in AWS so they are grouped together in alphabetical order.

- Widened the ASC-WDS file-arrival polling in the orchestrator step function to check every 15 minutes for up to 15 hours on the main workspace, to accommodate ASC-WDS data now arriving much later than before, and made the polling interval and attempt count workspace-configurable so non-main workspaces poll every 10 seconds for up to 100 seconds instead.

- Reduced the rows carried through the SLV prepare step to the same retention window the downstream job role estimates already use, and moved `reduced_data_filter_expr` into Polars Utils so both pipelines share one definition of that window.

- Reduced the SLV prepare step further to one file per calendar month, matching the granularity the downstream job role estimates dataset already uses. Generalised the existing earliest-file-per-month reduction into a shared `earliest_file_per_month_filter_expr` in Polars Utils (alongside `reduced_data_filter_expr`) so both pipelines use the same definition, and updated its existing callers in the independent CQC clean job accordingly.

- Called merge_job_role_columns in slv prepare job to reduce job role columns to only published roles plus 'other direct care/manager/etc'

- Changed the grouped provider history to only record locations whose ASCWDS data was actually nulled by `null_care_home_grouped_providers`/`null_non_residential_grouped_providers`, rather than every structurally-potential grouped provider. Also reordered columns for ease of usage, and made `GROUPED_PROVIDER_SCHEMA` the single source of truth.

- Moved the non-PySpark ingestion related helper functions (`is_csv`, `identify_csv_delimiter`, `read_partial_csv_content`, `get_s3_objects_list`, `get_file_directory`, `construct_s3_uri`, `construct_destination_path`) into `projects/_01_ingest/utils/utils.py`. Removed the unused `get_model_name` function, and narrowed the ASC-WDS and CQC API Fargate Dockerfiles to stop copying the whole `utils/` tree.

- Migrated dependency and tool management to `uv`

- Split the shared `merge_job_role_columns` function in Polars Utils into two independent copies, one per calling pipeline: `merge_legacy_job_role_columns` in the ASCWDS ingest clean job, and `reduce_to_published_roles` in the SLV prepare job. This removes the shared dependency ahead of a future refactor of the SLV pipeline's job role handling.

- Reworked `reduce_to_published_roles` in the SLV prepare job to derive which raw ASC-WDS job role codes are published versus fold into an 'other' group from the team's own `PublishedJobRoleLabels`/job-group definitions, instead of a hand-maintained mapping dict that needed manual upkeep whenever ASC-WDS's raw job role codes changed.

- Consolidated the file/S3-path helper functions duplicated across `utils/utils.py`, `polars_utils/utils.py`, and `projects/_01_ingest/utils/utils.py` (including three copies of `split_s3_uri`) into a single dependency-light `utils/file_utils.py`, importable by both PySpark and Polars code without pulling in the other framework. Updated every consumer to import from the new module, deleted the now-empty `projects/_01_ingest/utils/utils.py`, and added the missing Dockerfile `COPY utils/file_utils.py` to every Fargate image that depends on it via `polars_utils`.

- Completed the Polars migration of functions within `estimate_ind_cqc_filled_posts.py`.

- Refactored calculate_rolling_average to be more memory efficient. Calls to the function are still commented out.
  I've prepared the calls for being uncommented and the patch/mock tests, and removed unittest dependency in the tests.

- Renamed the SLV pipeline's `job_role_label` column to `published_job_role_label`, to make explicit that it only ever holds canonical published job role labels.

- Updated pointblank validation for the estimates job within the Ind CQC pipeline, and added the custom validation rules that hadn't been converted from PySpark yet.

### Improved
- Replaced groupby-agg-explode-join broadcasts with `.over()` in the job role imputation utils, reducing peak memory in the Estimate Filled Posts by Job Role imputation step. The frame is now explicitly sorted by location, job role, and date beforehand, so imputed ratios broadcast onto the correct rows regardless of source row order.

- Reduced CircleCI credit usage by removing `no-cache = true` from all `docker-bake.hcl` image targets, so the already-enabled Docker layer caching actually takes effect instead of every image rebuilding from scratch on every push.

- Added dependency caching (`uv` and Spark/Ivy JARs, keyed on `uv.lock`) to the CircleCI `test` job, saving ~10-13s per run on the `install dependencies` and `Fetch Spark JARs` steps versus no caching at all, measured directly across cache-hit and forced cache-miss runs including restore/save overhead.

- Replaced the fan-out join that broadcast the primary service rate of change trendline back onto every location row with an `.over()`-based broadcast computed in place, reducing peak memory in the imputation pipeline.

- Replaced several `group_by`+`join` broadcast-back workarounds with `.over()` across the ASCWDS workplace, direct payments extrapolation, and CQC bed-count/winsorization cleaning steps, reducing peak memory for each.

- Removed mid-pipeline LazyFrame collects from the PIR-to-filled-posts ratio and non-residential rate-of-change cleaning steps in the imputation pipeline, computing them as lazy expressions instead so the query stays fused end-to-end.

- Changed build_extrapolation_aggregates to use .over() instead of filter > group-by > agg > join

- Changed return_last_known_value to use .over() instead of filter > group-by > agg > join

- Cast low-cardinality columns to `Categorical`/`Enum` in the IND CQC merge job, and added the named dtype constants to `polars_utils/column_types.py`.

### Fixed
- Widened the lower limit on the difference between `estimate_filled_posts` and `estimate_filled_posts_from_all_job_roles` from -0.0002 to -0.002, so float32 drift in the job role sum no longer fails the check on large locations.

- Fixed the Transform ASCWDS Data pipeline, which was failing due to an incorrect dataset name in Terraform and the clean workplace job dropping the `import_date` column that the clean worker job depends on. Corrected the Terraform dataset name and removed the drop statement for `import_date`.

- Fixed Schema mismatch error while generating grouped providers output.

- Added missing error notifications for the CQC/ASC-WDS orchestrator and crawler-refresh steps in three ingestion pipelines, and a bounded timeout for the ASC-WDS worker/workplace file-arrival polling loops.

- Fixed a broken import in the shared ingestion utils that caused the ASC-WDS, Capacity Tracker, CQC PIR, and ONS PySpark Glue ingestion jobs to fail with `ModuleNotFoundError: No module named 'polars'`. Inlined the affected `split_s3_uri` helper instead of importing it, so this file no longer depends on PySpark/pydeequ either.

- Fixed the `cqc-api` Fargate task's OOM in `cqc_locations_4_full_clean.py` by forcing the postcode join to materialize before the matched/unmatched split, instead of the temporary fix of increasing the task's resources.

## [v2026.06.0] - 15/07/2026

### Added
- Added error handling to CQC API call for 400 errors due to the location id being lowercase instead of uppercase.

- Added validations for estimates data within Estimates by Job Roles Pipeline.

- Added reduced data filter in the merge job within Estimates by Job Role Pipeline.

- Added skeleton step function for estimating starters, leavers and vacancies.

- Added folder structure for workforce characteristics that includes starters, leavers and vacancies merge job.
  Also added merge job and it's validation to SLV step function, and its required terraform changes.

- Added clean job, its validation and test scripts within SLV pipeline. Updated the required terraform changes for the same.

- Added impute job, its validation and test scripts within SLV pipeline. Updated the required terraform changes for the same.

- Added estimate job, its validation and test scripts within SLV pipeline. Updated the required terraform changes for the same.

- Added SLV pipeline to trigger after IND CQC pipeline finishes in Workforce Intelligence pipeline.

- Added placeholder polars tasks for clean ascwds workplace and validate clean ascwds workplace jobs.

- Added bounded columns for total staff and worker records in Clean ASCWDS Workplace Polars job.

- Converted format_date_fields to polars as cast_date_strings_to_dates.

- Converted remove_workplaces_with_duplicate_location_ids to polars as remove_rows_with_duplicate_location_ids.

- Added csv of data label mappings to s3.

- Add placeholder code for upcoming tickets in SLV merge and clean jobs.

- Added point blank validation of ASCWDS cleaned dataset and reconciliation dataset.

- Added `careHome` and `numberOfBeds` columns to Grouped Provider Output file and updated tests for the same.

- Added `apply_data_corrections` function to null out empty/whitespace string values and legacy `parent_permission` value `3` in ASC-WDS workplace data. Added tests for the same.

- Added column selection to clean_ascwds_workplace to get workplace job role columns into dataset.

### Changed
- Refactored job group filter to use magic numbers for outlier bounds.

- Removed imputation of registered_manager_names so if no names given in API then null for that import date.

- Refactored job group filter to work for brands and providers as well as locations.

- Changed _04_estimate job role filled posts so historical reallocation is called after manager adjustment.

- Changed null_grouped_providers so that they are saved to s3 before being nulled.

- Changed validate_04_estimates to reflect that historical reallocation is called after manager adjustment.

- Removed `Append` option from `sink_to_parquet` function.

- Added more datasets to SLV merge job.

- Updated `select_grouped_providers` function and added a new `update_grouped_providers_history` function within `null_grouped_providers` function to get historic audit of grouped providers identified and fixed over time.

- Converted `create_purged_dfs_for_reconciliation_and_data` function within Clean Workplace Data job to Polars and updated tests for the same.

- Updated output columns for reconciliation dataset.

- Converted apply_categorical_labels() to polars.

- National care work thresholds removed from job role estimates validation.

- Pull metadata and estimates by job role columns into merge job within SLV pipeline.

- Moved the Direct Payment column names from that project folder to the `utils/column_names/` folder alongside the rest

- Removed workplace and worker datasets from syncing to branch.

### Fixed
- Replace the all roles and all job groups functions with the appropriate categorical values attribute.

- Updated `validate_clean_ascwds_workplace.py` to use `acswds_workplace_import_date` instead of `import_date`, since the `import_date` column is now dropped after being converted to a new date type column.

- Corrected datasets in SLV pipeline that need switching between main and dev in terraform.

- Optimised persistent storage in CircleCI.

- Added missing lambda folder to deployment.


## [v2026.05.0] - 12/06/2026

### Added
- Added function to reallocate filled posts from job roles that didn't exist in the past.

- Added reusable Polars expression helper functions in `polars_utils/expressions.py` for `is_care_home()`, `is_not_care_home()`, and `is_dormant()`.

- Converted filter for job group outliers to polars.

- Converted filter for zero job roles to polars.

- In line Polars conversions into the Impute job for the PySpark functions `combine_care_home_and_non_res_values_into_single_column` and `convert_care_home_ratios_to_posts`.

- Converted `model_primary_service_rate_of_change_trendline` to Polars.

- Added base validation scripts and test validation scripts for all stages of the Estimates by Job Role pipeline. Also added validation job calls to the Terraform definition for the Estimates by Job Role pipeline.

- Added Validations for merged data and merged metadata within Estimates by Job Roles Pipeline.

- Added validations for cleaned data within Estimates by Job Roles Pipeline.

- Added Validations for impute data within Estimates by Job Roles Pipeline.

- Added `--delete` to all sws s3 sync commands to ensure that the files present in the destination bucket but no longer present in the source bucket are removed during sync.

- Added `providerid` and `brandid` columns to the clean job within Estimates by Job Role Pipeline.

- Converted model_imputation function and called in imputation and estimates job scripts where possible. Unworkable calls are added but commented out.

### Changed
- Renamed replace_care_navigator_with_care_coordinator to remap_mainjrid_codes for clarity and optimised implementation to use dictionary-based replacements targeting the main_job_role_clean column and updated corresponding test data names. Added Technician Job Role('22') in the dictionary to replace it with Other non-care-providing job roles ('27').

- Changed apply_categorical_labels so it can reverse labels by swapping the k:v in the label dict.

- Moved filtering rule functions to polars utils.

- Added grouped job role breakdown calculations based on location size bands and updated `create_ascwds_job_role_rolling_ratio` function to support dynamic grouping and rolling-period aggregation logic for improved base stability.

- Changed add_filtering_rule_column() and update_filtering_rule() to handle categorical columns as well as string.

- Removed technician from job role labels in utils\column_values\categorical_column_values MainJobRoleLabels.

- Removed PySpark version of Estimates by job Role and all its tests, validation, test data and test schemas as well.

- Removed old version of job role estimates task and associated code not used elsewhere.

- Refactored job role estimates validation to remove aggregated table.

- Removed small locations from job group filter

### Fixed
- Raw and cleaned ascwds worker validation scripts so they raise exceptions on failure.

- Raw worker data validation was failing because the mainjrid column contained -1 values. Validation rules have been updated to allow this value in raw data, as it is handled during the clean step.

- Null handling in job group filter.


## [v2026.04.0] - 15/05/2026

### Added
- Setup scripts and terraform required for converting direct payment estimates to polars.

- Converted DPR Interpolation script to Polars and added tests for the same.

- Converted DPR estimates util function model_using_mean from pyspark to polars.

- Converted DPR Extrapolation script to Polars and added tests for the same.

- Converted DPR local authority name fix util to polars.

- Converted DPR utils function calculate_remaining_variables to Polars and added tests for the same.

- Converted DPR utils function create_summary_table to Polars and added tests for the same.

- Converted Interpolation utils functions within IND CQC pipeline to Polars. Updated tests for the same.

- Converted `model_extrapolation` to Polars.

- Converted DPR estimates util for calculating rolling mean of proportion DPR employing staff.

- Added Polars estimates by job role job to IND CQC estimates step function.

- Converted DPR estimates util estimate_service_users_employing_staff to polars.

- Added a function to DPR estimates to group Cornwall and Isles of Scilly.

- Created job role estimates data validation columns in Polars and added validation and test validation scripts for the Estimates job.

- Added `brand_id` from raw CQC data into the IND CQC pipeline.

- Added brandid filter to non res locations within Clean ASC-WDS step. Currently it targets BD214 brandid only.

### Changed
- Removed the PySpark version of IND CQC Clean and Validation jobs.

- Removed the PySpark version of DPR estimates job.

- Removed partitioning from direct payments pipeline outputs.

- Calculate metrics function to now include proportion of estimates within 10 and 25 filled posts of the model value.

- Added row_id and expanded_id to the ind cqc columns class as
  id_per_locationid_import_date and id_per_locationid_import_date_job_role respectively and
  updated references to the objects.

- Changed cqc api delta download to get changes from 30 days prior to start time up to end time.

- Updated clean_capacity_tracker_care_home_data job so that agencynoncareworkersemployed is nulled when above 1,000.

- Remove carers from DPR pipeline outputs and carer during year figures from whole DPR pipeline.

### Fixed
- Update setup instructions with pre-commit hooks setup

- Added missing CQC locations delta data in s3 and updated pipeline to version 3.1.7 of locations delta data.


## [v2026.03.1] - 21/04/2026

### Added
- Added function to calculate difference between estimate filled posts and sum of job role estimates.

### Changed
- Set up imputation step for job role breakdown,  add unit tests and remove functions that are no longer needed.

- Refactored merge job within Estimates by Job Role Pipeline.

- Moved 'forward fill' process from 'clean' job to 'impute' job. Moved tests for the same.

- Set up estimates step for job role breakdown.

- Refactored ASC-WDS filled post calculation code into one file.

- Moved job role utils for cleaning and imputation into their own scripts.


## [v2026.03.0] - 09/04/2026

### Added
- Setup polars version of estimates job and validation. The job only reads and writes data, no functionality.

- Setup polars version of imputation job and validation. The job only reads and writes data, no functionality.

- Converted enrich_with_model_predictions utils function to Polars and converted the tests for the same.

- Converted combine_non_res_with_and_without_dormancy_models utils function to Polars and converted the tests for the same.

- Converted Spark util model_calculate_rolling_average to Polars as calculate_rolling_average. Moved the function
  from a util script to imputation job script because it was only called in that job.

- Converted util function estimate_non_res_capacity_tracker_filled_posts from Pyspark to Polars. The function is not
  being called in the estimates job yet because functions that create estimate_filled_posts column are not converted yet.

### Changed
- Added la permissions to columns imported in merge_coverage_data job.

- Updated jobs in config.yml to use role-arn to authenticate instead of AWS keys.

- Removed partitioning from Ingestion (cleaning jobs only) and the `Workforce-Intelligence-Pipeline` when saving parquet files.

- In PySpark, a linear regression model was used to convert the original PIR (people) values to filled posts. As part of the conversion to Polars, the filtering for which locations are included has been tightened and the linear regression model has been replaced with a simple ratio multiplier.

- Finished converting the ind cqc cleaning validation from Spark to Polars.

- Refactored the cleaning of capacity tracker outliers so that repeated values are nulled first then
  outliers are nulled from the remaining data. These changes are in the Spark and Polars scripts.

- Reduced worker job role data to CQC locations only.

- Set up cleaning step for job role breakdown.

- Renamed CQC delta api data to be consistent with the rest of the CQC dataset names.
  Renamed validation datasets with suffix `validation_` for Point Blank validation and `validation_pdq_` for PyDeequ validation.
  Removed automatic copying of raw data files into branch.
  Removed a batch of files no longer used.

### Fixed
- Refactored `remove_duplicates_based_on_column_order` to give the same outputs for every run.


## [v2026.02.0] - 12/03/2026

### Added
- Converted archive job from pyspark to polars.

- Created polars job script for clean ind cqc filled posts. Script only reads and writes data and has comments
  for each util call to be added to the script as it's developed.
  Added this job to the estimates pipeline in parallel with pyspark version.

- Created pointblank validation script for cleaned ind cqc dataset. Added script to estimates pipeline.
  The validation is all commented out so no checks are run, but they are converted from the pydeequ version.

- Filtering of non-residential outliers in the rate of change calculations.

- Longitudinal filtering of Capacity Tracker Care Home data to nullify trend outliers.
  Removed all Capacity Tracker data pre 1st May 2021.

### Changed
- Switched test runner to pytest in CI, so that a shared session fixture for a spark configuration optimised for tests
  can be used. Has resulted in 70% reduction in runtime for current pyspark tests in CI, and improvement on local
  Windows machines. https://github.com/NMDSdevopsServiceAdm/DataEngineering/pull/1219

- Refactored the rate of change to filter rows instead of nulling values to speed up processing time and make the
  filtering process in a follow-up PR much easier to implement.

- Changed the forward-filling of the last known value from two months for all locations to using a length of time base on the location size.

- Changed imputation to apply nominal changes instead of converting and applying a ratio.

- Removed minimum value requirement from `merge_columns_in_order`.

- Moved `set_min_value` from model predictions and imputation to after the estimates column is produced.

- Replaced the static PySpark modelling code for non-residential with dormancy with the auto-retraining sklearn equivalent.

- Removed all remaining PySpark modelling code for care homes and non-residential with/without dormancy.

- Switch to use of `uv` in CI for quicker dependency installation. https://github.com/NMDSdevopsServiceAdm/DataEngineering/pull/1237

- Combined the CSSR areas Cornwall and Isles of Scilly.

- Set the historical non-residential without dormancy to no longer re-train.

### Fixed
- Changed the raw ONS CSV data to contain numeric codes instead of labels. The labels are then added during the cleaning step to improve naming consistency over time.

- Updated the normalise_structs function in cqc_api.py and added a new function to create a DataFrame for the raw data. The new function makes sure the data is properly normalised and can handle any new columns added by CQC. It also logs any newly added columns that are not in our current schema, so we can review them and update the schema if needed.

## [v2026.01.0] - 12/02/2026

### Added
- A new function to remove longitudinal outliers from CT data. The function flags the outliers based on absolute difference in median values and removes the ourlier value.

- Polars job [model_03_predict](projects/_03_independent_cqc/_04_model/fargate/model_03_predict.py) to load a specified model then generate and save predictions.

- Created a utils function `enrich_with_model_predictions` to read, transform and join model predictions into the Independent CQC DataFrame.

- Polars job [validate_model_01_features](projects/_03_independent_cqc/_04_model/fargate/validate_model_01_features.py) to validate features data. Associated unit tests also added.
  - Updated polars job to validate non_res_with_dormancy_model features and updated associated unit tests.
  - Updated polars job to validate care_home_model features and updated associated unit tests.
  - Updated polars job to validate non_res_without_dormancy_model features and updated associated unit tests.

- Added three validation rules for primary_service_second_level column to check expected values.

- Python package [aws-mfa-v2] (https://pypi.org/project/aws-mfa-v2/) to allow for terraform to handle MFA authentication in a cross role account when used locally.

- Converted the validate_merged_ind_cqc_data job script from PyDeequ to Pointblank

- Converted the validate_merge_coverage_data job script from PyDeequ to Pointblank.

- Converted ascwds_filled_posts_calculator utils folder to polars within Clean Ind CQC Job.

- Added a new utils file for all the inline function within clean_ind_cqc_filled_posts.py and converted them to Polars.

- Converted `filtering_utils.py`, `forward_fill_latest_known_value.py` and `utils.py` within clean Ind CQC job to polars.

- Converted clean_ascwds_filled_post_outliers utils folder to polars within Clean Ind CQC Job.

- Converted `clean_ct_outliers` utils folder to polars within Clean Ind CQC Job and added tests for them as well.

- Added latest ONS postcode directory, including additional codes and the rural urban 2021 column.

### Changed
- Remove interim/demo model preprocessing/retraining code.

- Removed model metrics from [estimate_ind_cqc_filled_posts](projects/_03_independent_cqc/_06_estimate_filled_posts/jobs/estimate_ind_cqc_filled_posts.py) job. The replacement models create models as part of the model training/testing process.

- Moved the `convert_care_home_ratios_to_posts` function to the impute [utils](projects/_03_independent_cqc/_03_impute/utils/utils.py) file to align with the jobs it's called in.

- Migrated the original `PySpark` Independent CQC estimates pipeline step `_01_merge` to be run in `Polars` for notable increases in efficiency.

- Refactored two similar functions (`insert_predictions_into_pipeline` and `prepare_predictions_for_join`) into one (`join_model_predictions`).

- Moved calculate_care_home_status_count function from estimate filled posts utils to clean_ind_cqc_filled_posts job.

- Replaced the static PySpark modelling code for care homes and non-residential without dormancy with the auto-retraining sklearn equivalent.

- In the clean ASC-WDS workplace job, a new function was added to select only the required columns before saving the cleaned ASC-WDS workplace data.

- Removed filters from run_postcode_matching function. Data is already filtered before passed to this function.

- Added unit tests for combine_non_res_with_and_without_dormancy_models function to check expected columns and row count.

### Fixed
- Added a new test account in ASC-WDS to the list of test_accounts in [clean_ascwds_workplace_data](projects\_01_ingest\ascwds\jobs\clean_ascwds_workplace_data.py)



## [v2025.12.0] - 06/01/2026

### Added
- Called the forward_fill_latest_known_value function on pir_people_directly_employed_dedup column to replicate the forward fill process for PIR Data.

- Polars job [model_02_train](projects/_03_independent_cqc/_04_model/fargate/model_02_train.py) to train, test and save a specified model.


## [v2025.11.0] - 18/12/2025

### Added
- Added provider name into the merged dataframe within the CQC Coverage job.

- New function added to merge the old CQC ratings and the new assessment ratings.

- Polars version of the estimates by job role job and added job to new step function for ind cqc estimates.

- Implemented complex validation for [validate_delta_locations_api_cleaned](projects/_01_ingest/cqc_api/fargate/validate_delta_locations_api_cleaned.py), includes:
  - split into dimensions table with separate validation
  - Pointblank translation of helper functions and new expressions.

- Function to clean Capacity Tracker care home data by nulling when posts to beds ratio is outside thresholds.

- Tagging added by default to all Terraform elements

- Added current_msoa21 column to the IND CQC pipeline.

- Created a new folder and file structure to contain the model re-training process files.

- Added placeholder tasks for model retraining step function in the Ind CQC pipeline which will point to the
  separate model retraining step function.

- During deployment with CircleCI, copy the `ind_cqc_06_estimated_filled_posts` dataset from main into branch prefixed with `main_` to help with comparing dev outputs to main.

- Created model versioning functions to get the last number and save model metadata.

- Created the S3 paths for the modelling process to call on for loading and saving data.

- Generalised the `update_filtering_rule` function to run against different datasets.

- Created a function to handle to various Capacity Tracker non-residential cleaning steps.

- Added ML model registry.

- Added function to validate model definitions used in tasks are stored in the model registry.

- Created Polars jobs to prepare care home and non residential features.

- Added NHS Capacity Tracker filter to remove repeated submissions at location level after a set length of time.

- Added a function to extrapolate/repeat the last known ASC-WDS filled posts value into the following two import dates.

### Changed
- Used `isort` extension to consistently format imports throughout codebase and going forwards.

- Included the newer CQC `assessments` column to get the latest ratings information from CQC and incorporated into existing jobs.

- Added an argument to generalise `calculate_filled_posts_per_bed_ratio` to run against any column.

- Removed the deduplication of Capacity Tracker data and used the cleaned Capacity Tracker care home data for imputation.

- Moved the calculations for estimating all Capacity Tracker (care home and non-residential) filled posts from the diagnostics job to the estimate filled posts job.

- Updated the glue script job parameters for SFC-Internal jobs to match SFC-Internal step function.

- Tidy up StepFunctions Terraform code to include a `for_each` to create (most) pipelines dynamically, see the [guide](./terraform/pipeline/step-functions/README.md).

- Explicitly set `required_providers` in `pipeline/main.tf`, in order to version-lock the Terraform AWS provider to the minor version specified.

- Copy full production data into the branches for testing purposes as opposed to a small subset of data.

- Removed validation check for a maximum of 500 beds in the CQC clean locations validation script.

- Removed locations from CQC delta clean when registration status or location type are null.

- Added placeholder tasks for new processes in [Transform-CQC-Data step function](./terraform/pipeline/step-functions/dynamic/Transform-CQC-Data.json).

- Changed CQC location clean validation script expected row count to exclude raw data adjustment locations.

- Created a job to flatten CQC location data to extract only the required information from complex struct columns.

- Created a function `convert_delta_to_full` to build a full snapshot for each CQC import date from a delta dataset and called for both locations and providers datasets.

- Moved the preparation of worker job role data into its own polars task in the ind CQC estimates pipeline.

- Converted cleaning util add_related_location_flag from pyspark to polars. Called the util in cqc_locations_4_full_clean.py script.

- Changed the behaivour of `impute_missing_values` in locations_4_clean_utils.
  - Empty lists were being copied in the forward/backward fill, since it looks for non-null values.
  - Added a loop to go through the schema and if the columns datatype is a list, then replace empty lists in that
  column with null.

- Changed the behaviour of extract_registered_manager_names so it discards names when given or family name is null.

- Updated all the references of delta cqc data to point to new version 3.1.1.

- Moved creation of cqc_locations_import_date from flatten to clean job so it populates all time periods correctly.

- Refactored the Transform CQC pipeline to be more efficient.

- Removed all previous `CQC` jobs, utils and tests no longer being used as they are now replaced by a `CQC_delta` version.

- Removed lambdas no longer being used (`check_dataset_equality` and `create_dataset_snapshot`)

- Updated input parameter for the flatten CQC ratings job. Ratings columns are now retrieved from the raw data and joined with the latest locations snapshot, which is the new input source for the job.

- Converted all our references of `CQC_delta` back to `CQC` now the transition period is complete.

- Changed the `remove_duplicate_cqc_care_homes` function as followed:
  - changed function name to `remove_dual_registration_cqc_care_homes`.
  - updated docstring with information explaining dual registrations from CQC.
  - changed how ASC-WDS data is copied across dual registrations to coalesce the orginal value and the max over a window.
  - added `location_id` as a fallback column to distinguish identical locations consistantly by selecting the first on numerically (to replicate CQC's approach).

- `cqc_locations_4_full_clean` now exports two files:
  - one for use in the CQC Independent Sector pipeline which applies filtering such as `Registered`, `Independent`, `Social Care Org` only.
  - a second file which contains the entiritely of the most recent CQC snapshot, containing all locations who have any been registered with CQC. This dataset is used in the various jobs in the `sfc_internal` pipeline.

- Updated the SfC Internal jobs based on the new dataset saved above.

- Changed the CQC API delta download process as follows:
  - Get all column data from the API (previously only returned columns in our schema).
  - Create a 'primed generator' using our known schema to Polars can infer known column types from that.
  - Normalise struct columns so struct changes are able to join into our existing data.
  - Cast all columns contained in our existing schema to match existing types.
  - Store all raw CQC API delta data in `dataset_delta_locations_api` / `dataset_delta_providers_api`.
  - Import only required columns in downstream jobs.

- Fixed validation failures for CQC ingestion jobs caused by complex columns in the DataFrame, which prevented PointBlank from generating output reports.
  - Updated the validation script to replicate the newly added filter from the cleaning process, ensuring row count validations now pass.
  - Introduced a new function that creates boolean flag columns for complex-type columns and removes the original complex columns from the source DataFrame. These flag columns are now used in PointBlank validations to check for True values.


### Improved
- Migrated the original `PySpark` CQC API ingestion process to be run in `Polars` for notable increases in efficiency.

- Migrated the original `PyDeequ` CQC API ingestion validation scripts to use PointBlank (compatible with >= Python 3.11).

- Moved postcode corrections dictionary into a csv file in s3.

- Fixed `add_previous_value_column` in the rate of change trendline model to return the value/null from the previous import_date only, not the last known value from any point in time.



## [v2025.08.0] - 09/09/2025

### Added
- New function added within flatten_cqc_ratings_job to flatten the new assessment column which is now used by CQC to publish the ratings data.

- Added current_lsoa21 column to the IND CQC pipeline. This column is now included across all jobs, ensuring it is present the Archive outputs.

- Added a new generic sink_to_parquet function in polars_utils for saving LazyFrames to s3.


### Changed
- Expanded acronyms in documentation.

- Removed providers dataset from clean locations job as it's no longer used.

- Updated [read_from_parquet()](utils/utils.py) function with a new optional schema parameter.

- Refactored [CQC API pipeline](terraform/pipeline/step-functions/CQC-API-Pipeline.json) to use delta model in Polars, including:
  - delta download tasks using CQC changes API
  - tasks for download written in Polars within ECS tasks
  - refactored Master & CQC-API StepFunctions to handle flow and separate concerns
  - downstream IND CQC and Coverage pipelines wired up to Master StepFunction
  - legacy bulk download pipeline disconnected from downstream processing but kept in place for reconciliation purposes
  - CQC locations cleaning uses delta model data

- Created an [SfC Internal pipeline](terraform/pipeline/step-functions/SfCInternal-StepFunction.json) step function which contains all the internal Skills for Care jobs in one pipeline.

- Updated [Error Notification lambda](lambdas/error_notifications/error_notifications.py) to handle ECS task failures.

- Split the `Master-Ingest` step function into
  - [ingestion only orchestrator](terraform/pipeline/step-functions/CQCAndASCWDSOrchestrator-StepFunction.json) to align CQC API and ASCWDS ingestion
  - [Workforce Intelligence](terraform/pipeline/step-functions/WorkforceIntelligence-StepFunction.json) pipeline for post-ingestion transformations
- Moved the deduplication and imputation of Capacity Tracker data from diagnostics_on_capacity_tracker to impute_ind_cqc_ascwds_and_pir.

- Upgraded all Python source code to 3.11, including:
  - resetting package versions using pipenv
  - upgrading to PySpark 3.5
  - upgrading Glue jobs to 5.0 (default Python version is 3.11)

- Removed recode_unknown_codes_to_null function call at preperation step of assessment data within flatten_cqc_ratings job.

- Stopped the filtering of non social care, deregistered and specialist college locations in the cleaning of delta locations data.
  The removal of these not required locations happens in merge_ind_cqc_data job.

- Added tests for raw data adjustment function is_valid_location.

- Added removal of invalid locations to cqc_locations_2_flatten task and its validation check comparator dataframe.

- Converted CQC cleaning functions allocate_primary_service_type and realign_carehome_column_with_primary_service from pyspark to polars.
  The code exists in a cleaning utils script now, instead of in the job script.

- Moved the filter to remove invalid locaitonids from cqc_locaitons_2_delta_flatten to cqc_locations_4_full_clean.

### Improved


## [v2025.07.0] - 13/08/2025

### Added
- Added a lambda function to check if two datasets are equal

- Added a lambda function to create a full snapshot from a delta dataset

- Created a `STYLEGUIDE.md` file with guidance on code organisation, folder structure, naming conventions, utility function locations and unit test conventions.

- Added tool to create delta datasets from full datasets (where we store full snapshots for every timepoint)
  - Added support for Care Quality Commission Providers application programming interface (API)
  - Added support for Care Quality Commission Locations application programming interface (API)

- Parallel data ingestion, cleaning and validation pipeline from Delta model:
  - Master-Ingest StepFunction to manage overall system flow for new delta pipeline
  - Refactored Care Quality Commission and Adult Social Care Workforce Data Set StepFunctions to include Crawlers and error handling
  - Includes parallel EventTrigger, SNS Topic and Crawlers, operating on a parallel temporary CQC_delta dataset for reconciliation purposes

- Refactor ingestion jobs to use Polars:
  -  Care Quality Commission Delta Providers
  -  Care Quality Commission Delta Locations

- Added unit test coverage

### Changed
- Update the version of Care Quality Commission ratings data

- Updated the Care Quality Commission locations schema to include a new assessment field for storing the latest Care Quality Commission ratings. Modified the function that builds the full locations dataset from the delta dataset to use this updated schema, ensuring the newly added column is included.

- Moved evaluation of Care Quality Commission Sector into Location cleaning script to remove unnecessary dependency.

### Improved
- Deduplicated Capacity Tracker data so it's more in line with the Adult Social Care Workforce Data Set and Provider Information Return process

## [v2025.05.0] - 18/06/2025
This version marks the codebase used for the publication of the Size and Structure 2025 report.

### Added
- Included related_location as a new feature in the non-residential with and without dormancy models to better distinguish genuinely new services from previously registered ones.

- Added a pre-commit hook to enforce linting, docstring standards, and to block accidental commits of .show() statements.

- Developed dataset-specific Step Functions triggered on new S3 file uploads. Each runs ingestion, validation, and cleaning in sequence for more timely error detection and fresher data availability.

- Incorporated more Provider Information Return data into the non-residential dataset.

- A lower level of service breakdowns to include all the categories we group to in our publications.

### Changed
- Reorganised file structure: introduced a projects-based layout with scoped jobs/, tests/, and utils/ directories. This improves navigation and code ownership across datasets and processes.

- Retrained the linear regression model from v2.0.0 to v2.0.1 to include more recent data.

### Improved
- Switched the care home, non-residential without dormancy, and non-residential with dormancy models from Gradient Boosted Trees (GBT) to linear regression. The GBT models were overfitting and unstable at location level; the new models offer better explainability and more stable trends.

- Replaced the rate of change feature in our models with a rolling average trendline to reduce bias towards open locations and better reflect real trends, especially closures and new openings.

- Revised our interpolation approach to only interpolate across gaps of up to 6 months. Previously, longer gaps caused trends to flatten unnaturally between known values.

- Replaced the binary is_dormant feature with a continuous time_since_dormant metric in the non-residential with dormancy model, improving prediction smoothness for post-dormancy growth.

- Reduced rolling periods in trend and model features from 6 months to 3 months, allowing the trends to respond more quickly to genuine shifts in the data.

- Refined postcode matching logic. The new multi-step approach attempts: exact match, historical match, mapped replacement, and truncated match before failing, improving match rates and reducing pipeline failures.

- Enhanced filtering of grouped Adult Social Care Workforce Data Set submissions where providers may be submitting their entire workforce into only one of their locations. These are now identified and the larger than expected values are nulled to prevent over-exaggerating the size of the workforce.


## [v2025.03.0] - 10/04/2025
Initial tagged release of the codebase.

This version marks the start of formal versioning and release tracking.
All previous work prior to this was unversioned.

### Added
- All code created up until this point in time
