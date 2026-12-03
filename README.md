# fest_plan_poc - personal bundle for the Fest Plan SharePoint ingestion

Loads sheet `Dashboard` of `Übersicht_Fest_Plan.xlsx` (Teams site Project00273) into
`scm_dev.bronze_schema.uebersicht_fest_plan`, then validates and writes the typed
rows to `scm_dev.gold_schema.uebersicht_fest_plan`, as
`appr-datafactory-dev-pipeline-sp`.
Temporary: move into `de-datafactory-scm` once it works (see the `repo_changes_fest_plan` drafts).

## Layout
```
fest_plan_bundle/
  databricks.yml                   bundle name, variables, dev target (dev workspace, run_as SP)
  resources/fest_plan_job.yml      serverless job: Bronze ingestion -> Gold load
  resources/max_kapa_rote_ampeln_job.yml staged snapshot ingestion job
  src/ingest_sharepoint_excel.py   notebook (source format): change check -> download to volume -> load table
  src/ingest_max_kapa_rote_ampeln.py notebook: validate staged workbooks and append long-form snapshots
  scripts/stage_max_kapa_rote_ampeln.ps1 upload synced workbooks from Windows to a UC Volume
  src/load_fest_plan_gold.py       notebook (source format): validate types -> overwrite Gold table
  src/scm/utilities/excel_helpers.py shared SharePoint/Excel helpers and header normalization
  src/scm/utilities/max_kapa_helpers.py Max Kapa filename and forecast-period parsing
```
No wheel, no private package feed, no config.py/yaml.

## Pre-commit checks
The bundle has Python Databricks notebook source files, YAML configuration, and unit tests. The hooks check YAML, scan changed files for secrets, and run Ruff and Bandit on Python files in `src/`. Mypy runs in CI; notebooks declare the runtime-provided `spark` and `dbutils` names for static checking.

After installing `pre-commit` in your local Python environment and initializing/cloning a Git repository, run from this folder:
```
pre-commit install
pre-commit run --all-files
```
The YAML checks cover `databricks.yml` and the job definition in `resources/`.

## CI/CD
`.github/workflows/deploy-dev.yml` runs on pushes to `main`. It runs Ruff lint and format checks, then Mypy, then validates and deploys the bundle to the `dev` target. Each step runs only if the previous step succeeds.

The workflow uses GitHub OIDC for Databricks authentication. Before deployment, a Databricks administrator must configure workload identity federation for this GitHub repository and grant its service principal permission to deploy the bundle and use the `run_as` service principal. In the GitHub `dev` environment, define the variables `DATABRICKS_HOST` and `DATABRICKS_CLIENT_ID` for the CI deployer service principal. Do not put credentials in the repository. If your organization has not enabled GitHub OIDC, ask your administrator which approved CI authentication method to use.

## Before the first deploy
1. Copy this folder to your PC (outside the de-datafactory-scm clone), e.g.
   `databricks workspace export-dir /Users/k679160@deutz.com/fest_plan_bundle C:\dev\fest_plan_bundle --profile <this-workspace-profile>`
   (or download the 4 files). Optionally `git init` it.
2. Set `file_url` in `databricks.yml`: open the file in Excel for the web and copy the address bar URL
   (`https://deutzworld.sharepoint.com/:x:/r/teams/Project00273/_layouts/15/Doc.aspx?sourcedoc=...&file=...xlsx...`).
3. Tell the dev team you are deploying a personal bundle that runs as their dev SP.

## Deploy and test
```
cd C:\dev\fest_plan_bundle
databricks bundle validate -t dev --profile scm-dev
databricks bundle deploy   -t dev --profile scm-dev
databricks bundle run      -t dev fest_plan_ingest --profile scm-dev
```
* If deploy fails on `run_as`: you need *Service principal: User* on `appr-datafactory-dev-pipeline-sp`.
* Job name in the dev workspace: `[dev k679160] [fest_plan] SharePoint Excel ingest`; trigger is paused in dev mode.
* Second run without a file change should end with `UNCHANGED`. Force a reload with job parameter `force_reload=true`.

## SCM inbound audit workbook test
The unscheduled `inbound_audit_test` job is part of this bundle and writes to
`scm_dev.bronze_schema.scm_inbound_audit_plan`. It reads `Master!A1:BQ100000`,
keeps source columns A, B, H, I, J, and L:BQ (63 data columns), and saves the full
workbook in the landing volume before loading the Bronze table. It does not change
the existing Fest Plan job's schedule, parameters, or target.

After validating and deploying the dev bundle, run only the ad-hoc test job:
```
databricks bundle run -t dev inbound_audit_test --profile scm-dev
```
The raw workbook is retained under
`landing_zone/daily/sharepoint/scm_inbound_audit_plan/`.

## Monthly Consensus Demand folder ingest
The `consensus_demand_ingest` job checks the Project00273 `Dashboard CD`
SharePoint folder weekly, every Monday at 09:00 Europe/Berlin, and appends new
monthly workbooks to
`scm_dev.bronze_schema.monthly_consensus_demand_test`. It preserves the descriptor
columns through `Szenario`, unpivots the forecast-month columns to `Monat_Jahr`
(first day of month) and `Menge` (decimal), and retains zero and blank quantity
cells. The original workbook files are copied to the landing volume.

The Gold task writes the canonical long-form monthly-vintage table to
`scm_dev.gold_schema.monthly_consensus_demand`. Its grain is one row per
snapshot month, delivery month, and all 13 business dimensions from Bronze:
customer region/sub-region/group/ID, location, production line, product family,
engine type, EKZ, product ID, business unit, BR_1, and BR_2. Delivery and
snapshot dates are normalized to the first of each month. `horizon_months` is
the signed calendar-month difference; negative horizons are retained.

Gold filters `Kennzahl = "Consensus Demand (Customer)"` and
`Version = "Monthly S&OP"`. The live Bronze values show month-specific
`Szenario` labels ending in either `Adjusted Szenario` or the observed typo
`Adjuested Szenario`; both verified variants are accepted. `Szenario` is not
used to derive the release month. Instead, the parser validates filenames of
the form `Monthly_Consensus Demand_<month year>_Adjusted Szenario.xlsx` and
uses the month/year in the filename. The filename is retained as `_source_file`.
Observed examples include `Demand April 2026 - Adjusted Szenario`,
`Demand November 2026 - Adjuested Szenario`, and
`Demand Septmber 2026 - Adjuested Szenario`.

The loaded Bronze table was independently checked: it contains 14 consecutive
release files from October 2025 through November 2026, with no gaps. The
authoritative filter returned 4,382,078 rows, including 2,827,744 null
quantities and 1,229,383 explicit zero quantities; no duplicate target keys
were found. The Gold task warns on snapshot coverage gaps and duplicate release
months, fails on invalid months, non-numeric quantities, or duplicate target
keys, and reconciles row counts, sums, nulls, and zeros before publishing.
Negative quantities are retained, flagged in `negative_quantity`, and logged
for review.

An unchanged filename and `_source_modified` timestamp is skipped. When the
same filename has a changed source modification timestamp, Bronze appends the
corrected source version rather than treating it as a new release. Gold selects
the latest `_ingested_at` version for each filename, flags releases with
multiple ingestions in `source_corrected`, and overwrites the Gold table on
every run, so reruns do not duplicate release rows. Source file, source
modification time, and ingestion timestamp are retained; the current Bronze
table does not contain a source checksum. A content change that leaves the
SharePoint modification timestamp unchanged cannot be detected by the current
ingest check.

`previous_release_qty` is the prior monthly release for the same delivery month
and all business dimensions. If that row is missing, or either quantity is
unknown, the previous quantity and deltas are left null. Missing business-key
rows are not generated or imputed: a reported null stays unknown and zero
remains a real quantity. `delta_pct` is also null when the previous quantity is
zero.

Sample from the loaded data for one business key and January 2027 delivery:

| snapshot_month | delivery_month | horizon_months | consensus_demand_qty | previous_release_qty | delta_vs_previous_release |
| --- | --- | ---: | ---: | ---: | ---: |
| 2026-01-01 | 2027-01-01 | 12 | 26 | null | null |
| 2026-02-01 | 2027-01-01 | 11 | 36 | 26 | 10 |
| 2026-10-01 | 2027-01-01 | 3 | 26 | 26 | 0 |
| 2026-11-01 | 2027-01-01 | 2 | 26 | 26 | 0 |

The job pins Pandera in its serverless environment and validates the expected
descriptor/output schema before each append. Local Pandera installation is only
needed for tests executed outside Databricks. Only named descriptor and month
columns are validated and included; trailing columns without headers are
ignored.

After review, validate and deploy only this job, then run it once:
```
databricks bundle validate -t dev --profile dev
databricks bundle deploy -t dev --select consensus_demand_ingest --profile dev
databricks bundle run -t dev consensus_demand_ingest --profile dev
```

## Max Kapa Rote Ampeln snapshots
Because the UC SharePoint connection does not yet have access to this project
folder, stage the OneDrive-synced workbooks from your PC before running the
Databricks ingestion job. The uploader copies matching `DD.MM.YYYY.xlsx` files
into the Gold-schema staging Volume:
`/Volumes/scm_dev/gold_schema/max_rote_ampeln_kapa/landing_zone/daily/sharepoint/max_rote_ampeln_kapa/`.

```powershell
.\scripts\stage_max_kapa_rote_ampeln.ps1
```

The uploader uses the `scm_dev` CLI profile and the default local OneDrive path;
both can be overridden with `-SourceFolder` and `-Profile`. It stages into
`/Volumes/scm_dev/gold_schema/max_rote_ampeln_kapa/landing_zone/daily/sharepoint/max_rote_ampeln_kapa/`.
The CLI identity needs `WRITE VOLUME` on
`scm_dev.gold_schema.max_rote_ampeln_kapa`. The bundle job's run-as identity is
separate from the local CLI identity. The Databricks task reads only the
`Sheet1` worksheet from staged workbooks, retains `BKM - KZ` and all following
non-month columns before the forecast months, ignores columns after the final
`MM.YYYY` header, and appends to
`scm_dev.bronze_schema.max_kapa_rote_ampeln`. The filename date is `snapshot_date`;
the variable `MM.YYYY` columns are reshaped into `forecast_month` and
`forecast_value`. Source rows are retained, including null forecast values.
Optional descriptor columns missing from an individual snapshot are null in
those rows; source descriptor values are stored as strings.
Staged originals are retained in the Volume; the notebook also archives each
new workbook under a date-stamped landing directory. `_staged_modified` records
the Volume copy's modification time, not the SharePoint source modification time.

The first ingestion run backfills every valid staged snapshot. Unchanged
snapshots are skipped on later runs. The table stores a SHA-256 per source
workbook; a changed file for an already-ingested snapshot date fails the job and
triggers its failure notification rather than overwriting or appending corrected
data. Formula-derived values and numeric/date fields are validated before each
file is appended.

Validate, deploy, and manually run only this job after staging the files:
```
databricks bundle validate -t dev --profile scm_dev
databricks bundle deploy -t dev --select max_kapa_rote_ampeln_ingest --profile scm_dev
databricks bundle run -t dev max_kapa_rote_ampeln_ingest --profile scm_dev
```

## Expected result (file as of 18.11.2026)
The Bronze table contains 504 rows with columns Month, Order_Type, Region, Motoren,
`_source_file`, `_source_modified`, and `_ingested_at`. The dependent Gold task
preserves those rows and columns, parses Month values in MM.YYYY format as the
first day of that month, casts Motoren to INT, and
validates Order_Type against Fixed Orders, Forecast, and PREL-Orders before
overwriting `scm_dev.gold_schema.uebersicht_fest_plan`. Motoren totals per
Order_Type: Fixed Orders 148,088 / Forecast 124,967 / PREL-Orders 2,830.

## Moving to the dev team's bundle
1. Implement via `sharepoint_ingest.py` + `sharepoint_load` (drafts in `/Users/k679160@deutz.com/sharepoint_ingest/repo_changes_fest_plan`), same target table.
2. After their deploy works: `databricks bundle destroy -t dev --profile scm-dev` here, so only one job writes the table.
