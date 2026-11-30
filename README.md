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
  src/ingest_sharepoint_excel.py   notebook (source format): change check -> download to volume -> load table
  src/load_fest_plan_gold.py       notebook (source format): validate types -> overwrite Gold table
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

Workbooks are processed in filename month/year order. `_source_file` is used to
skip files already loaded, so rerunning does not append a workbook twice. The
Delta table does not guarantee row order; consumers should sort by `Monat_Jahr`
(and, when comparing snapshots, `Szenario` or `_source_file`).
The job pins Pandera in its serverless environment and validates the expected
descriptor/output schema before each append. Local Pandera installation is only
needed for tests executed outside Databricks.
Only named descriptor and month columns are validated and included; trailing
columns without headers are ignored.

After review, validate and deploy only this job, then run it once:
```
databricks bundle validate -t dev --profile dev
databricks bundle deploy -t dev --select consensus_demand_ingest --profile dev
databricks bundle run -t dev consensus_demand_ingest --profile dev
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
