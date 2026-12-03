---
description: Development guidance for Excel and SharePoint ingestion pipelines in the personal Databricks bundle.
applyTo: "**/*.{py,ipynb,yml,yaml,ps1}"
---

# Data ingestion development

- Keep this bundle and the SCM repo separate. When porting a feature, use this bundle as the tested behavior reference and the destination repo as the source of implementation conventions. Do not copy unrelated files or merge the repos.
- Mirror the destination repo's existing structure and patterns as closely as practical. Prefer simple reuse and the smallest complete change; keep PRs focused and avoid unrelated refactors or abstractions.
- Keep notebooks and job entry points focused on configuration, orchestration, and I/O. Put reusable Excel parsing, schema/header handling, and dataset-specific validation or transformation logic in focused modules under `src/scm/utilities/`; reuse existing helpers before adding new ones.
- Understand source discovery, ingestion, staging, parsing, and target writing before changing a pipeline. Validate expected files, sheets/ranges, headers, selected columns, period fields, and measures; report malformed or inaccessible inputs explicitly rather than silently skipping or coercing them.
- Preserve the source row grain and provenance. Distinguish the period represented by a record from the source snapshot date and from staging/ingestion timestamps. Preserve useful source filename/hash and timestamp metadata where available; do not imply a staged-file timestamp is the original source modification time.
- Do not aggregate, deduplicate, select a latest snapshot, or replace a corrected source version unless the business rule is explicit. Preserve missing/null values separately from explicit zeroes.
- Make rerun and correction behavior explicit before changing it. Follow the existing idempotency and source-hash checks; do not silently overwrite or append duplicates when a source file changes.
- For a local OneDrive staging workflow, upload files from the user's machine to the configured Unity Catalog Volume, then have the Databricks job read from that Volume and write to the configured table. A local Windows path is not a Databricks-accessible path. Keep the staging source, output schema, target table, and provenance semantics clear.
- Keep environment-specific catalogs, schemas, volumes, connections, and table names in bundle configuration or job parameters where the existing design supports it. Verify the selected bundle target and workspace host; a target named `dev` alone does not establish which workspace is used.
- Add focused tests for reusable parsing/validation helpers and job wiring. Prefer pure helper tests that do not require a Spark session; if Spark expressions are mocked, configure aggregation results explicitly. Run relevant tests, pre-commit checks, and bundle validation before proposing a commit.
- Do not deploy or run Databricks jobs, modify SharePoint content, upload source files, or change permissions unless the user explicitly authorizes that action. Report assumptions and any unverified workspace, table, or permission requirements.
