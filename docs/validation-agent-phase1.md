# Phase 1: validation understanding and configuration

## Scope

The first prototype is configuration-first. It may inspect data, retrieve approved business context, select validators from an allow-listed registry, configure them, and produce a proposed validation contract. It must not generate Python validators, execute arbitrary model-generated code, or change a production pipeline.

## Current implementation

- `src/validation/registry.py`: allow-listed validator registry with a small initial set of validators.
- `src/validation/engine.py`: contract structure validation and deterministic execution.
- `src/validation/result.py`: structured result model.
- `src/validation/contracts/consensus_demand.json`: initial technical contract for the monthly consensus-demand output.
- `tests/test_validation_contract.py`: initial unit tests.

The first contract deliberately covers only requirements already explicit in the current ingestion schema. It does not impose a uniqueness key, reject negative quantities, or infer business semantics from column names. Those require evidence or stakeholder confirmation.

## Proposed agent tools

1. `inspect_dataset`: return schema, row count, null profile, distinct counts, representative values and basic distributions. Apply sampling and row/column limits.
2. `get_business_context`: retrieve approved data dictionary entries, source documentation, units, grain, ownership and downstream usage. Return citations or document identifiers.
3. `search_validators`: expose registry names, descriptions, parameter schemas and examples.
4. `test_validation_contract`: validate contract structure and run it against a bounded test dataset or controlled fixture.
5. `save_validation_proposal`: persist a versioned proposal in a review-only location. No production activation.

The agent should return an explicit `needs_clarification` outcome whenever a proposed rule depends on an unverified business definition or threshold.

## Proposed agent output

A proposal should contain:
- contract ID, version, dataset and source identifier;
- selected validator and parameters for every rule;
- severity and rationale;
- evidence source for each business-derived rule;
- assumptions and unanswered questions;
- test results, including known limitations;
- proposal status: `draft`, `needs_clarification` or `ready_for_review`.

## Safety and execution boundaries

- The registry is the only source of executable validators.
- Unknown validator names fail closed.
- The LLM never supplies executable Python, SQL, Spark expressions or dynamic imports.
- The agent receives read-only access to data and documentation in its initial version.
- Contract proposals are stored separately from active contracts.
- Human approval and normal code review are required before a contract is promoted.
- Data samples must be bounded and sensitive columns excluded or masked according to workspace policy.

## Evaluation plan

Build a fixed evaluation set with:
1. a clean dataset;
2. schema drift and missing required fields;
3. nulls, duplicates and invalid enumerations;
4. legitimate business exceptions (for example demand exceeding capacity);
5. ambiguous definitions where the correct answer is to ask for clarification.

Measure:
- correct source/schema interpretation;
- validator selection and parameter correctness;
- unsupported-rule rate;
- severity correctness;
- detection of seeded defects;
- false-positive rate on legitimate exceptions;
- repeatability for identical inputs.

Do not set a numerical release threshold until a baseline has been measured. Critical unsupported business assumptions should have a zero-tolerance release criterion.

## Next implementation steps

1. Add unit and integration coverage for the deterministic engine and each validator.
2. Reconcile the current notebook's inline checks with the reusable registry; keep Pandera schema validation as the initial schema validator rather than duplicating it.
3. Add a dataset profiling tool with safe limits.
4. Add retrieval over approved business documentation.
5. Implement the Databricks custom agent wrapper after confirming workspace support for the required model serving and agent deployment capabilities.
6. Run offline evaluations before any endpoint or production integration is enabled.
