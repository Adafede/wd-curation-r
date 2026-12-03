# wdCurationR 0.1.0

Initial release of `wdCurationR` for curating external chemical database
identifiers against Wikidata chemical items.

## Features

- Declarative 9-database registry (`wd_database_registry()`,
  `wd_database_spec()`) covering ChEBI, DrugBank, DSSTox, HMDB, NP Atlas,
  PubChem, SureChEMBL, SwissLipids, and UNII.
- Format validators (`validate_qid()`, `validate_inchikey()`,
  `validate_inchi()`, `validate_external_id()`, `strip_wikidata_prefix()`).
- Resilient SPARQL client (`build_claims_sparql()`, `build_structures_sparql()`,
  `query_sparql()`, `fetch_pubchem_qlever()`) with CSV/TSV fallback, exponential
  backoff, QLever fallback, and batch bisection.
- External source readers (`read_external_source()`, `parse_sdf_records()`,
  `download_source()`) with streamed chunked SDF parsing and optional local
  source caching (`cache_dir`, `refresh`).
- Scalable offline reconciliation (`plan_curation()`,
  `format_quickstatements()`, `format_ranker()`, `write_curation_outputs()`)
  using native `data.table` joins, `n_unreferenced_claims` tracking,
  configurable `conflict_policy` (`"report"` or `"exclude"`), and S3
  `print()`/`summary()` methods for `"wd_curation_plan"` objects.
- End-to-end orchestration (`curate_database()`, `run_curation_cli()`) with
  optional `wd_claims`/`wd_structures` caching (reused per `match_type` across
  multi-database runs) and unified multi-database CLI
  (`inst/scripts/wd_curate.R`, `--database=`, `--all`, `--out-dir=`,
  `--write-conflicts`, `--continue-on-error`) alongside per-database wrapper
  scripts.
