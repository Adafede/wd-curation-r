<!-- README.md is generated from README.qmd. Please edit that file -->

# wdCurationR

Reconciles external chemical identifier databases against Wikidata chemical
items and generates [QuickStatements 3.0](https://qs-dev.toolforge.org/) CSV
additions, Ranker deprecation commands, and conflict reports.

## Supported Databases

  | Database        | Wikidata Property   | Structure Key       | Source Format       |
  | :-------------- | :------------------ | :------------------ | :------------------ |
  | `chebi`         | `P683`              | InChI (`P234`)      | `chebi_tsv_gz`      |
  | `drugbank`      | `P715`              | InChIKey (`P235`)   | `drugbank_csv`      |
  | `dsstox`        | `P3117`             | InChIKey (`P235`)   | `zip_xlsx`          |
  | `hmdb`          | `P2057`             | InChIKey (`P235`)   | `zip_sdf`           |
  | `npatlas`       | `P7746`             | InChIKey (`P235`)   | `npatlas_tsv`       |
  | `pubchem`       | `P662`              | InChIKey (`P235`)   | `qlever_pubchem`    |
  | `surechembl`    | `P2877`             | InChIKey (`P235`)   | `parquet`           |
  | `swisslipids`   | `P8691`             | InChIKey (`P235`)   | `swisslipids_tsv`   |
  | `unii`          | `P652`              | InChIKey (`P235`)   | `zip_tsv`           |

## R API

- `wd_database_registry()`, `wd_database_spec()`: Declarative configuration
  registry for all supported databases.
- `validate_qid()`, `validate_inchikey()`, `validate_inchi()`,
  `validate_external_id()`, `strip_wikidata_prefix()`: Identifier and structure
  key validators.
- `build_claims_sparql()`, `build_structures_sparql()`, `query_sparql()`,
  `fetch_pubchem_qlever()`: SPARQL builders and resilient HTTP client with
  CSV/TSV fallback, exponential backoff, and QLever fallback.
- `read_external_source()`, `parse_sdf_records()`, `download_source()`: Source
  loaders normalized to `(id, key)` with streamed SDF parsing and optional local
  caching (`cache_dir`, `refresh`).
- `plan_curation()`, `format_quickstatements()`, `format_ranker()`,
  `write_curation_outputs()`, `print.wd_curation_plan()`,
  `summary.wd_curation_plan()`: Offline reconciliation, conflict reporting or
  exclusion (`conflict_policy`), compact plan summaries, and batched
  QuickStatements 3.0 / Ranker writers.
- `curate_database()`, `run_curation_cli()`: End-to-end orchestration and CLI
  entrypoint with optional `wd_claims`/`wd_structures` caching across multi-DB
  runs.

## CLI Scripts

Use `inst/scripts/wd_curate.R` (single database, comma-separated list, or
`--all`, reusing Wikidata structure queries once per `match_type`) or any
per-database wrapper under `inst/scripts/wd_add_<db>_ids.R`, which all delegate
to `wdCurationR::run_curation_cli()`:

```sh
Rscript inst/scripts/wd_curate.R --help
Rscript inst/scripts/wd_curate.R --all --dry-run --cache-dir=cache
Rscript inst/scripts/wd_curate.R --all --out-dir=data --write-conflicts --continue-on-error
Rscript inst/scripts/wd_add_hmdb_ids.R --dry-run --conflicts-out=data/hmdb/conflicts.csv
Rscript inst/scripts/wd_add_dsstox_ids.R --batch-size=10000 --conflict-policy=exclude
```

Supported flags: `--database=<name[,name2]>`, `--all`, `--source=<path|url>`,
`--qs-out=<path>`, `--ranks-out=<path>`, `--conflicts-out=<path>`,
`--out-dir=<dir>`, `--write-conflicts`, `--continue-on-error`,
`--endpoint=<url>`, `--match-mode=<key|pair>`,
`--conflict-policy=<report|exclude>`, `--batch-size=<int>`, `--cache-dir=<dir>`,
`--refresh`, `--dry-run`, `--list-databases`, `--help`.

## Output Formats

- **Additions** (`<db>_ids.csv`): QuickStatements 3.0 CSV with columns `qid`,
  `<property>`, optional `qal4390` (`Q39893449` for ChEBI), `S11797` (`Q203250`
  for ChEBI, `Q21445422` otherwise), and `s234` / `s235`.
- **Deprecations** (`<db>_ranks.csv`): Headerless Ranker lines
  `QID|P*|"ID"|R-|P2241|Q25895909`.

## Additional software credits

  | Package    | Version  | Citation                                                       |
  | :---       | :---     | :---                                                           |
  | base       | 4.6.2    | R Core Team (2026)                                             |
  | curl       | 8.1.0    | Ooms (2026)                                                    |
  | data.table | 1.18.6.1 | Barrett et al. (2026)                                          |
  | DBI        | 1.3.0    | R Special Interest Group on Databases (R-SIG-DB) et al. (2026) |
  | duckdb     | 2.0.0    | Mühleisen and Raasveldt (2026)                                 |
  | knitr      | 1.52     | Xie (2014); Xie (2015); Xie (2026)                             |
  | readxl     | 1.6.0    | Wickham and Bryan (2026)                                       |
  | rmarkdown  | 2.32     | Xie et al. (2018); Xie et al. (2020); Allaire et al. (2026)    |
  | testthat   | 3.3.2    | Wickham (2011)                                                 |

<div id="refs" class="references csl-bib-body hanging-indent">

<div id="ref-rmarkdown2026" class="csl-entry">

Allaire, JJ, Yihui Xie, Christophe Dervieux, et al. 2026.
*<span class="nocase">rmarkdown</span>: Dynamic Documents for r*.
<https://github.com/rstudio/rmarkdown>.

</div>

<div id="ref-datatable" class="csl-entry">

Barrett, Tyson, Matt Dowle, Arun Srinivasan, et al. 2026.
*<span class="nocase">data.table</span>: Extension of
“<span class="nocase">data.frame</span>”*.
<https://doi.org/10.32614/CRAN.package.data.table>.

</div>

<div id="ref-duckdb" class="csl-entry">

Mühleisen, Hannes, and Mark Raasveldt. 2026.
*<span class="nocase">duckdb</span>: DBI Package for the DuckDB Database
Management System*. <https://doi.org/10.32614/CRAN.package.duckdb>.

</div>

<div id="ref-curl" class="csl-entry">

Ooms, Jeroen. 2026. *<span class="nocase">curl</span>: A Modern and
Flexible Web Client for r*.
<https://doi.org/10.32614/CRAN.package.curl>.

</div>

<div id="ref-base" class="csl-entry">

R Core Team. 2026. *R: A Language and Environment for Statistical
Computing*. R Foundation for Statistical Computing.
<https://doi.org/10.32614/R.manuals>.

</div>

<div id="ref-DBI" class="csl-entry">

R Special Interest Group on Databases (R-SIG-DB), Hadley Wickham, and
Kirill Müller. 2026. *DBI: R Database Interface*.
<https://doi.org/10.32614/CRAN.package.DBI>.

</div>

<div id="ref-testthat" class="csl-entry">

Wickham, Hadley. 2011. “<span class="nocase">testthat</span>: Get
Started with Testing.” *The R Journal* 3: 5–10.
<https://journal.r-project.org/articles/RJ-2011-002/>.

</div>

<div id="ref-readxl" class="csl-entry">

Wickham, Hadley, and Jennifer Bryan. 2026.
*<span class="nocase">readxl</span>: Read Excel Files*.
<https://doi.org/10.32614/CRAN.package.readxl>.

</div>

<div id="ref-knitr2014" class="csl-entry">

Xie, Yihui. 2014. “<span class="nocase">knitr</span>: A Comprehensive
Tool for Reproducible Research in R.” In *Implementing Reproducible
Computational Research*, edited by Victoria Stodden, Friedrich Leisch,
and Roger D. Peng. Chapman; Hall/CRC.

</div>

<div id="ref-knitr2015" class="csl-entry">

Xie, Yihui. 2015. *Dynamic Documents with R and Knitr*. 2nd ed. Chapman;
Hall/CRC. <https://yihui.org/knitr/>.

</div>

<div id="ref-knitr2026" class="csl-entry">

Xie, Yihui. 2026. *<span class="nocase">knitr</span>: A General-Purpose
Package for Dynamic Report Generation in R*. <https://yihui.org/knitr/>.

</div>

<div id="ref-rmarkdown2018" class="csl-entry">

Xie, Yihui, J. J. Allaire, and Garrett Grolemund. 2018. *R Markdown: The
Definitive Guide*. Chapman; Hall/CRC.
<https://pkg.yihui.org/rmarkdown-book/>.

</div>

<div id="ref-rmarkdown2020" class="csl-entry">

Xie, Yihui, Christophe Dervieux, and Emily Riederer. 2020. *R Markdown
Cookbook*. Chapman; Hall/CRC.
<https://pkg.yihui.org/rmarkdown-cookbook/>.

</div>

</div>
