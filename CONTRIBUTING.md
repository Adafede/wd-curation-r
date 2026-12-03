# Contributing to wdCurationR

Thank you for contributing to `wdCurationR`.

## Prerequisites

- **R**: `>= 4.1.0`
- **Package dependencies** (from `DESCRIPTION`):
  - `Imports`: `curl`, `data.table`, `utils`
  - `Suggests` (optional formats and development): `DBI`, `duckdb`, `knitr`,
    `lintr`, `readxl`, `rmarkdown`, `roxygen2`, `testthat`
- **Development tools** (recommended for local verification):
  - R packages: `devtools`, `covr`, `rcmdcheck`, `spelling`, `cffr`, `grateful`
  - CLI tools: `air`, `jarl`, `panache`, `quarto`, `prek`

Install R dependencies for local development:

```r
install.packages(c(
  "curl", "data.table", "DBI", "duckdb", "knitr", "lintr",
  "readxl", "rmarkdown", "roxygen2", "testthat",
  "devtools", "covr", "rcmdcheck", "spelling", "cffr"
))
```

## Development workflow

### Run tests

Run the full offline `testthat` suite:

```r
testthat::test_local(stop_on_failure = TRUE)
```

Run a single test file:

```r
testthat::test_file("tests/testthat/test-pipeline-cli.R", stop_on_failure = TRUE)
```

### Check test coverage

CI enforces a 95% coverage floor (`covr`). Run locally with:

```r
cov <- covr::package_coverage()
print(cov)
stopifnot(covr::percent_coverage(cov) >= 95)
```

### Format and lint

Format R code with `air`, markdown with `panache`, and run static checks with
`jarl`, `lintr`, and `prek`:

```bash
air format .
air format . --check
jarl check .
panache format --check . && panache lint .
Rscript --vanilla -e 'pkgload::load_all(".", quiet = TRUE); lints <- lintr::lint_package(); print(lints); stopifnot(length(lints) == 0L)'
prek run --all-files
```

### Update documentation

Never edit `man/*.Rd` or `README.md` by hand; regenerate them from source:

```bash
Rscript --vanilla -e 'devtools::document()'
quarto render README.qmd --to gfm
panache format README.md
Rscript --vanilla -e 'sp <- spelling::spell_check_package("."); print(sp); stopifnot(nrow(sp) == 0L)'
```

### Run R CMD check

Verify a clean package build with zero errors, warnings, or notes:

```r
res <- rcmdcheck::rcmdcheck(args = "--no-manual", error_on = "warning")
stopifnot(length(res$errors) == 0L, length(res$warnings) == 0L, length(res$notes) == 0L)
```

## Submitting changes

1. Keep each pull request focused on one logical change.
2. Add offline regression tests in `tests/testthat/` using mock fetchers and
   local fixtures.
3. Confirm `air`, `jarl`, `panache`, `lintr`, `spelling`, `testthat`, `covr`
   (`>= 95%`), and `R CMD check` pass with zero issues before opening a pull
   request.
