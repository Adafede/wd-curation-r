test_that("curate_database and run_curation_cli work offline end-to-end", {
  src <- tempfile(fileext = ".tsv")
  out_dir <- tempfile("wd_cli_")
  on.exit(unlink(c(src, out_dir), recursive = TRUE), add = TRUE)

  writeLines(
    c("npaid\tcompound_inchikey", "NPA021207\tBSYNRYMUTXBXSQ-UHFFFAOYSA-N"),
    src
  )

  mock_fetch <- function(url, destfile, ...) {
    if (grepl("P7746", url, fixed = TRUE)) {
      writeLines(
        c(
          "structure,external_id,key,statement,statement_key",
          paste0(
            "http://www.wikidata.org/entity/Q99,NPA000001,",
            "RYYVLZVUVIJVGH-UHFFFAOYSA-N,stmt1,ZKHQWZAMYRWXGA-KQYNXXCUSA-N"
          )
        ),
        destfile
      )
    } else {
      writeLines(
        c(
          "structure,key",
          "http://www.wikidata.org/entity/Q18216,BSYNRYMUTXBXSQ-UHFFFAOYSA-N"
        ),
        destfile
      )
    }
    list(status_code = 200L, headers = list(), path = destfile)
  }

  qs_path <- file.path(out_dir, "npatlas_ids.csv")
  ranks_path <- file.path(out_dir, "npatlas_ranks.csv")
  conflicts_path <- file.path(out_dir, "npatlas_conflicts.csv")

  plan <- run_curation_cli(
    args = c(
      paste0("--source=", src),
      paste0("--qs-out=", qs_path),
      paste0("--ranks-out=", ranks_path),
      paste0("--conflicts-out=", conflicts_path),
      "--match-mode=key",
      "--batch-size=10"
    ),
    default_database = "npatlas",
    fetcher = mock_fetch
  )

  expect_s3_class(plan, "wd_curation_plan")
  expect_identical(plan$summary$n_additions, 1L)
  expect_identical(plan$summary$n_deprecations, 1L)
  expect_true(file.exists(qs_path))
  expect_true(file.exists(ranks_path))
  expect_true(file.exists(conflicts_path))

  dry <- run_curation_cli(
    args = c("--database=npatlas", paste0("--source=", src), "--dry-run"),
    fetcher = mock_fetch
  )
  expect_identical(dry$written$qs, character())

  expect_output(run_curation_cli("--list-databases"), "pubchem")
  expect_output(run_curation_cli("--help"), "Usage:")
  expect_error(run_curation_cli(character()), "required")
  expect_error(run_curation_cli("--bogus"), "Unknown CLI argument")
  expect_error(
    run_curation_cli(c("--database=npatlas", "--batch-size=0")),
    "Invalid `--batch-size=`"
  )
})
