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
  expect_error(run_curation_cli(123), "character vector")
  expect_error(
    run_curation_cli(c("--all", "--database=npatlas")),
    "Cannot combine"
  )
  expect_error(
    run_curation_cli(c("--database=   ")),
    "at least one database"
  )
  expect_error(
    run_curation_cli(c("--database=npatlas,swisslipids", "--qs-out=out.csv")),
    "Single-database overrides"
  )
})

test_that("curate_database and CLI support cache, exclude, and --all", {
  work <- tempfile("wd_multi_")
  dir.create(work, recursive = TRUE)
  on.exit(unlink(work, recursive = TRUE), add = TRUE)

  # Pre-build a minimal valid parquet file and zip archives for --all
  pq_src <- file.path(work, "sc.parquet")
  con <- DBI::dbConnect(duckdb::duckdb(), dbdir = ":memory:")
  on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)
  DBI::dbWriteTable(
    con,
    "sc_tbl",
    data.frame(
      id = "31746201",
      inchi_key = "BSYNRYMUTXBXSQ-UHFFFAOYSA-N",
      stringsAsFactors = FALSE
    )
  )
  escaped_pq <- gsub("'", "''", pq_src, fixed = TRUE)
  DBI::dbExecute(
    con,
    paste0("COPY sc_tbl TO '", escaped_pq, "' (FORMAT PARQUET)")
  )

  sdf_src <- file.path(work, "structures.sdf")
  writeLines(
    c(
      "> <DATABASE_ID>",
      "HMDB0000122",
      "> <INCHI_KEY>",
      "BSYNRYMUTXBXSQ-UHFFFAOYSA-N",
      "$$$$"
    ),
    sdf_src
  )
  hmdb_zip <- file.path(work, "hmdb.zip")
  utils::zip(zipfile = hmdb_zip, files = sdf_src, flags = "-j -q")

  unii_txt <- file.path(work, "UNII_Records_2026.txt")
  writeLines(
    c("UNII\tINCHIKEY", "Y5J85TQB5Y\tBSYNRYMUTXBXSQ-UHFFFAOYSA-N"),
    unii_txt
  )
  unii_zip <- file.path(work, "unii.zip")
  utils::zip(zipfile = unii_zip, files = unii_txt, flags = "-j -q")

  # Minimal valid OOXML xlsx for DSSTox
  xlsx_stage <- file.path(work, "ooxml")
  dir.create(file.path(xlsx_stage, "_rels"), recursive = TRUE)
  dir.create(file.path(xlsx_stage, "xl", "_rels"), recursive = TRUE)
  dir.create(file.path(xlsx_stage, "xl", "worksheets"), recursive = TRUE)
  writeLines(
    c(
      '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>',
      paste0(
        '<Types xmlns="http://schemas.openxmlformats.org/package/2006/',
        'content-types">'
      ),
      paste0(
        '<Default Extension="rels" ContentType="application/',
        'vnd.openxmlformats-package.relationships+xml"/>'
      ),
      '<Default Extension="xml" ContentType="application/xml"/>',
      paste0(
        '<Override PartName="/xl/workbook.xml" ContentType="application/',
        'vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
      ),
      paste0(
        '<Override PartName="/xl/worksheets/sheet1.xml" ContentType="',
        "application/vnd.openxmlformats-officedocument.spreadsheetml.",
        'worksheet+xml"/>'
      ),
      "</Types>"
    ),
    file.path(xlsx_stage, "[Content_Types].xml")
  )
  writeLines(
    c(
      '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>',
      paste0(
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/',
        '2006/relationships">'
      ),
      paste0(
        '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/',
        'officeDocument/2006/relationships/officeDocument" ',
        'Target="xl/workbook.xml"/>'
      ),
      "</Relationships>"
    ),
    file.path(xlsx_stage, "_rels", ".rels")
  )
  writeLines(
    c(
      '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>',
      paste0(
        '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/',
        '2006/main" xmlns:r="http://schemas.openxmlformats.org/',
        'officeDocument/2006/relationships">'
      ),
      '<sheets><sheet name="Sheet1" sheetId="1" r:id="rId1"/></sheets>',
      "</workbook>"
    ),
    file.path(xlsx_stage, "xl", "workbook.xml")
  )
  writeLines(
    c(
      '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>',
      paste0(
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/',
        '2006/relationships">'
      ),
      paste0(
        '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/',
        'officeDocument/2006/relationships/worksheet" ',
        'Target="worksheets/sheet1.xml"/>'
      ),
      "</Relationships>"
    ),
    file.path(xlsx_stage, "xl", "_rels", "workbook.xml.rels")
  )
  writeLines(
    c(
      '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>',
      paste0(
        '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/',
        '2006/main"><sheetData>'
      ),
      paste0(
        '<row r="1"><c r="A1" t="inlineStr"><is><t>DTXSID</t></is></c>',
        '<c r="B1" t="inlineStr"><is><t>INCHIKEY</t></is></c></row>'
      ),
      paste0(
        '<row r="2"><c r="A2" t="inlineStr"><is><t>DTXSID6087048</t>',
        '</is></c><c r="B2" t="inlineStr"><is>',
        "<t>BSYNRYMUTXBXSQ-UHFFFAOYSA-N</t></is></c></row>"
      ),
      "</sheetData></worksheet>"
    ),
    file.path(xlsx_stage, "xl", "worksheets", "sheet1.xml")
  )
  xlsx_file <- file.path(work, "dsstox.xlsx")
  old_wd <- setwd(xlsx_stage)
  on.exit(setwd(old_wd), add = TRUE)
  utils::zip(
    zipfile = xlsx_file,
    files = c(
      "[Content_Types].xml",
      "_rels/.rels",
      "xl/workbook.xml",
      "xl/_rels/workbook.xml.rels",
      "xl/worksheets/sheet1.xml"
    ),
    flags = "-q"
  )
  setwd(old_wd)
  dsstox_zip <- file.path(work, "dsstox.zip")
  utils::zip(zipfile = dsstox_zip, files = xlsx_file, flags = "-j -q")

  chebi_gz <- file.path(work, "chebi.tsv.gz")
  gz <- gzfile(chebi_gz, "wt")
  writeLines(
    c("compound_id\tstandard_inchi\tmolfile", "15660\tInChI=1S/CH4/h1H4\tok"),
    gz
  )
  close(gz)

  counts <- new.env(parent = emptyenv())
  counts$p235 <- 0L
  counts$p234 <- 0L
  counts$claims <- 0L

  mock_all <- function(url, destfile, ...) {
    if (grepl("statement_key", url, fixed = TRUE)) {
      counts$claims <- counts$claims + 1L
      writeLines("structure,external_id,key,statement,statement_key", destfile)
    } else if (grepl("P234", url, fixed = TRUE)) {
      counts$p234 <- counts$p234 + 1L
      writeLines(c("structure,key", "Q37129,InChI=1S/CH4/h1H4"), destfile)
    } else if (grepl("P235", url, fixed = TRUE)) {
      counts$p235 <- counts$p235 + 1L
      writeLines(
        c("structure,key", "Q18216,BSYNRYMUTXBXSQ-UHFFFAOYSA-N"),
        destfile
      )
    } else if (grepl("qlever\\.dev/api/pubchem", url)) {
      writeLines(
        c("cid,inchikey", "2244,BSYNRYMUTXBXSQ-UHFFFAOYSA-N"),
        destfile
      )
    } else if (grepl("chebi", url, fixed = TRUE)) {
      file.copy(chebi_gz, destfile, overwrite = TRUE)
    } else if (grepl("drugbank", url, fixed = TRUE)) {
      writeLines(
        c(
          "DrugBank ID,Standard InChI Key",
          "DB00945,BSYNRYMUTXBXSQ-UHFFFAOYSA-N"
        ),
        destfile
      )
    } else if (grepl("clowder", url, fixed = TRUE)) {
      file.copy(dsstox_zip, destfile, overwrite = TRUE)
    } else if (grepl("hmdb", url, fixed = TRUE)) {
      file.copy(hmdb_zip, destfile, overwrite = TRUE)
    } else if (grepl("npatlas", url, fixed = TRUE)) {
      writeLines(
        c("npaid\tcompound_inchikey", "NPA021207\tBSYNRYMUTXBXSQ-UHFFFAOYSA-N"),
        destfile
      )
    } else if (grepl("SureChEMBL", url, fixed = TRUE)) {
      file.copy(pq_src, destfile, overwrite = TRUE)
    } else if (grepl("swisslipids", url, fixed = TRUE)) {
      writeLines(
        c(
          "Lipid ID\tInChI key (pH7.3)",
          "SLM:000000001\tInChIKey=BSYNRYMUTXBXSQ-UHFFFAOYSA-N"
        ),
        destfile
      )
    } else if (grepl("uniisearch", url, fixed = TRUE)) {
      file.copy(unii_zip, destfile, overwrite = TRUE)
    }
    list(status_code = 200L, headers = list(), path = destfile)
  }

  cache_d <- file.path(work, "cache")
  all_res <- expect_output(
    run_curation_cli(
      args = c(
        "--all",
        "--dry-run",
        paste0("--cache-dir=", cache_d),
        "--refresh",
        "--conflict-policy=exclude",
        "--endpoint=https://example.org/sparql"
      ),
      fetcher = mock_all
    ),
    "database\\s+prop"
  )
  expect_equal(nrow(all_res$summary), 9L)
  expect_identical(counts$p235, 1L)
  expect_identical(counts$p234, 1L)
  expect_identical(counts$claims, 9L)
  expect_true(all(all_res$summary$status == "ok"))
  expect_true(all(is.na(all_res$summary$error)))
  expect_true(all(all_res$summary$n_additions == 1L))
  expect_true(file.exists(file.path(cache_d, "npatlas.tsv")))

  two_res <- expect_output(
    run_curation_cli(
      args = c("--database=npatlas,swisslipids", "--dry-run"),
      fetcher = mock_all
    ),
    "swisslipids"
  )
  expect_equal(nrow(two_res$summary), 2L)

  # Missing-key wd_structures errors cleanly via .assert_data_frame_cols()
  mock_empty_structs <- function(url, destfile, ...) {
    if (grepl("P7746", url, fixed = TRUE)) {
      writeLines("structure,external_id,key,statement,statement_key", destfile)
    } else {
      writeLines(c("foo,bar", "1,2"), destfile)
    }
    list(status_code = 200L, headers = list(), path = destfile)
  }
  npa_file <- file.path(work, "npa.tsv")
  writeLines(
    c("npaid\tcompound_inchikey", "NPA021207\tBSYNRYMUTXBXSQ-UHFFFAOYSA-N"),
    npa_file
  )
  expect_error(
    curate_database(
      "npatlas",
      source_path = npa_file,
      fallback_endpoint = NULL,
      write = FALSE,
      fetcher = mock_empty_structs
    ),
    "missing required column"
  )
})

test_that("curate_database accepts pre-fetched wd_claims and wd_structures", {
  src <- tempfile(fileext = ".tsv")
  on.exit(unlink(src), add = TRUE)
  writeLines(
    c("npaid\tcompound_inchikey", "NPA021207\tBSYNRYMUTXBXSQ-UHFFFAOYSA-N"),
    src
  )

  claims_df <- data.frame(
    structure = character(),
    external_id = character(),
    key = character(),
    statement_key = character(),
    stringsAsFactors = FALSE
  )
  structs_df <- data.frame(
    structure = "Q18216",
    key = "BSYNRYMUTXBXSQ-UHFFFAOYSA-N",
    stringsAsFactors = FALSE
  )

  no_sparql_fetch <- function(...) {
    stop("unexpected SPARQL call", call. = FALSE)
  }

  plan <- curate_database(
    database = "npatlas",
    source_path = src,
    write = FALSE,
    fetcher = no_sparql_fetch,
    wd_claims = claims_df,
    wd_structures = structs_df
  )
  expect_s3_class(plan, "wd_curation_plan")
  expect_identical(plan$summary$n_additions, 1L)
  expect_identical(plan$additions$qid, "Q18216")

  expect_error(
    curate_database(
      database = "npatlas",
      source_path = src,
      write = FALSE,
      wd_claims = data.frame(structure = "Q18216"),
      wd_structures = structs_df
    ),
    "missing required column"
  )
})

test_that("CLI --out-dir= and --write-conflicts manage multi-DB outputs", {
  work <- tempfile("wd_outdir_")
  dir.create(work, recursive = TRUE)
  on.exit(unlink(work, recursive = TRUE), add = TRUE)

  mock_out <- function(url, destfile, ...) {
    if (grepl("statement_key", url, fixed = TRUE)) {
      writeLines(
        c(
          "structure,external_id,key,statement,statement_key",
          paste0(
            "http://www.wikidata.org/entity/Q99,OLD_1,",
            "RYYVLZVUVIJVGH-UHFFFAOYSA-N,stmt1,ZKHQWZAMYRWXGA-KQYNXXCUSA-N"
          )
        ),
        destfile
      )
    } else if (grepl("P235", url, fixed = TRUE)) {
      writeLines(
        c("structure,key", "Q18216,BSYNRYMUTXBXSQ-UHFFFAOYSA-N"),
        destfile
      )
    } else if (grepl("npatlas", url, fixed = TRUE)) {
      writeLines(
        c("npaid\tcompound_inchikey", "NPA021207\tBSYNRYMUTXBXSQ-UHFFFAOYSA-N"),
        destfile
      )
    } else if (grepl("swisslipids", url, fixed = TRUE)) {
      writeLines(
        c(
          "Lipid ID\tInChI key (pH7.3)",
          "SLM:000000001\tInChIKey=BSYNRYMUTXBXSQ-UHFFFAOYSA-N"
        ),
        destfile
      )
    }
    list(status_code = 200L, headers = list(), path = destfile)
  }

  out_with <- file.path(work, "with_conflicts")
  res_with <- expect_output(
    run_curation_cli(
      args = c(
        "--database=npatlas,swisslipids",
        paste0("--out-dir=", out_with),
        "--write-conflicts"
      ),
      fetcher = mock_out
    ),
    "database\\s+prop"
  )
  expect_true(file.exists(file.path(out_with, "npatlas", "npatlas_ids.csv")))
  expect_true(file.exists(file.path(out_with, "npatlas", "npatlas_ranks.csv")))
  expect_true(
    file.exists(file.path(out_with, "npatlas", "npatlas_conflicts.csv"))
  )
  expect_true(
    file.exists(file.path(out_with, "swisslipids", "swisslipids_ids.csv"))
  )
  expect_true(
    file.exists(file.path(out_with, "swisslipids", "swisslipids_ranks.csv"))
  )
  expect_true(
    file.exists(
      file.path(out_with, "swisslipids", "swisslipids_conflicts.csv")
    )
  )
  expect_identical(res_with$summary$status, c("ok", "ok"))

  out_without <- file.path(work, "without_conflicts")
  expect_output(
    run_curation_cli(
      args = c(
        "--database=npatlas,swisslipids",
        paste0("--out-dir=", out_without)
      ),
      fetcher = mock_out
    ),
    "database\\s+prop"
  )
  expect_true(
    file.exists(file.path(out_without, "npatlas", "npatlas_ids.csv"))
  )
  expect_true(
    file.exists(file.path(out_without, "npatlas", "npatlas_ranks.csv"))
  )
  expect_false(
    file.exists(file.path(out_without, "npatlas", "npatlas_conflicts.csv"))
  )

  single_src <- file.path(work, "npa.tsv")
  writeLines(
    c("npaid\tcompound_inchikey", "NPA021207\tBSYNRYMUTXBXSQ-UHFFFAOYSA-N"),
    single_src
  )
  out_single <- file.path(work, "single")
  single_plan <- run_curation_cli(
    args = c(
      "--database=npatlas",
      paste0("--source=", single_src),
      paste0("--out-dir=", out_single),
      "--write-conflicts"
    ),
    fetcher = mock_out
  )
  expect_s3_class(single_plan, "wd_curation_plan")
  expect_true(
    file.exists(file.path(out_single, "npatlas", "npatlas_ids.csv"))
  )
  expect_true(
    file.exists(file.path(out_single, "npatlas", "npatlas_ranks.csv"))
  )
  expect_true(
    file.exists(file.path(out_single, "npatlas", "npatlas_conflicts.csv"))
  )

  dry_wc <- run_curation_cli(
    args = c(
      "--database=npatlas",
      paste0("--source=", single_src),
      "--write-conflicts",
      "--dry-run"
    ),
    fetcher = mock_out
  )
  expect_identical(dry_wc$written$conflicts, character())

  expect_error(
    run_curation_cli(
      args = c("--database=npatlas,swisslipids", "--out-dir=", "--dry-run"),
      fetcher = mock_out
    ),
    "must not be empty"
  )
})

test_that("CLI --continue-on-error isolates per-DB failures in multi-DB runs", {
  counts <- new.env(parent = emptyenv())
  counts$p235 <- 0L

  mock_fail <- function(url, destfile, ...) {
    if (grepl("statement_key", url, fixed = TRUE)) {
      writeLines("structure,external_id,key,statement,statement_key", destfile)
    } else if (grepl("P235", url, fixed = TRUE)) {
      counts$p235 <- counts$p235 + 1L
      writeLines(
        c("structure,key", "Q18216,BSYNRYMUTXBXSQ-UHFFFAOYSA-N"),
        destfile
      )
    } else if (grepl("drugbank", url, fixed = TRUE)) {
      stop("simulated upstream outage", call. = FALSE)
    } else if (grepl("npatlas", url, fixed = TRUE)) {
      writeLines(
        c("npaid\tcompound_inchikey", "NPA021207\tBSYNRYMUTXBXSQ-UHFFFAOYSA-N"),
        destfile
      )
    } else if (grepl("swisslipids", url, fixed = TRUE)) {
      writeLines(
        c(
          "Lipid ID\tInChI key (pH7.3)",
          "SLM:000000001\tInChIKey=BSYNRYMUTXBXSQ-UHFFFAOYSA-N"
        ),
        destfile
      )
    }
    list(status_code = 200L, headers = list(), path = destfile)
  }

  expect_error(
    run_curation_cli(
      args = c(
        "--database=npatlas,drugbank,swisslipids",
        "--dry-run",
        "--endpoint=https://example.org/sparql"
      ),
      fetcher = mock_fail
    ),
    "simulated upstream outage"
  )

  counts$p235 <- 0L
  res <- expect_output(
    run_curation_cli(
      args = c(
        "--database=npatlas,drugbank,swisslipids",
        "--dry-run",
        "--continue-on-error",
        "--endpoint=https://example.org/sparql"
      ),
      fetcher = mock_fail
    ),
    "Errors:"
  )
  expect_identical(counts$p235, 1L)
  expect_identical(
    res$summary$database,
    c("npatlas", "drugbank", "swisslipids")
  )
  expect_identical(res$summary$status, c("ok", "error", "ok"))
  expect_identical(res$summary$property, c("P7746", "P715", "P8691"))
  expect_true(is.na(res$summary$error[1L]) && is.na(res$summary$error[3L]))
  expect_true(
    grepl("simulated upstream outage", res$summary$error[2L], fixed = TRUE)
  )
  expect_true(is.na(res$summary$n_additions[2L]))
  expect_identical(names(res$plans), c("npatlas", "swisslipids"))
  expect_true(
    all(vapply(res$plans, inherits, logical(1L), "wd_curation_plan"))
  )

  unknown_res <- expect_output(
    run_curation_cli(
      args = c(
        "--database=npatlas,bogus_db",
        "--dry-run",
        "--continue-on-error",
        "--endpoint=https://example.org/sparql"
      ),
      fetcher = mock_fail
    ),
    "bogus_db"
  )
  expect_identical(unknown_res$summary$status, c("ok", "error"))
  expect_true(is.na(unknown_res$summary$property[2L]))
  expect_identical(names(unknown_res$plans), "npatlas")
})

test_that("claims too large for one query are fetched in key ranges", {
  keys <- c(
    "BSYNRYMUTXBXSQ-UHFFFAOYSA-N",
    "HMFHBZSHGGEWLO-SOOFDHNKSA-N",
    "RYYVLZVUVIJVGH-UHFFFAOYSA-N",
    "ZKHQWZAMYRWXGA-KQYNXXCUSA-N"
  )
  ids <- as.character(seq_along(keys))
  bound <- function(query, operator) {
    pattern <- paste0(".*key ", operator, ' "([A-Z])".*')
    if (grepl(pattern, query)) sub(pattern, "\\1", query) else NA
  }
  state <- new.env(parent = emptyenv())
  state$primary <- 0L
  mock_fetch <- function(url, destfile, post, postfields, ...) {
    if (!post) {
      state$primary <- state$primary + 1L
      writeLines(c("Q", "java.util.concurrent.TimeoutException"), destfile)
      return(list(status_code = 500L, headers = list(), path = destfile))
    }
    query <- gsub("\n", " ", curl::curl_unescape(postfields), fixed = TRUE)
    if (grepl("VALUES", query, fixed = TRUE)) {
      writeLines(c("cid,inchikey", paste(ids, keys, sep = ",")), destfile)
    } else {
      from <- bound(query, ">=")
      to <- bound(query, "<")
      hit <- (is.na(from) | keys >= from) & (is.na(to) | keys < to)
      writeLines(
        c(
          "structure,external_id,key,statement,statement_key,rank",
          sprintf("Q%s,%s,%s,s,%s,NormalRank", ids, ids, keys, keys)[hit]
        ),
        destfile
      )
    }
    list(status_code = 200L, headers = list(), path = destfile)
  }
  expect_warning(
    plan <- curate_database(
      "pubchem",
      wd_structures = data.frame(structure = paste0("Q", ids), key = keys),
      write = FALSE,
      fetcher = mock_fetch
    ),
    "retrying fallback"
  )
  expect_equal(state$primary, 1L)
  expect_equal(plan$summary$n_wd_claims, 4L)
  expect_equal(plan$summary$n_additions, 0L)
})

test_that("a failed claims query is an error without a distinct fallback", {
  endpoint <- "https://example.org/sparql"
  for (fallback in list(NULL, endpoint)) {
    state <- new.env(parent = emptyenv())
    state$n_requests <- 0L
    expect_error(
      curate_database(
        "pubchem",
        endpoint = endpoint,
        fallback_endpoint = fallback,
        max_retries = 1L,
        write = FALSE,
        fetcher = function(url, destfile, ...) {
          state$n_requests <- state$n_requests + 1L
          writeLines("bad request", destfile)
          list(status_code = 400L, headers = list(), path = destfile)
        }
      ),
      "400"
    )
    expect_identical(state$n_requests, 1L)
  }
})
