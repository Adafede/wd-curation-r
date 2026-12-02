test_that("parse_sdf_records aligns records even when tags are missing", {
  sdf <- c(
    "rec1",
    "> <DATABASE_ID>",
    "HMDB0000001",
    "> <INCHI_KEY>",
    "BSYNRYMUTXBXSQ-UHFFFAOYSA-N",
    "$$$$",
    "rec2_missing_inchikey",
    "> <DATABASE_ID>",
    "HMDB0000002",
    "$$$$",
    "rec3",
    "> <DATABASE_ID>",
    "HMDB0000003",
    "> <INCHI_KEY>",
    "RYYVLZVUVIJVGH-UHFFFAOYSA-N",
    "$$$$"
  )
  res <- parse_sdf_records(sdf)
  expect_equal(nrow(res), 2L)
  expect_identical(res$id, c("HMDB0000001", "HMDB0000003"))
  expect_identical(
    res$key,
    c("BSYNRYMUTXBXSQ-UHFFFAOYSA-N", "RYYVLZVUVIJVGH-UHFFFAOYSA-N")
  )
  expect_equal(nrow(parse_sdf_records(character())), 0L)
})

test_that("download_source retries transient failures and writes output", {
  tmp <- tempfile(fileext = ".tsv")
  on.exit(unlink(tmp), add = TRUE)

  state <- new.env(parent = emptyenv())
  state$tries <- 0L
  mock_fetch <- function(url, destfile, ...) {
    state$tries <- state$tries + 1L
    if (state$tries == 1L) {
      return(list(status_code = 503L, headers = list(), path = destfile))
    }
    writeLines("id\tkey", destfile)
    list(status_code = 200L, headers = list(), path = destfile)
  }

  out <- download_source(
    "https://example.org/test.tsv",
    destfile = tmp,
    backoff_base = 0,
    fetcher = mock_fetch
  )
  expect_identical(out, tmp)
  expect_true(file.exists(tmp))
  expect_equal(state$tries, 2L)
})

test_that("read_external_source reads ChEBI, DrugBank, NPAtlas, SwissLipids", {
  f_chebi <- tempfile(fileext = ".tsv")
  on.exit(unlink(f_chebi), add = TRUE)
  writeLines(
    c(
      "compound_id\tstandard_inchi\tmolfile",
      "15660\tInChI=1S/CH4/h1H4\tmol_ok",
      "65313\tInChI=1S/C2H6/c1-2/h1-2H3\tM  STY  1   1 SUP"
    ),
    f_chebi
  )
  chebi_dt <- read_external_source("chebi", path = f_chebi)
  expect_identical(chebi_dt$id, "15660")

  f_db <- tempfile(fileext = ".csv")
  on.exit(unlink(f_db), add = TRUE)
  writeLines(
    c(
      "DrugBank ID,Standard InChI Key",
      "DB00945,BSYNRYMUTXBXSQ-UHFFFAOYSA-N",
      "DB00001,"
    ),
    f_db
  )
  db_dt <- read_external_source("drugbank", path = f_db)
  expect_identical(db_dt$id, "DB00945")

  f_npa <- tempfile(fileext = ".tsv")
  on.exit(unlink(f_npa), add = TRUE)
  writeLines(
    c(
      "npaid\tcompound_inchikey",
      "NPA021207\tBSYNRYMUTXBXSQ-UHFFFAOYSA-N"
    ),
    f_npa
  )
  npa_dt <- read_external_source("npatlas", path = f_npa)
  expect_identical(npa_dt$id, "NPA021207")

  f_slm <- tempfile(fileext = ".tsv")
  on.exit(unlink(f_slm), add = TRUE)
  writeLines(
    c(
      "Lipid ID\tInChI key (pH7.3)",
      "SLM:000000001\tInChIKey=BSYNRYMUTXBXSQ-UHFFFAOYSA-N",
      "SLM:000000002\t-"
    ),
    f_slm
  )
  slm_dt <- read_external_source("swisslipids", path = f_slm)
  expect_identical(slm_dt$id, "SLM:000000001")
  expect_identical(slm_dt$key, "BSYNRYMUTXBXSQ-UHFFFAOYSA-N")
})

test_that("read_external_source handles zipped HMDB, UNII, and DSSTox", {
  work <- tempfile("wd_zip_test_")
  dir.create(work, recursive = TRUE)
  on.exit(unlink(work, recursive = TRUE), add = TRUE)

  sdf_path <- file.path(work, "structures.sdf")
  writeLines(
    c(
      "> <DATABASE_ID>",
      "HMDB0000122",
      "> <INCHI_KEY>",
      "WQZGKKKJIJFFOK-GASJEMHNSA-N",
      "$$$$"
    ),
    sdf_path
  )
  hmdb_zip <- file.path(work, "hmdb.zip")
  utils::zip(zipfile = hmdb_zip, files = sdf_path, flags = "-j -q")
  hmdb_dt <- read_external_source("hmdb", path = hmdb_zip)
  expect_identical(hmdb_dt$id, "HMDB0000122")

  unii_txt <- file.path(work, "UNII_Records_2026.txt")
  writeLines(
    c("UNII\tINCHIKEY", "Y5J85TQB5Y\tALRYLFIORABRTO-UHFFFAOYSA-N"),
    unii_txt
  )
  unii_zip <- file.path(work, "unii.zip")
  utils::zip(zipfile = unii_zip, files = unii_txt, flags = "-j -q")
  unii_dt <- read_external_source("unii", path = unii_zip)
  expect_identical(unii_dt$id, "Y5J85TQB5Y")

  empty_zip <- file.path(work, "no_xlsx.zip")
  utils::zip(zipfile = empty_zip, files = unii_txt, flags = "-j -q")
  expect_error(read_external_source("dsstox", path = empty_zip), "No .xlsx")
})

test_that("read_external_source reads SureChEMBL parquet via duckdb", {
  pq <- tempfile(fileext = ".parquet")
  on.exit(unlink(pq), add = TRUE)

  con <- DBI::dbConnect(duckdb::duckdb(), dbdir = ":memory:")
  on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)
  df <- data.frame(
    id = c("31746201", "32666030"),
    inchi_key = c(
      "BSYNRYMUTXBXSQ-UHFFFAOYSA-N",
      "RYYVLZVUVIJVGH-UHFFFAOYSA-N"
    ),
    stringsAsFactors = FALSE
  )
  DBI::dbWriteTable(con, "sc_tbl", df)
  escaped_pq <- gsub("'", "''", pq, fixed = TRUE)
  DBI::dbExecute(
    con,
    paste0("COPY sc_tbl TO '", escaped_pq, "' (FORMAT PARQUET)")
  )

  res_all <- read_external_source("surechembl", path = pq)
  expect_equal(nrow(res_all), 2L)

  res_filtered <- read_external_source(
    "surechembl",
    path = pq,
    inchikeys = "BSYNRYMUTXBXSQ-UHFFFAOYSA-N"
  )
  expect_identical(res_filtered$id, "31746201")
})

test_that("read_external_source errors cleanly on missing file or keys", {
  expect_error(
    read_external_source("npatlas", path = "/no/such/file.tsv"),
    "does not exist"
  )
  expect_error(
    read_external_source("pubchem"),
    "inchikeys"
  )
})
