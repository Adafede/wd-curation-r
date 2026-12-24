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
  expect_error(
    read_external_source("npatlas", path = "a.tsv", cache_dir = ""),
    "must not be empty"
  )
  expect_error(
    read_external_source("npatlas", path = "a.tsv", refresh = NA),
    "single non-missing logical"
  )
})

test_that("parse_sdf_records and streamed SDF handle boundaries and errors", {
  old_threads <- data.table::setDTthreads(1L)
  on.exit(data.table::setDTthreads(old_threads), add = TRUE)

  expect_error(parse_sdf_records(123), "character vector")
  expect_equal(nrow(parse_sdf_records(c("mol1", "$$$$"))), 0L)

  work <- tempfile("wd_sdf_stream_")
  dir.create(work, recursive = TRUE)
  on.exit(unlink(work, recursive = TRUE), add = TRUE)

  # Build >100k-line SDF to exercise multi-chunk boundary carry, exact
  # boundary delimiter, oversized single record (>100k lines), and trailing
  # record without $$$$.
  n_small <- 19999L
  ids_small <- sprintf("HMDB%07d", seq_len(n_small))
  rec_small <- as.character(rbind(
    rep("> <DATABASE_ID>", n_small),
    ids_small,
    rep("> <INCHI_KEY>", n_small),
    rep("BSYNRYMUTXBXSQ-UHFFFAOYSA-N", n_small),
    rep("$$$$", n_small)
  ))
  # Line 99995 is $$$$; add 5 lines so line 100000 is $$$$ (exact chunk end),
  # then a >100k-line record so one chunk has zero $$$$ delimiters, then a
  # final record without $$$$.
  sdf_lines <- c(
    rec_small,
    "> <DATABASE_ID>",
    "HMDB0020000",
    "> <INCHI_KEY>",
    "RYYVLZVUVIJVGH-UHFFFAOYSA-N",
    "$$$$",
    rep("C", 100005L),
    "> <DATABASE_ID>",
    "HMDB0020001",
    "> <INCHI_KEY>",
    "ZKHQWZAMYRWXGA-KQYNXXCUSA-N",
    "$$$$",
    "> <DATABASE_ID>",
    "HMDB0020002",
    "> <INCHI_KEY>",
    "WQZGKKKJIJFFOK-GASJEMHNSA-N"
  )
  sdf_file <- file.path(work, "multi.sdf")
  writeLines(sdf_lines, sdf_file)

  zip_sdf <- file.path(work, "multi.zip")
  utils::zip(zipfile = zip_sdf, files = sdf_file, flags = "-j -q")
  zip_res <- read_external_source("hmdb", path = zip_sdf)
  expect_equal(nrow(zip_res), 20002L)
  expect_true(all(
    c("HMDB0020000", "HMDB0020001", "HMDB0020002") %in% zip_res$id
  ))

  empty_sdf <- file.path(work, "empty.sdf")
  writeLines(c("mol_only", "$$$$"), empty_sdf)
  empty_zip <- file.path(work, "empty_sdf.zip")
  utils::zip(zipfile = empty_zip, files = empty_sdf, flags = "-j -q")
  expect_equal(nrow(read_external_source("hmdb", path = empty_zip)), 0L)
})

test_that("zip archives error cleanly when expected inner files are missing", {
  work <- tempfile("wd_zip_err_")
  dir.create(work, recursive = TRUE)
  on.exit(unlink(work, recursive = TRUE), add = TRUE)

  dummy <- file.path(work, "other.txt")
  writeLines("hello", dummy)
  bad_zip <- file.path(work, "bad.zip")
  utils::zip(zipfile = bad_zip, files = dummy, flags = "-j -q")

  expect_error(read_external_source("hmdb", path = bad_zip), "No .sdf file")
  expect_error(
    read_external_source("unii", path = bad_zip),
    "No UNII_Records_"
  )
})

test_that("read_external_source reads zipped DSSTox xlsx and local PubChem", {
  work <- tempfile("wd_xlsx_")
  dir.create(work, recursive = TRUE)
  on.exit(unlink(work, recursive = TRUE), add = TRUE)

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

  xlsx_file <- file.path(work, "dsstox_part.xlsx")
  zip_xlsx_files <- c(
    "[Content_Types].xml",
    "_rels/.rels",
    "xl/workbook.xml",
    "xl/_rels/workbook.xml.rels",
    "xl/worksheets/sheet1.xml"
  )
  old_wd <- setwd(xlsx_stage)
  on.exit(setwd(old_wd), add = TRUE)
  utils::zip(zipfile = xlsx_file, files = zip_xlsx_files, flags = "-q")
  setwd(old_wd)

  dsstox_zip <- file.path(work, "dsstox.zip")
  utils::zip(zipfile = dsstox_zip, files = xlsx_file, flags = "-j -q")
  dsstox_dt <- read_external_source("dsstox", path = dsstox_zip)
  expect_identical(dsstox_dt$id, "DTXSID6087048")
  expect_identical(dsstox_dt$key, "BSYNRYMUTXBXSQ-UHFFFAOYSA-N")

  pc_cid <- file.path(work, "pubchem_cid.csv")
  writeLines(
    c("CID,InChIKey", "2244,BSYNRYMUTXBXSQ-UHFFFAOYSA-N"),
    pc_cid
  )
  expect_identical(
    read_external_source("pubchem", path = pc_cid)$id,
    "2244"
  )

  pc_id <- file.path(work, "pubchem_id.csv")
  writeLines(
    c("id,key", "2519,RYYVLZVUVIJVGH-UHFFFAOYSA-N"),
    pc_id
  )
  expect_identical(
    read_external_source("pubchem", path = pc_id)$id,
    "2519"
  )

  pc_bad <- file.path(work, "pubchem_bad.csv")
  writeLines(c("foo,bar", "1,2"), pc_bad)
  expect_error(
    read_external_source("pubchem", path = pc_bad),
    "missing required column"
  )
})

test_that("read_external_source downloads URLs, runs QLever, and caches", {
  work <- tempfile("wd_url_cache_")
  dir.create(work, recursive = TRUE)
  on.exit(unlink(work, recursive = TRUE), add = TRUE)

  nested_dest <- file.path(work, "nested", "dir", "out.tsv")
  mock_dl <- function(url, destfile, ...) {
    writeLines("ok", destfile)
    list(status_code = 200L, headers = list(), path = destfile)
  }
  expect_identical(
    download_source(
      "https://example.org/x.tsv",
      nested_dest,
      fetcher = mock_dl
    ),
    nested_dest
  )
  expect_true(file.exists(nested_dest))

  mock_qlever <- function(url, destfile, ...) {
    writeLines(
      c("cid,inchikey", "2244,BSYNRYMUTXBXSQ-UHFFFAOYSA-N"),
      destfile
    )
    list(status_code = 200L, headers = list(), path = destfile)
  }
  ql_res <- read_external_source(
    "pubchem",
    inchikeys = "BSYNRYMUTXBXSQ-UHFFFAOYSA-N",
    fetcher = mock_qlever
  )
  expect_identical(ql_res$id, "2244")

  state <- new.env(parent = emptyenv())
  state$calls <- 0L
  mock_npa_url <- function(url, destfile, ...) {
    state$calls <- state$calls + 1L
    writeLines(
      c(
        "npaid\tcompound_inchikey",
        "NPA021207\tBSYNRYMUTXBXSQ-UHFFFAOYSA-N"
      ),
      destfile
    )
    list(status_code = 200L, headers = list(), path = destfile)
  }

  no_cache <- read_external_source(
    "npatlas",
    path = "https://example.org/npatlas.tsv",
    fetcher = mock_npa_url
  )
  expect_identical(no_cache$id, "NPA021207")
  expect_equal(state$calls, 1L)

  cache_d <- file.path(work, "cache")
  cached_1 <- read_external_source(
    "npatlas",
    path = "https://example.org/npatlas.tsv",
    cache_dir = cache_d,
    fetcher = mock_npa_url
  )
  expect_identical(cached_1$id, "NPA021207")
  expect_equal(state$calls, 2L)
  expect_true(file.exists(file.path(cache_d, "npatlas.tsv")))

  cached_2 <- read_external_source(
    "npatlas",
    path = "https://example.org/npatlas.tsv",
    cache_dir = cache_d,
    refresh = FALSE,
    fetcher = mock_npa_url
  )
  expect_identical(cached_2$id, "NPA021207")
  expect_equal(state$calls, 2L)

  cached_3 <- read_external_source(
    "npatlas",
    path = "https://example.org/npatlas.tsv",
    cache_dir = cache_d,
    refresh = TRUE,
    fetcher = mock_npa_url
  )
  expect_identical(cached_3$id, "NPA021207")
  expect_equal(state$calls, 3L)

  pq_file <- file.path(work, "sc.parquet")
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
  escaped_pq <- gsub("'", "''", pq_file, fixed = TRUE)
  DBI::dbExecute(
    con,
    paste0("COPY sc_tbl TO '", escaped_pq, "' (FORMAT PARQUET)")
  )

  gz_file <- file.path(work, "chebi.tsv.gz")
  gz <- gzfile(gz_file, "wt")
  writeLines(
    c("compound_id\tstandard_inchi\tmolfile", "15660\tInChI=1S/CH4/h1H4\tok"),
    gz
  )
  close(gz)

  unii_txt <- file.path(work, "UNII_Records_2026.txt")
  writeLines(
    c("UNII\tINCHIKEY", "Y5J85TQB5Y\tBSYNRYMUTXBXSQ-UHFFFAOYSA-N"),
    unii_txt
  )
  unii_zip <- file.path(work, "unii.zip")
  utils::zip(zipfile = unii_zip, files = unii_txt, flags = "-j -q")

  mock_multi_url <- function(url, destfile, ...) {
    if (grepl("\\.zip", url)) {
      file.copy(unii_zip, destfile, overwrite = TRUE)
    } else if (grepl("\\.gz", url)) {
      file.copy(gz_file, destfile, overwrite = TRUE)
    } else if (grepl("\\.parquet", url)) {
      file.copy(pq_file, destfile, overwrite = TRUE)
    } else {
      writeLines(
        c(
          "DrugBank ID,Standard InChI Key",
          "DB00945,BSYNRYMUTXBXSQ-UHFFFAOYSA-N"
        ),
        destfile
      )
    }
    list(status_code = 200L, headers = list(), path = destfile)
  }

  expect_identical(
    read_external_source(
      "unii",
      path = "https://ex.org/a.zip?x=1",
      fetcher = mock_multi_url
    )$id,
    "Y5J85TQB5Y"
  )
  expect_identical(
    read_external_source(
      "chebi",
      path = "https://ex.org/a.tsv.gz",
      fetcher = mock_multi_url
    )$id,
    "15660"
  )
  expect_identical(
    read_external_source(
      "surechembl",
      path = "https://ex.org/a.parquet",
      fetcher = mock_multi_url
    )$id,
    "31746201"
  )
  expect_identical(
    read_external_source(
      "drugbank",
      path = "https://ex.org/blob",
      fetcher = mock_multi_url
    )$id,
    "DB00945"
  )
})

test_that("read_external_source reads gzipped files with or without .gz", {
  work <- tempfile("wd_gz_test_")
  dir.create(work, recursive = TRUE)
  on.exit(unlink(work, recursive = TRUE), add = TRUE)

  lines <- c(
    "compound_id\tstandard_inchi\tmolfile",
    "15660\tInChI=1S/CH4/h1H4\tmol_ok",
    "65313\tInChI=1S/C2H6/c1-2/h1-2H3\tM  STY  1   1 SUP"
  )

  gz_ext <- file.path(work, "chebi.tsv.gz")
  con1 <- gzfile(gz_ext, "wt")
  writeLines(lines, con1)
  close(con1)

  gz_no_ext <- file.path(work, "chebi.dat")
  con2 <- gzfile(gz_no_ext, "wt")
  writeLines(lines, con2)
  close(con2)

  res_ext <- read_external_source("chebi", path = gz_ext)
  expect_identical(res_ext$id, "15660")
  expect_identical(res_ext$key, "InChI=1S/CH4/h1H4")

  res_no_ext <- read_external_source("chebi", path = gz_no_ext)
  expect_identical(res_no_ext$id, "15660")
  expect_identical(res_no_ext$key, "InChI=1S/CH4/h1H4")
})

test_that("a source table that cannot be read to its end is an error", {
  src <- tempfile(fileext = ".tsv")
  on.exit(unlink(src), add = TRUE)
  rows <- c(
    "npaid\tcompound_inchikey",
    "NPA021207\tBSYNRYMUTXBXSQ-UHFFFAOYSA-N",
    "NPA021208",
    "NPA021209\tRYYVLZVUVIJVGH-UHFFFAOYSA-N"
  )
  for (lines in list(rows, rows[1:3])) {
    writeLines(lines, src)
    expect_error(read_external_source("npatlas", path = src), "incomplete")
  }
})

test_that("the cache does not serve one URL's file for another URL", {
  cache_d <- tempfile("wd_cache_url_")
  on.exit(unlink(cache_d, recursive = TRUE), add = TRUE)
  fetch_release <- function(release) {
    read_external_source(
      "npatlas",
      path = paste0("https://example.org/", release, ".tsv"),
      cache_dir = cache_d,
      fetcher = function(url, destfile, ...) {
        id <- sub(".tsv", "", basename(url), fixed = TRUE)
        writeLines(
          c(
            "npaid\tcompound_inchikey",
            paste0(id, "\tBSYNRYMUTXBXSQ-UHFFFAOYSA-N")
          ),
          destfile
        )
        list(status_code = 200L, headers = list(), path = destfile)
      }
    )$id
  }
  expect_identical(fetch_release("NPA000001"), "NPA000001")
  expect_identical(fetch_release("NPA000002"), "NPA000002")
})
