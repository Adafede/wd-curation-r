test_that("strip_wikidata_prefix handles http/https and preserves NAs", {
  inp <- c(
    "http://www.wikidata.org/entity/Q42",
    "https://www.wikidata.org/entity/Q18216",
    "Q1",
    NA_character_,
    ""
  )
  expect_identical(
    strip_wikidata_prefix(inp),
    c("Q42", "Q18216", "Q1", NA_character_, "")
  )
  expect_identical(strip_wikidata_prefix(character()), character())
  expect_error(strip_wikidata_prefix(123), "character vector")
})

test_that("validate_qid enforces Wikidata QID format", {
  expect_identical(
    validate_qid(c("Q1", "Q42", "Q0", "P662", "q42", "Q42 ", NA, "")),
    c(TRUE, TRUE, FALSE, FALSE, FALSE, FALSE, FALSE, FALSE)
  )
  expect_identical(validate_qid(character()), logical())
  expect_error(validate_qid(1:3), "character vector")
})

test_that("validate_inchikey enforces standard 27-char InChIKey format", {
  expect_identical(
    validate_inchikey(c(
      "BSYNRYMUTXBXSQ-UHFFFAOYSA-N",
      "RYYVLZVUVIJVGH-UHFFFAOYSA-N",
      "BSYNRYMUTXBXSQ-UHFFFAOYSA-n",
      "BSYNRYMUTXBXSQ-UHFFFAOYS-N",
      "InChIKey=BSYNRYMUTXBXSQ-UHFFFAOYSA-N",
      NA_character_,
      ""
    )),
    c(TRUE, TRUE, FALSE, FALSE, FALSE, FALSE, FALSE)
  )
  expect_error(validate_inchikey(TRUE), "character vector")
})

test_that("validate_inchi enforces InChI prefix and rejects unsafe chars", {
  expect_identical(
    validate_inchi(c(
      "InChI=1S/CH4/h1H4",
      "InChI=1/C2H6O/c1-2-3/h3H,2H2,1H3",
      "CH4",
      "InChI=1S/CH4 /h1H4",
      'InChI=1S/CH4"bad',
      NA_character_,
      ""
    )),
    c(TRUE, TRUE, FALSE, FALSE, FALSE, FALSE, FALSE)
  )
  expect_error(validate_inchi(NULL), "character vector")
})

test_that("validate_external_id validates all 9 database formats", {
  cases <- list(
    chebi = list(
      good = c("15660", "1", "184942"),
      bad = c("0", "CHEBI:15660", "15a", NA, "")
    ),
    drugbank = list(
      good = c("DB00945", "DBSALT000001", "DBCAT000012"),
      bad = c("DB1234", "DB009456", "DBSALT00001", "db00945", NA, "")
    ),
    dsstox = list(
      good = c("DTXSID6087048", "DTXSID60870483", "DTXSID123456789"),
      bad = c("DTXSID123456", "DTXSID1234567890", "DTXCID6087048", NA, "")
    ),
    hmdb = list(
      good = c("HMDB00001", "HMDB0000122"),
      bad = c("HMDB1234", "HMDB00001223", "hmdb00001", NA, "")
    ),
    npatlas = list(
      good = c("NPA021207", "NPA0000001"),
      bad = c("NPA12345", "NP021207", NA, "")
    ),
    pubchem = list(
      good = c("1", "2244", "139584347"),
      bad = c("0", "CID2244", "-1", "2244\nQ1", NA, "")
    ),
    surechembl = list(
      good = c("31746201", "1"),
      bad = c("0", "SCHEMBL31746201", "31|74", NA, "")
    ),
    swisslipids = list(
      good = c("SLM:000000001", "SLM:000397843"),
      bad = c("SLM000000001", "SLM:12345", "SLM:0000000001", NA, "")
    ),
    unii = list(
      good = c("Y5J85TQB5Y", "772VH9VF2D"),
      bad = c("Y5J85TQB5", "Y5J85TQB5YX", "y5j85tqb5y", "Y5J85-QB5Y", NA, "")
    )
  )

  for (db in names(cases)) {
    expect_true(all(validate_external_id(cases[[db]]$good, db)), info = db)
    expect_false(any(validate_external_id(cases[[db]]$bad, db)), info = db)
  }

  expect_identical(
    validate_external_id(c("X1", "Y1"), "pubchem", regex = "^X[0-9]$"),
    c(TRUE, FALSE)
  )
  expect_error(validate_external_id(123, "pubchem"), "character vector")
  expect_error(validate_external_id("1", "nope"), "Unsupported database")
})

test_that("internal assertion helpers validate logicals and data frames", {
  expect_error(
    query_sparql("SELECT * WHERE {}", remove_url = NA),
    "single non-missing logical"
  )
  expect_error(
    query_sparql("SELECT * WHERE {}", post = "yes"),
    "single non-missing logical"
  )
  expect_error(
    format_quickstatements(list(qid = "Q1"), "pubchem"),
    "data.frame or data.table"
  )
  expect_error(
    format_quickstatements(data.frame(qid = "Q1"), "pubchem"),
    "missing required column"
  )
})

test_that("a trailing newline cannot split an exported record", {
  expect_false(validate_qid("Q42\n"))
  expect_false(validate_inchikey("BSYNRYMUTXBXSQ-UHFFFAOYSA-N\n"))
  expect_false(validate_inchi("InChI=1S/CH4/h1H4\n"))
  expect_false(validate_external_id("2244\n", "pubchem"))
  deps <- data.frame(qid = "Q42", external_id = "2244")
  expect_error(format_ranker(deps, "pubchem", "Q1\n"), "reason_qid")
  deps$qid <- "Q42\n"
  expect_error(format_ranker(deps, "pubchem"), "QID")
})
