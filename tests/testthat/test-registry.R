test_that("wd_database_registry covers all 9 supported databases", {
  reg <- wd_database_registry()
  expect_s3_class(reg, "data.frame")
  expect_equal(nrow(reg), 9L)

  expected_dbs <- c(
    "chebi",
    "drugbank",
    "dsstox",
    "hmdb",
    "npatlas",
    "pubchem",
    "surechembl",
    "swisslipids",
    "unii"
  )
  expect_setequal(reg$database, expected_dbs)

  required_cols <- c(
    "database",
    "label",
    "property",
    "match_type",
    "match_property",
    "match_ref_col",
    "ref_source_qid",
    "qualifier_col",
    "qualifier_value",
    "filter_mapping_type",
    "id_regex",
    "source_url",
    "source_format",
    "default_qs_path",
    "default_ranks_path",
    "batch_size"
  )
  expect_true(all(required_cols %in% names(reg)))
  expect_true(all(grepl("^P[1-9][0-9]*$", reg$property)))
  expect_true(all(reg$match_type %in% c("inchi", "inchikey")))
  expect_true(all(validate_qid(reg$ref_source_qid)))
  expect_false(anyDuplicated(reg$property) > 0L)
})

test_that("wd_database_spec resolves case-insensitively and errors cleanly", {
  spec <- wd_database_spec("  PubChem ")
  expect_identical(spec$database, "pubchem")
  expect_identical(spec$property, "P662")
  expect_identical(spec$match_property, "P235")

  chebi <- wd_database_spec("CHEBI")
  expect_identical(chebi$property, "P683")
  expect_identical(chebi$match_type, "inchi")
  expect_true(isTRUE(chebi$filter_mapping_type))

  expect_error(wd_database_spec("unknown_db"), "Unsupported database")
  expect_error(wd_database_spec(""), "must not be empty")
  expect_error(wd_database_spec(NA_character_), "single non-missing")
  expect_error(wd_database_spec(c("pubchem", "hmdb")), "single non-missing")
})
