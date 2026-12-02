test_that("plan_curation generates QuickStatements, Ranker, and conflicts", {
  ext <- data.frame(
    id = c("2244", "2519", "9999", "bad_id", "2244"),
    key = c(
      "BSYNRYMUTXBXSQ-UHFFFAOYSA-N",
      "RYYVLZVUVIJVGH-UHFFFAOYSA-N",
      "ZKHQWZAMYRWXGA-KQYNXXCUSA-N",
      "BSYNRYMUTXBXSQ-UHFFFAOYSA-N",
      "BSYNRYMUTXBXSQ-UHFFFAOYSA-N"
    ),
    stringsAsFactors = FALSE
  )
  claims <- data.frame(
    structure = c(
      "http://www.wikidata.org/entity/Q18216",
      "http://www.wikidata.org/entity/Q60235",
      "http://www.wikidata.org/entity/Q100"
    ),
    external_id = c("2244", "8888", "7777"),
    key = c(
      "BSYNRYMUTXBXSQ-UHFFFAOYSA-N",
      "RYYVLZVUVIJVGH-UHFFFAOYSA-N",
      "AAAAAAAAAAAAAAAAAAAAAAAAAA"
    ),
    statement_key = c(
      "BSYNRYMUTXBXSQ-UHFFFAOYSA-N",
      "RYYVLZVUVIJVGH-UHFFFAOYSA-N",
      "BBBBBBBBBBBBBBBBBBBBBBBBBB"
    ),
    stringsAsFactors = FALSE
  )
  structs <- data.frame(
    structure = c(
      "http://www.wikidata.org/entity/Q18216",
      "http://www.wikidata.org/entity/Q60235",
      "http://www.wikidata.org/entity/Q200",
      "http://www.wikidata.org/entity/Q201"
    ),
    key = c(
      "BSYNRYMUTXBXSQ-UHFFFAOYSA-N",
      "RYYVLZVUVIJVGH-UHFFFAOYSA-N",
      "ZKHQWZAMYRWXGA-KQYNXXCUSA-N",
      "ZKHQWZAMYRWXGA-KQYNXXCUSA-N"
    ),
    stringsAsFactors = FALSE
  )

  plan <- plan_curation(ext, claims, structs, "pubchem", match_mode = "key")
  expect_s3_class(plan, "wd_curation_plan")
  expect_identical(plan$summary$n_external_invalid, 1L)
  expect_identical(plan$invalid_external$reason, "invalid_external_id")

  expect_identical(plan$additions$qid, c("Q200", "Q201"))
  expect_identical(plan$additions$id, c("9999", "9999"))
  expect_identical(
    names(plan$quickstatements),
    c("qid", "P662", "S11797", "s235")
  )
  expect_identical(plan$quickstatements$P662, c('"""9999"""', '"""9999"""'))

  expect_identical(plan$deprecations$qid, "Q100")
  expect_identical(
    plan$ranker$ranker,
    'Q100|P662|"7777"|R-|P2241|Q25895909'
  )

  expect_true("ambiguous_key_multiple_qids" %in% plan$conflicts$conflict_type)
  expect_true("deprecated_statement_mismatch" %in% plan$conflicts$conflict_type)

  plan_pair <- plan_curation(
    ext,
    claims,
    structs,
    "pubchem",
    match_mode = "pair"
  )
  expect_true("Q60235" %in% plan_pair$additions$qid)
  expect_true("existing_different_id" %in% plan_pair$conflicts$conflict_type)
})

test_that("plan_curation handles ChEBI InChI, qualifier, and close matches", {
  ext <- data.frame(
    id = c("15660", "17992"),
    key = c("InChI=1S/CH4/h1H4", "InChI=1S/C2H6/c1-2/h1-2H3"),
    stringsAsFactors = FALSE
  )
  claims <- data.frame(
    structure = c("Q10", "Q11", "Q12"),
    external_id = c("15660", "999", "888"),
    key = c("InChI=1S/CH4/h1H4", "InChI=1S/CH4/h1H4", "InChI=1S/CH4/h1H4"),
    statement_key = c(
      "InChI=1S/CH4/h1H4",
      "InChI=1S/OLD/h1H",
      "InChI=1S/CLOSE/h1H"
    ),
    mapping_type = c("Q39893449", "Q39893449", "Q39893175"),
    stringsAsFactors = FALSE
  )
  structs <- data.frame(
    structure = c("Q10", "Q20"),
    key = c("InChI=1S/CH4/h1H4", "InChI=1S/C2H6/c1-2/h1-2H3"),
    stringsAsFactors = FALSE
  )

  plan <- plan_curation(ext, claims, structs, "chebi")
  expect_identical(
    names(plan$quickstatements),
    c("qid", "P683", "qal4390", "S11797", "s234")
  )
  expect_identical(plan$quickstatements$qid, "Q20")
  expect_identical(plan$quickstatements$qal4390, "Q39893449")
  expect_identical(plan$quickstatements$S11797, "Q203250")
  expect_identical(plan$deprecations$qid, "Q11")
})

test_that("plan_curation supports multi-key items and empty inputs", {
  claims <- data.frame(
    structure = c("Q50", "Q50"),
    external_id = c("DB00945", "DB00945"),
    key = c("BSYNRYMUTXBXSQ-UHFFFAOYSA-N", "RYYVLZVUVIJVGH-UHFFFAOYSA-N"),
    statement_key = c(
      "RYYVLZVUVIJVGH-UHFFFAOYSA-N",
      "RYYVLZVUVIJVGH-UHFFFAOYSA-N"
    ),
    stringsAsFactors = FALSE
  )
  ext <- data.frame(
    id = "DB00945",
    key = "BSYNRYMUTXBXSQ-UHFFFAOYSA-N",
    stringsAsFactors = FALSE
  )
  structs <- data.frame(
    structure = "Q50",
    key = "BSYNRYMUTXBXSQ-UHFFFAOYSA-N",
    stringsAsFactors = FALSE
  )
  plan <- plan_curation(ext, claims, structs, "drugbank")
  expect_equal(nrow(plan$deprecations), 0L)

  empty_plan <- plan_curation(
    data.frame(id = character(), key = character()),
    data.frame(
      structure = character(),
      external_id = character(),
      key = character(),
      statement_key = character()
    ),
    data.frame(structure = character(), key = character()),
    "unii"
  )
  expect_equal(nrow(empty_plan$quickstatements), 0L)
  expect_equal(nrow(empty_plan$ranker), 0L)
  expect_equal(nrow(empty_plan$conflicts), 0L)
})

test_that("formatters reject invalid or unsafe QuickStatements/Ranker values", {
  expect_error(
    format_quickstatements(
      data.frame(qid = "bad", id = "2244", key = "BSYNRYMUTXBXSQ-UHFFFAOYSA-N"),
      "pubchem"
    ),
    "Invalid Wikidata QID"
  )
  expect_error(
    format_quickstatements(
      data.frame(
        qid = "Q42",
        id = '2244"',
        key = "BSYNRYMUTXBXSQ-UHFFFAOYSA-N"
      ),
      "pubchem"
    ),
    "Invalid PubChem identifier"
  )
  expect_error(
    format_ranker(
      data.frame(qid = "Q42", external_id = "2244|bad"),
      "pubchem"
    ),
    "unsafe"
  )
  expect_error(
    format_ranker(
      data.frame(qid = "Q42", external_id = "2244"),
      "pubchem",
      reason_qid = "bad"
    ),
    "Invalid `reason_qid`"
  )
})

test_that("write_curation_outputs batches QuickStatements and skips empties", {
  ext <- data.frame(
    id = c("2244", "2519", "5957"),
    key = c(
      "BSYNRYMUTXBXSQ-UHFFFAOYSA-N",
      "RYYVLZVUVIJVGH-UHFFFAOYSA-N",
      "ZKHQWZAMYRWXGA-KQYNXXCUSA-N"
    ),
    stringsAsFactors = FALSE
  )
  claims <- data.frame(
    structure = "Q999",
    external_id = "111",
    key = "BSYNRYMUTXBXSQ-UHFFFAOYSA-N",
    statement_key = "RYYVLZVUVIJVGH-UHFFFAOYSA-N",
    stringsAsFactors = FALSE
  )
  structs <- data.frame(
    structure = c("Q10", "Q20", "Q30"),
    key = ext$key,
    stringsAsFactors = FALSE
  )
  plan <- plan_curation(ext, claims, structs, "pubchem")

  out_dir <- tempfile("wd_out_")
  on.exit(unlink(out_dir, recursive = TRUE), add = TRUE)
  qs_file <- file.path(out_dir, "pubchem_ids.csv")
  ranks_file <- file.path(out_dir, "pubchem_ranks.csv")
  conf_file <- file.path(out_dir, "pubchem_conflicts.csv")

  written <- write_curation_outputs(
    plan,
    qs_path = qs_file,
    ranks_path = ranks_file,
    conflicts_path = conf_file,
    batch_size = 2L
  )
  expect_equal(length(written$qs), 2L)
  expect_true(all(file.exists(written$qs)))
  expect_true(file.exists(written$ranks))
  expect_true(file.exists(written$conflicts))
})

test_that("plan_curation handles all remaining databases and regressions", {
  key_ok <- "BSYNRYMUTXBXSQ-UHFFFAOYSA-N"
  key_other <- "RYYVLZVUVIJVGH-UHFFFAOYSA-N"
  key_old <- "ZKHQWZAMYRWXGA-KQYNXXCUSA-N"

  samples <- list(
    hmdb = list(id = "HMDB0000122", prop = "P2057"),
    unii = list(id = "Y5J85TQB5Y", prop = "P652"),
    surechembl = list(id = "31746201", prop = "P2877"),
    dsstox = list(id = "DTXSID60870483", prop = "P3117"),
    npatlas = list(id = "NPA021207", prop = "P7746"),
    swisslipids = list(id = "SLM:000000001", prop = "P8691")
  )

  for (db in names(samples)) {
    ext <- data.frame(
      id = samples[[db]]$id,
      key = key_ok,
      stringsAsFactors = FALSE
    )
    claims <- data.frame(
      structure = c("Q10", "Q20"),
      external_id = c(samples[[db]]$id, "OLD_ID_1"),
      key = c(key_other, key_other),
      statement_key = c(key_other, key_old),
      stringsAsFactors = FALSE
    )
    structs <- data.frame(
      structure = c("Q10", "Q30"),
      key = c(key_other, key_ok),
      stringsAsFactors = FALSE
    )

    plan <- plan_curation(ext, claims, structs, db)
    expect_identical(plan$additions$qid, "Q30", info = db)
    expect_identical(
      names(plan$quickstatements),
      c("qid", samples[[db]]$prop, "S11797", "s235"),
      info = db
    )
    expect_identical(plan$deprecations$qid, "Q20", info = db)
    expect_identical(
      plan$ranker$ranker,
      paste0("Q20|", samples[[db]]$prop, '|"OLD_ID_1"|R-|P2241|Q25895909'),
      info = db
    )
  }
})
