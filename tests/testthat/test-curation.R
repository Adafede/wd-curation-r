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
      "WQZGKKKJIJFFOK-GASJEMHNSA-N"
    ),
    statement_key = c(
      "BSYNRYMUTXBXSQ-UHFFFAOYSA-N",
      "RYYVLZVUVIJVGH-UHFFFAOYSA-N",
      "ALRYLFIORABRTO-UHFFFAOYSA-N"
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
    mapping_type = c("Q39893449", "Q39893449", "Q39893184"),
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

test_that("formatters, outputs, unreferenced claims, conflict_policy, and S3", {
  chebi_empty <- format_quickstatements(
    data.frame(qid = character(), id = character(), key = character()),
    "chebi"
  )
  expect_identical(
    names(chebi_empty),
    c("qid", "P683", "qal4390", "S11797", "s234")
  )
  expect_equal(nrow(chebi_empty), 0L)

  expect_error(
    format_quickstatements(
      data.frame(qid = "Q42", id = "2244", key = "BADKEY"),
      "pubchem"
    ),
    "Invalid inchikey"
  )
  expect_error(
    format_quickstatements(
      data.frame(qid = "Q42", id = "15660", key = "BADINCHI"),
      "chebi"
    ),
    "Invalid inchi"
  )
  expect_error(
    format_ranker(
      data.frame(qid = "BADQID", external_id = "2244"),
      "pubchem"
    ),
    "Invalid Wikidata QID"
  )
  expect_error(
    write_curation_outputs(list()),
    "wd_curation_plan"
  )

  k1 <- "BSYNRYMUTXBXSQ-UHFFFAOYSA-N"
  k2 <- "RYYVLZVUVIJVGH-UHFFFAOYSA-N"
  k3 <- "ZKHQWZAMYRWXGA-KQYNXXCUSA-N"
  k4 <- "WQZGKKKJIJFFOK-GASJEMHNSA-N"

  ext <- data.frame(
    id = c("2244", "2519", "5957"),
    key = c(k1, k2, k3),
    stringsAsFactors = FALSE
  )
  claims <- data.frame(
    structure = c("Q10", "Q20", "Q30"),
    external_id = c("9999", "8888", "7777"),
    key = c(k1, k2, k4),
    statement_key = c(k1, NA_character_, ""),
    stringsAsFactors = FALSE
  )
  structs <- data.frame(
    structure = c("Q10", "Q21", "Q22", "Q40"),
    key = c(k1, k2, k2, k3),
    stringsAsFactors = FALSE
  )

  rep_plan <- plan_curation(
    ext,
    claims,
    structs,
    "pubchem",
    match_mode = "pair",
    conflict_policy = "report"
  )
  expect_identical(rep_plan$summary$n_unreferenced_claims, 2L)
  expect_identical(rep_plan$summary$n_excluded_additions, 0L)
  expect_identical(rep_plan$additions$qid, c("Q10", "Q21", "Q22", "Q40"))

  exc_plan <- plan_curation(
    ext,
    claims,
    structs,
    "pubchem",
    match_mode = "pair",
    conflict_policy = "exclude"
  )
  expect_identical(exc_plan$conflict_policy, "exclude")
  expect_identical(exc_plan$summary$n_unreferenced_claims, 2L)
  expect_identical(exc_plan$summary$n_excluded_additions, 3L)
  expect_identical(exc_plan$additions$qid, "Q40")
  expect_identical(exc_plan$quickstatements$qid, "Q40")
  expect_true("existing_different_id" %in% exc_plan$conflicts$conflict_type)
  expect_true(
    "ambiguous_key_multiple_qids" %in% exc_plan$conflicts$conflict_type
  )

  expect_output(
    do.call("print", list(exc_plan)),
    "excluded by conflict_policy"
  )
  sm <- summary(exc_plan)
  expect_s3_class(sm, "summary.wd_curation_plan")
  expect_identical(sm$conflict_breakdown$existing_different_id, 1L)
  expect_identical(sm$conflict_breakdown$ambiguous_key_multiple_qids, 2L)
  expect_output(do.call("print", list(sm)), "Conflict breakdown:")

  empty_plan <- plan_curation(
    data.frame(id = character(), key = character()),
    data.frame(
      structure = character(),
      external_id = character(),
      key = character(),
      statement_key = character()
    ),
    data.frame(structure = character(), key = character()),
    "pubchem"
  )
  expect_output(do.call("print", list(empty_plan)), "<wd_curation_plan:")
  empty_sm <- summary(empty_plan)
  expect_equal(length(empty_sm$conflict_breakdown), 0L)
  expect_output(do.call("print", list(empty_sm)), "Conflicts\\s+: 0")

  out_dir <- tempfile("wd_skip_")
  on.exit(unlink(out_dir, recursive = TRUE), add = TRUE)
  empty_written <- write_curation_outputs(
    empty_plan,
    qs_path = file.path(out_dir, "a", "qs.csv"),
    ranks_path = file.path(out_dir, "b", "ranks.csv"),
    conflicts_path = file.path(out_dir, "c", "conf.csv")
  )
  expect_identical(empty_written$qs, character())
  expect_identical(empty_written$ranks, character())
  expect_identical(empty_written$conflicts, character())
  expect_false(dir.exists(out_dir))

  written_rc <- write_curation_outputs(
    rep_plan,
    ranks_path = file.path(out_dir, "r", "ranks.csv"),
    conflicts_path = file.path(out_dir, "c", "conf.csv")
  )
  expect_identical(written_rc$ranks, character())
  expect_true(file.exists(written_rc$conflicts))

  dep_only_plan <- plan_curation(
    data.frame(id = character(), key = character()),
    data.frame(
      structure = "Q99",
      external_id = "111",
      key = k1,
      statement_key = k2,
      stringsAsFactors = FALSE
    ),
    data.frame(structure = character(), key = character()),
    "pubchem"
  )
  written_r <- write_curation_outputs(
    dep_only_plan,
    ranks_path = file.path(out_dir, "r2", "ranks.csv")
  )
  expect_true(file.exists(written_r$ranks))
})

test_that("plan_curation scales to 50k rows and matches naive reference", {
  old_threads <- data.table::setDTthreads(1L)
  on.exit(data.table::setDTthreads(old_threads), add = TRUE)

  make_keys <- function(idx) {
    idx0 <- idx - 1L
    c1 <- LETTERS[(idx0 %/% 17576L) %% 26L + 1L]
    c2 <- LETTERS[(idx0 %/% 676L) %% 26L + 1L]
    c3 <- LETTERS[(idx0 %/% 26L) %% 26L + 1L]
    c4 <- LETTERS[idx0 %% 26L + 1L]
    paste0("WD", c1, c2, c3, c4, "AAAAAAAA-UHFFFAOYSA-N")
  }

  n_items <- 50000L
  keys <- make_keys(seq_len(n_items))
  qids <- paste0("Q", seq_len(n_items))

  structs <- data.frame(
    structure = c(qids, "Q50001"),
    key = c(keys, keys[40001L]),
    stringsAsFactors = FALSE
  )
  ext <- data.frame(
    id = as.character(seq_len(n_items)),
    key = keys,
    stringsAsFactors = FALSE
  )
  claims <- data.frame(
    structure = qids[1:20000],
    external_id = c(
      as.character(1:15000),
      as.character(90001:92000),
      as.character(80001:83000)
    ),
    key = keys[1:20000],
    statement_key = c(
      keys[1:15000],
      keys[48001:50000],
      rep("", 3000L)
    ),
    stringsAsFactors = FALSE
  )

  t0 <- proc.time()
  plan <- plan_curation(ext, claims, structs, "pubchem", match_mode = "key")
  dt <- proc.time() - t0
  cpu_time <- unname(dt["user.self"] + dt["sys.self"])
  expect_lt(cpu_time, 1.0)
  expect_identical(plan$summary$n_unreferenced_claims, 3000L)

  # Naive composite-string reference verification
  has_sk <- nzchar(claims$statement_key)
  sk_pairs <- paste(claims$structure, claims$key, sep = "\r")
  st_pairs <- paste(claims$structure, claims$statement_key, sep = "\r")
  ref_valid <- claims[has_sk & (st_pairs %in% sk_pairs), , drop = FALSE]

  ref_dep <- claims[has_sk & !(st_pairs %in% sk_pairs), , drop = FALSE]
  ref_dep <- ref_dep[order(ref_dep$structure, ref_dep$external_id), ]

  ref_cand <- ext[!(ext$key %in% ref_valid$key), , drop = FALSE]
  m <- merge(ref_cand, structs, by = "key", all = FALSE)
  ref_add <- data.frame(
    qid = m$structure,
    id = m$id,
    key = m$key,
    stringsAsFactors = FALSE
  )
  ref_add <- ref_add[order(ref_add$qid, ref_add$id, ref_add$key), ]

  expect_identical(plan$additions$qid, ref_add$qid)
  expect_identical(plan$additions$id, ref_add$id)
  expect_identical(plan$additions$key, ref_add$key)
  expect_identical(plan$deprecations$qid, ref_dep$structure)
  expect_identical(plan$deprecations$external_id, ref_dep$external_id)
  expect_true("ambiguous_key_multiple_qids" %in% plan$conflicts$conflict_type)
  expect_true("deprecated_statement_mismatch" %in% plan$conflicts$conflict_type)
})

test_that("Ranker cannot deprecate a supported ID via a second reference", {
  key <- "BSYNRYMUTXBXSQ-UHFFFAOYSA-N"
  other <- "RYYVLZVUVIJVGH-UHFFFAOYSA-N"
  claims <- data.frame(
    structure = c("Q18216", "Q18216", "Q18216", "Q10"),
    external_id = c("2244", "2244", "9999", "2244"),
    key = key,
    statement_key = c(other, key, other, other)
  )
  plan <- plan_curation(
    data.frame(id = "2244", key = key),
    claims,
    data.frame(structure = "Q18216", key = key),
    "pubchem"
  )
  expect_equal(nrow(plan$additions), 0L)
  expect_identical(
    plan$ranker$ranker,
    c(
      'Q10|P662|"2244"|R-|P2241|Q25895909',
      'Q18216|P662|"9999"|R-|P2241|Q25895909'
    )
  )
})

test_that("only comparable structure keys can justify a deprecation", {
  # The same molecule written as a non-standard and as a standard key.
  inchi <- "C5H9NO3/c6-4(3-7)1-2-5(8)9/h3-4H,1-2,6H2,(H,8,9)"
  none <- data.frame(id = character(), key = character())
  chebi <- plan_curation(
    none,
    data.frame(
      structure = c("Q1", "Q2", "Q3"),
      external_id = "57501",
      key = c(paste0("InChI=1/", inchi), "garbage", "InChI=1S/CH4/h1H4"),
      statement_key = paste0("InChI=1S/", inchi)
    ),
    data.frame(structure = character(), key = character()),
    "chebi"
  )
  expect_identical(chebi$deprecations$qid, "Q3")

  hmdb <- plan_curation(
    none,
    data.frame(
      structure = c("Q1", "Q2"),
      external_id = "HMDB0249350",
      key = c("DTGKSKDOIYIVQL-IUNFSSIHNA-N", "BSYNRYMUTXBXSQ-UHFFFAOYSA-N"),
      statement_key = "DTGKSKDOIYIVQL-UHFFFAOYSA-N"
    ),
    data.frame(structure = character(), key = character()),
    "hmdb"
  )
  expect_identical(hmdb$deprecations$qid, "Q2")
})

test_that("an ID confirmed by the source is not deprecated for an old ref", {
  key <- "BSYNRYMUTXBXSQ-UHFFFAOYSA-N"
  plan <- plan_curation(
    data.frame(id = "2244", key = key),
    data.frame(
      structure = "Q18216",
      external_id = "2244",
      key = key,
      statement_key = "RYYVLZVUVIJVGH-UHFFFAOYSA-N"
    ),
    data.frame(structure = "Q18216", key = key),
    "pubchem"
  )
  expect_identical(plan$additions$id, "2244")
  expect_equal(nrow(plan$deprecations), 0L)
})

test_that("deprecated statements are neither re-deprecated nor re-added", {
  key <- "BSYNRYMUTXBXSQ-UHFFFAOYSA-N"
  other <- "RYYVLZVUVIJVGH-UHFFFAOYSA-N"
  plan <- plan_curation(
    data.frame(id = c("2244", "2519"), key = key),
    data.frame(
      structure = c("Q1", "Q2"),
      external_id = c("2244", "9999"),
      key = key,
      statement_key = c(key, other),
      rank = "http://wikiba.se/ontology#DeprecatedRank"
    ),
    data.frame(structure = "Q1", key = key),
    "pubchem"
  )
  expect_equal(nrow(plan$ranker), 0L)
  expect_identical(plan$additions$id, "2519")
  expect_identical(plan$conflicts$conflict_type, "existing_rejected_id")
  expect_identical(plan$conflicts$external_id, "2244")
})

test_that("a curated inexact ChEBI match is not overwritten as exact", {
  key <- "InChI=1S/CH4/h1H4"
  plan <- plan_curation(
    data.frame(id = "16183", key = key),
    data.frame(
      structure = "Q37129",
      external_id = "16183",
      key = key,
      statement_key = "",
      mapping_type = "Q39893184"
    ),
    data.frame(structure = "Q37129", key = key),
    "chebi"
  )
  expect_equal(nrow(plan$additions), 0L)
  expect_identical(plan$conflicts$conflict_type, "existing_rejected_id")
})

test_that("a claim covers only the structure key in its own reference", {
  keys <- c("BSYNRYMUTXBXSQ-UHFFFAOYSA-N", "RYYVLZVUVIJVGH-UHFFFAOYSA-N")
  claims <- data.frame(
    structure = "Q1",
    external_id = "2244",
    key = keys,
    statement_key = keys[1L]
  )
  for (mode in c("key", "pair")) {
    plan <- plan_curation(
      data.frame(id = "2244", key = keys),
      claims,
      data.frame(structure = "Q1", key = keys),
      "pubchem",
      match_mode = mode
    )
    expect_identical(plan$additions$key, keys[2L], info = mode)
  }
})

test_that("several new IDs for one item are reported and excludable", {
  key <- "BSYNRYMUTXBXSQ-UHFFFAOYSA-N"
  plan <- function(policy) {
    plan_curation(
      data.frame(id = c("1", "2"), key = key),
      data.frame(
        structure = character(),
        external_id = character(),
        key = character(),
        statement_key = character()
      ),
      data.frame(structure = "Q1", key = key),
      "pubchem",
      conflict_policy = policy
    )
  }
  expect_identical(
    plan("report")$conflicts$conflict_type,
    rep("multiple_new_ids", 2L)
  )
  expect_equal(nrow(plan("exclude")$additions), 0L)
})

test_that("plan_curation never deprecates IDs unsafe for Ranker commands", {
  item_key <- "RYYVLZVUVIJVGH-UHFFFAOYSA-N"
  plan_for <- function(ids) {
    plan_curation(
      data.frame(id = "2244", key = "BSYNRYMUTXBXSQ-UHFFFAOYSA-N"),
      data.frame(
        structure = "Q60235",
        external_id = ids,
        key = item_key,
        statement_key = "BSYNRYMUTXBXSQ-UHFFFAOYSA-N"
      ),
      data.frame(structure = "Q60235", key = item_key),
      "pubchem"
    )
  }

  unsafe <- c("88|88", '88"88', "88\t88")
  expect_identical(nrow(plan_for(unsafe)$ranker), 0L)
  expect_identical(
    plan_for(c("8888", unsafe))$ranker$ranker,
    'Q60235|P662|"8888"|R-|P2241|Q25895909'
  )
})
