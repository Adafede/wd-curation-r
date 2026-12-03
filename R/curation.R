#' Format QuickStatements 3.0 CSV Rows for Identifier Additions
#'
#' Validates all QIDs, external IDs, and structure keys, then formats addition
#' rows into QuickStatements 3.0 CSV columns. Rejects malformed identifiers or
#' unsafe QuickStatements characters (`"`, `|`, tabs, newlines).
#'
#' @param additions Data frame or `data.table` containing columns `qid`, `id`,
#'   and `key`.
#' @param database Character(1). Supported database key.
#'
#' @return A `data.table` formatted for QuickStatements 3.0 CSV import.
#' @export
#'
#' @examples
#' adds <- data.frame(
#'   qid = "Q42",
#'   id = "2244",
#'   key = "BSYNRYMUTXBXSQ-UHFFFAOYSA-N"
#' )
#' format_quickstatements(adds, "pubchem")
format_quickstatements <- function(additions, database) {
  spec <- wd_database_spec(database)
  .assert_data_frame_cols(additions, c("qid", "id", "key"), "additions")

  dt <- data.table::as.data.table(additions)
  has_qual <- !is.na(spec$qualifier_col) && nzchar(spec$qualifier_col)

  if (nrow(dt) == 0L) {
    out <- data.table::data.table(qid = character())
    data.table::set(out, j = spec$property, value = character())
    if (has_qual) {
      data.table::set(out, j = spec$qualifier_col, value = character())
    }
    data.table::set(out, j = "S11797", value = character())
    data.table::set(out, j = spec$match_ref_col, value = character())
    return(out)
  }

  qids <- as.character(dt[["qid"]])
  ids <- as.character(dt[["id"]])
  keys <- as.character(dt[["key"]])

  bad_qid <- !validate_qid(qids)
  if (any(bad_qid)) {
    bad_sample <- qids[bad_qid][seq_len(min(sum(bad_qid), 3L))]
    stop(
      "Invalid Wikidata QID(s) in additions: ",
      paste(bad_sample, collapse = ", "),
      call. = FALSE
    )
  }

  bad_id <- !validate_external_id(ids, database) | .has_unsafe_qs_chars(ids)
  if (any(bad_id)) {
    bad_sample <- ids[bad_id][seq_len(min(sum(bad_id), 3L))]
    stop(
      "Invalid ",
      spec$label,
      " identifier(s) for QuickStatements: ",
      paste(bad_sample, collapse = ", "),
      call. = FALSE
    )
  }

  key_valid <- if (identical(spec$match_type, "inchi")) {
    validate_inchi(keys)
  } else {
    validate_inchikey(keys)
  }
  bad_key <- !key_valid | .has_unsafe_qs_chars(keys)
  if (any(bad_key)) {
    bad_sample <- keys[bad_key][seq_len(min(sum(bad_key), 3L))]
    stop(
      "Invalid ",
      spec$match_type,
      " value(s) for QuickStatements: ",
      paste(bad_sample, collapse = ", "),
      call. = FALSE
    )
  }

  out <- data.table::data.table(qid = qids)
  data.table::set(out, j = spec$property, value = paste0('"""', ids, '"""'))
  if (has_qual) {
    data.table::set(
      out,
      j = spec$qualifier_col,
      value = rep(spec$qualifier_value, nrow(out))
    )
  }
  data.table::set(
    out,
    j = "S11797",
    value = rep(spec$ref_source_qid, nrow(out))
  )
  data.table::set(
    out,
    j = spec$match_ref_col,
    value = paste0('"""', keys, '"""')
  )
  out
}

#' Format Ranker Commands for Statement Deprecations
#'
#' Validates QIDs, external IDs, and deprecation reason QIDs, then builds
#' pipe-delimited Ranker commands (`qid|P*|"<id>"|R-|P2241|<reason>`).
#'
#' @param deprecations Data frame or `data.table` containing columns `qid` and
#'   `external_id`.
#' @param database Character(1). Supported database key.
#' @param reason_qid Character(1). Wikidata reason QID for `P2241` (default
#'   `"Q25895909"`).
#'
#' @return A `data.table` with character column `ranker`.
#' @export
#'
#' @examples
#' deps <- data.frame(qid = "Q42", external_id = "2244")
#' format_ranker(deps, "pubchem")
format_ranker <- function(deprecations, database, reason_qid = "Q25895909") {
  spec <- wd_database_spec(database)
  .assert_data_frame_cols(
    deprecations,
    c("qid", "external_id"),
    "deprecations"
  )
  .assert_scalar_chr(reason_qid, "reason_qid")
  if (!validate_qid(reason_qid)) {
    stop("Invalid `reason_qid`: ", reason_qid, call. = FALSE)
  }

  dt <- data.table::as.data.table(deprecations)
  if (nrow(dt) == 0L) {
    return(data.table::data.table(ranker = character()))
  }

  qids <- as.character(dt[["qid"]])
  ext_ids <- as.character(dt[["external_id"]])

  if (!all(validate_qid(qids))) {
    stop("Invalid Wikidata QID(s) in deprecations.", call. = FALSE)
  }
  if (any(!nzchar(trimws(ext_ids)) | .has_unsafe_qs_chars(ext_ids))) {
    stop(
      "Invalid or unsafe external identifier(s) in deprecations.",
      call. = FALSE
    )
  }

  cmds <- paste0(
    qids,
    "|",
    spec$property,
    '|"',
    ext_ids,
    '"|R-|P2241|',
    reason_qid
  )
  out <- unique(data.table::data.table(ranker = cmds))
  data.table::setorderv(out, "ranker")
  out
}

.normalize_claims <- function(wd_claims, spec) {
  .assert_data_frame_cols(
    wd_claims,
    c("structure", "external_id", "key", "statement_key"),
    "wd_claims"
  )
  dt <- data.table::as.data.table(wd_claims)
  if (nrow(dt) == 0L) {
    return(.make_dt(
      structure = character(),
      external_id = character(),
      key = character(),
      statement_key = character(),
      mapping_type = character()
    ))
  }
  mapping_val <- if ("mapping_type" %in% names(dt)) {
    strip_wikidata_prefix(as.character(dt[["mapping_type"]]))
  } else {
    rep(NA_character_, nrow(dt))
  }
  out <- .make_dt(
    structure = strip_wikidata_prefix(as.character(dt[["structure"]])),
    external_id = strip_wikidata_prefix(as.character(dt[["external_id"]])),
    key = trimws(as.character(dt[["key"]])),
    statement_key = trimws(as.character(dt[["statement_key"]])),
    mapping_type = trimws(mapping_val)
  )
  out[validate_qid(out[["structure"]])]
}

.normalize_structures <- function(wd_structures, spec) {
  .assert_data_frame_cols(
    wd_structures,
    c("structure", "key"),
    "wd_structures"
  )
  dt <- data.table::as.data.table(wd_structures)
  if (nrow(dt) == 0L) {
    return(.make_dt(structure = character(), key = character()))
  }
  out <- .make_dt(
    structure = strip_wikidata_prefix(as.character(dt[["structure"]])),
    key = trimws(as.character(dt[["key"]]))
  )
  key_ok <- if (identical(spec$match_type, "inchi")) {
    validate_inchi(out[["key"]])
  } else {
    validate_inchikey(out[["key"]])
  }
  unique(out[validate_qid(out[["structure"]]) & key_ok])
}

.split_external_validity <- function(external_data, spec) {
  .assert_data_frame_cols(external_data, c("id", "key"), "external_data")
  dt <- data.table::as.data.table(external_data)
  if (nrow(dt) == 0L) {
    empty_ext <- .make_dt(id = character(), key = character())
    empty_inv <- .make_dt(
      id = character(),
      key = character(),
      reason = character()
    )
    return(list(valid = empty_ext, invalid = empty_inv))
  }

  ids <- trimws(as.character(dt[["id"]]))
  keys <- trimws(as.character(dt[["key"]]))
  id_ok <- validate_external_id(ids, spec$database) & !.has_unsafe_qs_chars(ids)
  key_ok <- if (identical(spec$match_type, "inchi")) {
    validate_inchi(keys)
  } else {
    validate_inchikey(keys)
  }
  key_ok <- key_ok & !.has_unsafe_qs_chars(keys)

  valid_mask <- id_ok & key_ok
  reason <- character(length(ids))
  reason[!id_ok & !key_ok] <- paste0("invalid_id_and_", spec$match_type)
  reason[!id_ok & key_ok] <- "invalid_external_id"
  reason[id_ok & !key_ok] <- paste0("invalid_", spec$match_type)

  valid_dt <- unique(.make_dt(
    id = ids[valid_mask],
    key = keys[valid_mask]
  ))
  invalid_dt <- unique(.make_dt(
    id = ids[!valid_mask],
    key = keys[!valid_mask],
    reason = reason[!valid_mask]
  ))
  list(valid = valid_dt, invalid = invalid_dt)
}

.detect_conflicts <- function(additions, deprecations, claims, spec) {
  empty_conflicts <- .make_dt(
    qid = character(),
    property = character(),
    key = character(),
    external_id = character(),
    existing_id = character(),
    conflict_type = character()
  )
  parts <- list()

  if (nrow(additions) > 0L && nrow(claims) > 0L) {
    claim_pairs <- unique(data.table::data.table(
      qid = claims[["structure"]],
      existing_id = claims[["external_id"]]
    ))
    if (nrow(deprecations) > 0L) {
      claim_pairs <- claim_pairs[
        !deprecations,
        on = c(qid = "qid", existing_id = "external_id")
      ]
    }
    if (nrow(claim_pairs) > 0L) {
      joined <- claim_pairs[
        additions,
        on = "qid",
        nomatch = NULL,
        allow.cartesian = TRUE
      ]
      diff_rows <- joined[joined[["id"]] != joined[["existing_id"]]]
      if (nrow(diff_rows) > 0L) {
        parts[[length(parts) + 1L]] <- .make_dt(
          qid = diff_rows[["qid"]],
          property = spec$property,
          key = diff_rows[["key"]],
          external_id = diff_rows[["id"]],
          existing_id = diff_rows[["existing_id"]],
          conflict_type = "existing_different_id"
        )
      }
    }
  }

  if (nrow(additions) > 0L) {
    key_counts <- unique(additions[, c("qid", "key"), with = FALSE])
    dup_keys <- unique(key_counts[["key"]][duplicated(key_counts[["key"]])])
    if (length(dup_keys) > 0L) {
      ambig <- additions[
        .make_dt(key = dup_keys),
        on = "key",
        nomatch = NULL
      ]
      parts[[length(parts) + 1L]] <- .make_dt(
        qid = ambig[["qid"]],
        property = spec$property,
        key = ambig[["key"]],
        external_id = ambig[["id"]],
        existing_id = NA_character_,
        conflict_type = "ambiguous_key_multiple_qids"
      )
    }
  }

  if (nrow(deprecations) > 0L) {
    parts[[length(parts) + 1L]] <- .make_dt(
      qid = deprecations[["qid"]],
      property = spec$property,
      key = NA_character_,
      external_id = deprecations[["external_id"]],
      existing_id = deprecations[["external_id"]],
      conflict_type = "deprecated_statement_mismatch"
    )
  }

  if (length(parts) == 0L) {
    return(empty_conflicts)
  }
  out <- unique(data.table::rbindlist(parts, use.names = TRUE))
  data.table::setorderv(
    out,
    c("conflict_type", "qid", "external_id"),
    na.last = TRUE
  )
  out
}

.classify_claims <- function(claims, spec) {
  has_stmt_key <- !is.na(claims[["statement_key"]]) &
    nzchar(claims[["statement_key"]])
  n_unreferenced_claims <- sum(!has_stmt_key)
  empty_claims <- claims[0L]

  if (nrow(claims) == 0L || !any(has_stmt_key)) {
    return(list(
      valid_claims = empty_claims,
      deprecated_claims = empty_claims,
      n_unreferenced_claims = n_unreferenced_claims
    ))
  }

  ref_claims <- claims[has_stmt_key]
  struct_keys <- unique(claims[, c("structure", "key"), with = FALSE])
  valid_idx <- ref_claims[
    struct_keys,
    on = c(structure = "structure", statement_key = "key"),
    which = TRUE,
    nomatch = NULL
  ]
  valid_claims <- if (length(valid_idx) > 0L) {
    ref_claims[sort(unique(valid_idx))]
  } else {
    empty_claims
  }

  if (nrow(valid_claims) > 0L) {
    valid_keys <- unique(
      valid_claims[,
        c("structure", "external_id", "statement_key"),
        with = FALSE
      ]
    )
    deprecated_claims <- ref_claims[
      !valid_keys,
      on = c("structure", "external_id", "statement_key")
    ]
  } else {
    deprecated_claims <- ref_claims
  }

  if (isTRUE(spec$filter_mapping_type) && nrow(deprecated_claims) > 0L) {
    mt <- deprecated_claims[["mapping_type"]]
    mt_ok <- is.na(mt) | !nzchar(mt) | mt == "Q39893449"
    deprecated_claims <- deprecated_claims[mt_ok]
  }

  list(
    valid_claims = valid_claims,
    deprecated_claims = deprecated_claims,
    n_unreferenced_claims = n_unreferenced_claims
  )
}

.compute_additions <- function(ext_valid, valid_claims, structs, match_mode) {
  empty_additions <- .make_dt(
    qid = character(),
    id = character(),
    key = character()
  )
  if (nrow(ext_valid) == 0L || nrow(structs) == 0L) {
    return(empty_additions)
  }

  if (nrow(valid_claims) == 0L) {
    cand <- ext_valid
  } else if (identical(match_mode, "key")) {
    vc_keys <- unique(valid_claims[, "key", with = FALSE])
    cand <- ext_valid[!vc_keys, on = "key"]
  } else {
    vc_pairs <- unique(valid_claims[, c("external_id", "key"), with = FALSE])
    cand <- ext_valid[!vc_pairs, on = c(id = "external_id", key = "key")]
  }

  if (nrow(cand) == 0L) {
    return(empty_additions)
  }

  joined <- structs[
    cand,
    on = "key",
    nomatch = NULL,
    allow.cartesian = TRUE
  ]
  if (nrow(joined) == 0L) {
    return(empty_additions)
  }

  data.table::setnames(joined, "structure", "qid")
  data.table::setcolorder(joined, c("qid", "id", "key"))
  data.table::setorderv(joined, c("qid", "id", "key"))
  joined
}

.compute_deprecations <- function(deprecated_claims) {
  empty_deprecations <- data.table::data.table(
    qid = character(),
    external_id = character()
  )
  if (nrow(deprecated_claims) == 0L) {
    return(empty_deprecations)
  }

  dep_ok <- !is.na(deprecated_claims[["external_id"]]) &
    nzchar(trimws(deprecated_claims[["external_id"]])) &
    !.has_unsafe_qs_chars(deprecated_claims[["external_id"]])
  if (!any(dep_ok)) {
    return(empty_deprecations)
  }

  deprecations <- unique(data.table::data.table(
    qid = deprecated_claims[["structure"]][dep_ok],
    external_id = deprecated_claims[["external_id"]][dep_ok]
  ))
  data.table::setorderv(deprecations, c("qid", "external_id"))
  deprecations
}

#' Plan Wikidata Chemical Identifier Additions, Deprecations, and Conflicts
#'
#' Reconciles an external chemical database table against existing Wikidata
#' claims and structure items offline, returning QuickStatements additions,
#' Ranker deprecations, conflict reports, and rejected external rows.
#'
#' @param external_data Data frame or `data.table` with columns `id` and `key`.
#' @param wd_claims Data frame or `data.table` with columns `structure`,
#'   `external_id`, `key`, `statement_key` (and optional `mapping_type`).
#' @param wd_structures Data frame or `data.table` with columns `structure` and
#'   `key`.
#' @param database Character(1). Supported database key.
#' @param match_mode Character(1). `"key"` (default) skips additions when any
#'   valid Wikidata claim exists for the same structure key; `"pair"` skips only
#'   when the exact `(id, key)` pair is already present.
#' @param conflict_policy Character(1). `"report"` (default) emits all planned
#'   additions alongside the `conflicts` table; `"exclude"` withholds additions
#'   involved in `existing_different_id` or `ambiguous_key_multiple_qids`
#'   conflicts while still reporting them.
#'
#' @return An object of class `"wd_curation_plan"` containing `database`,
#'   `property`, `conflict_policy`, `additions`, `deprecations`,
#'   `quickstatements`, `ranker`, `conflicts`, `invalid_external`, and
#'   `summary`.
#' @export
#'
#' @examples
#' ext <- data.frame(id = "2244", key = "BSYNRYMUTXBXSQ-UHFFFAOYSA-N")
#' claims <- data.frame(
#'   structure = character(),
#'   external_id = character(),
#'   key = character(),
#'   statement_key = character()
#' )
#' structs <- data.frame(
#'   structure = "Q18216",
#'   key = "BSYNRYMUTXBXSQ-UHFFFAOYSA-N"
#' )
#' plan_curation(ext, claims, structs, "pubchem")
plan_curation <- function(
  external_data,
  wd_claims,
  wd_structures,
  database,
  match_mode = c("key", "pair"),
  conflict_policy = c("report", "exclude")
) {
  spec <- wd_database_spec(database)
  match_mode <- match.arg(match_mode)
  conflict_policy <- match.arg(conflict_policy)

  ext_split <- .split_external_validity(external_data, spec)
  ext_valid <- ext_split$valid
  claims <- .normalize_claims(wd_claims, spec)
  structs <- .normalize_structures(wd_structures, spec)

  classified <- .classify_claims(claims, spec)
  additions <- .compute_additions(
    ext_valid = ext_valid,
    valid_claims = classified$valid_claims,
    structs = structs,
    match_mode = match_mode
  )
  deprecations <- .compute_deprecations(classified$deprecated_claims)
  conflicts <- .detect_conflicts(
    additions = additions,
    deprecations = deprecations,
    claims = claims,
    spec = spec
  )

  n_excluded_additions <- 0L
  if (
    identical(conflict_policy, "exclude") &&
      nrow(additions) > 0L &&
      nrow(conflicts) > 0L
  ) {
    excl_types <- c("existing_different_id", "ambiguous_key_multiple_qids")
    excl <- unique(conflicts[
      conflicts[["conflict_type"]] %in% excl_types,
      c("qid", "external_id", "key"),
      with = FALSE
    ])
    if (nrow(excl) > 0L) {
      n_before <- nrow(additions)
      additions <- additions[
        !excl,
        on = c(qid = "qid", id = "external_id", key = "key")
      ]
      n_excluded_additions <- n_before - nrow(additions)
    }
  }

  qs <- format_quickstatements(additions, database)
  ranker <- format_ranker(deprecations, database)

  out <- list(
    database = spec$database,
    property = spec$property,
    conflict_policy = conflict_policy,
    additions = additions,
    deprecations = deprecations,
    quickstatements = qs,
    ranker = ranker,
    conflicts = conflicts,
    invalid_external = ext_split$invalid,
    summary = list(
      n_external_valid = nrow(ext_valid),
      n_external_invalid = nrow(ext_split$invalid),
      n_wd_claims = nrow(claims),
      n_unreferenced_claims = classified$n_unreferenced_claims,
      n_wd_structures = nrow(structs),
      n_additions = nrow(additions),
      n_excluded_additions = n_excluded_additions,
      n_deprecations = nrow(deprecations),
      n_conflicts = nrow(conflicts)
    )
  )
  class(out) <- "wd_curation_plan"
  out
}

.format_curation_plan <- function(x) {
  s <- x$summary
  unreferenced <- if (!is.null(s$n_unreferenced_claims)) {
    s$n_unreferenced_claims
  } else {
    0L
  }
  excluded <- if (!is.null(s$n_excluded_additions)) {
    s$n_excluded_additions
  } else {
    0L
  }
  policy <- if (!is.null(x$conflict_policy)) {
    x$conflict_policy
  } else {
    "report"
  }
  add_line <- sprintf(
    "  Additions       : %s",
    format(s$n_additions, big.mark = ",")
  )
  if (excluded > 0L) {
    add_line <- paste0(
      add_line,
      sprintf(
        " (%s excluded by conflict_policy)",
        format(excluded, big.mark = ",")
      )
    )
  }
  c(
    sprintf("<wd_curation_plan: %s (%s)>", x$database, x$property),
    sprintf("  Conflict policy : %s", policy),
    sprintf(
      "  External rows   : %s valid, %s invalid",
      format(s$n_external_valid, big.mark = ","),
      format(s$n_external_invalid, big.mark = ",")
    ),
    sprintf(
      "  Wikidata claims : %s total (%s unreferenced)",
      format(s$n_wd_claims, big.mark = ","),
      format(unreferenced, big.mark = ",")
    ),
    sprintf(
      "  Wikidata items  : %s",
      format(s$n_wd_structures, big.mark = ",")
    ),
    add_line,
    sprintf(
      "  Deprecations    : %s",
      format(s$n_deprecations, big.mark = ",")
    ),
    sprintf("  Conflicts       : %s", format(s$n_conflicts, big.mark = ","))
  )
}

#' Print a Wikidata Curation Plan
#'
#' Displays a compact summary of a `"wd_curation_plan"` object without dumping
#' full tables.
#'
#' @param x A `"wd_curation_plan"` object from [plan_curation()].
#' @param ... Unused; included for S3 generic compatibility.
#'
#' @return Invisibly returns `x`.
#' @export
print.wd_curation_plan <- function(x, ...) {
  cat(paste(.format_curation_plan(x), collapse = "\n"), "\n", sep = "")
  invisible(x)
}

#' Summarize a Wikidata Curation Plan
#'
#' Computes summary counts and a per-type breakdown of detected conflicts for
#' a `"wd_curation_plan"` object.
#'
#' @param object A `"wd_curation_plan"` object from [plan_curation()].
#' @param ... Unused; included for S3 generic compatibility.
#'
#' @return An object of class `"summary.wd_curation_plan"`.
#' @export
summary.wd_curation_plan <- function(object, ...) {
  breakdown <- list()
  if (nrow(object$conflicts) > 0L) {
    tbl <- table(object$conflicts[["conflict_type"]])
    breakdown <- as.list(as.integer(tbl))
    names(breakdown) <- names(tbl)
  }
  out <- list(
    database = object$database,
    property = object$property,
    conflict_policy = object$conflict_policy,
    summary = object$summary,
    conflict_breakdown = breakdown
  )
  class(out) <- "summary.wd_curation_plan"
  out
}

#' Print a Summary of a Wikidata Curation Plan
#'
#' @param x A `"summary.wd_curation_plan"` object from
#'   [summary.wd_curation_plan()].
#' @param ... Unused; included for S3 generic compatibility.
#'
#' @return Invisibly returns `x`.
#' @export
print.summary.wd_curation_plan <- function(x, ...) {
  lines <- .format_curation_plan(x)
  if (length(x$conflict_breakdown) > 0L) {
    bd_lines <- vapply(
      names(x$conflict_breakdown),
      function(nm) {
        sprintf(
          "    - %s: %s",
          nm,
          format(x$conflict_breakdown[[nm]], big.mark = ",")
        )
      },
      character(1L)
    )
    lines <- c(lines, "  Conflict breakdown:", bd_lines)
  }
  cat(paste(lines, collapse = "\n"), "\n", sep = "")
  invisible(x)
}

.write_batched_csv <- function(dt, path, batch_size = NULL) {
  dir_out <- dirname(path)
  if (!dir.exists(dir_out)) {
    dir.create(dir_out, recursive = TRUE)
  }
  if (is.null(batch_size) || nrow(dt) <= batch_size) {
    data.table::fwrite(dt, file = path, quote = FALSE, col.names = TRUE)
    return(path)
  }
  stem <- sub("\\.csv$", "", path, ignore.case = TRUE)
  n_batches <- as.integer(ceiling(nrow(dt) / batch_size))
  written <- character(n_batches)
  for (i in seq_len(n_batches)) {
    start_row <- (i - 1L) * batch_size + 1L
    end_row <- min(i * batch_size, nrow(dt))
    part_path <- sprintf("%s_part%03d.csv", stem, i)
    data.table::fwrite(
      dt[seq.int(start_row, end_row), , drop = FALSE],
      file = part_path,
      quote = FALSE,
      col.names = TRUE
    )
    written[i] <- part_path
  }
  written
}

#' Write QuickStatements, Ranker, and Conflict Files from a Curation Plan
#'
#' Writes non-empty outputs from [plan_curation()] to disk, creating parent
#' directories automatically and optionally splitting large QuickStatements CSVs
#' into fixed-size batches.
#'
#' @param plan A `"wd_curation_plan"` object from [plan_curation()].
#' @param qs_path Optional character(1) path for QuickStatements CSV.
#' @param ranks_path Optional character(1) path for Ranker deprecation file.
#' @param conflicts_path Optional character(1) path for conflicts report CSV.
#' @param batch_size Optional integer(1) maximum rows per QuickStatements file.
#'
#' @return Invisibly returns a named `list` of `qs`, `ranks`, and `conflicts`
#'   character vectors containing the written file paths.
#' @export
#'
#' @examples
#' ext <- data.frame(id = "2244", key = "BSYNRYMUTXBXSQ-UHFFFAOYSA-N")
#' claims <- data.frame(
#'   structure = character(),
#'   external_id = character(),
#'   key = character(),
#'   statement_key = character()
#' )
#' structs <- data.frame(
#'   structure = "Q18216",
#'   key = "BSYNRYMUTXBXSQ-UHFFFAOYSA-N"
#' )
#' plan <- plan_curation(ext, claims, structs, "pubchem")
#' tmp <- tempfile(fileext = ".csv")
#' write_curation_outputs(plan, qs_path = tmp)
#' unlink(tmp)
write_curation_outputs <- function(
  plan,
  qs_path = NULL,
  ranks_path = NULL,
  conflicts_path = NULL,
  batch_size = NULL
) {
  if (!inherits(plan, "wd_curation_plan")) {
    stop("`plan` must be a `wd_curation_plan` object.", call. = FALSE)
  }
  if (!is.null(batch_size)) {
    batch_size <- .assert_positive_int(batch_size, "batch_size")
  }

  written <- list(
    qs = character(),
    ranks = character(),
    conflicts = character()
  )

  if (!is.null(qs_path)) {
    .assert_scalar_chr(qs_path, "qs_path")
    if (nrow(plan$quickstatements) > 0L) {
      written$qs <- .write_batched_csv(
        plan$quickstatements,
        qs_path,
        batch_size = batch_size
      )
    }
  }

  if (!is.null(ranks_path)) {
    .assert_scalar_chr(ranks_path, "ranks_path")
    if (nrow(plan$ranker) > 0L) {
      dir_out <- dirname(ranks_path)
      if (!dir.exists(dir_out)) {
        dir.create(dir_out, recursive = TRUE)
      }
      data.table::fwrite(
        plan$ranker,
        file = ranks_path,
        quote = FALSE,
        col.names = FALSE
      )
      written$ranks <- ranks_path
    }
  }

  if (!is.null(conflicts_path)) {
    .assert_scalar_chr(conflicts_path, "conflicts_path")
    if (nrow(plan$conflicts) > 0L) {
      dir_out <- dirname(conflicts_path)
      if (!dir.exists(dir_out)) {
        dir.create(dir_out, recursive = TRUE)
      }
      data.table::fwrite(
        plan$conflicts,
        file = conflicts_path,
        quote = TRUE,
        col.names = TRUE
      )
      written$conflicts <- conflicts_path
    }
  }

  invisible(written)
}
