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
