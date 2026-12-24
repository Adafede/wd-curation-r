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
    # Ranker targets an item and ID, not an individual reference.
    valid_pairs <- unique(
      valid_claims[, c("structure", "external_id"), with = FALSE]
    )
    deprecated_claims <- ref_claims[
      !valid_pairs,
      on = c("structure", "external_id")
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
