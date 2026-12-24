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
      mapping_type = character(),
      rank = character()
    ))
  }
  mapping_val <- if ("mapping_type" %in% names(dt)) {
    strip_wikidata_prefix(as.character(dt[["mapping_type"]]))
  } else {
    rep(NA_character_, nrow(dt))
  }
  rank_val <- if ("rank" %in% names(dt)) {
    sub("^.*#", "", as.character(dt[["rank"]]))
  } else {
    rep("NormalRank", nrow(dt))
  }
  out <- .make_dt(
    structure = strip_wikidata_prefix(as.character(dt[["structure"]])),
    external_id = strip_wikidata_prefix(as.character(dt[["external_id"]])),
    key = trimws(as.character(dt[["key"]])),
    statement_key = trimws(as.character(dt[["statement_key"]])),
    mapping_type = trimws(mapping_val),
    rank = rank_val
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
  key_ok <- .validate_key(out[["key"]], spec$match_type)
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
  key_ok <- .validate_key(keys, spec$match_type) & !.has_unsafe_qs_chars(keys)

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

.detect_conflicts <- function(
  additions,
  rejected_additions,
  deprecations,
  claims,
  spec
) {
  empty_conflicts <- .make_dt(
    qid = character(),
    property = character(),
    key = character(),
    external_id = character(),
    existing_id = character(),
    conflict_type = character()
  )
  parts <- list()

  if (nrow(rejected_additions) > 0L) {
    parts[[length(parts) + 1L]] <- .make_dt(
      qid = rejected_additions[["qid"]],
      property = spec$property,
      key = rejected_additions[["key"]],
      external_id = rejected_additions[["id"]],
      existing_id = rejected_additions[["id"]],
      conflict_type = "existing_rejected_id"
    )
  }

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
    id_counts <- unique(additions[, c("qid", "id"), with = FALSE])
    multi_qids <- id_counts[["qid"]][duplicated(id_counts[["qid"]])]
    multi <- additions[additions[["qid"]] %in% multi_qids]
    if (nrow(multi) > 0L) {
      parts[[length(parts) + 1L]] <- .make_dt(
        qid = multi[["qid"]],
        property = spec$property,
        key = multi[["key"]],
        external_id = multi[["id"]],
        existing_id = NA_character_,
        conflict_type = "multiple_new_ids"
      )
    }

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

# Standard and non-standard InChI(Key)s of one structure differ, so only keys of
# the same kind can show that two structures are different.
.is_standard_key <- function(keys, match_type) {
  if (identical(match_type, "inchi")) {
    startsWith(keys, "InChI=1S/")
  } else {
    substr(keys, 24L, 24L) == "S"
  }
}

.classify_claims <- function(claims, spec) {
  has_stmt_key <- !is.na(claims[["statement_key"]]) &
    nzchar(claims[["statement_key"]])
  n_unreferenced_claims <- sum(!has_stmt_key)
  empty_claims <- claims[0L]

  is_active <- !claims[["rank"]] %in% "DeprecatedRank"
  is_exact <- if (isTRUE(spec$filter_mapping_type)) {
    claims[["mapping_type"]] %in% c(NA_character_, "", "Q39893449")
  } else {
    rep(TRUE, nrow(claims))
  }
  accepted <- is_active & is_exact
  # Pairs a curator deprecated or qualified as something else than exact match.
  rejected_claims <- claims[!accepted][
    !claims[accepted],
    on = c("structure", "external_id")
  ]
  active_claims <- claims[is_active]

  if (!any(has_stmt_key & is_active)) {
    return(list(
      active_claims = active_claims,
      rejected_claims = rejected_claims,
      valid_claims = empty_claims,
      deprecated_claims = empty_claims,
      n_unreferenced_claims = n_unreferenced_claims
    ))
  }

  ref_claims <- claims[has_stmt_key & is_active]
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

  deprecated_claims <- deprecated_claims[
    !rejected_claims,
    on = c("structure", "external_id")
  ]
  item_keys <- deprecated_claims[["key"]]
  ref_keys <- deprecated_claims[["statement_key"]]
  comparable <- .validate_key(item_keys, spec$match_type) &
    .validate_key(ref_keys, spec$match_type) &
    .is_standard_key(item_keys, spec$match_type) ==
      .is_standard_key(ref_keys, spec$match_type)
  deprecated_claims <- deprecated_claims[comparable]

  list(
    active_claims = active_claims,
    rejected_claims = rejected_claims,
    valid_claims = valid_claims,
    deprecated_claims = deprecated_claims,
    n_unreferenced_claims = n_unreferenced_claims
  )
}

.match_items <- function(ext_valid, structs) {
  joined <- structs[
    ext_valid,
    on = "key",
    nomatch = NULL,
    allow.cartesian = TRUE
  ]
  data.table::setnames(joined, "structure", "qid")
  data.table::setcolorder(joined, c("qid", "id", "key"))
  data.table::setorderv(joined, c("qid", "id", "key"))
  joined
}

.compute_additions <- function(matches, valid_claims, match_mode) {
  # `statement_key` is the structure a claim was matched on; `key` also lists
  # the other structure keys of the same item.
  if (identical(match_mode, "key")) {
    matches[!valid_claims, on = c(key = "statement_key")]
  } else {
    matches[!valid_claims, on = c(id = "external_id", key = "statement_key")]
  }
}

.compute_deprecations <- function(deprecated_claims, matches) {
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
  # An ID the source still assigns to the item's structure is confirmed.
  deprecations <- deprecations[
    !matches,
    on = c(qid = "qid", external_id = "id")
  ]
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
#'   `external_id`, `key`, `statement_key` (and optional `mapping_type` and
#'   `rank`). Statements at deprecated rank never count as valid claims, are
#'   not deprecated again, and block re-adding the same ID to the item.
#' @param wd_structures Data frame or `data.table` with columns `structure` and
#'   `key`.
#' @param database Character(1). Supported database key.
#' @param match_mode Character(1). `"key"` (default) skips additions when any
#'   valid Wikidata claim exists for the same structure key; `"pair"` skips only
#'   when the exact `(id, key)` pair is already present.
#' @param conflict_policy Character(1). `"report"` (default) emits all planned
#'   additions alongside the `conflicts` table; `"exclude"` withholds additions
#'   involved in `existing_different_id`, `multiple_new_ids`, or
#'   `ambiguous_key_multiple_qids` conflicts while still reporting them. IDs
#'   that the item already holds at deprecated rank or as an inexact mapping
#'   are always withheld and reported as `existing_rejected_id`.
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
  matches <- .match_items(ext_valid, structs)
  candidates <- .compute_additions(
    matches = matches,
    valid_claims = classified$valid_claims,
    match_mode = match_mode
  )
  additions <- candidates[
    !classified$rejected_claims,
    on = c(qid = "structure", id = "external_id")
  ]
  deprecations <- .compute_deprecations(classified$deprecated_claims, matches)
  conflicts <- .detect_conflicts(
    additions = additions,
    rejected_additions = candidates[!additions, on = c("qid", "id", "key")],
    deprecations = deprecations,
    claims = classified$active_claims,
    spec = spec
  )

  n_excluded_additions <- 0L
  if (
    identical(conflict_policy, "exclude") &&
      nrow(additions) > 0L &&
      nrow(conflicts) > 0L
  ) {
    excl_types <- c(
      "existing_different_id",
      "multiple_new_ids",
      "ambiguous_key_multiple_qids"
    )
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
