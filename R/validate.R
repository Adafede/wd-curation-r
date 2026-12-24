.assert_scalar_chr <- function(val, nm, allow_empty = FALSE) {
  if (!is.character(val) || length(val) != 1L || is.na(val)) {
    stop(
      "`",
      nm,
      "` must be a single non-missing character string.",
      call. = FALSE
    )
  }
  if (!allow_empty && !nzchar(trimws(val))) {
    stop("`", nm, "` must not be empty.", call. = FALSE)
  }
  invisible(val)
}

.assert_scalar_lgl <- function(val, nm) {
  if (!is.logical(val) || length(val) != 1L || is.na(val)) {
    stop(
      "`",
      nm,
      "` must be a single non-missing logical value.",
      call. = FALSE
    )
  }
  invisible(val)
}

.assert_positive_num <- function(val, nm) {
  if (
    !is.numeric(val) ||
      length(val) != 1L ||
      is.na(val) ||
      !is.finite(val) ||
      val <= 0
  ) {
    stop(
      "`",
      nm,
      "` must be a single finite positive numeric value.",
      call. = FALSE
    )
  }
  invisible(as.numeric(val))
}

.assert_nonneg_num <- function(val, nm) {
  if (
    !is.numeric(val) ||
      length(val) != 1L ||
      is.na(val) ||
      !is.finite(val) ||
      val < 0
  ) {
    stop(
      "`",
      nm,
      "` must be a single finite non-negative numeric value.",
      call. = FALSE
    )
  }
  invisible(as.numeric(val))
}

.assert_positive_int <- function(val, nm) {
  if (
    !is.numeric(val) ||
      length(val) != 1L ||
      is.na(val) ||
      !is.finite(val) ||
      val < 1 ||
      val != floor(val)
  ) {
    stop(
      "`",
      nm,
      "` must be a single positive integer.",
      call. = FALSE
    )
  }
  invisible(as.integer(val))
}

.assert_data_frame_cols <- function(df, cols, nm) {
  if (!is.data.frame(df)) {
    stop("`", nm, "` must be a data.frame or data.table.", call. = FALSE)
  }
  missing_cols <- setdiff(cols, names(df))
  if (length(missing_cols) > 0L) {
    stop(
      "`",
      nm,
      "` is missing required column(s): ",
      paste(missing_cols, collapse = ", "),
      ".",
      call. = FALSE
    )
  }
  invisible(df)
}

.has_unsafe_qs_chars <- function(x) {
  is.na(x) | grepl("[\"|\r\n\t]", x, perl = TRUE)
}

.validate_key <- function(keys, match_type) {
  if (identical(match_type, "inchi")) {
    validate_inchi(keys)
  } else {
    validate_inchikey(keys)
  }
}

.make_dt <- function(...) {
  cols <- list(...)
  lens <- lengths(cols)
  max_len <- max(lens)
  if (max_len > 1L && any(lens == 1L)) {
    cols[lens == 1L] <- lapply(cols[lens == 1L], rep, times = max_len)
  }
  dt <- data.table::as.data.table(cols)
  dt
}

#' Strip Wikidata Entity URI Prefixes
#'
#' Removes `http://www.wikidata.org/entity/` or
#' `https://www.wikidata.org/entity/` prefixes from a character vector while
#' preserving `NA_character_`.
#'
#' @param x Character vector of entity URIs or IDs.
#'
#' @return Character vector with Wikidata entity URI prefixes removed.
#' @export
#'
#' @examples
#' strip_wikidata_prefix(c("http://www.wikidata.org/entity/Q42", "Q1", NA))
strip_wikidata_prefix <- function(x) {
  if (!is.character(x)) {
    stop("`x` must be a character vector.", call. = FALSE)
  }
  sub(
    pattern = "^https?://www\\.wikidata\\.org/entity/",
    replacement = "",
    x = x,
    perl = TRUE
  )
}

#' Validate Wikidata Item Identifiers (QIDs)
#'
#' Checks whether elements conform to the Wikidata item QID format
#' (`^Q[1-9][0-9]*$`).
#'
#' @param x Character vector of candidate QIDs.
#'
#' @return Logical vector of the same length as `x`.
#' @export
#'
#' @examples
#' validate_qid(c("Q42", "Q0", "P662", NA))
validate_qid <- function(x) {
  if (!is.character(x)) {
    stop("`x` must be a character vector.", call. = FALSE)
  }
  !is.na(x) & grepl("^Q[1-9][0-9]*\\z", x, perl = TRUE)
}

#' Validate Standard InChIKeys
#'
#' Checks whether elements conform to the 27-character InChIKey format
#' (`^[A-Z]{14}-[A-Z]{10}-[A-Z]$`).
#'
#' @param x Character vector of candidate InChIKeys.
#'
#' @return Logical vector of the same length as `x`.
#' @export
#'
#' @examples
#' validate_inchikey(c("BSYNRYMUTXBXSQ-UHFFFAOYSA-N", "invalid", NA))
validate_inchikey <- function(x) {
  if (!is.character(x)) {
    stop("`x` must be a character vector.", call. = FALSE)
  }
  !is.na(x) & grepl("^[A-Z]{14}-[A-Z]{10}-[A-Z]\\z", x, perl = TRUE)
}

#' Validate InChI Strings
#'
#' Checks whether elements start with `InChI=1/` or `InChI=1S/` and contain no
#' whitespace or double quotes.
#'
#' @param x Character vector of candidate InChI strings.
#'
#' @return Logical vector of the same length as `x`.
#' @export
#'
#' @examples
#' validate_inchi(c("InChI=1S/CH4/h1H4", "CH4", NA))
validate_inchi <- function(x) {
  if (!is.character(x)) {
    stop("`x` must be a character vector.", call. = FALSE)
  }
  !is.na(x) & grepl("^InChI=1S?/[^[:space:]\"]+\\z", x, perl = TRUE)
}

#' Validate External Chemical Database Identifiers
#'
#' Validates candidate identifiers against the regular expression configured
#' for `database` in [wd_database_registry()] (or a custom `regex`).
#'
#' @param x Character vector of candidate external identifiers.
#' @param database Character(1). Supported database key.
#' @param regex Optional character(1) regular expression overriding the registry
#'   pattern.
#'
#' @return Logical vector of the same length as `x`.
#' @export
#'
#' @examples
#' validate_external_id(c("2244", "0", "abc"), "pubchem")
#' validate_external_id(c("HMDB0000122", "HMDB12"), "hmdb")
validate_external_id <- function(x, database, regex = NULL) {
  if (!is.character(x)) {
    stop("`x` must be a character vector.", call. = FALSE)
  }
  pattern <- if (is.null(regex)) {
    wd_database_spec(database)$id_regex
  } else {
    .assert_scalar_chr(regex, "regex")
    regex
  }
  # Registry patterns end in $, which PCRE also matches before a final LF.
  !is.na(x) &
    (!is.null(regex) | !endsWith(x, "\n")) &
    grepl(pattern, x, perl = TRUE)
}
