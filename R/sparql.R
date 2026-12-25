#' Build a Wikidata Claims SPARQL Query for a Chemical Database
#'
#' Constructs a SPARQL query fetching existing Wikidata claims for the
#' database property along with structure keys, statement reference keys, and
#' statement ranks.
#'
#' @param database Character(1). Supported database key from
#'   [wd_database_registry()].
#' @param key_from,key_to Optional character(1) bounds restricting the query to
#'   structure keys from `key_from` up to, but excluding, `key_to`.
#'
#' @return Character(1) SPARQL query string.
#' @export
#'
#' @examples
#' cat(build_claims_sparql("pubchem"))
build_claims_sparql <- function(database, key_from = NULL, key_to = NULL) {
  spec <- wd_database_spec(database)
  mapping_select <- if (isTRUE(spec$filter_mapping_type)) {
    " ?mapping_type"
  } else {
    ""
  }
  mapping_opt <- if (isTRUE(spec$filter_mapping_type)) {
    "\n    OPTIONAL {\n      ?statement pq:P4390 ?mapping_type.\n    }"
  } else {
    ""
  }
  paste0(
    "PREFIX prov: <http://www.w3.org/ns/prov#>\n",
    "PREFIX wdt: <http://www.wikidata.org/prop/direct/>\n",
    "PREFIX p: <http://www.wikidata.org/prop/>\n",
    "PREFIX ps: <http://www.wikidata.org/prop/statement/>\n",
    "PREFIX pq: <http://www.wikidata.org/prop/qualifier/>\n",
    "PREFIX pr: <http://www.wikidata.org/prop/reference/>\n",
    "PREFIX wikibase: <http://wikiba.se/ontology#>\n",
    "SELECT ?structure ?external_id ?key ?statement ?statement_key ?rank",
    mapping_select,
    " WHERE {\n",
    "    ?structure p:",
    spec$property,
    " ?statement.\n",
    "    ?statement ps:",
    spec$property,
    " ?external_id.\n",
    "    ?statement wikibase:rank ?rank.\n",
    "    ?structure wdt:",
    spec$match_property,
    " ?key.\n",
    if (!is.null(key_from)) sprintf('    FILTER(?key >= "%s")\n', key_from),
    if (!is.null(key_to)) sprintf('    FILTER(?key < "%s")\n', key_to),
    mapping_opt,
    "\n    OPTIONAL {\n",
    "      ?statement prov:wasDerivedFrom [\n",
    "        pr:",
    spec$match_property,
    " ?statement_key\n",
    "      ].\n",
    "    }\n",
    "}\n"
  )
}

#' Build a Wikidata Chemical Structure SPARQL Query
#'
#' Constructs a SPARQL query fetching all Wikidata items having an InChIKey
#' (`P235`) or InChI (`P234`).
#'
#' @param match_type Character(1). Either `"inchikey"` or `"inchi"`.
#'
#' @return Character(1) SPARQL query string.
#' @export
#'
#' @examples
#' cat(build_structures_sparql("inchikey"))
build_structures_sparql <- function(match_type = c("inchikey", "inchi")) {
  match_type <- match.arg(match_type)
  prop <- if (identical(match_type, "inchi")) "P234" else "P235"
  paste0(
    "PREFIX wdt: <http://www.wikidata.org/prop/direct/>\n",
    "SELECT ?structure ?key WHERE {\n",
    "  ?structure wdt:",
    prop,
    " ?key.\n",
    "}\n"
  )
}

.curl_fetch_to_disk <- function(
  url,
  destfile,
  headers = character(),
  timeout = 600,
  post = FALSE,
  postfields = NULL
) {
  h <- curl::new_handle()
  if (length(headers) > 0L) {
    curl::handle_setheaders(h, .list = as.list(headers))
  }
  curl::handle_setopt(
    h,
    timeout_ms = as.integer(ceiling(timeout * 1000)),
    followlocation = 1L
  )
  if (isTRUE(post)) {
    curl::handle_setopt(h, post = 1L, postfields = postfields)
  }
  res <- curl::curl_fetch_disk(url = url, path = destfile, handle = h)
  parsed_headers <- curl::parse_headers_list(res$headers)
  list(
    status_code = as.integer(res$status_code),
    headers = parsed_headers,
    path = destfile
  )
}

.retry_delay_seconds <- function(headers, attempt, backoff_base, status) {
  rate_limited <- identical(status, 429L)
  if (!is.null(headers) && length(headers) > 0L) {
    names_lower <- tolower(names(headers))
    ra_idx <- match("retry-after", names_lower)
    if (!is.na(ra_idx)) {
      raw_ra <- trimws(as.character(headers[[ra_idx]]))[1L]
      if (grepl("^[0-9]+(\\.[0-9]+)?$", raw_ra, perl = TRUE)) {
        # QLever can keep answering "retry in 1 s" while its budget is spent, so
        # a repeated refusal waits at least a full rate limit window.
        min_wait <- if (rate_limited && attempt > 1L) {
          60 * backoff_base * (2^(attempt - 2L))
        } else {
          0
        }
        return(max(as.numeric(raw_ra), min_wait))
      }
    }
  }
  # Rate limit windows last about a minute, unlike most transient errors.
  first_delay <- if (rate_limited) 60 else 1
  first_delay * backoff_base * (2^(attempt - 1L))
}

.sleep_seconds <- function(seconds) {
  if (is.finite(seconds) && seconds > 0) {
    Sys.sleep(seconds)
  }
  invisible(NULL)
}

# Signals a failure that asking for another result format cannot fix.
.stop_request <- function(..., status = NA_integer_) {
  stop(errorCondition(
    paste0(...),
    class = "wd_request_error",
    status = status
  ))
}

.reports_server_timeout <- function(path) {
  file.exists(path) &&
    any(grepl(
      "TimeoutException",
      readLines(path, warn = FALSE),
      fixed = TRUE,
      useBytes = TRUE
    ))
}

.perform_fetch_with_retry <- function(
  url,
  destfile,
  headers,
  timeout,
  post = FALSE,
  postfields = NULL,
  max_retries = 3L,
  backoff_base = 1,
  min_delay = 0,
  fetcher = NULL
) {
  fetch_fn <- if (is.null(fetcher)) .curl_fetch_to_disk else fetcher
  shown_url <- sub("[?&]query=.*$", "", url)

  for (attempt in seq_len(max_retries)) {
    .sleep_seconds(min_delay)
    res <- tryCatch(
      fetch_fn(
        url = url,
        destfile = destfile,
        headers = headers,
        timeout = timeout,
        post = post,
        postfields = postfields
      ),
      error = function(e) e
    )

    if (inherits(res, "error")) {
      if (attempt < max_retries) {
        .sleep_seconds(backoff_base * (2^(attempt - 1L)))
        next
      }
      .stop_request(
        "Request to ",
        shown_url,
        " failed after ",
        max_retries,
        " attempt(s): ",
        conditionMessage(res)
      )
    }

    status <- if (is.null(res$status_code)) {
      200L
    } else {
      as.integer(res$status_code)
    }
    if (status >= 200L && status < 300L) {
      if (!file.exists(destfile)) {
        stop("Fetch succeeded without creating output file.", call. = FALSE)
      }
      return(res)
    }

    retryable <- status %in%
      c(429L, 500L, 502L, 503L, 504L) &&
      !.reports_server_timeout(destfile)
    if (retryable && attempt < max_retries) {
      delay <- .retry_delay_seconds(
        res$headers,
        attempt,
        backoff_base,
        status
      )
      if (delay >= 60) {
        message("HTTP ", status, " from ", shown_url, "; waiting ", delay, " s")
      }
      .sleep_seconds(delay)
      next
    }

    snippet <- if (file.exists(destfile)) {
      lines <- readLines(destfile, n = 3L, warn = FALSE, encoding = "UTF-8")
      substr(paste(lines, collapse = " "), 1L, 200L)
    } else {
      ""
    }
    .stop_request(
      "HTTP ",
      status,
      " from ",
      shown_url,
      if (nzchar(snippet)) paste0(": ", snippet) else "",
      status = status
    )
  }
}

# Blazegraph reports a timeout by appending a Java stack trace to the rows it
# has already sent with HTTP 200.
.ends_with_stack_trace <- function(path) {
  con <- file(path, open = "rb")
  on.exit(close(con), add = TRUE)
  n_tail <- 4096L
  seek(con, max(0, file.size(path) - n_tail))
  tail_txt <- rawToChar(readBin(con, what = "raw", n = n_tail))
  grepl("\n\tat [[:alnum:]_.$]+\\(", tail_txt, useBytes = TRUE)
}

.validate_tabular_payload <- function(path) {
  preview <- readLines(path, n = 5L, warn = FALSE, encoding = "UTF-8")
  if (length(preview) == 0L || !any(nzchar(trimws(preview)))) {
    stop("SPARQL endpoint returned an empty response.", call. = FALSE)
  }
  first_line <- trimws(preview[1L])
  joined <- paste(preview, collapse = "\n")
  if (
    startsWith(first_line, "{") ||
      startsWith(first_line, "<") ||
      grepl('"status"\\s*:\\s*"ERROR"', joined, perl = TRUE)
  ) {
    stop(
      "SPARQL endpoint returned a non-tabular payload. First line: ",
      substr(first_line, 1L, 200L),
      call. = FALSE
    )
  }
  if (.ends_with_stack_trace(path)) {
    .stop_request("SPARQL endpoint returned an incomplete result.")
  }
  invisible(TRUE)
}

.parse_sparql_delimited <- function(path, sep, remove_url) {
  .validate_tabular_payload(path)
  dt <- .fread_complete(
    file = path,
    sep = sep,
    quote = if (identical(sep, "\t")) "" else "\"",
    header = TRUE,
    encoding = "UTF-8",
    showProgress = FALSE,
    data.table = TRUE,
    colClasses = "character"
  )
  if (identical(sep, "\t")) {
    data.table::setnames(dt, sub("^\\?", "", names(dt)))
    if (nrow(dt) > 0L) {
      for (j in seq_along(dt)) {
        v <- dt[[j]]
        if (is.character(v)) {
          v <- sub("^<(.+)>$", "\\1", v)
          v <- sub('^"(.*)"(@[a-zA-Z0-9-]+|\\^\\^<[^>]+>)?$', "\\1", v)
          v <- gsub('\\"', '"', v, fixed = TRUE)
          data.table::set(dt, j = j, value = v)
        }
      }
    }
  }
  if (isTRUE(remove_url) && nrow(dt) > 0L) {
    for (j in seq_along(dt)) {
      v <- dt[[j]]
      if (is.character(v)) {
        data.table::set(dt, j = j, value = strip_wikidata_prefix(v))
      }
    }
  }
  dt
}

.execute_sparql_request <- function(
  sparql_query,
  endpoint,
  accept,
  sep,
  use_post,
  remove_url,
  agent,
  timeout,
  max_retries,
  backoff_base,
  min_delay,
  fetcher
) {
  tmp <- tempfile(fileext = if (identical(sep, "\t")) ".tsv" else ".csv")
  on.exit(unlink(tmp), add = TRUE)

  headers <- c(
    "Accept" = accept,
    "Accept-Encoding" = "gzip, deflate",
    "User-Agent" = agent
  )
  postfields <- NULL
  url <- endpoint
  if (isTRUE(use_post)) {
    headers[["Content-Type"]] <- "application/x-www-form-urlencoded"
    postfields <- paste0("query=", curl::curl_escape(sparql_query))
  } else {
    joiner <- if (grepl("?", endpoint, fixed = TRUE)) "&" else "?"
    url <- paste0(endpoint, joiner, "query=", curl::curl_escape(sparql_query))
  }

  .perform_fetch_with_retry(
    url = url,
    destfile = tmp,
    headers = headers,
    timeout = timeout,
    post = use_post,
    postfields = postfields,
    max_retries = max_retries,
    backoff_base = backoff_base,
    min_delay = min_delay,
    fetcher = fetcher
  )
  .parse_sparql_delimited(tmp, sep = sep, remove_url = remove_url)
}

.query_sparql_endpoint <- function(
  sparql_query,
  endpoint,
  use_post,
  remove_url,
  agent,
  timeout,
  max_retries,
  backoff_base,
  min_delay,
  fetcher
) {
  tryCatch(
    .execute_sparql_request(
      sparql_query = sparql_query,
      endpoint = endpoint,
      accept = "text/csv",
      sep = ",",
      use_post = use_post,
      remove_url = remove_url,
      agent = agent,
      timeout = timeout,
      max_retries = max_retries,
      backoff_base = backoff_base,
      min_delay = min_delay,
      fetcher = fetcher
    ),
    error = function(e_csv) {
      if (inherits(e_csv, "wd_request_error") && !e_csv$status %in% 406L) {
        stop(e_csv)
      }
      tryCatch(
        .execute_sparql_request(
          sparql_query = sparql_query,
          endpoint = endpoint,
          accept = "text/tab-separated-values",
          sep = "\t",
          use_post = use_post,
          remove_url = remove_url,
          agent = agent,
          timeout = timeout,
          max_retries = max_retries,
          backoff_base = backoff_base,
          min_delay = min_delay,
          fetcher = fetcher
        ),
        error = function(e_tsv) {
          stop(
            "SPARQL query failed on ",
            endpoint,
            " (CSV: ",
            conditionMessage(e_csv),
            "; TSV: ",
            conditionMessage(e_tsv),
            ").",
            call. = FALSE
          )
        }
      )
    }
  )
}

#' Execute a SPARQL Query with Retry and Endpoint Fallback
#'
#' Queries a SPARQL endpoint expecting CSV (falling back to TSV when the CSV
#' response is unusable), handles HTTP rate limits and transient errors with
#' exponential backoff, and falls back to `fallback_endpoint` via POST when
#' configured.
#'
#' @param sparql_query Character(1). SPARQL query string.
#' @param endpoint Character(1). Primary SPARQL endpoint URL.
#' @param fallback_endpoint Character(1) or `NULL`. Optional fallback endpoint
#'   URL queried via HTTP POST if `endpoint` fails.
#' @param remove_url Logical(1). Strip Wikidata entity URI prefix from character
#'   columns (default `TRUE`).
#' @param agent Character(1). HTTP `User-Agent` header.
#' @param timeout Numeric(1). Request timeout in seconds (default `600`).
#' @param post Logical(1). Send primary request as HTTP POST (default `FALSE`).
#' @param max_retries Integer(1). Maximum attempts per endpoint/format request
#'   (default `3L`).
#' @param backoff_base Numeric(1). Base exponential backoff in seconds
#'   (default `1`), multiplied by 60 for HTTP 429 without `Retry-After`.
#' @param min_delay Numeric(1). Minimum delay in seconds before each HTTP call
#'   (default `0`).
#' @param fetcher Optional function `(url, destfile, headers, timeout, post,
#'   postfields)` used in place of `curl::curl_fetch_disk()` for testing.
#'
#' @return A `data.table` containing query results.
#' @export
#'
#' @examples
#' mock_fetch <- function(url, destfile, ...) {
#'   writeLines(c("structure,key", "http://www.wikidata.org/entity/Q42,KEY1"),
#'              destfile)
#'   list(status_code = 200L, headers = list(), path = destfile)
#' }
#' query_sparql("SELECT * WHERE {}", fetcher = mock_fetch)
query_sparql <- function(
  sparql_query,
  endpoint = "https://query.wikidata.org/sparql",
  fallback_endpoint = "https://qlever.dev/api/wikidata",
  remove_url = TRUE,
  agent = "wdCurationR (https://github.com/Adafede/wd-curation-r)",
  timeout = 600,
  post = FALSE,
  max_retries = 3L,
  backoff_base = 1,
  min_delay = 0,
  fetcher = NULL
) {
  .assert_scalar_chr(sparql_query, "sparql_query")
  .assert_scalar_chr(endpoint, "endpoint")
  if (!is.null(fallback_endpoint)) {
    .assert_scalar_chr(fallback_endpoint, "fallback_endpoint")
  }
  .assert_scalar_lgl(remove_url, "remove_url")
  .assert_scalar_chr(agent, "agent")
  timeout <- .assert_positive_num(timeout, "timeout")
  .assert_scalar_lgl(post, "post")
  max_retries <- .assert_positive_int(max_retries, "max_retries")
  backoff_base <- .assert_nonneg_num(backoff_base, "backoff_base")
  min_delay <- .assert_nonneg_num(min_delay, "min_delay")

  tryCatch(
    .query_sparql_endpoint(
      sparql_query = sparql_query,
      endpoint = endpoint,
      use_post = post,
      remove_url = remove_url,
      agent = agent,
      timeout = timeout,
      max_retries = max_retries,
      backoff_base = backoff_base,
      min_delay = min_delay,
      fetcher = fetcher
    ),
    error = function(e_primary) {
      has_fb <- !is.null(fallback_endpoint) &&
        !identical(endpoint, fallback_endpoint)
      if (!has_fb) {
        stop(e_primary)
      }
      warning(
        "Primary SPARQL endpoint failed (",
        conditionMessage(e_primary),
        "); retrying fallback ",
        fallback_endpoint,
        ".",
        call. = FALSE
      )
      .query_sparql_endpoint(
        sparql_query = sparql_query,
        endpoint = fallback_endpoint,
        use_post = TRUE,
        remove_url = remove_url,
        agent = agent,
        timeout = timeout,
        max_retries = max_retries,
        backoff_base = backoff_base,
        min_delay = min_delay,
        fetcher = fetcher
      )
    }
  )
}

#' Fetch PubChem CIDs for InChIKeys via QLever
#'
#' Queries the QLever PubChem RDF endpoint in chunks, automatically bisecting
#' failing chunks down to `min_chunk_size`. Stops at once when the endpoint
#' still answers HTTP 429 after `max_retries` attempts.
#'
#' @param inchikeys Character vector of candidate InChIKeys.
#' @param endpoint Character(1). QLever PubChem SPARQL endpoint URL.
#' @param chunk_size Integer(1). Initial batch size per query (default
#'   `25000L`).
#' @param min_chunk_size Integer(1). Minimum chunk size below which failing
#'   chunks abort instead of bisecting (default `1000L`).
#' @param timeout Numeric(1). Request timeout in seconds (default `600`).
#' @param max_retries Integer(1). Maximum HTTP attempts per chunk (default
#'   `3L`).
#' @param backoff_base Numeric(1). Base exponential backoff in seconds
#'   (default `1`).
#' @param min_delay Numeric(1). Minimum delay in seconds before each HTTP call
#'   (default `0`).
#' @param fetcher Optional fetch function passed to [query_sparql()].
#'
#' @return A `data.table` with columns `id` (PubChem CID) and `key` (InChIKey).
#' @export
#'
#' @examples
#' fetch_pubchem_qlever(character())
fetch_pubchem_qlever <- function(
  inchikeys,
  endpoint = "https://qlever.dev/api/pubchem",
  chunk_size = 25000L,
  min_chunk_size = 1000L,
  timeout = 600,
  max_retries = 3L,
  backoff_base = 1,
  min_delay = 0,
  fetcher = NULL
) {
  if (!is.character(inchikeys)) {
    stop("`inchikeys` must be a character vector.", call. = FALSE)
  }
  .assert_scalar_chr(endpoint, "endpoint")
  chunk_size <- .assert_positive_int(chunk_size, "chunk_size")
  min_chunk_size <- .assert_positive_int(min_chunk_size, "min_chunk_size")
  timeout <- .assert_positive_num(timeout, "timeout")
  max_retries <- .assert_positive_int(max_retries, "max_retries")
  backoff_base <- .assert_nonneg_num(backoff_base, "backoff_base")
  min_delay <- .assert_nonneg_num(min_delay, "min_delay")

  # Sorted keys keep each chunk within a small part of the server's index.
  keys <- sort(
    unique(inchikeys[validate_inchikey(inchikeys)]),
    method = "radix"
  )
  empty_dt <- .make_dt(id = character(), key = character())
  if (length(keys) == 0L) {
    return(empty_dt)
  }

  fetch_chunk <- function(chunk_keys) {
    sparql <- paste0(
      "PREFIX vocab: <http://rdf.ncbi.nlm.nih.gov/pubchem/vocabulary#>\n",
      "SELECT ?cid ?inchikey WHERE {\n",
      "  VALUES ?inchikey { ",
      paste0('"', chunk_keys, '"', collapse = " "),
      " }\n",
      "  ?cpd vocab:inchikey ?inchikey .\n",
      '  BIND(STRAFTER(STR(?cpd), "/compound/CID") AS ?cid)\n',
      "}\n"
    )
    dt <- query_sparql(
      sparql_query = sparql,
      endpoint = endpoint,
      fallback_endpoint = NULL,
      remove_url = FALSE,
      timeout = timeout,
      post = TRUE,
      max_retries = max_retries,
      backoff_base = backoff_base,
      min_delay = min_delay,
      fetcher = fetcher
    )
    data.table::setnames(dt, tolower(sub("^\\?+", "", names(dt))))
    .assert_data_frame_cols(dt, c("cid", "inchikey"), "qlever_pubchem")
    out <- .make_dt(
      id = trimws(as.character(dt[["cid"]])),
      key = trimws(as.character(dt[["inchikey"]]))
    )
    out[
      !is.na(out[["id"]]) &
        nzchar(out[["id"]]) &
        !is.na(out[["key"]]) &
        nzchar(out[["key"]])
    ]
  }

  fetch_resilient <- function(chunk_keys) {
    tryCatch(
      fetch_chunk(chunk_keys),
      error = function(e) {
        n <- length(chunk_keys)
        if (n <= min_chunk_size || n <= 1L || identical(e$status, 429L)) {
          stop(e)
        }
        split_at <- as.integer(ceiling(n / 2))
        data.table::rbindlist(
          list(
            fetch_resilient(chunk_keys[seq_len(split_at)]),
            fetch_resilient(chunk_keys[seq.int(split_at + 1L, n)])
          ),
          use.names = TRUE
        )
      }
    )
  }

  groups <- ceiling(seq_along(keys) / chunk_size)
  chunks <- split(keys, groups)
  combined <- data.table::rbindlist(
    lapply(chunks, fetch_resilient),
    use.names = TRUE
  )
  if (nrow(combined) == 0L) {
    return(empty_dt)
  }
  combined <- unique(combined)
  data.table::setorderv(combined, c("key", "id"))
  combined
}
