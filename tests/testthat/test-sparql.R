test_that("SPARQL builders include expected properties and optional mapping", {
  q_pub <- build_claims_sparql("pubchem")
  expect_true(grepl("p:P662", q_pub, fixed = TRUE))
  expect_true(grepl("wdt:P235", q_pub, fixed = TRUE))
  expect_true(grepl("wikibase:rank ?rank", q_pub, fixed = TRUE))
  expect_false(grepl("pq:P4390", q_pub, fixed = TRUE))

  q_chebi <- build_claims_sparql("chebi")
  expect_true(grepl("p:P683", q_chebi, fixed = TRUE))
  expect_true(grepl("wdt:P234", q_chebi, fixed = TRUE))
  expect_true(grepl("pq:P4390 ?mapping_type", q_chebi, fixed = TRUE))

  q_ik <- build_structures_sparql("inchikey")
  expect_true(grepl("wdt:P235", q_ik, fixed = TRUE))
  q_in <- build_structures_sparql("inchi")
  expect_true(grepl("wdt:P234", q_in, fixed = TRUE))
})

test_that("query_sparql parses CSV and strips Wikidata prefixes", {
  mock_fetch <- function(url, destfile, headers, ...) {
    expect_match(headers[["Accept"]], "text/csv")
    writeLines(
      c(
        "structure,key",
        "http://www.wikidata.org/entity/Q18216,BSYNRYMUTXBXSQ-UHFFFAOYSA-N"
      ),
      destfile
    )
    list(status_code = 200L, headers = list(), path = destfile)
  }

  res <- query_sparql("SELECT * WHERE {}", fetcher = mock_fetch)
  expect_s3_class(res, "data.table")
  expect_identical(res$structure, "Q18216")
  expect_identical(res$key, "BSYNRYMUTXBXSQ-UHFFFAOYSA-N")
})

test_that("query_sparql falls back from CSV to TSV and unwraps RDF terms", {
  state <- new.env(parent = emptyenv())
  state$calls <- 0L
  mock_fetch <- function(url, destfile, headers, ...) {
    state$calls <- state$calls + 1L
    if (grepl("text/csv", headers[["Accept"]], fixed = TRUE)) {
      writeLines("<html>bad gateway</html>", destfile)
      return(list(status_code = 200L, headers = list(), path = destfile))
    }
    writeLines(
      c(
        "?structure\t?key",
        "<http://www.wikidata.org/entity/Q42>\t\"BSYNRYMUTXBXSQ-UHFFFAOYSA-N\""
      ),
      destfile
    )
    list(status_code = 200L, headers = list(), path = destfile)
  }

  res <- query_sparql(
    "SELECT * WHERE {}",
    fallback_endpoint = NULL,
    backoff_base = 0,
    fetcher = mock_fetch
  )
  expect_equal(state$calls, 2L)
  expect_identical(names(res), c("structure", "key"))
  expect_identical(res$structure, "Q42")
  expect_identical(res$key, "BSYNRYMUTXBXSQ-UHFFFAOYSA-N")
})

test_that("query_sparql retries HTTP 429/503 and falls back to QLever POST", {
  state <- new.env(parent = emptyenv())
  state$attempts <- character()
  mock_fetch <- function(url, destfile, headers, post, postfields, ...) {
    state$attempts <- c(
      state$attempts,
      paste0(if (post) "POST:" else "GET:", url)
    )
    if (grepl("query.wikidata.org", url, fixed = TRUE)) {
      writeLines("rate limited", destfile)
      return(list(
        status_code = 429L,
        headers = list("Retry-After" = "0"),
        path = destfile
      ))
    }
    writeLines(c("structure,key", "Q42,KEY1"), destfile)
    list(status_code = 200L, headers = list(), path = destfile)
  }

  expect_warning(
    res <- query_sparql(
      "SELECT * WHERE {}",
      max_retries = 2L,
      backoff_base = 0,
      fetcher = mock_fetch
    ),
    "retrying fallback"
  )
  expect_identical(res$structure, "Q42")
  expect_true(
    any(grepl("^POST:https://qlever\\.dev/api/wikidata", state$attempts))
  )
})

test_that("query_sparql fails fast on HTTP 400 and rejects invalid args", {
  mock_400 <- function(url, destfile, ...) {
    writeLines("Malformed SPARQL syntax", destfile)
    list(status_code = 400L, headers = list(), path = destfile)
  }
  expect_error(
    query_sparql(
      "BAD",
      fallback_endpoint = NULL,
      max_retries = 3L,
      fetcher = mock_400
    ),
    "HTTP 400"
  )

  expect_error(query_sparql(""), "must not be empty")
  expect_error(query_sparql("Q", timeout = NaN), "positive numeric")
  expect_error(query_sparql("Q", timeout = Inf), "positive numeric")
  expect_error(query_sparql("Q", max_retries = 0L), "positive integer")
  expect_error(query_sparql("Q", backoff_base = -1), "non-negative")
})

test_that("fetch_pubchem_qlever chunks, bisects failures, and validates", {
  keys <- c(
    "BSYNRYMUTXBXSQ-UHFFFAOYSA-N",
    "RYYVLZVUVIJVGH-UHFFFAOYSA-N",
    "ZKHQWZAMYRWXGA-KQYNXXCUSA-N",
    "NOT-A-VALID-KEY"
  )

  state <- new.env(parent = emptyenv())
  state$calls <- integer()
  mock_fetch <- function(url, destfile, postfields, ...) {
    q <- curl::curl_unescape(sub("^query=", "", postfields))
    matched <- keys[vapply(
      keys,
      function(k) grepl(k, q, fixed = TRUE),
      logical(1L)
    )]
    state$calls <- c(state$calls, length(matched))
    if (length(matched) > 1L) {
      writeLines('{"status": "ERROR"}', destfile)
      return(list(status_code = 200L, headers = list(), path = destfile))
    }
    cid <- switch(
      matched[1L],
      "BSYNRYMUTXBXSQ-UHFFFAOYSA-N" = "2244",
      "RYYVLZVUVIJVGH-UHFFFAOYSA-N" = "2519",
      "5957"
    )
    writeLines(c("cid,inchikey", paste0(cid, ",", matched[1L])), destfile)
    list(status_code = 200L, headers = list(), path = destfile)
  }

  res <- fetch_pubchem_qlever(
    inchikeys = keys,
    chunk_size = 3L,
    min_chunk_size = 1L,
    max_retries = 1L,
    backoff_base = 0,
    fetcher = mock_fetch
  )
  expect_equal(nrow(res), 3L)
  expect_identical(names(res), c("id", "key"))
  expect_true(all(c("2244", "2519", "5957") %in% res$id))
  expect_true(state$calls[1L] == 3L)

  expect_error(
    fetch_pubchem_qlever(
      inchikeys = keys[1:2],
      chunk_size = 2L,
      min_chunk_size = 2L,
      max_retries = 1L,
      backoff_base = 0,
      fetcher = mock_fetch
    ),
    "non-tabular"
  )

  empty <- fetch_pubchem_qlever(character())
  expect_equal(nrow(empty), 0L)
})

test_that("query_sparql handles empty payloads, errors, and retry limits", {
  mock_empty <- function(url, destfile, ...) {
    file.create(destfile)
    list(status_code = 200L, headers = list(), path = destfile)
  }
  expect_error(
    query_sparql(
      "SELECT * WHERE {}",
      fallback_endpoint = NULL,
      max_retries = 1L,
      fetcher = mock_empty
    ),
    "empty response"
  )

  mock_ws <- function(url, destfile, ...) {
    writeLines("   ", destfile)
    list(status_code = 200L, headers = list(), path = destfile)
  }
  expect_error(
    query_sparql(
      "SELECT * WHERE {}",
      fallback_endpoint = NULL,
      max_retries = 1L,
      fetcher = mock_ws
    ),
    "empty response"
  )

  state <- new.env(parent = emptyenv())
  state$calls <- 0L
  mock_503 <- function(url, destfile, ...) {
    state$calls <- state$calls + 1L
    writeLines("service unavailable", destfile)
    list(status_code = 503L, headers = list(), path = destfile)
  }
  expect_error(
    query_sparql(
      "SELECT * WHERE {}",
      fallback_endpoint = NULL,
      max_retries = 2L,
      backoff_base = 0,
      min_delay = 0.001,
      fetcher = mock_503
    ),
    "HTTP 503.*service unavailable"
  )
  expect_equal(state$calls, 2L)

  mock_500_no_file <- function(url, destfile, ...) {
    list(status_code = 500L, headers = list(), path = destfile)
  }
  expect_error(
    query_sparql(
      "SELECT * WHERE {}",
      fallback_endpoint = NULL,
      max_retries = 1L,
      fetcher = mock_500_no_file
    ),
    "HTTP 500"
  )

  mock_throw <- function(url, destfile, ...) {
    stop("connection reset")
  }
  expect_error(
    query_sparql(
      "SELECT * WHERE {}",
      fallback_endpoint = NULL,
      max_retries = 2L,
      backoff_base = 0,
      fetcher = mock_throw
    ),
    "failed after 2 attempt"
  )

  mock_null_status <- function(url, destfile, ...) {
    writeLines(c("structure,key", "Q42,KEY1"), destfile)
    list(status_code = NULL, headers = list(), path = destfile)
  }
  res_null <- query_sparql(
    "SELECT * WHERE {}",
    fallback_endpoint = NULL,
    fetcher = mock_null_status
  )
  expect_identical(res_null$structure, "Q42")

  mock_missing_file <- function(url, destfile, ...) {
    list(status_code = 200L, headers = list(), path = destfile)
  }
  expect_error(
    query_sparql(
      "SELECT * WHERE {}",
      fallback_endpoint = NULL,
      max_retries = 1L,
      fetcher = mock_missing_file
    ),
    "without creating output file"
  )
})

test_that("fetch_pubchem_qlever handles empty and mismatched schemas", {
  expect_error(fetch_pubchem_qlever(123), "character vector")

  mock_header_only <- function(url, destfile, ...) {
    writeLines("cid,inchikey", destfile)
    list(status_code = 200L, headers = list(), path = destfile)
  }
  res_empty <- fetch_pubchem_qlever(
    "BSYNRYMUTXBXSQ-UHFFFAOYSA-N",
    fetcher = mock_header_only
  )
  expect_equal(nrow(res_empty), 0L)
  expect_identical(names(res_empty), c("id", "key"))

  mock_zero_col <- function(url, destfile, ...) {
    writeLines("   ", destfile)
    list(status_code = 200L, headers = list(), path = destfile)
  }
  expect_error(
    fetch_pubchem_qlever(
      "BSYNRYMUTXBXSQ-UHFFFAOYSA-N",
      min_chunk_size = 1000L,
      fetcher = mock_zero_col
    ),
    "empty response"
  )

  mock_bad_schema <- function(url, destfile, ...) {
    writeLines(c("foo,bar", "1,2"), destfile)
    list(status_code = 200L, headers = list(), path = destfile)
  }
  expect_error(
    fetch_pubchem_qlever(
      "BSYNRYMUTXBXSQ-UHFFFAOYSA-N",
      min_chunk_size = 1000L,
      fetcher = mock_bad_schema
    ),
    "missing required column"
  )
})

test_that("query_sparql rejects results cut off by a server-side timeout", {
  # WDQS answers 200, streams rows, then appends a Java stack trace.
  trace <- c(
    "java.util.concurrent.TimeoutException",
    "\tat java.util.concurrent.FutureTask.get(FutureTask.java:205)",
    "\tat java.lang.Thread.run(Thread.java:750)"
  )
  partial <- list(
    c("structure,key", "Q1,K1", paste0("Q2,K", trace[1L]), trace[-1L]),
    c("key", "K1", trace),
    c("structure,key", "Q1,K1", paste0("Q2,\"K", trace[1L]), trace[-1L])
  )
  for (lines in partial) {
    mock_fetch <- function(url, destfile, ...) {
      writeLines(lines, destfile)
      list(status_code = 200L, headers = list(), path = destfile)
    }
    expect_error(
      query_sparql("Q", fallback_endpoint = NULL, fetcher = mock_fetch),
      "incomplete"
    )
  }
})

test_that("requests that cannot succeed are not repeated", {
  state <- new.env(parent = emptyenv())
  mock_status <- function(status, body) {
    state$calls <- 0L
    function(url, destfile, ...) {
      state$calls <- state$calls + 1L
      writeLines(body, destfile)
      list(status_code = status, headers = list(), path = destfile)
    }
  }
  fetch <- function(fetcher) {
    query_sparql(
      "Q",
      fallback_endpoint = NULL,
      backoff_base = 0,
      fetcher = fetcher
    )
  }

  timeout <- c("SPARQL-QUERY: Q", "java.util.concurrent.TimeoutException")
  expect_error(fetch(mock_status(500L, timeout)), "HTTP 500")
  expect_equal(state$calls, 1L)

  partial <- c("key", "K1", "\tat java.lang.Thread.run(Thread.java:750)")
  expect_error(fetch(mock_status(200L, partial)), "incomplete")
  expect_equal(state$calls, 1L)

  expect_error(
    fetch_pubchem_qlever(
      c("BSYNRYMUTXBXSQ-UHFFFAOYSA-N", "RYYVLZVUVIJVGH-UHFFFAOYSA-N"),
      min_chunk_size = 1L,
      max_retries = 1L,
      fetcher = mock_status(429L, "query budget used up")
    ),
    "HTTP 429"
  )
  expect_equal(state$calls, 1L)
})

test_that("PubChem chunks hold neighbouring keys and avoid the CID join", {
  keys <- c(
    "ZKHQWZAMYRWXGA-KQYNXXCUSA-N",
    "BSYNRYMUTXBXSQ-UHFFFAOYSA-N",
    "RYYVLZVUVIJVGH-UHFFFAOYSA-N"
  )
  state <- new.env(parent = emptyenv())
  state$queries <- character()
  fetch_pubchem_qlever(
    keys,
    chunk_size = 2L,
    fetcher = function(url, destfile, postfields, ...) {
      state$queries <- c(state$queries, curl::curl_unescape(postfields))
      writeLines("cid,inchikey", destfile)
      list(status_code = 200L, headers = list(), path = destfile)
    }
  )
  expect_match(state$queries[1L], paste(keys[2L], keys[3L], sep = '" "'))
  expect_match(state$queries[2L], keys[1L], fixed = TRUE)
  expect_false(any(grepl("dcterms:identifier", state$queries, fixed = TRUE)))
})

test_that("rate limiting without Retry-After waits longer than an error", {
  expect_equal(.retry_delay_seconds(list(), 1L, 1, status = 503L), 1)
  expect_equal(.retry_delay_seconds(list(), 2L, 1, status = 429L), 120)
  expect_equal(
    .retry_delay_seconds(list("Retry-After" = "7"), 1L, 1, status = 429L),
    7
  )
  # A server that refuses again was too optimistic about its own window.
  expect_equal(
    .retry_delay_seconds(list("Retry-After" = "1"), 3L, 1, status = 429L),
    120
  )
  expect_equal(
    .retry_delay_seconds(list("Retry-After" = "900"), 3L, 1, status = 429L),
    900
  )
})
