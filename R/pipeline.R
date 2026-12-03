#' Run the End-to-End Wikidata Curation Pipeline for One Database
#'
#' Queries existing Wikidata claims and structures, loads and validates the
#' external chemical source, plans QuickStatements additions and Ranker
#' deprecations, and optionally writes output files.
#'
#' @param database Character(1). Supported database key.
#' @param source_path Optional character(1) local path or URL overriding the
#'   registry source.
#' @param qs_path Optional character(1) output path for QuickStatements CSV;
#'   defaults to the registry path when `NULL`.
#' @param ranks_path Optional character(1) output path for Ranker commands;
#'   defaults to the registry path when `NULL`.
#' @param conflicts_path Optional character(1) output path for conflict CSV.
#' @param endpoint Character(1). Primary Wikidata SPARQL endpoint URL.
#' @param fallback_endpoint Character(1) or `NULL`. Fallback SPARQL endpoint.
#' @param match_mode Character(1). `"key"` (default) or `"pair"`.
#' @param conflict_policy Character(1). `"report"` (default) or `"exclude"`.
#'   Passed to [plan_curation()].
#' @param batch_size Optional integer(1) maximum rows per QuickStatements file.
#' @param timeout Numeric(1). HTTP timeout in seconds (default `600`).
#' @param max_retries Integer(1). Maximum HTTP attempts per request
#'   (default `3L`).
#' @param backoff_base Numeric(1). Base backoff delay in seconds (default `1`).
#' @param min_delay Numeric(1). Minimum delay before HTTP requests
#'   (default `0`).
#' @param write Logical(1). Write non-empty output files to disk
#'   (default `TRUE`).
#' @param fetcher Optional fetch function passed to [query_sparql()] and
#'   [read_external_source()] for offline testing.
#' @param cache_dir Optional character(1) directory path for caching downloaded
#'   upstream source dumps across runs (default `NULL`, disabled).
#' @param refresh Logical(1). Re-download cached upstream files even when
#'   already present in `cache_dir` (default `FALSE`).
#'
#' @return A `"wd_curation_plan"` object with an additional `written` element
#'   listing any generated output file paths.
#' @export
#'
#' @examples
#' tmp_src <- tempfile(fileext = ".tsv")
#' writeLines(
#'   c("npaid\tcompound_inchikey", "NPA000001\tBSYNRYMUTXBXSQ-UHFFFAOYSA-N"),
#'   tmp_src
#' )
#' mock_fetch <- function(url, destfile, ...) {
#'   if (grepl("P7746", url, fixed = TRUE)) {
#'     writeLines("structure,external_id,key,statement,statement_key", destfile)
#'   } else {
#'     writeLines(
#'       c("structure,key", "Q18216,BSYNRYMUTXBXSQ-UHFFFAOYSA-N"),
#'       destfile
#'     )
#'   }
#'   list(status_code = 200L, headers = list(), path = destfile)
#' }
#' res <- curate_database(
#'   "npatlas",
#'   source_path = tmp_src,
#'   write = FALSE,
#'   fetcher = mock_fetch
#' )
#' res$summary$n_additions
#' unlink(tmp_src)
curate_database <- function(
  database,
  source_path = NULL,
  qs_path = NULL,
  ranks_path = NULL,
  conflicts_path = NULL,
  endpoint = "https://query.wikidata.org/sparql",
  fallback_endpoint = "https://qlever.dev/api/wikidata",
  match_mode = c("key", "pair"),
  conflict_policy = c("report", "exclude"),
  batch_size = NULL,
  timeout = 600,
  max_retries = 3L,
  backoff_base = 1,
  min_delay = 0,
  write = TRUE,
  fetcher = NULL,
  cache_dir = NULL,
  refresh = FALSE
) {
  spec <- wd_database_spec(database)
  match_mode <- match.arg(match_mode)
  conflict_policy <- match.arg(conflict_policy)
  .assert_scalar_lgl(write, "write")
  if (!is.null(cache_dir)) {
    .assert_scalar_chr(cache_dir, "cache_dir")
  }
  .assert_scalar_lgl(refresh, "refresh")

  if (is.null(qs_path)) {
    qs_path <- spec$default_qs_path
  }
  if (is.null(ranks_path)) {
    ranks_path <- spec$default_ranks_path
  }

  wd_claims <- query_sparql(
    sparql_query = build_claims_sparql(spec$database),
    endpoint = endpoint,
    fallback_endpoint = fallback_endpoint,
    timeout = timeout,
    max_retries = max_retries,
    backoff_base = backoff_base,
    min_delay = min_delay,
    fetcher = fetcher
  )
  wd_structures <- query_sparql(
    sparql_query = build_structures_sparql(spec$match_type),
    endpoint = endpoint,
    fallback_endpoint = fallback_endpoint,
    timeout = timeout,
    max_retries = max_retries,
    backoff_base = backoff_base,
    min_delay = min_delay,
    fetcher = fetcher
  )

  struct_keys <- if ("key" %in% names(wd_structures)) {
    wd_structures[["key"]]
  } else {
    character()
  }

  external_data <- read_external_source(
    database = spec$database,
    path = source_path,
    inchikeys = struct_keys,
    timeout = timeout,
    max_retries = max_retries,
    backoff_base = backoff_base,
    min_delay = min_delay,
    fetcher = fetcher,
    cache_dir = cache_dir,
    refresh = refresh
  )

  plan <- plan_curation(
    external_data = external_data,
    wd_claims = wd_claims,
    wd_structures = wd_structures,
    database = spec$database,
    match_mode = match_mode,
    conflict_policy = conflict_policy
  )

  plan$written <- if (isTRUE(write)) {
    write_curation_outputs(
      plan = plan,
      qs_path = qs_path,
      ranks_path = ranks_path,
      conflicts_path = conflicts_path,
      batch_size = batch_size
    )
  } else {
    list(qs = character(), ranks = character(), conflicts = character())
  }
  plan
}

.parse_cli_flags <- function(args, default_database = NULL) {
  opts <- list(
    databases = character(),
    default_database = default_database,
    database_specified = FALSE,
    all = FALSE,
    source = NULL,
    qs_out = NULL,
    ranks_out = NULL,
    conflicts_out = NULL,
    endpoint = "https://query.wikidata.org/sparql",
    match_mode = "key",
    conflict_policy = "report",
    batch_size = NULL,
    cache_dir = NULL,
    refresh = FALSE,
    dry_run = FALSE,
    list_databases = FALSE,
    help = FALSE
  )

  for (arg in args) {
    if (arg %in% c("-h", "--help")) {
      opts$help <- TRUE
    } else if (identical(arg, "--list-databases")) {
      opts$list_databases <- TRUE
    } else if (identical(arg, "--all")) {
      opts$all <- TRUE
    } else if (identical(arg, "--dry-run")) {
      opts$dry_run <- TRUE
    } else if (identical(arg, "--refresh")) {
      opts$refresh <- TRUE
    } else if (startsWith(arg, "--database=")) {
      opts$databases <- c(opts$databases, sub("^--database=", "", arg))
      opts$database_specified <- TRUE
    } else if (startsWith(arg, "--source=")) {
      opts$source <- sub("^--source=", "", arg)
    } else if (startsWith(arg, "--qs-out=")) {
      opts$qs_out <- sub("^--qs-out=", "", arg)
    } else if (startsWith(arg, "--ranks-out=")) {
      opts$ranks_out <- sub("^--ranks-out=", "", arg)
    } else if (startsWith(arg, "--conflicts-out=")) {
      opts$conflicts_out <- sub("^--conflicts-out=", "", arg)
    } else if (startsWith(arg, "--endpoint=")) {
      opts$endpoint <- sub("^--endpoint=", "", arg)
    } else if (startsWith(arg, "--match-mode=")) {
      opts$match_mode <- sub("^--match-mode=", "", arg)
    } else if (startsWith(arg, "--conflict-policy=")) {
      opts$conflict_policy <- sub("^--conflict-policy=", "", arg)
    } else if (startsWith(arg, "--cache-dir=")) {
      opts$cache_dir <- sub("^--cache-dir=", "", arg)
    } else if (startsWith(arg, "--batch-size=")) {
      raw_bs <- trimws(sub("^--batch-size=", "", arg))
      if (!grepl("^[1-9][0-9]*$", raw_bs, perl = TRUE)) {
        stop("Invalid `--batch-size=` value: ", arg, call. = FALSE)
      }
      opts$batch_size <- as.integer(raw_bs)
    } else {
      stop("Unknown CLI argument: ", arg, call. = FALSE)
    }
  }
  opts
}

.resolve_cli_databases <- function(opts) {
  if (isTRUE(opts$all) && isTRUE(opts$database_specified)) {
    stop("Cannot combine `--all` with `--database=`.", call. = FALSE)
  }
  if (isTRUE(opts$all)) {
    return(wd_database_registry()$database)
  }
  if (length(opts$databases) > 0L) {
    split_dbs <- unlist(strsplit(opts$databases, ",", fixed = TRUE))
    trimmed <- trimws(split_dbs)
    trimmed <- trimmed[nzchar(trimmed)]
    if (length(trimmed) == 0L) {
      stop("`--database=` must specify at least one database.", call. = FALSE)
    }
    return(unique(trimmed))
  }
  if (!is.null(opts$default_database)) {
    return(opts$default_database)
  }
  stop(
    paste0(
      "`--database=<name>` or `--all` is required when no default database ",
      "is set."
    ),
    call. = FALSE
  )
}

#' CLI Entrypoint for Wikidata Chemical Curation Scripts
#'
#' Parses command-line flags and runs [curate_database()] for one or more
#' databases (or lists supported databases / prints CLI usage).
#'
#' @param args Character vector of CLI arguments (default
#'   `commandArgs(trailingOnly = TRUE)`).
#' @param default_database Optional character(1) database key used when
#'   `--database=` and `--all` are omitted.
#' @param fetcher Optional fetch function passed to [curate_database()] for
#'   testing.
#'
#' @return Invisibly returns the `"wd_curation_plan"` object for a single
#'   database, a `list(plans = ..., summary = ...)` when running multiple
#'   databases or `--all`, or the registry `data.frame` / help lines for
#'   `--list-databases` and `--help`.
#' @export
#'
#' @examples
#' run_curation_cli(c("--list-databases"))
run_curation_cli <- function(
  args = commandArgs(trailingOnly = TRUE),
  default_database = NULL,
  fetcher = NULL
) {
  if (!is.character(args)) {
    stop("`args` must be a character vector.", call. = FALSE)
  }
  opts <- .parse_cli_flags(args, default_database = default_database)

  if (isTRUE(opts$help)) {
    usage <- c(
      "Usage: Rscript wd_curate.R [options]",
      "       Rscript wd_add_<db>_ids.R [options]",
      "Options:",
      "  --database=<name[,name2]> Supported database key(s)",
      "  --all                     Run all supported databases in sequence",
      "  --source=<path|url>       Override external source file or URL",
      "  --qs-out=<path>           Output CSV path for QuickStatements",
      "  --ranks-out=<path>        Output file path for Ranker deprecations",
      "  --conflicts-out=<path>    Output CSV path for detected conflicts",
      "  --endpoint=<url>          Primary SPARQL endpoint URL",
      "  --match-mode=<key|pair>   Reconciliation mode (default: key)",
      paste0(
        "  --conflict-policy=<mode>  Conflict handling: report or exclude ",
        "(default: report)"
      ),
      "  --batch-size=<int>        Split QuickStatements CSV every N rows",
      "  --cache-dir=<dir>         Cache downloaded upstream sources in <dir>",
      "  --refresh                 Re-download cached upstream sources",
      "  --dry-run                 Plan without writing output files",
      "  --list-databases          Show supported databases and exit",
      "  --help, -h                Show this help message and exit"
    )
    cat(paste(usage, collapse = "\n"), "\n", sep = "")
    return(invisible(usage))
  }

  if (isTRUE(opts$list_databases)) {
    reg <- wd_database_registry()
    lines <- sprintf(
      "%-12s %-6s %-9s %s",
      reg$database,
      reg$property,
      reg$match_type,
      reg$source_format
    )
    cat(paste(lines, collapse = "\n"), "\n", sep = "")
    return(invisible(reg))
  }

  databases <- .resolve_cli_databases(opts)
  if (length(databases) == 1L) {
    return(curate_database(
      database = databases[1L],
      source_path = opts$source,
      qs_path = opts$qs_out,
      ranks_path = opts$ranks_out,
      conflicts_path = opts$conflicts_out,
      endpoint = opts$endpoint,
      match_mode = opts$match_mode,
      conflict_policy = opts$conflict_policy,
      batch_size = opts$batch_size,
      write = !isTRUE(opts$dry_run),
      fetcher = fetcher,
      cache_dir = opts$cache_dir,
      refresh = opts$refresh
    ))
  }

  has_single_overrides <- !is.null(opts$source) ||
    !is.null(opts$qs_out) ||
    !is.null(opts$ranks_out) ||
    !is.null(opts$conflicts_out)
  if (has_single_overrides) {
    stop(
      paste0(
        "Single-database overrides (--source, --qs-out, --ranks-out, ",
        "--conflicts-out) cannot be used with multiple databases."
      ),
      call. = FALSE
    )
  }

  plans <- vector("list", length(databases))
  names(plans) <- databases
  for (db in databases) {
    plans[[db]] <- curate_database(
      database = db,
      endpoint = opts$endpoint,
      match_mode = opts$match_mode,
      conflict_policy = opts$conflict_policy,
      batch_size = opts$batch_size,
      write = !isTRUE(opts$dry_run),
      fetcher = fetcher,
      cache_dir = opts$cache_dir,
      refresh = opts$refresh
    )
  }

  summary_dt <- data.table::rbindlist(
    lapply(plans, function(p) {
      .make_dt(
        database = p$database,
        property = p$property,
        n_external_valid = as.integer(p$summary$n_external_valid),
        n_wd_claims = as.integer(p$summary$n_wd_claims),
        n_unreferenced_claims = as.integer(p$summary$n_unreferenced_claims),
        n_additions = as.integer(p$summary$n_additions),
        n_deprecations = as.integer(p$summary$n_deprecations),
        n_conflicts = as.integer(p$summary$n_conflicts)
      )
    }),
    use.names = TRUE
  )

  header <- sprintf(
    "%-12s %-7s %10s %10s %12s %10s %12s %10s",
    "database",
    "prop",
    "ext_valid",
    "wd_claims",
    "unreferenced",
    "additions",
    "deprecations",
    "conflicts"
  )
  rows <- sprintf(
    "%-12s %-7s %10d %10d %12d %10d %12d %10d",
    summary_dt[["database"]],
    summary_dt[["property"]],
    summary_dt[["n_external_valid"]],
    summary_dt[["n_wd_claims"]],
    summary_dt[["n_unreferenced_claims"]],
    summary_dt[["n_additions"]],
    summary_dt[["n_deprecations"]],
    summary_dt[["n_conflicts"]]
  )
  cat(paste(c(header, rows), collapse = "\n"), "\n", sep = "")
  invisible(list(plans = plans, summary = summary_dt))
}
