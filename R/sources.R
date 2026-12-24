#' Parse Chemical Records from SDF Lines
#'
#' Extracts identifier and structure key fields per `$$$$`-delimited SDF record
#' safely, preventing column misalignment when individual records omit tags.
#'
#' @param lines Character vector of lines read from an SDF file.
#' @param id_tag Character(1). SDF data header preceding the identifier value.
#' @param key_tag Character(1). SDF data header preceding the structure key
#'   value.
#'
#' @return A `data.table` with character columns `id` and `key`.
#' @export
#'
#' @examples
#' sdf <- c("mol1", "$$$$", "> <DATABASE_ID>", "HMDB0000001", "$$$$")
#' parse_sdf_records(sdf)
parse_sdf_records <- function(
  lines,
  id_tag = "> <DATABASE_ID>",
  key_tag = "> <INCHI_KEY>"
) {
  if (!is.character(lines)) {
    stop("`lines` must be a character vector.", call. = FALSE)
  }
  .assert_scalar_chr(id_tag, "id_tag")
  .assert_scalar_chr(key_tag, "key_tag")

  empty_dt <- .make_dt(id = character(), key = character())
  if (length(lines) == 0L) {
    return(empty_dt)
  }

  delim <- lines == "$$$$"
  rec_id <- cumsum(delim) + 1L
  n_rec <- max(rec_id)

  extract_tag <- function(tag) {
    vals <- rep(NA_character_, n_rec)
    idx <- which(lines == tag)
    idx <- idx[idx < length(lines)]
    if (length(idx) == 0L) {
      return(vals)
    }
    raw_vals <- trimws(lines[idx + 1L])
    raw_vals[raw_vals == "" | raw_vals == "$$$$"] <- NA_character_
    recs <- rec_id[idx]
    keep <- !duplicated(recs)
    vals[recs[keep]] <- raw_vals[keep]
    vals
  }

  out <- .make_dt(
    id = extract_tag(id_tag),
    key = extract_tag(key_tag)
  )
  out[!is.na(out[["id"]]) & !is.na(out[["key"]])]
}

#' Download an External Source File with Retry
#'
#' Downloads `url` to `destfile` using [curl::curl_fetch_disk()] (or a custom
#' `fetcher`) with exponential backoff on HTTP 429/5xx errors.
#'
#' @param url Character(1). Source URL.
#' @param destfile Character(1). Destination path on disk.
#' @param timeout Numeric(1). Request timeout in seconds (default `600`).
#' @param max_retries Integer(1). Maximum HTTP attempts (default `3L`).
#' @param backoff_base Numeric(1). Base backoff delay in seconds (default `1`).
#' @param agent Character(1). HTTP `User-Agent` header.
#' @param fetcher Optional fetch function for testing.
#'
#' @return Character(1) `destfile` path.
#' @export
#'
#' @examples
#' tmp <- tempfile()
#' mock <- function(url, destfile, ...) {
#'   writeLines("ok", destfile)
#'   list(status_code = 200L, headers = list(), path = destfile)
#' }
#' download_source(
#'   "https://example.org/data.tsv",
#'   destfile = tmp,
#'   fetcher = mock
#' )
#' unlink(tmp)
download_source <- function(
  url,
  destfile = tempfile(),
  timeout = 600,
  max_retries = 3L,
  backoff_base = 1,
  agent = "wdCurationR (https://github.com/Adafede/wd-curation-r)",
  fetcher = NULL
) {
  .assert_scalar_chr(url, "url")
  .assert_scalar_chr(destfile, "destfile")
  timeout <- .assert_positive_num(timeout, "timeout")
  max_retries <- .assert_positive_int(max_retries, "max_retries")
  backoff_base <- .assert_nonneg_num(backoff_base, "backoff_base")
  .assert_scalar_chr(agent, "agent")

  dir_out <- dirname(destfile)
  if (!dir.exists(dir_out)) {
    dir.create(dir_out, recursive = TRUE)
  }

  .perform_fetch_with_retry(
    url = url,
    destfile = destfile,
    headers = c("User-Agent" = agent),
    timeout = timeout,
    post = FALSE,
    postfields = NULL,
    max_retries = max_retries,
    backoff_base = backoff_base,
    min_delay = 0,
    fetcher = fetcher
  )
  destfile
}

.clean_source_table <- function(id, key) {
  dt <- .make_dt(
    id = trimws(as.character(id)),
    key = trimws(as.character(key))
  )
  keep <- !is.na(dt[["id"]]) &
    nzchar(dt[["id"]]) &
    !is.na(dt[["key"]]) &
    nzchar(dt[["key"]])
  dt <- unique(dt[keep])
  if (nrow(dt) > 0L) {
    data.table::setorderv(dt, c("key", "id"))
  }
  dt
}

.is_gzip_file <- function(path) {
  con <- file(path, open = "rb")
  on.exit(close(con), add = TRUE)
  magic <- readBin(con, what = "raw", n = 2L)
  identical(magic, as.raw(c(0x1fL, 0x8bL)))
}

.decompress_gzip_to <- function(src, dest) {
  in_con <- gzfile(src, open = "rb")
  on.exit(close(in_con), add = TRUE)
  out_con <- file(dest, open = "wb")
  on.exit(close(out_con), add = TRUE)
  repeat {
    chunk <- readBin(in_con, what = "raw", n = 1048576L)
    if (length(chunk) == 0L) {
      break
    }
    writeBin(chunk, out_con)
  }
  dest
}

.fread_complete <- function(...) {
  state <- new.env(parent = emptyenv())
  # An error raised inside fread() would corrupt the next fread() call.
  dt <- withCallingHandlers(
    data.table::fread(...),
    warning = function(w) {
      if (grepl("Stopped early|Discarded", conditionMessage(w))) {
        state$problem <- conditionMessage(w)
        invokeRestart("muffleWarning")
      }
    }
  )
  if (!is.null(state$problem)) {
    stop("Table is incomplete or malformed: ", state$problem, call. = FALSE)
  }
  dt
}

.fread_source <- function(path, select = NULL) {
  read_path <- path
  if (.is_gzip_file(path) || grepl("\\.gz$", path, ignore.case = TRUE)) {
    read_path <- tempfile(fileext = ".txt")
    on.exit(unlink(read_path), add = TRUE)
    .decompress_gzip_to(path, read_path)
  }
  if (is.null(select)) {
    .fread_complete(
      file = read_path,
      showProgress = FALSE,
      data.table = TRUE,
      colClasses = "character"
    )
  } else {
    .fread_complete(
      file = read_path,
      select = select,
      showProgress = FALSE,
      data.table = TRUE,
      colClasses = "character"
    )
  }
}

.read_chebi_tsv <- function(path) {
  dt <- .fread_source(path)
  .assert_data_frame_cols(
    dt,
    c("compound_id", "standard_inchi", "molfile"),
    "chebi_source"
  )
  keep <- !grepl("M  STY", dt[["molfile"]], fixed = TRUE) &
    !is.na(dt[["standard_inchi"]]) &
    nzchar(trimws(dt[["standard_inchi"]]))
  .clean_source_table(
    id = dt[["compound_id"]][keep],
    key = dt[["standard_inchi"]][keep]
  )
}

.read_drugbank_csv <- function(path) {
  dt <- .fread_source(path, select = c("DrugBank ID", "Standard InChI Key"))
  .assert_data_frame_cols(
    dt,
    c("DrugBank ID", "Standard InChI Key"),
    "drugbank_source"
  )
  .clean_source_table(
    id = dt[["DrugBank ID"]],
    key = dt[["Standard InChI Key"]]
  )
}

.read_npatlas_tsv <- function(path) {
  dt <- .fread_source(path, select = c("npaid", "compound_inchikey"))
  .assert_data_frame_cols(
    dt,
    c("npaid", "compound_inchikey"),
    "npatlas_source"
  )
  .clean_source_table(
    id = dt[["npaid"]],
    key = dt[["compound_inchikey"]]
  )
}

.read_swisslipids_tsv <- function(path) {
  dt <- .fread_source(path, select = c("Lipid ID", "InChI key (pH7.3)"))
  .assert_data_frame_cols(
    dt,
    c("Lipid ID", "InChI key (pH7.3)"),
    "swisslipids_source"
  )
  keys <- sub("^InChIKey=", "", dt[["InChI key (pH7.3)"]], perl = TRUE)
  keys[keys == "-"] <- NA_character_
  .clean_source_table(id = dt[["Lipid ID"]], key = keys)
}

.read_sdf_stream <- function(
  path,
  chunk_lines = 100000L,
  id_tag = "> <DATABASE_ID>",
  key_tag = "> <INCHI_KEY>"
) {
  chunk_lines <- .assert_positive_int(chunk_lines, "chunk_lines")
  con <- file(path, open = "r", encoding = "UTF-8")
  on.exit(close(con), add = TRUE)

  parts <- list()
  carry <- character()
  repeat {
    chunk <- readLines(con, n = chunk_lines, warn = FALSE)
    if (length(chunk) == 0L) {
      break
    }
    buf <- if (length(carry) > 0L) c(carry, chunk) else chunk
    delim_idx <- which(buf == "$$$$")
    if (length(delim_idx) == 0L) {
      carry <- buf
      next
    }
    last_delim <- delim_idx[length(delim_idx)]
    parsed <- parse_sdf_records(
      buf[seq_len(last_delim)],
      id_tag = id_tag,
      key_tag = key_tag
    )
    if (nrow(parsed) > 0L) {
      parts[[length(parts) + 1L]] <- parsed
    }
    carry <- if (last_delim < length(buf)) {
      buf[seq.int(last_delim + 1L, length(buf))]
    } else {
      character()
    }
  }
  if (length(carry) > 0L) {
    parsed <- parse_sdf_records(carry, id_tag = id_tag, key_tag = key_tag)
    if (nrow(parsed) > 0L) {
      parts[[length(parts) + 1L]] <- parsed
    }
  }
  if (length(parts) == 0L) {
    return(.make_dt(id = character(), key = character()))
  }
  data.table::rbindlist(parts, use.names = TRUE)
}

.read_zip_sdf <- function(path, chunk_lines = 100000L) {
  exdir <- tempfile("wd_sdf_")
  dir.create(exdir, recursive = TRUE)
  on.exit(unlink(exdir, recursive = TRUE), add = TRUE)

  members <- utils::unzip(zipfile = path, list = TRUE)$Name
  sdf_files <- members[grepl("\\.sdf$", members, ignore.case = TRUE)]
  if (length(sdf_files) == 0L) {
    stop("No .sdf file found inside zip archive: ", path, call. = FALSE)
  }
  extracted <- utils::unzip(zipfile = path, files = sdf_files, exdir = exdir)
  parts <- lapply(extracted, function(f) {
    .read_sdf_stream(f, chunk_lines = chunk_lines)
  })
  dt <- data.table::rbindlist(parts, use.names = TRUE)
  .clean_source_table(id = dt[["id"]], key = dt[["key"]])
}

.read_zip_unii <- function(path) {
  exdir <- tempfile("wd_unii_")
  dir.create(exdir, recursive = TRUE)
  on.exit(unlink(exdir, recursive = TRUE), add = TRUE)

  members <- utils::unzip(zipfile = path, list = TRUE)$Name
  target <- members[grepl("^UNII_Records_.*\\.txt$", basename(members))]
  if (length(target) == 0L) {
    stop(
      "No UNII_Records_*.txt file found inside zip archive: ",
      path,
      call. = FALSE
    )
  }
  extracted <- utils::unzip(zipfile = path, files = target[1L], exdir = exdir)
  dt <- .fread_source(extracted[1L], select = c("UNII", "INCHIKEY"))
  .assert_data_frame_cols(dt, c("UNII", "INCHIKEY"), "unii_source")
  .clean_source_table(id = dt[["UNII"]], key = dt[["INCHIKEY"]])
}

.read_zip_dsstox <- function(path) {
  if (!requireNamespace("readxl", quietly = TRUE)) {
    stop(
      "Package `readxl` is required to read DSSTox Excel archives.",
      call. = FALSE
    )
  }
  exdir <- tempfile("wd_dsstox_")
  dir.create(exdir, recursive = TRUE)
  on.exit(unlink(exdir, recursive = TRUE), add = TRUE)

  members <- utils::unzip(zipfile = path, list = TRUE)$Name
  xlsx_files <- members[grepl("\\.xlsx$", members, ignore.case = TRUE)]
  if (length(xlsx_files) == 0L) {
    stop("No .xlsx files found inside zip archive: ", path, call. = FALSE)
  }
  extracted <- utils::unzip(zipfile = path, files = xlsx_files, exdir = exdir)
  parts <- lapply(extracted, function(f) {
    df <- as.data.frame(readxl::read_xlsx(f), stringsAsFactors = FALSE)
    .assert_data_frame_cols(df, c("DTXSID", "INCHIKEY"), basename(f))
    .make_dt(
      id = as.character(df[["DTXSID"]]),
      key = as.character(df[["INCHIKEY"]])
    )
  })
  dt <- data.table::rbindlist(parts, use.names = TRUE)
  .clean_source_table(id = dt[["id"]], key = dt[["key"]])
}

.read_surechembl_parquet <- function(path, inchikeys = NULL) {
  if (
    !requireNamespace("DBI", quietly = TRUE) ||
      !requireNamespace("duckdb", quietly = TRUE)
  ) {
    stop(
      "Packages `DBI` and `duckdb` are required to read SureChEMBL parquet.",
      call. = FALSE
    )
  }
  con <- DBI::dbConnect(duckdb::duckdb(), dbdir = ":memory:")
  on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

  escaped_path <- gsub("'", "''", path, fixed = TRUE)
  if (!is.null(inchikeys) && length(inchikeys) > 0L) {
    keys_df <- data.frame(
      inchikey = unique(as.character(inchikeys)),
      stringsAsFactors = FALSE
    )
    duckdb::duckdb_register(con, "wd_inchikeys", keys_df)
    on.exit(duckdb::duckdb_unregister(con, "wd_inchikeys"), add = TRUE)
    sql <- paste0(
      "SELECT DISTINCT CAST(p.id AS VARCHAR) AS id, ",
      "CAST(p.inchi_key AS VARCHAR) AS key ",
      "FROM read_parquet('",
      escaped_path,
      "') AS p ",
      "INNER JOIN wd_inchikeys AS w ",
      "ON p.inchi_key = w.inchikey"
    )
  } else {
    sql <- paste0(
      "SELECT DISTINCT CAST(id AS VARCHAR) AS id, ",
      "CAST(inchi_key AS VARCHAR) AS key ",
      "FROM read_parquet('",
      escaped_path,
      "') ",
      "WHERE inchi_key IS NOT NULL AND inchi_key <> ''"
    )
  }
  res <- DBI::dbGetQuery(con, sql)
  .clean_source_table(id = res[["id"]], key = res[["key"]])
}

.source_file_ext <- function(target, source_format) {
  if (grepl("\\.zip($|\\?)", target, ignore.case = TRUE)) {
    return(".zip")
  }
  if (grepl("\\.gz($|\\?)", target, ignore.case = TRUE)) {
    return(".tsv.gz")
  }
  if (grepl("\\.parquet($|\\?)", target, ignore.case = TRUE)) {
    return(".parquet")
  }
  switch(
    source_format,
    chebi_tsv_gz = ".tsv.gz",
    drugbank_csv = ".csv",
    npatlas_tsv = ".tsv",
    swisslipids_tsv = ".tsv",
    zip_sdf = ".zip",
    zip_tsv = ".zip",
    zip_xlsx = ".zip",
    parquet = ".parquet",
    ".dat"
  )
}

#' Read and Normalize an External Chemical Database Source
#'
#' Loads an external chemical database from `path` (or downloads/queries the
#' configured upstream source when `path` is `NULL`) and returns a normalized
#' `data.table` with columns `id` and `key`.
#'
#' @param database Character(1). Supported database key.
#' @param path Optional character(1) local file path or URL override.
#' @param inchikeys Optional character vector of InChIKeys used to scope
#'   QLever PubChem or SureChEMBL Parquet queries.
#' @param endpoint Optional character(1) endpoint override for QLever PubChem.
#' @param chunk_size Optional integer(1) chunk size for QLever PubChem.
#' @param min_chunk_size Integer(1). Minimum chunk size for QLever bisection.
#' @param timeout Numeric(1). Request timeout in seconds (default `600`).
#' @param max_retries Integer(1). Maximum HTTP attempts (default `3L`).
#' @param backoff_base Numeric(1). Base backoff delay in seconds (default `1`).
#' @param min_delay Numeric(1). Minimum delay before HTTP requests
#'   (default `0`).
#' @param fetcher Optional fetch function for testing.
#' @param cache_dir Optional character(1) directory path for caching downloaded
#'   upstream source dumps across runs (default `NULL`, disabled).
#' @param refresh Logical(1). Re-download cached upstream files even when
#'   already present in `cache_dir` (default `FALSE`).
#'
#' @return A `data.table` with character columns `id` and `key`.
#' @export
#'
#' @examples
#' tmp <- tempfile(fileext = ".tsv")
#' writeLines(
#'   c("npaid\tcompound_inchikey", "NPA000001\tBSYNRYMUTXBXSQ-UHFFFAOYSA-N"),
#'   tmp
#' )
#' read_external_source("npatlas", path = tmp)
#' unlink(tmp)
read_external_source <- function(
  database,
  path = NULL,
  inchikeys = NULL,
  endpoint = NULL,
  chunk_size = NULL,
  min_chunk_size = 1000L,
  timeout = 600,
  max_retries = 3L,
  backoff_base = 1,
  min_delay = 0,
  fetcher = NULL,
  cache_dir = NULL,
  refresh = FALSE
) {
  spec <- wd_database_spec(database)
  if (!is.null(path)) {
    .assert_scalar_chr(path, "path")
  }
  if (!is.null(cache_dir)) {
    .assert_scalar_chr(cache_dir, "cache_dir")
  }
  .assert_scalar_lgl(refresh, "refresh")

  if (identical(spec$source_format, "qlever_pubchem") && is.null(path)) {
    if (is.null(inchikeys)) {
      stop(
        "`inchikeys` must be provided when querying PubChem via QLever.",
        call. = FALSE
      )
    }
    ep <- if (is.null(endpoint)) spec$source_url else endpoint
    cs <- if (is.null(chunk_size)) spec$batch_size else chunk_size
    return(fetch_pubchem_qlever(
      inchikeys = inchikeys,
      endpoint = ep,
      chunk_size = cs,
      min_chunk_size = min_chunk_size,
      timeout = timeout,
      max_retries = max_retries,
      backoff_base = backoff_base,
      min_delay = min_delay,
      fetcher = fetcher
    ))
  }

  target <- if (is.null(path)) spec$source_url else path
  local_path <- target
  if (grepl("^https?://", target, perl = TRUE)) {
    ext <- .source_file_ext(target, spec$source_format)
    if (!is.null(cache_dir)) {
      if (!dir.exists(cache_dir)) {
        dir.create(cache_dir, recursive = TRUE)
      }
      cache_path <- file.path(cache_dir, paste0(spec$database, ext))
      url_path <- paste0(cache_path, ".url")
      f_size <- file.info(cache_path)$size
      needs_fetch <- isTRUE(refresh) ||
        !file.exists(cache_path) ||
        !file.exists(url_path) ||
        !identical(readLines(url_path), target) ||
        is.na(f_size) ||
        f_size <= 0
      if (needs_fetch) {
        tmp_path <- tempfile(
          pattern = paste0(".", spec$database, "_"),
          tmpdir = cache_dir,
          fileext = ext
        )
        on.exit(if (file.exists(tmp_path)) unlink(tmp_path), add = TRUE)
        download_source(
          url = target,
          destfile = tmp_path,
          timeout = timeout,
          max_retries = max_retries,
          backoff_base = backoff_base,
          fetcher = fetcher
        )
        unlink(c(cache_path, url_path))
        if (!file.rename(tmp_path, cache_path)) {
          stop("Failed to write cached source: ", cache_path, call. = FALSE)
        }
        writeLines(target, url_path)
      }
      local_path <- cache_path
    } else {
      local_path <- tempfile(fileext = ext)
      on.exit(unlink(local_path), add = TRUE)
      download_source(
        url = target,
        destfile = local_path,
        timeout = timeout,
        max_retries = max_retries,
        backoff_base = backoff_base,
        fetcher = fetcher
      )
    }
  } else if (!file.exists(local_path)) {
    stop("External source file does not exist: ", local_path, call. = FALSE)
  }

  switch(
    spec$source_format,
    chebi_tsv_gz = .read_chebi_tsv(local_path),
    drugbank_csv = .read_drugbank_csv(local_path),
    npatlas_tsv = .read_npatlas_tsv(local_path),
    swisslipids_tsv = .read_swisslipids_tsv(local_path),
    zip_sdf = .read_zip_sdf(local_path),
    zip_tsv = .read_zip_unii(local_path),
    zip_xlsx = .read_zip_dsstox(local_path),
    parquet = .read_surechembl_parquet(local_path, inchikeys = inchikeys),
    qlever_pubchem = .read_pubchem_local(local_path),
    stop("Unsupported source format: ", spec$source_format, call. = FALSE)
  )
}

.read_pubchem_local <- function(path) {
  dt <- .fread_source(path)
  data.table::setnames(dt, tolower(names(dt)))
  if (all(c("cid", "inchikey") %in% names(dt))) {
    return(.clean_source_table(id = dt[["cid"]], key = dt[["inchikey"]]))
  }
  .assert_data_frame_cols(dt, c("id", "key"), "pubchem_source")
  .clean_source_table(id = dt[["id"]], key = dt[["key"]])
}
