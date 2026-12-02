#' Return the Wikidata Chemical Database Registry
#'
#' Returns the declarative registry table of supported chemical databases,
#' including Wikidata property IDs, structure-matching properties,
#' QuickStatements reference metadata, identifier validation regex patterns,
#' upstream source URLs/formats, and default output paths.
#'
#' @return A base `data.frame` with one row per supported database.
#' @export
#'
#' @examples
#' reg <- wd_database_registry()
#' reg[, c("database", "property", "match_type")]
wd_database_registry <- function() {
  data.frame(
    database = c(
      "chebi",
      "drugbank",
      "dsstox",
      "hmdb",
      "npatlas",
      "pubchem",
      "surechembl",
      "swisslipids",
      "unii"
    ),
    label = c(
      "ChEBI",
      "DrugBank",
      "DSSTox",
      "HMDB",
      "NP Atlas",
      "PubChem",
      "SureChEMBL",
      "SwissLipids",
      "UNII"
    ),
    property = c(
      "P683",
      "P715",
      "P3117",
      "P2057",
      "P7746",
      "P662",
      "P2877",
      "P8691",
      "P652"
    ),
    match_type = c(
      "inchi",
      "inchikey",
      "inchikey",
      "inchikey",
      "inchikey",
      "inchikey",
      "inchikey",
      "inchikey",
      "inchikey"
    ),
    match_property = c(
      "P234",
      "P235",
      "P235",
      "P235",
      "P235",
      "P235",
      "P235",
      "P235",
      "P235"
    ),
    match_ref_col = c(
      "s234",
      "s235",
      "s235",
      "s235",
      "s235",
      "s235",
      "s235",
      "s235",
      "s235"
    ),
    ref_source_qid = c(
      "Q203250",
      "Q21445422",
      "Q21445422",
      "Q21445422",
      "Q21445422",
      "Q21445422",
      "Q21445422",
      "Q21445422",
      "Q21445422"
    ),
    qualifier_col = c(
      "qal4390",
      NA_character_,
      NA_character_,
      NA_character_,
      NA_character_,
      NA_character_,
      NA_character_,
      NA_character_,
      NA_character_
    ),
    qualifier_value = c(
      "Q39893449",
      NA_character_,
      NA_character_,
      NA_character_,
      NA_character_,
      NA_character_,
      NA_character_,
      NA_character_,
      NA_character_
    ),
    filter_mapping_type = c(
      TRUE,
      FALSE,
      FALSE,
      FALSE,
      FALSE,
      FALSE,
      FALSE,
      FALSE,
      FALSE
    ),
    id_regex = c(
      "^[1-9][0-9]*$",
      "^DB(SALT[0-9]|CAT[0-9])?[0-9]{5}$",
      "^DTXSID[0-9]{7,9}$",
      "^HMDB[0-9]{5,7}$",
      "^NPA[0-9]{6,}$",
      "^[1-9][0-9]*$",
      "^[1-9][0-9]*$",
      "^SLM:[0-9]{9}$",
      "^[A-Z0-9]{10}$"
    ),
    source_url = c(
      "https://ftp.ebi.ac.uk/pub/databases/chebi/flat_files/structures.tsv.gz",
      paste0(
        "https://go.drugbank.com/releases/latest/downloads/",
        "all-drugbank-vocabulary"
      ),
      "https://clowder.edap-cluster.com/files/6616d8d7e4b063812d70fc95/blob",
      "https://hmdb.ca/system/downloads/current/structures.zip",
      "https://www.npatlas.org/static/downloads/NPAtlas_download.tsv",
      "https://qlever.dev/api/pubchem",
      paste0(
        "https://ftp.ebi.ac.uk/pub/databases/chembl/SureChEMBL/",
        "bulk_data/latest/compounds.parquet"
      ),
      paste0(
        "https://www.swisslipids.org/api/file.php?",
        "cas=download_files&file=lipids.tsv"
      ),
      "https://precision.fda.gov/uniisearch/archive/latest/UNII_Data.zip"
    ),
    source_format = c(
      "chebi_tsv_gz",
      "drugbank_csv",
      "zip_xlsx",
      "zip_sdf",
      "npatlas_tsv",
      "qlever_pubchem",
      "parquet",
      "swisslipids_tsv",
      "zip_tsv"
    ),
    default_qs_path = c(
      "data/chebi/chebi_ids.csv",
      "data/drugbank/drugbank_ids.csv",
      "data/dsstox/dsstox_ids.csv",
      "data/hmdb/hmdb_ids.csv",
      "data/npatlas/npatlas_ids.csv",
      "data/pubchem/pubchem_ids.csv",
      "data/surechembl/surechembl_ids.csv",
      "data/swisslipids/swisslipids_ids.csv",
      "data/unii/unii_ids.csv"
    ),
    default_ranks_path = c(
      "data/chebi/chebi_ranks.csv",
      "data/drugbank/drugbank_ranks.csv",
      "data/dsstox/dsstox_ranks.csv",
      "data/hmdb/hmdb_ranks.csv",
      "data/npatlas/npatlas_ranks.csv",
      "data/pubchem/pubchem_ranks.csv",
      "data/surechembl/surechembl_ranks.csv",
      "data/swisslipids/swisslipids_ranks.csv",
      "data/unii/unii_ranks.csv"
    ),
    batch_size = c(
      NA_integer_,
      NA_integer_,
      NA_integer_,
      NA_integer_,
      NA_integer_,
      50000L,
      NA_integer_,
      NA_integer_,
      NA_integer_
    ),
    stringsAsFactors = FALSE
  )
}

#' Look Up Configuration for a Supported Database
#'
#' Validates a database name (case-insensitively) and returns its specification
#' from [wd_database_registry()].
#'
#' @param database Character(1). Database key (e.g. `"pubchem"`, `"hmdb"`).
#'
#' @return A named `list` containing the registry configuration for `database`.
#' @export
#'
#' @examples
#' spec <- wd_database_spec("pubchem")
#' spec$property
wd_database_spec <- function(database) {
  .assert_scalar_chr(database, "database")
  key <- tolower(trimws(database))
  reg <- wd_database_registry()
  idx <- match(key, reg$database)
  if (is.na(idx)) {
    stop(
      "Unsupported database '",
      database,
      "'. Valid databases: ",
      paste(reg$database, collapse = ", "),
      ".",
      call. = FALSE
    )
  }
  as.list(reg[idx, , drop = FALSE])
}
