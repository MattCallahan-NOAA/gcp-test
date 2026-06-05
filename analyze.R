# Analyze a parquet table downloaded from GCS via gcp2local.py
#
# Workflow:
#   1. Run akfin2gcp.py   (Oracle → parquet → GCS)
#   2. Run gcp2local.py   (GCS → local parquet file)
#   3. Source this script (local parquet → R data frame → analysis)
#
# Required R package (install once):
#   install.packages("arrow")

library(arrow)

# ── Load data ─────────────────────────────────────────────────────────────────

# Path written by gcp2local.py — change the table name as needed
parquet_file <- "parquet_local/time_series_regional_avg_temp_crw.parquet"

# read_parquet() returns a standard R data frame
df <- read_parquet(parquet_file)

# Quick sanity checks
cat("Rows:   ", nrow(df), "\n")
cat("Columns:", ncol(df), "\n")
print(head(df))
print(str(df))

# ── Analysis ──────────────────────────────────────────────────────────────────
# Add your analysis below
