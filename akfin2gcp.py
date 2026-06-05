# Export a specific list of Oracle tables as parquet files and upload each
# one individually to a Google Cloud Storage bucket.
#
# Each table becomes its own object in GCS, e.g.:
#   gs://akfin2parquet/time_series_regional_avg_temp_crw.parquet
#
# This makes it easy to download just the table you need (see gcp2local.py).
#
# Credentials are loaded from a .env file in the same directory:
#   ORACLE_USER, ORACLE_PASSWORD  — Oracle login
#   GCP_PROJECT                   — GCP project ID
#   GCP_BUCKET                    — GCS bucket name
#
# GCP authentication uses Application Default Credentials (ADC).
# Before running, make sure you have authenticated with:
#   gcloud auth application-default login

import os

import oracledb
import pyarrow as pa
import pyarrow.parquet as pq
from dotenv import load_dotenv
from google.cloud import storage

# Load environment variables from .env before anything else
load_dotenv()

# ── Tables to export ──────────────────────────────────────────────────────────
# Each entry is "schema.table_name". The parquet file will be named
# after the table part only (e.g. time_series_regional_avg_temp_crw.parquet).
tables_to_export = [
    'afsc.time_series_crab_avg_temp_crw',
    'afsc.time_series_nmfs_avg_temp_crw',
    'afsc.time_series_regional_avg_temp_crw',
    'afsc.time_series_regional_avg_temp_oi',
]

# Local folder where .parquet files are written before uploading
OUTPUT_DIR = "parquet_export"

# How many rows to fetch from Oracle at a time. Keeps memory usage bounded.
BATCH_SIZE = 50000


# ── Oracle connection ─────────────────────────────────────────────────────────

# Module-level singleton so we only open one connection for all table exports
_connection = None

def get_connection():
    """Return a cached Oracle connection, creating it on first call."""
    un = os.getenv("ORACLE_USER")
    pw = os.getenv("ORACLE_PASSWORD")

    if not un or not pw:
        raise EnvironmentError("Missing ORACLE_USER or ORACLE_PASSWORD in .env")

    global _connection
    if not _connection:
        dsn = "akfindb.psmfc.org:2045/akfin.psmfc.org"
        print(f"Connecting to Oracle ({dsn})...", flush=True)
        _connection = oracledb.connect(user=un, password=pw, dsn=dsn)
    return _connection


# ── Per-table export ──────────────────────────────────────────────────────────

def export_table(cursor, schema, table_name, output_path):
    """
    Stream all rows of schema.table_name to a Parquet file at output_path.

    Column names come from cursor.description (populated after the SELECT
    executes) and are uppercased to match Oracle's conventions.

    PyArrow infers column types automatically from the first batch of data,
    which keeps this function simple — no data-dictionary queries needed.
    All subsequent batches are cast to that same schema so the Parquet file
    stays type-consistent across batches.
    """
    # SELECT * — column names come from cursor.description, not the data dictionary
    cursor.execute(f'SELECT * FROM "{schema.upper()}"."{table_name.upper()}"')

    # cursor.description is a list of 7-item tuples; index 0 is the column name.
    # Uppercase to match Oracle's internal naming convention.
    col_names = [col[0].upper() for col in cursor.description]

    print(f"  Streaming {len(col_names)} columns to {output_path}...", flush=True)

    writer      = None
    schema_out  = None  # Arrow schema captured from the first batch
    rows_total  = 0

    try:
        while True:
            rows = cursor.fetchmany(BATCH_SIZE)
            if not rows:
                break

            # Pivot from row-oriented to column-oriented:
            # {col_name: [val, val, ...], ...}
            col_data = {
                col_names[i]: [row[i] for row in rows]
                for i in range(len(col_names))
            }

            # from_pydict infers Arrow types from the Python objects in each list.
            # oracledb returns int/float/str/datetime/Decimal, which PyArrow handles.
            batch = pa.Table.from_pydict(col_data)

            if writer is None:
                # Capture the inferred schema from the first batch and open the file
                schema_out = batch.schema
                writer = pq.ParquetWriter(output_path, schema_out)
            else:
                # Cast later batches to match the first batch's schema.
                # This prevents type-inference drift (e.g. a column that is all
                # None in the first batch but has values later).
                batch = batch.cast(schema_out)

            writer.write_table(batch)
            rows_total += len(rows)
            print(f"    {rows_total} rows written...", flush=True)

    finally:
        # Always close the writer, even if an exception interrupted mid-stream
        if writer:
            writer.close()

    print(f"  Done: {rows_total} rows → {output_path}", flush=True)
    return rows_total


# ── GCS upload ────────────────────────────────────────────────────────────────

def upload_to_gcs(local_file, bucket_name, gcp_project):
    """
    Upload a single local file to the GCS bucket.

    The object name in GCS is the bare filename (no directory prefix), so
    time_series_regional_avg_temp_crw.parquet lands at:
      gs://<bucket>/time_series_regional_avg_temp_crw.parquet

    Authentication relies on Application Default Credentials — no key file
    is needed as long as `gcloud auth application-default login` has been run.
    """
    blob_name = os.path.basename(local_file)

    client = storage.Client(project=gcp_project)
    bucket = client.bucket(bucket_name)
    blob   = bucket.blob(blob_name)

    print(f"  Uploading → gs://{bucket_name}/{blob_name}...", flush=True)
    blob.upload_from_filename(local_file)
    print(f"  Upload complete: gs://{bucket_name}/{blob_name}", flush=True)


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    # ── Read GCP config from environment ─────────────────────────────────────
    gcp_project = os.getenv("GCP_PROJECT")
    gcp_bucket  = os.getenv("GCP_BUCKET")
    if not gcp_project or not gcp_bucket:
        raise EnvironmentError("Missing GCP_PROJECT or GCP_BUCKET in .env")

    # Authenticate once up front so any auth error surfaces immediately,
    # before spending time on the Oracle export
    print(f"Connecting to GCS (project={gcp_project}, bucket={gcp_bucket})...", flush=True)
    storage.Client(project=gcp_project)
    print("GCS auth OK.", flush=True)

    # ── Create the output directory if it doesn't exist ──────────────────────
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    # ── Open one Oracle connection for all tables ─────────────────────────────
    conn   = get_connection()
    cursor = conn.cursor()
    # arraysize controls how many rows Oracle buffers internally on each fetch
    cursor.arraysize = BATCH_SIZE

    try:
        for full_table in tables_to_export:
            # Each entry is "schema.table" — split on the first dot
            schema, table_name = full_table.split(".", 1)
            output_path = os.path.join(OUTPUT_DIR, f"{table_name}.parquet")

            print(f"\nExporting {full_table}...", flush=True)
            try:
                row_count = export_table(cursor, schema, table_name, output_path)
                print(f"  {full_table}: {row_count} rows exported", flush=True)

                # Upload immediately after export so a mid-run failure still
                # leaves successfully exported tables in GCS
                upload_to_gcs(output_path, gcp_bucket, gcp_project)

            except Exception as e:
                # Log the error and continue with remaining tables rather than
                # aborting the whole run
                print(f"  ERROR on {full_table}: {e}", flush=True)

    finally:
        conn.close()

    print("\nAll done!", flush=True)


if __name__ == "__main__":
    main()
