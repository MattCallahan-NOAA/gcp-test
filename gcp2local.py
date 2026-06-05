# Download a parquet file from the GCS bucket to a local folder.
#
# Usage:
#   python gcp2local.py time_series_regional_avg_temp_crw
#
# The table name argument should match the object name in GCS without the
# .parquet extension. The file is saved to the OUTPUT_DIR folder defined below.
#
# Credentials are loaded from a .env file in the same directory:
#   GCP_PROJECT  — GCP project ID
#   GCP_BUCKET   — GCS bucket name
#
# GCP authentication uses Application Default Credentials (ADC).
# Before running, make sure you have authenticated with:
#   gcloud auth application-default login

import os
import sys

from dotenv import load_dotenv
from google.cloud import storage

# Load environment variables from .env before anything else
load_dotenv()

# Local folder where downloaded parquet files are saved
OUTPUT_DIR = "parquet_local"


def download_from_gcs(table_name, bucket_name, gcp_project, output_dir):
    """
    Download <table_name>.parquet from the GCS bucket to output_dir.

    Returns the full local path of the downloaded file so the caller
    (or an R script) knows exactly where to find it.
    """
    blob_name  = f"{table_name}.parquet"
    local_path = os.path.join(output_dir, blob_name)

    os.makedirs(output_dir, exist_ok=True)

    print(f"Connecting to GCS (project={gcp_project})...", flush=True)
    client = storage.Client(project=gcp_project)
    bucket = client.bucket(bucket_name)
    blob   = bucket.blob(blob_name)

    # Check the object exists before attempting the download so the error
    # message is clear rather than a cryptic 404
    if not blob.exists():
        raise FileNotFoundError(
            f"gs://{bucket_name}/{blob_name} does not exist. "
            f"Has akfin2gcp.py been run for this table?"
        )

    print(f"Downloading gs://{bucket_name}/{blob_name} → {local_path}...", flush=True)
    blob.download_to_filename(local_path)
    print(f"Saved to {local_path}", flush=True)

    return local_path


def main():
    if len(sys.argv) < 2:
        print("Usage: python gcp2local.py <table_name>")
        print("Example: python gcp2local.py time_series_regional_avg_temp_crw")
        sys.exit(1)

    table_name = sys.argv[1]

    gcp_project = os.getenv("GCP_PROJECT")
    gcp_bucket  = os.getenv("GCP_BUCKET")
    if not gcp_project or not gcp_bucket:
        raise EnvironmentError("Missing GCP_PROJECT or GCP_BUCKET in .env")

    local_path = download_from_gcs(table_name, gcp_bucket, gcp_project, OUTPUT_DIR)
    print(f"\nReady for analysis: {local_path}", flush=True)


if __name__ == "__main__":
    main()
