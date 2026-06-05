import argparse
import gc
import glob
import hashlib
import json
import oracledb
import os
import pyarrow as pa
import pyarrow.parquet as pq
import sys
import tarfile
import warnings
import decimal
from datetime import datetime, timezone
from google.cloud import storage

warnings.filterwarnings("ignore", category=UserWarning)


def upload(bucket_name, local_file, bucket_file, gcp_project):
    try:
        storage_client = storage.Client(project=gcp_project)
    except Exception as e:
        print(f"Authentication failed: {e}", flush=True)
        sys.exit(1)

    bucket = storage_client.bucket(bucket_name)

    if not os.path.exists(local_file):
        print(f"Source file does not exist: {local_file}", flush=True)
        sys.exit(1)

    blob = bucket.blob(bucket_file)

    try:
        print(f"Uploading {local_file} to {bucket_name} as {bucket_file}...", flush=True)
        blob.upload_from_filename(local_file)
        print(f"Success! File uploaded to: gs://{bucket_name}/{bucket_file}", flush=True)
    except Exception as e:
        print(f"Error during upload: {e}", flush=True)
        raise e

def download(bucket_name, bucket_file, output_path, local_file, gcp_project):

    full_output_file = os.path.join(output_path, local_file)

    if not os.path.exists(output_path):
        os.makedirs(output_path)

    try:
        storage_client = storage.Client(project=gcp_project)
    except Exception as e:
        print(f"Authentication failed: {e}", flush=True)
        raise e

    try:
        bucket = storage_client.bucket(bucket_name)
        blob = bucket.blob(bucket_file)

        print(f"Downloading gs://{bucket_file} to {full_output_file}...", flush=True)
        blob.download_to_filename(full_output_file)
        print("Download successful!", flush=True)
        return full_output_file

    except Exception as e:
        print(f"Failed to upload to GCS: {e}", flush=True)
        raise e


def tar(source_folder, output_path, output_file):
    full_output_file = os.path.join(output_path, output_file)

    if not os.path.exists(output_path):
        os.makedirs(output_path)

    def parquet_filter(tarinfo):
        n = tarinfo.name.lower()
        if (
            tarinfo.isdir()
            or n.endswith(".parquet")
            or n == "manifest.json"
            or n.endswith(".coercions.json")
        ):
            return tarinfo
        return None

    print(f"Compressing parquet files to {full_output_file}", flush=True)
    with tarfile.open(full_output_file, "w:gz") as tar:
        tar.add(source_folder, arcname="", filter=parquet_filter)

    return full_output_file


def get_connection(host, port, service_name, user, password):
    dsn = f"{host}:{port}/{service_name}"
    try:
        # Connect to Oracle
        return oracledb.connect(user=user, password=password, dsn=dsn)

    except Exception as e:
        print(f"Error: {e}", flush=True)
        raise e


def _fetch_column_meta(cursor, schema, table_name):
    cursor.execute(
        """
        SELECT column_name, data_type, data_precision, data_scale, nullable,
               char_length, data_length
        FROM all_tab_columns
        WHERE owner = :owner AND table_name = :table_name
        ORDER BY column_id
        """,
        {"owner": schema.upper(), "table_name": table_name.upper()},
    )
    rows = cursor.fetchall()
    meta = {}
    for col_name, dtype, prec, scale, nullable, char_length, data_length in rows:
        meta[col_name.upper()] = {
            "data_type": dtype,
            "precision": prec,
            "scale": scale,
            "nullable": nullable,
            "char_length": char_length,
            "data_length": data_length,
        }
    return meta


def _fetch_primary_keys(cursor, schema, table_name):
    cursor.execute(
        """
        SELECT cols.column_name
        FROM all_constraints cons
        JOIN all_cons_columns cols
          ON cons.constraint_name = cols.constraint_name
         AND cons.owner = cols.owner
        WHERE cons.constraint_type = 'P'
          AND cons.owner = :owner
          AND cons.table_name = :table_name
        ORDER BY cols.position
        """,
        {"owner": schema.upper(), "table_name": table_name.upper()},
    )
    return [row[0] for row in cursor.fetchall()]


def _oracle_type_display(meta):
    dt = meta["data_type"]
    if dt == "NUMBER":
        if meta["precision"] is not None:
            if meta["scale"] is not None and meta["scale"] != 0:
                dt = f"NUMBER({meta['precision']},{meta['scale']})"
            else:
                dt = f"NUMBER({meta['precision']})"
        else:
            dt = "NUMBER"
    elif dt in ("VARCHAR2", "CHAR", "NVARCHAR2", "NCHAR"):
        length = meta["char_length"] or meta["data_length"] or 4000
        dt = f"{meta['data_type']}({length})"
    return dt


def _build_arrow_schema(column_meta, force_nullable=False, type_overrides=None):
    fields = []
    type_overrides = type_overrides or {}
    for name, m in column_meta.items():
        dtype = m["data_type"]
        nullable = True if force_nullable else m["nullable"] == "Y"
        override_type = type_overrides.get(name)
        if override_type is not None:
            fields.append(pa.field(name, override_type, nullable=nullable))
            continue
        if dtype == "NUMBER":
            prec = m["precision"]
            if prec is None:
                # Unconstrained Oracle NUMBER can still contain up to 38 significant
                # digits, but its runtime scale may exceed any fixed default like 10.
                # Use a wide decimal256 envelope so exact values survive export.
                fields.append(pa.field(name, pa.decimal256(76, 38), nullable=nullable))
            else:
                scale = m["scale"] if m["scale"] is not None else 0
                if prec <= 18 and scale == 0:
                    fields.append(pa.field(name, pa.int64(), nullable=nullable))
                elif prec <= 38:
                    fields.append(pa.field(name, pa.decimal128(prec, scale), nullable=nullable))
                else:
                    fields.append(pa.field(name, pa.decimal256(prec, scale), nullable=nullable))
        elif dtype in ("VARCHAR2", "CHAR", "NVARCHAR2", "NCHAR"):
            fields.append(pa.field(name, pa.string(), nullable=nullable))
        elif dtype == "DATE":
            fields.append(pa.field(name, pa.timestamp("us"), nullable=nullable))
        elif dtype.startswith("TIMESTAMP"):
            fields.append(pa.field(name, pa.timestamp("us"), nullable=nullable))
        elif dtype in ("CLOB", "BLOB", "LONG"):
            fields.append(pa.field(name, pa.large_binary(), nullable=nullable))
        else:
            fields.append(pa.field(name, pa.string(), nullable=nullable))
    return pa.schema(fields)


class ColumnConversionError(Exception):
    def __init__(self, column_name, oracle_type, arrow_type, reason, sample_value, fallback_type=None):
        super().__init__(reason)
        self.column_name = column_name
        self.oracle_type = oracle_type
        self.arrow_type = arrow_type
        self.reason = reason
        self.sample_value = sample_value
        self.fallback_type = fallback_type


def _record_coercion(coercions, col_name, oracle_type, arrow_type, reason, sample_value):
    key = (col_name, oracle_type, arrow_type, reason)
    if key not in coercions:
        coercions[key] = {
            "column": col_name,
            "from_type": oracle_type,
            "to_type": arrow_type,
            "reason": reason,
            "sample_value": sample_value,
            "count": 1,
        }
    else:
        coercions[key]["count"] += 1


def _decimal_value_parts(value):
    dec = value if isinstance(value, decimal.Decimal) else decimal.Decimal(str(value))
    sign, digits, exponent = dec.as_tuple()
    digits_len = len(digits) if digits else 1
    if exponent >= 0:
        integer_digits = digits_len + exponent
        scale = 0
    else:
        scale = -exponent
        integer_digits = max(digits_len - scale, 0)
    return integer_digits, scale


def _infer_decimal_type(values):
    max_integer_digits = 0
    max_scale = 0
    saw_value = False
    for value in values:
        if value is None:
            continue
        integer_digits, scale = _decimal_value_parts(value)
        max_integer_digits = max(max_integer_digits, integer_digits)
        max_scale = max(max_scale, scale)
        saw_value = True
    if not saw_value:
        return None
    precision = max(1, max_integer_digits + max_scale)
    if precision <= 38:
        return pa.decimal128(precision, max_scale)
    if precision <= 76:
        return pa.decimal256(precision, max_scale)
    return None


def _infer_number_fallback_type(raw_values):
    decimals = []
    for value in raw_values:
        if value is None:
            continue
        decimals.append(decimal.Decimal(str(value)))
    if not decimals:
        return None
    all_integral = all(d == d.to_integral_value() for d in decimals)
    if all_integral:
        try:
            min_val = min(decimals)
            max_val = max(decimals)
            if (
                min_val >= decimal.Decimal(-(2**63))
                and max_val <= decimal.Decimal(2**63 - 1)
            ):
                return pa.int64()
        except Exception:
            pass
    return _infer_decimal_type(decimals)


def _find_offending_value(values, pa_type):
    for idx, value in enumerate(values):
        if value is None:
            continue
        try:
            pa.scalar(value, type=pa_type)
        except Exception as e:
            return idx, value, str(e)
    return None, None, None


def _build_array_for_field(field, raw_values, column_meta):
    converted_values = []
    for value in raw_values:
        if value is None:
            converted_values.append(None)
            continue
        pa_type = field.type
        try:
            if pa.types.is_int64(pa_type):
                converted_values.append(int(value))
            elif pa.types.is_decimal(pa_type):
                converted_values.append(decimal.Decimal(str(value)))
            elif pa.types.is_timestamp(pa_type):
                converted_values.append(value)
            elif pa.types.is_large_binary(pa_type) or pa.types.is_binary(pa_type):
                converted_values.append(value)
            else:
                converted_values.append(str(value))
        except Exception as e:
            fallback_type = None
            if column_meta["data_type"] == "NUMBER":
                fallback_type = _infer_number_fallback_type(raw_values)
                if fallback_type == pa_type:
                    fallback_type = pa.string()
            raise ColumnConversionError(
                field.name,
                _oracle_type_display(column_meta),
                str(pa_type),
                str(e),
                str(value)[:200],
                fallback_type=fallback_type,
            )
    try:
        return pa.array(converted_values, type=field.type)
    except Exception as e:
        idx, bad_value, detail = _find_offending_value(converted_values, field.type)
        sample_value = str(bad_value)[:200] if bad_value is not None else None
        reason = detail or str(e)
        fallback_type = None
        if column_meta["data_type"] == "NUMBER":
            fallback_type = _infer_number_fallback_type(raw_values)
            if fallback_type == field.type:
                fallback_type = pa.string()
        raise ColumnConversionError(
            field.name,
            _oracle_type_display(column_meta),
            str(field.type),
            reason[:200],
            sample_value,
            fallback_type=fallback_type,
        )


def _export_table(cursor, schema, table_name, output_path, batch_size):
    col_meta = _fetch_column_meta(cursor, schema, table_name)
    if not col_meta:
        raise RuntimeError(f"No columns found for {schema}.{table_name}")
    col_names = list(col_meta.keys())
    cols_sql = ", ".join(f'"{c}"' for c in col_names)
    type_overrides = {}
    max_attempts = max(4, len(col_names) + 1)
    attempt = 0
    coercions = {}
    while attempt < max_attempts:
        attempt += 1
        arrow_schema = _build_arrow_schema(col_meta, force_nullable=True, type_overrides=type_overrides)
        cursor.execute(f"SELECT {cols_sql} FROM {schema}.{table_name}")
        writer = None
        rows_total = 0
        try:
            while True:
                rows = cursor.fetchmany(batch_size)
                if not rows:
                    break
                arrays = []
                for i, field in enumerate(arrow_schema):
                    raw_values = [r[i] for r in rows]
                    arr = _build_array_for_field(field, raw_values, col_meta[field.name])
                    arrays.append(arr)
                table = pa.Table.from_arrays(arrays, schema=arrow_schema)
                if writer is None:
                    writer = pq.ParquetWriter(output_path, arrow_schema)
                writer.write_table(table)
                rows_total += len(rows)
                print(f"  {rows_total} rows...", flush=True)
        except ColumnConversionError as e:
            if writer:
                writer.close()
                writer = None
            if os.path.exists(output_path):
                os.remove(output_path)
            _record_coercion(
                coercions,
                e.column_name,
                e.oracle_type,
                str(e.fallback_type or e.arrow_type),
                e.reason,
                e.sample_value,
            )
            if e.fallback_type is None:
                raise RuntimeError(
                    f"{table_name}.{e.column_name}: {e.reason} (sample={e.sample_value})"
                ) from e
            type_overrides[e.column_name] = e.fallback_type
            print(
                f"Retrying {table_name} after widening {e.column_name} from "
                f"{e.arrow_type} to {e.fallback_type}; sample={e.sample_value}",
                flush=True,
            )
            continue
        finally:
            if writer:
                writer.close()
        print(f"Finished export {table_name}: {rows_total} rows.", flush=True)
        return rows_total, list(coercions.values())
    raise RuntimeError(f"Exceeded schema retry limit while exporting {table_name}")


def export(host, port, service_name, user, password, schema, output_dir, batch_size=250000):
    if not os.path.exists(output_dir):
        os.makedirs(output_dir)

    conn = get_connection(host, port, service_name, user, password)
    cursor = conn.cursor()
    cursor.arraysize = batch_size
    try:
        query_list = f"SELECT table_name FROM all_tables WHERE owner = '{schema.upper()}'"
        cursor.execute(query_list)
        tables = [row[0] for row in cursor.fetchall()]
        manifest = {
            "manifest_version": "1.0.0",
            "export_started_at": datetime.now(timezone.utc).isoformat(),
            "tables": [],
        }
        for table_name in tables:
            output_path = os.path.join(output_dir, f"{table_name}.parquet")
            print(f"Streaming export of {table_name} to Parquet...", flush=True)
            try:
                rows_loaded, coercions = _export_table(cursor, schema, table_name, output_path, batch_size)
                parquet_size = os.path.getsize(output_path) if os.path.exists(output_path) else 0
                if os.path.exists(output_path):
                    with open(output_path, "rb") as f:
                        file_hash = hashlib.sha256(f.read()).hexdigest()
                else:
                    file_hash = None
                col_meta = _fetch_column_meta(cursor, schema, table_name)
                columns_out = []
                for col_name, m in col_meta.items():
                    columns_out.append({
                        "name": col_name,
                        "oracle_type": _oracle_type_display(m),
                        "nullable": m["nullable"] == "Y",
                    })
                pks = _fetch_primary_keys(cursor, schema, table_name)
                table_entry = {
                    "name": table_name,
                    "file": f"{table_name}.parquet",
                    "bytes": parquet_size,
                    "row_count": rows_loaded,
                    "column_count": len(columns_out),
                    "parquet_sha256": file_hash,
                    "columns": columns_out,
                    "primary_key": pks,
                }
                if coercions:
                    coercions_file = f"{table_name}.coercions.json"
                    coercions_path = os.path.join(output_dir, coercions_file)
                    with open(coercions_path, "w") as f:
                        json.dump(coercions, f, indent=2)
                    table_entry["coercions"] = coercions
                    table_entry["coercions_file"] = coercions_file
                manifest["tables"].append(table_entry)
            except Exception as e:
                manifest["tables"].append({
                    "name": table_name,
                    "error": str(e),
                })
                print(f"Export failed for {table_name}: {e}", flush=True)
        manifest["export_completed_at"] = datetime.now(timezone.utc).isoformat()
        manifest_path = os.path.join(output_dir, "manifest.json")
        with open(manifest_path, "w") as f:
            json.dump(manifest, f, indent=2)
        print(f"Manifest written to {manifest_path}", flush=True)
    finally:
        conn.close()


def extract_tgz(tar_file, target_folder):
    if not os.path.exists(tar_file):
        print(f"Error: The file {tar_file} does not exist.", flush=True)
        sys.exit(1)

    if not os.path.exists(target_folder):
        os.makedirs(target_folder)
        print(f"Created directory: {target_folder}", flush=True)

    try:
        print(f"Extracting {tar_file} to {target_folder}...", flush=True)
        with tarfile.open(tar_file, "r:gz") as tar:
            tar.extractall(path=target_folder)

    except Exception as e:
        print(f"An error occurred during extraction: {e}", file=sys.stderr, flush=True)
        raise e


def import_files(host, port, service_name, user, password, schema, directory, batch_size = 250000):
    try:
        conn = get_connection(host, port, service_name, user, password)
        cursor = conn.cursor()

        search_path = os.path.join(directory, "*.parquet")
        files = glob.glob(search_path)

        if not files:
            print(f"No parquet files found in {directory}", flush=True)
            sys.exit(1)

        for file_path in files:
            file_name = os.path.basename(file_path)
            table_name = os.path.splitext(file_name)[0].upper()
            full_table_name = f"{schema}.{table_name}"

            print(f"Processing {file_name} -> {full_table_name}...", flush=True)

            parquet_file = pq.ParquetFile(file_path, memory_map=True)
            arrow_schema = parquet_file.schema.to_arrow_schema()
            drop_table(cursor, full_table_name)
            create_table(cursor, arrow_schema, full_table_name)
            import_chunks(cursor, parquet_file, full_table_name, batch_size=batch_size)
            conn.commit()
    except oracledb.Error as e:
        print(f"Oracle Error: {e}", flush=True)
        raise e
    finally:
        if 'conn' in locals():
            conn.close()

def import_chunks(cursor, parquet_file, full_table_name, batch_size=250000):
    placeholders = ", ".join([f":{i+1}" for i in range(len(parquet_file.schema.names))])
    insert_stmt = f"INSERT INTO {full_table_name} VALUES ({placeholders})"

    total_rows = 0
    for batch in parquet_file.iter_batches(batch_size=batch_size):
        dict_data = batch.to_pydict()
        rows = list(zip(*dict_data.values()))

        if rows:
            try:
                cursor.executemany(insert_stmt, rows)
                total_rows += len(rows)
                del rows
                gc.collect()
                print(f" Progressed {total_rows} rows...", flush=True)
            except Exception as e:
                print(f"Error inserting batch into {full_table_name}: {e}", flush=True)
                raise e


def get_type(dtype):
    if pa.types.is_integer(dtype):
        oracle_type = "NUMBER(20)"
    elif pa.types.is_floating(dtype):
        oracle_type = "NUMBER(20, 10)"
    elif pa.types.is_decimal(dtype):
        oracle_type = f"NUMBER({dtype.precision}, {dtype.scale})"
    elif pa.types.is_boolean(dtype):
        oracle_type = "NUMBER(1)"
    elif pa.types.is_timestamp(dtype):
        oracle_type = "TIMESTAMP"
    elif pa.types.is_date(dtype):
        oracle_type = "DATE"
    elif pa.types.is_string(dtype) or pa.types.is_binary(dtype):
        oracle_type = "VARCHAR2(4000)"
    else:
        oracle_type = "VARCHAR2(4000)"
    return oracle_type

def create_table(cursor, arrow_schema, full_table_name):
    cols = []
    for field in arrow_schema:
        cols.append(f"{field.name} {get_type(field.type)}")

    print(f"Creating table {full_table_name}", flush=True)

    create_stmt = f"CREATE TABLE {full_table_name} ({', '.join(cols)})"
    cursor.execute(create_stmt)


def drop_table(cursor, full_table_name):
    print(f"Dropping table {full_table_name}", flush=True)
    try:
        cursor.execute(f"DROP TABLE {full_table_name}")
    except oracledb.DatabaseError as e:
        error, = e.args
        if error.code != 942:  # ORA-00942: table or view does not exist
            raise e


def parse():
    parser = argparse.ArgumentParser(description="Extract Oracle tables to Parquet")

    parser.add_argument("--action", choices=["import", "export"], default="export", help="Action to perform: 'import' or 'export' (default: export)")
    parser.add_argument("--host", required=True)
    parser.add_argument("--port", required=True)
    parser.add_argument("--instance", required=True)
    parser.add_argument("--user", required=True)
    parser.add_argument("--password", required=True)
    parser.add_argument("--schema", default="AKFIN_EXPORT")

    # Export arguments
    parser.add_argument("--workdir", default="/data/")
    parser.add_argument("--tar_path", default="/data/")
    parser.add_argument("--tar_file", default="akro-akfin.tgz")
    parser.add_argument("--upload", action="store_true", help="Set this flag to upload to GCS")

    # GCP Arguments
    parser.add_argument("--bucket", help="Set the bucket if uploading to GCP")
    parser.add_argument("--bucket_file", default="akro-akfin.tgz")
    parser.add_argument("--gcp_project")

    arguments = parser.parse_args()

    if arguments.upload:
        if not arguments.bucket or not arguments.gcp_project:
            parser.error("--upload requires --bucket --gcp_project" )

    return arguments

if __name__ == "__main__":
    args = parse()

    print(f"{args.action} files.")

    if args.action == "export":
        export(args.host, args.port, args.instance, args.user, args.password, args.schema, args.workdir)
        tarball = tar(args.workdir, args.tar_path, args.tar_file)
        if args.upload:
            upload(args.bucket, tarball, args.bucket_file, args.gcp_project)

    if args.action == "import":
        tarball = download(args.bucket, args.bucket_file, args.tar_path, args.tar_file, args.gcp_project)
        extract_tgz(tarball, args.workdir)
        import_files(args.host, args.port, args.instance, args.user, args.password, args.schema, args.workdir)