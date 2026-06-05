import oracledb
import pandas as pd

# Database connection details - replace with your actual credentials
username = ''
password = ''
host = ''
port = 1
service_name = ''

def get_connection():
    """Establish a connection to the Oracle database."""
    return oracledb.connect(user=username, password=password, host=host, port=port, service_name=service_name)

def export_to_parquet():
    """Export data from iris2 table to a Parquet file."""
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute("SELECT * FROM iris2")
    columns = [desc[0] for desc in cursor.description]
    data = cursor.fetchall()
    df = pd.DataFrame(data, columns=columns)
    df.to_parquet('iris2.parquet', index=False)
    cursor.close()
    conn.close()
    print("Data exported to iris2.parquet")

def import_from_parquet():
    """Import data from Parquet file to iris3 table."""
    df = pd.read_parquet('iris2.parquet')
    conn = get_connection()
    cursor = conn.cursor()
    columns = df.columns.tolist()
    placeholders = ', '.join([':' + str(i+1) for i in range(len(columns))])
    insert_sql = f"INSERT INTO iris3 ({', '.join(columns)}) VALUES ({placeholders})"
    data = [tuple(row) for row in df.values]
    cursor.executemany(insert_sql, data)
    conn.commit()
    cursor.close()
    conn.close()
    print("Data imported to iris3 table")

if __name__ == "__main__":
    export_to_parquet()
    import_from_parquet()
    print("Export and import process completed.")
    