import duckdb
import os

DATA_LAKE_PATH = os.getenv("DATA_LAKE_PATH", "/app/data_lake/events")

def get_connection():
    return duckdb.connect()

def test_data_lake():
    conn = get_connection()
    try:
        conn.execute(f"SELECT count(*) FROM parquet_scan('{DATA_LAKE_PATH}/**/*.parquet')").fetchone()
        return True
    except Exception as e:
        return False

def get_event_counts():
    conn = get_connection()
    query = f"""
        SELECT event_type, COUNT(*) as count
        FROM read_parquet('{DATA_LAKE_PATH}/**/*.parquet', hive_partitioning=1)
        GROUP BY event_type
        ORDER BY count DESC
    """
    try:
        return conn.execute(query).df()
    except Exception:
         import pandas as pd
         return pd.DataFrame(columns=["event_type", "count"])

def get_total_revenue():
    conn = get_connection()
    query = f"""
        SELECT SUM(CAST(json_extract_string(event_data, '$.amount') AS DOUBLE)) as total_revenue
        FROM read_parquet('{DATA_LAKE_PATH}/**/*.parquet', hive_partitioning=1)
        WHERE event_type = 'purchase'
    """
    try:
        res = conn.execute(query).fetchone()[0]
        return res if res else 0.0
    except Exception:
        return 0.0

def get_session_duration():
    conn = get_connection()
    query = f"""
        SELECT AVG(session_minutes) as avg_duration
        FROM read_parquet('{DATA_LAKE_PATH}/**/*.parquet', hive_partitioning=1)
        WHERE event_type = 'match_end'
    """
    try:
        res = conn.execute(query).fetchone()[0]
        return res if res else 0.0
    except Exception:
        return 0.0
        
def get_avg_kills():
    conn = get_connection()
    query = f"""
        SELECT AVG(CAST(json_extract_string(event_data, '$.kills') AS DOUBLE)) as avg_kills
        FROM read_parquet('{DATA_LAKE_PATH}/**/*.parquet', hive_partitioning=1)
        WHERE event_type = 'match_end'
    """
    try:
        res = conn.execute(query).fetchone()[0]
        return res if res else 0.0
    except Exception:
        return 0.0

def get_events_over_time():
    conn = get_connection()
    query = f"""
        SELECT 
            date_trunc('minute', CAST(timestamp AS TIMESTAMP)) as minute,
            event_type,
            COUNT(*) as count
        FROM read_parquet('{DATA_LAKE_PATH}/**/*.parquet', hive_partitioning=1)
        GROUP BY minute, event_type
        ORDER BY minute ASC
    """
    try:
        return conn.execute(query).df()
    except Exception:
         import pandas as pd
         return pd.DataFrame(columns=["minute", "event_type", "count"])
