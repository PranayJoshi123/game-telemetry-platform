import duckdb

DATA_LAKE_PATH = "/app/data_lake/events/**/*.parquet"

def get_connection():
    # In-memory connection for analytics
    return duckdb.connect(database=':memory:', read_only=False)

def get_most_common_events(conn):
    query = f"""
    SELECT event_type, COUNT(*) as event_count
    FROM read_parquet('{DATA_LAKE_PATH}', hive_partitioning=true)
    GROUP BY event_type
    ORDER BY event_count DESC
    """
    return conn.execute(query).df()

def get_average_kills_per_match(conn):
    query = f"""
    SELECT AVG(event_data.kills) as avg_kills
    FROM read_parquet('{DATA_LAKE_PATH}', hive_partitioning=true)
    WHERE event_type = 'match_end'
    """
    return conn.execute(query).df()

def get_total_revenue(conn):
    query = f"""
    SELECT SUM(event_data.amount) as total_revenue
    FROM read_parquet('{DATA_LAKE_PATH}', hive_partitioning=true)
    WHERE event_type = 'purchase'
    """
    return conn.execute(query).df()

def get_top_active_players(conn):
    query = f"""
    SELECT player_id, COUNT(*) as activity_count
    FROM read_parquet('{DATA_LAKE_PATH}', hive_partitioning=true)
    GROUP BY player_id
    ORDER BY activity_count DESC
    LIMIT 10
    """
    return conn.execute(query).df()

def get_session_duration_distribution(conn):
    query = f"""
    SELECT session_time
    FROM read_parquet('{DATA_LAKE_PATH}', hive_partitioning=true)
    WHERE session_time IS NOT NULL
    LIMIT 1000
    """
    return conn.execute(query).df()

def get_activity_trends(conn):
    query = f"""
    SELECT date_trunc('minute', event_timestamp) as time_window, count(*) as events
    FROM read_parquet('{DATA_LAKE_PATH}', hive_partitioning=true)
    GROUP BY time_window
    ORDER BY time_window
    """
    return conn.execute(query).df()
