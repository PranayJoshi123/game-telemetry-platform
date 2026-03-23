import streamlit as st
import time
import plotly.express as px
from analytics.duckdb_queries import (
    test_data_lake, get_event_counts, get_total_revenue, 
    get_session_duration, get_avg_kills, get_events_over_time
)

st.set_page_config(page_title="Game Telemetry", layout="wide")

st.title("🎮 Game Telemetry Data Platform")

if not test_data_lake():
    st.warning("No Parquet data found in Data Lake yet. Waiting for Spark job to write data...")
    time.sleep(5)
    st.rerun()

st.success("Connected to Data Lake (Parquet via DuckDB)")

# Metrics row
col1, col2, col3 = st.columns(3)

total_rev = get_total_revenue()
avg_sess = get_session_duration()
avg_kill = get_avg_kills()

col1.metric("Total Revenue", f"${total_rev:.2f}")
col2.metric("Avg Session Duration", f"{avg_sess:.1f} min")
col3.metric("Avg Kills per Match", f"{avg_kill:.1f}")

st.markdown("---")

col_a, col_b = st.columns(2)

with col_a:
    st.subheader("Event Distributions")
    event_counts_df = get_event_counts()
    if not event_counts_df.empty:
        fig1 = px.bar(event_counts_df, x="event_type", y="count", color="event_type")
        st.plotly_chart(fig1, use_container_width=True)
    else:
        st.info("No events available")

with col_b:
    st.subheader("Events Over Time (Per Minute)")
    time_events_df = get_events_over_time()
    if not time_events_df.empty:
        fig2 = px.line(time_events_df, x="minute", y="count", color="event_type", markers=True)
        st.plotly_chart(fig2, use_container_width=True)
    else:
        st.info("No timeline data available")

# Documentation / Architecture summary
st.sidebar.title("Data Pipeline")
st.sidebar.info("""
**Architecture Workflow**:
1. **FastAPI**: Receives event requests
2. **Kafka**: Event message broker queue
3. **Apache Spark**: Streams, transforms & writes to Data Lake
4. **Data Lake**: Partitioned Parquet files
5. **DuckDB**: Performs aggregations
6. **Streamlit**: Present visualizations
""")
