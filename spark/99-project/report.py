import streamlit as st
import psycopg2
import pandas as pd
from datetime import date, datetime, timedelta
import os

# ------------------------------------------------------------
# Database configuration – matches your Spark app's environment variables
# ------------------------------------------------------------
DB_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "postgres"),
    "port": int(os.getenv("POSTGRES_PORT", 5432)),
    "database": os.getenv("POSTGRES_DB", "postgres"),
    "user": os.getenv("POSTGRES_USER", "postgres"),
    "password": os.getenv("POSTGRES_PASSWORD", "UnigapPostgres@123")
}

# ------------------------------------------------------------
# Query execution with caching (no connection caching)
# ------------------------------------------------------------
@st.cache_data(ttl=600)  # cache results for 10 minutes
def run_query(query, params=None):
    """Execute a query and return a pandas DataFrame."""
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        df = pd.read_sql_query(query, conn, params=params)
        return df
    finally:
        conn.close()

# ------------------------------------------------------------
# Streamlit UI
# ------------------------------------------------------------
st.set_page_config(page_title="E-commerce Dashboard", layout="wide")
st.title("📊 Bảng điều khiển lượt xem sản phẩm")

# Date selector – default to today
selected_date = st.sidebar.date_input("Chọn ngày", value=date.today())
start_ts = int(datetime.combine(selected_date, datetime.min.time()).timestamp())
end_ts = int(datetime.combine(selected_date + timedelta(days=1), datetime.min.time()).timestamp())

st.sidebar.markdown(f"**Ngày được chọn:** {selected_date.strftime('%d/%m/%Y')}")

# ------------------------------------------------------------
# Report 1 & 2: Top products & top countries (side by side)
# ------------------------------------------------------------
col1, col2 = st.columns(2)

with col1:
    st.subheader("🔝 Top 10 sản phẩm xem nhiều nhất")
    query_p = """
        SELECT f.product_id, COUNT(*) AS views
        FROM fact_log f
        JOIN dim_time t ON f.time_id = t.time_id
        WHERE t.time_stamp >= %(start)s AND t.time_stamp < %(end)s
          AND f.product_id IS NOT NULL
        GROUP BY f.product_id
        ORDER BY views DESC
        LIMIT 10
    """
    df_p = run_query(query_p, {"start": start_ts, "end": end_ts})
    if not df_p.empty:
        st.bar_chart(df_p.set_index("product_id"))
        st.dataframe(df_p, use_container_width=True)
    else:
        st.info("Không có dữ liệu")

with col2:
    st.subheader("🌍 Top 10 quốc gia xem nhiều nhất")
    query_c = """
        SELECT l.country, COUNT(*) AS views
        FROM fact_log f
        JOIN dim_location l ON f.location_id = l.location_id
        JOIN dim_time t ON f.time_id = t.time_id
        WHERE t.time_stamp >= %(start)s AND t.time_stamp < %(end)s
          AND l.country IS NOT NULL AND l.country != ''
        GROUP BY l.country
        ORDER BY views DESC
        LIMIT 10
    """
    df_c = run_query(query_c, {"start": start_ts, "end": end_ts})
    if not df_c.empty:
        st.bar_chart(df_c.set_index("country"))
        st.dataframe(df_c, use_container_width=True)
    else:
        st.info("Không có dữ liệu")

# ------------------------------------------------------------
# Report 3: Top 5 referrer URLs
# ------------------------------------------------------------
st.subheader("🔗 Top 5 Referrer URL")
query_r = """
    SELECT f.referrer_url, COUNT(*) AS views
    FROM fact_log f
    JOIN dim_time t ON f.time_id = t.time_id
    WHERE t.time_stamp >= %(start)s AND t.time_stamp < %(end)s
      AND f.referrer_url IS NOT NULL
    GROUP BY f.referrer_url
    ORDER BY views DESC
    LIMIT 5
"""
df_r = run_query(query_r, {"start": start_ts, "end": end_ts})
if not df_r.empty:
    st.dataframe(df_r, use_container_width=True)
else:
    st.info("Không có dữ liệu")

# ------------------------------------------------------------
# Report 4: Store views by selected country (with date filter)
# ------------------------------------------------------------
st.subheader("🏬 Store ID theo quốc gia (trong ngày đã chọn)")

# Get list of countries that have data
country_list = run_query(
    "SELECT DISTINCT country FROM dim_location WHERE country IS NOT NULL AND country != '' ORDER BY country"
)
if not country_list.empty:
    selected_country = st.selectbox("Chọn quốc gia", country_list["country"].tolist())
    query_s = """
        SELECT f.store_id, COUNT(*) AS views
        FROM fact_log f
        JOIN dim_location l ON f.location_id = l.location_id
        JOIN dim_time t ON f.time_id = t.time_id
        WHERE l.country = %(country)s
          AND t.time_stamp >= %(start)s AND t.time_stamp < %(end)s
        GROUP BY f.store_id
        ORDER BY views DESC
    """
    df_s = run_query(query_s, {"country": selected_country, "start": start_ts, "end": end_ts})
    if not df_s.empty:
        st.bar_chart(df_s.set_index("store_id"))
        st.dataframe(df_s, use_container_width=True)
    else:
        st.warning(f"Không có dữ liệu cho quốc gia '{selected_country}' trong ngày đã chọn")
else:
    st.info("Không có dữ liệu quốc gia")

# ------------------------------------------------------------
# Report 5: Hourly distribution for a selected product
# ------------------------------------------------------------
st.subheader("⏰ Lượt xem theo giờ của sản phẩm")

# Get list of product IDs that appear in fact_log
product_list = run_query(
    "SELECT DISTINCT product_id FROM fact_log WHERE product_id IS NOT NULL ORDER BY product_id"
)
if not product_list.empty:
    selected_product = st.selectbox("Chọn Product ID", product_list["product_id"].tolist())
    query_h = """
        SELECT t.hour, COUNT(*) AS views
        FROM fact_log f
        JOIN dim_time t ON f.time_id = t.time_id
        WHERE f.product_id = %(prod)s
          AND t.time_stamp >= %(start)s AND t.time_stamp < %(end)s
        GROUP BY t.hour
        ORDER BY t.hour
    """
    df_h = run_query(query_h, {"prod": selected_product, "start": start_ts, "end": end_ts})
    if not df_h.empty:
        st.line_chart(df_h.set_index("hour"))
        st.dataframe(df_h, use_container_width=True)
    else:
        st.warning("Không có dữ liệu trong ngày đã chọn")
else:
    st.info("Không có sản phẩm nào")

# ------------------------------------------------------------
# Report 6: Hourly views by browser & OS
# ------------------------------------------------------------
st.subheader("🖥️ Lượt xem theo giờ - Browser & OS")
query_bo = """
    SELECT t.hour, d.browser, d.os, COUNT(*) AS views
    FROM fact_log f
    JOIN dim_time t ON f.time_id = t.time_id
    JOIN dim_device d ON f.device_id = d.device_id
    WHERE t.time_stamp >= %(start)s AND t.time_stamp < %(end)s
    GROUP BY t.hour, d.browser, d.os
    ORDER BY t.hour, d.browser, d.os
"""
df_bo = run_query(query_bo, {"start": start_ts, "end": end_ts})
if not df_bo.empty:
    # Create a combined label for the pivot
    df_bo["label"] = df_bo["browser"] + " / " + df_bo["os"]
    pivot = df_bo.pivot(index="hour", columns="label", values="views").fillna(0)
    st.line_chart(pivot)
    st.dataframe(df_bo, use_container_width=True)
else:
    st.info("Không có dữ liệu")

# ------------------------------------------------------------
# Refresh button
# ------------------------------------------------------------
if st.sidebar.button("🔄 Làm mới tất cả báo cáo"):
    st.cache_data.clear()
    st.rerun()