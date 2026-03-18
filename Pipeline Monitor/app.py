import streamlit as st
import pandas as pd
import time
from datetime import datetime
from snowflake.snowpark.context import get_active_session

# -------------------------
# Configuration
# -------------------------
DEFAULT_LOOKBACK_DAYS = 1
COPY_HISTORY_LIMIT = 5000
MAX_RENDER_ROWS = 500
AUTO_REFRESH_INTERVAL_SEC = 60

# -------------------------
# Enhanced Design System
# -------------------------
PRIMARY_COLOR = "#05165d"
PRIMARY_COLOR_LIGHT = "#1e3a5f"
SECONDARY_COLOR_LIGHT = "#2a4a7c"
ACCENT_COLOR = "#32b8c6"
ACCENT_COLOR_LIGHT = "#5ac9d8"
TEXT_COLOR_LIGHT = "#ffffff"
TEXT_COLOR_DARK = "#1f2121"
CARD_SHADOW = "0 6px 20px rgba(5, 22, 93, 0.08)"
BORDER_RADIUS = "12px"
ERROR_RED = "#ef4444"
SUCCESS_GREEN = "#10b981"
WARNING_ORANGE = "#f59e0b"

# -------------------------
# Snowpark session
# -------------------------
session = None
try:
    session = get_active_session()
except Exception:
    session = None

if "config_database" not in st.session_state:
    st.session_state.config_database = "SNOWFLAKE"

db = st.session_state.config_database

st.set_page_config(
    page_title="Data Pipeline Monitor",
    layout="wide",
    initial_sidebar_state="collapsed",
    menu_items={"About": "Snowflake Data Pipeline Monitoring"}
)

# -------------------------
# Enhanced CSS
# -------------------------
st.markdown(f"""
<style>
:root {{
  --primary: {PRIMARY_COLOR};
  --primary-light: {PRIMARY_COLOR_LIGHT};
  --secondary: {SECONDARY_COLOR_LIGHT};
  --accent: {ACCENT_COLOR};
  --accent-light: {ACCENT_COLOR_LIGHT};
  --success: {SUCCESS_GREEN};
  --error: {ERROR_RED};
  --warning: {WARNING_ORANGE};
  --text-dark: {TEXT_COLOR_DARK};
  --text-light: {TEXT_COLOR_LIGHT};
}}

* {{ box-sizing: border-box; }}

html, body {{
  background: linear-gradient(135deg, #f8fafc 0%, #f1f5f9 100%);
  font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', 'Roboto', sans-serif;
}}

.main-header {{
  background: linear-gradient(135deg, var(--primary) 0%, var(--primary-light) 50%, var(--secondary) 100%);
  color: var(--text-light);
  padding: 28px 24px;
  border-radius: 16px;
  box-shadow: 0 10px 36px rgba(5, 22, 93, 0.15);
  margin-bottom: 24px;
}}

.main-header h1 {{
  margin: 0;
  font-size: 2.5rem;
  font-weight: 800;
  letter-spacing: -1px;
}}

.main-header p {{
  margin: 8px 0 0 0;
  opacity: 0.95;
  font-size: 1.05rem;
}}

.section-header {{
  display: flex;
  align-items: center;
  gap: 12px;
  margin-bottom: 20px;
  padding-bottom: 12px;
  border-bottom: 2px solid var(--primary);
}}

.section-header h2 {{
  margin: 0;
  font-size: 1.5rem;
  color: var(--primary);
  font-weight: 700;
}}

.status-badge {{
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 6px 12px;
  border-radius: 9px;
  font-weight: 600;
  font-size: 0.85rem;
}}

.status-badge.ok {{
  background: rgba(16, 185, 129, 0.1);
  color: var(--success);
}}

.status-badge.error {{
  background: rgba(239, 68, 68, 0.1);
  color: var(--error);
}}

.status-badge.warning {{
  background: rgba(245, 158, 11, 0.1);
  color: var(--warning);
}}

.metric-card {{
  background: white;
  border: 1px solid #e2e8f0;
  border-radius: 12px;
  padding: 16px;
  box-shadow: 0 1px 3px rgba(0, 0, 0, 0.05);
  transition: all 0.3s cubic-bezier(0.4, 0, 0.2, 1);
}}

.metric-card:hover {{
  box-shadow: 0 10px 25px rgba(5, 22, 93, 0.08);
  border-color: var(--accent);
  transform: translateY(-2px);
}}

.metric-label {{
  font-size: 0.85rem;
  color: #64748b;
  font-weight: 600;
  text-transform: uppercase;
  letter-spacing: 0.5px;
  margin-bottom: 8px;
}}

.metric-value {{
  font-size: 2rem;
  font-weight: 800;
  color: var(--primary);
  line-height: 1;
}}

.metric-subtext {{
  font-size: 0.85rem;
  color: #94a3b8;
  margin-top: 6px;
}}

.info-box {{
  background: linear-gradient(135deg, #dbeafe 0%, #e0f2fe 100%);
  border-left: 4px solid var(--accent);
  border-radius: 8px;
  padding: 14px;
  color: #0c4a6e;
  font-size: 0.95rem;
}}

.success-box {{
  background: linear-gradient(135deg, #dcfce7 0%, #d1fae5 100%);
  border-left: 4px solid var(--success);
  border-radius: 8px;
  padding: 14px;
  color: #166534;
  font-size: 0.95rem;
}}

.error-box {{
  background: linear-gradient(135deg, #fee2e2 0%, #fecaca 100%);
  border-left: 4px solid var(--error);
  border-radius: 8px;
  padding: 14px;
  color: #7f1d1d;
  font-size: 0.95rem;
}}

.stButton > button {{
  background: linear-gradient(135deg, var(--accent) 0%, var(--accent-light) 100%);
  color: white !important;
  border-radius: 10px !important;
  padding: 10px 20px !important;
  font-weight: 700 !important;
  border: none !important;
  box-shadow: 0 4px 12px rgba(50, 184, 198, 0.3) !important;
  transition: all 0.3s ease !important;
}}

.stButton > button:hover {{
  box-shadow: 0 6px 20px rgba(50, 184, 198, 0.4) !important;
  transform: translateY(-2px) !important;
}}

.controls-container {{
  background: white;
  border-radius: 12px;
  padding: 20px;
  border: 1px solid #e2e8f0;
  margin-bottom: 20px;
  box-shadow: 0 1px 3px rgba(0, 0, 0, 0.05);
}}

.footer {{
  text-align: center;
  color: #94a3b8;
  margin-top: 32px;
  padding-top: 24px;
  border-top: 1px solid #e2e8f0;
  font-size: 0.9rem;
}}

.footer-text {{
  margin: 6px 0;
}}

.refresh-timer {{
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 8px 12px;
  background: rgba(50, 184, 198, 0.1);
  border-radius: 6px;
  color: var(--accent);
  font-weight: 600;
  font-size: 0.9rem;
}}

</style>
""", unsafe_allow_html=True)

# -------------------------
# Session state initialization
# -------------------------
if "app_started" not in st.session_state:
    st.session_state.app_started = True
if "last_check_time" not in st.session_state:
    st.session_state.last_check_time = time.time()
if "days_value" not in st.session_state:
    st.session_state.days_value = 30
if "history_days" not in st.session_state:
    st.session_state.history_days = 7

# -------------------------
# Discovery & metadata helpers
# -------------------------
@st.cache_data(ttl=30)
def list_account_usage_pipes(limit=2000):
    """Read SNOWFLAKE.ACCOUNT_USAGE.PIPES (auto-ingest pipes)."""
    global session
    if not session:
        return pd.DataFrame()
    try:
        q = f"""
        SELECT PIPE_ID, PIPE_NAME, PIPE_SCHEMA, PIPE_CATALOG AS DATABASE_NAME, CREATED, DEFINITION
        FROM SNOWFLAKE.ACCOUNT_USAGE.PIPES
        WHERE PIPE_NAME IS NOT NULL
        ORDER BY CREATED DESC
        LIMIT {limit}
        """
        return session.sql(q).to_pandas()
    except Exception as e:
        print(f"[list_account_usage_pipes] failed: {e}")
        return pd.DataFrame()

@st.cache_data(ttl=30)
def get_copy_history_account(days_window=7, limit=10000):
    """Read recent rows from SNOWFLAKE.ACCOUNT_USAGE.COPY_HISTORY."""
    global session
    if not session:
        return pd.DataFrame()
    try:
        q = f"""
        SELECT PIPE_NAME, TABLE_NAME, FILE_NAME, LAST_LOAD_TIME, ROW_COUNT, ERROR_COUNT, FIRST_ERROR_MESSAGE, STATUS
        FROM SNOWFLAKE.ACCOUNT_USAGE.COPY_HISTORY
        WHERE LAST_LOAD_TIME >= DATEADD(day, -{days_window}, CURRENT_TIMESTAMP())
          AND PIPE_NAME IS NOT NULL
        ORDER BY LAST_LOAD_TIME DESC
        LIMIT {limit}
        """
        return session.sql(q).to_pandas()
    except Exception as e:
        print(f"[get_copy_history_account] failed: {e}")
        return pd.DataFrame()

# -------------------------
# Aggregation helpers
# -------------------------
@st.cache_data(ttl=20)
def build_failures_summary(days_window=7):
    """Return aggregated failures per pipe from COPY_HISTORY."""
    ch = get_copy_history_account(days_window=days_window, limit=COPY_HISTORY_LIMIT)
    if ch.empty:
        return pd.DataFrame(columns=["Pipe", "TotalErrors", "LastLoad", "LastErrorMessage"])
    ch["ERROR_COUNT"] = ch["ERROR_COUNT"].fillna(0).astype(int)
    agg = ch.groupby("PIPE_NAME", as_index=False).agg({
        "LAST_LOAD_TIME": "max",
        "ERROR_COUNT": "sum",
        "FIRST_ERROR_MESSAGE": lambda s: next((str(x) for x in s if pd.notna(x)), "")
    }).rename(columns={"PIPE_NAME": "Pipe", "LAST_LOAD_TIME": "LastLoad", "ERROR_COUNT": "TotalErrors", "FIRST_ERROR_MESSAGE": "LastErrorMessage"})
    agg["LastLoad"] = pd.to_datetime(agg["LastLoad"])
    agg["TotalErrors"] = agg["TotalErrors"].fillna(0).astype(int)
    agg = agg[agg["TotalErrors"] > 0]
    return agg.sort_values(["TotalErrors", "LastLoad"], ascending=[False, False])

@st.cache_data(ttl=20)
def build_load_stats_summary(days_window=7):
    """Return load statistics: total loads, successful loads, failed loads per pipe."""
    ch = get_copy_history_account(days_window=days_window, limit=COPY_HISTORY_LIMIT)
    if ch.empty:
        return pd.DataFrame(columns=["Pipe", "TotalLoads", "SuccessfulLoads", "FailedLoads", "SuccessRate"])
   
    ch["ERROR_COUNT"] = ch["ERROR_COUNT"].fillna(0).astype(int)
   
    agg = ch.groupby("PIPE_NAME", as_index=False).agg({
        "ERROR_COUNT": [
            "count",
            lambda x: (x == 0).sum(),
            lambda x: (x > 0).sum()
        ]
    })
    agg.columns = ["Pipe", "TotalLoads", "SuccessfulLoads", "FailedLoads"]
   
    agg["SuccessRate"] = (agg["SuccessfulLoads"] / agg["TotalLoads"] * 100).round(2)
    agg["SuccessRate"] = agg["SuccessRate"].astype(str) + "%"
   
    return agg.sort_values("TotalLoads", ascending=False)

@st.cache_data(ttl=600)
def get_snowpipe_data(_session, days):
    """Fetch snowpipe data from COPY_HISTORY."""
    if not _session:
        return pd.DataFrame()
    sql = f"""
        SELECT
            PIPE_NAME,
            TABLE_NAME,
            FILE_NAME,
            LAST_LOAD_TIME,
            FIRST_COMMIT_TIME,
            ROW_COUNT,
            ERROR_COUNT,
            CASE
                WHEN ERROR_COUNT > 0 THEN 'FAILED'
                WHEN STATUS ILIKE '%LOADED%' THEN 'SUCCESS'
                ELSE 'PARTIAL'
            END AS STATUS
        FROM {db}.ACCOUNT_USAGE.COPY_HISTORY
        WHERE PIPE_NAME IS NOT NULL
          AND LAST_LOAD_TIME >= DATEADD(day, -{days}, CURRENT_TIMESTAMP())
        ORDER BY LAST_LOAD_TIME DESC
    """
    try:
        return _session.sql(sql).to_pandas()
    except Exception as e:
        print(f"[get_snowpipe_data] failed: {e}")
        return pd.DataFrame()

# ========================
# Main UI
# ========================

st.markdown(
    f'<div class="main-header"><h1>Data Pipeline Monitor</h1><p>Real-time Snowflake Pipeline Monitoring</p></div>',
    unsafe_allow_html=True
)

# ========================
# TAB STRUCTURE
# ========================
tab_auto_ingest, tab_failures, tab_load_history, tab_pipeline_summary, tab_lineage, tab_event_log, tab_cost, tab_errors, tab_reliability, tab_inactive = st.tabs([
    "Pipelines",
    "Failures",
    "Load History",
    "Pipeline Summary",
    "Lineage",
    "Event Log",
    "Cost & Efficiency",
    "Error Rates",
    "Reliability & SLA",
    "Inactive/Deleted"
])

# ========================
# TAB 1: AUTO-INGEST PIPES
# ========================
with tab_auto_ingest:
    st.markdown('<div class="section-header"><h2>Auto-ingest Pipelines</h2></div>', unsafe_allow_html=True)
   
    with st.container():
        st.markdown('<div class="controls-container">', unsafe_allow_html=True)
        col1, col2 = st.columns([3, 1])
        with col1:
            st.write("**View all active pipelines from SNOWFLAKE.ACCOUNT_USAGE.PIPES**")
        with col2:
            refresh_auto = st.button("Refresh", key="refresh_auto")
        st.markdown('</div>', unsafe_allow_html=True)

    if not session:
        st.markdown('<div class="error-box">Snowpark session not available. Check your connection.</div>', unsafe_allow_html=True)
    else:
        acct_df = list_account_usage_pipes(limit=2000)

        if acct_df.empty:
            st.markdown(
                '<div class="info-box">No rows returned from ACCOUNT_USAGE.PIPES (none present or insufficient privileges).</div>',
                unsafe_allow_html=True
            )
        else:
            lower_map = {c.lower(): c for c in acct_df.columns}
            rename_map = {}

            if "pipe_id" in lower_map:
                rename_map[lower_map["pipe_id"]] = "PIPE_ID"
            if "pipe_name" in lower_map:
                rename_map[lower_map["pipe_name"]] = "Pipe"
            elif "name" in lower_map:
                rename_map[lower_map["name"]] = "Pipe"
            if "database_name" in lower_map:
                rename_map[lower_map["database_name"]] = "Database"
            elif "pipe_catalog" in lower_map:
                rename_map[lower_map["pipe_catalog"]] = "Database"
            if "pipe_schema" in lower_map:
                rename_map[lower_map["pipe_schema"]] = "Schema"
            elif "schema_name" in lower_map:
                rename_map[lower_map["schema_name"]] = "Schema"
            if "created_on" in lower_map:
                rename_map[lower_map["created_on"]] = "CREATED"
            elif "created" in lower_map:
                rename_map[lower_map["created"]] = "CREATED"
            if "definition" in lower_map:
                rename_map[lower_map["definition"]] = "DEFINITION"

            acct_df = acct_df.rename(columns=rename_map)

            wanted_cols = ["PIPE_ID", "Pipe", "Database", "Schema", "CREATED", "DEFINITION"]
            present_cols = [col for col in wanted_cols if col in acct_df.columns]

            if present_cols:
                display_acct = acct_df[present_cols].head(MAX_RENDER_ROWS).copy()
            else:
                display_acct = acct_df.head(MAX_RENDER_ROWS).copy()

            col1, col2, col3, col4 = st.columns(4)
            with col1:
                st.markdown(f"""
                <div class="metric-card">
                    <div class="metric-label">Total Pipelines</div>
                    <div class="metric-value">{len(display_acct)}</div>
                </div>
                """, unsafe_allow_html=True)
            with col2:
                st.markdown(f"""
                <div class="metric-card">
                    <div class="metric-label">Databases</div>
                    <div class="metric-value">{display_acct['Database'].nunique() if 'Database' in display_acct.columns else 0}</div>
                </div>
                """, unsafe_allow_html=True)
            with col3:
                st.markdown(f"""
                <div class="metric-card">
                    <div class="metric-label">Schemas</div>
                    <div class="metric-value">{display_acct['Schema'].nunique() if 'Schema' in display_acct.columns else 0}</div>
                </div>
                """, unsafe_allow_html=True)
            with col4:
                st.markdown(f"""
                <div class="metric-card">
                    <div class="metric-label">Last Updated</div>
                    <div class="metric-subtext" style="font-size: 0.9rem;">Just now</div>
                </div>
                """, unsafe_allow_html=True)

            st.divider()
            st.dataframe(display_acct, use_container_width=True, height=500)

# ========================
# TAB 2: FAILURES
# ========================
with tab_failures:
    st.markdown('<div class="section-header"><h2>Pipeline Failures</h2></div>', unsafe_allow_html=True)

    with st.container():
        st.markdown('<div class="controls-container">', unsafe_allow_html=True)
        col1, col2, col3 = st.columns([2, 1, 1])
        with col1:
            days_window = st.number_input("Lookback period (days)", min_value=1, max_value=90, value=7, key="failures_days")
        with col2:
            refresh_fail = st.button("Refresh Now", key="refresh_fail")
        with col3:
            current_time = time.time()
            time_since_check = current_time - st.session_state.last_check_time
            next_refresh = max(0, AUTO_REFRESH_INTERVAL_SEC - int(time_since_check))
            st.markdown(f'<div class="refresh-timer">Next check: {next_refresh}s</div>', unsafe_allow_html=True)
        st.markdown('</div>', unsafe_allow_html=True)

    if not session:
        st.markdown('<div class="error-box">Snowpark session not available. Check your connection.</div>', unsafe_allow_html=True)
    else:
        try:
            failures_df = build_failures_summary(days_window=days_window)
        except Exception as e:
            st.error(f"Failed to query COPY_HISTORY: {e}")
            failures_df = pd.DataFrame()

        if failures_df.empty:
            st.markdown('<div class="success-box">No failures detected in the selected window.</div>', unsafe_allow_html=True)
        else:
            failures_df["LastLoad"] = pd.to_datetime(failures_df["LastLoad"])
            failures_df = failures_df.sort_values(["TotalErrors", "LastLoad"], ascending=[False, False])

            total_failing = len(failures_df[failures_df["TotalErrors"] > 0])
            total_errors = failures_df["TotalErrors"].sum()

            col1, col2, col3, col4 = st.columns(4)
            with col1:
                st.markdown(f"""
                <div class="metric-card">
                    <div class="metric-label">Failing Pipelines</div>
                    <div class="metric-value" style="color: var(--error);">{total_failing}</div>
                </div>
                """, unsafe_allow_html=True)
            with col2:
                st.markdown(f"""
                <div class="metric-card">
                    <div class="metric-label">Total Errors</div>
                    <div class="metric-value" style="color: var(--error);">{int(total_errors)}</div>
                </div>
                """, unsafe_allow_html=True)
            with col3:
                st.markdown(f"""
                <div class="metric-card">
                    <div class="metric-label">Avg Errors/Pipe</div>
                    <div class="metric-value">{int(total_errors / total_failing) if total_failing > 0 else 0}</div>
                </div>
                """, unsafe_allow_html=True)
            with col4:
                st.markdown(f"""
                <div class="metric-card">
                    <div class="metric-label">Window</div>
                    <div class="metric-value" style="font-size: 1.5rem;">{days_window}d</div>
                </div>
                """, unsafe_allow_html=True)

            st.divider()

            display_failures = failures_df[["Pipe", "TotalErrors", "LastLoad", "LastErrorMessage"]].head(MAX_RENDER_ROWS).copy()
            display_failures = display_failures.rename(columns={"LastLoad": "Last Failure", "LastErrorMessage": "Sample Error", "TotalErrors": "Error Count"})
            st.dataframe(display_failures, use_container_width=True, height=500)

# ========================
# TAB 3: LOAD HISTORY
# ========================
with tab_load_history:
    st.markdown('<div class="section-header"><h2>Load History & Statistics</h2></div>', unsafe_allow_html=True)

    with st.container():
        st.markdown('<div class="controls-container">', unsafe_allow_html=True)
        col1, col2 = st.columns([3, 1])
        with col1:
            days_window_loads = st.number_input("Lookback period (days)", min_value=1, max_value=90, value=7, key="load_history_days")
        with col2:
            refresh_loads = st.button("Refresh", key="refresh_loads")
        st.markdown('</div>', unsafe_allow_html=True)

    if not session:
        st.markdown('<div class="error-box">Snowpark session not available. Check your connection.</div>', unsafe_allow_html=True)
    else:
        try:
            load_stats_df = build_load_stats_summary(days_window=days_window_loads)
        except Exception as e:
            st.error(f"Failed to query load statistics: {e}")
            load_stats_df = pd.DataFrame()

        if load_stats_df.empty:
            st.markdown('<div class="info-box">No load history found in the selected window.</div>', unsafe_allow_html=True)
        else:
            total_all_loads = load_stats_df["TotalLoads"].sum()
            total_successful = load_stats_df["SuccessfulLoads"].sum()
            total_failed = load_stats_df["FailedLoads"].sum()
            overall_success_rate = (total_successful / total_all_loads * 100).round(2) if total_all_loads > 0 else 0

            col1, col2, col3, col4 = st.columns(4)
            with col1:
                st.markdown(f"""
                <div class="metric-card">
                    <div class="metric-label">Total Loads</div>
                    <div class="metric-value">{int(total_all_loads)}</div>
                </div>
                """, unsafe_allow_html=True)
            with col2:
                st.markdown(f"""
                <div class="metric-card">
                    <div class="metric-label">Successful Loads</div>
                    <div class="metric-value" style="color: var(--success);">{int(total_successful)}</div>
                </div>
                """, unsafe_allow_html=True)
            with col3:
                st.markdown(f"""
                <div class="metric-card">
                    <div class="metric-label">Failed Loads</div>
                    <div class="metric-value" style="color: var(--error);">{int(total_failed)}</div>
                </div>
                """, unsafe_allow_html=True)
            with col4:
                st.markdown(f"""
                <div class="metric-card">
                    <div class="metric-label">Success Rate</div>
                    <div class="metric-value" style="color: var(--success);">{overall_success_rate}%</div>
                </div>
                """, unsafe_allow_html=True)

            st.divider()

            display_load_stats = load_stats_df[["Pipe", "TotalLoads", "SuccessfulLoads", "FailedLoads", "SuccessRate"]].head(MAX_RENDER_ROWS).copy()
            display_load_stats = display_load_stats.rename(columns={
                "Pipe": "Pipeline Name",
                "TotalLoads": "Total Loads",
                "SuccessfulLoads": "Successful",
                "FailedLoads": "Failed",
                "SuccessRate": "Success Rate"
            })
            st.dataframe(display_load_stats, use_container_width=True, height=500)

            st.divider()
            st.subheader("All Load Events")
            try:
                all_loads_df = get_copy_history_account(days_window=days_window_loads, limit=COPY_HISTORY_LIMIT)
                if not all_loads_df.empty:
                    all_loads_df["LAST_LOAD_TIME"] = pd.to_datetime(all_loads_df["LAST_LOAD_TIME"])
                    all_loads_df["ERROR_COUNT"] = all_loads_df["ERROR_COUNT"].fillna(0).astype(int)
                    all_loads_df = all_loads_df.sort_values("LAST_LOAD_TIME", ascending=False)
                   
                    display_cols = ["PIPE_NAME", "TABLE_NAME", "FILE_NAME", "LAST_LOAD_TIME", "ROW_COUNT", "ERROR_COUNT", "FIRST_ERROR_MESSAGE", "STATUS"]
                    present_cols = [col for col in display_cols if col in all_loads_df.columns]
                   
                    display_all_loads = all_loads_df[present_cols].head(MAX_RENDER_ROWS).copy()
                    display_all_loads = display_all_loads.rename(columns={
                        "PIPE_NAME": "Pipe",
                        "TABLE_NAME": "Table",
                        "FILE_NAME": "File Name",
                        "LAST_LOAD_TIME": "Load Time",
                        "ROW_COUNT": "Rows Loaded",
                        "ERROR_COUNT": "Errors",
                        "FIRST_ERROR_MESSAGE": "Error Message",
                        "STATUS": "Status"
                    })
                   
                    st.dataframe(display_all_loads, use_container_width=True, height=600)
            except Exception as e:
                st.error(f"Failed to load full history: {e}")

# ========================
# TAB 4: PIPELINE SUMMARY
# ========================
with tab_pipeline_summary:
    st.markdown('<div class="section-header"><h2>Pipeline Summary</h2></div>', unsafe_allow_html=True)

    col1, col2 = st.columns([4, 0.6])
    with col1:
        slider_val = st.slider(
            "Select number of days for summary",
            min_value=1, max_value=90,
            value=st.session_state.days_value,
            key="slider_days"
        )
    with col2:
        input_val = st.number_input(
            "Days", min_value=1, max_value=90,
            value=st.session_state.days_value,
            step=1, label_visibility="collapsed"
        )
    if input_val != st.session_state.days_value:
        st.session_state.days_value = input_val
    elif slider_val != st.session_state.days_value:
        st.session_state.days_value = slider_val
    days = st.session_state.days_value
    st.caption(f"Showing pipeline activity for the last **{days} days**")

    if not session:
        st.markdown('<div class="error-box">Snowpark session not available. Check your connection.</div>', unsafe_allow_html=True)
    else:
        detail_df = get_snowpipe_data(session, days)

        if not detail_df.empty:
            total_pipes = detail_df["PIPE_NAME"].nunique()
            success_pipes = sorted(detail_df.loc[detail_df["STATUS"] == "SUCCESS", "PIPE_NAME"].unique().tolist())
            failed_pipes = sorted(detail_df.loc[detail_df["STATUS"] == "FAILED", "PIPE_NAME"].unique().tolist())
            partial_pipes = sorted(detail_df.loc[detail_df["STATUS"] == "PARTIAL", "PIPE_NAME"].unique().tolist())

            c1, c2, c3, c4 = st.columns(4)
            c1.markdown(f"<div style='background-color:#f4f4f4; padding:12px; border-radius:10px; text-align:center;'><b>Total Pipelines</b><br>{total_pipes}</div>", unsafe_allow_html=True)
            c2.markdown(f"<div style='background-color:#e8f9e8; padding:12px; border-radius:10px; text-align:center;'><b>Successful</b><br>{len(success_pipes)}</div>", unsafe_allow_html=True)
            c3.markdown(f"<div style='background-color:#fdeaea; padding:12px; border-radius:10px; text-align:center;'><b>Failed</b><br>{len(failed_pipes)}</div>", unsafe_allow_html=True)
            c4.markdown(f"<div style='background-color:#fff4e5; padding:12px; border-radius:10px; text-align:center;'><b>Partial</b><br>{len(partial_pipes)}</div>", unsafe_allow_html=True)

            st.markdown("---")

            st.subheader("Pipelines by Status")

            if success_pipes or failed_pipes or partial_pipes:
                def display_pipeline_list(title, pipelines, color):
                    with st.expander(title):
                        if pipelines:
                            for pipe in pipelines:
                                st.markdown(f"- <span style='color:{color}; font-family:monospace;'>{pipe}</span>", unsafe_allow_html=True)
                        else:
                            st.write("_No pipelines found._")

                display_pipeline_list("View Successful Pipelines", success_pipes, "#2ECC71")
                display_pipeline_list("View Failed Pipelines", failed_pipes, "#E74C3C")
                display_pipeline_list("View Partial Pipelines", partial_pipes, "#F1C40F")
            else:
                st.info("No Snowpipe activity found for the selected period.")

            st.markdown("### Pipeline Overview")
            st.divider()

            try:
                copy_sql = f"""
                SELECT
                    PIPE_NAME,
                    TABLE_NAME AS DESTINATION,
                    STAGE_LOCATION AS SOURCE,
                    FILE_NAME,
                    ROW_COUNT,
                    ERROR_COUNT,
                    FIRST_ERROR_MESSAGE AS ERROR_MESSAGE,
                    STATUS,
                    LAST_LOAD_TIME
                FROM {db}.ACCOUNT_USAGE.COPY_HISTORY
                WHERE PIPE_NAME IS NOT NULL
                  AND LAST_LOAD_TIME >= DATEADD(day, -{days}, CURRENT_TIMESTAMP())
                ORDER BY LAST_LOAD_TIME DESC
                """
                copy_df = session.sql(copy_sql).to_pandas()

                if not copy_df.empty:
                    copy_df = copy_df.rename(columns={
                        "PIPE_NAME": "Pipeline Name",
                        "STATUS": "Status",
                        "SOURCE": "Source",
                        "DESTINATION": "Destination",
                        "ROW_COUNT": "Rows Inserted",
                        "ERROR_MESSAGE": "Error Message",
                        "FILE_NAME": "File"
                    })

                    copy_df = copy_df[[
                        "Pipeline Name",
                        "Status",
                        "Source",
                        "Destination",
                        "File",
                        "Rows Inserted",
                        "Error Message"
                    ]]

                    st.dataframe(copy_df, use_container_width=True, hide_index=True)
                else:
                    st.info("No pipeline data found for the selected period.")
            except Exception as e:
                st.error(f"Failed to load pipeline overview: {e}")
        else:
            st.info("No pipeline data found for the selected period.")

# ========================
# TAB 5: LINEAGE
# ========================
with tab_lineage:
    st.markdown('<div class="section-header"><h2>Pipeline Lineage</h2></div>', unsafe_allow_html=True)

    if not session:
        st.markdown('<div class="error-box">Snowpark session not available. Check your connection.</div>', unsafe_allow_html=True)
    else:
        try:
            pipe_list = session.sql(f"""
                SELECT DISTINCT PIPE_NAME
                FROM {db}.ACCOUNT_USAGE.COPY_HISTORY
                WHERE PIPE_NAME IS NOT NULL
                ORDER BY PIPE_NAME
            """).to_pandas()["PIPE_NAME"].tolist()

            selected_pipe = st.selectbox("Select a pipeline to view lineage", options=pipe_list, key="lineage_select")

            if selected_pipe:
                lineage_sql = f"""
                SELECT
                    STAGE_LOCATION AS UPSTREAM_ASSET,
                    TABLE_CATALOG_NAME || '.' || TABLE_SCHEMA_NAME || '.' || TABLE_NAME AS DOWNSTREAM_ASSET,
                    LAST_LOAD_TIME
                FROM {db}.ACCOUNT_USAGE.COPY_HISTORY
                WHERE PIPE_NAME = '{selected_pipe}'
                  AND TABLE_NAME IS NOT NULL
                ORDER BY LAST_LOAD_TIME DESC
                LIMIT 20
                """
                lineage_df = session.sql(lineage_sql).to_pandas()

                if lineage_df.empty:
                    st.info("No lineage data found for this pipeline.")
                else:
                    lineage_df = lineage_df.rename(columns={
                        "UPSTREAM_ASSET": "Upstream Assets",
                        "DOWNSTREAM_ASSET": "Downstream Assets",
                        "LAST_LOAD_TIME": "Last Load Time"
                    })
                    st.dataframe(lineage_df, use_container_width=True, hide_index=True)
            else:
                st.info("Select a pipeline from the dropdown to view lineage.")
        except Exception as e:
            st.error(f"Failed to load lineage data: {e}")

# ========================
# TAB 6: EVENT LOG
# ========================
with tab_event_log:
    st.markdown('<div class="section-header"><h2>Pipeline Event Log</h2></div>', unsafe_allow_html=True)

    if not session:
        st.markdown('<div class="error-box">Snowpark session not available. Check your connection.</div>', unsafe_allow_html=True)
    else:
        try:
            pipe_list = (
                session.sql(f"SELECT DISTINCT PIPE_NAME FROM {db}.ACCOUNT_USAGE.COPY_HISTORY WHERE PIPE_NAME IS NOT NULL ORDER BY PIPE_NAME")
                .to_pandas()["PIPE_NAME"]
                .tolist()
            )

            if not pipe_list:
                st.warning("No pipelines found in COPY_HISTORY.")
            else:
                selected_pipeline = st.selectbox("Select a Pipeline", pipe_list, index=0, key="event_log_pipe")

                col1, col2 = st.columns([4, 1])
                with col1:
                    days = st.slider("Select number of days", 1, 90, 30, key="event_days_slider")
                with col2:
                    input_days = st.number_input("Days", 1, 90, days, key="event_days_input", label_visibility="collapsed")
                    if input_days != days:
                        days = input_days

                st.caption(f"Showing event log for **{selected_pipeline}** (last {days} days)")

                event_log_sql = f"""
                SELECT
                    PIPE_NAME,
                    TABLE_NAME AS DESTINATION,
                    FILE_NAME,
                    LAST_LOAD_TIME AS EVENT_TIME,
                    ROW_COUNT,
                    ERROR_COUNT,
                    STATUS,
                    FIRST_ERROR_MESSAGE
                FROM {db}.ACCOUNT_USAGE.COPY_HISTORY
                WHERE PIPE_NAME = '{selected_pipeline}'
                  AND LAST_LOAD_TIME >= DATEADD(day, -{days}, CURRENT_TIMESTAMP())
                ORDER BY LAST_LOAD_TIME DESC
                """

                event_df = session.sql(event_log_sql).to_pandas()

                if event_df.empty:
                    st.info("No event data found for this pipeline in the selected window.")
                else:
                    st.dataframe(
                        event_df,
                        use_container_width=True,
                        hide_index=True
                    )
        except Exception as e:
            st.error(f"Failed to load event log: {e}")

# ========================
# TAB 7: COST & EFFICIENCY
# ========================
with tab_cost:
    st.markdown('<div class="section-header"><h2>Cost & Efficiency Metrics</h2></div>', unsafe_allow_html=True)

    col1, col2 = st.columns([4, 1])
    with col1:
        days = st.slider("Select number of days", 1, 90, 30, key="cost_days_slider")
    with col2:
        input_days = st.number_input("Days", 1, 90, days, key="cost_days_input", label_visibility="collapsed")
        if input_days != days:
            days = input_days

    st.caption(f"Showing top 10 high-cost pipelines (last {days} days)")

    if not session:
        st.markdown('<div class="error-box">Snowpark session not available. Check your connection.</div>', unsafe_allow_html=True)
    else:
        try:
            cost_sql = f"""
            SELECT
                PIPE_NAME,
                SUM(CREDITS_USED) AS TOTAL_CREDITS_USED
            FROM {db}.ACCOUNT_USAGE.PIPE_USAGE_HISTORY
            WHERE END_TIME >= DATEADD(day, -{days}, CURRENT_TIMESTAMP())
            GROUP BY PIPE_NAME
            ORDER BY TOTAL_CREDITS_USED DESC
            LIMIT 10
            """

            cost_df = session.sql(cost_sql).to_pandas()

            if cost_df.empty:
                st.info("No pipeline cost data found for the selected period.")
            else:
                st.dataframe(cost_df, use_container_width=True, hide_index=True)
                total_credits = cost_df["TOTAL_CREDITS_USED"].sum()
                st.markdown(
                    f"<div style='background-color:#f7f7f7; padding:10px; border-radius:8px; text-align:center;'>"
                    f"<b>Total Credits (Top 10 Pipelines):</b> {round(total_credits, 3)}</div>",
                    unsafe_allow_html=True
                )
        except Exception as e:
            st.error(f"Failed to load cost metrics: {e}")

# ========================
# TAB 8: ERROR RATES
# ========================
with tab_errors:
    st.markdown('<div class="section-header"><h2>Top Error Rates</h2></div>', unsafe_allow_html=True)

    col1, col2 = st.columns([4, 1])
    with col1:
        days = st.slider("Select number of days", 1, 90, 30, key="error_days_slider")
    with col2:
        input_days = st.number_input("Days", 1, 90, days, key="error_days_input", label_visibility="collapsed")
        if input_days != days:
            days = input_days

    st.caption(f"Showing top 10 pipelines with highest error counts (last {days} days)")

    if not session:
        st.markdown('<div class="error-box">Snowpark session not available. Check your connection.</div>', unsafe_allow_html=True)
    else:
        try:
            error_sql = f"""
            SELECT
                PIPE_NAME,
                SUM(ERROR_COUNT) AS TOTAL_ERRORS,
                MAX(FIRST_ERROR_MESSAGE) AS FIRST_ERROR_MESSAGE
            FROM {db}.ACCOUNT_USAGE.COPY_HISTORY
            WHERE LAST_LOAD_TIME >= DATEADD(day, -{days}, CURRENT_TIMESTAMP())
              AND PIPE_NAME IS NOT NULL
            GROUP BY PIPE_NAME
            HAVING SUM(ERROR_COUNT) > 0
            ORDER BY TOTAL_ERRORS DESC
            LIMIT 10
            """

            error_df = session.sql(error_sql).to_pandas()

            if error_df.empty:
                st.info("No pipelines with errors found for the selected period.")
            else:
                st.dataframe(error_df, use_container_width=True, hide_index=True)
                total_errors = error_df["TOTAL_ERRORS"].sum()
                st.markdown(
                    f"<div style='background-color:#fff7f7; padding:10px; border-radius:8px; text-align:center;'>"
                    f"<b>Total Errors (Top 10 Pipelines):</b> {int(total_errors)}</div>",
                    unsafe_allow_html=True
                )
        except Exception as e:
            st.error(f"Failed to load error rates: {e}")

# ========================
# TAB 9: RELIABILITY & SLA
# ========================
with tab_reliability:
    st.markdown('<div class="section-header"><h2>Pipeline Reliability & SLA Trends</h2></div>', unsafe_allow_html=True)

    col1, col2 = st.columns([4, 1])
    with col1:
        days = st.slider("Select number of days", 1, 90, 30, key="reliability_days_slider")
    with col2:
        input_days = st.number_input("Days", 1, 90, days, key="reliability_days_input", label_visibility="collapsed")
        if input_days != days:
            days = input_days

    if not session:
        st.markdown('<div class="error-box">Snowpark session not available. Check your connection.</div>', unsafe_allow_html=True)
    else:
        try:
            pipe_list_sql = f"""
            SELECT DISTINCT PIPE_NAME
            FROM {db}.ACCOUNT_USAGE.COPY_HISTORY
            WHERE PIPE_NAME IS NOT NULL
            ORDER BY PIPE_NAME
            """
            pipe_list_df = session.sql(pipe_list_sql).to_pandas()
            pipe_options = pipe_list_df["PIPE_NAME"].tolist()

            selected_pipe = st.selectbox(
                "Select a pipeline to analyze reliability:",
                pipe_options,
                index=0 if pipe_options else None,
                key="reliability_pipe_select"
            )

            if selected_pipe:
                st.caption(f"Showing reliability trends for pipeline **{selected_pipe}** (last {days} days)")

                reliability_sql = f"""
                SELECT
                    PIPE_NAME,
                    COUNT(*) AS TOTAL_RUNS,
                    COUNT_IF(COALESCE(ERROR_COUNT,0)=0) AS SUCCESSFUL_RUNS,
                    COUNT_IF(COALESCE(ERROR_COUNT,0)>0) AS FAILED_RUNS,
                    ROUND((COUNT_IF(COALESCE(ERROR_COUNT,0)=0) / NULLIF(COUNT(*),0)) * 100, 2) AS SUCCESS_RATE,
                    MAX(LAST_LOAD_TIME) AS LAST_LOAD_TIME
                FROM {db}.ACCOUNT_USAGE.COPY_HISTORY
                WHERE LAST_LOAD_TIME >= DATEADD(day, -{days}, CURRENT_TIMESTAMP())
                  AND PIPE_NAME = '{selected_pipe}'
                GROUP BY PIPE_NAME
                """

                reliability_df = session.sql(reliability_sql).to_pandas()

                if reliability_df.empty:
                    st.info("No reliability data found for the selected pipeline.")
                else:
                    reliability_df = reliability_df.fillna(0)
                    st.dataframe(reliability_df, use_container_width=True, hide_index=True)

                    st.markdown("#### Quick Reliability KPIs")
                    row = reliability_df.iloc[0]

                    kpi1, kpi2, kpi3, kpi4 = st.columns(4)
                    kpi1.metric("Success Rate (%)", round(row["SUCCESS_RATE"], 2))
                    kpi2.metric("Failed Runs", int(row["FAILED_RUNS"]))
                    kpi3.metric("Total Runs", int(row["TOTAL_RUNS"]))
                    kpi4.metric("Successful Runs", int(row["SUCCESSFUL_RUNS"]))
            else:
                st.info("Please select a pipeline to view reliability trends.")
        except Exception as e:
            st.error(f"Failed to load reliability data: {e}")

# ========================
# TAB 10: INACTIVE/DELETED
# ========================
with tab_inactive:
    st.markdown(
        '<div class="section-header"><h2>Inactive / Deleted Pipelines</h2></div>',
        unsafe_allow_html=True
    )

    if not session:
        st.markdown(
            '<div class="error-box">Snowpark session not available. Check your connection.</div>',
            unsafe_allow_html=True
        )
    else:
        try:
            inactive_sql = f"""
            SELECT
                PIPE_ID,
                PIPE_NAME,
                PIPE_OWNER,
                PIPE_SCHEMA,
                PIPE_CATALOG,
                CREATED,
                LAST_ALTERED,
                DELETED,
                IS_AUTOINGEST_ENABLED,
                OWNER_ROLE_TYPE,
                COMMENT
            FROM {db}.ACCOUNT_USAGE.PIPES
            WHERE DELETED IS NOT NULL
            ORDER BY DELETED DESC
            """

            inactive_df = session.sql(inactive_sql).to_pandas()

            if inactive_df.empty:
                st.markdown(
                    '<div class="success-box">No deleted or inactive pipelines found.</div>',
                    unsafe_allow_html=True
                )
            else:
                st.dataframe(inactive_df, use_container_width=True, hide_index=True)
                st.caption(f"Total deleted pipelines: {len(inactive_df)}")
        except Exception as e:
            st.error(f"Failed to load inactive/deleted pipelines: {e}")

# ========================
# AUTO-REFRESH LOGIC
# ========================
current_time = time.time()
time_since_last_check = current_time - st.session_state.last_check_time

if time_since_last_check >= AUTO_REFRESH_INTERVAL_SEC:
    st.session_state.last_check_time = current_time
    st.rerun()

# Footer
st.markdown(f'<div class="footer"><div class="footer-text">Data Pipeline Monitor - Snowflake Pipeline Monitoring</div></div>', unsafe_allow_html=True)