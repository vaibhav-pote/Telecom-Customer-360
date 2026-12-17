
import streamlit as st
import pandas as pd
from pathlib import Path
from streamlit_autorefresh import st_autorefresh

# --------------------------------------------------
# PROJECT CONFIGURATION
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[1]

REPORT_FILE = (
    PROJECT_ROOT
    / "monitoring"
    / "data_quality_test_report.csv"
)

st.set_page_config(
    page_title="Telecom Customer 360 - Data Quality",
    page_icon="📊",
    layout="wide"
)

st_autorefresh(
    interval=30_000,
    key="data_quality_dashboard_refresh"
)

st.caption(
    f"Dashboard refreshed at: "
    f"{pd.Timestamp.now().strftime('%d-%m-%Y %H:%M:%S')}"
)

# --------------------------------------------------
# DASHBOARD TITLE
# --------------------------------------------------

st.title("Telecom Customer 360")
st.subheader("Data Quality Monitoring Dashboard")

st.caption(
    "Automated monitoring of PySpark data quality test executions"
)

st.divider()

# --------------------------------------------------
# LOAD TEST REPORT
# --------------------------------------------------

if not REPORT_FILE.exists():

    st.error("Data quality report file was not found.")

    st.info(
        "Run run_all_data_quality_tests.py first "
        "to generate the CSV report."
    )

    st.stop()

try:
    df = pd.read_csv(REPORT_FILE)

except Exception as error:
    st.error(f"Unable to read report: {error}")
    st.stop()

required_columns = [
    "run_timestamp",
    "test_name",
    "status",
    "duration_seconds",
    "return_code"
]

missing_columns = [
    column for column in required_columns
    if column not in df.columns
]

if missing_columns:
    st.error(f"Missing columns: {missing_columns}")
    st.stop()

if df.empty:
    st.warning("The report contains no test records.")
    st.stop()

# --------------------------------------------------
# DATA CLEANING
# --------------------------------------------------

df["run_timestamp"] = pd.to_datetime(
    df["run_timestamp"],
    errors="coerce"
)

df["duration_seconds"] = pd.to_numeric(
    df["duration_seconds"],
    errors="coerce"
)

df["status"] = df["status"].astype(str).str.upper()

df = df.dropna(subset=["run_timestamp"])

if df.empty:
    st.warning("No valid execution timestamps found.")
    st.stop()

# --------------------------------------------------
# SIDEBAR FILTERS
# --------------------------------------------------

st.sidebar.header("Dashboard Filters")

test_options = sorted(df["test_name"].unique())

selected_tests = st.sidebar.multiselect(
    "Select tests",
    options=test_options,
    default=test_options
)

status_options = sorted(df["status"].unique())

selected_status = st.sidebar.multiselect(
    "Select status",
    options=status_options,
    default=status_options
)

filtered_df = df[
    df["test_name"].isin(selected_tests)
    & df["status"].isin(selected_status)
].copy()

if filtered_df.empty:
    st.warning("No records match the selected filters.")
    st.stop()

# --------------------------------------------------
# KPI METRICS
# --------------------------------------------------

total_executions = len(filtered_df)

passed = (filtered_df["status"] == "PASS").sum()

failed = total_executions - passed

pass_rate = (
    (passed / total_executions) * 100
    if total_executions > 0
    else 0
)

avg_duration = filtered_df["duration_seconds"].mean()

col1, col2, col3, col4 = st.columns(4)

col1.metric("Total Test Executions", total_executions)

col2.metric("Passed", int(passed))

col3.metric("Failed / Other", int(failed))

col4.metric("Pass Rate", f"{pass_rate:.2f}%")

st.divider()

# --------------------------------------------------
# TEST STATUS CHART
# --------------------------------------------------

st.subheader("Test Status Distribution")

status_counts = (
    filtered_df["status"]
    .value_counts()
    .rename_axis("Status")
    .reset_index(name="Count")
)

chart_col1, chart_col2 = st.columns(2)

with chart_col1:
    st.bar_chart(
        status_counts,
        x="Status",
        y="Count"
    )

with chart_col2:
    st.subheader("Execution Time by Test")

    duration_summary = (
        filtered_df.groupby("test_name")[
            "duration_seconds"
        ].mean()
        .reset_index()
    )

    st.bar_chart(
        duration_summary,
        x="test_name",
        y="duration_seconds"
    )


# --------------------------------------------------
# EXECUTION PASS RATE TREND
# --------------------------------------------------

st.divider()

st.subheader("Data Quality Execution Trend")

# Group test results by execution timestamp
trend_df = (
    df.groupby("run_timestamp")
    .agg(
        total_tests=("test_name", "count"),
        passed_tests=(
            "status",
            lambda x: (x == "PASS").sum()
        )
    )
    .reset_index()
)

# Calculate pass percentage for each run
trend_df["pass_rate"] = (
    trend_df["passed_tests"]
    / trend_df["total_tests"]
    * 100
)

trend_df = trend_df.sort_values("run_timestamp")

st.line_chart(
    trend_df,
    x="run_timestamp",
    y="pass_rate",
    y_label="Pass Rate (%)"
)

st.caption(
    "Each point represents the pass percentage of one complete test run."
)

# --------------------------------------------------
# EXECUTION HISTORY
# --------------------------------------------------

st.divider()

st.subheader("Execution History")

history = (
    filtered_df
    .sort_values("run_timestamp", ascending=False)
)

st.dataframe(
    history,
    use_container_width=True,
    hide_index=True
)

# --------------------------------------------------
# RUN HISTORY SUMMARY
# --------------------------------------------------

st.divider()

st.subheader("Historical Run Summary")

run_summary = (
    filtered_df.groupby("run_timestamp")
    .agg(
        total_tests=("test_name", "count"),
        passed=("status", lambda x: (x == "PASS").sum()),
        failed=("status", lambda x: (x != "PASS").sum()),
        avg_duration=("duration_seconds", "mean")
    )
    .reset_index()
    .sort_values("run_timestamp", ascending=False)
)

run_summary["pass_rate"] = (
    run_summary["passed"]
    / run_summary["total_tests"]
    * 100
).round(2)

st.dataframe(
    run_summary,
    use_container_width=True,
    hide_index=True
)

# --------------------------------------------------
# DOWNLOAD REPORT
# --------------------------------------------------


# --------------------------------------------------
# LATEST RUN SUMMARY
# --------------------------------------------------

st.subheader("Latest Test Run")

latest_timestamp = df["run_timestamp"].max()

latest_run = df[
    df["run_timestamp"] == latest_timestamp
]

latest_total = len(latest_run)

latest_passed = (
    latest_run["status"] == "PASS"
).sum()

latest_failed = latest_total - latest_passed

latest_pass_rate = (
    latest_passed / latest_total * 100
    if latest_total > 0
    else 0
)

latest_col1, latest_col2, latest_col3, latest_col4 = st.columns(4)

latest_col1.metric(
    "Latest Run Time",
    latest_timestamp.strftime("%d-%m-%Y %H:%M:%S")
)

latest_col2.metric(
    "Tests Executed",
    latest_total
)

latest_col3.metric(
    "Tests Passed",
    int(latest_passed)
)

latest_col4.metric(
    "Latest Pass Rate",
    f"{latest_pass_rate:.2f}%"
)

if latest_failed == 0:
    st.success("Latest test run: ALL TESTS PASSED")
else:
    st.error(
        f"Latest test run: {latest_failed} test(s) failed or had errors."
    )


st.divider()

st.subheader("Download Report")

csv_data = filtered_df.to_csv(index=False).encode("utf-8")

st.download_button(
    label="Download Filtered CSV Report",
    data=csv_data,
    file_name="data_quality_report.csv",
    mime="text/csv"
)

st.caption(
    "Source: monitoring/data_quality_test_report.csv"
)
