
import streamlit as st
import pandas as pd
import plotly.express as px
from pathlib import Path

st.set_page_config(
    page_title="Financial Analytics",
    layout="wide"
)

st.title("Pakistan Financial Analytics Dashboard")
st.write("Financial Analytics using Spark, Hive and Docker")

data_path = Path(__file__).resolve().parent.parent / "warehouse/tables/finance.db/observations"

df = pd.read_parquet(data_path)

df["Obs_date"] = pd.to_datetime(df["Obs_date"])

numeric_columns = [
    "Obs_value",
    "previous_value",
    "absolute_change",
    "percentage_change",
    "yoy_growth",
    "moving_average",
    "moving_average_13"
]

for column in numeric_columns:
    df[column] = pd.to_numeric(df[column])

st.sidebar.header("Filters")

dataset = st.sidebar.selectbox(
    "Select Dataset", df["set_name"].dropna().unique()
)

filtered_df = df[df["set_name"] == dataset]

series = st.sidebar.selectbox(
    "Select Financial Series",
    filtered_df["series_display_name"].dropna().unique()
)

filtered_df = filtered_df[
    filtered_df["series_display_name"] == series
]

key = st.sidebar.selectbox(
    "Series Key", filtered_df["series_key"].dropna().unique()
)

filtered_df = filtered_df[filtered_df["series_key"] == key]

unit = st.sidebar.selectbox(
    "Unit", filtered_df["unit"].dropna().unique()
)

filtered_df = filtered_df[filtered_df["unit"] == unit]
filtered_df = filtered_df.dropna(subset=["Obs_date"])

if filtered_df.empty:
    st.warning("No data available")
    st.stop()

start_date = st.sidebar.date_input(
    "Start Date", filtered_df["Obs_date"].min().date()
)

end_date = st.sidebar.date_input(
    "End Date", filtered_df["Obs_date"].max().date()
)

filtered_df = filtered_df[
    (filtered_df["Obs_date"] >= pd.Timestamp(start_date)) &
    (filtered_df["Obs_date"] <= pd.Timestamp(end_date))
]

filtered_df = filtered_df.sort_values("Obs_date")

if filtered_df.empty:
    st.warning("No data available for selected dates")
    st.stop()

st.header("Dataset Overview")

col1, col2, col3, col4 = st.columns(4)

col1.metric("Total Observations", len(df))
col2.metric("Unique Series Keys", df["series_key"].nunique())
col3.metric("Total Datasets", df["set_name"].nunique())
col4.metric("Reporting Period",
            f"{df['Obs_date'].min().year} - {df['Obs_date'].max().year}")

st.divider()

st.header("Latest Financial Performance")

st.write("Financial Series:", series)
st.write("Unit:", unit)

latest = filtered_df.iloc[-1]

st.write("Observation Date:", latest["Obs_date"].date())

col1, col2, col3 = st.columns(3)

col1.metric("Latest Value", round(latest["Obs_value"], 2))
col2.metric("Previous Value", round(latest["previous_value"], 2))
col3.metric("Absolute Change", round(latest["absolute_change"], 2))

col4, col5, col6 = st.columns(3)

col4.metric("Percentage Change (%)", round(latest["percentage_change"], 2))
col5.metric("Approximate YoY Growth (%)", round(latest["yoy_growth"], 2))
col6.metric("Trend Direction", str(latest["trend_direction"]))

st.divider()

st.header("Historical Financial Trends")

fig = px.line(
    filtered_df,
    x="Obs_date",
    y=["Obs_value", "moving_average", "moving_average_13"],
    title="Financial Values and Moving Averages"
)

st.plotly_chart(fig)

st.divider()

st.header("Financial Growth Analysis")

col1, col2 = st.columns(2)

with col1:
    fig = px.bar(
        filtered_df,
        x="Obs_date",
        y="percentage_change",
        title="Percentage Change (%)"
    )
    st.plotly_chart(fig)

with col2:
    fig = px.bar(
        filtered_df,
        x="Obs_date",
        y="absolute_change",
        title="Absolute Change"
    )
    st.plotly_chart(fig)

st.divider()

st.header("Trend Direction Distribution")

trend_df = filtered_df[
    filtered_df["trend_direction"].isin(
        ["Increasing", "Decreasing", "Unchanged"]
    )
]

trend_counts = trend_df["trend_direction"].value_counts().reset_index()

trend_counts.columns = ["Direction", "Count"]

fig = px.pie(
    trend_counts,
    names="Direction",
    values="Count",
    title="Financial Trend Distribution"
)

st.plotly_chart(fig)

st.divider()

st.header("Approximate Year-over-Year Growth")

fig = px.line(
    filtered_df,
    x="Obs_date",
    y="yoy_growth",
    title="Approximate YoY Growth (%)"
)

st.plotly_chart(fig)

st.caption("Growth calculated using a 52-observation lag.")

st.divider()

st.header("Financial Statistical Summary")

col1, col2, col3, col4 = st.columns(4)

col1.metric("Minimum Value", round(filtered_df["Obs_value"].min(), 2))
col2.metric("Maximum Value", round(filtered_df["Obs_value"].max(), 2))
col3.metric("Average Value", round(filtered_df["Obs_value"].mean(), 2))
col4.metric("Selected Observations", len(filtered_df))

st.divider()

st.header("Detailed Financial Data")

st.dataframe(filtered_df)
