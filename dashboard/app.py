"""Cheap & Green Power: Germany. Public Streamlit page.

Reads the gold CSV files that GitHub Actions exports from Databricks every
evening (branch "data" of this repo). Run locally with:
    streamlit run dashboard/app.py
"""

from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

REPO_RAW = "https://raw.githubusercontent.com/moosaayoubjatoi/energy-lakehouse-pipeline/data"
LOCAL = Path(__file__).resolve().parent.parent / "data"

st.set_page_config(page_title="Cheap & Green Power: Germany", page_icon="⚡", layout="wide")


@st.cache_data(ttl=3600)
def load(name):
    """Prefer a local file (development), otherwise the data branch on GitHub."""
    local = LOCAL / name
    return pd.read_csv(local if local.exists() else f"{REPO_RAW}/{name}")


def hour_label(h):
    return "–" if pd.isna(h) else f"{int(h):02d}:00–{(int(h) + 1) % 24:02d}:00"


hourly = load("gold_hourly.csv")
daily = load("gold_daily.csv")
hourly["date_berlin"] = pd.to_datetime(hourly["date_berlin"]).dt.date
daily["date_berlin"] = pd.to_datetime(daily["date_berlin"]).dt.date

st.title("⚡ When is electricity cheap and green in Germany?")
st.caption(
    "Day-ahead electricity prices and the forecast share of wind + solar power, "
    "hour by hour. Updated every evening after the next day's prices and forecasts "
    "are published. Times are German time (Europe/Berlin)."
)

days = sorted(daily["date_berlin"].unique(), reverse=True)
day = st.selectbox("Day", days, index=0, format_func=lambda d: d.strftime("%a %d.%m.%Y"))
d = daily[daily["date_berlin"] == day].iloc[0]
h = hourly[hourly["date_berlin"] == day].sort_values("hour_berlin")

c1, c2, c3, c4 = st.columns(4)
c1.metric("Best hour (cheap + green)", hour_label(d["best_hour"]))
c2.metric("Cheapest hour", hour_label(d["cheapest_hour"]))
c2.caption(f"{d['min_price_eur_mwh']:.0f} €/MWh")
green = h.loc[h["hour_berlin"] == d["greenest_hour"], "renewable_share_fc"]
c3.metric("Greenest hour", hour_label(d["greenest_hour"]))
if len(green):
    c3.caption(f"{green.iloc[0]:.0%} wind + solar")
c4.metric("Average price", f"{d['avg_price_eur_mwh']:.0f} €/MWh")

if h["renewable_share_fc"].isna().all():
    st.info("The wind and solar forecast for this day is not published yet "
            "(usually in the evening before). Prices are already final.")

h = h.assign(
    hour=h["hour_berlin"].map(lambda x: f"{int(x):02d}"),
    best=h["hour_berlin"] == d["best_hour"],
)
price = (
    alt.Chart(h).mark_bar()
    .encode(
        x=alt.X("hour:O", title="Hour", axis=alt.Axis(labelAngle=0)),
        y=alt.Y("price_eur_mwh:Q", title="Price (€/MWh)"),
        color=alt.condition("datum.best", alt.value("#2e7d32"), alt.value("#90a4ae")),
        tooltip=[alt.Tooltip("hour:O", title="Hour"),
                 alt.Tooltip("price_eur_mwh:Q", title="€/MWh", format=".1f"),
                 alt.Tooltip("renewable_share_fc:Q", title="Wind + solar", format=".0%")],
    )
    .properties(height=280, title="Price per hour (green bar = best hour)")
)
share = (
    alt.Chart(h).mark_line(point=True, color="#f9a825")
    .encode(x=alt.X("hour:O", title="Hour", axis=alt.Axis(labelAngle=0)),
            y=alt.Y("renewable_share_fc:Q", title="Wind + solar share", axis=alt.Axis(format="%")))
    .properties(height=200, title="Forecast share of wind + solar in generation")
)
st.altair_chart(price, use_container_width=True)
if h["renewable_share_fc"].notna().any():
    st.altair_chart(share, use_container_width=True)

st.subheader("History")
left, right = st.columns(2)
left.altair_chart(
    alt.Chart(daily).mark_line().encode(
        x=alt.X("date_berlin:T", title=None), y=alt.Y("avg_price_eur_mwh:Q", title="Avg price (€/MWh)"))
    .properties(height=220, title="Daily average price"), use_container_width=True)
right.altair_chart(
    alt.Chart(daily).mark_line(color="#f9a825").encode(
        x=alt.X("date_berlin:T", title=None),
        y=alt.Y("avg_renewable_share_fc:Q", title="Wind + solar", axis=alt.Axis(format="%")))
    .properties(height=220, title="Daily average wind + solar share"), use_container_width=True)

st.divider()
st.markdown(
    "**How it works:** a scheduled Databricks job downloads the data from SMARD every "
    "evening (bronze), cleans it into Delta tables (silver) and computes these "
    "hourly and daily tables (gold). GitHub Actions exports the gold tables to CSV "
    "for this page. Code: "
    "[github.com/moosaayoubjatoi/energy-lakehouse-pipeline]"
    "(https://github.com/moosaayoubjatoi/energy-lakehouse-pipeline)  \n"
    "**Data:** Bundesnetzagentur | SMARD.de (CC BY 4.0). The best hour is the hour "
    "with the lowest sum of its price rank and its green rank in that day. "
    "This is a student portfolio project, not advice."
)
