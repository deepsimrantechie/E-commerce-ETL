import os
import sys
import pandas as pd
import streamlit as st
import plotly.express as px

sys.path.append(os.path.dirname(os.path.dirname(__file__)))

from src.utils.file_utils import gold_path

st.set_page_config(
    page_title="E-Commerce Pipeline Dashboard",
    page_icon="🛒",
    layout="wide"
)

st.title("🛒 E-Commerce Analytics Dashboard")
st.markdown("---")

# ── load gold data ──────────────────────────────────────────

@st.cache_data
def load_data():
    monthly   = pd.read_parquet(gold_path("monthly_kpis"))
    category  = pd.read_parquet(gold_path("category_kpis"))
    tier      = pd.read_parquet(gold_path("tier_kpis"))
    funnel    = pd.read_parquet(gold_path("funnel"))
    segments  = pd.read_parquet(gold_path("segment_summary"))
    return monthly, category, tier, funnel, segments

monthly, category, tier, funnel, segments = load_data()

# ── row 1 — KPI cards ───────────────────────────────────────

total_revenue  = monthly["total_revenue"].sum()
total_orders   = monthly["total_orders"].sum()
avg_order_val  = monthly["avg_order_value"].mean()
total_profit   = monthly["total_profit"].sum()

col1, col2, col3, col4 = st.columns(4)

col1.metric("Total Revenue",    f"${total_revenue:,.0f}")
col2.metric("Total Orders",     f"{total_orders:,.0f}")
col3.metric("Avg Order Value",  f"${avg_order_val:,.0f}")
col4.metric("Total Profit",     f"${total_profit:,.0f}")

st.markdown("---")

# ── row 2 — revenue over time + category breakdown ──────────

col1, col2 = st.columns(2)

with col1:
    st.subheader("Monthly Revenue")
    monthly["month"] = monthly["order_year"].astype(str) + "-" + \
                       monthly["order_month"].astype(str).str.zfill(2)
    fig = px.line(
        monthly.sort_values("month"),
        x="month",
        y="total_revenue",
        markers=True,
        labels={"month": "Month", "total_revenue": "Revenue ($)"}
    )
    st.plotly_chart(fig, use_container_width=True)

with col2:
    st.subheader("Revenue by Category")
    fig = px.bar(
        category.sort_values("total_revenue", ascending=True),
        x="total_revenue",
        y="category",
        orientation="h",
        labels={"total_revenue": "Revenue ($)", "category": "Category"}
    )
    st.plotly_chart(fig, use_container_width=True)

st.markdown("---")

# ── row 3 — funnel + customer tier ──────────────────────────

col1, col2 = st.columns(2)

with col1:
    st.subheader("Purchase Funnel")
    funnel_sorted = funnel.sort_values("step_order")
    fig = px.funnel(
        funnel_sorted,
        x="unique_users",
        y="funnel_step",
        labels={"unique_users": "Users", "funnel_step": "Step"}
    )
    st.plotly_chart(fig, use_container_width=True)

with col2:
    st.subheader("Revenue by Customer Tier")
    fig = px.pie(
        tier,
        values="total_revenue",
        names="tier",
        hole=0.4
    )
    st.plotly_chart(fig, use_container_width=True)

st.markdown("---")

# ── row 4 — customer segments ───────────────────────────────

st.subheader("Customer Segments (RFM)")
fig = px.bar(
    segments.sort_values("customer_count", ascending=False),
    x="segment",
    y="customer_count",
    color="avg_spend",
    labels={"segment": "Segment", "customer_count": "Customers", "avg_spend": "Avg Spend ($)"},
    color_continuous_scale="Blues"
)
st.plotly_chart(fig, use_container_width=True)

st.markdown("---")
st.caption("Data pipeline built with PySpark · Airflow · PostgreSQL · Streamlit")