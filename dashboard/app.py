from pathlib import Path
import sys

import pandas as pd
import plotly.graph_objects as go
import streamlit as st


PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config.settings import ANOMALY_CSV, DAILY_FUNNEL_CSV


st.set_page_config(
    page_title="用户行为转化监控",
    page_icon="📊",
    layout="wide",
)


@st.cache_data
def load_data(path: Path) -> pd.DataFrame:
    df = pd.read_csv(path)
    df["date"] = pd.to_datetime(df["date"])
    return df


st.title("电商用户行为全链路转化监控")
st.caption("数据来源：Retail Rocket | 口径：按用户会话聚合")

if not ANOMALY_CSV.exists():
    st.warning("未找到异常指标数据，请先运行离线数据处理流程。")
    st.code(
        "python src/run_pipeline.py",
        language="powershell",
    )
    st.stop()

df = load_data(ANOMALY_CSV)

min_date = df["date"].min().date()
max_date = df["date"].max().date()
date_range = st.sidebar.date_input(
    "日期范围",
    value=(min_date, max_date),
    min_value=min_date,
    max_value=max_date,
)

if isinstance(date_range, tuple) and len(date_range) == 2:
    start_date, end_date = date_range
    filtered = df[
        (df["date"].dt.date >= start_date)
        & (df["date"].dt.date <= end_date)
    ].copy()
else:
    filtered = df.copy()

anomaly_only = st.sidebar.checkbox("仅看异常日期", value=False)
if anomaly_only:
    filtered = filtered[filtered["is_anomaly"] == True]

c1, c2, c3, c4 = st.columns(4)
c1.metric("浏览会话数", f"{filtered['view_sessions'].sum():,.0f}")
c2.metric("加购会话数", f"{filtered['addtocart_sessions'].sum():,.0f}")
c3.metric("支付会话数", f"{filtered['transaction_sessions'].sum():,.0f}")
c4.metric("异常日期数", f"{int(filtered['is_anomaly'].sum())}")


def add_trend_chart(
    title: str,
    y_column: str,
    anomaly_column: str,
) -> None:
    fig = go.Figure()
    fig.add_trace(
        go.Scatter(
            x=filtered["date"],
            y=filtered[y_column],
            mode="lines+markers",
            name=y_column,
            line={"width": 2},
        )
    )

    anomaly_rows = filtered[filtered[anomaly_column] == True]
    if not anomaly_rows.empty:
        fig.add_trace(
            go.Scatter(
                x=anomaly_rows["date"],
                y=anomaly_rows[y_column],
                mode="markers",
                name="异常点",
                marker={"color": "#ef4444", "size": 10, "symbol": "circle"},
            )
        )

    fig.update_layout(
        title=title,
        hovermode="x unified",
        xaxis_title="日期",
        yaxis_title="指标值",
        height=420,
    )
    st.plotly_chart(fig, use_container_width=True)


left, right = st.columns(2)
with left:
    add_trend_chart(
        "浏览到加购转化率",
        "view_to_add_rate",
        "view_to_add_rate_is_anomaly",
    )
with right:
    add_trend_chart(
        "加购到支付转化率",
        "add_to_transaction_rate",
        "add_to_transaction_rate_is_anomaly",
    )

session_fig = go.Figure()
for column, name in [
    ("view_sessions", "浏览会话"),
    ("addtocart_sessions", "加购会话"),
    ("transaction_sessions", "支付会话"),
]:
    session_fig.add_trace(
        go.Scatter(
            x=filtered["date"],
            y=filtered[column],
            mode="lines+markers",
            name=name,
        )
    )
session_fig.update_layout(
    title="每日会话量趋势",
    hovermode="x unified",
    xaxis_title="日期",
    yaxis_title="会话数",
    height=420,
)
st.plotly_chart(session_fig, use_container_width=True)

st.subheader("每日指标明细")
st.dataframe(
    filtered.sort_values("date", ascending=False),
    use_container_width=True,
)

csv_data = filtered.to_csv(index=False).encode("utf-8-sig")
st.download_button(
    "下载筛选后的指标",
    data=csv_data,
    file_name="daily_conversion_metrics.csv",
    mime="text/csv",
)
