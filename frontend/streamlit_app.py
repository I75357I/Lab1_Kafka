import os
import sqlite3
import time
from datetime import datetime

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

# ---------------------------------------------------------------------------
# Page config
# ---------------------------------------------------------------------------
st.set_page_config(
    page_title="Fraud Detection | Monitoring",
    layout="wide",
    initial_sidebar_state="collapsed",
)

DB_PATH: str = os.environ.get("DB_PATH", "/app/db/pipeline.db")
REFRESH_INTERVAL_SEC: int = 1
ALERT_THRESHOLD: float = 0.7

# ---------------------------------------------------------------------------
# Apple-like palette (fixed light) + BLACK TEXT
# ---------------------------------------------------------------------------
C_BG = "#f5f5f7"
C_CARD = "#ffffff"
C_TEXT = "#000000"         # весь шрифт чёрный
C_MUTED = "#000000"        # тоже чёрный (для “иерархии” используем opacity)
C_BORDER = "#e5e5ea"
C_GRID = "#ececf1"

C_BLUE = "#0071e3"
C_GREEN = "#34c759"
C_ORANGE = "#ff9f0a"
C_RED = "#ff3b30"
C_PURPLE = "#af52de"

RADIUS = 22

# ---------------------------------------------------------------------------
# CSS (Apple-like, unified cards, rounded everywhere, black text)
# ---------------------------------------------------------------------------
st.markdown(
    f"""
<style>
/* Base */
.stApp {{
  background: {C_BG} !important;
  color: {C_TEXT} !important;
  font-family: -apple-system, BlinkMacSystemFont, "SF Pro Display", "SF Pro Text",
               "Helvetica Neue", Arial, "Inter", system-ui, sans-serif !important;
}}

.block-container {{
  padding-top: 1.1rem !important;
  padding-bottom: 1.2rem !important;
}}

* {{
  color: {C_TEXT};
}}

#MainMenu {{ visibility: hidden; }}
footer {{ visibility: hidden; }}
header {{ visibility: hidden; }}

/* Page header */
.page-head {{
  display:flex;
  align-items:flex-end;
  justify-content:space-between;
  gap: 16px;
  margin: 6px 0 14px 0;
}}
.head-left {{
  display:flex;
  align-items:baseline;
  gap: 12px;
}}
.h-title {{
  font-size: 1.6rem;
  font-weight: 900;
  letter-spacing: -0.02em;
  margin: 0;
}}
.h-sub {{
  font-size: 0.95rem;
  font-weight: 600;
  margin: 0;
  opacity: 0.55; /* но цвет всё равно чёрный */
}}

.live {{
  display:flex;
  flex-direction:column;
  align-items:flex-end;
  gap: 6px;
}}
.live-badge {{
  display:inline-flex;
  align-items:center;
  gap: 8px;
  padding: 6px 12px;
  border-radius: 999px;
  border: 1px solid {C_BORDER};
  background: {C_CARD};
  box-shadow: 0 10px 26px rgba(0,0,0,0.08);
  font-size: 0.72rem;
  font-weight: 900;
  letter-spacing: 0.12em;
}}
.live-dot {{
  width: 8px;
  height: 8px;
  border-radius: 999px;
  background: {C_GREEN};
  box-shadow: 0 0 0 4px rgba(52,199,89,0.16);
  animation: pulse 1.5s ease-in-out infinite;
}}
@keyframes pulse {{
  0%,100% {{ transform: scale(1); opacity: 1; }}
  50%     {{ transform: scale(0.85); opacity: .55; }}
}}
.live-time {{
  font-size: 0.8rem;
  font-weight: 700;
  margin: 0;
  opacity: 0.55;
}}

/* Unified cards */
.card {{
  background: {C_CARD};
  border: 1px solid {C_BORDER};
  border-radius: {RADIUS}px;
  box-shadow: 0 12px 30px rgba(0,0,0,0.08);
  padding: 14px 14px 12px 14px;
  margin: 10px 0 12px 0;
}}
.card-head {{
  display:flex;
  align-items:center;
  justify-content:space-between;
  gap: 10px;
  margin-bottom: 10px;
}}
.card-title {{
  font-size: 0.98rem;
  font-weight: 900;
  letter-spacing: 0.01em;
  margin: 0;
}}
.card-status {{
  font-size: 0.78rem;
  font-weight: 900;
  padding: 6px 10px;
  border-radius: 999px;
  border: 1px solid {C_BORDER};
  background: rgba(0,0,0,0.03);
  opacity: 0.9;
  white-space: nowrap;
}}

/* KPI cards */
.kpi {{
  background: {C_CARD};
  border: 1px solid {C_BORDER};
  border-radius: {RADIUS}px;
  padding: 16px 18px;
  box-shadow: 0 12px 30px rgba(0,0,0,0.08);
  height: 124px;
}}
.kpi-top {{
  display:flex;
  align-items:center;
  justify-content:space-between;
  gap: 10px;
}}
.kpi-label {{
  font-size: 0.70rem;
  font-weight: 900;
  text-transform: uppercase;
  letter-spacing: 0.14em;
  margin: 0;
  opacity: 0.55;
}}
.kpi-dot {{
  width: 10px;
  height: 10px;
  border-radius: 999px;
}}
.kpi-value {{
  font-size: 2.1rem;
  font-weight: 950;
  letter-spacing: -0.02em;
  margin-top: 6px;
  line-height: 1.05;
}}
.kpi-sub {{
  font-size: 0.78rem;
  font-weight: 700;
  margin-top: 6px;
  opacity: 0.55;
}}
.dot-blue   {{ background: rgba(0,113,227,0.22); }}
.dot-green  {{ background: rgba(52,199,89,0.22); }}
.dot-orange {{ background: rgba(255,159,10,0.24); }}
.dot-red    {{ background: rgba(255,59,48,0.22); }}
.dot-purple {{ background: rgba(175,82,222,0.22); }}

/* Plotly inside card: remove its own “frame” */
.card div[data-testid="stPlotlyChart"] {{
  background: transparent !important;
  border: 0 !important;
  box-shadow: none !important;
  padding: 0 !important;
  margin: 0 !important;
}}
.card div[data-testid="stPlotlyChart"] > div {{
  border-radius: {RADIUS-6}px;
  overflow: hidden;
}}

/* Tables */
.table-wrap {{
  overflow-y:auto;
  max-height: 440px;
  border-radius: {RADIUS-6}px;
  border: 1px solid {C_BORDER};
  background: {C_CARD};
}}
.tx-table {{
  width:100%;
  border-collapse:collapse;
  font-size: 0.86rem;
}}
.tx-table th {{
  position: sticky;
  top: 0;
  z-index: 1;
  background: {C_CARD};
  padding: 10px 12px;
  text-align: left;
  white-space: nowrap;
  font-weight: 950;
  opacity: 0.55;
  border-bottom: 1px solid {C_BORDER};
}}
.tx-table td {{
  padding: 9px 12px;
  border-bottom: 1px solid #f1f1f4;
  vertical-align: middle;
  font-weight: 650;
}}
.tx-table tr:hover td {{
  background: rgba(0,113,227,0.06);
}}
.tx-table tr.alert-row td {{
  background: rgba(255,59,48,0.09);
}}
.tx-table tr.risk-row td {{
  background: rgba(255,159,10,0.11);
}}

/* Status badges */
.badge {{
  display:inline-block;
  padding: 5px 10px;
  border-radius: 999px;
  font-size: 0.72rem;
  font-weight: 950;
  letter-spacing: 0.08em;
  border: 1px solid {C_BORDER};
  background: rgba(0,0,0,0.03);
}}
.badge-alert {{ background: rgba(255,59,48,0.12); border-color: rgba(255,59,48,0.22); }}
.badge-risk  {{ background: rgba(255,159,10,0.14); border-color: rgba(255,159,10,0.28); }}
.badge-ok    {{ background: rgba(52,199,89,0.14); border-color: rgba(52,199,89,0.28); }}

/* Probability bar */
.prob-wrap {{ display:flex; align-items:center; gap:10px; }}
.prob-bg {{
  flex:1;
  height: 8px;
  border-radius: 999px;
  background: #eef0f5;
  overflow:hidden;
  min-width: 92px;
}}
.prob-fill {{ height: 8px; border-radius: 999px; }}
.prob-val {{
  min-width: 54px;
  text-align:right;
  font-size: 0.78rem;
  font-weight: 950;
}}

/* Footer */
.footer {{
  margin-top: 14px;
  padding: 12px 14px;
  border-radius: {RADIUS}px;
  border: 1px solid {C_BORDER};
  background: {C_CARD};
  box-shadow: 0 12px 30px rgba(0,0,0,0.08);
  font-size: 0.82rem;
  text-align:center;
  font-weight: 800;
  opacity: 0.7;
}}

/* Make Streamlit fullscreen button white (no black circle) */
button[title="View fullscreen"],
button[title="Exit fullscreen"],
button[aria-label="View fullscreen"],
button[aria-label="Exit fullscreen"]{{
  background: #ffffff !important;
  border: 1px solid #e5e5ea !important;
  border-radius: 999px !important;
  color: #000000 !important;
  box-shadow: 0 10px 26px rgba(0,0,0,0.08) !important;
}}

button[title="View fullscreen"]:hover,
button[title="Exit fullscreen"]:hover,
button[aria-label="View fullscreen"]:hover,
button[aria-label="Exit fullscreen"]:hover{{
  background: #ffffff !important;
}}

/* Icon color inside those buttons */
button[title="View fullscreen"] svg,
button[title="Exit fullscreen"] svg,
button[aria-label="View fullscreen"] svg,
button[aria-label="Exit fullscreen"] svg{{
    fill: #000000 !important;
    stroke: #000000 !important;
}}

button[title="View fullscreen"] svg path,
button[title="Exit fullscreen"] svg path,
button[aria-label="View fullscreen"] svg path,
button[aria-label="Exit fullscreen"] svg path{{
  fill: #000000 !important;
  stroke: #000000 !important;
}}
</style>
""",
    unsafe_allow_html=True,
)

# ---------------------------------------------------------------------------
# Plotly defaults (black text, enough margin to avoid cropping)
# ---------------------------------------------------------------------------
_PL = dict(
    template="plotly_white",
    paper_bgcolor="rgba(0,0,0,0)",
    plot_bgcolor="rgba(0,0,0,0)",
    font=dict(
        family="-apple-system, BlinkMacSystemFont, Inter, system-ui, sans-serif",
        size=12,
        color=C_TEXT,  # <-- ЧЁРНЫЙ ТЕКСТ ВЕЗДЕ
    ),
    margin=dict(l=18, r=18, t=62, b=18),
    xaxis=dict(
        showgrid=True,
        gridcolor=C_GRID,
        zeroline=False,
        color=C_TEXT,              # <-- ось/подписи
        tickfont=dict(color=C_TEXT),
        titlefont=dict(color=C_TEXT),
    ),
    yaxis=dict(
        showgrid=True,
        gridcolor=C_GRID,
        zeroline=False,
        color=C_TEXT,
        tickfont=dict(color=C_TEXT),
        titlefont=dict(color=C_TEXT),
    )
)

# ---------------------------------------------------------------------------
# DB helpers
# ---------------------------------------------------------------------------
def _db_exists() -> bool:
    return os.path.exists(DB_PATH)


def _conn() -> sqlite3.Connection:
    c = sqlite3.connect(DB_PATH)
    c.row_factory = sqlite3.Row
    return c


def load_inferences(limit: int = 1000) -> pd.DataFrame:
    if not _db_exists():
        return pd.DataFrame()
    try:
        con = _conn()
        df = pd.read_sql_query(
            f"SELECT * FROM inferences ORDER BY created_at DESC LIMIT {limit}", con
        )
        con.close()
        return df
    except Exception:
        return pd.DataFrame()


def load_alerts(limit: int = 60) -> pd.DataFrame:
    if not _db_exists():
        return pd.DataFrame()
    try:
        con = _conn()
        df = pd.read_sql_query(
            f"SELECT * FROM alerts ORDER BY created_at DESC LIMIT {limit}", con
        )
        con.close()
        return df
    except Exception:
        return pd.DataFrame()


def load_metrics(limit: int = 80) -> pd.DataFrame:
    if not _db_exists():
        return pd.DataFrame()
    try:
        con = _conn()
        df = pd.read_sql_query(
            f"SELECT * FROM metrics ORDER BY created_at ASC LIMIT {limit}", con
        )
        con.close()
        return df
    except Exception:
        return pd.DataFrame()


def load_fraud_by_country() -> pd.DataFrame:
    if not _db_exists():
        return pd.DataFrame()
    try:
        con = _conn()
        df = pd.read_sql_query(
            """
            SELECT
                country,
                ROUND(AVG(CASE WHEN fraud_proba > 0.7 THEN 1.0 ELSE 0.0 END) * 100, 2) AS fraud_rate,
                COUNT(*) AS total
            FROM inferences
            WHERE country IS NOT NULL AND country != ''
            GROUP BY country
            HAVING total >= 5
            ORDER BY fraud_rate DESC
            LIMIT 15
            """,
            con,
        )
        con.close()
        return df
    except Exception:
        return pd.DataFrame()


def load_fraud_by_category() -> pd.DataFrame:
    if not _db_exists():
        return pd.DataFrame()
    try:
        con = _conn()
        df = pd.read_sql_query(
            """
            SELECT
                merchant_category AS category,
                ROUND(AVG(CASE WHEN fraud_proba > 0.7 THEN 1.0 ELSE 0.0 END) * 100, 2) AS fraud_rate,
                COUNT(*) AS total
            FROM inferences
            WHERE merchant_category IS NOT NULL AND merchant_category != ''
            GROUP BY merchant_category
            HAVING total >= 5
            ORDER BY fraud_rate DESC
            """,
            con,
        )
        con.close()
        return df
    except Exception:
        return pd.DataFrame()


def get_summary_stats() -> dict:
    defaults: dict = {
        "total_events": 0,
        "fraud_rate": 0.0,
        "alert_count": 0,
        "throughput": 0.0,
        "avg_proba": 0.0,
        "max_proba": 0.0,
    }
    if not _db_exists():
        return defaults
    try:
        con = _conn()
        row = con.execute(
            """
            SELECT
                COUNT(*) AS total,
                AVG(CASE WHEN fraud_proba > 0.7 THEN 1.0 ELSE 0.0 END) * 100 AS fraud_rate,
                AVG(fraud_proba) AS avg_proba,
                MAX(fraud_proba) AS max_proba
            FROM inferences
            """
        ).fetchone()

        total = int(row["total"]) if row and row["total"] else 0
        frate = float(row["fraud_rate"]) if row and row["fraud_rate"] else 0.0
        avgp = float(row["avg_proba"]) if row and row["avg_proba"] else 0.0
        maxp = float(row["max_proba"]) if row and row["max_proba"] else 0.0

        alert_row = con.execute("SELECT COUNT(*) AS cnt FROM alerts").fetchone()
        alerts = int(alert_row["cnt"]) if alert_row and alert_row["cnt"] else 0

        thr = con.execute(
            """
            SELECT COUNT(*) AS cnt FROM inferences
            WHERE created_at >= datetime('now', '-1 minute')
            """
        ).fetchone()
        throughput = float(thr["cnt"]) if thr and thr["cnt"] else 0.0

        con.close()
        return {
            "total_events": total,
            "fraud_rate": frate,
            "alert_count": alerts,
            "throughput": throughput,
            "avg_proba": avgp,
            "max_proba": maxp,
        }
    except Exception:
        return defaults


# ---------------------------------------------------------------------------
# Card helpers (wrapper + header inside card)
# ---------------------------------------------------------------------------
def card_start(title: str, status: str = "") -> None:
    status_html = f'<span class="card-status">{status}</span>' if status else ""
    st.markdown(
        f"""
        <div class="card">
          <div class="card-head">
            <p class="card-title">{title}</p>
            {status_html}
          </div>
        """,
        unsafe_allow_html=True,
    )


def card_end() -> None:
    st.markdown("</div>", unsafe_allow_html=True)


def kpi_card(label: str, value: str, sub: str, dot_class: str) -> str:
    return f"""
    <div class="kpi">
      <div class="kpi-top">
        <div class="kpi-label">{label}</div>
        <div class="kpi-dot {dot_class}"></div>
      </div>
      <div class="kpi-value">{value}</div>
      <div class="kpi-sub">{sub}</div>
    </div>
    """


def prob_html(val: float) -> str:
    val = float(val or 0.0)
    pct = max(0, min(100, int(val * 100)))
    if val > ALERT_THRESHOLD:
        color = C_RED
    elif val > 0.5:
        color = C_ORANGE
    else:
        color = C_GREEN
    return f"""
    <div class="prob-wrap">
      <div class="prob-bg">
        <div class="prob-fill" style="width:{pct}%; background:{color};"></div>
      </div>
      <div class="prob-val">{val:.3f}</div>
    </div>
    """


def badge(val: float) -> str:
    val = float(val or 0.0)
    if val > ALERT_THRESHOLD:
        return '<span class="badge badge-alert">ALERT</span>'
    if val > 0.5:
        return '<span class="badge badge-risk">RISK</span>'
    return '<span class="badge badge-ok">OK</span>'


# ---------------------------------------------------------------------------
# Main UI
# ---------------------------------------------------------------------------
def render_dashboard() -> None:
    # Header
    st.markdown(
        f"""
        <div class="page-head">
          <div class="head-left">
            <p class="h-title">Kafka Fraud Detection</p>
            <p class="h-sub">Real-time monitoring</p>
          </div>
          <div class="live">
            <div class="live-badge"><span class="live-dot"></span>LIVE</div>
            <p class="live-time">{datetime.now().strftime("%d.%m.%Y %H:%M:%S")}</p>
          </div>
        </div>
        """,
        unsafe_allow_html=True,
    )

    # DB check
    if not _db_exists():
        card_start("Pipeline status", "waiting")
        st.warning("Database is not created yet. Run `make up-single` or `make up-cluster`.")
        card_end()
        return

    stats = get_summary_stats()
    df_inf = load_inferences(limit=1400)
    df_alerts = load_alerts(limit=90)
    df_metrics = load_metrics(limit=140)
    df_by_country = load_fraud_by_country()
    df_by_category = load_fraud_by_category()

    if df_inf.empty:
        card_start("Pipeline status", "waiting")
        st.info("Waiting for first pipeline data...")
        card_end()
        return

    # KPI row
    c1, c2, c3, c4, c5 = st.columns(5)
    with c1:
        st.markdown(
            kpi_card("Total transactions", f"{stats['total_events']:,}", "Processed by model", "dot-blue"),
            unsafe_allow_html=True,
        )
    with c2:
        dot = "dot-orange" if stats["fraud_rate"] <= 5 else "dot-red"
        st.markdown(
            kpi_card("Fraud rate", f"{stats['fraud_rate']:.2f}%", "Share above threshold", dot),
            unsafe_allow_html=True,
        )
    with c3:
        st.markdown(
            kpi_card("Generated alerts", f"{stats['alert_count']:,}", f"fraud_proba > {ALERT_THRESHOLD}", "dot-red"),
            unsafe_allow_html=True,
        )
    with c4:
        st.markdown(
            kpi_card("Throughput", f"{stats['throughput']:.0f}", "transactions / min", "dot-green"),
            unsafe_allow_html=True,
        )
    with c5:
        st.markdown(
            kpi_card("Average fraud_proba", f"{stats['avg_proba']:.4f}", f"max: {stats['max_proba']:.4f}", "dot-purple"),
            unsafe_allow_html=True,
        )

    # -----------------------------------------------------------------------
    # Pipeline dynamics (two chart cards)
    # -----------------------------------------------------------------------
    col_l, col_r = st.columns(2)

    with col_l:
        # Fraud probability card
        if "fraud_proba" in df_inf.columns and "created_at" in df_inf.columns:
            p = df_inf[["created_at", "fraud_proba"]].copy()
            p["created_at"] = pd.to_datetime(p["created_at"], errors="coerce")
            p = p.dropna(subset=["created_at"]).sort_values("created_at")
            p["created_at"] = p["created_at"].dt.floor("S")  # без микросекунд

            p["rolling"] = p["fraud_proba"].rolling(500, min_periods=1).mean()
            tail = p.tail(700)

            fig = go.Figure()

            # IMPORTANT: transactions = ONLY POINTS
            fig.add_trace(
                go.Scattergl(
                    x=tail["created_at"],
                    y=tail["fraud_proba"],
                    mode="markers",
                    name="transactions",
                    marker=dict(
                        size=6,
                        color=tail["fraud_proba"],
                        colorscale=[[0, C_GREEN], [0.5, C_ORANGE], [1, C_RED]],
                        cmin=0,
                        cmax=1,
                        opacity=0.8,
                    ),
                    hovertemplate="<b>%{x|%H:%M:%S}</b><br>fraud_proba: <b>%{y:.4f}</b><extra></extra>",
                )
            )

            # rolling mean line (thin, dotted)
            fig.add_trace(
                go.Scatter(
                    x=tail["created_at"],
                    y=tail["rolling"],
                    mode="lines",
                    name="rolling mean (500)",
                    line=dict(color=C_BLUE, width=2, dash="dot"),
                    hovertemplate="rolling mean: %{y:.4f}<extra></extra>",
                )
            )

            fig.add_hline(
                y=ALERT_THRESHOLD,
                line_dash="dot",
                line_color=C_RED,
                line_width=1.6,
                annotation_text=f"threshold {ALERT_THRESHOLD}",
                annotation_font=dict(color=C_TEXT, size=11),
                annotation_position="top right",
            )

            fig.update_layout(
                height=340,
                yaxis_range=[0, 1.05],
                legend=dict(orientation="h", y=1.12, x=0),
                **_PL,
            )
            fig.update_layout(
                legend=dict(
                    font=dict(color=C_TEXT),
                    title=dict(font=dict(color=C_TEXT)),
                )
            )
            fig.update_xaxes(tickformat="%H:%M:%S")

            card_start("Fraud probability", f"last {len(tail)} txns")
            st.plotly_chart(fig, use_container_width=True)
            card_end()

    with col_r:
        # Throughput card
        if not df_metrics.empty and "events_per_sec" in df_metrics.columns:
            m = df_metrics.copy()
            m["created_at"] = pd.to_datetime(m["created_at"], errors="coerce")
            m = m.dropna(subset=["created_at"]).sort_values("created_at").tail(90)
            m["created_at"] = m["created_at"].dt.floor("S")

            fig2 = go.Figure()

            fig2.add_trace(
                go.Bar(
                    x=m["created_at"],
                    y=m["events_per_sec"],
                    name="events/sec",
                    marker=dict(color=C_BLUE, line=dict(width=0)),
                    opacity=0.85,
                    hovertemplate="<b>%{x|%H:%M:%S}</b><br>%{y:.2f} events/sec<extra></extra>",
                )
            )

            if "alert_count" in m.columns:
                fig2.add_trace(
                    go.Scatter(
                        x=m["created_at"],
                        y=m["alert_count"],
                        name="alerts",
                        mode="lines+markers",
                        line=dict(color=C_RED, width=2),
                        marker=dict(size=6),
                        yaxis="y2",
                        hovertemplate="alerts: %{y}<extra></extra>",
                    )
                )
                fig2.update_layout(
                    yaxis2=dict(
                        overlaying="y",
                        side="right",
                        showgrid=False,
                        title="alerts",
                        title_font=dict(color=C_TEXT),
                        tickfont=dict(color=C_TEXT),
                    )
                )

            fig2.update_layout(
                height=340,
                bargap=0.25,
                legend=dict(orientation="h", y=1.12, x=0),
                **_PL,
            )
            fig2.update_layout(
                legend=dict(
                    font=dict(color=C_TEXT),
                    title=dict(font=dict(color=C_TEXT)),
                )
            )
            fig2.update_xaxes(tickformat="%H:%M:%S")

            card_start("Throughput", "30s windows")
            st.plotly_chart(fig2, use_container_width=True)
            card_end()

    # -----------------------------------------------------------------------
    # Segments (two chart cards)
    # -----------------------------------------------------------------------
    col_c, col_cat = st.columns(2)

    with col_c:
        if not df_by_country.empty:
            dc = df_by_country.sort_values("fraud_rate", ascending=True)

            fig_c = go.Figure(
                go.Bar(
                    x=dc["fraud_rate"],
                    y=dc["country"],
                    orientation="h",
                    text=dc["fraud_rate"].apply(lambda v: f"{v:.1f}%"),
                    textposition="auto",
                    marker=dict(
                        color=dc["fraud_rate"],
                        colorscale=[[0, "#ffd1d1"], [0.5, "#ff7a73"], [1, "#ff3b30"]],
                        cmin=0,
                        cmax=max(float(dc["fraud_rate"].max()), 1.0),
                        showscale=False,
                    ),
                    customdata=dc["total"],
                    hovertemplate=(
                        "<b>%{y}</b><br>"
                        "Fraud rate: <b>%{x:.2f}%</b><br>"
                        "Transactions: %{customdata:,}<extra></extra>"
                    ),
                )
            )
            fig_c.update_layout(height=320, **_PL)
            fig_c.update_layout(margin=dict(l=62, r=18, t=62, b=18))
            fig_c.update_xaxes(title_text="Fraud rate", ticksuffix="%")
            fig_c.update_yaxes(autorange="reversed")

            card_start("Fraud rate by country", "top 15 (min 5 txns)")
            st.plotly_chart(fig_c, use_container_width=True)
            card_end()
        else:
            card_start("Fraud rate by country", "not enough data")
            st.info("Not enough country data yet.")
            card_end()

    with col_cat:
        if not df_by_category.empty:
            dcat = df_by_category.sort_values("fraud_rate", ascending=True)

            fig_cat = go.Figure(
                go.Bar(
                    x=dcat["fraud_rate"],
                    y=dcat["category"],
                    orientation="h",
                    text=dcat["fraud_rate"].apply(lambda v: f"{v:.1f}%"),
                    textposition="auto",
                    marker=dict(
                        color=dcat["fraud_rate"],
                        colorscale=[[0, "#ffe9b5"], [0.5, "#ffb347"], [1, "#ff9f0a"]],
                        cmin=0,
                        cmax=max(float(dcat["fraud_rate"].max()), 1.0),
                        showscale=False,
                    ),
                    customdata=dcat["total"],
                    hovertemplate=(
                        "<b>%{y}</b><br>"
                        "Fraud rate: <b>%{x:.2f}%</b><br>"
                        "Transactions: %{customdata:,}<extra></extra>"
                    ),
                )
            )
            fig_cat.update_layout(height=320, **_PL)
            fig_cat.update_layout(margin=dict(l=140, r=18, t=62, b=18))
            fig_cat.update_xaxes(title_text="Fraud rate", ticksuffix="%")
            fig_cat.update_yaxes(autorange="reversed")

            card_start("Fraud rate by merchant category", "min 5 txns")
            st.plotly_chart(fig_cat, use_container_width=True)
            card_end()
        else:
            card_start("Fraud rate by merchant category", "not enough data")
            st.info("Not enough category data yet.")
            card_end()

    # -----------------------------------------------------------------------
    # Latest transactions + histogram (two cards)
    # -----------------------------------------------------------------------
    col_tbl, col_hist = st.columns([3, 2])

    with col_tbl:
        card_start("Latest transactions", "last 60")

        rows_html: list[str] = []
        for _, row in df_inf.head(60).iterrows():
            prob = float(row.get("fraud_proba", 0) or 0)
            row_cls = "alert-row" if prob > ALERT_THRESHOLD else ("risk-row" if prob > 0.5 else "")
            time_str = str(row.get("created_at", ""))[:19]
            amount = f'{float(row.get("amount", 0) or 0):,.2f}'
            country = str(row.get("country", "—") or "—")
            category = str(row.get("merchant_category", "—") or "—")
            risk_sc = f'{float(row.get("device_risk_score", 0) or 0):.2f}'
            rows_html.append(
                f'<tr class="{row_cls}">'
                f'<td style="opacity:.65; font-weight:800; white-space:nowrap;">{time_str}</td>'
                f'<td style="font-weight:950; text-align:right;">{amount}</td>'
                f'<td style="font-weight:950;">{country}</td>'
                f'<td style="font-weight:800;">{category}</td>'
                f'<td style="text-align:center; font-weight:900;">{risk_sc}</td>'
                f'<td style="min-width:170px;">{prob_html(prob)}</td>'
                f'<td>{badge(prob)}</td>'
                f"</tr>"
            )

        table_html = (
            '<div class="table-wrap">'
            '<table class="tx-table"><thead><tr>'
            '<th>Time</th><th style="text-align:right;">Amount ($)</th><th>Country</th>'
            '<th>Category</th><th style="text-align:center;">Risk</th>'
            '<th>fraud_proba</th><th>Status</th>'
            "</tr></thead><tbody>"
            + "".join(rows_html)
            + "</tbody></table></div>"
        )
        st.markdown(table_html, unsafe_allow_html=True)
        card_end()

    with col_hist:
        card_start("Transaction amounts distribution", "log scale")
        if "amount" in df_inf.columns:
            am = df_inf[["amount", "fraud_proba"]].dropna().copy()
            am["Type"] = am["fraud_proba"].apply(
                lambda p: "Fraud" if float(p) > ALERT_THRESHOLD else "Normal"
            )
            fig_h = px.histogram(
                am,
                x="amount",
                color="Type",
                nbins=50,
                barmode="overlay",
                opacity=0.72,
                log_y=True,
                color_discrete_map={"Fraud": C_RED, "Normal": C_GREEN},
                labels={"amount": "Amount ($)", "count": "Count"},
            )
            fig_h.update_layout(height=440, legend=dict(orientation="h", y=1.12, x=0), **_PL)
            fig_h.update_layout(legend=dict(font=dict(color=C_TEXT), title=dict(font=dict(color=C_TEXT))))
            st.plotly_chart(fig_h, use_container_width=True)
        else:
            st.info("No amount column.")
        card_end()

    # -----------------------------------------------------------------------
    # Alerts table (card)
    # -----------------------------------------------------------------------
    card_start("Latest alerts", f"total {stats['alert_count']:,}")

    if not df_alerts.empty:
        alert_rows: list[str] = []
        for _, row in df_alerts.iterrows():
            prob = float(row.get("fraud_proba", 0) or 0)
            time_str = str(row.get("created_at", ""))[:19]
            txn_id = str(row.get("transaction_id", "") or "")[-12:]
            amount = f'{float(row.get("amount", 0) or 0):,.2f}'
            country = str(row.get("country", "—") or "—")
            category = str(row.get("merchant_category", "—") or "—")
            bg_row = "rgba(255,59,48,0.09)" if prob > 0.85 else "rgba(255,159,10,0.11)"
            alert_rows.append(
                f'<tr style="background:{bg_row};">'
                f'<td style="opacity:.65; font-weight:800; white-space:nowrap;">{time_str}</td>'
                f'<td style="font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-weight:900; opacity:.65;">…{txn_id}</td>'
                f'<td style="font-weight:950; text-align:right;">{amount}</td>'
                f'<td style="font-weight:950;">{country}</td>'
                f'<td style="font-weight:800;">{category}</td>'
                f'<td style="min-width:170px;">{prob_html(prob)}</td>'
                f"</tr>"
            )

        st.markdown(
            '<div class="table-wrap">'
            '<table class="tx-table"><thead><tr>'
            '<th>Time</th><th>Transaction ID</th><th style="text-align:right;">Amount ($)</th>'
            '<th>Country</th><th>Category</th><th>fraud_proba</th>'
            "</tr></thead><tbody>"
            + "".join(alert_rows)
            + "</tbody></table></div>",
            unsafe_allow_html=True,
        )
    else:
        st.info("No alerts yet.")

    card_end()

    # Footer
    st.markdown(
        f"""
        <div class="footer">
          Auto-refresh every {REFRESH_INTERVAL_SEC} sec · Alert threshold {ALERT_THRESHOLD} · pipeline.db (SQLite) ·
          Updated {datetime.now().strftime("%Y-%m-%d %H:%M:%S")}
        </div>
        """,
        unsafe_allow_html=True,
    )


# ---------------------------------------------------------------------------
# Entry point + auto-refresh
# ---------------------------------------------------------------------------
render_dashboard()
time.sleep(REFRESH_INTERVAL_SEC)
st.rerun()