"""
CreditFlow - public portfolio dashboard.

Reads the snapshot exported by scripts/export_marts.py (dashboard/data/*.parquet),
so it never touches the warehouse and anyone can open it.

    streamlit run dashboard/app.py
"""

import json
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

DATA = Path(__file__).parent / "data"
REPO_URL = "https://github.com/abdullahbutt007/CreditFlow"

# ---------------------------------------------------------------------------
# Design tokens (palette validated for colour-blind separation and contrast)
# ---------------------------------------------------------------------------
PAPER = "#f6f7f4"      # statement paper
INK = "#1a2330"
MUTED = "#5c6672"
RULE = "#d5d8d0"
GRID = "#e4e6e0"
TEAL = "#008f82"       # series 1 - money in the book
ORANGE = "#d0582a"     # series 2 - late data
BANDS = ["#5fbcb0", "#2aa595", "#008379", "#006159", "#003f3a"]   # ordinal: utilisation
FONT = "Hanken Grotesk, system-ui, sans-serif"

st.set_page_config(page_title="CreditFlow · Portfolio statement", page_icon="💳", layout="wide")

CSS = f"""
<link rel="preconnect" href="https://fonts.googleapis.com">
<link href="https://fonts.googleapis.com/css2?family=Hanken+Grotesk:wght@400;500;600;700;800&display=swap" rel="stylesheet">
<style>
  html, body, .stApp, .stMarkdown, button, input, select, textarea {{
    font-family: {FONT} !important;
    font-variant-numeric: tabular-nums;
  }}
  .stApp {{ background: {PAPER}; color: {INK}; }}
  #MainMenu, footer, [data-testid="stToolbar"], [data-testid="stDecoration"] {{ display: none; }}
  [data-testid="stHeaderActionElements"], .stMarkdown a.anchor-link {{ display: none !important; }}
  .block-container {{ max-width: 1180px; padding-top: 2.2rem; padding-bottom: 3rem; }}

  .masthead {{ display: flex; justify-content: space-between; align-items: flex-end;
               gap: 2rem; flex-wrap: wrap; border-bottom: 2px solid {INK}; padding-bottom: .9rem; }}
  .masthead .wordmark {{ font-size: 2.7rem; font-weight: 800; letter-spacing: -0.035em; line-height: 1; margin: 0; color: {INK}; }}
  .wordmark-sub {{ font-size: 1.05rem; color: {MUTED}; margin-top: .35rem; }}
  .period {{ text-align: right; font-size: .95rem; color: {MUTED}; line-height: 1.5; }}
  .period strong {{ color: {INK}; font-weight: 600; }}

  .stMarkdown table.ledger {{ width: 100%; border-collapse: collapse; font-size: 1.05rem; border: none; margin: 0; }}
  .stMarkdown table.ledger tr {{ background: transparent; }}
  .stMarkdown table.ledger td {{ padding: .62rem 0; border: none; border-bottom: 1px solid {RULE}; background: transparent; }}
  .ledger td.amt {{ text-align: right; font-weight: 600; white-space: nowrap; vertical-align: top; padding-left: 1rem; }}
  .ledger .note {{ display: block; color: {MUTED}; font-size: .85rem; font-weight: 400; letter-spacing: 0; margin-top: .1rem; }}
  .ledger tr.declined td {{ color: {MUTED}; }}
  .ledger tr.declined td.amt {{ font-weight: 500; text-decoration: line-through; text-decoration-color: {RULE}; }}
  .ledger tr.total td {{ border-bottom: none; border-top: 2px solid {INK}; padding-top: .85rem;
                         font-size: 1.55rem; font-weight: 800; letter-spacing: -0.02em; }}
  .ledger tr.total td.label {{ font-size: 1.05rem; font-weight: 700; }}
  .stMarkdown table.ledger tr.total td {{ border-bottom: none; border-top: 2px solid {INK}; }}

  .fact {{ padding: .2rem 0 1.05rem 0; }}
  .fact + .fact {{ border-top: 1px solid {RULE}; padding-top: 1rem; }}
  .fact .num {{ font-size: 2.1rem; font-weight: 800; letter-spacing: -0.03em; line-height: 1.05; }}
  .fact .what {{ color: {MUTED}; font-size: .95rem; margin-top: .2rem; max-width: 30ch; }}

  h2.section {{ font-size: 1.35rem; font-weight: 700; letter-spacing: -0.015em; margin: 2.4rem 0 .15rem 0; }}
  p.lede {{ color: {MUTED}; font-size: 1rem; margin: 0 0 .6rem 0; max-width: 72ch; }}

  .pipeline {{ display: flex; flex-wrap: nowrap; align-items: stretch; gap: .35rem; margin: .8rem 0 1rem 0; }}
  .step {{ flex: 1 1 0; min-width: 0; border: 1.5px solid {INK}; border-radius: 6px; padding: .5rem .6rem;
           background: #fff; font-weight: 600; font-size: .9rem; line-height: 1.25; }}
  .step small {{ display: block; font-weight: 400; color: {MUTED}; font-size: .76rem; margin-top: .15rem; }}
  .step.here {{ background: {INK}; color: {PAPER}; }}
  .step.here small {{ color: #b9c1c9; }}
  .arrow {{ align-self: center; color: {MUTED}; flex: 0 0 auto; }}
  @media (max-width: 900px) {{ .pipeline {{ flex-direction: column; }}
                               .arrow {{ transform: rotate(90deg); align-self: flex-start; margin-left: 1rem; }} }}
  .proof {{ color: {INK}; font-size: 1rem; line-height: 1.6; max-width: 75ch; }}
  .fineprint {{ color: {MUTED}; font-size: .85rem; border-top: 1px solid {RULE}; margin-top: 2.5rem; padding-top: .9rem; }}
  a, a:visited {{ color: {TEAL}; }}
  [data-testid="stExpander"] details {{ border-color: {RULE}; border-radius: 6px; }}
  @media (max-width: 640px) {{ .period {{ text-align: left; }} .masthead .wordmark {{ font-size: 2.1rem; }}
                               }}
</style>
"""
# Streamlit's markdown ends an HTML block at the first blank line, so strip them.
st.markdown("\n".join(line for line in CSS.splitlines() if line.strip()), unsafe_allow_html=True)


# ---------------------------------------------------------------------------
# Data
# ---------------------------------------------------------------------------
@st.cache_data
def load():
    txns = pd.read_parquet(DATA / "transactions.parquet")
    balances = pd.read_parquet(DATA / "monthly_balances.parquet")
    accounts = pd.read_parquet(DATA / "accounts.parquet")
    meta = json.loads((DATA / "meta.json").read_text())
    for col in ("transaction_date", "arrival_date"):
        txns[col] = pd.to_datetime(txns[col])
    balances["activity_month"] = pd.to_datetime(balances["activity_month"])
    return txns, balances, accounts, meta


def money(x: float) -> str:
    return f"£{x:,.0f}"


def base_layout(height: int) -> dict:
    return dict(
        height=height,
        margin=dict(l=4, r=12, t=8, b=4),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(family=FONT, color=INK, size=13),
        hoverlabel=dict(bgcolor="#ffffff", bordercolor=RULE, font=dict(family=FONT, color=INK, size=13)),
        xaxis=dict(showgrid=False, linecolor=RULE, tickcolor=RULE, tickfont=dict(color=MUTED)),
        yaxis=dict(gridcolor=GRID, zeroline=False, tickfont=dict(color=MUTED)),
        showlegend=False,
    )


CHART_CONFIG = {"displayModeBar": False, "responsive": True}
SOURCE_NAMES = {"snowflake": "the Snowflake warehouse", "duckdb": "a local DuckDB build"}

txns_all, balances_all, accounts_all, meta = load()
first, last = pd.Timestamp(meta["first_date"]), pd.Timestamp(meta["last_date"])

# ---------------------------------------------------------------------------
# Masthead
# ---------------------------------------------------------------------------
st.markdown(
    f"""
<div class="masthead">
  <div>
    <div class="wordmark">CreditFlow</div>
    <div class="wordmark-sub">Portfolio statement for a simulated UK credit card lender</div>
  </div>
  <div class="period">
    Statement period <strong>{first:%-d %b} – {last:%-d %b %Y}</strong><br>
    Data snapshot <strong>{meta["exported_at"]}</strong>
  </div>
</div>
""",
    unsafe_allow_html=True,
)

st.write("")
product = st.segmented_control(
    "Card product",
    ["All cards", "Classic", "Rewards", "Credit Builder"],
    default="All cards",
    label_visibility="collapsed",
) or "All cards"

if product == "All cards":
    txns, balances, accounts = txns_all, balances_all, accounts_all
else:
    txns = txns_all[txns_all["product_name"] == product]
    balances = balances_all[balances_all["product_name"] == product]
    accounts = accounts_all[accounts_all["product_name"] == product]

approved = txns[txns["transaction_status"] == "approved"]
declined = txns[txns["transaction_status"] == "declined"]
active_cards = int((accounts["account_status"] == "active").sum())

latest = balances.sort_values("activity_month").groupby("account_id").tail(1)
brought_forward = float(accounts["opening_balance"].sum())
purchases = float(approved["amount"].sum())
repaid = float(balances["repayment_amount"].sum())
outstanding = brought_forward + purchases - repaid
utilisation = (latest["closing_balance"].clip(lower=0) / latest["credit_limit"]).clip(upper=1.5)
avg_util = float(utilisation.mean()) if len(utilisation) else 0.0
near_limit = int((utilisation >= 0.8).sum())
decline_rate = len(declined) / len(txns) if len(txns) else 0.0

# ---------------------------------------------------------------------------
# Statement summary
# ---------------------------------------------------------------------------
left, right = st.columns([3, 2], gap="large")
with left:
    st.markdown(
        f"""
<table class="ledger">
  <tr><td>Balance brought forward<span class="note">owed on {first:%-d %b}, when the feed started</span></td>
      <td class="amt">{money(brought_forward)}</td></tr>
  <tr><td>Purchases charged to cards<span class="note">{len(approved):,} transactions</span></td>
      <td class="amt">+ {money(purchases)}</td></tr>
  <tr class="declined"><td>Purchases declined<span class="note">{len(declined):,} attempts, not charged</span></td>
      <td class="amt">{money(declined["amount"].sum())}</td></tr>
  <tr><td>Repayments received<span class="note">{int((balances["repayment_amount"] > 0).sum()):,} payments</span></td>
      <td class="amt">− {money(repaid)}</td></tr>
  <tr class="total"><td class="label">Balance outstanding<span class="note">across {active_cards:,} active cards</span></td>
      <td class="amt">{money(outstanding)}</td></tr>
</table>
""",
        unsafe_allow_html=True,
    )
with right:
    st.markdown(
        f"""
<div class="fact"><div class="num">{avg_util:.0%}</div>
  <div class="what">average credit utilisation: the share of each card's limit in use</div></div>
<div class="fact"><div class="num">{near_limit:,}</div>
  <div class="what">cards using 80% or more of their limit, the group a lender watches most closely</div></div>
<div class="fact"><div class="num">{decline_rate:.1%}</div>
  <div class="what">of purchase attempts declined, mostly because they would have gone over the limit</div></div>
""",
        unsafe_allow_html=True,
    )

# ---------------------------------------------------------------------------
# Spending by day
# ---------------------------------------------------------------------------
st.markdown('<h2 class="section">Spending by day</h2>', unsafe_allow_html=True)
st.markdown('<p class="lede">Approved card spend per day across the portfolio.</p>', unsafe_allow_html=True)
daily = (approved.groupby("transaction_date")["amount"].sum()
         .reindex(pd.date_range(first, last), fill_value=0).rename_axis("day").reset_index())
fig = go.Figure(go.Scatter(
    x=daily["day"], y=daily["amount"], mode="lines", line=dict(color=TEAL, width=2),
    hovertemplate="%{x|%a %-d %b}<br><b>£%{y:,.0f}</b> spent<extra></extra>",
))
fig.update_layout(**base_layout(260), hovermode="x unified")
fig.update_yaxes(tickprefix="£", tickformat=",.0f", rangemode="tozero")
fig.update_xaxes(tickformat="%-d %b", showspikes=True, spikecolor=RULE, spikethickness=1)
st.plotly_chart(fig, width="stretch", config=CHART_CONFIG)

# ---------------------------------------------------------------------------
# Where it went / how close to the limit
# ---------------------------------------------------------------------------
c1, c2 = st.columns(2, gap="large")
with c1:
    st.markdown('<h2 class="section">Where the money went</h2>', unsafe_allow_html=True)
    st.markdown('<p class="lede">Approved spend by merchant category.</p>', unsafe_allow_html=True)
    cat = approved.groupby("merchant_category")["amount"].sum().sort_values()
    fig = go.Figure(go.Bar(
        x=cat.values, y=cat.index, orientation="h", marker=dict(color=TEAL, cornerradius=4),
        text=[money(v) for v in cat.values], textposition="outside", cliponaxis=False,
        textfont=dict(color=INK), hovertemplate="%{y}<br><b>£%{x:,.0f}</b><extra></extra>",
    ))
    fig.update_layout(**base_layout(300))
    fig.update_xaxes(visible=False, range=[0, cat.max() * 1.25 if len(cat) else 1])
    fig.update_yaxes(showgrid=False, tickfont=dict(color=INK))
    st.plotly_chart(fig, width="stretch", config=CHART_CONFIG)

with c2:
    st.markdown('<h2 class="section">How close cards are to their limit</h2>', unsafe_allow_html=True)
    st.markdown('<p class="lede">Number of cards by share of limit in use, at the latest balance.</p>',
                unsafe_allow_html=True)
    labels = ["Under 20%", "20–40%", "40–60%", "60–80%", "80% or more"]
    bands = pd.cut(utilisation, [-0.01, 0.2, 0.4, 0.6, 0.8, 10], labels=labels).value_counts().reindex(labels, fill_value=0)
    fig = go.Figure(go.Bar(
        x=labels, y=bands.values, marker=dict(color=BANDS, cornerradius=4),
        text=[f"{v:,}" for v in bands.values], textposition="outside", cliponaxis=False,
        textfont=dict(color=INK), hovertemplate="%{x} of limit used<br><b>%{y:,} cards</b><extra></extra>",
    ))
    fig.update_layout(**base_layout(300))
    fig.update_yaxes(visible=False, range=[0, bands.max() * 1.2 if bands.max() else 1])
    fig.update_xaxes(tickfont=dict(color=INK))
    st.plotly_chart(fig, width="stretch", config=CHART_CONFIG)

# ---------------------------------------------------------------------------
# When the data arrived
# ---------------------------------------------------------------------------
late_mask = txns["arrival_date"] > txns["transaction_date"]
late_n, total_n = int(late_mask.sum()), len(txns)
st.markdown('<h2 class="section">When the data arrived</h2>', unsafe_allow_html=True)
st.markdown(
    f'<p class="lede">Like a real card feed, some transactions reach the bank a day or more after they happen. '
    f'{late_n:,} of {total_n:,} ({late_n / total_n:.1%}) arrived 1–3 days late. On every run the pipeline '
    f're-processes the last three days, so each one still lands on the day it actually happened.</p>',
    unsafe_allow_html=True,
)
arrivals = (txns.assign(kind=late_mask.map({True: "Arrived late", False: "Arrived on time"}))
            .groupby(["arrival_date", "kind"]).size().unstack(fill_value=0)
            .reindex(pd.date_range(first, last), fill_value=0))
fig = go.Figure()
for kind, colour in (("Arrived on time", TEAL), ("Arrived late", ORANGE)):
    if kind in arrivals:
        fig.add_bar(x=arrivals.index, y=arrivals[kind], name=kind, marker=dict(color=colour, line=dict(color=PAPER, width=1)),
                    hovertemplate="%{x|%a %-d %b}<br>" + kind.lower() + ": <b>%{y}</b><extra></extra>")
fig.update_layout(**base_layout(260))
fig.update_layout(barmode="stack", bargap=0.25, showlegend=True,
                  legend=dict(orientation="h", y=1.12, x=0, font=dict(color=INK), bgcolor="rgba(0,0,0,0)"))
fig.update_xaxes(tickformat="%-d %b")
st.plotly_chart(fig, width="stretch", config=CHART_CONFIG)

# ---------------------------------------------------------------------------
# How it's built
# ---------------------------------------------------------------------------
st.markdown('<h2 class="section">How this page is built</h2>', unsafe_allow_html=True)
steps = [
    ("Generate", "Python, daily card feed"), ("Validate", "reject or fix bad records"),
    ("Quality gate", "stops runs over 5% rejects"), ("Land", "AWS S3 data lake"),
    ("Load", "Snowflake"), ("Model", "dbt, 26 data tests"),
]
html = "".join(f'<div class="step">{name}<small>{what}</small></div><span class="arrow">→</span>'
               for name, what in steps)
html += '<div class="step here">This page<small>Streamlit snapshot</small></div>'
st.markdown(f'<div class="pipeline">{html}</div>', unsafe_allow_html=True)
st.markdown(
    f"""
<p class="proof">Apache Airflow runs the pipeline every morning, with retries and a quality gate that fails fast on
bad data. Every step is idempotent, so any day can be re-run or backfilled without duplicates. GitHub Actions runs
22 unit tests, the full pipeline and an Airflow DAG check on every push.
<a href="{REPO_URL}">See the code on GitHub</a>.</p>
""",
    unsafe_allow_html=True,
)

with st.expander("View the numbers behind the charts"):
    t1, t2, t3 = st.tabs(["Spend by day", "Spend by category", "Utilisation bands"])
    t1.dataframe(daily.assign(day=daily["day"].dt.date, amount=daily["amount"].round(2))
                 .rename(columns={"day": "Day", "amount": "Spend (£)"}),
                 hide_index=True, width="stretch")
    t2.dataframe(cat.sort_values(ascending=False).rename("Spend (£)").round(2).rename_axis("Category").reset_index(),
                 hide_index=True, width="stretch")
    t3.dataframe(bands.rename("Cards").rename_axis("Share of limit used").reset_index(),
                 hide_index=True, width="stretch")

st.markdown(
    f'<div class="fineprint">All customers, cards and transactions are synthetic. No real personal data is used, '
    f'and the export removes names, emails, postcodes and dates of birth anyway. '
    f'Snapshot of {meta["rows"]["transactions"]:,} transactions exported from {SOURCE_NAMES.get(meta["source"], meta["source"])}.</div>',
    unsafe_allow_html=True,
)
