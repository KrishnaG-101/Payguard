"""PayGuard Real-Time Operations Dashboard (Streamlit + Lightning Tables).

Queries Confluent Cloud Lightning Tables directly over the HTTP SQL API (/query/v1)
to display sub-100ms KPI metrics, ML funnel savings, and Streaming Agent decisions.
Recommended Python version for Streamlit: 3.11 or 3.12 (with protobuf>=5.29.0).
"""

import base64
import json
import os
import re
import time
from pathlib import Path

import pandas as pd
import requests
import streamlit as st
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parent / ".env")

st.set_page_config(
    page_title="PayGuard | Confluent Streamhouse AI",
    page_icon="🛡️",
    layout="wide",
)


def query_lightning_table(sql: str) -> tuple[list[dict], float, str | None]:
    """Execute a read-only SQL query against Confluent Lightning Tables HTTP API."""
    region = os.getenv("CONFLUENT_CLOUD_REGION", "us-east-1")
    provider = os.getenv("CONFLUENT_CLOUD_PROVIDER", "aws")
    env_id = os.getenv("CONFLUENT_ENV_ID", "")
    cluster_id = os.getenv("CONFLUENT_CLUSTER_ID", "")
    api_key = os.getenv("CONFLUENT_GLOBAL_API_KEY", "")
    api_secret = os.getenv("CONFLUENT_GLOBAL_API_SECRET", "")

    if not all([env_id, cluster_id, api_key, api_secret]):
        return [], 0.0, "Missing CONFLUENT_ENV_ID, CONFLUENT_CLUSTER_ID, or CONFLUENT_GLOBAL_API_* in .env"

    url = f"https://sql.{region}.{provider}.confluent.cloud/query/v1"
    token = base64.b64encode(f"{api_key}:{api_secret}".encode("utf-8")).decode("utf-8")
    headers = {
        "Content-Type": "application/json",
        "Authorization": f"Basic {token}",
    }
    payload = {
        "catalog_name": env_id,
        "database_name": cluster_id,
        "query": sql,
    }

    t0 = time.perf_counter()
    try:
        resp = requests.post(url, headers=headers, json=payload, timeout=15)
        latency_ms = round((time.perf_counter() - t0) * 1000, 1)
    except Exception as exc:
        return [], 0.0, f"HTTP request failed: {exc}"

    if resp.status_code not in (200, 202):
        return [], latency_ms, f"HTTP {resp.status_code}: {resp.text[:300]}"

    body = resp.json()

    if resp.status_code == 202:
        poll_url = resp.headers.get("Location") or (
            body.get("metadata", {}).get("self") if isinstance(body, dict) else None
        )
        if poll_url:
            for _ in range(10):
                time.sleep(0.5)
                poll_resp = requests.get(poll_url, headers=headers, timeout=15)
                if poll_resp.status_code == 200:
                    body = poll_resp.json()
                    if isinstance(body, dict) and body.get("result", {}).get("state") == "SUCCEEDED":
                        urls = body["result"].get("result_urls", [])
                        if urls:
                            dl = requests.get(urls[0], timeout=15)
                            body = dl.json()
                        break
                    if isinstance(body, dict) and "data" in body.get("result", {}):
                        break

    rows: list[dict] = []
    if isinstance(body, dict):
        result_obj = body.get("result")
        if isinstance(result_obj, dict) and isinstance(result_obj.get("data"), list):
            cols = [
                c.get("name", f"col_{i}")
                for i, c in enumerate(result_obj.get("schema", {}).get("columns", []))
            ]
            for r in result_obj["data"]:
                if isinstance(r, list) and cols:
                    rows.append(dict(zip(cols, r)))
                elif isinstance(r, dict):
                    rows.append(r)
        elif isinstance(body.get("results"), list):
            rows = body["results"]
        elif isinstance(body.get("data"), list):
            rows = body["data"]
        elif isinstance(body.get("rows"), list):
            cols = [c.get("name", f"col_{i}") for i, c in enumerate(body.get("columns", []))]
            for r in body["rows"]:
                if isinstance(r, list) and cols:
                    rows.append(dict(zip(cols, r)))
                elif isinstance(r, dict):
                    rows.append(r)
    elif isinstance(body, list):
        rows = body

    return rows, latency_ms, None


def parse_agent_json(raw: str) -> dict:
    """Extract structured decision JSON from the Flink Streaming Agent response."""
    if not raw or not isinstance(raw, str):
        return {"decision": "UNKNOWN", "risk_score": 0, "dollar_impact": 0.0, "reason": str(raw)}
    cleaned = re.sub(r"^```json\s*|\s*```$", "", raw.strip(), flags=re.IGNORECASE | re.MULTILINE)
    match = re.search(r"\{.*\}", cleaned, flags=re.DOTALL)
    candidate = match.group(0) if match else cleaned
    try:
        parsed = json.loads(candidate)
        return {
            "decision": parsed.get("decision", "UNKNOWN"),
            "risk_score": int(parsed.get("risk_score", 0)),
            "dollar_impact": float(parsed.get("dollar_impact", 0.0)),
            "reason": parsed.get("reason", ""),
        }
    except Exception:
        return {"decision": "RAW_OUTPUT", "risk_score": 0, "dollar_impact": 0.0, "reason": raw[:200]}


st.title("🛡️ PayGuard — Real-Time Fraud & VIP False-Decline Rescue")
st.caption(
    "Powered by **Confluent Streamhouse**: Kafka + Schema Registry → Flink `ML_DETECT_ANOMALIES` Funnel "
    "→ Flink Streaming Agent (`AI_RUN_AGENT`) → **Lightning Tables** (`<100ms` serving)"
)

with st.sidebar:
    st.header("Live Controls")
    auto_refresh = st.checkbox("Auto-refresh (3s)", value=True)
    if st.button("Refresh Now"):
        st.rerun()
    st.markdown("---")
    st.markdown("**Architecture**")
    st.markdown(
        "1. `transactions` → `ML_DETECT_ANOMALIES` (ARIMA)\n"
        "2. Anomalies + `customer_profiles` → `AI_RUN_AGENT`\n"
        "3. `fraud_decisions` → Lightning Table API"
    )

tx_rows, lat1, err1 = query_lightning_table("SELECT tx_id FROM `transactions` LIMIT 1000")
anom_rows, lat2, err2 = query_lightning_table("SELECT tx_id FROM `tx_anomalies` LIMIT 500")
dec_rows, lat3, err3 = query_lightning_table("SELECT * FROM `fraud_decisions` LIMIT 100")
dec_rows.sort(key=lambda r: str(r.get("event_ts", "")), reverse=True)

for err in [e for e in (err1, err2, err3) if e]:
    st.warning(f"Lightning Table query notice: {err}")

total_tx = len(tx_rows)
total_anom = len(anom_rows) if anom_rows else len(dec_rows)
llm_skip_pct = round((1 - (total_anom / total_tx)) * 100, 1) if total_tx > 0 else 0.0

parsed_records = []
fraud_blocked_usd = 0.0
vip_rescued_usd = 0.0

for row in dec_rows:
    agent_info = parse_agent_json(row.get("agent_response_json", ""))
    decision = agent_info["decision"]
    impact = agent_info["dollar_impact"] or float(row.get("amount", 0.0) or 0.0)
    if decision == "BLOCK_AND_FREEZE":
        fraud_blocked_usd += impact
    elif decision == "APPROVE_VIP_OVERRIDE":
        vip_rescued_usd += impact

    parsed_records.append(
        {
            "Tx ID": row.get("tx_id"),
            "Customer": f"{row.get('customer_name', '')} ({row.get('customer_tier', '')})",
            "Amount ($)": row.get("amount"),
            "Baseline ($)": round(float(row.get("expected_amount", 0) or 0), 2),
            "Country": row.get("tx_country"),
            "Merchant": row.get("merchant"),
            "Decision": decision,
            "Risk": agent_info["risk_score"],
            "Impact ($)": impact,
            "Agent Reasoning": agent_info["reason"],
        }
    )

col1, col2, col3, col4, col5 = st.columns(5)
col1.metric("Transactions Screened", f"{total_tx:,}")
col2.metric("ML Funnel Filtered", f"{llm_skip_pct}%", help="Normal events skipped before calling LLM")
col3.metric("Fraud Blocked ($)", f"${fraud_blocked_usd:,.2f}")
col4.metric("VIP Revenue Rescued ($)", f"${vip_rescued_usd:,.2f}")
col5.metric("Lightning Table Latency", f"{lat3 or lat1:.0f} ms")

st.subheader("Live Streaming Agent Triage Decisions")
if parsed_records:
    df = pd.DataFrame(parsed_records)

    def highlight_decision(val: str) -> str:
        if val == "BLOCK_AND_FREEZE":
            return "background-color: #7f1d1d; color: #fecaca; font-weight: 600;"
        if val == "APPROVE_VIP_OVERRIDE":
            return "background-color: #14532d; color: #bbf7d0; font-weight: 600;"
        if val == "STEP_UP_2FA":
            return "background-color: #78350f; color: #fde68a; font-weight: 600;"
        return ""

    st.dataframe(
        df.style.map(highlight_decision, subset=["Decision"]),
        use_container_width=True,
        hide_index=True,
    )
else:
    st.info(
        "Waiting for anomalous transactions to reach `fraud_decisions`... "
        "Make sure `producer.py`, the Flink SQL queries, and Lightning Tables are active."
    )

if auto_refresh:
    time.sleep(3)
    st.rerun()
