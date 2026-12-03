"""PayGuard Live Operations War Room (FastAPI + Lightning Tables).

Serves a dark-mode real-time dashboard on http://localhost:8501 that queries
Confluent Cloud Lightning Tables (/query/v1) for sub-100ms KPI metrics,
ML funnel efficiency, and Flink Streaming Agent triage decisions.
"""

import base64
import json
import os
import re
import time
from pathlib import Path

import requests
import uvicorn
from dotenv import load_dotenv
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse

load_dotenv(Path(__file__).resolve().parent / ".env")

app = FastAPI(title="PayGuard | Confluent Streamhouse AI")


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
        return [], latency_ms, f"HTTP {resp.status_code}: {resp.text[:400]}"

    body = resp.json()

    # Handle 202 Accepted asynchronous job polling if query takes >10s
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
        # Standard Confluent Lightning Tables /query/v1 shape:
        # {"api_version": "query/v1", "kind": "Statement", "result": {"schema": {"columns": [...]}, "data": [[...]]}}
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
        return {"decision": "RAW_OUTPUT", "risk_score": 0, "dollar_impact": 0.0, "reason": raw[:220]}


@app.get("/api/metrics")
def get_metrics():
    # Lightning Tables /query/v1 does not support COUNT/GROUP BY aggregations,
    # so we fetch bounded row projections and compute metrics in-memory.
    tx_rows, lat1, err1 = query_lightning_table("SELECT tx_id FROM `transactions` LIMIT 1000")
    anom_rows, lat2, err2 = query_lightning_table("SELECT tx_id FROM `tx_anomalies` LIMIT 500")
    dec_rows, lat3, err3 = query_lightning_table("SELECT * FROM `fraud_decisions` LIMIT 100")

    dec_rows.sort(key=lambda r: str(r.get("event_ts", "")), reverse=True)

    total_tx = len(tx_rows)
    total_anom = len(anom_rows) if anom_rows else len(dec_rows)
    llm_skip_pct = round((1 - (total_anom / total_tx)) * 100, 1) if total_tx > 0 else 0.0

    decisions = []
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

        decisions.append(
            {
                "tx_id": row.get("tx_id"),
                "customer": f"{row.get('customer_name', '')} ({row.get('customer_tier', '')})",
                "amount": row.get("amount"),
                "expected_amount": round(float(row.get("expected_amount", 0) or 0), 2),
                "country": row.get("tx_country"),
                "merchant": row.get("merchant"),
                "decision": decision,
                "risk_score": agent_info["risk_score"],
                "dollar_impact": round(impact, 2),
                "reason": agent_info["reason"],
            }
        )

    errors = [e for e in (err1, err2, err3) if e]
    return JSONResponse(
        {
            "total_tx": total_tx,
            "total_anom": total_anom,
            "llm_skip_pct": llm_skip_pct,
            "fraud_blocked_usd": round(fraud_blocked_usd, 2),
            "vip_rescued_usd": round(vip_rescued_usd, 2),
            "latency_ms": lat3 or lat1,
            "decisions": decisions,
            "errors": errors,
        }
    )


HTML_PAGE = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>PayGuard | Confluent Streamhouse AI</title>
  <script src="https://cdn.tailwindcss.com"></script>
</head>
<body class="bg-slate-950 text-slate-100 min-h-screen p-6 font-sans">
  <div class="max-w-7xl mx-auto space-y-6">
    <div class="flex flex-wrap items-center justify-between gap-4 border-b border-slate-800 pb-4">
      <div>
        <h1 class="text-2xl font-bold tracking-tight flex items-center gap-2">
          <span>🛡️ PayGuard</span>
          <span class="text-xs font-semibold uppercase tracking-wider px-2.5 py-0.5 rounded-full bg-indigo-500/20 text-indigo-300 border border-indigo-500/30">
            Confluent Streamhouse
          </span>
        </h1>
        <p class="text-sm text-slate-400 mt-1">
          Kafka + Schema Registry → Flink <code class="text-indigo-300">ML_DETECT_ANOMALIES</code> Funnel → Streaming Agent (<code class="text-indigo-300">AI_RUN_AGENT</code>) → Lightning Tables
        </p>
      </div>
      <div class="flex items-center gap-3">
        <span id="status-dot" class="inline-flex items-center gap-1.5 text-xs text-emerald-400 bg-emerald-950/60 border border-emerald-700/50 px-3 py-1.5 rounded-full">
          <span class="w-2 h-2 rounded-full bg-emerald-400 animate-pulse"></span> Live Polling (2.5s)
        </span>
        <button onclick="fetchMetrics()" class="px-3 py-1.5 text-xs font-medium bg-slate-800 hover:bg-slate-700 rounded-lg border border-slate-700">
          Refresh Now
        </button>
      </div>
    </div>

    <div id="error-box" class="hidden bg-amber-950/60 border border-amber-700/60 text-amber-200 px-4 py-3 rounded-xl text-sm"></div>

    <div class="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-5 gap-4">
      <div class="bg-slate-900/90 border border-slate-800 rounded-xl p-4">
        <div class="text-xs text-slate-400 uppercase tracking-wider">Transactions Screened</div>
        <div id="kpi-tx" class="text-2xl font-bold mt-1">—</div>
      </div>
      <div class="bg-slate-900/90 border border-slate-800 rounded-xl p-4">
        <div class="text-xs text-slate-400 uppercase tracking-wider">ML Funnel Filtered</div>
        <div id="kpi-skip" class="text-2xl font-bold text-indigo-400 mt-1">—</div>
      </div>
      <div class="bg-slate-900/90 border border-slate-800 rounded-xl p-4">
        <div class="text-xs text-slate-400 uppercase tracking-wider">Fraud Blocked ($)</div>
        <div id="kpi-fraud" class="text-2xl font-bold text-rose-400 mt-1">$0.00</div>
      </div>
      <div class="bg-slate-900/90 border border-slate-800 rounded-xl p-4">
        <div class="text-xs text-slate-400 uppercase tracking-wider">VIP Revenue Rescued ($)</div>
        <div id="kpi-vip" class="text-2xl font-bold text-emerald-400 mt-1">$0.00</div>
      </div>
      <div class="bg-slate-900/90 border border-slate-800 rounded-xl p-4">
        <div class="text-xs text-slate-400 uppercase tracking-wider">Lightning Table Latency</div>
        <div id="kpi-lat" class="text-2xl font-bold text-cyan-400 mt-1">—</div>
      </div>
    </div>

    <div class="bg-slate-900/80 border border-slate-800 rounded-xl overflow-hidden">
      <div class="px-5 py-3.5 border-b border-slate-800 flex items-center justify-between">
        <h2 class="font-semibold text-base">Live Streaming Agent Triage Decisions</h2>
        <span id="row-count" class="text-xs text-slate-400">0 decisions</span>
      </div>
      <div class="overflow-x-auto">
        <table class="w-full text-left text-sm">
          <thead class="bg-slate-900 text-slate-400 text-xs uppercase">
            <tr>
              <th class="px-4 py-3">Tx ID</th>
              <th class="px-4 py-3">Customer</th>
              <th class="px-4 py-3">Amount</th>
              <th class="px-4 py-3">Baseline</th>
              <th class="px-4 py-3">Country / Merchant</th>
              <th class="px-4 py-3">Decision</th>
              <th class="px-4 py-3">Risk</th>
              <th class="px-4 py-3">Agent Reasoning</th>
            </tr>
          </thead>
          <tbody id="decisions-body" class="divide-y divide-slate-800/80">
            <tr>
              <td colspan="8" class="px-4 py-8 text-center text-slate-500">
                Querying Lightning Tables...
              </td>
            </tr>
          </tbody>
        </table>
      </div>
    </div>
  </div>

  <script>
    function badgeClass(decision) {
      if (decision === "BLOCK_AND_FREEZE") return "bg-rose-950 text-rose-300 border-rose-700/60";
      if (decision === "APPROVE_VIP_OVERRIDE") return "bg-emerald-950 text-emerald-300 border-emerald-700/60";
      if (decision === "STEP_UP_2FA") return "bg-amber-950 text-amber-300 border-amber-700/60";
      return "bg-slate-800 text-slate-300 border-slate-700";
    }

    async function fetchMetrics() {
      try {
        const res = await fetch("/api/metrics");
        const data = await res.json();

        document.getElementById("kpi-tx").textContent = (data.total_tx ?? 0).toLocaleString();
        document.getElementById("kpi-skip").textContent = `${data.llm_skip_pct ?? 0}%`;
        document.getElementById("kpi-fraud").textContent = `$${(data.fraud_blocked_usd ?? 0).toLocaleString(undefined, {minimumFractionDigits: 2})}`;
        document.getElementById("kpi-vip").textContent = `$${(data.vip_rescued_usd ?? 0).toLocaleString(undefined, {minimumFractionDigits: 2})}`;
        document.getElementById("kpi-lat").textContent = `${data.latency_ms ?? 0} ms`;

        const errBox = document.getElementById("error-box");
        if (data.errors && data.errors.length > 0) {
          errBox.textContent = data.errors.join(" | ");
          errBox.classList.remove("hidden");
        } else {
          errBox.classList.add("hidden");
        }

        const tbody = document.getElementById("decisions-body");
        const rows = data.decisions || [];
        document.getElementById("row-count").textContent = `${rows.length} decisions`;

        if (rows.length === 0) {
          tbody.innerHTML = `<tr><td colspan="8" class="px-4 py-8 text-center text-slate-500">Waiting for anomalous transactions to land in <code>fraud_decisions</code>...</td></tr>`;
          return;
        }

        tbody.innerHTML = rows.map(r => `
          <tr class="hover:bg-slate-800/40">
            <td class="px-4 py-3 font-mono text-xs text-slate-300">${r.tx_id ?? ""}</td>
            <td class="px-4 py-3 text-slate-200">${r.customer ?? ""}</td>
            <td class="px-4 py-3 font-semibold">$${Number(r.amount ?? 0).toLocaleString(undefined, {minimumFractionDigits: 2})}</td>
            <td class="px-4 py-3 text-slate-400">$${Number(r.expected_amount ?? 0).toLocaleString(undefined, {minimumFractionDigits: 2})}</td>
            <td class="px-4 py-3 text-slate-300">${r.country ?? ""} · ${r.merchant ?? ""}</td>
            <td class="px-4 py-3">
              <span class="px-2.5 py-1 text-xs font-semibold rounded-full border ${badgeClass(r.decision)}">${r.decision}</span>
            </td>
            <td class="px-4 py-3 font-mono text-xs">${r.risk_score ?? 0}/100</td>
            <td class="px-4 py-3 text-slate-300 max-w-md">${r.reason ?? ""}</td>
          </tr>
        `).join("");
      } catch (e) {
        console.error(e);
      }
    }

    fetchMetrics();
    setInterval(fetchMetrics, 2500);
  </script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
def index():
    return HTML_PAGE


if __name__ == "__main__":
    print("Starting PayGuard Live Dashboard at http://127.0.0.1:8501")
    uvicorn.run(app, host="127.0.0.1", port=8501, log_level="warning")
