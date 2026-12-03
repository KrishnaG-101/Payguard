# PayGuard — Real-Time Fraud & VIP False-Decline Rescue

**PayGuard** is an autonomous, real-time payment risk and VIP revenue-protection system built on **Confluent Cloud's Streamhouse** architecture using **Apache Kafka**, **Schema Registry**, **Apache Flink SQL** (`ML_DETECT_ANOMALIES` + `CREATE AGENT` / `AI_RUN_AGENT`), **Lightning Tables**, and the **Real-Time Context Engine (MCP)**.

---

## Business Problem & Measurable Impact

Payment processors and merchants face a dual multi-billion-dollar loss problem:
1. **Payment Fraud:** High-velocity or foreign card-not-present attacks slip past delayed batch rules.
2. **False Declines:** Aggressive static rules block legitimate **Platinum VIP** customers traveling abroad—costing merchants even more revenue than fraud itself.

**How PayGuard Solves It in Real Time:**
- **ML Funnel Before LLM:** Uses Flink's built-in `ML_DETECT_ANOMALIES` (ARIMA) to screen 100% of live payments and filter out **90%+ normal traffic** before ever calling an LLM—cutting inference cost and latency dramatically.
- **Native Streaming Agent:** Joins flagged anomalies with `customer_profiles` and invokes a Confluent-hosted LLM (`anthropic.claude-haiku-4-5`) via `AI_RUN_AGENT` directly inside Flink SQL.
- **Dual-ROI Triage Decisions:** Emits structured JSON decisions (`BLOCK_AND_FREEZE` to stop fraud, `APPROVE_VIP_OVERRIDE` to rescue VIP revenue, or `STEP_UP_2FA` for uncertain spikes) to `fraud_decisions`.
- **Sub-Second Serving:** Exposes all topics as **Confluent Lightning Tables** queried via the `/query/v1` HTTP SQL API and **Real-Time Context Engine (MCP)**.

---

## Architecture

```
[Python Event Simulator (producer.py)]
   ├──► customer_profiles (Kafka + JSON Schema) ──┐
   └──► transactions (Kafka + JSON Schema)        │
            │                                     │
            ▼ (03_ml_anomaly_funnel.sql)          │
        tx_anomalies (ML_DETECT_ANOMALIES)        │
            │                                     │
            └──────────► JOIN ◄───────────────────┘
                          │
                          ▼ (04_streaming_agent_decisions.sql)
                    fraud_decisions (AI_RUN_AGENT)
                          │
            ┌─────────────┴─────────────┐
            ▼                           ▼
  Lightning Tables HTTP API     Real-Time Context Engine (MCP)
  (Streamlit / FastAPI UI)      (Natural-Language Ops Q&A)
```

---

## Repository Structure

```text
payguard/
├── flink_sql/
│   ├── 01_create_model.sql              # Registers Confluent-hosted Claude Haiku 4.5
│   ├── 02_create_agent.sql              # Defines payguard_triage_agent & JSON output contract
│   ├── 03_ml_anomaly_funnel.sql         # ARIMA anomaly filter (ML_DETECT_ANOMALIES)
│   └── 04_streaming_agent_decisions.sql # Enriches anomalies + invokes AI_RUN_AGENT
├── schemas/
│   ├── customer_profile.schema.json     # JSON Schema for customer_profiles
│   └── transaction.schema.json          # JSON Schema for transactions
├── producer.py                          # Kafka + Schema Registry event simulator
├── dashboard.py                         # Streamlit Live Ops Dashboard (Lightning Tables)
├── app.py                               # Zero-protobuf FastAPI Live Ops Dashboard
├── requirements.txt                     # Python dependencies
└── .env.example                         # Environment variable template
```

---

## Setup & Run Guide

### 0. Clone the Repository
```bash
git clone https://github.com/KrishnaG-101/Payguard.git
cd Payguard
```

### 1. Create a Python Virtual Environment & Install Dependencies
> **Note:** Streamlit requires Python 3.11 or 3.12 (or `protobuf>=5.29.0` on newer Python versions). If you are on Python 3.14 without upgrading protobuf, you can also use the zero-protobuf FastAPI dashboard (`python app.py`).

```bash
# Create and activate virtual environment
python -m venv .venv

# Windows (PowerShell):
.venv\Scripts\Activate.ps1
# macOS / Linux:
# source .venv/bin/activate

pip install --upgrade pip
pip install -r requirements.txt
```

### 2. Configure Confluent Cloud Credentials
```bash
cp .env.example .env
```
Populate `.env` with your **Kafka Cluster API key**, **Schema Registry API key**, **Global API key** (for Lightning Tables `/query/v1`), and your **Environment ID** (`env-...`) + **Cluster ID** (`lkc-...`).

### 3. Stream Live Payment Events
```bash
python producer.py
```
This creates 1-partition topics (`customer_profiles`, `transactions`), registers both JSON Schemas in Confluent Schema Registry, seeds 8 customer profiles, and streams normal traffic interleaved with injected Fraud, VIP Travel, and 2FA anomalies.

### 4. Execute Flink SQL Pipeline (Confluent Cloud SQL Workspace)
Run the four SQL files in order inside your Flink SQL Workspace (`Catalog = payguard-hackathon`, `Database = payguard-cluster`):
1. [`flink_sql/01_create_model.sql`](flink_sql/01_create_model.sql)
2. [`flink_sql/02_create_agent.sql`](flink_sql/02_create_agent.sql)
3. [`flink_sql/03_ml_anomaly_funnel.sql`](flink_sql/03_ml_anomaly_funnel.sql)
4. [`flink_sql/04_streaming_agent_decisions.sql`](flink_sql/04_streaming_agent_decisions.sql)

### 5. Enable Lightning Tables
In Confluent Cloud Console → **Lightning Tables**, enable Lightning Tables on:
- `transactions`
- `customer_profiles`
- `tx_anomalies`
- `fraud_decisions`

### 6. Launch the Live Operations Dashboard
**Option A — Streamlit (inside Python 3.11/3.12 `.venv`):**
```bash
streamlit run dashboard.py
```

**Option B — FastAPI War Room (works on any Python 3.10–3.14):**
```bash
python app.py
```
Open [http://127.0.0.1:8501](http://127.0.0.1:8501).

---

## Real-Time Context Engine (MCP)
Query any Lightning Table via natural language using Confluent's RTCE MCP server:
```text
https://mcp.<region>.aws.confluent.cloud/mcp/v1/context-engine/organizations/<org_id>/environments/<env_id>/kafka-clusters/<lkc_id>
```
