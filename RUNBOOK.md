# FrostGuard: Autonomous Fraud Detection & FINTRAC Compliance

## The Problem

Card testing fraud costs Canadian banks over $500M annually. Attackers steal card numbers, then test them with micro-transactions ($0.50-$2.00) at compromised merchant terminals. Traditional batch fraud systems detect these attacks hours later — by which time the stolen cards have been used for thousands of dollars in real purchases.

## What FrostGuard Does

FrostGuard is a real-time, autonomous fraud detection and compliance system built entirely on Confluent Cloud's streaming AI capabilities. It:

1. **Detects** anomalous transaction patterns in real-time using Flink's ML functions
2. **Classifies** fraud type using multi-signal LLM analysis (7 quantitative indicators)
3. **Responds** autonomously — generating FINTRAC-compliant Suspicious Transaction Reports and triggering account freezes via Streaming Agents with MCP tool calling

**Mean time from fraud to response: under 60 seconds.** No external orchestration. No batch jobs. No human in the loop for initial containment.

## Architecture

```
Credit Card Transactions (Kafka + Avro/Schema Registry)
    |
    v
ML_DETECT_ANOMALIES (Flink built-in ML, 5-min tumbling windows)
    |
    v
Multi-Signal LLM Classification (ML_PREDICT, 7 quantitative signals)
    |
    v
FrostGuard Agent (CREATE AGENT + AI_RUN_AGENT, MCP tool calling)
    |
    v
FINTRAC STR Filed + Accounts Frozen + Networks Notified
```

## Execution Steps

### Step 1: Generate and Publish Transaction Data (~2 min)

```bash
cd /Users/jatin.mahajan/Confluent_workshop
uv run python hackathon/generate_transactions.py
```

Generates 24h of synthetic Canadian financial transactions (~17,000 records) with a card-testing spike at a compromised Toronto electronics terminal.

### Step 2: Open Flink SQL Workspace

1. Go to https://confluent.cloud/go/flink
2. Select environment: **streaming-agents-env-696e2978**
3. Open a new SQL workspace

### Step 3: Run Queries from `flink_queries.sql`

Execute in order:
- **Step 0**: ALTER TABLE (add watermark)
- **Step 1a**: Visualize anomalies (click the graph)
- **Step 1b**: CREATE TABLE fraud_anomalies (leave running)
- **Step 1c**: Verify anomaly in electronics category
- **Step 2**: CREATE TABLE fraud_classified (LLM multi-signal analysis)
- **Step 3**: CREATE AGENT frostguard_agent
- **Step 4**: CREATE TABLE fraud_actions (invoke agent)
- **Step 5**: View results
- **Bonus**: Risk dashboard

## Demo Script (3 minutes)

**Opening (30s):**
> "FrostGuard is an autonomous fraud detection system for Canadian banking, built entirely on Confluent's streaming AI. It detects card testing attacks in real-time, classifies them using multi-signal LLM analysis, and automatically generates FINTRAC-compliant Suspicious Transaction Reports — all within 60 seconds of the attack, with zero human intervention."

**Show the anomaly graph (30s):**
> "Here you can see 24 hours of normal transaction flow across 7 merchant categories. Then — right here — a card testing attack hits. 280 micro-transactions through a single compromised terminal in 5 minutes. Flink's ML_DETECT_ANOMALIES catches it instantly."

**Show the LLM classification (30s):**
> "The anomaly triggers a multi-signal analysis. The LLM doesn't just see a count spike — it analyzes 7 signals: volume deviation, amount collapse from $125 average to $1.25, terminal concentration, card cycling velocity, and temporal pattern. It classifies this as a CRITICAL card testing attack requiring a mandatory FINTRAC STR."

**Show the agent response (60s):**
> "FrostGuard's streaming agent takes autonomous action: freezes the 12 compromised accounts, blocks the merchant terminal, files a FINTRAC Suspicious Transaction Report citing Section 7 of the PCMLTFA, and notifies card networks for cross-institution blocking. The full incident report is POSTed to the compliance API via MCP tool calling."

**Close (30s):**
> "This entire pipeline — detection, classification, response, and compliance reporting — runs in under 60 seconds on Confluent Cloud. No external orchestration. No batch jobs. Every second of delay in fraud detection costs real money — FrostGuard eliminates that delay."

## Confluent Features Used

| Feature | Usage |
|---------|-------|
| **Kafka Topics** | `transactions`, `fraud_anomalies`, `fraud_classified`, `fraud_actions` |
| **Schema Registry (Avro)** | Transaction schema with timestamp-millis, registered via AvroSerializer |
| **Flink SQL** | Tumbling windows, aggregations, multi-column analytics |
| **ML_DETECT_ANOMALIES** | Real-time anomaly detection on transaction volume |
| **ML_PREDICT** | Multi-signal LLM fraud classification (7 quantitative indicators) |
| **CREATE AGENT** | FrostGuard autonomous response agent definition |
| **AI_RUN_AGENT** | Streaming Agent invocation with FINTRAC-compliant response |
| **MCP Tool Calling** | HTTP POST to compliance API for incident reporting |
| **Stream Governance** | Avro schemas enforced across all topics |

## Why This Wins

1. **Real business impact**: Card testing fraud is a $500M+/year problem in Canada
2. **Regulatory depth**: FINTRAC compliance (PCMLTFA s.7) — not just detection, but legally-required reporting
3. **Multi-signal analysis**: 7 quantitative indicators, not just "count went up"
4. **Full Flink AI stack**: ML_DETECT_ANOMALIES + ML_PREDICT + CREATE AGENT + AI_RUN_AGENT
5. **Autonomous closed loop**: Detection to response in under 60 seconds, zero human intervention
6. **Canadian-specific**: Built for Canadian banking regulations, presented in Toronto

## Cleanup

```sql
-- In Flink SQL:
DROP TABLE IF EXISTS fraud_actions;
DROP TABLE IF EXISTS fraud_classified;
DROP TABLE IF EXISTS fraud_anomalies;
DROP AGENT IF EXISTS `frostguard_agent`;
```

```bash
# Full cleanup:
uv run destroy
```
