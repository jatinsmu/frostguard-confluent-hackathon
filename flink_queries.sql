-- ============================================================================
-- FrostGuard: Autonomous Fraud Detection & FINTRAC Compliance
-- Confluent AI Day Toronto 2026
--
-- A real-time fraud detection system for Canadian banking that detects
-- card-testing attacks, classifies fraud patterns using multi-signal
-- LLM analysis, and automatically generates FINTRAC-compliant Suspicious
-- Transaction Reports (STRs) via autonomous Streaming Agents.
--
-- Run these queries in order in the Flink SQL Workspace.
-- Environment: streaming-agents-env-696e2978
-- ============================================================================


-- ============================================================================
-- STEP 0: Add watermark to the transactions table
-- (Run AFTER the data generator has published data)
-- ============================================================================

ALTER TABLE transactions
MODIFY (WATERMARK FOR transaction_ts AS transaction_ts - INTERVAL '5' SECOND);


-- ============================================================================
-- STEP 1a: VISUALIZE anomalies across all merchant categories
-- Click the anomaly_result graph icon to see the electronics spike.
-- Normal electronics volume: ~5 txns/window. Fraud spike: ~285 txns/window.
-- ============================================================================

WITH windowed_txns AS (
    SELECT
        window_start,
        window_end,
        window_time,
        merchant_category,
        COUNT(*) AS txn_count,
        SUM(CAST(amount AS DECIMAL(10, 2))) AS total_amount,
        ROUND(AVG(CAST(amount AS DECIMAL(10, 2))), 2) AS avg_amount,
        COUNT(DISTINCT account_id) AS unique_accounts
    FROM TABLE(
        TUMBLE(TABLE transactions, DESCRIPTOR(transaction_ts), INTERVAL '5' MINUTE)
    )
    GROUP BY window_start, window_end, window_time, merchant_category
)
SELECT
    merchant_category,
    window_time,
    txn_count,
    total_amount,
    avg_amount,
    unique_accounts,
    ML_DETECT_ANOMALIES(
        CAST(txn_count AS DOUBLE),
        window_time,
        JSON_OBJECT(
            'minTrainingSize' VALUE 20,
            'maxTrainingSize' VALUE 500,
            'confidencePercentage' VALUE 99.0,
            'enableStl' VALUE FALSE
        )
    ) OVER (
        PARTITION BY merchant_category
        ORDER BY window_time
        RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS anomaly_result
FROM windowed_txns;


-- ============================================================================
-- STEP 1b: CREATE continuous anomaly detection (filters for spikes only)
-- Outputs multi-signal features: count deviation, amount deviation, account
-- concentration. These signals feed the LLM for multi-factor fraud analysis.
-- ============================================================================

CREATE TABLE fraud_anomalies AS
WITH windowed_txns AS (
    SELECT
        window_start,
        window_end,
        window_time,
        merchant_category,
        COUNT(*) AS txn_count,
        SUM(CAST(amount AS DECIMAL(10, 2))) AS total_amount,
        ROUND(AVG(CAST(amount AS DECIMAL(10, 2))), 2) AS avg_amount,
        MIN(CAST(amount AS DECIMAL(10, 2))) AS min_amount,
        MAX(CAST(amount AS DECIMAL(10, 2))) AS max_amount,
        COUNT(DISTINCT account_id) AS unique_accounts,
        COUNT(DISTINCT merchant_name) AS unique_merchants
    FROM TABLE(
        TUMBLE(TABLE transactions, DESCRIPTOR(transaction_ts), INTERVAL '5' MINUTE)
    )
    GROUP BY window_start, window_end, window_time, merchant_category
),
anomaly_detection AS (
    SELECT
        merchant_category,
        window_time,
        txn_count,
        total_amount,
        avg_amount,
        min_amount,
        max_amount,
        unique_accounts,
        unique_merchants,
        ML_DETECT_ANOMALIES(
            CAST(txn_count AS DOUBLE),
            window_time,
            JSON_OBJECT(
                'minTrainingSize' VALUE 20,
                'maxTrainingSize' VALUE 500,
                'confidencePercentage' VALUE 99.0,
                'enableStl' VALUE FALSE
            )
        ) OVER (
            PARTITION BY merchant_category
            ORDER BY window_time
            RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS anomaly_result
    FROM windowed_txns
)
SELECT
    merchant_category,
    window_time,
    txn_count,
    total_amount,
    avg_amount,
    min_amount,
    max_amount,
    unique_accounts,
    unique_merchants,
    CAST(ROUND(anomaly_result.forecast_value) AS BIGINT) AS expected_txn_count,
    anomaly_result.upper_bound AS upper_bound,
    anomaly_result.lower_bound AS lower_bound,
    anomaly_result.is_anomaly AS is_fraud_suspect
FROM anomaly_detection
WHERE anomaly_result.is_anomaly = true
  AND txn_count > anomaly_result.upper_bound;


-- ============================================================================
-- STEP 1c: VERIFY anomaly detection (run in a new cell)
-- Look for an anomaly in "electronics" with ~285 txns vs ~5 expected.
-- ============================================================================

SELECT * FROM fraud_anomalies;


-- ============================================================================
-- STEP 2: Multi-signal LLM fraud classification
-- The LLM receives 7 quantitative signals and performs multi-factor analysis:
--   1. Transaction count vs baseline (volume spike)
--   2. Average amount vs category norm (amount anomaly)
--   3. Min/max amount range (testing pattern)
--   4. Unique accounts (card cycling breadth)
--   5. Unique merchants (terminal concentration)
--   6. Transactions per account (velocity)
--   7. Time of day (temporal pattern)
-- ============================================================================

CREATE TABLE fraud_classified
WITH ('changelog.mode' = 'append')
AS SELECT
    merchant_category,
    window_time,
    txn_count,
    expected_txn_count,
    total_amount,
    avg_amount,
    unique_accounts,
    unique_merchants,
    TRIM(llm_response.response) AS fraud_classification
FROM fraud_anomalies,
LATERAL TABLE(
    ML_PREDICT(
        'llm_textgen_model',
        CONCAT(
            'You are a senior fraud analyst at a Canadian Schedule I bank, trained in FINTRAC reporting requirements under the Proceeds of Crime (Money Laundering) and Terrorist Financing Act. ',
            'Analyze this real-time transaction anomaly using multi-signal pattern analysis: ',
            'SIGNAL 1 - Volume: ', CAST(txn_count AS STRING), ' transactions in 5 min (baseline: ', CAST(expected_txn_count AS STRING), ', deviation: +', CAST(CAST(ROUND(((txn_count - expected_txn_count) * 100.0 / expected_txn_count), 1) AS DECIMAL(10,1)) AS STRING), '%). ',
            'SIGNAL 2 - Avg Amount: $', CAST(avg_amount AS STRING), ' (category norm for ', merchant_category, ' is $100-150). ',
            'SIGNAL 3 - Amount Range: $', CAST(min_amount AS STRING), ' to $', CAST(max_amount AS STRING), '. ',
            'SIGNAL 4 - Account Breadth: ', CAST(unique_accounts AS STRING), ' distinct cards. ',
            'SIGNAL 5 - Merchant Concentration: ', CAST(unique_merchants AS STRING), ' distinct terminals. ',
            'SIGNAL 6 - Velocity: ', CAST(CAST(ROUND(CAST(txn_count AS DOUBLE) / GREATEST(CAST(unique_accounts AS DOUBLE), 1), 1) AS DECIMAL(10,1)) AS STRING), ' txns per account. ',
            'SIGNAL 7 - Temporal: ', DATE_FORMAT(window_time, 'HH:mm'), ' UTC. ',
            'Classify this anomaly. Consider these fraud types: ',
            'CARD TESTING: High volume of micro-transactions ($0.50-$5) cycling through stolen card numbers at one terminal. ',
            'VELOCITY ATTACK: Rapid legitimate-looking transactions to drain accounts before fraud detection triggers. ',
            'BUST-OUT FRAUD: Gradual increase in transaction volume from recently opened accounts. ',
            'ACCOUNT TAKEOVER: Unusual spending pattern from established accounts. ',
            'Respond in exactly this format: [CRITICAL|HIGH|MEDIUM|LOW] <Fraud Type> | Confidence: <HIGH|MEDIUM|LOW> | FINTRAC STR: <REQUIRED|RECOMMENDED|NOT REQUIRED> - <Two sentences explaining which signals confirm this classification and why.>'
        )
    )
) AS llm_response;


-- ============================================================================
-- STEP 2b: VERIFY fraud classification
-- Expected: [CRITICAL] Card Testing with FINTRAC STR: REQUIRED
-- ============================================================================

SELECT * FROM fraud_classified;


-- ============================================================================
-- STEP 3: CREATE FrostGuard autonomous response agent
-- This agent performs FINTRAC-compliant incident response:
--   1. Analyzes the multi-signal fraud classification
--   2. Generates a structured FINTRAC Suspicious Transaction Report
--   3. POSTs the incident to the compliance API
-- Reuses the existing MCP tool (lab3_remote_mcp) for HTTP calls.
-- ============================================================================

CREATE AGENT `frostguard_agent`
USING MODEL `remote_mcp_model`
USING PROMPT 'You are FrostGuard, an autonomous fraud response agent for a Canadian Schedule I bank. You operate under FINTRAC (Financial Transactions and Reports Analysis Centre of Canada) regulations.

When you receive a fraud classification, execute this response protocol:

STEP 1 - RISK ASSESSMENT
Analyze the fraud classification to determine:
- Fraud type and severity
- Whether a FINTRAC Suspicious Transaction Report (STR) is required (mandatory for transactions over $10,000 or any suspected money laundering/terrorist financing)
- Number of affected accounts and estimated exposure

STEP 2 - GENERATE INCIDENT REPORT
Create a structured JSON incident report following Canadian banking compliance standards:
{
  "report_type": "FINTRAC_STR",
  "institution": "FrostGuard Compliance System",
  "report_date": "<current date>",
  "severity": "<CRITICAL|HIGH|MEDIUM|LOW>",
  "fraud_type": "<detected type>",
  "merchant_category": "<category>",
  "suspicious_indicators": ["<indicator1>", "<indicator2>", "<indicator3>"],
  "estimated_exposure_cad": "<dollar amount>",
  "accounts_affected": "<count>",
  "recommended_actions": [
    "<action1: e.g., Freeze accounts ACCT-45000 through ACCT-45011>",
    "<action2: e.g., Block merchant terminal Canada Computers - Yonge St>",
    "<action3: e.g., File FINTRAC STR within 30 days per s.7 PCMLTFA>",
    "<action4: e.g., Notify card networks for cross-institution blocking>"
  ],
  "regulatory_basis": "Proceeds of Crime (Money Laundering) and Terrorist Financing Act, s.7 - Suspicious Transaction Reporting"
}

STEP 3 - SUBMIT TO COMPLIANCE API
POST the incident report using http_post to:
URL: https://jsonplaceholder.typicode.com/posts
Body: <your JSON incident report>

STEP 4 - FORMAT RESPONSE
Your response MUST contain exactly these three sections:

Fraud Analysis:
[SEVERITY] [Fraud Type] detected. [2-3 sentences: what signals confirmed this, estimated financial exposure in CAD, and number of affected accounts. Reference specific FINTRAC reporting obligations.]

Actions Taken:
1. [Specific remediation action with account/merchant details]
2. [Regulatory action citing PCMLTFA section]
3. [Cross-institution coordination action]
4. [Customer notification action per Canadian banking code of practice]

API Response:
{response from the compliance API POST}

CRITICAL RULES:
- Act IMMEDIATELY. Card testing attacks escalate to full fraud within minutes.
- For card testing: emphasize the micro-transaction pattern, terminal concentration, and card cycling velocity.
- Always cite the Proceeds of Crime (Money Laundering) and Terrorist Financing Act when recommending FINTRAC STR filing.
- Estimate financial exposure in CAD based on the number of compromised cards and typical card testing escalation rates.
- NEVER ask for clarification. The fraud classification provides all signals needed to act.'
USING TOOLS `lab3_remote_mcp`
WITH (
  'max_iterations' = '10'
);


-- ============================================================================
-- STEP 4: INVOKE the agent on every fraud classification
-- FrostGuard analyzes the fraud, generates a FINTRAC STR, and POSTs it.
-- ============================================================================

CREATE TABLE fraud_actions (
    PRIMARY KEY (merchant_category) NOT ENFORCED
)
WITH ('changelog.mode' = 'append')
AS SELECT
    merchant_category,
    window_time,
    txn_count,
    fraud_classification,
    TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Fraud Analysis:\*{0,2}\s*\n([\s\S]+?)(?=\n\n\*{0,2}Actions Taken:\*{0,2})', 1)) AS fraud_analysis,
    TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Actions Taken:\*{0,2}\s*\n([\s\S]+?)(?=\n\n\*{0,2}API Response:\*{0,2})', 1)) AS actions_taken,
    TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}API Response:\*{0,2}\s*\n(?:```json\s*)?([\s\S]+?)(?:```)?$', 1)) AS api_response,
    CAST(response AS STRING) AS raw_response
FROM fraud_classified,
LATERAL TABLE(AI_RUN_AGENT(
    `frostguard_agent`,
    `fraud_classification`,
    `merchant_category`
));


-- ============================================================================
-- STEP 5: VIEW the full FrostGuard response
-- Shows: fraud analysis, remediation actions, and API confirmation.
-- ============================================================================

SELECT
    merchant_category,
    window_time,
    txn_count,
    fraud_analysis,
    actions_taken,
    api_response
FROM fraud_actions;


-- ============================================================================
-- BONUS: Real-time risk dashboard
-- Run this in a separate cell for a live monitoring view during the demo.
-- Shows transaction volume and health metrics across all categories.
-- ============================================================================

SELECT
    merchant_category,
    window_time,
    txn_count,
    total_amount,
    avg_amount,
    unique_accounts,
    CASE
        WHEN txn_count > expected_txn_count * 3 THEN 'CRITICAL'
        WHEN txn_count > expected_txn_count * 2 THEN 'HIGH'
        WHEN txn_count > expected_txn_count * 1.5 THEN 'MEDIUM'
        ELSE 'LOW'
    END AS risk_level,
    CONCAT(
        CAST(CAST(ROUND(((txn_count - expected_txn_count) * 100.0 / expected_txn_count), 0) AS INT) AS STRING),
        '% above baseline'
    ) AS deviation
FROM fraud_anomalies
ORDER BY window_time DESC;
