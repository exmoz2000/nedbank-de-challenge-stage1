# Nedbank DE Challenge - Data Engineering Pipeline

## Overview

Production-ready data pipeline for the Nedbank N*ovation Data and Analytics Masters Challenge. Implements a medallion architecture (Bronze → Silver → Gold) for processing fintech partnership data.

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        DATA SOURCES                              │
├──────────────┬──────────────────────┬───────────────────────────┤
│ accounts.csv │ transactions.jsonl   │ customers.csv             │
│ (customer_ref│ (nested: location,   │ (product_flags pipe-delim)│
│  → customer_id│       metadata)     │ (dob → age_band)          │
└──────┬───────┴──────────┬───────────┴───────────┬───────────────┘
       │                  │                       │
       ▼                  ▼                       ▼
┌─────────────────────────────────────────────────────────────────┐
│                      BRONZE LAYER (Raw)                          │
│  • Schema inference with nested JSON flattening                  │
│  • Ingestion timestamp added                                     │
│  • Source file tracking                                          │
└─────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│                     SILVER LAYER (Clean)                         │
│  • Type standardization                                          │
│  • Date format normalization                                     │
│  • Deduplication on natural keys                                 │
│  • DQ flagging (ORPHANED_ACCOUNT)                                │
│  • Referential integrity validation                              │
└─────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│                     GOLD LAYER (Analytics)                       │
│  • Dimensional model (Star Schema)                               │
│  • Surrogate keys (SHA-256 hash)                                 │
│  • FK resolution (account_sk, customer_sk)                       │
│  • age_band derived from dob                                     │
│  • customer_ref → customer_id rename                             │
└─────────────────────────────────────────────────────────────────┘
```

## Repository Structure

```
.
├── Dockerfile                      # Uses nedbank-de-challenge/base:1.0
├── README.md                       # This file
├── requirements.txt                # Minimal dependencies
├── config/
│   ├── pipeline_config.yaml       # Main configuration
│   └── dq_rules.yaml              # DQ rules (Stage 2)
└── pipeline/
    ├── __init__.py
    ├── run_all.py                 # Entry point
    ├── ingest.py                  # Bronze layer
    ├── transform.py               # Silver layer
    ├── provision.py               # Gold layer
    ├── stream_ingest.py           # Streaming stub (Stage 3)
    └── utils.py                   # Utilities
```

## Gold Layer Schema

### dim_accounts (11 fields)
| # | Field | Type | Notes |
|---|-------|------|-------|
| 1 | account_sk | BIGINT | Surrogate key (SHA-256) |
| 2 | account_id | STRING | Natural key |
| 3 | customer_id | STRING | From accounts.customer_ref |
| 4 | account_type | STRING | SAVINGS, TRANSACTIONAL, CREDIT |
| 5 | account_status | STRING | ACTIVE, DORMANT, CLOSED, SUSPENDED |
| 6 | open_date | DATE | |
| 7 | product_tier | STRING | BASIC, STANDARD, PREMIUM |
| 8 | digital_channel | STRING | |
| 9 | credit_limit | DECIMAL(18,2) | Nullable for non-CREDIT |
| 10 | current_balance | DECIMAL(18,2) | Can be negative |
| 11 | last_activity_date | DATE | Nullable |

### dim_customers (9 fields)
| # | Field | Type | Notes |
|---|-------|------|-------|
| 1 | customer_sk | BIGINT | Surrogate key |
| 2 | customer_id | STRING | Natural key |
| 3 | gender | STRING | M, F, NB, UNKNOWN |
| 4 | province | STRING | One of 9 SA provinces |
| 5 | income_band | STRING | |
| 6 | segment | STRING | |
| 7 | risk_score | INTEGER | 1-10 |
| 8 | kyc_status | STRING | VERIFIED, PENDING, FAILED |
| 9 | age_band | STRING | Derived from dob |

### fact_transactions (15 fields)
| # | Field | Type | Notes |
|---|-------|------|-------|
| 1 | transaction_sk | BIGINT | Surrogate key |
| 2 | transaction_id | STRING | Natural key |
| 3 | account_sk | BIGINT | FK to dim_accounts |
| 4 | customer_sk | BIGINT | FK to dim_customers |
| 5 | transaction_date | DATE | |
| 6 | transaction_timestamp | TIMESTAMP | Combined date + time |
| 7 | transaction_type | STRING | DEBIT, CREDIT, FEE, REVERSAL |
| 8 | merchant_category | STRING | Nullable |
| 9 | merchant_subcategory | STRING | Nullable (absent in Stage 1) |
| 10 | amount | DECIMAL(18,2) | |
| 11 | currency | STRING | Always "ZAR" |
| 12 | channel | STRING | POS, APP, ATM, EFT, USSD, INTERNAL |
| 13 | province | STRING | From location or customer |
| 14 | dq_flag | STRING | NULL if clean |
| 15 | ingestion_timestamp | TIMESTAMP | From Bronze layer |

## Validation Queries

The scoring system runs these queries against the Gold layer:

### Query 1: Transaction Volume by Type
```sql
SELECT transaction_type, COUNT(*) AS record_count, SUM(amount) AS total_amount
FROM delta_scan('/data/output/gold/fact_transactions')
GROUP BY transaction_type
ORDER BY transaction_type;
```
**Expected**: Exactly 4 rows (DEBIT, CREDIT, FEE, REVERSAL)

### Query 2: Zero Unlinked Accounts
```sql
SELECT COUNT(*) AS unlinked_accounts
FROM delta_scan('/data/output/gold/dim_accounts') AS a
LEFT JOIN delta_scan('/data/output/gold/dim_customers') AS c
  ON a.customer_id = c.customer_id
WHERE c.customer_id IS NULL;
```
**Expected**: 0 (zero tolerance)

### Query 3: Province Distribution
```sql
SELECT c.province, COUNT(DISTINCT a.account_id) AS account_count
FROM delta_scan('/data/output/gold/dim_accounts') AS a
JOIN delta_scan('/data/output/gold/dim_customers') AS c
  ON a.customer_id = c.customer_id
GROUP BY c.province
ORDER BY c.province;
```
**Expected**: Exactly 9 rows (all SA provinces)

## Building and Running

### Prerequisites
- Docker
- Input data files in `/data/input/`

### Build
```bash
docker build -t nedbank-pipeline:latest .
```

### Run
```bash
docker run --rm \
  --network=none \
  --memory=2g \
  --memory-swap=2g \
  --cpus=2 \
  --read-only \
  --tmpfs /tmp:rw,size=512m \
  --cap-drop=ALL \
  --security-opt no-new-privileges \
  -v /path/to/data:/data \
  nedbank-pipeline:latest
```

### Expected Output Structure
```
/data/output/
  bronze/
    accounts/
    customers/
    transactions/
  silver/
    accounts/
    customers/
    transactions/
  gold/
    dim_accounts/
    dim_customers/
    fact_transactions/
```

## Configuration

Configuration is read from `/data/config/pipeline_config.yaml` (configurable via `PIPELINE_CONFIG` env var).

Key settings:
- **Spark**: `local[2]`, 1GB executor, 512MB driver
- **Partitions**: 2-4 depending on table
- **Valid values**: Defined for all categorical fields
- **Age bands**: 18-25, 26-35, 36-45, 46-55, 56-65, 65+

## Resource Constraints

- **Memory**: 2GB RAM (hard limit)
- **CPU**: 2 vCPU
- **Time**: 30-minute wall-clock limit
- **Disk**: /data/output/ and /tmp/ (512MB tmpfs) only

## Stage 2 Extensibility

The pipeline is designed for Stage 2 additions:
- `dq_rules.yaml` already exists (stub)
- DQ flagging framework in place
- `dq_report.json` output path configured
- Surrogate keys stable across re-runs

## License

Proprietary - Nedbank Limited

---

## AI Usage Disclosure

This submission was developed with the assistance of AI tools, in accordance with the challenge's AI usage policy.

**Tools used:**
- **Kimi (Moonshot AI)** — initial pipeline architecture, module scaffolding, and core implementation across `ingest.py`, `transform.py`, `provision.py`, `utils.py`, and configuration files
- **Kiro (Amazon)** — code review, bug identification and fixes, Docker environment debugging, and end-to-end pipeline validation against the full dataset

**What was AI-assisted:**
- Initial code generation for all pipeline modules
- Configuration file structure and YAML schema design
- Medallion architecture implementation pattern

**What was human-directed and reviewed:**
- Schema alignment against the real source data (accounts, customers, transactions)
- Identification and correction of critical bugs: corrupted regex patterns in `utils.py`, null-producing surrogate key generation (`sha2` hex cast), ambiguous column resolution in Gold layer joins, `ENTRYPOINT` vs `CMD` Docker contract, and removal of post-pipeline `.count()` scans
- Docker build strategy for pre-caching Delta Lake JARs without runtime network access
- Validation of the full pipeline against the production-scale dataset (100K accounts, 80K customers, 1M transactions)
- All architectural decisions, trade-offs, and design choices are understood and can be explained and defended

The candidate is fully able to explain every implementation decision, including the surrogate key generation approach, the `customer_ref` → `customer_id` rename in the Gold layer, the `merchant_subcategory` absent-key handling, the Spark memory configuration rationale, and the Stage 2 extensibility design.

Although I have deep respect for traditional data engineering disciplines and fully understand the technical rigour this challenge demands, I have approached this submission with what I consider a form of contextual engineering — the deliberate orchestration of AI tools, domain knowledge, and engineering judgment to produce a correct, production-grade outcome. I believe this skill is as applicable to any complex technical or business challenge as it is here.

Knowing how to frame a problem, decompose it into precise context, direct AI systems effectively, and critically validate their output is, in my view, as close to an art as it is a technical skill. I would ask the reviewers to consider this with an open mind. In a world where AI is rapidly becoming foundational to how engineering work gets done, the ability to leverage it purposefully and responsibly — understanding every decision it produces — is itself a meaningful and transferable capability that goes beyond delivering a single output.
