# GCP Reliability Advisor Platform v2

An AI-native reliability platform that auto-discovers services, tracks SLIs/SLOs, and uses Gemini 2.5 Flash for reasoning.

## Architecture Diagram

![GCP Architecture Diagram](assets/architecture.png)


## Repository Structure

```text
reliability-platform/
├── bigquery/
│   └── schema.sql              # All BQ table definitions
├── functions/
│   ├── discovery/              # Auto-discovery logic (New: Plugins for GKE/VMs/SQL)
│   ├── observer/               # SLI & incident engine (New: Infrastructure metrics)
│   └── advisor/                # AI reasoning (New: Deployment Correlation)
├── mock-app/                   # Three-tier demo application
│   ├── frontend/
│   └── backend/
├── dashboard.json              # Cloud Monitoring Dashboard configuration
└── README.md
```

## Deployment

### 1. Initialize BigQuery
```bash
bq query --use_legacy_sql=false < bigquery/schema.sql
```

### 2. Deploy Functions
Deploy each function in `functions/` to `us-central1`. Example:
```bash
gcloud functions deploy reliability-advisor --gen2 --runtime=python311 --trigger-http
```

## Platform Test Results (Case Study)

We simulated a **"Buggy Deployment"** scenario to test the platform's correlation engine.

| Attribute | Result |
| :--- | :--- |
| **Service** | `mock-backend` |
| **Simulated Event** | Deployment of version `mock-backend-v2-buggy` |
| **Metric Drop** | Availability fell from 99.9% to **99.5%** |
| **Burn Rate** | **5.0x** (Error budget exhausting rapidly) |
| **AI Detection** | **SUCCESS**. Gemini identified revision as the "Smoking Gun". |
| **Advice** | "Immediate rollback of `v2-buggy` recommended." |

## Logic & Math
- **Availability**: `(total_requests - errors) / total_requests`
- **Error Budget Burn**: `(1 - availability) / (1 - target)`
- **MTTR**: Tracked in `incidents` table (start_time to end_time).
- **Gemini**: Used for qualitative reasoning, correlating SLIs with Deployment History.
