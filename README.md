# ProActiv — Self-Healing AI Agent

A self-healing AI observability system built at Payactiv that automatically detects, classifies, and alerts on errors occurring in embedded partner integrations — Paycor, UKG Pro, and OnShift.

## Overview

When errors occur in Payactiv's embedded partner flows (enrollment, login, transactions, and more), engineers currently have to manually dig through AWS CloudWatch logs to identify the root cause — a process that can take hours. ProActiv automates this entire process: from detecting the error, to classifying it with AI, to alerting the right people, all without human intervention.

## Architecture

```
CloudWatch Logs (payactiv/plug/stag, payactiv/authapi/qa, payactiv/authapi/stage)
        ↓
CloudWatch Subscription Filters (one per monitored log group)
        ↓
Leg 1 — Log Detection (Python Lambda)
        ↓
DynamoDB (ProActiv-BedrockPayloads, with Streams enabled)
        ↓
Leg 2 — AI Classification (C# Lambda, triggered by DynamoDB Stream)
        ↓
Amazon Bedrock (Claude Haiku 4.5)
        ↓
Validation Layer
        ↓
DynamoDB (IncidentRecords)
        ↓
Gchat + Email Alerts (Critical/High severity only)  +  ProActiv Dashboard (via API Gateway + API Lambda)
```

## Project Structure

```
ProActiv/
├── Leg1/                          — Log Detection & Context Gathering (Mariam)
│   ├── lambda_function.py         — Main Lambda handler, decodes CloudWatch payload
│   ├── bedrock_payload.py         — Builds structured payload for Leg 2
│   ├── snowflake_config.py        — Severity/routing rule lookup (stubbed)
│   ├── leg1-design.md             — Architecture design doc
│   ├── subscription-filter.md     — CloudWatch subscription filter setup
│   ├── table-schema.md            — DynamoDB table schemas
│   └── requirements.txt
│
├── Leg2/                          — AI Reasoning & Validation (Poorvi)
│   ├── Program.cs                 — Function class with FunctionHandler, triggered by DynamoDB Stream
│   └── SentinelLearning.csproj    — .NET 8 Lambda project file
│
├── Api/
│   └── ProActivApi/
│       ├── Program.cs             — API Lambda, reads IncidentRecords for the dashboard
│       └── ProActivApi.csproj     — .NET 8 Lambda project file
│
├── cloudformation.yaml            — Infrastructure as code for all three Lambdas, IAM role,
│                                     subscription filters, DynamoDB Stream trigger, and API Gateway
├── dashboard.html                 — ProActiv incident dashboard (fetches live data from the API Lambda)
└── README.md                      — This file
```

## How It Works

### Leg 1 — Log Detection (Mariam)
Individual CloudWatch subscription filters watch each monitored log group. When an error is detected (matching keywords like `ERROR`, `Exception`, `Failed`, `Timeout`), the Leg 1 Lambda:
1. Decodes the CloudWatch payload
2. Fetches surrounding log context (±30 seconds)
3. Filters out noise (health checks, pings, debug logs)
4. Writes the cleaned error and a structured Bedrock-ready payload to DynamoDB (`ProActiv-BedrockPayloads`)

### Leg 2 — AI Classification & Validation (Poorvi)
Triggered automatically by a DynamoDB Stream whenever Leg 1 writes a new record, this Lambda:
1. **Pre-filters** the log against known user journey keywords — logs that don't match any known journey are skipped before ever reaching Bedrock, saving API costs
2. **Classifies** the incident using Amazon Bedrock (Claude Haiku 4.5) — determining partner, user journey, error type, severity, root cause, and recommended fix
3. **Distinguishes real defects from expected system behavior** — for example, an account lockout after repeated failed login attempts is correctly classified as `expected_behavior` rather than a bug, and does not trigger an alert
4. **Validates** every field against an approved allowlist before saving — preventing hallucinated or incorrect AI output from reaching the database
5. **Saves** the classified incident to the `IncidentRecords` table
6. **Alerts** the engineering team via Gchat and email, but only for Critical or High severity incidents

### Dashboard API (Poorvi)
A separate, lightweight Lambda sits behind API Gateway and serves classified incident data from `IncidentRecords` as JSON, so the dashboard can display live results in the browser.

## User Journeys Covered

| Journey | Example Errors |
|---|---|
| Enrollment | Enrollment failed, Employer mapping missing |
| Login | Authentication failed, Invalid credentials |
| MFA | OTP failed, Verification timeout |
| Account Linking | External account not found |
| Transaction | Payment failed, Transfer failed |
| Add Instruments | Invalid bank account or routing number |
| Funds Not Available | Hours not synced, Pay rate missing |
| Payroll | Payroll sync failed, Pay period not configured |
| Webhook | Webhook timeout, Invalid HRIS 2.0 payload |
| Background Job | Scheduled job failure |

## Classification Schema

Each incident saved to `IncidentRecords` includes:
- `IncidentId` — unique identifier
- `Partner` — Paycor, UKG, or OnShift
- `UserJourney` — which business flow failed
- `ErrorType` — payload_issue, internal_api_failure, data_inconsistency, configuration_issue, or expected_behavior
- `Severity` — Critical, High, Medium, or Low
- `RootCause` — plain-English explanation of what went wrong
- `RecommendedFix` — actionable fix for an engineer (or a note that no fix is needed, for expected_behavior)
- `Status` — open or resolved
- `CreatedAt` — timestamp

## Alerting

Incidents classified as **Critical** or **High** severity automatically trigger:
- A **Google Chat** notification to the ProActiv Alerts space
- An **email** to `proactiv-alerts@mymonow.com`

Incidents classified as `expected_behavior` (e.g. account lockouts, rate limiting) are always Low severity and intentionally do not trigger alerts — this keeps the team from being paged for things that aren't actually broken, while still recording them in the dashboard for visibility.

## Tech Stack

- **Leg 1:** Python 3.11, AWS Lambda, boto3
- **Leg 2 & API:** C# / .NET 8, AWS Lambda, direct Amazon Bedrock integration
- **AI Model:** Claude Haiku 4.5 via Amazon Bedrock
- **Database:** AWS DynamoDB (with Streams for Leg 1 → Leg 2 triggering)
- **Infrastructure:** AWS CloudFormation
- **Alerting:** Google Chat webhook, Amazon SES
- **Dashboard:** HTML/CSS/JavaScript, served as a static file, fetching live data from an API Gateway endpoint

## Currently Monitored Log Groups

- `/payactiv/plug/stag`
- `/payactiv/authapi/qa`
- `/payactiv/authapi/stage`

Additional log groups can be evaluated for relevance and added as individual subscription filters in the CloudFormation template.

## Deployment

Infrastructure is defined in `cloudformation.yaml`, covering:
- All three Lambda functions (Leg 1, Leg 2, and the dashboard API)
- A shared IAM execution role with least-privilege permissions
- One CloudWatch subscription filter per monitored log group
- A DynamoDB Stream trigger connecting Leg 1's output to Leg 2's input
- An API Gateway HTTP API in front of the dashboard API Lambda

## Team

| Person | Responsibility |
|---|---|
| Waqas Ahmed | Project lead, architecture |
| Mariam Saeed | Leg 1 — Log detection & data pipeline |
| Poorvi Sharma | Leg 2 — AI reasoning, classification, validation, alerting, dashboard API |

## Status

Both legs are built and tested against real production staging logs. Leg 2 has correctly classified real bugs (e.g. a SQL column truncation error, an IAM permissions gap) as well as correctly identified expected system behavior (account lockouts) to avoid false alerts. Final infrastructure deployment is in progress — resolving a .NET runtime version mismatch and a Lambda handler configuration issue found during initial deployment.

## What's Next

- Expand log group coverage — evaluate additional log groups for relevance using the same keyword-matching approach used in the pre-filter
- Incident tracking — log classified incidents somewhere the team can track resolution over time, since there is currently no dedicated engineering ticketing system
- Deduplication and feedback — group related incidents from the same root cause, and let engineers confirm or correct classifications to improve accuracy over time