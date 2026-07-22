# ProActiv — Self-Healing AI Agent

A self-healing AI observability system built at Payactiv that automatically detects, classifies, and alerts on errors occurring in embedded partner integrations — Paycor, UKG Pro, and OnShift.

## Overview

When errors occur in Payactiv's embedded partner flows (enrollment, login, transactions, and more), engineers currently have to manually dig through AWS CloudWatch logs to identify the root cause — a process that can take hours. ProActiv automates this entire process: from detecting the error, to classifying it with AI, to alerting the right people, all without human intervention.

## Architecture

```
CloudWatch Logs (payactiv/auth*, payactiv/plug*)
        ↓
Account-level Subscription Filter
        ↓
Leg 1 — Log Detection (Python Lambda)
        ↓
DynamoDB (ProActiv-BedrockPayloads)
        ↓
Leg 2 — AI Classification (C# Lambda)
        ↓
Amazon Bedrock (Claude Haiku 4.5)
        ↓
Validation Layer
        ↓
DynamoDB (IncidentRecords)
        ↓
Gchat + Email Alerts (Critical/High severity)  +  ProActiv Dashboard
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
│   ├── Program.cs                 — Main classification pipeline
│   ├── SentinelLearning.csproj    — .NET project file
│   └── README.md                  — Leg 2 specific documentation
│
├── cloudformation.yaml            — Infrastructure as code for both Lambdas
├── dashboard.html                 — ProActiv incident dashboard
└── README.md                      — This file
```

## How It Works

### Leg 1 — Log Detection (Mariam)
An account-level CloudWatch subscription filter monitors all log groups matching the `/payactiv/auth*` and `/payactiv/plug*` prefixes. When an error is detected (matching keywords like `ERROR`, `Exception`, `Failed`, `Timeout`), a Lambda function:
1. Decodes the CloudWatch payload
2. Fetches surrounding log context (±30 seconds)
3. Filters out noise (health checks, pings, debug logs)
4. Writes the cleaned error and a structured Bedrock-ready payload to DynamoDB

### Leg 2 — AI Classification & Validation (Poorvi)
Triggered by a DynamoDB Stream whenever Leg 1 writes a new record, this Lambda:
1. **Pre-filters** the log against known user journey keywords — logs that don't match any known journey are skipped before ever reaching Bedrock, saving API costs
2. **Classifies** the incident using Amazon Bedrock (Claude Haiku 4.5) — determining partner, user journey, error type, severity, root cause, and recommended fix
3. **Validates** every field against an approved allowlist before saving — preventing hallucinated or incorrect AI output from reaching the database
4. **Saves** the classified incident to the `IncidentRecords` table
5. **Alerts** the engineering team via Gchat and email for Critical or High severity incidents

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
- `ErrorType` — payload_issue, internal_api_failure, data_inconsistency, or configuration_issue
- `Severity` — Critical, High, Medium, or Low
- `RootCause` — plain-English explanation of what went wrong
- `RecommendedFix` — actionable fix for an engineer
- `Status` — open or resolved
- `CreatedAt` — timestamp

## Alerting

Incidents classified as **Critical** or **High** severity automatically trigger:
- A **Google Chat** notification to the engineering team space
- An **email** to `proactiv-alerts@payactiv.com`, a distribution list including the engineering team

This eliminates the need for engineers to manually check the dashboard — they're notified the moment something serious happens.

## Tech Stack

- **Leg 1:** Python, AWS Lambda, boto3
- **Leg 2:** C# / .NET 8, AWS Lambda, direct Amazon Bedrock integration
- **AI Model:** Claude Haiku 4.5 via Amazon Bedrock
- **Database:** AWS DynamoDB
- **Infrastructure:** AWS CloudFormation
- **Alerting:** Google Chat webhook, Amazon SES
- **Dashboard:** HTML/CSS/JavaScript

## Deployment

Infrastructure is defined in `cloudformation.yaml`, covering:
- Both Lambda functions (Leg 1 and Leg 2)
- A shared IAM execution role with least-privilege permissions
- An account-level CloudWatch subscription filter (covers all current and future log groups matching the monitored prefixes — no template changes needed to add new log groups)
- A DynamoDB Stream trigger connecting Leg 1's output to Leg 2's input

## Team

| Person | Responsibility |
|---|---|
| Waqas Ahmed | Project lead, architecture |
| Mariam Saeed | Leg 1 — Log detection & data pipeline |
| Poorvi Sharma | Leg 2 — AI reasoning, classification, validation, alerting |

## Status

Both legs are built and tested independently. Full end-to-end integration is pending final infrastructure deployment via the CloudFormation template.
