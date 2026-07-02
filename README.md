# Self-Healing AI Agent — Leg 2: AI Reasoning & Validation

## Overview
This project is part of a self-healing AI observability system built at Payactiv. It automatically classifies errors occurring in external partner user journeys (Paycor, UKG Pro, OnShift) using Amazon Bedrock (Claude Haiku 4.5) and saves structured incident records to AWS DynamoDB for display on a real-time dashboard.

## Project Context
Payactiv provides embedded financial wellness services inside partner applications. When errors occur in these embedded flows, engineers currently have to manually dig through AWS CloudWatch logs to identify the root cause. This system automates that process.

The project is split into two legs:
- **Leg 1 (Mariam):** CloudWatch subscription filter + Lambda function that detects errors in real time and passes them to Leg 2
- **Leg 2 (Poorvi — this repo):** AI reasoning and validation layer that classifies the error, validates the output, and saves the incident record to DynamoDB

## What This Code Does
1. **Pre-filter** — checks the incoming log against known user journey keywords before calling Bedrock. Infrastructure or system-level errors that don't match any known journey are skipped, saving API costs.
2. **AI Classification** — sends the log to Claude Haiku 4.5 via Amazon Bedrock with a structured prompt that classifies the incident by partner, user journey, error type, root cause, and recommended fix.
3. **Validation Layer** — checks every AI response against an allowlist of valid values before saving. Prevents hallucinated or incorrect classifications from reaching DynamoDB.
4. **DynamoDB Storage** — saves validated incident records to the `IncidentRecords` table in AWS DynamoDB (`us-east-1`).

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
Each incident is saved to DynamoDB with these fields:
- `IncidentId` — unique identifier
- `Partner` — Paycor, UKG, or OnShift
- `UserJourney` — which business flow failed
- `ErrorType` — payload_issue, internal_api_failure, data_inconsistency, or configuration_issue
- `RootCause` — plain-English explanation of what went wrong
- `RecommendedFix` — actionable fix for an engineer
- `Status` — open or resolved
- `CreatedAt` — timestamp

## Tech Stack
- **Language:** C# / .NET
- **AI Model:** Claude Haiku 4.5 via Amazon Bedrock
- **Database:** AWS DynamoDB
- **Agent Framework:** Semantic Kernel (.NET)
- **Log Source:** AWS CloudWatch (`/payactiv/plug/stag`)

## How to Run Locally
1. Configure AWS credentials:
```bash
aws configure
```
2. Set the incoming log in `Program.cs` under `var incomingLog`
3. Run the project:
```bash
dotnet run
```

## Integration Point
The `ClassifyAndSave()` function is the integration point for Leg 1. Mariam's Lambda function will pass a single log string to this function, which handles everything from pre-filtering through to DynamoDB storage.

## Environment
- AWS Region: `us-east-1`
- Bedrock Model: `us.anthropic.claude-haiku-4-5-20251001-v1:0`
- DynamoDB Table: `IncidentRecords`