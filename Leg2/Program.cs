using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using Amazon.BedrockRuntime;
using Amazon.BedrockRuntime.Model;
using Amazon.SimpleEmail;
using Amazon.SimpleEmail.Model;
using Amazon.Lambda.Core;
using Amazon.Lambda.DynamoDBEvents;
using System.Text.Json;
using System.Net.Http;
using System.Text;

[assembly: LambdaSerializer(typeof(Amazon.Lambda.Serialization.SystemTextJson.DefaultLambdaJsonSerializer))]

namespace SentinelLearning;

/// <summary>
/// ProActiv — Leg 2: AI Reasoning &amp; Validation.
///
/// This Lambda is triggered automatically by a DynamoDB Stream whenever Leg 1
/// (Mariam's log detection Lambda) writes a new raw error record to
/// ProActiv-BedrockPayloads.
///
/// Pipeline for each incoming record:
///   1a. Error indicator check — skip logs with no error signals
///   1b. Journey keyword check — skip logs that don't match known user journeys
///   2.  Classify     — send the log to Claude Haiku via Amazon Bedrock for diagnosis
///   3.  Validate     — reject any AI output that doesn't match our approved value sets
///   4.  Deduplicate  — skip if an identical incident was already created within the last hour
///   5.  Save         — write the classified incident to IncidentRecords
///   6.  Alert        — notify the team via Gchat and email, but only for Critical/High severity
/// </summary>
public class Function
{
    private static readonly AmazonDynamoDBClient DbClient =
        new AmazonDynamoDBClient(Amazon.RegionEndpoint.USEast1);

    private static readonly AmazonBedrockRuntimeClient BedrockClient =
        new AmazonBedrockRuntimeClient(Amazon.RegionEndpoint.USEast1);

    private static readonly HttpClient HttpClient = new HttpClient();

    // Google Chat webhook for the ProActiv Alerts space.
    private const string GCHAT_WEBHOOK = "https://chat.googleapis.com/v1/spaces/AAQAdrG3qdA/messages?key=AIzaSyDdI0hCZtE6vySjMm-WEfRq3CPzqKqqsHI&token=nu_ClKci8o5QnLhjpxZjsz8kFnMT7ppyIsycdc2AIgw";

    // Email alert recipient/sender — a distribution list under the verified mymonow.com SES domain.
    private const string ALERT_TO_EMAIL = "proactiv-alerts@mymonow.com";
    private const string ALERT_FROM_EMAIL = "proactiv-alerts@mymonow.com";

    /// <summary>
    /// Error-level indicators checked before journey keywords.
    /// If a log contains none of these, it's likely a normal INFO-level request
    /// that happens to mention a journey keyword like "Login" — not an actual error.
    /// This first-stage check prevents unnecessary Bedrock API calls on healthy logs.
    /// </summary>
    private static readonly string[] ErrorIndicators = new[]
    {
        "ERROR", "Exception", "Failed", "Timeout", "500", "400",
        "locked", "denied", "unauthorized", "NullReference", "StackTrace"
    };

    /// <summary>
    /// Pre-filter keyword map (second-stage check).
    ///
    /// After confirming the log contains an error indicator, we check whether it
    /// also contains keywords associated with a known user journey. If it matches
    /// none — for example, a generic infrastructure error — it is skipped entirely.
    ///
    /// This two-stage approach keeps AI usage (and cost) scoped to logs that are
    /// both genuinely error-level AND relevant to a known partner integration flow.
    /// </summary>
    private static readonly Dictionary<string, string[]> JourneyKeywords = new()
    {
        { "Enrollment",        new[] { "EnrollmentService", "Enroll", "EmployerMapping", "employer mapping", "Enrollment failed" } },
        { "Login",             new[] { "AuthService", "Login", "Authentication", "Invalid credentials", "authentication failed" } },
        { "MFA",               new[] { "MFAService", "OTP", "VerifyOTP", "Verification timeout", "verification timeout" } },
        { "AccountLinking",    new[] { "AccountLinkingService", "LinkAccount", "External account not found", "account not found" } },
        { "Transaction",       new[] { "TransactionService", "Payment failed", "Transfer failed", "ProcessPayment" } },
        { "AddInstruments",    new[] { "InstrumentService", "BankAccount", "DebitCard", "routing number", "AddBankAccount" } },
        { "FundsNotAvailable", new[] { "FundsService", "Hours Not Synced", "PayRate", "Pay Rate", "Pay Period", "AvailableFunds" } },
        { "Payroll",           new[] { "PayrollService", "SyncPayroll", "Payroll sync", "PayPeriod" } },
        { "Webhook",           new[] { "WebhookService", "Webhook", "HRIS", "Census", "census", "webhook timeout", "webhook payload" } },
        { "BackgroundJob",     new[] { "JobService", "ScheduledJob", "Scheduled job", "DailyPayrollSync" } }
    };

    /// <summary>
    /// Entry point invoked by AWS Lambda when the DynamoDB Stream on
    /// ProActiv-BedrockPayloads receives a new record.
    ///
    /// A single invocation may contain a batch of records (see BatchSize in the
    /// CloudFormation EventSourceMapping), so we loop through and process each
    /// one independently — a failure on one record does not stop the others.
    /// </summary>
    public async Task FunctionHandler(DynamoDBEvent dynamoEvent, ILambdaContext context)
    {
        context.Logger.LogInformation("=== Self-Healing AI Agent — Leg 2 ===");
        context.Logger.LogInformation($"Processing {dynamoEvent.Records.Count} record(s) from DynamoDB Stream...");

        foreach (var record in dynamoEvent.Records)
        {
            // Only new inserts matter — Leg 1 doesn't update or delete existing records,
            // but we defend against it anyway in case that ever changes.
            if (record.EventName != "INSERT")
            {
                context.Logger.LogInformation($"Skipping {record.EventName} event — only processing INSERT events.");
                continue;
            }

            var newImage = record.Dynamodb.NewImage;

            if (!newImage.ContainsKey("id") || !newImage.ContainsKey("payload"))
            {
                context.Logger.LogInformation("Skipping record — missing id or payload field.");
                continue;
            }

            var recordId = newImage["id"].S;
            context.Logger.LogInformation($"Processing record: {recordId}");

            // Leg 1 stores its structured error data as a JSON string inside the
            // "payload" attribute. Unpack it here.
            string payloadJson = newImage["payload"].S;
            JsonDocument payloadDoc;
            try
            {
                payloadDoc = JsonDocument.Parse(payloadJson);
            }
            catch (Exception ex)
            {
                context.Logger.LogError($"Could not parse payload for record {recordId}: {ex.Message}");
                continue;
            }

            var payloadRoot = payloadDoc.RootElement;

            string errorMessage = "";
            if (payloadRoot.TryGetProperty("errorMessage", out var errorMsgEl))
                errorMessage = errorMsgEl.GetString() ?? "";

            // Leg 1 optionally attaches surrounding log lines (context before/after
            // the error) to help the AI reason about what led up to the failure.
            string contextLogs = "";
            if (payloadRoot.TryGetProperty("context", out var contextEl))
            {
                if (contextEl.TryGetProperty("surroundingLogs", out var surroundingEl))
                {
                    var logLines = new List<string>();
                    foreach (var logLine in surroundingEl.EnumerateArray())
                        logLines.Add(logLine.GetString() ?? "");
                    contextLogs = string.Join("\n", logLines);
                }
            }

            var fullLog = string.IsNullOrEmpty(contextLogs)
                ? errorMessage
                : $"{errorMessage}\n\nSurrounding context:\n{contextLogs}";

            // ── CORRELATION ID & AFFECTED USER ──
            // Leg 1 extracts the CorrelationId from the error log, queries CloudWatch
            // for related logs sharing that CorrelationId, and searches them for an
            // explicitly named user identifier (EmployeeID, UserID, etc.).
            // Leg 2 simply reads these fields and passes them through to the incident
            // record — no guessing, no inference, purely deterministic from the logs.
            // Extract CorrelationId directly from the log text.
            // Log format: timestamp|environment|CorrelationId|otherGUID||level|service|message
            // The CorrelationId is the third pipe-delimited field and follows a GUID pattern.
            string correlationId = "";
            try
            {
                var logParts = errorMessage.Split('|');
                if (logParts.Length > 2)
                {
                    var candidate = logParts[2].Trim();
                    if (Guid.TryParse(candidate, out _))
                        correlationId = candidate;
                }
            }
            catch { /* If parsing fails, leave correlationId empty */ }

            // AffectedUserId requires a CloudWatch lookup by CorrelationId — not yet implemented.
            // For now, engineers can use the CorrelationId to trace related logs manually.
            string affectedUserId = "";

            context.Logger.LogInformation($"Error message preview: {errorMessage[..Math.Min(100, errorMessage.Length)]}");
            if (!string.IsNullOrEmpty(correlationId))
                context.Logger.LogInformation($"CorrelationId: {correlationId}");
            if (!string.IsNullOrEmpty(affectedUserId))
                context.Logger.LogInformation($"AffectedUserId: {affectedUserId}");

            var result = await ClassifyAndSave(fullLog, correlationId, affectedUserId, context);

            if (result != null)
            {
                context.Logger.LogInformation($"Classified: {result["IncidentId"]} | {result["Partner"]} | {result["UserJourney"]} | {result["ErrorType"]} | {result["Severity"]}");

                // Mark the raw record as processed so a future re-run of this
                // Lambda (or a retry) doesn't classify the same error twice.
                await DbClient.UpdateItemAsync(new UpdateItemRequest
                {
                    TableName = "ProActiv-BedrockPayloads",
                    Key = new Dictionary<string, AttributeValue>
                    {
                        { "id", new AttributeValue { S = recordId } }
                    },
                    UpdateExpression = "SET #p = :processed, processedAt = :time",
                    ExpressionAttributeNames = new Dictionary<string, string> { { "#p", "processed" } },
                    ExpressionAttributeValues = new Dictionary<string, AttributeValue>
                    {
                        { ":processed", new AttributeValue { S = "true" } },
                        { ":time",      new AttributeValue { S = DateTime.UtcNow.ToString("o") } }
                    }
                });
                context.Logger.LogInformation($"Record {recordId} marked as processed.");
            }
            else
            {
                // Null means one of: pre-filter rejected it, Bedrock call failed,
                // JSON parsing failed, validation failed, or dedup caught it.
                // In all cases the raw record is intentionally left unprocessed
                // so it can be inspected or retried later.
                context.Logger.LogWarning($"Record {recordId} could not be classified, was filtered out, deduplicated, or failed validation.");
            }
        }

        context.Logger.LogInformation("=== All records processed. Done. ===");
    }

    /// <summary>
    /// Runs a single log through the full classification pipeline: pre-filter,
    /// Bedrock classification, validation, deduplication, and (if it passes)
    /// persistence and alerting.
    ///
    /// Returns the saved incident record, or null if the log was filtered out,
    /// failed to classify, was deduplicated, or failed validation.
    /// </summary>
    private async Task<Dictionary<string, string>?> ClassifyAndSave(
        string logText, string correlationId, string affectedUserId, ILambdaContext context)
    {
        // ── STEP 1A: ERROR INDICATOR CHECK ──
        var hasErrorSignal = ErrorIndicators.Any(indicator =>
            logText.Contains(indicator, StringComparison.OrdinalIgnoreCase));

        if (!hasErrorSignal)
        {
            context.Logger.LogInformation("[PRE-FILTER] Log contains no error indicators — skipping as likely normal activity.");
            return null;
        }

        // ── STEP 1B: JOURNEY KEYWORD CHECK ──
        var matchedJourney = JourneyKeywords
            .FirstOrDefault(kvp => kvp.Value.Any(keyword => logText.Contains(keyword, StringComparison.OrdinalIgnoreCase)));

        if (matchedJourney.Key == null)
        {
            context.Logger.LogInformation("[PRE-FILTER] Log does not match any known user journey — skipping.");
            return null;
        }

        context.Logger.LogInformation($"[PRE-FILTER] Matched error indicators + user journey: {matchedJourney.Key} — proceeding to classification.");

        var incidentId = $"INC-{Guid.NewGuid().ToString()[..8].ToUpper()}";
        var createdAt = DateTime.UtcNow.ToString("o");

        // ── STEP 2: PROMPT ──
        var prompt = $"""
        You are an AI incident classifier for a fintech platform called Payactiv.
        Payactiv provides embedded financial wellness services inside partner applications (Paycor, UKG, OnShift).
        Your job is to analyze CloudWatch error logs and classify each incident accurately.

        Return ONLY a valid raw JSON object. No explanation, no markdown, no code fences, no extra text.

        FIELD DEFINITIONS — read these carefully before classifying:

        Partner (who the affected employer uses as their HR platform):
        - "Paycor" — error involves Paycor employer or Paycor-specific payload/mapping
        - "UKG" — error involves UKG Pro embedded app or UKG-specific data
        - "OnShift" — error involves OnShift employee or OnShift-specific integration
        - If the partner cannot be determined from the log, default to "Paycor"

        UserJourney (which business flow failed):
        - "Enrollment" — employee failed to enroll or register (missing fields, mapping errors)
        - "Login" — authentication failed, invalid credentials, session issues
        - "MFA" — OTP failed, verification timeout, multi-factor auth issues
        - "AccountLinking" — external account not found, linking to partner system failed
        - "Transaction" — payment failed, transfer failed, insufficient funds
        - "AddInstruments" — adding bank account or debit card failed, invalid routing number
        - "FundsNotAvailable" — hours not synced, pay rate missing, pay period not set
        - "Payroll" — payroll sync failed, pay period configuration issues
        - "Webhook" — webhook timeout, invalid webhook payload, HRIS census issues
        - "BackgroundJob" — scheduled job failure, database timeout during job execution

        ErrorType (the technical root cause category):
        - "payload_issue" — a required field is missing, null, or incorrectly formatted in the request payload
        - "internal_api_failure" — an internal service, API, or database threw an exception or timed out
        - "data_inconsistency" — data exists in the system but is incomplete, missing, or mismatched (e.g. pay rate not set, account not found)
        - "configuration_issue" — a system setting or configuration is missing or incorrect (e.g. pay period not configured, employer mapping missing)
        - "expected_behavior" — the log describes the system correctly enforcing a security or business rule, not a defect (e.g. account lockout after repeated failed login attempts, rate limiting, expired sessions, intentional validation rejections). This is NOT a bug and does not need an engineering fix.

        IMPORTANT — Distinguish real bugs from expected system behavior:
        Some "errors" in the logs are not bugs — they are the system correctly enforcing security or business rules, working exactly as designed. Common examples: account lockouts after repeated failed login attempts (e.g. "User is locked", "failedLoginAttempts"), rate limiting, expired sessions, or intentional validation rejections.

        If the log describes expected security or business rule behavior rather than a defect:
        - Set ErrorType to "expected_behavior"
        - Set Severity to "Low"
        - RecommendedFix should clearly state that no code change is needed — this is intended system behavior, and the appropriate action is user-facing (e.g. "Direct the user to contact support to unlock their account" or "No action needed — system is working as designed")

        Severity (how critical is this incident to the business):
        - "Critical" — directly impacts user funds, payments, or transactions failing. Immediate action required.
        - "High" — enrollment, account linking, or authentication failures blocking users from accessing the platform.
        - "Medium" — MFA timeouts, webhook failures, background job failures. Important but not immediately blocking.
        - "Low" — minor configuration warnings, non-blocking validation issues, or expected system behavior with no immediate user impact requiring engineering action.

        OUTPUT FIELDS:
        - IncidentId: use exactly "{incidentId}"
        - Partner: MUST be exactly one of: Paycor, UKG, OnShift
        - UserJourney: MUST be exactly one of the UserJourney values above
        - ErrorType: MUST be exactly one of the ErrorType values above
        - Severity: MUST be exactly one of: Critical, High, Medium, Low
        - RootCause: one sentence explaining what went wrong in plain English
        - RecommendedFix: one sentence telling an engineer exactly what to check or fix (or stating no fix is needed if expected_behavior)
        - Status: always exactly "open"
        - CreatedAt: use exactly "{createdAt}"

        Log to analyze:
        {logText}
        """;

        context.Logger.LogInformation("Sending to Bedrock (Claude Haiku 4.5)...");

        var requestBody = JsonSerializer.Serialize(new
        {
            anthropic_version = "bedrock-2023-05-31",
            max_tokens = 1000,
            messages = new[] { new { role = "user", content = prompt } }
        });

        var bedrockRequest = new InvokeModelRequest
        {
            ModelId = "us.anthropic.claude-haiku-4-5-20251001-v1:0",
            Body = new MemoryStream(System.Text.Encoding.UTF8.GetBytes(requestBody)),
            ContentType = "application/json"
        };

        string rawJson;
        try
        {
            var bedrockResponse = await BedrockClient.InvokeModelAsync(bedrockRequest);
            var responseBody = await new StreamReader(bedrockResponse.Body).ReadToEndAsync();
            var responseDoc = JsonDocument.Parse(responseBody);
            rawJson = responseDoc.RootElement
                .GetProperty("content")[0]
                .GetProperty("text")
                .GetString()!
                .Trim();
        }
        catch (Exception ex)
        {
            context.Logger.LogError($"Bedrock call failed: {ex.Message}");
            return null;
        }

        rawJson = rawJson.Replace("```json", "").Replace("```", "").Trim();
        if (!rawJson.EndsWith("}"))
            rawJson = rawJson + "}";

        context.Logger.LogInformation($"AI Raw Response: {rawJson}");

        JsonDocument doc;
        try
        {
            doc = JsonDocument.Parse(rawJson);
        }
        catch (Exception ex)
        {
            context.Logger.LogError($"Could not parse JSON: {ex.Message}");
            return null;
        }

        var root = doc.RootElement;
        string GetField(string key) =>
            root.TryGetProperty(key, out var val) ? val.GetString() ?? "" : "";

        // ── STEP 3: VALIDATION LAYER ──
        var validPartners   = new[] { "Paycor", "UKG", "OnShift" };
        var validJourneys   = new[] { "Enrollment", "Login", "MFA", "AccountLinking", "Transaction", "AddInstruments", "FundsNotAvailable", "Payroll", "Webhook", "BackgroundJob" };
        var validErrorTypes = new[] { "payload_issue", "internal_api_failure", "data_inconsistency", "configuration_issue", "expected_behavior" };
        var validSeverities = new[] { "Critical", "High", "Medium", "Low" };

        var partner   = GetField("Partner");
        var journey   = GetField("UserJourney");
        var errorType = GetField("ErrorType");
        var severity  = GetField("Severity");

        var validationPassed = true;

        if (!validPartners.Contains(partner)) { context.Logger.LogWarning($"[VALIDATION FAILED] Invalid Partner: '{partner}'"); validationPassed = false; }
        if (!validJourneys.Contains(journey)) { context.Logger.LogWarning($"[VALIDATION FAILED] Invalid UserJourney: '{journey}'"); validationPassed = false; }
        if (!validErrorTypes.Contains(errorType)) { context.Logger.LogWarning($"[VALIDATION FAILED] Invalid ErrorType: '{errorType}'"); validationPassed = false; }
        if (!validSeverities.Contains(severity)) { context.Logger.LogWarning($"[VALIDATION FAILED] Invalid Severity: '{severity}'"); validationPassed = false; }

        if (!validationPassed)
        {
            context.Logger.LogWarning("[SKIPPED] Log failed validation and was not saved.");
            return null;
        }

        // ── STEP 4: DEDUPLICATION CHECK ──
        // Generate a fingerprint from the classification fields plus the first 200
        // characters of the raw log text. This catches repeated occurrences of the
        // exact same error while still allowing genuinely different errors that share
        // the same Partner/Journey/ErrorType to be saved separately.
        var fingerprint = $"{partner}|{journey}|{errorType}|{logText[..Math.Min(200, logText.Length)]}";
        var fingerprintHash = Convert.ToBase64String(
            System.Security.Cryptography.SHA256.HashData(
                Encoding.UTF8.GetBytes(fingerprint)))[..16];

        var oneHourAgo = DateTime.UtcNow.AddHours(-1).ToString("o");
        try
        {
            var recentScan = await DbClient.ScanAsync(new ScanRequest
            {
                TableName = "IncidentRecords",
                FilterExpression = "Fingerprint = :fp AND CreatedAt > :t",
                ExpressionAttributeValues = new Dictionary<string, AttributeValue>
                {
                    { ":fp", new AttributeValue { S = fingerprintHash } },
                    { ":t", new AttributeValue { S = oneHourAgo } }
                }
            });

            if (recentScan.Count > 0)
            {
                context.Logger.LogInformation($"[DEDUP] Skipping — identical incident (fingerprint: {fingerprintHash}) was already created within the last hour.");
                return null;
            }
        }
        catch (Exception ex)
        {
            context.Logger.LogWarning($"[DEDUP WARNING] Could not check for duplicates: {ex.Message} — proceeding with save.");
        }

        // ── STEP 5: SAVE ──
        // Include CorrelationId and AffectedUserId if provided by Leg 1.
        // These fields are pass-through — Leg 2 does not guess or infer them,
        // they come deterministically from the actual log data via Leg 1's
        // CorrelationId lookup.
        var incidentRecord = new Dictionary<string, string>
        {
            { "IncidentId",     GetField("IncidentId") },
            { "Fingerprint",    fingerprintHash },
            { "CorrelationId",  correlationId },
            { "AffectedUserId", affectedUserId },
            { "Partner",        partner },
            { "UserJourney",    journey },
            { "ErrorType",      errorType },
            { "Severity",       severity },
            { "RootCause",      GetField("RootCause") },
            { "RecommendedFix", GetField("RecommendedFix") },
            { "Status",         "open" },
            { "CreatedAt",      DateTime.UtcNow.ToString("o") }
        };

        context.Logger.LogInformation($"Saving {incidentRecord["IncidentId"]} to DynamoDB...");

        await DbClient.PutItemAsync(new PutItemRequest
        {
            TableName = "IncidentRecords",
            Item = incidentRecord.ToDictionary(kvp => kvp.Key, kvp => new AttributeValue { S = kvp.Value })
        });

        context.Logger.LogInformation("Saved successfully.");

        // ── STEP 6: ALERTING ──
        // Only Critical/High severity incidents page the team. Because
        // expected_behavior is always classified as Low severity, incidents
        // like account lockouts are recorded for visibility in the dashboard
        // but never fire a Gchat or email alert.
        if (severity == "Critical" || severity == "High")
        {
            context.Logger.LogInformation($"Sending alerts for {severity} severity incident...");
            await SendGchatAlert(incidentRecord, context);
            await SendEmailAlert(incidentRecord, context);
        }
        else
        {
            context.Logger.LogInformation($"[NO ALERT] Severity is {severity} — no alert sent.");
        }

        return incidentRecord;
    }

    /// <summary>
    /// Posts a formatted incident summary to the ProActiv Alerts Google Chat space.
    /// Now includes AffectedUserId if available.
    /// </summary>
    private async Task SendGchatAlert(Dictionary<string, string> record, ILambdaContext context)
    {
        var severityEmoji = record["Severity"] == "Critical" ? "🔴" : "🟠";
        var userLine = string.IsNullOrEmpty(record["AffectedUserId"])
            ? ""
            : $"*Affected User:* {record["AffectedUserId"]}\n";

        var message = new
        {
            text = $"{severityEmoji} *ProActiv Alert — {record["Severity"]} Incident Detected*\n\n" +
                   $"*Incident ID:* {record["IncidentId"]}\n" +
                   $"*Partner:* {record["Partner"]}\n" +
                   $"*Journey:* {record["UserJourney"]}\n" +
                   userLine +
                   $"*Error Type:* {record["ErrorType"]}\n" +
                   $"*Root Cause:* {record["RootCause"]}\n" +
                   $"*Recommended Fix:* {record["RecommendedFix"]}\n" +
                   $"*Time:* {record["CreatedAt"]}\n\n" +
                   $"Please review the ProActiv dashboard for full details."
        };

        try
        {
            var content = new StringContent(JsonSerializer.Serialize(message), Encoding.UTF8, "application/json");
            var response = await HttpClient.PostAsync(GCHAT_WEBHOOK, content);
            if (response.IsSuccessStatusCode)
                context.Logger.LogInformation("[ALERT] Gchat notification sent successfully.");
            else
                context.Logger.LogWarning($"[ALERT WARNING] Gchat notification failed: {response.StatusCode}");
        }
        catch (Exception ex)
        {
            context.Logger.LogWarning($"[ALERT WARNING] Could not send Gchat notification: {ex.Message}");
        }
    }

    /// <summary>
    /// Sends a formatted incident summary email via Amazon SES to the
    /// proactiv-alerts distribution list. Now includes AffectedUserId if available.
    /// </summary>
    private async Task SendEmailAlert(Dictionary<string, string> record, ILambdaContext context)
    {
        var sesClient = new AmazonSimpleEmailServiceClient(Amazon.RegionEndpoint.USEast1);
        var severityLabel = record["Severity"] == "Critical" ? "🔴 CRITICAL" : "🟠 HIGH";
        var userLine = string.IsNullOrEmpty(record["AffectedUserId"])
            ? ""
            : $"    Affected User:    {record["AffectedUserId"]}\n";

        var subject = $"[ProActiv Alert] {severityLabel} — {record["UserJourney"]} incident detected ({record["Partner"]})";

        var body = $"""
        ProActiv — Self-Healing AI Agent
        ─────────────────────────────────────

        A {record["Severity"]} severity incident has been detected and requires attention.

        Incident ID:       {record["IncidentId"]}
        Partner:           {record["Partner"]}
        User Journey:      {record["UserJourney"]}
        Error Type:        {record["ErrorType"]}
        Severity:          {record["Severity"]}
        Detected at:       {record["CreatedAt"]}
        {userLine}
        Root Cause:
        {record["RootCause"]}

        Recommended Fix:
        {record["RecommendedFix"]}

        ─────────────────────────────────────
        Please review the ProActiv dashboard for full details.
        """;

        try
        {
            var request = new SendEmailRequest
            {
                Source = ALERT_FROM_EMAIL,
                Destination = new Destination { ToAddresses = new List<string> { ALERT_TO_EMAIL } },
                Message = new Amazon.SimpleEmail.Model.Message
                {
                    Subject = new Amazon.SimpleEmail.Model.Content { Data = subject },
                    Body = new Amazon.SimpleEmail.Model.Body { Text = new Amazon.SimpleEmail.Model.Content { Data = body } }
                }
            };

            await sesClient.SendEmailAsync(request);
            context.Logger.LogInformation($"[ALERT] Email sent to {ALERT_TO_EMAIL}");
        }
        catch (Exception ex)
        {
            context.Logger.LogWarning($"[ALERT WARNING] Could not send email: {ex.Message}");
        }
    }
}