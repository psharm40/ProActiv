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
/// writes a new raw error record to ProActiv-BedrockPayloads.
///
/// Pipeline for each incoming record:
///   1a. Error indicator check — skip logs with no error signals
///   1b. Journey keyword check — skip logs that don't match known user journeys
///   2.  Classify     — send the log to Claude Haiku via Amazon Bedrock
///   3.  Validate     — reject any AI output that doesn't match approved value sets
///   4.  Deduplicate  — skip if same partner/journey/errorType was created within the last hour
///   5.  Save         — write the classified incident to IncidentRecords
///   6.  Alert        — notify the team via Gchat and email for Critical/High severity only
///
/// NOTE ON FIELD OWNERSHIP:
/// This Lambda (the LLM path) owns: WhatsHappening, RootCause, DiagnosisConfidence,
/// RecommendedFix, Partner, UserJourney, ErrorType, Severity.
/// It initializes — but never writes to again — the engineer-owned fields:
/// Status, EngineeringNotes, AssignedTo, ResolvedAt, ClassificationFeedback,
/// ClassificationFeedbackAt. Those are only ever updated
/// by a human via the API Lambda (Api/ProActivApi/Program.cs), since Leg 2 only
/// runs once, on INSERT, and never re-fires for an existing record.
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

    // Email alert recipient/sender — under the verified mymonow.com SES domain.
    private const string ALERT_TO_EMAIL = "proactiv-alerts@mymonow.com";
    private const string ALERT_FROM_EMAIL = "proactiv-alerts@mymonow.com";

    // Shown when the LLM cannot pinpoint a cause from the log — kept as a constant
    // so the dashboard/API can reliably detect this state if needed later.
    private const string NO_ROOT_CAUSE_TEXT = "No specific root cause identified — see \"What's happening\"";

    /// <summary>
    /// Error-level indicators checked before journey keywords.
    /// Prevents unnecessary Bedrock API calls on healthy INFO-level logs.
    /// </summary>
    private static readonly string[] ErrorIndicators = new[]
    {
        "ERROR", "Exception", "Failed", "Timeout", "500", "400",
        "locked", "denied", "unauthorized", "NullReference", "StackTrace"
    };

    /// <summary>
    /// Pre-filter keyword map (second-stage check).
    /// After confirming error indicators, checks for known user journey keywords.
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
    /// Entry point invoked by AWS Lambda via the DynamoDB Stream on ProActiv-BedrockPayloads.
    /// </summary>
    public async Task FunctionHandler(DynamoDBEvent dynamoEvent, ILambdaContext context)
    {
        context.Logger.LogInformation("=== Self-Healing AI Agent — Leg 2 ===");
        context.Logger.LogInformation($"Processing {dynamoEvent.Records.Count} record(s) from DynamoDB Stream...");

        foreach (var record in dynamoEvent.Records)
        {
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

            // Extract CorrelationId directly from the log text.
            // Log format: timestamp|environment|CorrelationId|otherGUID||level|service|message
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
            catch { }

            // AffectedUserId requires a CloudWatch lookup by CorrelationId — not yet implemented.
            // Engineers can use the CorrelationId to trace related logs manually.
            string affectedUserId = "";

            context.Logger.LogInformation($"Error message preview: {errorMessage[..Math.Min(100, errorMessage.Length)]}");
            if (!string.IsNullOrEmpty(correlationId))
                context.Logger.LogInformation($"CorrelationId: {correlationId}");

            var result = await ClassifyAndSave(fullLog, correlationId, affectedUserId, context);

            if (result != null)
            {
                context.Logger.LogInformation($"Classified: {result["IncidentId"]} | {result["Partner"]} | {result["UserJourney"]} | {result["ErrorType"]} | {result["Severity"]} | {result["DiagnosisConfidence"]}");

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
                context.Logger.LogWarning($"Record {recordId} could not be classified, was filtered out, deduplicated, or failed validation.");
            }
        }

        context.Logger.LogInformation("=== All records processed. Done. ===");
    }

    /// <summary>
    /// Full classification pipeline: pre-filter → classify → validate → dedup → save → alert.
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
        - "data_inconsistency" — data exists in the system but is incomplete, missing, or mismatched
        - "configuration_issue" — a system setting or configuration is missing or incorrect
        - "expected_behavior" — the system correctly enforcing a security or business rule, not a defect

        IMPORTANT — Distinguish real bugs from expected system behavior:
        Some "errors" are not bugs — they are the system correctly enforcing security or business rules.
        Examples: account lockouts after repeated failed login attempts ("User is locked", "failedLoginAttempts"),
        rate limiting, expired sessions, or intentional validation rejections.
        If the log describes expected behavior:
        - Set ErrorType to "expected_behavior"
        - Set Severity to "Low"
        - RecommendedFix should state no code change is needed

        Severity (how critical is this incident):
        - "Critical" — directly impacts user funds, payments, or transactions failing
        - "High" — enrollment, account linking, or authentication failures blocking users
        - "Medium" — MFA timeouts, webhook failures, background job failures
        - "Low" — minor configuration warnings, non-blocking issues, or expected behavior

        WhatsHappening vs RootCause — these are DIFFERENT fields and must not be conflated:
        - "WhatsHappening" is ALWAYS populated. It is a plain-language description of what was
          OBSERVED in the log — the symptom, not a diagnosis. Write only what the log actually shows.
        - "RootCause" is a diagnosis. Only populate it with an actual cause if the log gives you
          enough to genuinely pinpoint one (a specific error code, exception type, named missing
          field, or a known Payactiv failure pattern from the context below). If the log is a
          generic/opaque failure with no such detail, do NOT guess or restate the symptom as if it
          were a cause — instead set RootCause to exactly this string:
          "No specific root cause identified — see \"What's happening\""

        DiagnosisConfidence — how certain you are that RootCause is an actual diagnosis, not a guess:
        - "confirmed" — the log contains a specific error code, exception type, or named field that
          pinpoints the cause with high certainty
        - "likely" — the log points strongly toward a known failure pattern (see Payactiv context
          below) but lacks a specific code/detail to fully confirm it
        - "insufficient_data" — the log only shows a generic/opaque failure (e.g. "failed to
          complete", no response code, no exception detail) with no way to determine why.
          When this is the case, RootCause MUST be the exact "No specific root cause identified"
          string above — never a restated symptom dressed up as a cause.

        PAYACTIV-SPECIFIC CONTEXT — use this knowledge to give targeted, specific diagnoses and fixes:

        Infrastructure:
        - IAM role 'EC2InstanceWatcher' (assumed-role/EC2InstanceWatcher) runs on EC2 instances
        - AWS Secrets Manager stores API credentials. Known secret: 'Staging/Mymo/PlugAPIundo'
        - SQL Server at 54.162.1.143, Microsoft SQL Server 15.00.2000
        - Staging API endpoint: stag-plug.mymonow.com
        - Auth API QA endpoint: authapiqa.mymonow.com

        Known services and their common failure patterns:
        - HRISService.HRISClientConfiguration calls AWSSecretManager.GetAWSSecret to fetch credentials. When it fails, it's almost always because EC2InstanceWatcher lacks secretsmanager:GetSecretValue on a specific secret. The fix is to add that permission to the role policy scoped to the exact secret ARN: arn:aws:secretsmanager:us-east-1:153132497599:secret:[secret-name]
        - UserService.SaveDeviceInfo calls stored procedure 'users.SaveClientMachineInfoWithUADId'. SQL error 8152 (String or binary data would be truncated) at line 100 means a column in the ClientMachine table is too narrow. The fix is ALTER TABLE to widen the specific column.
        - TransactionService processes payments via PerceptClient. ResponseCode 3 means downstream bank transfer was rejected. Endpoint: /api/Transactions/History. If PerceptClient returns a generic failure with NO response code or detail, that is insufficient_data — do not guess why the transfer failed.
        - EnrollmentService / EnrollmentServiceV2.CreateUserV2 handles enrollment. Endpoint: /api/Enrollments/Create. Uses PerceptRepository.GetEmployeeByParams for employee lookup. EnrollmentFailureReason 'UserNotFound' means the employee was not found in the partner's HRIS system.
        - InstrumentService serves /api/Instruments/InstrumentsAndTypes/Get for bank accounts and cards
        - AuthService handles login at /api/Auth/token/create. HTTP 500 with 'User is locked' and 'failedLoginAttempts' is expected_behavior — account lockout, not a bug.

        CloudWatch log format: timestamp|environment|CorrelationId|otherGUID||level|service|message

        Examples of the WhatsHappening / RootCause / DiagnosisConfidence split:

        Example A — confirmed:
          Log shows: AWSSecretManager.GetAWSSecret threw AccessDeniedException for secret Staging/Mymo/PlugAPIundo
          WhatsHappening: "HRISService failed to fetch API credentials — AWSSecretManager.GetAWSSecret threw AccessDeniedException."
          RootCause: "EC2InstanceWatcher role is missing secretsmanager:GetSecretValue on Staging/Mymo/PlugAPIundo, preventing HRISService from fetching API credentials."
          DiagnosisConfidence: "confirmed"

        Example B — likely:
          Log shows: PerceptClient.ProcessTransaction returned ResponseCode 3
          WhatsHappening: "TransactionService's call to PerceptClient.ProcessTransaction failed with ResponseCode 3."
          RootCause: "ResponseCode 3 indicates the downstream bank rejected the transfer, consistent with an issue on the receiving bank/card side rather than Payactiv's system."
          DiagnosisConfidence: "likely"

        Example C — insufficient_data (matches the case that must NOT be treated as diagnosed):
          Log shows: PerceptClient.ProcessTransaction failed to complete the bank transfer, generic failure, no code
          WhatsHappening: "TransactionService's call to PerceptClient.ProcessTransaction failed to complete the bank transfer; the log does not include a response code or exception detail."
          RootCause: "No specific root cause identified — see \"What's happening\""
          DiagnosisConfidence: "insufficient_data"
          RecommendedFix: "Check Percept's own service logs for the correlating request around this timestamp, and add response-code/error-detail logging to PerceptClient's failure handler so future occurrences are diagnosable from this log alone."

        When writing RecommendedFix:
        - If DiagnosisConfidence is "confirmed" or "likely", give the specific action:
          - GOOD: "Run: aws iam put-role-policy to add secretsmanager:GetSecretValue for arn:aws:secretsmanager:us-east-1:153132497599:secret:Staging/Mymo/PlugAPIundo to the EC2InstanceWatcher role"
          - GOOD: "Run: ALTER TABLE ClientMachine ALTER COLUMN ClientIP NVARCHAR(500) on SQL Server 54.162.1.143 to accommodate the longer concatenated IP values"
        - If DiagnosisConfidence is "insufficient_data", RecommendedFix should say exactly what
          additional information is needed and where to find it (not a fabricated fix for an unknown cause).

        OUTPUT FIELDS:
        - IncidentId: use exactly "{incidentId}"
        - Partner: MUST be exactly one of: Paycor, UKG, OnShift
        - UserJourney: MUST be exactly one of the UserJourney values above
        - ErrorType: MUST be exactly one of the ErrorType values above
        - Severity: MUST be exactly one of: Critical, High, Medium, Low
        - WhatsHappening: one or two sentences, always populated, describing only the observed symptom
        - RootCause: the diagnosis if confirmed/likely, otherwise exactly the "No specific root cause identified" string
        - DiagnosisConfidence: MUST be exactly one of: confirmed, likely, insufficient_data
        - RecommendedFix: the specific action if a cause is known, or what data is needed if not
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

        // Retry transient Bedrock failures with bounded exponential backoff.
        // A fresh request/body stream is created for each attempt because the stream
        // is consumed by InvokeModelAsync.
        const int maxBedrockAttempts = 3;
        string? rawJson = null;

        for (var attempt = 1; attempt <= maxBedrockAttempts; attempt++)
        {
            try
            {
                var bedrockRequest = new InvokeModelRequest
                {
                    ModelId = "us.anthropic.claude-haiku-4-5-20251001-v1:0",
                    Body = new MemoryStream(System.Text.Encoding.UTF8.GetBytes(requestBody)),
                    ContentType = "application/json"
                };

                var bedrockResponse = await BedrockClient.InvokeModelAsync(bedrockRequest);
                var responseBody = await new StreamReader(bedrockResponse.Body).ReadToEndAsync();
                var responseDoc = JsonDocument.Parse(responseBody);
                rawJson = responseDoc.RootElement
                    .GetProperty("content")[0]
                    .GetProperty("text")
                    .GetString()!
                    .Trim();

                if (attempt > 1)
                    context.Logger.LogInformation($"Bedrock call succeeded on attempt {attempt}/{maxBedrockAttempts}.");

                break;
            }
            catch (Exception ex)
            {
                if (attempt == maxBedrockAttempts)
                {
                    context.Logger.LogError($"Bedrock call failed after {maxBedrockAttempts} attempts: {ex.Message}");
                    return null;
                }

                var delaySeconds = (int)Math.Pow(2, attempt - 1); // 1s, then 2s
                context.Logger.LogWarning(
                    $"Bedrock call attempt {attempt}/{maxBedrockAttempts} failed: {ex.Message}. Retrying in {delaySeconds}s...");
                await Task.Delay(TimeSpan.FromSeconds(delaySeconds));
            }
        }

        if (string.IsNullOrWhiteSpace(rawJson))
        {
            context.Logger.LogError("Bedrock returned no classification text after retries.");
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
        var validPartners            = new[] { "Paycor", "UKG", "OnShift" };
        var validJourneys            = new[] { "Enrollment", "Login", "MFA", "AccountLinking", "Transaction", "AddInstruments", "FundsNotAvailable", "Payroll", "Webhook", "BackgroundJob" };
        var validErrorTypes          = new[] { "payload_issue", "internal_api_failure", "data_inconsistency", "configuration_issue", "expected_behavior" };
        var validSeverities          = new[] { "Critical", "High", "Medium", "Low" };
        var validDiagnosisConfidence = new[] { "confirmed", "likely", "insufficient_data" };

        var partner              = GetField("Partner");
        var journey               = GetField("UserJourney");
        var errorType             = GetField("ErrorType");
        var severity               = GetField("Severity");
        var diagnosisConfidence   = GetField("DiagnosisConfidence");
        var rootCause              = GetField("RootCause");
        var whatsHappening        = GetField("WhatsHappening");

        var validationPassed = true;

        if (!validPartners.Contains(partner)) { context.Logger.LogWarning($"[VALIDATION FAILED] Invalid Partner: '{partner}'"); validationPassed = false; }
        if (!validJourneys.Contains(journey)) { context.Logger.LogWarning($"[VALIDATION FAILED] Invalid UserJourney: '{journey}'"); validationPassed = false; }
        if (!validErrorTypes.Contains(errorType)) { context.Logger.LogWarning($"[VALIDATION FAILED] Invalid ErrorType: '{errorType}'"); validationPassed = false; }
        if (!validSeverities.Contains(severity)) { context.Logger.LogWarning($"[VALIDATION FAILED] Invalid Severity: '{severity}'"); validationPassed = false; }
        if (!validDiagnosisConfidence.Contains(diagnosisConfidence)) { context.Logger.LogWarning($"[VALIDATION FAILED] Invalid DiagnosisConfidence: '{diagnosisConfidence}'"); validationPassed = false; }
        if (string.IsNullOrWhiteSpace(whatsHappening)) { context.Logger.LogWarning("[VALIDATION FAILED] WhatsHappening was empty."); validationPassed = false; }

        // Enforce the contract server-side too — don't just trust the model to have followed the
        // prompt. If it claims insufficient_data but still wrote a real-looking root cause, or
        // vice versa, normalize it rather than rejecting the whole incident.
        if (diagnosisConfidence == "insufficient_data" && rootCause != NO_ROOT_CAUSE_TEXT)
        {
            context.Logger.LogInformation("[NORMALIZE] DiagnosisConfidence was insufficient_data but RootCause was populated — overwriting RootCause with the standard 'not identified' text.");
            rootCause = NO_ROOT_CAUSE_TEXT;
        }
        if (string.IsNullOrWhiteSpace(rootCause))
        {
            rootCause = NO_ROOT_CAUSE_TEXT;
        }

        if (!validationPassed)
        {
            context.Logger.LogWarning("[SKIPPED] Log failed validation and was not saved.");
            return null;
        }

        // ── STEP 4: DEDUPLICATION CHECK ──
        // Simple fingerprint: same partner + journey + errorType within one hour = duplicate.
        // Different root causes sharing the same classification are treated as the same
        // underlying issue, since the fix is the same regardless of which user triggered it.
        var fingerprint = $"{partner}|{journey}|{errorType}";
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
        // Fields below are split by who owns them:
        //   LLM-owned (written here, never touched again by this Lambda after this point)
        //   Engineer-owned (initialized empty/default here; only ever changed via the API Lambda)
        var incidentRecord = new Dictionary<string, string>
        {
            // LLM-owned
            { "IncidentId",          GetField("IncidentId") },
            { "Fingerprint",         fingerprintHash },
            { "CorrelationId",       correlationId },
            { "AffectedUserId",      affectedUserId },
            { "Partner",             partner },
            { "UserJourney",         journey },
            { "ErrorType",           errorType },
            { "Severity",            severity },
            { "WhatsHappening",      whatsHappening },
            { "RootCause",           rootCause },
            { "DiagnosisConfidence", diagnosisConfidence },
            { "RecommendedFix",      GetField("RecommendedFix") },
            { "CreatedAt",           DateTime.UtcNow.ToString("o") },

            // Engineer-owned — initialized here, updated only via the API Lambda
            { "Status",              "open" },        // open | in_progress | resolved
            { "EngineeringNotes",       "[]" },       // JSON array of {timestamp, note}, engineer-authored
            { "AssignedTo",             "" },         // engineer's name, set when they pick up the call
            { "ResolvedAt",             "" },         // set by the API Lambda when Status -> resolved
            { "ClassificationFeedback", "" },         // "" | correct | incorrect — engineer-owned
            { "ClassificationFeedbackAt", "" }        // timestamp of latest classification feedback
        };

        context.Logger.LogInformation($"Saving {incidentRecord["IncidentId"]} to DynamoDB...");

        await DbClient.PutItemAsync(new PutItemRequest
        {
            TableName = "IncidentRecords",
            Item = incidentRecord.ToDictionary(kvp => kvp.Key, kvp => new AttributeValue { S = kvp.Value })
        });

        context.Logger.LogInformation("Saved successfully.");

        // ── STEP 6: ALERTING ──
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
                   $"*What's Happening:* {record["WhatsHappening"]}\n" +
                   $"*Root Cause ({record["DiagnosisConfidence"]}):* {record["RootCause"]}\n" +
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
    /// Sends a formatted incident summary email via Amazon SES.
    /// </summary>
    private async Task SendEmailAlert(Dictionary<string, string> record, ILambdaContext context)
    {
        var sesClient = new AmazonSimpleEmailServiceClient(Amazon.RegionEndpoint.USEast1);
        var severityLabel = record["Severity"] == "Critical" ? "🔴 CRITICAL" : "🟠 HIGH";
        var userLine = string.IsNullOrEmpty(record["AffectedUserId"])
            ? ""
            : $"        Affected User:    {record["AffectedUserId"]}\n";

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
        What's Happening:
        {record["WhatsHappening"]}

        Root Cause (confidence: {record["DiagnosisConfidence"]}):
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