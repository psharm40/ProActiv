using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using Amazon.BedrockRuntime;
using Amazon.BedrockRuntime.Model;
using Amazon.SimpleEmail;
using Amazon.SimpleEmail.Model;
using System.Text.Json;
using System.Net.Http;
using System.Text;

// ── SETUP ──
var dbClient = new AmazonDynamoDBClient(Amazon.RegionEndpoint.USEast1);
var bedrockClient = new AmazonBedrockRuntimeClient(Amazon.RegionEndpoint.USEast1);
var httpClient = new HttpClient();

// ── GCHAT WEBHOOK ──
const string GCHAT_WEBHOOK = "https://chat.googleapis.com/v1/spaces/AAQAdrG3qdA/messages?key=AIzaSyDdI0hCZtE6vySjMm-WEfRq3CPzqKqqsHI&token=nu_ClKci8o5QnLhjpxZjsz8kFnMT7ppyIsycdc2AIgw";

// ── ALERT EMAIL ──
const string ALERT_TO_EMAIL = "proactiv-alerts@mymonow.com";
const string ALERT_FROM_EMAIL = "proactiv-alerts@mymonow.com";

// ── PRE-FILTER KEYWORD MAP ──
var journeyKeywords = new Dictionary<string, string[]>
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

Console.WriteLine("=== Self-Healing AI Agent — Leg 2 ===");
Console.WriteLine("Scanning ProActiv-BedrockPayloads for unprocessed records...\n");

// ── SCAN ProActiv-BedrockPayloads FOR UNPROCESSED RECORDS ──
var scanRequest = new ScanRequest
{
    TableName = "ProActiv-BedrockPayloads",
    FilterExpression = "attribute_not_exists(#p) OR #p = :unprocessed",
    ExpressionAttributeNames = new Dictionary<string, string>
    {
        { "#p", "processed" }
    },
    ExpressionAttributeValues = new Dictionary<string, AttributeValue>
    {
        { ":unprocessed", new AttributeValue { S = "false" } }
    }
};

ScanResponse scanResponse;
try
{
    scanResponse = await dbClient.ScanAsync(scanRequest);
}
catch (Exception ex)
{
    Console.WriteLine($"[ERROR] Could not scan ProActiv-BedrockPayloads: {ex.Message}");
    return;
}

if (scanResponse.Items.Count == 0)
{
    Console.WriteLine("No unprocessed records found. Exiting.");
    return;
}

Console.WriteLine($"Found {scanResponse.Items.Count} unprocessed record(s). Processing...\n");

// ── PROCESS EACH RECORD ──
foreach (var item in scanResponse.Items)
{
    var recordId = item.ContainsKey("id") ? item["id"].S : "unknown";
    Console.WriteLine($"==================================================");
    Console.WriteLine($"Processing record: {recordId}");
    Console.WriteLine($"==================================================");

    if (!item.ContainsKey("payload"))
    {
        Console.WriteLine($"[SKIPPED] Record {recordId} has no payload field.");
        continue;
    }

    string payloadJson = item["payload"].S;
    JsonDocument payloadDoc;
    try
    {
        payloadDoc = JsonDocument.Parse(payloadJson);
    }
    catch (Exception ex)
    {
        Console.WriteLine($"[SKIPPED] Could not parse payload for record {recordId}: {ex.Message}");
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

    Console.WriteLine($"Error message: {errorMessage[..Math.Min(100, errorMessage.Length)]}...");

    var result = await ClassifyAndSave(fullLog, dbClient, bedrockClient, journeyKeywords, httpClient);

    if (result != null)
    {
        Console.WriteLine($"\n=== Classification Complete ===");
        Console.WriteLine($"IncidentId:      {result["IncidentId"]}");
        Console.WriteLine($"Partner:         {result["Partner"]}");
        Console.WriteLine($"UserJourney:     {result["UserJourney"]}");
        Console.WriteLine($"ErrorType:       {result["ErrorType"]}");
        Console.WriteLine($"Severity:        {result["Severity"]}");
        Console.WriteLine($"RootCause:       {result["RootCause"]}");
        Console.WriteLine($"RecommendedFix:  {result["RecommendedFix"]}");
        Console.WriteLine($"Status:          {result["Status"]}");

        // ── MARK RECORD AS PROCESSED ──
        await dbClient.UpdateItemAsync(new UpdateItemRequest
        {
            TableName = "ProActiv-BedrockPayloads",
            Key = new Dictionary<string, AttributeValue>
            {
                { "id", new AttributeValue { S = recordId } }
            },
            UpdateExpression = "SET #p = :processed, processedAt = :time",
            ExpressionAttributeNames = new Dictionary<string, string>
            {
                { "#p", "processed" }
            },
            ExpressionAttributeValues = new Dictionary<string, AttributeValue>
            {
                { ":processed", new AttributeValue { S = "true" } },
                { ":time",      new AttributeValue { S = DateTime.UtcNow.ToString("o") } }
            }
        });
        Console.WriteLine($"Record {recordId} marked as processed.");
    }
    else
    {
        Console.WriteLine($"\n[FAILED] Record {recordId} could not be classified or saved.");
    }
}

Console.WriteLine("\n=== All records processed. Done. ===");

// ── CORE FUNCTION ──
async Task<Dictionary<string, string>?> ClassifyAndSave(
    string logText,
    AmazonDynamoDBClient db,
    AmazonBedrockRuntimeClient bedrock,
    Dictionary<string, string[]> keywords,
    HttpClient http)
{
    Console.WriteLine("\n=== Incoming Log ===");
    Console.WriteLine(logText[..Math.Min(200, logText.Length)] + "...");

    // ── PRE-FILTER STEP ──
    var matchedJourney = keywords
        .FirstOrDefault(kvp => kvp.Value
            .Any(keyword => logText.Contains(keyword, StringComparison.OrdinalIgnoreCase)));

    if (matchedJourney.Key == null)
    {
        Console.WriteLine("\n[PRE-FILTER] Log does not match any known user journey — skipping.");
        Console.WriteLine("[PRE-FILTER] This is likely an infrastructure or system-level error.");
        return null;
    }

    Console.WriteLine($"\n[PRE-FILTER] Matched user journey: {matchedJourney.Key} — proceeding to classification.");

    var incidentId = $"INC-{Guid.NewGuid().ToString()[..8].ToUpper()}";
    var createdAt = DateTime.UtcNow.ToString("o");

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

    Console.WriteLine("\n=== Sending to Bedrock (Claude Haiku 4.5)... ===");

    var requestBody = JsonSerializer.Serialize(new
    {
        anthropic_version = "bedrock-2023-05-31",
        max_tokens = 1000,
        messages = new[]
        {
            new { role = "user", content = prompt }
        }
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
        var bedrockResponse = await bedrock.InvokeModelAsync(bedrockRequest);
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
        Console.WriteLine($"[ERROR] Bedrock call failed: {ex.Message}");
        return null;
    }

    rawJson = rawJson.Replace("```json", "").Replace("```", "").Trim();
    if (!rawJson.EndsWith("}"))
        rawJson = rawJson + "}";

    Console.WriteLine("\n=== AI Raw Response ===");
    Console.WriteLine(rawJson);

    // ── PARSE JSON ──
    JsonDocument doc;
    try
    {
        doc = JsonDocument.Parse(rawJson);
    }
    catch (Exception ex)
    {
        Console.WriteLine($"[ERROR] Could not parse JSON: {ex.Message}");
        return null;
    }

    var root = doc.RootElement;
    string GetField(string key) =>
        root.TryGetProperty(key, out var val) ? val.GetString() ?? "" : "";

    // ── VALIDATION LAYER ──
    var validPartners   = new[] { "Paycor", "UKG", "OnShift" };
    var validJourneys   = new[] { "Enrollment", "Login", "MFA", "AccountLinking", "Transaction", "AddInstruments", "FundsNotAvailable", "Payroll", "Webhook", "BackgroundJob" };
    var validErrorTypes = new[] { "payload_issue", "internal_api_failure", "data_inconsistency", "configuration_issue", "expected_behavior" };
    var validSeverities = new[] { "Critical", "High", "Medium", "Low" };

    var partner   = GetField("Partner");
    var journey   = GetField("UserJourney");
    var errorType = GetField("ErrorType");
    var severity  = GetField("Severity");

    var validationPassed = true;

    if (!validPartners.Contains(partner))
    {
        Console.WriteLine($"[VALIDATION FAILED] Invalid Partner: '{partner}'");
        validationPassed = false;
    }
    if (!validJourneys.Contains(journey))
    {
        Console.WriteLine($"[VALIDATION FAILED] Invalid UserJourney: '{journey}'");
        validationPassed = false;
    }
    if (!validErrorTypes.Contains(errorType))
    {
        Console.WriteLine($"[VALIDATION FAILED] Invalid ErrorType: '{errorType}'");
        validationPassed = false;
    }
    if (!validSeverities.Contains(severity))
    {
        Console.WriteLine($"[VALIDATION FAILED] Invalid Severity: '{severity}'");
        validationPassed = false;
    }

    if (!validationPassed)
    {
        Console.WriteLine("[SKIPPED] Log failed validation and was not saved.");
        return null;
    }

    // ── SAVE TO DYNAMODB ──
    var record = new Dictionary<string, string>
    {
        { "IncidentId",     GetField("IncidentId") },
        { "Partner",        partner },
        { "UserJourney",    journey },
        { "ErrorType",      errorType },
        { "Severity",       severity },
        { "RootCause",      GetField("RootCause") },
        { "RecommendedFix", GetField("RecommendedFix") },
        { "Status",         "open" },
        { "CreatedAt",      DateTime.UtcNow.ToString("o") }
    };

    Console.WriteLine($"\n=== Saving {record["IncidentId"]} to DynamoDB... ===");

    await db.PutItemAsync(new PutItemRequest
    {
        TableName = "IncidentRecords",
        Item = record.ToDictionary(
            kvp => kvp.Key,
            kvp => new AttributeValue { S = kvp.Value }
        )
    });

    Console.WriteLine("Saved.");

    // ── ALERTING — notify on Critical or High severity only (expected_behavior is always Low, so it never alerts) ──
    if (severity == "Critical" || severity == "High")
    {
        Console.WriteLine($"\n=== Sending alerts for {severity} severity incident... ===");
        await SendGchatAlert(record, http);
        await SendEmailAlert(record);
    }
    else
    {
        Console.WriteLine($"\n[NO ALERT] Severity is {severity} — no alert sent.");
    }

    return record;
}

// ── GCHAT ALERT ──
async Task SendGchatAlert(Dictionary<string, string> record, HttpClient http)
{
    var severityEmoji = record["Severity"] == "Critical" ? "🔴" : "🟠";
    var message = new
    {
        text = $"{severityEmoji} *ProActiv Alert — {record["Severity"]} Incident Detected*\n\n" +
               $"*Incident ID:* {record["IncidentId"]}\n" +
               $"*Partner:* {record["Partner"]}\n" +
               $"*Journey:* {record["UserJourney"]}\n" +
               $"*Error Type:* {record["ErrorType"]}\n" +
               $"*Root Cause:* {record["RootCause"]}\n" +
               $"*Recommended Fix:* {record["RecommendedFix"]}\n" +
               $"*Time:* {record["CreatedAt"]}\n\n" +
               $"Please review the ProActiv dashboard for full details."
    };

    try
    {
        var content = new StringContent(
            JsonSerializer.Serialize(message),
            Encoding.UTF8,
            "application/json"
        );
        var response = await http.PostAsync(GCHAT_WEBHOOK, content);
        if (response.IsSuccessStatusCode)
            Console.WriteLine("[ALERT] Gchat notification sent successfully.");
        else
            Console.WriteLine($"[ALERT WARNING] Gchat notification failed: {response.StatusCode}");
    }
    catch (Exception ex)
    {
        Console.WriteLine($"[ALERT WARNING] Could not send Gchat notification: {ex.Message}");
    }
}

// ── EMAIL ALERT ──
async Task SendEmailAlert(Dictionary<string, string> record)
{
    var sesClient = new AmazonSimpleEmailServiceClient(Amazon.RegionEndpoint.USEast1);
    var severityLabel = record["Severity"] == "Critical" ? "🔴 CRITICAL" : "🟠 HIGH";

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
            Destination = new Destination
            {
                ToAddresses = new List<string> { ALERT_TO_EMAIL }
            },
            Message = new Amazon.SimpleEmail.Model.Message
            {
                Subject = new Amazon.SimpleEmail.Model.Content { Data = subject },
                Body = new Amazon.SimpleEmail.Model.Body
                {
                    Text = new Amazon.SimpleEmail.Model.Content { Data = body }
                }
            }
        };

        await sesClient.SendEmailAsync(request);
        Console.WriteLine($"[ALERT] Email sent to {ALERT_TO_EMAIL}");
    }
    catch (Exception ex)
    {
        Console.WriteLine($"[ALERT WARNING] Could not send email: {ex.Message}");
    }
}