using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using Amazon.BedrockRuntime;
using Amazon.BedrockRuntime.Model;
using System.Text.Json;

// ── SETUP ──
var dbClient = new AmazonDynamoDBClient(Amazon.RegionEndpoint.USEast1);
var bedrockClient = new AmazonBedrockRuntimeClient(Amazon.RegionEndpoint.USEast1);

// ── PRE-FILTER KEYWORD MAP ──
// Maps each user journey to its keywords
// If a log matches none of these, it gets skipped before calling Bedrock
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

// ── SINGLE LOG INPUT ──
// In production this will be passed in by Mariam's Lambda function
var incomingLog = """
22:49:20.471|0439743b-0ac9-4361-a917-e09e1a9b54d2||ERROR|Error|Error System.InvalidOperationException: The constraint reference 'string' could not be resolved to a type. Register the constraint type with 'Microsoft.AspNetCore.Routing.RouteOptions.ConstraintMap'.
at Microsoft.AspNetCore.Routing.DefaultParameterPolicyFactory.Create(RoutePatternParameterPart parameter, String inlineText)
at Microsoft.AspNetCore.Routing.Matching.DfaMatcherBuilder.CreateCandidate(Endpoint endpoint, Int32 score)
at Microsoft.AspNetCore.Routing.Matching.DfaMatcherBuilder.Build()
""";

// ── CLASSIFY AND SAVE ──
var result = await ClassifyAndSave(incomingLog, dbClient, bedrockClient, journeyKeywords);

if (result != null)
{
    Console.WriteLine("\n=== Classification Complete ===");
    Console.WriteLine($"IncidentId:      {result["IncidentId"]}");
    Console.WriteLine($"Partner:         {result["Partner"]}");
    Console.WriteLine($"UserJourney:     {result["UserJourney"]}");
    Console.WriteLine($"ErrorType:       {result["ErrorType"]}");
    Console.WriteLine($"RootCause:       {result["RootCause"]}");
    Console.WriteLine($"RecommendedFix:  {result["RecommendedFix"]}");
    Console.WriteLine($"Status:          {result["Status"]}");
}
else
{
    Console.WriteLine("\n[FAILED] Log could not be classified or saved.");
}

// ── CORE FUNCTION ──
// This is what Mariam's Lambda will eventually call
async Task<Dictionary<string, string>?> ClassifyAndSave(
    string logText,
    AmazonDynamoDBClient db,
    AmazonBedrockRuntimeClient bedrock,
    Dictionary<string, string[]> keywords)
{
    Console.WriteLine("=== Incoming Log ===");
    Console.WriteLine(logText);

    // ── PRE-FILTER STEP ──
    // Check if the log matches any known user journey keyword
    // If not, skip it entirely without calling Bedrock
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

    OUTPUT FIELDS:
    - IncidentId: use exactly "{incidentId}"
    - Partner: MUST be exactly one of: Paycor, UKG, OnShift
    - UserJourney: MUST be exactly one of the UserJourney values above
    - ErrorType: MUST be exactly one of the ErrorType values above
    - RootCause: one sentence explaining what went wrong in plain English
    - RecommendedFix: one sentence telling an engineer exactly what to check or fix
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
    var validPartners = new[] { "Paycor", "UKG", "OnShift" };
    var validJourneys = new[] { "Enrollment", "Login", "MFA", "AccountLinking", "Transaction", "AddInstruments", "FundsNotAvailable", "Payroll", "Webhook", "BackgroundJob" };
    var validErrorTypes = new[] { "payload_issue", "internal_api_failure", "data_inconsistency", "configuration_issue" };

    var partner = GetField("Partner");
    var journey = GetField("UserJourney");
    var errorType = GetField("ErrorType");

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
    return record;
}