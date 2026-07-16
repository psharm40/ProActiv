using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using Amazon.BedrockRuntime;
using Amazon.BedrockRuntime.Model;
using Amazon.Lambda.Core;
using Amazon.Lambda.DynamoDBEvents;
using System.Text.Json;

[assembly: LambdaSerializer(typeof(Amazon.Lambda.Serialization.SystemTextJson.DefaultLambdaJsonSerializer))]

namespace SentinelLearning;

public class Function
{
    private static readonly AmazonDynamoDBClient DbClient =
        new AmazonDynamoDBClient(Amazon.RegionEndpoint.USEast1);

    private static readonly AmazonBedrockRuntimeClient BedrockClient =
        new AmazonBedrockRuntimeClient(Amazon.RegionEndpoint.USEast1);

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
    /// Lambda handler triggered by DynamoDB Streams on ProActiv-BedrockPayloads.
    /// Processes each new record, classifies it with Bedrock, and saves to IncidentRecords.
    /// </summary>
    public async Task FunctionHandler(DynamoDBEvent dynamoEvent, ILambdaContext context)
    {
        context.Logger.LogInformation($"=== Self-Healing AI Agent — Leg 2 ===");
        context.Logger.LogInformation($"Processing {dynamoEvent.Records.Count} record(s) from DynamoDB Stream...");

        foreach (var record in dynamoEvent.Records)
        {
            // Only process new records being inserted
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

            // Parse the payload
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

            // Extract error message
            string errorMessage = "";
            if (payloadRoot.TryGetProperty("errorMessage", out var errorMsgEl))
                errorMessage = errorMsgEl.GetString() ?? "";

            // Extract surrounding context logs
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

            context.Logger.LogInformation($"Error message preview: {errorMessage[..Math.Min(100, errorMessage.Length)]}");

            // Classify and save
            var result = await ClassifyAndSave(fullLog, context);

            if (result != null)
            {
                context.Logger.LogInformation($"Successfully classified and saved incident: {result["IncidentId"]}");
                context.Logger.LogInformation($"Partner: {result["Partner"]} | Journey: {result["UserJourney"]} | ErrorType: {result["ErrorType"]}");
            }
            else
            {
                context.Logger.LogWarning($"Record {recordId} could not be classified or was filtered out.");
            }
        }

        context.Logger.LogInformation("=== All records processed. Done. ===");
    }

    private async Task<Dictionary<string, string>?> ClassifyAndSave(
        string logText,
        ILambdaContext context)
    {
        // ── PRE-FILTER STEP ──
        var matchedJourney = JourneyKeywords
            .FirstOrDefault(kvp => kvp.Value
                .Any(keyword => logText.Contains(keyword, StringComparison.OrdinalIgnoreCase)));

        if (matchedJourney.Key == null)
        {
            context.Logger.LogInformation("[PRE-FILTER] Log does not match any known user journey — skipping.");
            return null;
        }

        context.Logger.LogInformation($"[PRE-FILTER] Matched user journey: {matchedJourney.Key} — proceeding to classification.");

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

        context.Logger.LogInformation("Sending to Bedrock (Claude Haiku 4.5)...");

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

        // ── PARSE JSON ──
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
            context.Logger.LogWarning($"[VALIDATION FAILED] Invalid Partner: '{partner}'");
            validationPassed = false;
        }
        if (!validJourneys.Contains(journey))
        {
            context.Logger.LogWarning($"[VALIDATION FAILED] Invalid UserJourney: '{journey}'");
            validationPassed = false;
        }
        if (!validErrorTypes.Contains(errorType))
        {
            context.Logger.LogWarning($"[VALIDATION FAILED] Invalid ErrorType: '{errorType}'");
            validationPassed = false;
        }

        if (!validationPassed)
        {
            context.Logger.LogWarning("[SKIPPED] Log failed validation and was not saved.");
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

        context.Logger.LogInformation($"Saving {record["IncidentId"]} to DynamoDB...");

        await DbClient.PutItemAsync(new PutItemRequest
        {
            TableName = "IncidentRecords",
            Item = record.ToDictionary(
                kvp => kvp.Key,
                kvp => new AttributeValue { S = kvp.Value }
            )
        });

        context.Logger.LogInformation("Saved successfully.");
        return record;
    }
}