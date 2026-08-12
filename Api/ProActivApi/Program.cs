using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using Amazon.Lambda.Core;
using Amazon.Lambda.APIGatewayEvents;
using System.Text.Json;

[assembly: LambdaSerializer(typeof(Amazon.Lambda.Serialization.SystemTextJson.DefaultLambdaJsonSerializer))]

namespace ProActivApi;

/// <summary>
/// ProActiv — Dashboard API.
///
/// A Lambda behind API Gateway serving two endpoints:
///   GET  /incidents — returns all classified incidents as JSON
///   PUT  /incidents — updates the engineer-owned fields on an incident
///
/// FIELD OWNERSHIP:
/// Leg 2 (the LLM classification Lambda) owns WhatsHappening, RootCause,
/// DiagnosisConfidence, RecommendedFix, Partner, UserJourney, ErrorType, Severity.
/// This API Lambda is the ONLY thing that ever writes to the engineer-owned
/// fields — Status, EngineeringNotes, AssignedTo, ResolvedAt,
/// ClassificationFeedback, ClassificationFeedbackAt — since those
/// represent what a human engineer did on a support call, not anything the
/// model determined. This Lambda never touches the LLM-owned fields.
///
/// PUT /incidents body (all fields except IncidentId are optional — send only
/// what changed):
///   {
///     "IncidentId": "INC-78A1AE69",
///     "Status": "in_progress",       // open | in_progress | resolved
///     "Notes": "Advised customer to renew expired debit card, will call back",
///     "AssignedTo": "Mariam",
///     "ClassificationFeedback": "correct"  // correct | incorrect
///   }
///
/// Notes are append-only: each call adds a new timestamped entry rather than
/// overwriting previous ones, so the dashboard can render a full call history
/// per incident. This requires a read-modify-write (GetItem, append client-side,
/// then UpdateItem) since DynamoDB UpdateExpression can't natively append to a
/// string the way we need for a structured, timestamped note log.
///
/// Handles DynamoDB pagination on GET to ensure all records are returned
/// regardless of table size.
/// </summary>
public class Function
{
    private static readonly AmazonDynamoDBClient DbClient =
        new AmazonDynamoDBClient(Amazon.RegionEndpoint.USEast1);

    private static readonly string[] ValidStatuses = { "open", "in_progress", "resolved" };
    private static readonly string[] ValidClassificationFeedback = { "correct", "incorrect" };

    public async Task<APIGatewayProxyResponse> FunctionHandler(
        APIGatewayProxyRequest request, ILambdaContext context)
    {
        // HTTP API v2 format may not populate HttpMethod — detect intent from body instead
        var method = string.IsNullOrEmpty(request.HttpMethod) ? "GET" : request.HttpMethod.ToUpper();

        if (method == "GET" && !string.IsNullOrEmpty(request.Body))
            method = "PUT";

        context.Logger.LogInformation($"=== ProActiv API — {method} ===");

        return method switch
        {
            "GET" => await HandleGet(context),
            "PUT" => await HandlePut(request, context),
            "OPTIONS" => new APIGatewayProxyResponse
            {
                StatusCode = 200,
                Headers = CorsHeaders()
            },
            _ => new APIGatewayProxyResponse
            {
                StatusCode = 405,
                Body = JsonSerializer.Serialize(new { error = "Method not allowed" }),
                Headers = CorsHeaders()
            }
        };
    }

    /// <summary>
    /// GET /incidents — returns all incidents with full pagination support.
    /// </summary>
    private async Task<APIGatewayProxyResponse> HandleGet(ILambdaContext context)
    {
        try
        {
            // Paginated scan to handle tables larger than 1MB
            var allItems = new List<Dictionary<string, AttributeValue>>();
            Dictionary<string, AttributeValue>? lastKey = null;

            do
            {
                var scanResponse = await DbClient.ScanAsync(new ScanRequest
                {
                    TableName = "IncidentRecords",
                    ExclusiveStartKey = lastKey
                });
                allItems.AddRange(scanResponse.Items);
                lastKey = scanResponse.LastEvaluatedKey;
            } while (lastKey != null && lastKey.Count > 0);

            context.Logger.LogInformation($"Found {allItems.Count} incidents.");

            var incidents = new List<Dictionary<string, object>>();

            foreach (var item in allItems)
            {
                var incident = new Dictionary<string, object>();
                foreach (var kvp in item)
                {
                    // EngineeringNotes is stored as a JSON array string ([{"timestamp","note"}...]).
                    // Deserialize it here so the dashboard receives a real array, not an escaped string.
                    if (kvp.Key == "EngineeringNotes")
                    {
                        var notesJson = kvp.Value.S ?? "[]";
                        try
                        {
                            incident[kvp.Key] = JsonSerializer.Deserialize<List<NoteEntry>>(notesJson) ?? new List<NoteEntry>();
                        }
                        catch
                        {
                            incident[kvp.Key] = new List<NoteEntry>();
                        }
                    }
                    else
                    {
                        incident[kvp.Key] = kvp.Value.S ?? "";
                    }
                }
                incidents.Add(incident);
            }

            return new APIGatewayProxyResponse
            {
                StatusCode = 200,
                Body = JsonSerializer.Serialize(incidents),
                Headers = CorsHeaders()
            };
        }
        catch (Exception ex)
        {
            context.Logger.LogError($"Error fetching incidents: {ex.Message}");
            return new APIGatewayProxyResponse
            {
                StatusCode = 500,
                Body = JsonSerializer.Serialize(new { error = ex.Message }),
                Headers = CorsHeaders()
            };
        }
    }

    /// <summary>
    /// PUT /incidents — updates the engineer-owned fields on an incident: Status,
    /// EngineeringNotes (append-only), AssignedTo, and ClassificationFeedback.
    /// ResolvedAt is set automatically
    /// when Status transitions to "resolved". Never touches LLM-owned fields.
    /// </summary>
    private async Task<APIGatewayProxyResponse> HandlePut(APIGatewayProxyRequest request, ILambdaContext context)
    {
        try
        {
            if (string.IsNullOrEmpty(request.Body))
            {
                return new APIGatewayProxyResponse
                {
                    StatusCode = 400,
                    Body = JsonSerializer.Serialize(new { error = "Request body is required" }),
                    Headers = CorsHeaders()
                };
            }

            var body = JsonDocument.Parse(request.Body).RootElement;

            if (!body.TryGetProperty("IncidentId", out var idEl) || string.IsNullOrEmpty(idEl.GetString()))
            {
                return new APIGatewayProxyResponse
                {
                    StatusCode = 400,
                    Body = JsonSerializer.Serialize(new { error = "IncidentId is required" }),
                    Headers = CorsHeaders()
                };
            }
            var incidentId = idEl.GetString()!;

            string? newStatus = body.TryGetProperty("Status", out var statusEl) ? statusEl.GetString() : null;
            string? newNote = body.TryGetProperty("Notes", out var notesEl) ? notesEl.GetString() : null;
            string? newAssignedTo = body.TryGetProperty("AssignedTo", out var assignedEl) ? assignedEl.GetString() : null;
            string? newClassificationFeedback = body.TryGetProperty("ClassificationFeedback", out var feedbackEl)
                ? feedbackEl.GetString()
                : null;

            if (newStatus == null && newNote == null && newAssignedTo == null && newClassificationFeedback == null)
            {
                return new APIGatewayProxyResponse
                {
                    StatusCode = 400,
                    Body = JsonSerializer.Serialize(new { error = "Provide at least one of Status, Notes, AssignedTo, or ClassificationFeedback" }),
                    Headers = CorsHeaders()
                };
            }

            if (newStatus != null && !ValidStatuses.Contains(newStatus))
            {
                return new APIGatewayProxyResponse
                {
                    StatusCode = 400,
                    Body = JsonSerializer.Serialize(new { error = "Status must be 'open', 'in_progress', or 'resolved'" }),
                    Headers = CorsHeaders()
                };
            }

            if (newClassificationFeedback != null && !ValidClassificationFeedback.Contains(newClassificationFeedback))
            {
                return new APIGatewayProxyResponse
                {
                    StatusCode = 400,
                    Body = JsonSerializer.Serialize(new { error = "ClassificationFeedback must be 'correct' or 'incorrect'" }),
                    Headers = CorsHeaders()
                };
            }

            var updateExpressions = new List<string>();
            var exprNames = new Dictionary<string, string>();
            var exprValues = new Dictionary<string, AttributeValue>();

            if (newStatus != null)
            {
                updateExpressions.Add("#s = :status");
                exprNames["#s"] = "Status";
                exprValues[":status"] = new AttributeValue { S = newStatus };

                // Stamp ResolvedAt when moving into resolved, and clear it when moving
                // away from resolved (e.g. an accidental click, or the issue reopening).
                // A stale ResolvedAt on a non-resolved incident would be misleading on
                // the dashboard, so it's always kept in sync with the current Status
                // rather than preserved as history — call history lives in EngineeringNotes.
                if (newStatus == "resolved")
                {
                    updateExpressions.Add("ResolvedAt = :resolvedAt");
                    exprValues[":resolvedAt"] = new AttributeValue { S = DateTime.UtcNow.ToString("o") };
                }
                else
                {
                    updateExpressions.Add("ResolvedAt = :emptyResolvedAt");
                    exprValues[":emptyResolvedAt"] = new AttributeValue { S = "" };
                }
            }

            if (newAssignedTo != null)
            {
                updateExpressions.Add("AssignedTo = :assignedTo");
                exprValues[":assignedTo"] = new AttributeValue { S = newAssignedTo };
            }

            if (newClassificationFeedback != null)
            {
                updateExpressions.Add("ClassificationFeedback = :classificationFeedback");
                updateExpressions.Add("ClassificationFeedbackAt = :classificationFeedbackAt");
                exprValues[":classificationFeedback"] = new AttributeValue { S = newClassificationFeedback };
                exprValues[":classificationFeedbackAt"] = new AttributeValue { S = DateTime.UtcNow.ToString("o") };
            }

            if (!string.IsNullOrWhiteSpace(newNote))
            {
                // Read-modify-write: fetch the existing notes array, append the new
                // timestamped entry, write the whole array back. DynamoDB UpdateExpression
                // has no native "append to JSON-encoded string" operation, so this has to
                // happen client-side.
                var getResponse = await DbClient.GetItemAsync(new GetItemRequest
                {
                    TableName = "IncidentRecords",
                    Key = new Dictionary<string, AttributeValue> { { "IncidentId", new AttributeValue { S = incidentId } } }
                });

                if (getResponse.Item == null || getResponse.Item.Count == 0)
                {
                    return new APIGatewayProxyResponse
                    {
                        StatusCode = 404,
                        Body = JsonSerializer.Serialize(new { error = $"Incident {incidentId} not found" }),
                        Headers = CorsHeaders()
                    };
                }

                var existingNotesJson = getResponse.Item.TryGetValue("EngineeringNotes", out var notesAttr)
                    ? notesAttr.S ?? "[]"
                    : "[]";

                List<NoteEntry> existingNotes;
                try
                {
                    existingNotes = JsonSerializer.Deserialize<List<NoteEntry>>(existingNotesJson) ?? new List<NoteEntry>();
                }
                catch
                {
                    existingNotes = new List<NoteEntry>();
                }

                existingNotes.Add(new NoteEntry
                {
                    Timestamp = DateTime.UtcNow.ToString("o"),
                    Note = newNote,
                    By = newAssignedTo ?? (getResponse.Item.TryGetValue("AssignedTo", out var a) ? a.S : "")
                });

                var updatedNotesJson = JsonSerializer.Serialize(existingNotes);

                updateExpressions.Add("EngineeringNotes = :notes");
                exprValues[":notes"] = new AttributeValue { S = updatedNotesJson };
            }

            context.Logger.LogInformation($"Updating {incidentId}: {string.Join(", ", updateExpressions)}");

            await DbClient.UpdateItemAsync(new UpdateItemRequest
            {
                TableName = "IncidentRecords",
                Key = new Dictionary<string, AttributeValue>
                {
                    { "IncidentId", new AttributeValue { S = incidentId } }
                },
                UpdateExpression = "SET " + string.Join(", ", updateExpressions),
                ExpressionAttributeNames = exprNames.Count > 0 ? exprNames : null,
                ExpressionAttributeValues = exprValues
            });

            context.Logger.LogInformation($"Successfully updated {incidentId}");

            return new APIGatewayProxyResponse
            {
                StatusCode = 200,
                Body = JsonSerializer.Serialize(new { message = "Updated", IncidentId = incidentId }),
                Headers = CorsHeaders()
            };
        }
        catch (Exception ex)
        {
            context.Logger.LogError($"Error updating incident: {ex.Message}");
            return new APIGatewayProxyResponse
            {
                StatusCode = 500,
                Body = JsonSerializer.Serialize(new { error = ex.Message }),
                Headers = CorsHeaders()
            };
        }
    }

    /// <summary>
    /// Standard CORS headers included on every response.
    /// </summary>
    private static Dictionary<string, string> CorsHeaders() => new()
    {
        { "Content-Type", "application/json" },
        { "Access-Control-Allow-Origin", "*" },
        { "Access-Control-Allow-Methods", "GET, PUT, OPTIONS" },
        { "Access-Control-Allow-Headers", "Content-Type" }
    };

    /// <summary>
    /// A single engineer-authored note entry in an incident's call history.
    /// </summary>
    private class NoteEntry
    {
        public string Timestamp { get; set; } = "";
        public string Note { get; set; } = "";
        public string? By { get; set; } = "";
    }
}