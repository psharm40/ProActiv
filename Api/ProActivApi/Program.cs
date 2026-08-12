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
///   PUT  /incidents — updates an incident's status (open/resolved)
///
/// Handles DynamoDB pagination to ensure all records are returned
/// regardless of table size.
/// </summary>
public class Function
{
    private static readonly AmazonDynamoDBClient DbClient =
        new AmazonDynamoDBClient(Amazon.RegionEndpoint.USEast1);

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

            var incidents = new List<Dictionary<string, string>>();

            foreach (var item in allItems)
            {
                var incident = new Dictionary<string, string>();
                foreach (var kvp in item)
                {
                    incident[kvp.Key] = kvp.Value.S ?? "";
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
    /// PUT /incidents — updates an incident's status in DynamoDB.
    /// Expects JSON body: { "IncidentId": "INC-...", "Status": "resolved" }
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

            var body = JsonDocument.Parse(request.Body);
            var incidentId = body.RootElement.GetProperty("IncidentId").GetString();
            var newStatus = body.RootElement.GetProperty("Status").GetString();

            if (string.IsNullOrEmpty(incidentId) || string.IsNullOrEmpty(newStatus))
            {
                return new APIGatewayProxyResponse
                {
                    StatusCode = 400,
                    Body = JsonSerializer.Serialize(new { error = "IncidentId and Status are required" }),
                    Headers = CorsHeaders()
                };
            }

            if (newStatus != "open" && newStatus != "resolved")
            {
                return new APIGatewayProxyResponse
                {
                    StatusCode = 400,
                    Body = JsonSerializer.Serialize(new { error = "Status must be 'open' or 'resolved'" }),
                    Headers = CorsHeaders()
                };
            }

            context.Logger.LogInformation($"Updating {incidentId} to status: {newStatus}");

            await DbClient.UpdateItemAsync(new UpdateItemRequest
            {
                TableName = "IncidentRecords",
                Key = new Dictionary<string, AttributeValue>
                {
                    { "IncidentId", new AttributeValue { S = incidentId } }
                },
                UpdateExpression = "SET #s = :status, ResolvedAt = :time",
                ExpressionAttributeNames = new Dictionary<string, string>
                {
                    { "#s", "Status" }
                },
                ExpressionAttributeValues = new Dictionary<string, AttributeValue>
                {
                    { ":status", new AttributeValue { S = newStatus } },
                    { ":time", new AttributeValue { S = DateTime.UtcNow.ToString("o") } }
                }
            });

            context.Logger.LogInformation($"Successfully updated {incidentId} to {newStatus}");

            return new APIGatewayProxyResponse
            {
                StatusCode = 200,
                Body = JsonSerializer.Serialize(new { message = "Updated", IncidentId = incidentId, Status = newStatus }),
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
}