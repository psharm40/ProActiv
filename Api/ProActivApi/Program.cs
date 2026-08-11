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
/// A Lambda sitting behind API Gateway serving two endpoints:
///   GET  /incidents — returns all classified incidents as JSON
///   PUT  /incidents — updates an incident's status (open/resolved)
/// </summary>
public class Function
{
    private static readonly AmazonDynamoDBClient DbClient =
        new AmazonDynamoDBClient(Amazon.RegionEndpoint.USEast1);

    public async Task<APIGatewayProxyResponse> FunctionHandler(
        APIGatewayProxyRequest request, ILambdaContext context)
    {
        context.Logger.LogInformation($"=== ProActiv API — {request.HttpMethod} {request.Path} ===");

        // Route based on HTTP method
        var method = request.HttpMethod?.ToUpper() ?? "GET";

        // If HttpMethod is null (HTTP API v2 format), determine intent from body
        if (method == "GET" && !string.IsNullOrEmpty(request.Body))
            method = "PUT";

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
    /// GET /incidents — returns all incidents from IncidentRecords as JSON.
    /// </summary>
    private async Task<APIGatewayProxyResponse> HandleGet(ILambdaContext context)
    {
        try
        {
            var scanResponse = await DbClient.ScanAsync(new ScanRequest
            {
                TableName = "IncidentRecords"
            });

            context.Logger.LogInformation($"Found {scanResponse.Items.Count} incidents.");

            var incidents = new List<Dictionary<string, string>>();

            foreach (var item in scanResponse.Items)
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

            // Validate status value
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