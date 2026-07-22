using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using Amazon.Lambda.Core;
using Amazon.Lambda.APIGatewayEvents;
using System.Text.Json;

[assembly: LambdaSerializer(typeof(Amazon.Lambda.Serialization.SystemTextJson.DefaultLambdaJsonSerializer))]

namespace ProActivApi;

public class Function
{
    private static readonly AmazonDynamoDBClient DbClient =
        new AmazonDynamoDBClient(Amazon.RegionEndpoint.USEast1);

    /// <summary>
    /// Lambda handler triggered by API Gateway.
    /// Reads all incidents from IncidentRecords and returns them as JSON
    /// for the ProActiv dashboard to display.
    /// </summary>
    public async Task<APIGatewayProxyResponse> FunctionHandler(
        APIGatewayProxyRequest request, ILambdaContext context)
    {
        context.Logger.LogInformation("=== ProActiv API — Fetching incidents ===");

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

            var responseBody = JsonSerializer.Serialize(incidents);

            return new APIGatewayProxyResponse
            {
                StatusCode = 200,
                Body = responseBody,
                Headers = new Dictionary<string, string>
                {
                    { "Content-Type", "application/json" },
                    { "Access-Control-Allow-Origin", "*" },
                    { "Access-Control-Allow-Methods", "GET, OPTIONS" }
                }
            };
        }
        catch (Exception ex)
        {
            context.Logger.LogError($"Error fetching incidents: {ex.Message}");

            return new APIGatewayProxyResponse
            {
                StatusCode = 500,
                Body = JsonSerializer.Serialize(new { error = ex.Message }),
                Headers = new Dictionary<string, string>
                {
                    { "Content-Type", "application/json" },
                    { "Access-Control-Allow-Origin", "*" }
                }
            };
        }
    }
}