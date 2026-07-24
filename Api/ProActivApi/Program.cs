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
/// A small, read-only Lambda sitting behind API Gateway (GET /incidents).
/// Its only job is to scan the IncidentRecords table and return every
/// classified incident as JSON, so the ProActiv dashboard (a static
/// HTML/JS page) can fetch and display them in the browser.
///
/// This Lambda does not write, filter, or transform incident data —
/// all of that logic lives in Leg 2 (the classification Lambda). This
/// keeps the API surface simple and makes the dashboard's data source
/// easy to reason about: whatever is in IncidentRecords is exactly
/// what gets shown.
/// </summary>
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
            // Full table scan — acceptable at this scale (dozens of incidents),
            // but if IncidentRecords grows large this should switch to a Query
            // with pagination rather than scanning the whole table each request.
            var scanResponse = await DbClient.ScanAsync(new ScanRequest
            {
                TableName = "IncidentRecords"
            });

            context.Logger.LogInformation($"Found {scanResponse.Items.Count} incidents.");

            var incidents = new List<Dictionary<string, string>>();

            // DynamoDB returns each attribute wrapped in an AttributeValue object
            // (e.g. { S = "Paycor" }). Unwrap each field down to a plain string
            // so the dashboard receives simple, flat JSON it can read directly
            // without needing to know DynamoDB's storage format.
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

            // CORS headers are required here because the dashboard is a static
            // HTML file opened directly in the browser (not served from the
            // same origin as this API) — without these headers the browser
            // would block the fetch() call entirely.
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

            // Still include CORS headers on the error path — otherwise a
            // genuine server-side failure would additionally look like a
            // CORS failure in the browser console, making it harder to
            // diagnose what actually went wrong.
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