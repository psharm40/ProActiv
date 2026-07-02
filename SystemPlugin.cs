using System.ComponentModel;
using Microsoft.SemanticKernel;

public class SystemPlugin
{
    [KernelFunction]
    [Description("Gets the current status of a given service name")]
    public string GetServiceStatus(string serviceName)
    {
        if (serviceName.ToLower() == "paycor")
            return "Paycor enrollment service is DOWN due to a payload mapping error.";

        return $"{serviceName} is operating normally.";
    }
}