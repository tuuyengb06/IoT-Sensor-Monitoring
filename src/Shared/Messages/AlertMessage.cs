namespace Shared.Messages;

public record AlertMessage(
    Guid SensorId, string SensorName, double Value,
    double? MinThreshold, double? MaxThreshold,
    DateTime Timestamp, string Message);

public static class ExchangeNames
{
    public const string Alerts = "sensor.alerts";
}