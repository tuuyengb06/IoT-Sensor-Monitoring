namespace Shared.Messages;

public record ReadingMessage(Guid SensorId, DateTime Timestamp, double Value);

public static class QueueNames
{
    public const string Readings = "sensor.readings";
}