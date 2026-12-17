namespace Shared.Models;

public class Reading
{
    public long Id { get; set; }
    public Guid SensorId { get; set; }
    public DateTime Timestamp { get; set; }   // giờ UTC
    public double Value { get; set; }
    public bool IsAlert { get; set; }         // true nếu vượt ngưỡng
    public Sensor? Sensor { get; set; }
}