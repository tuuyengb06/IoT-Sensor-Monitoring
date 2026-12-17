namespace Shared.Models;

public class Sensor
{
    public Guid Id { get; set; }
    public string Name { get; set; } = string.Empty;
    public string Type { get; set; } = string.Empty;   // ví dụ: temperature, humidity
    public string Unit { get; set; } = string.Empty;   // ví dụ: °C, %
    public string? Location { get; set; }
    public double? MinThreshold { get; set; }          // dưới mức này thì cảnh báo
    public double? MaxThreshold { get; set; }          // trên mức này thì cảnh báo
}