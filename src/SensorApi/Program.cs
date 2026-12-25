using Microsoft.EntityFrameworkCore;
using Shared.Data;
using Shared.Models;
using Shared.Messages;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddDbContext<AppDbContext>(options =>
    options.UseNpgsql(builder.Configuration.GetConnectionString("Default")));
builder.Services.AddSingleton<RabbitMqPublisher>();

var app = builder.Build();

// Tự tạo bảng trong database nếu chưa có
using (var scope = app.Services.CreateScope())
{
    var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
    db.Database.EnsureCreated();
}

// Chức năng 1: đăng ký cảm biến
app.MapPost("/sensors", async (CreateSensorRequest req, AppDbContext db) =>
{
    var sensor = new Sensor
    {
        Id = Guid.NewGuid(),
        Name = req.Name,
        Type = req.Type,
        Unit = req.Unit,
        Location = req.Location,
        MinThreshold = req.MinThreshold,
        MaxThreshold = req.MaxThreshold
    };
    db.Sensors.Add(sensor);
    await db.SaveChangesAsync();
    return Results.Created($"/sensors/{sensor.Id}", sensor);
});

// Liệt kê các cảm biến
app.MapGet("/sensors", async (AppDbContext db) => await db.Sensors.ToListAsync());

// Chức năng 2 và 3: nhận số đo rồi đẩy vào hàng đợi
app.MapPost("/sensors/{id:guid}/readings", async (Guid id, CreateReadingRequest req, AppDbContext db, RabbitMqPublisher publisher) =>
{
    var exists = await db.Sensors.AnyAsync(s => s.Id == id);
    if (!exists) return Results.NotFound(new { error = "Sensor not found" });

    var message = new ReadingMessage(id, req.Timestamp?.ToUniversalTime() ?? DateTime.UtcNow, req.Value);
    await publisher.PublishReadingAsync(message);
    return Results.Accepted(value: message);
});
app.Run();

record CreateSensorRequest(
    string Name, string Type, string Unit,
    string? Location, double? MinThreshold, double? MaxThreshold);
    record CreateReadingRequest(double Value, DateTime? Timestamp);