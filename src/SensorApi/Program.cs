using Microsoft.EntityFrameworkCore;
using Shared.Data;
using Shared.Models;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddDbContext<AppDbContext>(options =>
    options.UseNpgsql(builder.Configuration.GetConnectionString("Default")));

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

app.Run();

record CreateSensorRequest(
    string Name, string Type, string Unit,
    string? Location, double? MinThreshold, double? MaxThreshold);