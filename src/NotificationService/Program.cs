using NotificationService;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddSignalR();
builder.Services.AddHostedService<AlertConsumer>();

var app = builder.Build();

app.UseDefaultFiles();   // phục vụ index.html ở địa chỉ gốc
app.UseStaticFiles();
app.MapHub<AlertHub>("/alertHub");

app.Run();