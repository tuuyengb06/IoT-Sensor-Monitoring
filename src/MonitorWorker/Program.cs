using Microsoft.EntityFrameworkCore;
using MonitorWorker;
using Shared.Data;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddDbContext<AppDbContext>(options =>
    options.UseNpgsql(builder.Configuration.GetConnectionString("Default")));
builder.Services.AddHostedService<Worker>();

var host = builder.Build();
host.Run();