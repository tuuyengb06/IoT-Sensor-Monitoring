using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Shared.Data;
using Shared.Messages;
using Shared.Models;

namespace MonitorWorker;

public class Worker(IConfiguration config, IServiceScopeFactory scopeFactory, ILogger<Worker> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // Chịu lỗi: RabbitMQ chưa sẵn sàng thì cứ thử lại mỗi 5 giây
        IConnection? connection = null;
        while (connection is null && !stoppingToken.IsCancellationRequested)
        {
            try
            {
                var factory = new ConnectionFactory
                {
                    HostName = config["RabbitMq:Host"] ?? "localhost",
                    UserName = config["RabbitMq:User"] ?? "guest",
                    Password = config["RabbitMq:Password"] ?? "guest"
                };
                connection = await factory.CreateConnectionAsync(stoppingToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger.LogWarning("RabbitMQ not ready ({Message}), retry in 5s", ex.Message);
                await Task.Delay(5000, stoppingToken);
            }
        }
        if (connection is null) return;

        await using var conn = connection;
        await using var channel = await conn.CreateChannelAsync(cancellationToken: stoppingToken);

        await channel.QueueDeclareAsync(QueueNames.Readings, durable: true, exclusive: false, autoDelete: false, cancellationToken: stoppingToken);
        await channel.ExchangeDeclareAsync(ExchangeNames.Alerts, ExchangeType.Fanout, durable: true, cancellationToken: stoppingToken);
        await channel.BasicQosAsync(0, 1, false, stoppingToken); // xử lý lần lượt từng tin

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, ea) => await HandleAsync(channel, ea, stoppingToken);
        await channel.BasicConsumeAsync(QueueNames.Readings, autoAck: false, consumer, stoppingToken);

        logger.LogInformation("Monitor Worker is listening on queue {Queue}", QueueNames.Readings);
        await Task.Delay(Timeout.Infinite, stoppingToken);
    }

    private async Task HandleAsync(IChannel channel, BasicDeliverEventArgs ea, CancellationToken ct)
    {
        try
        {
            var message = JsonSerializer.Deserialize<ReadingMessage>(ea.Body.Span);
            if (message is null)
            {
                await channel.BasicAckAsync(ea.DeliveryTag, false, ct);
                return;
            }

            using var scope = scopeFactory.CreateScope();
            var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();

            var sensor = await db.Sensors.FindAsync([message.SensorId], ct);
            if (sensor is null)
            {
                logger.LogWarning("Sensor {SensorId} not found, message dropped", message.SensorId);
                await channel.BasicAckAsync(ea.DeliveryTag, false, ct);
                return;
            }

            // Chức năng 4: kiểm tra ngưỡng rồi lưu
            var isAlert = (sensor.MinThreshold.HasValue && message.Value < sensor.MinThreshold)
                       || (sensor.MaxThreshold.HasValue && message.Value > sensor.MaxThreshold);

            db.Readings.Add(new Reading
            {
                SensorId = sensor.Id,
                Timestamp = message.Timestamp,
                Value = message.Value,
                IsAlert = isAlert
            });
            await db.SaveChangesAsync(ct);
            logger.LogInformation("Saved reading {Value} {Unit} of {Sensor} (alert: {IsAlert})",
                message.Value, sensor.Unit, sensor.Name, isAlert);

            // Chức năng 5: phát sự kiện khi vượt ngưỡng
            if (isAlert)
            {
                var alert = new AlertMessage(sensor.Id, sensor.Name, message.Value,
                    sensor.MinThreshold, sensor.MaxThreshold, message.Timestamp,
                    $"{sensor.Name}: {message.Value} {sensor.Unit} vuot nguong");
                var body = JsonSerializer.SerializeToUtf8Bytes(alert);
                await channel.BasicPublishAsync(ExchangeNames.Alerts, "", false,
                    new BasicProperties { Persistent = true }, body, ct);
                logger.LogWarning("ALERT published: {Message}", alert.Message);
            }

            // Chỉ báo "đã xử lý xong" sau khi đã lưu thành công
            await channel.BasicAckAsync(ea.DeliveryTag, false, ct);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger.LogError(ex, "Failed to process message, putting it back in the queue");
            await Task.Delay(2000, ct);
            await channel.BasicNackAsync(ea.DeliveryTag, false, true, ct);
        }
    }
}