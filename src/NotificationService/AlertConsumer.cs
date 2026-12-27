using System.Text.Json;
using Microsoft.AspNetCore.SignalR;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Shared.Messages;

namespace NotificationService;

public class AlertConsumer(IConfiguration config, IHubContext<AlertHub> hub, ILogger<AlertConsumer> logger) : BackgroundService
{
    private const string QueueName = "notification.alerts";

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // Chịu lỗi: RabbitMQ chưa sẵn sàng thì thử lại mỗi 5 giây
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

        // Exchange phải khai báo giống hệt bên Worker (fanout, durable)
        await channel.ExchangeDeclareAsync(ExchangeNames.Alerts, ExchangeType.Fanout, durable: true, cancellationToken: stoppingToken);
        // Hàng đợi riêng của Notification Service, gắn vào exchange
        await channel.QueueDeclareAsync(QueueName, durable: true, exclusive: false, autoDelete: false, cancellationToken: stoppingToken);
        await channel.QueueBindAsync(QueueName, ExchangeNames.Alerts, "", cancellationToken: stoppingToken);

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, ea) =>
        {
            try
            {
                var alert = JsonSerializer.Deserialize<AlertMessage>(ea.Body.Span);
                if (alert is not null)
                {
                    // Chức năng 6: đẩy cảnh báo realtime tới mọi trình duyệt đang kết nối
                    await hub.Clients.All.SendAsync("ReceiveAlert", alert, stoppingToken);
                    logger.LogWarning("Pushed alert to clients: {Message}", alert.Message);
                }
                await channel.BasicAckAsync(ea.DeliveryTag, false, stoppingToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger.LogError(ex, "Failed to push alert, putting it back in the queue");
                await Task.Delay(2000, stoppingToken);
                await channel.BasicNackAsync(ea.DeliveryTag, false, true, stoppingToken);
            }
        };
        await channel.BasicConsumeAsync(QueueName, autoAck: false, consumer, stoppingToken);

        logger.LogInformation("Notification Service is listening on queue {Queue}", QueueName);
        await Task.Delay(Timeout.Infinite, stoppingToken);
    }
}