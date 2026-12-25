using System.Text.Json;
using RabbitMQ.Client;
using Shared.Messages;

public class RabbitMqPublisher(IConfiguration config, ILogger<RabbitMqPublisher> logger) : IAsyncDisposable
{
    private IConnection? _connection;
    private readonly SemaphoreSlim _lock = new(1, 1);

    // Chỉ kết nối khi cần, nên API vẫn khởi động được dù RabbitMQ chưa sẵn sàng
    private async Task<IConnection> GetConnectionAsync()
    {
        if (_connection is { IsOpen: true }) return _connection;

        await _lock.WaitAsync();
        try
        {
            if (_connection is { IsOpen: true }) return _connection;

            var factory = new ConnectionFactory
            {
                HostName = config["RabbitMq:Host"] ?? "localhost",
                UserName = config["RabbitMq:User"] ?? "guest",
                Password = config["RabbitMq:Password"] ?? "guest"
            };
            _connection = await factory.CreateConnectionAsync();
            logger.LogInformation("Connected to RabbitMQ");
            return _connection;
        }
        finally
        {
            _lock.Release();
        }
    }

    public async Task PublishReadingAsync(ReadingMessage message)
    {
        var connection = await GetConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        // durable: hàng đợi và tin nhắn không mất khi RabbitMQ khởi động lại
        await channel.QueueDeclareAsync(QueueNames.Readings, durable: true, exclusive: false, autoDelete: false);

        var body = JsonSerializer.SerializeToUtf8Bytes(message);
        var props = new BasicProperties { Persistent = true };
        await channel.BasicPublishAsync("", QueueNames.Readings, false, props, body);

        logger.LogInformation("Published reading {Value} of sensor {SensorId} to queue", message.Value, message.SensorId);
    }

    public async ValueTask DisposeAsync()
    {
        if (_connection is not null) await _connection.DisposeAsync();
    }
}