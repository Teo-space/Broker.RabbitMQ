using Broker.RabbitMQ.Consumer.Interfaces;
using Broker.RabbitMQ.Factories;
using Broker.RabbitMQ.Routing;
using Broker.RabbitMQ.Settings;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;

namespace Broker.RabbitMQ.Consumer.BackgroundServices;

public class ConsumerBackgroundService<TMessage, TMessageHandler>
(
    IServiceProvider ServiceProvider,
    ILogger<TMessageHandler> Logger,
    string ServiceName,
    RabbitMQSettings Settings
)
    : BackgroundService
    where TMessage : class
    where TMessageHandler : class, IMessageHandler<TMessage>
{
    private string QueueName => Router.GetQueueName<TMessage>(ServiceName);

    private const int Delay = 30 * 1000;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var scope = Logger.BeginScope(new Dictionary<string, string>
        {
            { "Module", typeof(TMessageHandler).Name }
        });

        Logger.LogInformation($"Старт выполнения сервиса");

        while (stoppingToken.IsCancellationRequested == false)
        {
            try
            {
                using IConnection connection = await Factories.ConnectionFactory.GetConnectionAsync(Settings);
                using IChannel channel = await ChannelFactory.GetChannelAsync(connection);

                var defaultBasicConsumer = new DefaultBasicConsumer<TMessage, TMessageHandler>(Logger, ServiceProvider, channel);

                //Регистрируем получателя
                await channel.BasicConsumeAsync(
                    queue: QueueName,
                    autoAck: false,
                    consumer: defaultBasicConsumer,
                    stoppingToken);

                //Висим, пока все работает
                while (connection.IsOpen && channel.IsOpen && stoppingToken.IsCancellationRequested == false)
                {
                    await Task.Delay(500);
                }

                Logger.LogInformation("Завершаем работу. Connection IsOpen: {connection}, Channel IsOpen: {channel}",
                    connection.IsOpen, channel.IsOpen);
            }
            catch (Exception ex)
            {
                Logger.LogError(ex, $"Необработанная ошибка. Ожидаем: {Delay}", Delay);

                await Task.Delay(Delay);
            }
        }
    }
}
