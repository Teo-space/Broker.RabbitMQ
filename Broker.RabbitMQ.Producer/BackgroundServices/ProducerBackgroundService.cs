using Broker.RabbitMQ.Factories;
using Broker.RabbitMQ.Producer.Interfaces;
using Broker.RabbitMQ.Producer.Producers;
using Broker.RabbitMQ.Settings;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;

namespace Broker.RabbitMQ.Producer.BackgroundServices;

public class ProducerBackgroundService<TMessage, TProducerBackgroundService>
(
    IServiceProvider ServiceProvider,
    ILogger<TProducerBackgroundService> Logger,
    RabbitMQSettings Settings,
    int RepeatDelayMilliSeconds,
    bool IsScoped
)
    : BackgroundService
    where TMessage : class
    where TProducerBackgroundService : IProducerBackgroundService<TMessage>
{
    private const int Delay = 60 * 1000;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var scope = Logger.BeginScope(new Dictionary<string, string>
        {
            { "Module", typeof(TProducerBackgroundService).Name }
        });

        Logger.LogInformation($"Старт выполнения сервиса");

        while (stoppingToken.IsCancellationRequested == false)
        {
            try
            {
                using IConnection connection = await Broker.RabbitMQ.Factories.ConnectionFactory.GetConnectionAsync(Settings);
                using IChannel channel = await ChannelFactory.GetChannelAsync(connection);

                ILogger<WrapperProducer<TMessage>> producerLogger = ServiceProvider
                    .GetRequiredService<ILogger<WrapperProducer<TMessage>>>();

                IProducer<TMessage> producer = new WrapperProducer<TMessage>(producerLogger, channel);

                await ServiceRepeatableExecutionAsync(producer, stoppingToken);

                Logger.LogInformation($"Завершение выполнения сервиса");
            }
            catch (Exception ex)
            {
                Logger.LogError(ex, $"Необработанная ошибка. Ожидаем: {Delay}", Delay);

                await Task.Delay(Delay);
            }
        }
    }

    private async Task ServiceRepeatableExecutionAsync(IProducer<TMessage> producer, CancellationToken stoppingToken)
    {
        while (stoppingToken.IsCancellationRequested == false)
        {
            await Task.Delay(RepeatDelayMilliSeconds);

            try
            {
                if (IsScoped)
                {
                    using IServiceScope serviceScope = ServiceProvider.CreateScope();

                    TProducerBackgroundService scopedProducer = serviceScope.ServiceProvider.GetRequiredService<TProducerBackgroundService>();

                    await scopedProducer.ExecuteAsync(producer, stoppingToken);
                }
                else
                {
                    TProducerBackgroundService scopedProducer = ServiceProvider.GetRequiredService<TProducerBackgroundService>();

                    await scopedProducer.ExecuteAsync(producer, stoppingToken);
                }

            }
            catch (RabbitMQClientException rabbitMQClientException)
            {
                Logger.LogError(rabbitMQClientException,
                    "Ошибка RabbitMQClient при обработке сообщения {MessageType}", typeof(TMessage).Name);

                throw;
            }
            catch (Exception ex)
            {
                Logger.LogError(ex, "Ошибка при обработке сообщения {MessageType}", typeof(TMessage).Name);
            }
        }
    }
}
