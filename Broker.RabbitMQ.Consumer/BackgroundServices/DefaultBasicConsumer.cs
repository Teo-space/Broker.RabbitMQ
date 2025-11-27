using System.Text;
using System.Text.Json;
using Broker.RabbitMQ.Consumer.Interfaces;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;

namespace Broker.RabbitMQ.Consumer.BackgroundServices;

public class DefaultBasicConsumer<TMessage, TMessageHandler>
(
    ILogger<TMessageHandler> Logger,
    IServiceProvider ServiceProvider,
    IChannel Channel
)
    : AsyncDefaultBasicConsumer(Channel)
    where TMessage : class
    where TMessageHandler : class, IMessageHandler<TMessage>
{
    public override async Task HandleBasicDeliverAsync(
        string consumerTag,
        ulong deliveryTag,
        bool redelivered,
        string exchange,
        string routingKey,
        IReadOnlyBasicProperties properties,
        ReadOnlyMemory<byte> body,
        CancellationToken token)
    {
        string jsonMessage = Encoding.UTF8.GetString(body.ToArray());

        try
        {
            TMessage message = JsonSerializer.Deserialize<TMessage>(jsonMessage);//TODO добавить опции для десериализации

            Logger.LogInformation("Received: {Message}", message);

            using IServiceScope serviceScope = ServiceProvider.CreateScope();

            TMessageHandler handler = serviceScope.ServiceProvider.GetRequiredService<TMessageHandler>();

            if (await handler.Handle(message))
            {
                Logger.LogInformation("Message Handled: {Message}", message);

                await Channel.BasicAckAsync(deliveryTag, multiple: false);
            }
            else
            {
                Logger.LogWarning("Message Not Handled: {Message}", message);

                await Channel.BasicNackAsync(deliveryTag, multiple: false, requeue: true);
            }
        }
        catch (JsonException jsonException)
        {
            Logger.LogError(jsonException, @"Ошибка при десериализации сообщения {MessageType}
Body: {JsonMessage}",
                typeof(TMessage).Name, jsonMessage);

            await Channel.BasicNackAsync(deliveryTag, multiple: false, requeue: true);
        }
        catch (AlreadyClosedException ex)
        {
            Logger.LogError(ex, "Соединение закрыто. При обработке сообщения {MessageType}", typeof(TMessage).Name);

            throw;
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

            await Channel.BasicNackAsync(deliveryTag, multiple: false, requeue: true);
        }
    }
}
