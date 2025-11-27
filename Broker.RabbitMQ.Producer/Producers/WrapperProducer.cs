using Broker.RabbitMQ.Producer.Interfaces;
using Broker.RabbitMQ.Routing;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;
using System.Text;
using System.Text.Json;

namespace Broker.RabbitMQ.Producer.Producers;

internal sealed record WrapperProducer<TMessage>
(
    ILogger<WrapperProducer<TMessage>> Logger,
    IChannel Channel
)
    : IProducer<TMessage> where TMessage : class
{
    public async Task<bool> Publish(TMessage message)
    {
        try
        {
            string jsonMessage = JsonSerializer.Serialize(message);

            byte[] body = Encoding.UTF8.GetBytes(jsonMessage);

            await Channel.BasicPublishAsync(
                exchange: Router.GetExchangeName<TMessage>(),
                routingKey: string.Empty,
                mandatory: true,
                body: body);

            Logger.LogInformation("Published: {Message}", message);

            return true;
        }
        catch (JsonException jsonException)
        {
            Logger.LogError(jsonException, @"Ошибка при сериализации сообщения {MessageType}", typeof(TMessage).Name);

            return false;
        }
        catch (PublishException publishException)
        {
            Logger.LogError(publishException, "Ошибка публикации сообщения {MessageType}", typeof(TMessage).Name);

            return false;
        }
        catch (RabbitMQClientException rabbitMQClientException)
        {
            Logger.LogError(rabbitMQClientException, "Ошибка клиента RabbitMQ");

            return false;
        }
    }
}
