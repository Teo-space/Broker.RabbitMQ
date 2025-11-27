using Broker.RabbitMQ.Factories;
using Broker.RabbitMQ.Routing;
using Broker.RabbitMQ.Settings;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;
using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;
using ConnectionFactory = Broker.RabbitMQ.Factories.ConnectionFactory;

namespace Broker.RabbitMQ.Producer.Managers;

internal sealed record ChannelManager(ILogger<ChannelManager> Logger, RabbitMQSettings Settings)
{
    private static IConnection Connection { get; set; }
    private static ConcurrentQueue<IChannel> ReadyToUseChannels { get; } = new ConcurrentQueue<IChannel>();
    private static ConcurrentDictionary<IChannel, bool> Channels { get; } = new ConcurrentDictionary<IChannel, bool>();

    const int ChannelLimit = 8;

    private int ChannelAwaitingTimeout = 3000;
    private int ChannelAwaitingStep = 5;

    private async Task<IChannel> GetChannelAsync()
    {
        if (Connection == null)
        {
            Connection = await ConnectionFactory.GetConnectionAsync(Settings);
        }

        if (Connection.IsOpen == false)
        {
            Connection = await ConnectionFactory.GetConnectionAsync(Settings);
        }

        if (ReadyToUseChannels.TryDequeue(out IChannel Channel))
        {
            if (Channel.IsOpen == false)
            {
                Channels.Remove(Channel, out bool value);

                Channel = await ChannelFactory.GetChannelAsync(Connection);

                Channels[Channel] = true;
            }

            return Channel;
        }
        else if (Channels.Count < ChannelLimit)
        {
            Channel = await ChannelFactory.GetChannelAsync(Connection);

            Channels[Channel] = true;

            return Channel;
        }
        else
        {
            int awaitedMS = 0;

            while (awaitedMS < ChannelAwaitingTimeout)
            {
                await Task.Delay(ChannelAwaitingStep);

                awaitedMS += ChannelAwaitingStep;

                if (ReadyToUseChannels.TryDequeue(out Channel))
                {
                    if (Channel.IsOpen == false)
                    {
                        Channels.Remove(Channel, out bool value);

                        Channel = await ChannelFactory.GetChannelAsync(Connection);

                        Channels[Channel] = true;
                    }

                    return Channel;
                }
            }

            return default;
        }
    }

    private void ReturnChannelAsync(IChannel channel)
    {
        if (channel == null)
        {
            return;
        }

        if (channel.IsOpen)
        {
            ReadyToUseChannels.Enqueue(channel);
        }
        else
        {
            Channels.Remove(channel, out bool value);
        }
    }

    public async Task<bool> Publish<TMessage>(TMessage message) where TMessage : class
    {
        IChannel channel = default;
        try
        {
            channel = await GetChannelAsync();
            if (channel is null)
            {
                Logger.LogError("Не удалось получить канал для подключения к RabbitMQ");

                return false;
            }

            string jsonMessage = JsonSerializer.Serialize(message);

            byte[] body = Encoding.UTF8.GetBytes(jsonMessage);

            await channel.BasicPublishAsync(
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
            Logger.LogError(publishException, "Ошибка публикации сообщения");

            return false;
        }
        catch (RabbitMQClientException rabbitMQClientException)
        {
            Logger.LogError(rabbitMQClientException, "Ошибка клиента RabbitMQ");

            return false;
        }
        finally
        {
            ReturnChannelAsync(channel);
        }
    }
}
