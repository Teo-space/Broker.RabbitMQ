using RabbitMQ.Client;

namespace Broker.RabbitMQ.Factories;

/// <summary>
/// Фабрика каналов к RabbitMQ
/// </summary>
public static class ChannelFactory
{
    public static async Task<IChannel> GetChannelAsync(IConnection connection)
    {
        CreateChannelOptions createChannelOptions = new CreateChannelOptions(
            publisherConfirmationsEnabled: true,
            publisherConfirmationTrackingEnabled: true
        );

        IChannel channel = await connection.CreateChannelAsync(createChannelOptions);

        //Задаём prefetchCount
        await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 1, global: false);

        //TODO проверка канала

        return channel;
    }
}
