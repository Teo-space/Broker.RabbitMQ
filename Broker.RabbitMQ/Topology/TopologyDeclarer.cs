using Broker.RabbitMQ;
using Broker.RabbitMQ.Factories;
using Broker.RabbitMQ.Routing;
using RabbitMQ.Client;

namespace Broker.RabbitMQ.Topology;

public static class TopologyDeclarer
{
    public static void DeclareTopologyForPublisher<TMessage>(this RabbitMQBuilder builder) where TMessage : class
    {
        using IConnection connection = Factories.ConnectionFactory.GetConnectionAsync(builder.Settings).GetAwaiter().GetResult();

        using IChannel channel = ChannelFactory.GetChannelAsync(connection).GetAwaiter().GetResult();

        channel.DeclareTopologyForPublisher<TMessage>();
    }

    public static void DeclareTopologyForPublisher<TMessage>(this IChannel channel) where TMessage : class
    {
        channel.DeclareExchange(Router.GetExchangeName<TMessage>());
    }

    public static void DeclareTopologyForConsumer<TMessage>(this RabbitMQBuilder builder, string ServiceName) where TMessage : class
    {
        using IConnection connection = Factories.ConnectionFactory.GetConnectionAsync(builder.Settings).GetAwaiter().GetResult();

        using IChannel channel = ChannelFactory.GetChannelAsync(connection).GetAwaiter().GetResult();

        channel.DeclareTopologyForConsumer<TMessage>(ServiceName);
    }

    public static void DeclareTopologyForConsumer<TMessage>(this IChannel channel, string ServiceName) where TMessage : class
    {
        channel.DeclareExchange(Router.GetExchangeName<TMessage>());

        channel.DeclareQueue(Router.GetQueueName<TMessage>(ServiceName));

        channel.DeclareBind(Router.GetExchangeName<TMessage>(), Router.GetQueueName<TMessage>(ServiceName));
    }

    private static void DeclareExchange(this IChannel channel, string exchangeName)
    {
        channel.ExchangeDeclareAsync(
            exchange: exchangeName,
            type: ExchangeType.Fanout,
            durable: true,
            autoDelete: false)
            .GetAwaiter()
            .GetResult();
    }

    private static void DeclareQueue(this IChannel channel, string queueName)
    {
        channel.QueueDeclareAsync(
            queue: queueName,
            durable: false,
            exclusive: false,
            autoDelete: false,
            arguments: null
        )
        .GetAwaiter()
        .GetResult();
    }

    private static void DeclareBind(this IChannel channel, string exchangeName, string queueName)
    {
        channel.QueueBindAsync(
            queue: queueName,
            exchange: exchangeName,
            routingKey: string.Empty
        )
        .GetAwaiter()
        .GetResult();
    }
}
