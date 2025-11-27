using Broker.RabbitMQ.Producer.Interfaces;
using Broker.RabbitMQ.Producer.Managers;

namespace Broker.RabbitMQ.Producer.Producers;

internal sealed record ChannelManagerProducer<TMessage>(ChannelManager ChannelManager)
    : IProducer<TMessage>
    where TMessage : class
{
    public Task<bool> Publish(TMessage message)
    {
        return ChannelManager.Publish(message);
    }
}
