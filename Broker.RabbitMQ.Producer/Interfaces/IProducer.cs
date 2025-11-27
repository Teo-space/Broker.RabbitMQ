namespace Broker.RabbitMQ.Producer.Interfaces;

public interface IProducer<TMessage> where TMessage : class
{
    public Task<bool> Publish(TMessage message);

}
