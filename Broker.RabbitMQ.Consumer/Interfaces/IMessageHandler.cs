namespace Broker.RabbitMQ.Consumer.Interfaces;

public interface IMessageHandler<TMessage> where TMessage : class
{
    public Task<bool> Handle(TMessage message);
}
