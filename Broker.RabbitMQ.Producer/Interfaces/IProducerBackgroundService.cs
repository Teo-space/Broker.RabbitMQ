namespace Broker.RabbitMQ.Producer.Interfaces;
public interface IProducerBackgroundService<TMessage> where TMessage : class
{
    public Task ExecuteAsync(IProducer<TMessage> producer, CancellationToken stoppingToken);
}
