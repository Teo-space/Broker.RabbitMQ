using Broker.RabbitMQ.Messages;
using Broker.RabbitMQ.Producer.Interfaces;

namespace Examples.Producers;

internal sealed record SomeMessageScopedProducerService : IProducerBackgroundService<SomeMessage>
{
    private const int HeartBitDelay = 30;//M\s

    public async Task ExecuteAsync(IProducer<SomeMessage> producer, CancellationToken stoppingToken)
    {
        while (stoppingToken.IsCancellationRequested == false)
        {
            await Task.Delay(HeartBitDelay);

            for (int orderId = 1; orderId < 100; orderId++)
            {
                await Task.Delay(1);

                SomeMessage someMessage = new SomeMessage(orderId, DateTime.Now, orderId.ToString());

                await producer.Publish(someMessage);

                Console.WriteLine($"Published : {someMessage}");
            }
        }
    }
}
