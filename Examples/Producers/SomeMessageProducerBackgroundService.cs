using Broker.RabbitMQ.Messages;
using Broker.RabbitMQ.Producer.Interfaces;
using Microsoft.Extensions.Hosting;

namespace Examples.Producers;

internal class SomeMessageProducerBackgroundService(IServiceProvider ServiceProvider, IProducer<SomeMessage> Producer)
    : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        Console.WriteLine("ProducerBackgroundService Started");

        while (stoppingToken.IsCancellationRequested == false)
        {
            await Task.Delay(1);

            for (int orderId = 1; orderId < 100; orderId++)
            {
                await Task.Delay(1);

                SomeMessage someMessage = new SomeMessage(orderId, DateTime.Now, orderId.ToString());

                await Producer.Publish(someMessage);

                Console.WriteLine($"Published : {someMessage}");
            }
        }
    }
}
