using Broker.RabbitMQ.Consumer.Interfaces;
using Broker.RabbitMQ.Messages;

namespace Examples.Consumers;

public sealed record SomeMessageHandler : IMessageHandler<SomeMessage>
{
    public async Task<bool> Handle(SomeMessage message)
    {
        Console.WriteLine($"Received: {message}");

        return true;
    }
}
