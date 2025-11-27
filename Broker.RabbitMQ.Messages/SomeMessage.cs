namespace Broker.RabbitMQ.Messages;

public sealed record SomeMessage(int Id, DateTime Date, string Name);
