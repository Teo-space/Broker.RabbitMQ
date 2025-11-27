namespace Broker.RabbitMQ.Messages.Offers;

public sealed record LogEntry
{
    public string DetailMaker { get; set; }
    public string DetailNumber { get; set; }
    public string Description { get; set; }
    public string ErrorMessage { get; set; }

    public int ApplicationId { get; set; }

    public int UserId { get; set; }

    public string HostName { get; set; }
}
