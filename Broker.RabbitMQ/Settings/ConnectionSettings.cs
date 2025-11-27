namespace Broker.RabbitMQ.Settings;

public sealed record ConnectionSettings
{
    public string HostName { get; set; }
    public string UserName { get; set; }
    public string Password { get; set; }
}
