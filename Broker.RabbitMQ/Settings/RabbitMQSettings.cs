namespace Broker.RabbitMQ.Settings;

public sealed record RabbitMQSettings
{
    public ConnectionSettings ConnectionSettings { get; set; }

    //Другие настройки:

}
