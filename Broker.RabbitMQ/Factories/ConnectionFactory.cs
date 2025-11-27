using Broker.RabbitMQ.Settings;
using RabbitMQ.Client;

namespace Broker.RabbitMQ.Factories;

/// <summary>
/// Фабрика подключений к RabbitMQ
/// </summary>
public static class ConnectionFactory
{
    public static Task<IConnection> GetConnectionAsync(RabbitMQSettings Settings)
    {
        return GetConnectionAsync(Settings.ConnectionSettings.HostName, Settings.ConnectionSettings.UserName, Settings.ConnectionSettings.Password);
    }

    public static async Task<IConnection> GetConnectionAsync(string hostName, string userName, string password)
    {
        global::RabbitMQ.Client.ConnectionFactory factory = new global::RabbitMQ.Client.ConnectionFactory//TODO config
        {
            HostName = hostName,
            UserName = userName,
            Password = password,

            AutomaticRecoveryEnabled = true,
            TopologyRecoveryEnabled = true
        };

        //TODO Connection manager
        IConnection connection = await factory.CreateConnectionAsync();

        //TODO проверка подключения

        return connection;
    }
}
