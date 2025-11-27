namespace Broker.RabbitMQ.Routing;

public static class Router
{
    /// <summary>
    /// Формирование наименования обменника
    /// </summary>
    public static string GetExchangeName<TMessage>() where TMessage : class
    {
        return GetMessageName<TMessage>();
    }

    /// <summary>
    /// Формирование наименования очереди
    /// </summary>
    public static string GetQueueName<TMessage>(string serviceName) where TMessage : class
    {
        return $"{serviceName}.{GetMessageName<TMessage>()}";
    }

    public static string GetMessageName<TMessage>() where TMessage : class
    {
        return string.IsNullOrWhiteSpace(typeof(TMessage).Namespace)
            ? $"{typeof(TMessage).Name}"
            : $"{typeof(TMessage).Namespace}.{typeof(TMessage).Name}";
    }
}
