using Broker.RabbitMQ.Consumer.BackgroundServices;
using Broker.RabbitMQ.Consumer.Interfaces;
using Broker.RabbitMQ.Topology;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Broker.RabbitMQ.Consumer;

public static class ConsumerDependencyInjection
{
    /// <summary>
    /// Добавляем обработчик сообщений типа TMessage
    /// </summary>
    public static RabbitMQBuilder AddMessageHandler<TMessage, TMessageHandler>(this RabbitMQBuilder builder, string serviceName)
        where TMessage : class
        where TMessageHandler : class, IMessageHandler<TMessage>
    {
        builder.DeclareTopologyForConsumer<TMessage>(serviceName);

        builder.HostAppBuilder.Services.AddScoped<TMessageHandler>();

        builder.HostAppBuilder.Services.AddHostedService((IServiceProvider serviceProvider) =>
        {
            ILogger<TMessageHandler> logger = serviceProvider.GetService<ILogger<TMessageHandler>>();

            return new ConsumerBackgroundService<TMessage, TMessageHandler>(serviceProvider, logger, serviceName, builder.Settings);
        });

        return builder;
    }
}
