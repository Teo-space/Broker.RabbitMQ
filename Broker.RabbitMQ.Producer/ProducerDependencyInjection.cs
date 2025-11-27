using Broker.RabbitMQ.Producer.BackgroundServices;
using Broker.RabbitMQ.Producer.Interfaces;
using Broker.RabbitMQ.Producer.Managers;
using Broker.RabbitMQ.Producer.Producers;
using Broker.RabbitMQ.Topology;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Broker.RabbitMQ.Producer;

public static class ProducerDependencyInjection
{
    /// <summary>
    /// Добавляем интерфейс для прямой отправки сообщений типа IProducer<TMessage>
    /// </summary>
    public static RabbitMQBuilder AddProducer<TMessage>(this RabbitMQBuilder builder) where TMessage : class
    {
        builder.DeclareTopologyForPublisher<TMessage>();

        builder.HostAppBuilder.Services.AddSingleton<ChannelManager>();

        builder.HostAppBuilder.Services.AddSingleton<IProducer<TMessage>, ChannelManagerProducer<TMessage>>();

        return builder;
    }

    /// <summary>
    /// Добавляем Scoped фоновый сервис для отправки сообщений
    /// </summary>
    public static RabbitMQBuilder AddScopedProducerBackgroundService<TMessage, TScopedProducer>(this RabbitMQBuilder builder,
        int RepeatDelayMilliSeconds)
        where TMessage : class
        where TScopedProducer : class, IProducerBackgroundService<TMessage>
    {
        builder.DeclareTopologyForPublisher<TMessage>();

        builder.HostAppBuilder.Services.AddScoped<TScopedProducer>();

        builder.HostAppBuilder.Services.AddHostedService((IServiceProvider serviceProvider) =>
        {
            ILogger<TScopedProducer> logger = serviceProvider.GetService<ILogger<TScopedProducer>>();

            return new ProducerBackgroundService<TMessage, TScopedProducer>(
                serviceProvider, logger, builder.Settings, RepeatDelayMilliSeconds, IsScoped: true);
        });

        return builder;
    }

    /// <summary>
    /// Добавляем Singleton фоновый сервис для отправки сообщений
    /// </summary>
    public static RabbitMQBuilder AddSingletonProducerBackgroundService<TMessage, TSingletonProducer>(this RabbitMQBuilder builder,
        int RepeatDelayMilliSeconds)
        where TMessage : class
        where TSingletonProducer : class, IProducerBackgroundService<TMessage>
    {
        builder.DeclareTopologyForPublisher<TMessage>();

        builder.HostAppBuilder.Services.AddSingleton<TSingletonProducer>();

        builder.HostAppBuilder.Services.AddHostedService((IServiceProvider serviceProvider) =>
        {
            ILogger<TSingletonProducer> logger = serviceProvider.GetService<ILogger<TSingletonProducer>>();

            return new ProducerBackgroundService<TMessage, TSingletonProducer>(
                serviceProvider, logger, builder.Settings, RepeatDelayMilliSeconds, IsScoped: false);
        });

        return builder;
    }
}
