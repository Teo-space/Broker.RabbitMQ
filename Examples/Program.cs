using Broker.RabbitMQ;
using Broker.RabbitMQ.Consumer;
using Broker.RabbitMQ.Messages;
using Broker.RabbitMQ.Producer;
using Broker.RabbitMQ.Settings;
using Examples.Consumers;
using Examples.Producers;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

Console.WriteLine("Start");

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddLogging();

builder
    .AddRabbitMQ(options => options.ConnectionSettings = new ConnectionSettings
    {
        HostName = "192.168.219.45",
        UserName = "guest",
        Password = "guest"
    })
    .AddMessageHandler<SomeMessage, SomeMessageHandler>(ServicesNames.TestService)
    //.AddSingletonProducerBackgroundService<SomeMessage, SomeMessageSingletonProducerService>(RepeatDelayMilliSeconds: 25)
    .AddProducer<SomeMessage>()
    .HostAppBuilder.Services.AddHostedService<SomeMessageProducerBackgroundService>();

var host = builder.Build();

Console.WriteLine("RunAsync");

await host.RunAsync();