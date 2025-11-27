using Broker.RabbitMQ.Settings;
using Microsoft.Extensions.Hosting;

namespace Broker.RabbitMQ;

public sealed record RabbitMQBuilder(IHostApplicationBuilder HostAppBuilder, RabbitMQSettings Settings);
