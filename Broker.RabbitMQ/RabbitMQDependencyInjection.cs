using Broker.RabbitMQ.Settings;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Broker.RabbitMQ;
public static class RabbitMQDependencyInjection
{
    /// <summary>
    /// Добавляем RabbitMQ и продолжаем с RabbitMQBuilder
    /// </summary>
    public static RabbitMQBuilder AddRabbitMQ(this IHostApplicationBuilder builder, Action<RabbitMQSettings> options = default)
    {
        IConfigurationSection settingsSection = builder.Configuration.GetSection(nameof(RabbitMQSettings));

        builder.Services.AddOptions<RabbitMQSettings>().Bind(settingsSection);

        RabbitMQSettings settings = settingsSection?.Get<RabbitMQSettings>() ?? new RabbitMQSettings();

        if (options is not null)
        {
            options(settings);
        }

        builder.Services.AddSingleton(settings);

        return new RabbitMQBuilder(builder, settings);
    }
}
