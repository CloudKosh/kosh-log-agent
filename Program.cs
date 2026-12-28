using KoshLogAgent.Fetcher;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;


namespace KoshLogAgent;

internal class Program
{
    static void Main(string[] args)
    {

        var builder = Host.CreateDefaultBuilder(args); // or HostApplicationBuilder.Create(args); in newer versions

        builder.ConfigureServices((hostContext, services) =>
        {
            services.AddMemoryCache();

            // Register your services here
            services.AddHostedService<DockerListener>();
            services.AddSingleton<DockerService>();
            services.AddSingleton<PushClient>();
            services.AddSingleton<ContainerLogService>();
            services.AddSingleton<DockerStatsFetcher>();
            services.AddSingleton<DockerLogFetcher>();
        });

        var host = builder.Build();

        // Run your application logic
        host.Run();
    }

}
