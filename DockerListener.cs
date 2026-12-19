using Docker.DotNet;
using Docker.DotNet.Models;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using System.Diagnostics.SymbolStore;

namespace DockerLogStoreAgent;

internal class DockerListener : BackgroundService
{
    private readonly ILogger<DockerListener> logger;
    private readonly PushClient pushClient;
    private readonly ContainerLogger containerLogger;

    public DockerListener(ILogger<DockerListener> logger, PushClient pushClient, ContainerLogger containerLogger)
    {
        this.logger = logger;
        this.pushClient = pushClient;
        this.containerLogger = containerLogger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await FetchDockerContainers(stoppingToken);
            }
            catch (Exception ex)
            {
                Console.WriteLine(ex.ToString());
                this.logger.LogError(ex, ex.Message);
                await Task.Delay(15000);
            }
        }
    }

    private async Task FetchDockerContainers(CancellationToken stoppingToken)
    {
        DockerClient client = new DockerClientConfiguration(
           new Uri("unix:///var/run/docker.sock"))
          .CreateClient();

        // since we may be inside a container
        // we should get system info from the docker host

        Console.WriteLine("Docker connected");
        var systemInfo = await client.System.GetSystemInfoAsync();

        Console.WriteLine($"System Name: {systemInfo.Name}");

        pushClient.SetHostName(systemInfo.Name);

        while (!stoppingToken.IsCancellationRequested)
        {

            try
            {
                await ReportContainerStatsAsync(systemInfo, client, stoppingToken);
            }
            catch (Exception ex)
            {
                Console.WriteLine(ex.ToString());
                this.logger.LogError(ex, ex.Message);
            }

            // start logging
            await Task.Delay(5000);
        }
    }

    private async Task ReportContainerStatsAsync(SystemInfoResponse systemInfo, DockerClient client, CancellationToken stoppingToken)
    {
        var list = await client.Containers
                   .ListContainersAsync(new Docker.DotNet.Models.ContainersListParameters
                   {
                       All = true,
                       Size = true
                   }, stoppingToken);

        foreach (var container in list)
        {
            var containerName = GetName(container);

            if (container.Labels.TryGetValue("log-agent.ignore", out var v))
            {
                if (v.Contains("true", StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }
            }

            containerLogger.StartLogging(client, container.ID, container.State, containerName);

        }
    }

    private string GetName(ContainerListResponse container)
    {
        var Labels = container.Labels;
        var Names = container.Names;
        var Id = container.ID;
        if (Labels is not null &&
                Labels.TryGetValue("com.docker.compose.project", out var project) &&
                Labels.TryGetValue("com.docker.compose.service", out var service))
        {
            return $"{project}/{service}";
        }
        return Names.Count > 0
                ? Names[0].TrimStart('/')
                : Id[..12];
    }
}
