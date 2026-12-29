using Docker.DotNet;
using Docker.DotNet.Models;
using KoshLogAgent.Fetcher;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using System.Diagnostics.SymbolStore;

namespace KoshLogAgent;

internal class DockerListener : BackgroundService
{
    private readonly DockerClient client;
    private readonly PushClient pushClient;
    private readonly ContainerLogService containerLogger;

    public DockerListener(
        DockerService dockerService,
        PushClient pushClient,
        ContainerLogService containerLogger)
    {
        this.client = dockerService.DockerClient;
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
                await Task.Delay(15000);
            }
        }
    }

    private async Task FetchDockerContainers(CancellationToken stoppingToken)
    {

        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(5));
        // since we may be inside a container
        // we should get system info from the docker host

        Console.WriteLine("Docker connected");
        var systemInfo = await client.System.GetSystemInfoAsync();

        Console.WriteLine($"System Name: {systemInfo.Name}");

        pushClient.SetHostName(systemInfo.Name);

        while (await timer.WaitForNextTickSafeAsync(stoppingToken))
        {

            try
            {
                await ReportContainerStatsAsync(systemInfo, client, stoppingToken);
            }
            catch (Exception ex)
            {
                Console.WriteLine(ex.ToString());
            }

        }
    }

    private async Task ReportContainerStatsAsync(SystemInfoResponse systemInfo, DockerClient client, CancellationToken stoppingToken)
    {
        await pushClient.Login();

        var list = await client.Containers
                   .ListContainersAsync(new Docker.DotNet.Models.ContainersListParameters
                   {
                       All = true,
                       Size = true
                   }, stoppingToken);

        foreach (var container in list)
        {
            var containerName = GetName(container);

            if (container.Labels.TryGetValue("kosh-log-agent.ignore", out var v))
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
