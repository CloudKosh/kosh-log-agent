using Docker.DotNet;
using Docker.DotNet.Models;

namespace DockerLogStoreAgent;

internal class StatLogger
{
    private readonly PushClient client;
    private readonly ContainerLogger containerLogger;

    public StatLogger(PushClient client, ContainerLogger containerLogger)
    {
        this.client = client;
        this.containerLogger = containerLogger;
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

    internal async Task ReportContainerStatsAsync(SystemInfoResponse systemInfo, DockerClient client, CancellationToken stoppingToken)
    {
        // report ping
        var list = await client.Containers
            .ListContainersAsync(new Docker.DotNet.Models.ContainersListParameters
            {
                All = true,
                Size = true
            }, stoppingToken);

        foreach (var container in list)
        {

            var containerName = GetName(container);

            containerLogger.StartLogging(client, container.ID, container.State, containerName);

            if (container.State == "running")
            {
                // get all processes...
                var processList = await client.Containers.ListProcessesAsync(container.ID, new ContainerListProcessesParameters
                {

                }, stoppingToken);

                var time = DateTime.UtcNow;

                try
                {

                    await this.client.Builder.Put("metrics")
                        .Body(new
                        {
                            id = container.ID,
                            container = containerName,
                            names = container.Names,
                            state = container.State,
                            status = container.Status,
                            command = container.Command,
                            image = container.Image,
                            imageID = container.ImageID,
                            sizeRootFs = container.SizeRootFs,
                            sizeRw = container.SizeRw,
                            totalMemory = systemInfo.MemTotal,
                            cpu = systemInfo.NCPU,
                            time,
                            ports = container.Ports.Select((p) => new
                            {
                                @private = p.PrivatePort,
                                @public = p.PublicPort,
                                ip = p.IP,
                                type = p.Type,
                            }),
                            processes = processList.Processes
                        })
                        .ResponseAsText();
                } catch (Exception ex)
                {
                    System.Diagnostics.Debug.WriteLine(ex);
                }

                continue;
            }
            try
            {
                var time = DateTime.UtcNow;
                await this.client.Builder.Put("stats")
                    .Body(new
                    {
                        id = container.ID,
                        names = container.Names,
                        state = container.State,
                        status = container.Status,
                        command = container.Command,
                        image = container.Image,
                        imageID = container.ImageID,
                        sizeRootFs = container.SizeRootFs,
                        sizeRw = container.SizeRw,
                        totalMemory = systemInfo.MemTotal,
                        cpu = systemInfo.NCPU,
                        time,
                    })
                    .ResponseAsText();
            }
            catch (Exception ex)
            {
                System.Diagnostics.Debug.WriteLine(ex);
            }
        }

    }

}
