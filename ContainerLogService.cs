using Docker.DotNet;
using KoshLogAgent.Fetcher;
using System.Collections.Concurrent;
using System.Text.Json;

namespace KoshLogAgent;

internal class ContainerLogService
{
    private readonly PushClient client;
    private readonly DockerLogFetcher logFetcher;
    private readonly DockerStatsFetcher statsFetcher;
    private readonly LongRunningTask logTasks;
    private readonly LongRunningTask statsTasks;

    public ContainerLogService(PushClient client, DockerLogFetcher logFetcher, DockerStatsFetcher statsFetcher)
    {
        this.client = client;
        this.logFetcher = logFetcher;
        this.statsFetcher = statsFetcher;
        this.logTasks = new ();
        statsTasks = new ();
    }

    internal void StartLogging(DockerClient client, string id, string state, string containerName)
    {
        logTasks.Run(id, (k) => StartLoggingAsync(client, id, state, containerName));
        statsTasks.Run(id, (k) => StartStatsAsync(client, id, state, containerName));
    }

    private async Task<string> StartStatsAsync(DockerClient client, string containerID, string state, string containerName)
    {
        try
        {
            var options = new JsonSerializerOptions { DefaultIgnoreCondition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull };
            await foreach (var item in statsFetcher.SampleStatsAsync(containerID))
            {

                // try three times...
                // RetryTask.Retry(async () =>
                await this.client.Builder
                    .Put("metrics")
                    .Body(new
                    {
                        containerID,
                        container = containerName,
                        status = state,
                        time = item.Timestamp,
                        cpu = item.AvgCpuPercent,
                        memory = item.MemoryPercent,
                        memoryUsed = item.MemoryUsedBytes,
                        memoryLimit = item.MemoryLimitBytes,
                        started = item.StartedAt,
                        created = item.CreatedAt,
                        version = item.Version
                    }, options).ResponseAsText(false);
            }

        }
        catch (Exception ex)
        {
            Console.WriteLine(ex);
        }
        return "done";
    }

    private async Task<string> StartLoggingAsync(DockerClient client, string containerID, string state, string containerName)
    {

        try
        {
            await foreach(var item in logFetcher.FollowAsync(containerID))
            {

                // try three times...
                //RetryTask.Retry(async () => 

                if (!item.Lines.Any()) {
                    continue;
                }

                await this.client.Builder
                    .Put("logs")
                    .Body(new
                    {
                        containerID,
                        type = item.Stream.ToString(),
                        container = containerName,
                        lines = item.Lines,
                        time = item.Timestamp,
                    }).ResponseAsText(false);
                //);
            }
            
        }
        catch (Exception ex)
        {
            Console.WriteLine(ex);
        }
        return "done";
    }
}
