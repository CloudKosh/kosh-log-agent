using Docker.DotNet;
using KoshLogAgent.Fetcher;
using System.Collections.Concurrent;

namespace KoshLogAgent;

internal class ContainerLogService
{
    private readonly PushClient client;
    private readonly DockerLogFetcher logFetcher;
    private readonly DockerStatsFetcher statsFetcher;
    private readonly ConcurrentDictionary<string,Lazy<Task>> logCache;
    private readonly ConcurrentDictionary<string, Lazy<Task>> statCache;

    public ContainerLogService(PushClient client, DockerLogFetcher logFetcher, DockerStatsFetcher statsFetcher)
    {
        this.client = client;
        this.logFetcher = logFetcher;
        this.statsFetcher = statsFetcher;
        this.logCache = new ();
        statCache = new ();
    }

    internal void StartLogging(DockerClient client, string id, string state, string containerName)
    {
        var v = logCache.GetOrAdd(id, (k) => new (async () =>
        {
            try
            {
                await StartLoggingAsync(client, id, state, containerName);
            }
            catch (Exception ex)
            {
                Console.WriteLine(ex);
            }
            logCache.TryRemove(id, out var n);
        }));

        Task.Run(() => v.Value);

        var sv = statCache.GetOrAdd(id, (k) => new(async () =>
        {
            try
            {
                await StartStatsAsync(client, id, state, containerName);
            }
            catch (Exception ex)
            {
                Console.WriteLine(ex);
            }
            statCache.TryRemove(id, out var n);
        }));

        Task.Run(() => sv.Value);

    }

    private async Task<string> StartStatsAsync(DockerClient client, string containerID, string state, string containerName)
    {

        try
        {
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
                        memoryLimit = item.MemoryLimitBytes

                    }).ResponseAsText(false);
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
