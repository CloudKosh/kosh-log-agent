using Docker.DotNet;
using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Logging;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace DockerLogStoreAgent;

internal class ContainerLogger
{
    private readonly PushClient client;
    private readonly ConcurrentDictionary<string,Lazy<Task>> logCache;
    private readonly ConcurrentDictionary<string, Lazy<Task>> statCache;

    public ContainerLogger(PushClient client)
    {
        this.client = client;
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

        v = statCache.GetOrAdd(id, (k) => new(async () =>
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

        Task.Run(() => v.Value);

    }

    private async Task<string> StartStatsAsync(DockerClient client, string containerID, string state, string containerName)
    {

        try
        {
            var follower = new DockerLogFollower(containerID);
            await foreach (var item in follower.SampleStatsAsync())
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
            var follower = new DockerLogFollower(containerID);
            await foreach(var item in follower.FollowAsync())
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
