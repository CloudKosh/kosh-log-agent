using Docker.DotNet;
using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Logging;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace DockerLogStoreAgent;

internal class ContainerLogger
{
    private readonly PushClient client;
    private readonly IMemoryCache cache;
    private readonly ILogger<DockerListener> logger;

    public ContainerLogger(PushClient client, IMemoryCache cache, ILogger<DockerListener> logger)
    {
        this.client = client;
        this.cache = cache;
        this.logger = logger;
    }

    internal void StartLogging(DockerClient client, string id, string state, string containerName)
    {
        var key = $"logger-task-{id}";
        Task.Run(() => cache.GetOrCreateAsync(key, async (k) =>
        {
            try
            {
                k.SlidingExpiration = TimeSpan.FromHours(1);
                await StartLoggingAsync(k, client, id, state, containerName);
                cache.Remove(k.Key);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, ex.Message);
            }
            return 1;
        }));
    }

    private async Task<string> StartLoggingAsync(ICacheEntry k, DockerClient client, string containerID, string state, string containerName)
    {

        try
        {
            var follower = new DockerLogFollower(containerID);
            await foreach(var item in follower.FollowAsync())
            {

                // try three times...
                RetryTask.Retry(() => 

                    this.client.Builder
                        .Put("log")
                        .Body(new {
                            containerID,
                            type=item.Stream.ToString(),
                            container = containerName,
                            lines = item.Lines,
                            time = item.Timestamp,
                        }).ResponseAsText()
                );
            }
            
        }
        catch (Exception ex)
        {
            System.Diagnostics.Debug.WriteLine(ex);
        }
        return "done";
    }
}
