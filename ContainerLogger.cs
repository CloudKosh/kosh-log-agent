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

    internal void StartLogging(DockerClient client, string id, string state, IList<string> names)
    {
        var key = $"logger-task-{id}";
        Task.Run(() => cache.GetOrCreateAsync(key, async (k) =>
        {
            try
            {
                k.SlidingExpiration = TimeSpan.FromHours(1);
                await StartLoggingAsync(k, client, id, state, names);
                cache.Remove(k.Key);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, ex.Message);
            }
            return 1;
        }));
    }

    private async Task<string> StartLoggingAsync(ICacheEntry k, DockerClient client, string containerID, string state, IList<string> names)
    {

        try
        {

            using var stream = await client.Containers.GetContainerLogsAsync(containerID, false, new Docker.DotNet.Models.ContainerLogsParameters { Follow = true });

            var buffer = new byte[16 * 1024];

            while(true)
            {
                var r = await stream.ReadOutputAsync(buffer, 0, buffer.Length, CancellationToken.None);
                var len = r.Count;

                var data = Convert.ToBase64String(buffer, 0, len, Base64FormattingOptions.None);
                var eof = r.EOF;
                var time = DateTime.UtcNow;

                // try three times...
                RetryTask.Retry(() => 

                    this.client.Builder
                        .Put("log")
                        .Body(new {
                            containerID,
                            type=r.Target.ToString(),
                            names,
                            data,
                            eof,
                            time,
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
