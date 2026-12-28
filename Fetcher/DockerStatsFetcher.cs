using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Net;
using System.Net.Http;
using System.Net.Http.Json;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;

namespace KoshLogAgent.Fetcher;

public readonly record struct ContainerStatsSample(
    string ContainerId,
    DateTimeOffset Timestamp,
    double AvgCpuPercent,
    ulong MemoryUsedBytes,
    ulong MemoryLimitBytes,
    double MemoryPercent
);

public sealed class DockerStatsFetcher
{
    private sealed record HttpStreamLease(Stream Stream, HttpResponseMessage Response) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            await Stream.DisposeAsync();
            Response.Dispose();
        }
    }

    private readonly record struct CpuBaseline(ulong TotalUsage, ulong SystemCpuUsage);

    private readonly DockerService dockerService;
    private readonly HttpClient client;
    private readonly ConcurrentDictionary<string, Lazy<Task>> cache = new ConcurrentDictionary<string, Lazy<Task>>();

    public DockerStatsFetcher(
        DockerService dockerService)
    {
        this.dockerService = dockerService;
        this.client = dockerService.DockerHttpClient;
    }

    public async IAsyncEnumerable<ContainerStatsSample> SampleStatsAsync(
        string containerID,
        TimeSpan? interval = null,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        CpuBaseline? baseline = null;
        using var timer = new PeriodicTimer(interval ?? TimeSpan.FromSeconds(5));

        var initial = await FetchStatsSnapshotAsync(containerID, cancellationToken);
        if (initial is not null && initial.CpuStats.SystemCpuUsage > 0)
        {
            baseline = new CpuBaseline(
                initial.CpuStats.CpuUsage.TotalUsage,
                initial.CpuStats.SystemCpuUsage);
        }
        else if (await IsContainerRunningAsync(containerID, cancellationToken) == false)
        {
            yield break;
        }

        while (await WaitForNextTickSafeAsync(timer, cancellationToken))
        {
            var raw = await FetchStatsSnapshotAsync(containerID, cancellationToken);

            if (raw is null || raw.CpuStats.SystemCpuUsage == 0)
            {
                if (await IsContainerRunningAsync(containerID, cancellationToken) == false)
                    yield break;

                baseline = null;
                continue;
            }

            ulong currentTotal = raw.CpuStats.CpuUsage.TotalUsage;
            ulong currentSystem = raw.CpuStats.SystemCpuUsage;

            if (baseline is not { } prev ||
                currentTotal < prev.TotalUsage ||
                currentSystem <= prev.SystemCpuUsage)
            {
                baseline = new CpuBaseline(currentTotal, currentSystem);
                continue;
            }

            ulong cpuDelta = currentTotal - prev.TotalUsage;
            ulong systemDelta = currentSystem - prev.SystemCpuUsage;

            int onlineCpus = raw.CpuStats.OnlineCpus > 0
                ? raw.CpuStats.OnlineCpus
                : raw.CpuStats.CpuUsage.PercpuUsage?.Count ?? 1;

            double avgCpuPercent = ((double)cpuDelta / systemDelta) * onlineCpus * 100.0;
            baseline = new CpuBaseline(currentTotal, currentSystem);

            ulong cacheBytes = 0;
            if (raw.MemoryStats.Stats is not null &&
                !raw.MemoryStats.Stats.TryGetValue("inactive_file", out cacheBytes))
            {
                raw.MemoryStats.Stats.TryGetValue("cache", out cacheBytes);
            }

            ulong usedMemory = raw.MemoryStats.Usage > cacheBytes
                ? raw.MemoryStats.Usage - cacheBytes
                : raw.MemoryStats.Usage;

            ulong limitMemory = raw.MemoryStats.Limit;
            double memoryPercent = limitMemory > 0
                ? ((double)usedMemory / limitMemory) * 100.0
                : 0.0;

            yield return new ContainerStatsSample(
                ContainerId: containerID,
                Timestamp: DateTimeOffset.UtcNow,
                AvgCpuPercent: Math.Round(avgCpuPercent, 2),
                MemoryUsedBytes: usedMemory,
                MemoryLimitBytes: limitMemory,
                MemoryPercent: Math.Round(memoryPercent, 2)
            );
        }
    }

    private async Task<OneShotStatsResponse?> FetchStatsSnapshotAsync(string containerID, CancellationToken cancellationToken)
    {
        string url = $"/containers/{containerID}/stats?stream=false&one-shot=true";

        try
        {
            using var response = await client.GetAsync(url, cancellationToken);
            if (response.StatusCode is HttpStatusCode.NotFound or HttpStatusCode.Conflict)
                return null;

            response.EnsureSuccessStatusCode();
            return await response.Content.ReadFromJsonAsync<OneShotStatsResponse>(cancellationToken);
        }
        catch
        {
            return null;
        }
    }

    private async Task<bool?> IsContainerRunningAsync(string containerID, CancellationToken cancellationToken)
    {
        try
        {
            using var response = await client.GetAsync($"/containers/{containerID}/json", cancellationToken);
            if (response.StatusCode == HttpStatusCode.NotFound)
                return false;

            if (!response.IsSuccessStatusCode)
                return null;

            var inspect = await response.Content.ReadFromJsonAsync<ContainerInspectResponse>(cancellationToken);
            return inspect?.State.Running;
        }
        catch
        {
            return null;
        }
    }

    private static async ValueTask<bool> WaitForNextTickSafeAsync(
        PeriodicTimer timer,
        CancellationToken cancellationToken)
    {
        try
        {
            return await timer.WaitForNextTickAsync(cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return false;
        }
    }

    private sealed record ContainerInspectResponse(
        [property: JsonPropertyName("State")] ContainerStateInfo State
    );

    private sealed record ContainerStateInfo(
        [property: JsonPropertyName("Running")] bool Running
    );

    private sealed record OneShotStatsResponse(
        [property: JsonPropertyName("cpu_stats")] CpuStats CpuStats,
        [property: JsonPropertyName("memory_stats")] MemoryStats MemoryStats
    );

    private sealed record CpuStats(
        [property: JsonPropertyName("cpu_usage")] CpuUsage CpuUsage,
        [property: JsonPropertyName("system_cpu_usage")] ulong SystemCpuUsage,
        [property: JsonPropertyName("online_cpus")] int OnlineCpus
    );

    private sealed record CpuUsage(
        [property: JsonPropertyName("total_usage")] ulong TotalUsage,
        [property: JsonPropertyName("percpu_usage")] List<ulong>? PercpuUsage
    );

    private sealed record MemoryStats(
        [property: JsonPropertyName("usage")] ulong Usage,
        [property: JsonPropertyName("limit")] ulong Limit,
        [property: JsonPropertyName("stats")] Dictionary<string, ulong>? Stats
    );
}
