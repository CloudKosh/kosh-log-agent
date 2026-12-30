using System;
using System.Collections.Generic;
using System.Globalization;
using System.Net;
using System.Net.Http;
using System.Net.Http.Json;
using System.Runtime.CompilerServices;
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
    double MemoryPercent,
    DateTimeOffset? CreatedAt,
    DateTimeOffset? StartedAt
);

public sealed class DockerStatsFetcher
{
    private readonly record struct CpuBaseline(ulong TotalUsage, ulong SystemCpuUsage);

    private readonly HttpClient client;

    public DockerStatsFetcher(DockerService dockerService)
    {
        this.client = dockerService.DockerHttpClient;
    }

    public async IAsyncEnumerable<ContainerStatsSample> SampleStatsAsync(
        string containerID,
        TimeSpan? interval = null,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        CpuBaseline? baseline = null;
        DateTimeOffset? pendingCreatedAt = null;
        DateTimeOffset? pendingStartedAt = null;
        bool metadataSent = false;

        using var timer = new PeriodicTimer(interval ?? TimeSpan.FromSeconds(5));

        var initialInspect = await InspectContainerAsync(containerID, cancellationToken);
        if (initialInspect is { State.Running: false })
            yield break;

        if (initialInspect is { State.Running: true })
        {
            pendingCreatedAt = ParseDockerTimestamp(initialInspect.Created);
            pendingStartedAt = ParseDockerTimestamp(initialInspect.State.StartedAt);
        }

        var initial = await FetchStatsSnapshotAsync(containerID, cancellationToken);
        if (initial is not null && initial.CpuStats.SystemCpuUsage > 0)
        {
            baseline = new CpuBaseline(
                initial.CpuStats.CpuUsage.TotalUsage,
                initial.CpuStats.SystemCpuUsage);
        }

        while (await timer.WaitForNextTickSafeAsync(cancellationToken))
        {
            var raw = await FetchStatsSnapshotAsync(containerID, cancellationToken);

            if (raw is null || raw.CpuStats.SystemCpuUsage == 0)
            {
                var inspect = await InspectContainerAsync(containerID, cancellationToken);
                if (inspect is { State.Running: false })
                    yield break;

                if (inspect is { State.Running: true })
                {
                    pendingCreatedAt = ParseDockerTimestamp(inspect.Created);
                    pendingStartedAt = ParseDockerTimestamp(inspect.State.StartedAt);
                    metadataSent = false;
                }

                baseline = null;
                continue;
            }

            ulong currentTotal = raw.CpuStats.CpuUsage.TotalUsage;
            ulong currentSystem = raw.CpuStats.SystemCpuUsage;

            if (baseline is not { } prev ||
                currentTotal < prev.TotalUsage ||
                currentSystem <= prev.SystemCpuUsage)
            {
                // If CPU counters reset (e.g. rapid container restart), re-fetch timestamps to emit once
                if (baseline is not null)
                {
                    var inspect = await InspectContainerAsync(containerID, cancellationToken);
                    if (inspect is { State.Running: true })
                    {
                        pendingCreatedAt = ParseDockerTimestamp(inspect.Created);
                        pendingStartedAt = ParseDockerTimestamp(inspect.State.StartedAt);
                        metadataSent = false;
                    }
                }

                baseline = new CpuBaseline(currentTotal, currentSystem);
                continue;
            }

            // Fallback in case the initial inspect call failed transiently
            if (!metadataSent && pendingStartedAt is null)
            {
                var inspect = await InspectContainerAsync(containerID, cancellationToken);
                if (inspect is { State.Running: true })
                {
                    pendingCreatedAt = ParseDockerTimestamp(inspect.Created);
                    pendingStartedAt = ParseDockerTimestamp(inspect.State.StartedAt);
                }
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

            DateTimeOffset? createdAtToEmit = metadataSent ? null : pendingCreatedAt;
            DateTimeOffset? startedAtToEmit = metadataSent ? null : pendingStartedAt;
            metadataSent = true;

            yield return new ContainerStatsSample(
                ContainerId: containerID,
                Timestamp: DateTimeOffset.UtcNow,
                AvgCpuPercent: Math.Round(avgCpuPercent, 2),
                MemoryUsedBytes: usedMemory,
                MemoryLimitBytes: limitMemory,
                MemoryPercent: Math.Round(memoryPercent, 2),
                CreatedAt: createdAtToEmit,
                StartedAt: startedAtToEmit
            );
        }
    }

    private static DateTimeOffset? ParseDockerTimestamp(string? rawTimestamp)
    {
        if (string.IsNullOrWhiteSpace(rawTimestamp))
            return null;

        if (DateTimeOffset.TryParse(
            rawTimestamp,
            CultureInfo.InvariantCulture,
            DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal,
            out var parsed))
        {
            return parsed.Year > 1 ? parsed : null;
        }

        return null;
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

    private async Task<ContainerInspectResponse?> InspectContainerAsync(string containerID, CancellationToken cancellationToken)
    {
        try
        {
            using var response = await client.GetAsync($"/containers/{containerID}/json", cancellationToken);
            if (response.StatusCode == HttpStatusCode.NotFound)
                return new ContainerInspectResponse(Created: null, State: new ContainerStateInfo(Running: false, StartedAt: null));

            if (!response.IsSuccessStatusCode)
                return null;

            return await response.Content.ReadFromJsonAsync<ContainerInspectResponse>(cancellationToken);
        }
        catch
        {
            return null;
        }
    }

    private sealed record ContainerInspectResponse(
        [property: JsonPropertyName("Created")] string? Created,
        [property: JsonPropertyName("State")] ContainerStateInfo State
    );

    private sealed record ContainerStateInfo(
        [property: JsonPropertyName("Running")] bool Running,
        [property: JsonPropertyName("StartedAt")] string? StartedAt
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
