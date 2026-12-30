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
    DateTimeOffset? StartedAt,
    string? Version
);

public sealed class DockerStatsFetcher
{
    private const string VersionLabelKey = "org.opencontainers.image.version";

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
        string? pendingVersion = null;
        bool metadataSent = false;

        using var timer = new PeriodicTimer(interval ?? TimeSpan.FromSeconds(5));

        var initialInspect = await InspectContainerAsync(containerID, cancellationToken);
        if (initialInspect is { State.Running: false })
            yield break;

        if (initialInspect is { State.Running: true })
        {
            ApplyInspectMetadata(initialInspect, out pendingCreatedAt, out pendingStartedAt, out pendingVersion);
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
                    ApplyInspectMetadata(inspect, out pendingCreatedAt, out pendingStartedAt, out pendingVersion);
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
                if (baseline is not null)
                {
                    var inspect = await InspectContainerAsync(containerID, cancellationToken);
                    if (inspect is { State.Running: true })
                    {
                        ApplyInspectMetadata(inspect, out pendingCreatedAt, out pendingStartedAt, out pendingVersion);
                        metadataSent = false;
                    }
                }

                baseline = new CpuBaseline(currentTotal, currentSystem);
                continue;
            }

            if (!metadataSent && pendingStartedAt is null)
            {
                var inspect = await InspectContainerAsync(containerID, cancellationToken);
                if (inspect is { State.Running: true })
                {
                    ApplyInspectMetadata(inspect, out pendingCreatedAt, out pendingStartedAt, out pendingVersion);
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
            string? versionToEmit = metadataSent ? null : pendingVersion;
            metadataSent = true;

            yield return new ContainerStatsSample(
                ContainerId: containerID,
                Timestamp: DateTimeOffset.UtcNow,
                AvgCpuPercent: Math.Round(avgCpuPercent, 2),
                MemoryUsedBytes: usedMemory,
                MemoryLimitBytes: limitMemory,
                MemoryPercent: Math.Round(memoryPercent, 2),
                CreatedAt: createdAtToEmit,
                StartedAt: startedAtToEmit,
                Version: versionToEmit
            );
        }
    }

    private static void ApplyInspectMetadata(
        ContainerInspectResponse inspect,
        out DateTimeOffset? createdAt,
        out DateTimeOffset? startedAt,
        out string? version)
    {
        createdAt = ParseDockerTimestamp(inspect.Created);
        startedAt = ParseDockerTimestamp(inspect.State.StartedAt);

        version = null;
        if (inspect.Config?.Labels is not null &&
            inspect.Config.Labels.TryGetValue(VersionLabelKey, out var rawVersion) &&
            !string.IsNullOrWhiteSpace(rawVersion))
        {
            version = rawVersion;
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
            {
                return new ContainerInspectResponse(
                    Created: null,
                    State: new ContainerStateInfo(Running: false, StartedAt: null),
                    Config: null);
            }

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
        [property: JsonPropertyName("State")] ContainerStateInfo State,
        [property: JsonPropertyName("Config")] ContainerConfigInfo? Config
    );

    private sealed record ContainerStateInfo(
        [property: JsonPropertyName("Running")] bool Running,
        [property: JsonPropertyName("StartedAt")] string? StartedAt
    );

    private sealed record ContainerConfigInfo(
        [property: JsonPropertyName("Labels")] Dictionary<string, string>? Labels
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