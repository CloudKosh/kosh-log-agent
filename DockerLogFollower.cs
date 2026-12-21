using System;
using System.Buffers;
using System.Buffers.Binary;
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

namespace DockerLogStoreAgent;

public enum DockerStreamType : byte
{
    Stdin = 0,
    Stdout = 1,
    Stderr = 2
}

public readonly record struct DockerLogEntry(
    DockerStreamType Stream,
    DateTimeOffset? Timestamp,
    List<string> Lines
);

public readonly record struct ContainerStatsSample(
    string ContainerId,
    DateTimeOffset Timestamp,
    double AvgCpuPercent,
    ulong MemoryUsedBytes,
    ulong MemoryLimitBytes,
    double MemoryPercent
);

public sealed class DockerLogFollower : IDisposable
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

    private readonly HttpClient _client;
    private readonly bool _ownsClient;
    private readonly string _containerId;
    private readonly TimeSpan _reconnectDelay;

    public DockerLogFollower(
        string containerId,
        HttpClient? client = null,
        string socketPath = "/var/run/docker.sock",
        TimeSpan? reconnectDelay = null)
    {
        _containerId = containerId;
        _ownsClient = client is null;
        _client = client ?? CreateDockerUnixClient(socketPath);
        _reconnectDelay = reconnectDelay ?? TimeSpan.FromSeconds(2);
    }

    public static HttpClient CreateDockerUnixClient(string socketPath = "/var/run/docker.sock")
    {
        var handler = new SocketsHttpHandler
        {
            ConnectCallback = async (_, cancellationToken) =>
            {
                var socket = new Socket(AddressFamily.Unix, SocketType.Stream, ProtocolType.Unspecified);
                try
                {
                    await socket.ConnectAsync(new UnixDomainSocketEndPoint(socketPath), cancellationToken);
                    return new NetworkStream(socket, ownsSocket: true);
                }
                catch
                {
                    socket.Dispose();
                    throw;
                }
            }
        };

        return new HttpClient(handler)
        {
            BaseAddress = new Uri("http://docker"),
            Timeout = Timeout.InfiniteTimeSpan
        };
    }

    public async IAsyncEnumerable<DockerLogEntry> FollowAsync(
        DateTimeOffset? startFrom = null,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        DateTimeOffset cursor = startFrom ?? DateTimeOffset.UtcNow;
        var seenInCurrentSecond = new HashSet<(DateTimeOffset? Ts, DockerStreamType Stream, string Msg)>();

        while (!cancellationToken.IsCancellationRequested)
        {
            long sinceUnixSeconds = cursor.ToUnixTimeSeconds();
            await using var lease = await FetchStreamAsync(sinceUnixSeconds, cancellationToken);

            if (lease is null)
            {
                if (cancellationToken.IsCancellationRequested)
                    yield break;

                if (await IsContainerRunningAsync(cancellationToken) == false)
                    yield break;

                await DelaySafeAsync(_reconnectDelay, cancellationToken);
                continue;
            }

            IAsyncEnumerator<DockerLogEntry>? enumerator = null;
            bool cleanEof = false;

            try
            {
                enumerator = DockerLogParser.ReadLogsAsync(lease.Stream, cancellationToken)
                                            .GetAsyncEnumerator(cancellationToken);

                while (true)
                {
                    bool hasNext;
                    try
                    {
                        hasNext = await enumerator.MoveNextAsync();
                    }
                    catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                    {
                        yield break;
                    }
                    catch (Exception ex) when (ex is HttpRequestException or IOException or EndOfStreamException or SocketException)
                    {
                        break;
                    }

                    if (!hasNext)
                    {
                        cleanEof = true;
                        break;
                    }

                    var entry = enumerator.Current;

                    if (entry.Timestamp is { } ts)
                    {
                        long entrySecond = ts.ToUnixTimeSeconds();

                        if (entrySecond < sinceUnixSeconds)
                            continue;

                        if (entrySecond > sinceUnixSeconds)
                        {
                            sinceUnixSeconds = entrySecond;
                            cursor = ts;
                            seenInCurrentSecond.Clear();
                        }
                        else if (ts > cursor)
                        {
                            cursor = ts;
                        }
                    }

                    var unseenLines = new List<string>(entry.Lines.Count);
                    foreach (var line in entry.Lines)
                    {
                        if (seenInCurrentSecond.Add((entry.Timestamp, entry.Stream, line)))
                        {
                            unseenLines.Add(line);
                        }
                    }

                    if (unseenLines.Count == 0)
                        continue;

                    if (unseenLines.Count != entry.Lines.Count)
                        entry = entry with { Lines = unseenLines };

                    yield return entry;
                }
            }
            finally
            {
                if (enumerator is not null)
                    await enumerator.DisposeAsync();
            }

            if (cleanEof && await IsContainerRunningAsync(cancellationToken) != true)
                yield break;

            await DelaySafeAsync(_reconnectDelay, cancellationToken);
        }
    }

    public async IAsyncEnumerable<ContainerStatsSample> SampleStatsAsync(
        TimeSpan? interval = null,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        CpuBaseline? baseline = null;
        using var timer = new PeriodicTimer(interval ?? TimeSpan.FromSeconds(5));

        var initial = await FetchStatsSnapshotAsync(cancellationToken);
        if (initial is not null && initial.CpuStats.SystemCpuUsage > 0)
        {
            baseline = new CpuBaseline(
                initial.CpuStats.CpuUsage.TotalUsage,
                initial.CpuStats.SystemCpuUsage);
        }
        else if (await IsContainerRunningAsync(cancellationToken) == false)
        {
            yield break;
        }

        while (await WaitForNextTickSafeAsync(timer, cancellationToken))
        {
            var raw = await FetchStatsSnapshotAsync(cancellationToken);

            if (raw is null || raw.CpuStats.SystemCpuUsage == 0)
            {
                if (await IsContainerRunningAsync(cancellationToken) == false)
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
                ContainerId: _containerId,
                Timestamp: DateTimeOffset.UtcNow,
                AvgCpuPercent: Math.Round(avgCpuPercent, 2),
                MemoryUsedBytes: usedMemory,
                MemoryLimitBytes: limitMemory,
                MemoryPercent: Math.Round(memoryPercent, 2)
            );
        }
    }

    private async Task<HttpStreamLease?> FetchStreamAsync(
        long sinceUnixSeconds,
        CancellationToken cancellationToken)
    {
        string url = $"/containers/{_containerId}/logs" +
                     $"?stdout=true&stderr=true&timestamps=true&follow=true&since={sinceUnixSeconds}";

        HttpResponseMessage? response = null;
        try
        {
            response = await _client.GetAsync(
                url,
                HttpCompletionOption.ResponseHeadersRead,
                cancellationToken);

            response.EnsureSuccessStatusCode();
            var stream = await response.Content.ReadAsStreamAsync(cancellationToken);
            return new HttpStreamLease(stream, response);
        }
        catch
        {
            response?.Dispose();
            return null;
        }
    }

    private async Task<OneShotStatsResponse?> FetchStatsSnapshotAsync(CancellationToken cancellationToken)
    {
        string url = $"/containers/{_containerId}/stats?stream=false&one-shot=true";

        try
        {
            using var response = await _client.GetAsync(url, cancellationToken);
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

    private async Task<bool?> IsContainerRunningAsync(CancellationToken cancellationToken)
    {
        try
        {
            using var response = await _client.GetAsync($"/containers/{_containerId}/json", cancellationToken);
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

    private static async Task DelaySafeAsync(TimeSpan delay, CancellationToken cancellationToken)
    {
        try
        {
            await Task.Delay(delay, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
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

    public void Dispose()
    {
        if (_ownsClient)
        {
            _client.Dispose();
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

public static class DockerLogParser
{
    public static async IAsyncEnumerable<DockerLogEntry> ReadLogsAsync(
        Stream responseStream,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        byte[] header = new byte[8];

        while (!cancellationToken.IsCancellationRequested)
        {
            int headerBytesRead = await ReadAtMostAsync(responseStream, header, cancellationToken);
            if (headerBytesRead == 0)
                yield break;

            if (headerBytesRead < 8)
                throw new EndOfStreamException("Incomplete Docker multiplexed frame header.");

            var streamType = (DockerStreamType)header[0];
            int payloadSize = BinaryPrimitives.ReadInt32BigEndian(header.AsSpan(4, 4));

            if (payloadSize == 0)
                continue;

            byte[] payloadBuffer = ArrayPool<byte>.Shared.Rent(payloadSize);
            List<DockerLogEntry>? completedEntries = null;

            try
            {
                await responseStream.ReadExactlyAsync(
                    payloadBuffer.AsMemory(0, payloadSize),
                    cancellationToken);

                string rawText = Encoding.UTF8.GetString(payloadBuffer, 0, payloadSize);

                DockerStreamType currentStream = default;
                DateTimeOffset? currentTimestamp = null;
                List<string>? currentLines = null;

                foreach (var rawLine in rawText.Split('\n', StringSplitOptions.RemoveEmptyEntries))
                {
                    var (ts, msg) = ParseLine(rawLine.TrimEnd('\r'));

                    if (currentLines is not null &&
                        currentStream == streamType &&
                        currentTimestamp == ts)
                    {
                        currentLines.Add(msg);
                        continue;
                    }

                    if (currentLines is not null)
                    {
                        completedEntries ??= new List<DockerLogEntry>();
                        completedEntries.Add(new DockerLogEntry(
                            currentStream,
                            currentTimestamp,
                            currentLines));
                    }

                    currentStream = streamType;
                    currentTimestamp = ts;
                    currentLines = [msg];
                }

                // Flush the final batch of the frame immediately so quiet pauses don't delay delivery
                if (currentLines is not null)
                {
                    completedEntries ??= new List<DockerLogEntry>();
                    completedEntries.Add(new DockerLogEntry(
                        currentStream,
                        currentTimestamp,
                        currentLines));
                }
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(payloadBuffer);
            }

            if (completedEntries is not null)
            {
                foreach (var entry in completedEntries)
                {
                    yield return entry;
                }
            }
        }
    }

    private static (DateTimeOffset? Timestamp, string Message) ParseLine(string line)
    {
        int spaceIndex = line.IndexOf(' ');
        if (spaceIndex > 0 &&
            DateTimeOffset.TryParse(
                line.AsSpan(0, spaceIndex),
                CultureInfo.InvariantCulture,
                DateTimeStyles.AssumeUniversal,
                out DateTimeOffset timestamp))
        {
            return (timestamp, line[(spaceIndex + 1)..]);
        }

        return (null, line);
    }

    private static async ValueTask<int> ReadAtMostAsync(
        Stream stream,
        Memory<byte> buffer,
        CancellationToken ct)
    {
        int totalRead = 0;
        while (totalRead < buffer.Length)
        {
            int read = await stream.ReadAsync(buffer[totalRead..], ct);
            if (read == 0) break;
            totalRead += read;
        }
        return totalRead;
    }
}
