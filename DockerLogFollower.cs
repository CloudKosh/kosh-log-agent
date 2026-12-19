using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Net;
using System.Net.Http;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Text;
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

public sealed class DockerLogFollower : IDisposable
{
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
            string url = $"/containers/{_containerId}/logs" +
                         $"?stdout=true&stderr=true&timestamps=true&follow=true&since={sinceUnixSeconds}";

            HttpResponseMessage? response = null;
            Stream? stream = null;
            IAsyncEnumerator<DockerLogEntry>? enumerator = null;

            try
            {
                // 1. Connect inside a try-catch (no yield return here)
                try
                {
                    response = await _client.GetAsync(
                        url,
                        HttpCompletionOption.ResponseHeadersRead,
                        cancellationToken);

                    if (response.StatusCode == HttpStatusCode.NotFound)
                    {
                        await Task.Delay(_reconnectDelay, cancellationToken);
                        continue;
                    }

                    response.EnsureSuccessStatusCode();
                    stream = await response.Content.ReadAsStreamAsync(cancellationToken);
                    enumerator = DockerLogParser.ReadLogsAsync(stream, cancellationToken)
                                                .GetAsyncEnumerator(cancellationToken);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    yield break;
                }
                catch (Exception ex) when (ex is HttpRequestException or IOException or SocketException)
                {
                    await Task.Delay(_reconnectDelay, cancellationToken);
                    continue;
                }

                // 2. Iterate manually so yield return is only inside try-finally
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
                        break; // Stream broke; exit inner loop to dispose and reconnect
                    }

                    if (!hasNext)
                        break; // Clean EOF (e.g., container stopped); exit inner loop to reconnect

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
                if (enumerator is not null) await enumerator.DisposeAsync();
                if (stream is not null) await stream.DisposeAsync();
                response?.Dispose();
            }

            await Task.Delay(_reconnectDelay, cancellationToken);
        }
    }

    public void Dispose()
    {
        if (_ownsClient)
        {
            _client.Dispose();
        }
    }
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
                DateTimeStyles.RoundtripKind,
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
