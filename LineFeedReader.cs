using System;
using System.Buffers;
using System.Collections.Generic;
using System.Text;

namespace KoshLogAgent;

public class LineFeedReader : IDisposable
{
    private readonly Stream stream;
    private readonly int maxLineLength;
    private readonly Encoding encoding;
    private byte[] buffer;

    private static ReadOnlySpan<byte> Crlf => "\r\n"u8;

    private Memory<byte> peek = Memory<byte>.Empty;

    public LineFeedReader(Stream stream, System.Text.Encoding? encoding = null, int bufferSize = 4096, int maxLineLength = 8192)
    {
        this.stream = stream;
        this.maxLineLength = maxLineLength;
        this.encoding = encoding ?? System.Text.Encoding.ASCII;
        this.buffer = ArrayPool<byte>.Shared.Rent(bufferSize);
    }

    public async Task<string?> ReadLineAsync(CancellationToken token = default)
    {
        for (; ; )
        {
            if (!peek.IsEmpty)
            {
                int index = peek.Span.IndexOf(Crlf);
                if (index != -1)
                {
                    if (index > maxLineLength)
                    {
                        throw new InvalidOperationException($"Line exceeded {maxLineLength} bytes.");
                    }
                    var line = encoding.GetString(peek.Span.Slice(0, index));
                    this.peek = peek.Slice(index + 2);
                    return line;
                }
            }

            var buf = await this.ReadBuffer(token);
            if (buf.IsEmpty)
            {
                break;
            }

            if (!peek.IsEmpty)
            {
                if (peek.Span[peek.Length - 1] == '\r'
                    && buf.Span[0] == '\n')
                {
                    if (peek.Length - 1 > maxLineLength)
                    {
                        throw new InvalidOperationException($"Line exceeded {maxLineLength} bytes.");
                    }
                    var line = encoding.GetString(peek.Span.Slice(0, peek.Length - 1));
                    peek = buf.Slice(1).ToArray();
                    return line;
                }
                else
                {
                    peek = peek.AddMax(buf, maxLineLength * 2);
                }

            }
            else
            {
                peek = buf.ToArray();
            }

        }

        if (!peek.IsEmpty)
        {
            var remaining = this.peek;
            if (remaining.Length > maxLineLength)
            {
                throw new InvalidOperationException($"Line exceeded {maxLineLength} bytes.");
            }
            this.peek = default;
            return encoding.GetString(remaining.Span);
        }

        return null;
    }

    async Task<Memory<byte>> ReadBuffer(CancellationToken token = default)
    {
        var n = await stream.ReadAsync(this.buffer, 0, this.buffer.Length, token);
        if (n == 0)
        {
            return default;
        }
        return n == this.buffer.Length ? this.buffer.AsMemory() : this.buffer.AsMemory(0, n);
    }

    public void Dispose()
    {
        if (this.buffer != null)
        {
            ArrayPool<byte>.Shared.Return(this.buffer);
            this.buffer = null!;
        }
    }
}

static class MemoryExtensions2
{
    public static Memory<T> AddMax<T>(this Memory<T> first, Memory<T> second, int maxSize)
    {
        if (first.Length + second.Length > maxSize)
        {
            throw new InvalidOperationException($"Buffer exceeded {maxSize} bytes.");
        }

        T[] result = new T[first.Length + second.Length];

        // 2. Copy the elements out using Spans
        first.Span.CopyTo(result.AsSpan());
        second.Span.CopyTo(result.AsSpan(first.Length));

        return result.AsMemory();
    }
}
