using System;
using System.Buffers;
using System.Collections.Generic;
using System.Text;

namespace KoshLogAgent;

public class EventSourceEvent
{
    public string? Id { get; set; }

    public string? Event { get; set; }

    public string? Data { get; set; }

    public DateTimeOffset Time { get; set; }

    public Dictionary<string,string> Extra { get; set; }

    public void Fill(string line)
    {
        string label = line;
        string? value = null;
        int index = line.IndexOf(':');
        if(index != -1)
        {
            label = line.Substring(0, index);
            value = line.Substring(index + 1).TrimStart();
        }

        switch(label)
        {
            case "id":
                Id = value;
                return;
            case "data":
                Data = value;
                return;
            case "event":
                Event = value;
                return;
            case "time":
                if(!DateTimeOffset.TryParse(value ?? "", out var dt))
                {
                    dt = DateTimeOffset.UtcNow;
                }
                Time = dt;
                return;
        }
        Extra ??= new();
        Extra[label] = value;
    }
}

public static class EventSourceExtension
{

    public static 

}

public class LineFeedReader
{
    private readonly Stream stream;
    public LineFeedReader(Stream stream)
    {
        this.stream = stream;
    }

    public async IAsyncEnumerable<EventSourceEvent> ReadEvent(CancellationToken token = default)
    {
        var s = new StreamReader(stream);
        string? line;

        EventSourceEvent? @event = null;

        while((line = await s.ReadLineAsync(token))!= null)
        {
            if (string.IsNullOrEmpty(line.Trim()))
            {
                if (@event != null)
                {
                    yield return @event;
                }
                @event = null;
                continue;
            }
            @event ??= new();
            @event.Fill(line);
        }

        if(@event != null)
        {
            yield return @event;
        }
    }


}
