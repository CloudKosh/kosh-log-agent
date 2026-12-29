using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Text;

namespace KoshLogAgent;

public class LongRunningTask
{

    ConcurrentDictionary<string, Lazy<Task>> tasks = new ConcurrentDictionary<string, Lazy<Task>>();

    public void Run(string key, Func<string, Task> task)
    {
        var t = tasks.GetOrAdd(key, (k) => new(async () =>
        {
            try
            {
                await task(k);
            } catch (Exception ex) {
                Console.WriteLine(ex);
            }
            tasks.TryRemove(key, out var _);
        }));
        _ = t.Value;
    }

}
