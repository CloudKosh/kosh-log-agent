using System;
using System.Collections.Generic;
using System.Text;

namespace KoshLogAgent;

internal static class DictionaryExtensions
{

    public static TV GetRequiredValue<T, TV>(this IDictionary<T, TV?> d, T key)
    {
        if (!d.TryGetValue(key, out TV? value))
        {
            throw new ArgumentException($"{key} not found");
        }
        return value!;
    }

    public static TV GetOrDefaultValue<T, TV>(this IDictionary<T, TV?> d, T key, TV? value = default)
    {
        if (!d.TryGetValue(key, out value))
        {
            throw new ArgumentException($"{key} not found");
        }
        return value!;
    }

}

internal static class PeriodicTimerExtensions
{

    public static async ValueTask<bool> WaitForNextTickSafeAsync(
        this PeriodicTimer timer,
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
}
