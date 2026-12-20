using System;
using System.Collections.Generic;
using System.Text;

namespace DockerLogStoreAgent;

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
