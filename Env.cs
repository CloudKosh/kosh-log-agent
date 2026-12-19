using System;
using System.Collections.Generic;
using System.Text;

namespace DockerLogStoreAgent;

public class Env
{

    public static string GetRequired(string name)
    {
        var value = System.Environment.GetEnvironmentVariable(name);
        if(string.IsNullOrEmpty(value))
        {
            throw new ArgumentException($"Environment Variable {name} not set");
        }
        return value;
    }

    public static string Get(string name, string? defaultValue = null)
    {
        var v = System.Environment.GetEnvironmentVariable(name);
        if(string.IsNullOrEmpty(v))
        {
            return defaultValue!;
        }
        return v;
    }

}
