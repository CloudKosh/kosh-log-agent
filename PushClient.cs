using Docker.DotNet;
using Docker.DotNet.Models;
using Microsoft.AspNetCore.WebUtilities;
using RetroCoreFit;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace DockerLogStoreAgent;

internal class PushClient
{
    public readonly HttpClient HttpClient;
    private readonly RequestBuilder builder;

    public PushClient()
    {
        HttpClient = new HttpClient();

        string? accessKeyID;
        string? secretAccessKey;

        var agentUrl = Env.Get("LOG_STORE_URL");
        if (agentUrl == null)
        {
            var host = Env.GetRequired("LOG_STORE_HOST");
            accessKeyID = Env.GetRequired("LOG_STORE_ACCESS_KEY_ID");
            secretAccessKey = Env.GetRequired("LOG_STORE_SECRET_ACCESS_KEY");
            var serverID = System.Environment.GetEnvironmentVariable("LOG_STORE_SERVER_ID");

            agentUrl = $"https://{host}/v1/api/servers/{serverID}";
        } else
        {
            var parsed = new UriBuilder(agentUrl);
            var q = QueryHelpers.ParseQuery(parsed.Query);
            accessKeyID = q["accessKeyID"];
            secretAccessKey = q["secretAccessKey"];
            parsed.Query = "";
            agentUrl = parsed.ToString();
        }

        this.builder = RequestBuilder.New(agentUrl);
    }

    internal void SetServerName(string name)
    {
        
    }
}
