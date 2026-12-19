using Docker.DotNet;
using Docker.DotNet.Models;
using Microsoft.AspNetCore.WebUtilities;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Text;
using System.Threading.Tasks;

namespace DockerLogStoreAgent;

internal class PushClient
{
    public RequestBuilder Builder { get; private set; }

    private readonly string agentUrl;
    private readonly HttpClient HttpClient;

    private string serverID;

    private string hostName;

    private string serverGroup;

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
            serverGroup = Env.Get("LOG_STORE_SERVER_GROUP", "all");
            agentUrl = $"https://{host}/v1/api/servers";
        } else
        {
            var parsed = new UriBuilder(agentUrl);
            var q = QueryHelpers.ParseQuery(parsed.Query);
            accessKeyID = q["accessKeyID"];
            secretAccessKey = q["secretAccessKey"];
            q.TryGetValue("serverGroup", out var g);
            serverGroup = string.IsNullOrEmpty(g) ? "all" : g!;
            parsed.Query = "";
            agentUrl = parsed.ToString();
        }

        var hostName = System.Environment.GetEnvironmentVariable("LOG_STORE_SERVER_ID");

        hostName = Dns.GetHostName();
        if (string.IsNullOrEmpty(hostName))
        {
            hostName = Environment.MachineName;
        }

        this.hostName = hostName;

        this.serverID = hostName;

        this.Builder = RequestBuilder.New(this.HttpClient, agentUrl)
            .Query("serverID", this.serverID)
            .Query("hostName", this.hostName)
            .Query("serverGropu", this.serverGroup);
        this.agentUrl = agentUrl;

    }

    internal void SetHostName(string name)
    {
        this.Builder = RequestBuilder.New(this.HttpClient, agentUrl)
            .Query("serverID", this.serverID)
            .Query("hostName", this.hostName)
            .Query("serverGropu", this.serverGroup);
    }
}
