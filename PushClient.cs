using Docker.DotNet;
using Docker.DotNet.Models;
using Microsoft.AspNetCore.WebUtilities;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json.Serialization;
using System.Threading.Tasks;

namespace DockerLogStoreAgent;

internal class PushClient
{
    public RequestBuilder Builder => _Builder.Clone();
    private RequestBuilder _Builder;

    private readonly string agentUrl;
    private readonly HttpClient HttpClient;

    private string serverID;

    private string hostName;

    private string serverGroup;

    private string? accessKeyID;
    private string? secretAccessKey;
    private readonly string namespaceID;
    private DateTimeOffset? loginExpires;

    private Task? loginTask;

    public PushClient()
    {
        HttpClient = new HttpClient();


        var agentUrl = Env.Get("LOG_STORE_URL");
        if (agentUrl == null)
        {
            var host = Env.GetRequired("LOG_STORE_HOST");
            accessKeyID = Env.GetRequired("LOG_STORE_ACCESS_KEY_ID");
            secretAccessKey = Env.GetRequired("LOG_STORE_SECRET_ACCESS_KEY");
            namespaceID = Env.GetRequired("LOG_STORE_NAMESPACE_ID");
            serverGroup = Env.Get("LOG_STORE_SERVER_GROUP", "all");
            agentUrl = $"https://{host}/v1/api/servers/";
        } else
        {
            var parsed = new UriBuilder(agentUrl);
            var q = QueryHelpers.ParseQuery(parsed.Query);
            accessKeyID = q.GetRequiredValue("accessKeyID");
            secretAccessKey = q.GetRequiredValue("secretAccessKey");
            namespaceID = q.GetRequiredValue("namespaceID")!;
            serverGroup = q.GetOrDefaultValue("serverGroup", "all")!;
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

        this._Builder = RequestBuilder.New(this.HttpClient, agentUrl)
            .Query("serverID", this.serverID)
            .Query("hostName", this.hostName)
            .Query("serverGropu", this.serverGroup)
            .Query("namespaceID", this.namespaceID);
        this.agentUrl = agentUrl;

    }

    internal void SetHostName(string name)
    {
        this._Builder = RequestBuilder.New(this.HttpClient, agentUrl)
            .Query("serverID", this.serverID)
            .Query("hostName", this.hostName)
            .Query("serverGropu", this.serverGroup)
            .Query("namespaceID", this.namespaceID);
    }

    public Task Login()
    {
        if (loginExpires != null)
        {
            if (loginExpires > DateTimeOffset.Now)
            {
                return Task.FromResult(0);
            }
        }
        this.loginTask ??= _Login();
        return this.loginTask;
    }
    private async Task _Login()
    {

        var builder = RequestBuilder.New(this.HttpClient, agentUrl)
            .Query("serverID", this.serverID)
            .Query("hostName", this.hostName)
            .Query("serverGropu", this.serverGroup)
            .Query("namespaceID", this.namespaceID);

        var nonce = await builder.Get("/v1/api/auth/nonce").ResponseAsText();

        var sha256Base64 = Convert.ToBase64String(SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(
            $"{nonce}{secretAccessKey}"
        )));

        var key = accessKeyID;

        var auth = await builder.Post("/v1/api/auth/login")
            .Body(new {
                key,
                nonce,
                sha256Base64
            })
            .ResponseAs<LoginResponse>();

        this._Builder = builder.Header("Authorization", auth!.Authorization!);

        if(auth?.Authorization != null)
        {
            Console.WriteLine("Login successful");
        } else
        {
            Console.WriteLine("Login failed");
        }

        loginExpires = DateTimeOffset.Now.AddHours(12);
        loginTask = null;
    }

    class LoginResponse
    {
        [JsonPropertyName("authorization")]
        public string? Authorization { get; set; }
    }

}

