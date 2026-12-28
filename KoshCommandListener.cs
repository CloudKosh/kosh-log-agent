using Docker.DotNet;
using KoshLogAgent.Fetcher;
using System;
using System.Collections.Generic;
using System.Text;
using System.Text.Json.Serialization;

namespace KoshLogAgent;

internal class KoshCommandListener: IDisposable
{
    private readonly RequestBuilder builder;
    private readonly DockerService dockerService;
    private readonly PushClient pushClient;
    private readonly DockerClient dockerClient;

    public KoshCommandListener(
        RequestBuilder builder, 
        DockerService dockerService,
        PushClient pushClient)
    {
        this.builder = builder;
        this.dockerService = dockerService;
        this.pushClient = pushClient;
        this.dockerClient = dockerService.DockerClient;
    }

    public void Dispose()
    {
        // do nothing for the moment
    }

    internal async Task RunAsync(CancellationToken token)
    {
        await foreach(var cmd in Listen(token))
        {
            switch(cmd.Type)
            {
                case "restart-server":
                    // we need to mark as atempted...
                    cmd.Output = "attempted";
                    await this.pushClient.Builder.Put("commands/").Body(cmd).ResponseAsText(false);
                    await this.dockerService.RebootHostAsync();
                    break;
                case "restart-container":
                    cmd.Output = "attempted";
                    await this.pushClient.Builder.Put("commands/").Body(cmd).ResponseAsText(false);
                    await this.dockerClient.Containers.RestartContainerAsync(cmd.ContainerID, new Docker.DotNet.Models.ContainerRestartParameters { });
                    break;

                case "stop-container":
                    cmd.Output = "attempted";
                    await this.pushClient.Builder.Put("commands/").Body(cmd).ResponseAsText(false);
                    await this.dockerClient.Containers.StopContainerAsync(cmd.ContainerID, new Docker.DotNet.Models.ContainerStopParameters { });
                    break;

                case "start-container":
                    cmd.Output = "attempted";
                    await this.pushClient.Builder.Put("commands/").Body(cmd).ResponseAsText(false);
                    await this.dockerClient.Containers.StartContainerAsync(cmd.ContainerID, new Docker.DotNet.Models.ContainerStartParameters { });
                    break;
            }
        }
    }

    private async IAsyncEnumerable<ServerCommand> Listen(CancellationToken token)
    {

        using var response = await this.builder.Get("commands/").Response();
        using var stream = response.Content.ReadAsStream();
        using var s = new LineFeedReader(stream);

        for(; ;)
        {
            var line = await s.ReadLineAsync(token);
            if(line == null)
            {
                break;
            }

            ServerCommand? command = null;

            try
            {
                command = System.Text.Json.JsonSerializer.Deserialize<ServerCommand>(line);
            } catch (Exception ex)
            {
                Console.WriteLine(ex);
            }

            if(command != null)
            {
                yield return command;
            }
        }

    }
}

public class ServerCommand
{
    [JsonPropertyName("commandID")]
    public string? CommandID { get; set; }

    [JsonPropertyName("serverID")]
    public string? ServerID { get; set; }

    [JsonPropertyName("metricGroupID")]
    public string? MetricGroupID { get; set; }

    [JsonPropertyName("type")]
    public string? Type { get; set; }

    [JsonPropertyName("command")]
    public string? Command { get; set; }

    [JsonPropertyName("containerID")]
    public string? ContainerID { get; set; }

    [JsonPropertyName("output")]
    public string? Output { get; set; }

}
