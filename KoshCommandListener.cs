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
            try
            {
                switch (cmd.Type)
                {
                    case "restart-server":
                        // we need to mark as atempted...
                        cmd.Status = "started";
                        await this.SaveCommand(cmd);
                        await this.dockerService.RebootHostAsync();
                        break;
                    case "restart-container":
                        cmd.Status = "started";
                        await this.SaveCommand(cmd);
                        await this.dockerClient.Containers.RestartContainerAsync(cmd.ContainerID, new Docker.DotNet.Models.ContainerRestartParameters { });
                        break;

                    case "stop-container":
                        cmd.Status = "started";
                        await this.SaveCommand(cmd);
                        await this.dockerClient.Containers.StopContainerAsync(cmd.ContainerID, new Docker.DotNet.Models.ContainerStopParameters { });
                        break;

                    case "start-container":
                        cmd.Status = "started";
                        await this.SaveCommand(cmd);
                        await this.dockerClient.Containers.StartContainerAsync(cmd.ContainerID, new Docker.DotNet.Models.ContainerStartParameters { });
                        break;
                    default:
                        throw new ArgumentException($"Invalid command {cmd.Type}");
                }
                cmd.Status = "completed";
                await SaveCommand(cmd);
            }
            catch (Exception ex)
            {
                Console.WriteLine(ex);
                cmd.Status = "failed";
                cmd.Output = ex.ToString();
                await this.SaveCommand(cmd);
            }
        }
    }

    private Task<string> SaveCommand(ServerCommand cmd)
    {
        Console.WriteLine($"CommandID: {cmd.CommandID}, Type: {cmd.Type}, Status: {cmd.Status}, Output: {cmd.Output}");
        return this.pushClient.Builder.Put("commands/").Body(cmd).ResponseAsText(false);
    }

    private async IAsyncEnumerable<ServerCommand> Listen(CancellationToken token)
    {

        using var response = await this.builder.Get("commands/").Response();
        using var stream = response.Content.ReadAsStream();
        var s = new LineFeedReader(stream);
        // Console.WriteLine($"{response.RequestMessage.Method} {response.RequestMessage.RequestUri}");
        await foreach(var @event in s.ReadEvent(token))
        {
            if(@event.Data == null || @event.Event == "ping")
            {
                continue;
            }
            ServerCommand? command = null;

            Console.WriteLine($"Received command {@event.Data}");

            try
            {
                command = System.Text.Json.JsonSerializer.Deserialize<ServerCommand>(@event.Data);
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

    [JsonPropertyName("status")]
    public string? Status { get; set; }
}
