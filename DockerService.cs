using Docker.DotNet;
using Docker.DotNet.Models;
using System;
using System.Collections.Generic;
using System.Text;

namespace KoshLogAgent;

public class DockerService
{

    public readonly DockerClient DockerClient;

    public DockerService()
    {
        this.DockerClient = new DockerClientConfiguration(
            new Uri("unix:///var/run/docker.sock"))
            .CreateClient();
    }

    public async Task RebootHostAsync()
    {
        const string imageName = "alpine";
        const string imageTag = "latest";

        // 1. Ensure the alpine image exists locally (optional if pre-pulled)
        await this.DockerClient.Images.CreateImageAsync(
            new ImagesCreateParameters { FromImage = imageName, Tag = imageTag },
            authConfig: null,
            new Progress<JSONMessage>());

        // 2. Configure the privileged nsenter container
        var createParams = new CreateContainerParameters
        {
            Image = $"{imageName}:{imageTag}",
            Cmd = new List<string>
            {
                "nsenter", "--target", "1", "--mount", "--uts", "--ipc", "--net", "--pid", "--", "reboot"
            },
            HostConfig = new HostConfig
            {
                Privileged = true,
                PidMode = "host",
                AutoRemove = true
            }
        };

        // 3. Create and start the container
        var container = await this.DockerClient.Containers.CreateContainerAsync(createParams);
        await this.DockerClient.Containers.StartContainerAsync(container.ID, new ContainerStartParameters());
    }
}

