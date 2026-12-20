# Cloud Kosh Docker Log Agent
Docker container log agent

# Docker Compose

Using connection string

```docker-compose.yml
services:
    log-agent:
        image: ghcr.io/cloudkosh/kosh-log-agent:latest
        container_name: cloud-kosh-log-agent
    environment:
        - LOG_STORE_URL=
    volumes:
        - /var/run/docker.sock:/var/run/docker.sock

```

Using individual environment variables

```docker-compose.yml
services:
    log-agent:
        image: ghcr.io/cloudkosh/kosh-log-agent:latest
        container_name: cloud-kosh-log-agent
    environment:
        - LOG_STORE_HOST=
        - LOG_STORE_NAMESPACE_ID=
        - LOG_STORE_SERVER_GROUP=all # optional
        - LOG_STORE_ACCESS_KEY_ID=
        - LOG_STORE_SECRET_ACCESS_KEY=
    volumes:
        - /var/run/docker.sock:/var/run/docker.sock

```
