# This stage is used to build the service project
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
ARG BUILD_CONFIGURATION=Release
WORKDIR /app
COPY ["KoshLogAgent.csproj", "."]
RUN dotnet restore "./KoshLogAgent.csproj"
COPY . .
RUN dotnet publish "./KoshLogAgent.csproj" -c $BUILD_CONFIGURATION -o /app/publish /p:UseAppHost=false
WORKDIR "/app/publish"
LABEL kosh-log-agent.ignore="true"
ENTRYPOINT ["dotnet", "KoshLogAgent.dll"]
