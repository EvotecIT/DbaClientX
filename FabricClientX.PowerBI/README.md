# FabricClientX.PowerBI

Typed Power BI semantic-model discovery and refresh: start a refresh, wait for it to finish, or cancel it.

[![NuGet](https://img.shields.io/nuget/v/FabricClientX.PowerBI)](https://www.nuget.org/packages/FabricClientX.PowerBI) [![Downloads](https://img.shields.io/nuget/dt/FabricClientX.PowerBI)](https://www.nuget.org/packages/FabricClientX.PowerBI)

Part of the FabricClientX family, which is built in the [DbaClientX repository](https://github.com/EvotecIT/DbaClientX) but released separately with its own version. It depends on `FabricClientX.Core` for transport, authentication callbacks, retries and correlation. Targets `net472`, `net8.0` and `net10.0` (`net472` builds only on Windows). The API is pre-1.0 and may change.

## Install

```bash
dotnet add package FabricClientX.PowerBI
```

## Quick start

List the semantic models in a workspace, refresh one, wait for the result and cancel it if it runs too long:

```csharp
using FabricClientX;
using FabricClientX.PowerBI;

Guid workspaceId = Guid.Parse("00000000-0000-0000-0000-000000000001");

// A refresh can outlast one token, so ask for a fresh one on every request.
var tokens = new DelegateFabricTokenProvider(async cancellationToken =>
{
    (string token, DateTimeOffset expiresOn) = await AcquirePowerBiTokenAsync(cancellationToken);
    return FabricAccessToken.Create(token, expiresOn);
});

using var httpClient = new HttpClient();
var options = new FabricClientOptions(httpClient, tokens)
{
    BaseAddress = PowerBiClient.DefaultBaseAddress
};
var powerBi = new PowerBiClient(new FabricHttpClient(options));

var models = await powerBi.ListSemanticModelsAsync(workspaceId);
foreach (PowerBiSemanticModel model in models.Values)
{
    Console.WriteLine($"{model.Name} {model.Id} refreshable: {model.IsRefreshable}");
}

PowerBiSemanticModel sales = models.Values.First(model => model.Name == "Sales");
PowerBiRefreshStartResult start = await powerBi.StartRefreshAsync(workspaceId, sales.Id);
try
{
    PowerBiRefreshSettlement settlement = await powerBi.WaitForRefreshAsync(start, TimeSpan.FromMinutes(30));
    Console.WriteLine($"{settlement.Detail.Status} succeeded: {settlement.Succeeded}");
}
catch (TimeoutException)
{
    await powerBi.CancelRefreshAsync(start);
}

// Your identity code, for example Azure.Identity's GetTokenAsync for PowerBiClient.DefaultScope.
static Task<(string Token, DateTimeOffset ExpiresOn)> AcquirePowerBiTokenAsync(CancellationToken cancellationToken)
    => throw new NotImplementedException();
```

`RefreshAndWaitAsync` combines the start and wait steps in one call. Legacy push datasets are not covered.

## Authentication

The client uses the caller-owned token provider and `HttpClient` from `FabricClientX.Core`; nothing here acquires or stores credentials. Tokens need the Power BI scope in `PowerBiClient.DefaultScope` (`https://analysis.windows.net/powerbi/api/.default`), not the Fabric REST scope. Set `FabricClientOptions.BaseAddress` to `PowerBiClient.DefaultBaseAddress` (`https://api.powerbi.com/v1.0/myorg/`); refresh status links must be on the same host as the base address. Use `DelegateFabricTokenProvider` when a refresh can outlast the token.

## Refresh options

`StartRefreshAsync` sends an empty request by default. Pass a `PowerBiRefreshRequest` to use enhanced refresh settings: `Type`, `CommitMode`, `MaxParallelism`, `RetryCount`, `Timeout`, `ApplyRefreshPolicy` and `Objects` (tables or partitions). `NotifyOption` applies only to a plain refresh; combining it with any enhanced setting throws `ArgumentException`.

```csharp
var request = new PowerBiRefreshRequest
{
    Type = "Full",
    Objects = new[] { new PowerBiRefreshObject { Table = "Sales", Partition = "2026" } }
};
PowerBiRefreshStartResult start = await powerBi.StartRefreshAsync(workspaceId, semanticModelId, request);
```

The refresh `POST` is never retried, so a refresh is not queued twice. `PowerBiRefreshStartResult` returns the `RefreshId`, its status `Location` and the `OperationId`.

## Wait and cancel

`WaitForRefreshAsync` polls the status link every 10 seconds by default (`pollInterval`), or as long as `Retry-After` asks. It returns a `PowerBiRefreshSettlement` once the refresh reaches `Completed`, `Failed`, `Cancelled`, `TimedOut` or `Disabled`; `Succeeded` is true only for `Completed`, and `Detail.Messages` carries the engine's codes and messages. If the timeout passes first, it throws `TimeoutException` and the refresh keeps running in the service. An unexpected status throws `InvalidOperationException`.

`CancelRefreshAsync` sends a `DELETE` to the refresh's status link. It runs only when you call it.

## Read errors

Failed requests throw `FabricApiException` from `FabricClientX.Core`, with `StatusCode`, `ErrorCode`, `RequestId`, `RetryAfter` and a `RecommendedAction` for known causes such as missing scopes or permissions.

## Correlate operations

`ListSemanticModelsAsync` and `StartRefreshAsync` accept an optional W3C `operationId`. Refresh work runs as `FabricClientX.PowerBI.Refresh` activities, and the start result and settlement expose the same `OperationId`, so a refresh can be traced back to the load that triggered it.

## See also

- FabricClientX.Core: https://github.com/EvotecIT/DbaClientX/blob/master/FabricClientX.Core/README.md
- FabricClientX.OfficeIMO: https://github.com/EvotecIT/DbaClientX/blob/master/FabricClientX.OfficeIMO/README.md
- FabricClientX PowerShell module: https://github.com/EvotecIT/DbaClientX/blob/master/Module-FabricClientX/README.md
- Observability and correlation: https://github.com/EvotecIT/DbaClientX/blob/master/docs/observability-correlation.md
- Package boundaries: https://github.com/EvotecIT/DbaClientX/blob/master/docs/architecture-boundaries.md
