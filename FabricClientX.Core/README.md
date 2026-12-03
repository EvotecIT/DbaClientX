# FabricClientX.Core

Typed transport and workspace discovery for the Microsoft Fabric REST API, using authentication and an `HttpClient` you supply.

[![NuGet](https://img.shields.io/nuget/v/FabricClientX.Core)](https://www.nuget.org/packages/FabricClientX.Core) [![Downloads](https://img.shields.io/nuget/dt/FabricClientX.Core)](https://www.nuget.org/packages/FabricClientX.Core)

Part of the FabricClientX family, which is built in the [DbaClientX repository](https://github.com/EvotecIT/DbaClientX) but released separately with its own version. It depends on `DBAClientX.Core` for operation correlation and on no database provider. Targets `net472`, `net8.0` and `net10.0` (`net472` builds only on Windows). The API is pre-1.0 and may change as more Fabric resources are added.

## Install

```bash
dotnet add package FabricClientX.Core
```

## Quick start

List the workspaces the signed-in principal can access, then the warehouses in each one:

```csharp
using FabricClientX;

// Acquire the token with your own identity code for the https://api.fabric.microsoft.com/.default scope.
string accessToken = "<access token>";
// Pass the expiry that came with the token: FixedFabricTokenProvider trusts it and returns the token until then.
DateTimeOffset expiresOn = DateTimeOffset.Parse("<expiry returned with the token>");

using var httpClient = new HttpClient();
var options = new FabricClientOptions(httpClient, new FixedFabricTokenProvider(accessToken, expiresOn));
var workspaces = new FabricWorkspaceClient(new FabricHttpClient(options));

var result = await workspaces.ListWorkspacesAsync();
foreach (FabricWorkspace workspace in result.Values)
{
    Console.WriteLine($"{workspace.DisplayName} ({workspace.Type})");

    var items = await workspaces.ListItemsAsync(workspace.Id, itemType: "Warehouse");
    foreach (FabricItem item in items.Values)
    {
        Console.WriteLine($"  {item.DisplayName} {item.Id}");
    }
}
```

## Authentication

The library never acquires, caches or stores credentials. Every request asks an `IFabricTokenProvider` for a token, and you decide where that token comes from. Tokens for the Fabric REST API need the `https://api.fabric.microsoft.com/.default` scope.

- `FixedFabricTokenProvider` wraps a token you already have. It refuses to hand out a token that expires within one minute (change this with `minimumValidity`), so use it for short operations.
- `DelegateFabricTokenProvider` calls your code for each request, which suits long-running work where the token must renew. With Azure.Identity, for example:

```csharp
using Azure.Core;
using Azure.Identity;
using FabricClientX;

var credential = new DefaultAzureCredential();
var context = new TokenRequestContext(new[] { "https://api.fabric.microsoft.com/.default" });
var provider = new DelegateFabricTokenProvider(async cancellationToken =>
{
    AccessToken token = await credential.GetTokenAsync(context, cancellationToken);
    return FabricAccessToken.Create(token.Token, token.ExpiresOn);
});
```

`FabricAccessToken.ToString()` prints only the expiry, so a token does not end up in logs by accident. The `HttpClient` is yours as well: create, reuse and dispose it the way your application already does.

## Retries and throttling

`GET`, `HEAD`, `OPTIONS` and `DELETE` requests are retried on transport failures, 408, 429 and 5xx responses, up to `MaxRetryAttempts` (3 by default). A `Retry-After` header sets the delay, bounded by `MinimumRetryDelay` (1 second) and `MaximumRetryDelay` (30 seconds); otherwise the delay grows exponentially. `POST` requests are never retried, so a create or start call is not sent twice.

## Pagination and limits

`ListWorkspacesAsync`, `ListItemsAsync` and `GetAllPagesResultAsync<T>` follow continuation links and return every page. `GetPagesAsync<T>` streams one page at a time instead. Continuation links must use HTTPS on the configured service host, and a repeated link throws instead of looping. `FabricClientOptions` caps a read at `MaxPaginationPages` (10,000), `MaxPaginationItems` (1,000,000) and `MaxResponseContentBytes` (64 MiB per response).

## Call other endpoints

`FabricHttpClient` exposes `GetAsync<T>`, `PostAsync`, `DeleteAsync` and the paging methods for endpoints without a typed client. Relative URIs resolve against `FabricClientOptions.BaseAddress` (`https://api.fabric.microsoft.com/v1/`). Responses carry `StatusCode`, `RequestId`, `Location`, `ServiceOperationId` and `RetryAfter`.

For operations that return `202 Accepted`, `FabricLongRunningOperationClient.WaitForCompletionAsync<T>` polls `operations/{id}` until the operation succeeds, honoring `Retry-After`, and then reads the result when the service provides one. A failed operation throws `FabricApiException`; running out of time throws `TimeoutException`.

## Read errors

A failed response throws `FabricApiException` with `StatusCode`, `ErrorCode`, `RequestId`, `RetryAfter` and, for known causes such as rate limits, capacity limits, missing scopes and missing permissions, a `RecommendedAction`. The exception message contains the error code, status and request ID but not the raw response body. Transport failures throw `HttpRequestException` without the underlying connection details.

## Correlate operations

Every method accepts an optional `operationId`, a 32-character W3C trace ID. Requests run as `FabricClientX.Http` activities on the `DbaClientX` `ActivitySource`, and results such as `FabricCollectionResult<T>.OperationId` return the ID so the same value can follow a load through DbaClientX and a Power BI refresh. When an `Activity` is already running, its trace ID is used.

## See also

- FabricClientX.PowerBI: https://github.com/EvotecIT/DbaClientX/blob/master/FabricClientX.PowerBI/README.md
- FabricClientX.OfficeIMO: https://github.com/EvotecIT/DbaClientX/blob/master/FabricClientX.OfficeIMO/README.md
- FabricClientX PowerShell module: https://github.com/EvotecIT/DbaClientX/blob/master/Module-FabricClientX/README.md
- Observability and correlation: https://github.com/EvotecIT/DbaClientX/blob/master/docs/observability-correlation.md
- Package boundaries: https://github.com/EvotecIT/DbaClientX/blob/master/docs/architecture-boundaries.md
