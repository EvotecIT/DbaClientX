# FabricClientX.OfficeIMO

Load a CSV file into a Microsoft Fabric Warehouse and then refresh a Power BI semantic model, as one planned and correlated workflow.

[![NuGet](https://img.shields.io/nuget/v/FabricClientX.OfficeIMO)](https://www.nuget.org/packages/FabricClientX.OfficeIMO) [![Downloads](https://img.shields.io/nuget/dt/FabricClientX.OfficeIMO)](https://www.nuget.org/packages/FabricClientX.OfficeIMO)

Part of the FabricClientX family, which is built in the [DbaClientX repository](https://github.com/EvotecIT/DbaClientX) but released separately with its own version. It depends on `OfficeIMO.CSV` to read the file, `DBAClientX.SqlServer` to bulk load the Warehouse through `SqlServerCompatibilityProfile.FabricWarehouse`, and `FabricClientX.PowerBI` for the refresh. Targets `net472`, `net8.0` and `net10.0` (`net472` builds only on Windows). The API is pre-1.0 and may change.

## Install

```bash
dotnet add package FabricClientX.OfficeIMO
```

## Quick start

Create a request, check the plan, then run it with a Warehouse client and a Power BI client:

```csharp
using DBAClientX;
using FabricClientX;
using FabricClientX.OfficeIMO;
using FabricClientX.PowerBI;
using Microsoft.Data.SqlClient;
using OfficeIMO.CSV;

// Acquire both tokens with your own identity code.
string sqlToken = "<token for FabricWarehouseProfile.SqlAccessTokenScope>";
string powerBiToken = "<token for PowerBiClient.DefaultScope>";
// Pass the expiry that came with the token: FixedFabricTokenProvider trusts it and returns the token until then.
DateTimeOffset expiresOn = DateTimeOffset.Parse("<expiry returned with the token>");
Guid workspaceId = Guid.Parse("00000000-0000-0000-0000-000000000001");
Guid semanticModelId = Guid.Parse("00000000-0000-0000-0000-000000000002");

string connectionString = FabricWarehouseProfile.BuildConnectionString(
    "abc123.datawarehouse.fabric.microsoft.com",
    "Sales");

var request = new CsvFabricWorkflowRequest(
    csvPath: "sales.csv",
    sourceName: "Daily sales",
    warehouseConnectionString: connectionString,
    destinationTable: "dbo.Sales")
{
    CsvReaderOptions = new CsvReaderOptions { Delimiter = ';', InferSchema = true },
    RefreshAfterLoad = true,
    WorkspaceId = workspaceId,
    SemanticModelId = semanticModelId,
    RefreshTimeout = TimeSpan.FromMinutes(30)
};

var workflow = new CsvFabricWorkflow();
CsvFabricWorkflowPlan plan = workflow.CreatePlan(request);
Console.WriteLine($"{plan.SourceName} -> {plan.DestinationTable}, refresh: {plan.RefreshAfterLoad}, operation {plan.OperationId}");

using var warehouse = new SqlServer
{
    ConnectionOptions = new SqlServerConnectionOptions
    {
        CompatibilityProfile = SqlServerCompatibilityProfile.FabricWarehouse,
        AccessTokenCallback = (parameters, cancellationToken) =>
            Task.FromResult(new SqlAuthenticationToken(sqlToken, expiresOn))
    }
};

using var httpClient = new HttpClient();
var powerBiOptions = new FabricClientOptions(httpClient, new FixedFabricTokenProvider(powerBiToken, expiresOn))
{
    BaseAddress = PowerBiClient.DefaultBaseAddress
};
var powerBi = new PowerBiClient(new FabricHttpClient(powerBiOptions));

CsvFabricWorkflowResult result = await workflow.ExecuteAsync(plan, warehouse, powerBi);
Console.WriteLine($"{result.RowsCopied} rows, refresh {result.RefreshSettlement?.Detail.Status}");
```

Leave out `RefreshAfterLoad` and the Power BI client to load the Warehouse only.

## Authentication

Nothing in the workflow acquires or stores credentials, and the `HttpClient` lifetime stays with you.

- The Warehouse client signs in through `SqlServerConnectionOptions.AccessTokenCallback` with a token for `FabricWarehouseProfile.SqlAccessTokenScope` (`https://database.windows.net/.default`). Reuse the same delegate to keep SqlClient connection pooling.
- The Power BI client needs a token for `PowerBiClient.DefaultScope` (`https://analysis.windows.net/powerbi/api/.default`).

## Plan before writing

`CreatePlan` validates the request and takes a snapshot of it without writing anything. It checks that:

- the CSV file exists;
- the connection string points at a `*.datawarehouse.fabric.microsoft.com` endpoint on port 1433, names a warehouse other than `master`, uses mandatory encryption with certificate validation, carries no SQL or Windows credentials and does not enable MARS;
- the bulk-copy options contain none of the flags Fabric Warehouse ignores (`CheckConstraints`, `TableLock`, `KeepNulls`, `FireTriggers`);
- `WorkspaceId` and `SemanticModelId` are set when `RefreshAfterLoad` is true.

The plan exposes only the source name, destination table, refresh targets, the W3C `OperationId` and a SHA-256 `DefinitionFingerprint`; the file path and connection string stay out of it. Changes to the request after `CreatePlan` do not affect the plan; create a new plan instead. A CSV schema converter that captures state is rejected because it cannot be fingerprinted.

## Load the Warehouse

`ExecuteAsync` requires a `SqlServer` client whose `ConnectionOptions.CompatibilityProfile` is `SqlServerCompatibilityProfile.FabricWarehouse`. It streams the file through OfficeIMO's forward-only CSV reader into `SqlServer.BulkInsertWithResultAsync`, without a client transaction, and reports the provider's `RowsCopied`. This package does not duplicate SQL or bulk-copy behavior; it uses DbaClientX for both.

- `CsvReaderOptions` defaults to schema inference. An instance you assign is used as given, so set `InferSchema` or a `Schema` on it to keep typed columns.
- `BulkInsertOptions` (`SqlServerBulkInsertOptions`) defaults to `AutoCreateTable = true`. `BatchSize` and `BulkCopyTimeout` (seconds, 0 for none) pass through to the bulk copy.
- Direct bulk copy into Fabric Warehouse is a Microsoft Fabric preview capability; `plan.UsesPreviewDirectBulkCopy` reports it. Try the workflow in a test workspace with Fabric capacity before pointing it at important data.

## Refresh after the load

With `RefreshAfterLoad = true`, the workflow starts a refresh of the semantic model only after the load succeeds, using `RefreshRequest` (a `PowerBiRefreshRequest`). It waits for the refresh to finish unless `WaitForRefresh` is false, for up to `RefreshTimeout` (1 hour by default), polling every `RefreshPollInterval` (10 seconds). `result.RefreshStart` holds the accepted refresh, so it can still be cancelled with `PowerBiClient.CancelRefreshAsync`, and `result.RefreshSettlement` holds the final status.

The same `OperationId` runs through planning, the Warehouse load and the refresh. Set `request.OperationId` to continue a trace you already have.

## Dependency direction

OfficeIMO does not reference this package. The dependency points from this adapter to `OfficeIMO.CSV`, so OfficeIMO users get an opt-in Fabric path without Fabric dependencies in the document libraries, and FabricClientX users do not need OfficeIMO unless they install this package.

## See also

- FabricClientX.Core: https://github.com/EvotecIT/DbaClientX/blob/master/FabricClientX.Core/README.md
- FabricClientX.PowerBI: https://github.com/EvotecIT/DbaClientX/blob/master/FabricClientX.PowerBI/README.md
- `Invoke-FabricXCsvWorkflow` in the FabricClientX PowerShell module: https://github.com/EvotecIT/DbaClientX/blob/master/Module-FabricClientX/Docs/Invoke-FabricXCsvWorkflow.md
- Observability and correlation: https://github.com/EvotecIT/DbaClientX/blob/master/docs/observability-correlation.md
- Package boundaries: https://github.com/EvotecIT/DbaClientX/blob/master/docs/architecture-boundaries.md
