# DbaClientX.AzureTables

Query, write and copy Azure Storage Tables and Azure Cosmos DB for Table entities from .NET.

[![NuGet](https://img.shields.io/nuget/v/DbaClientX.AzureTables)](https://www.nuget.org/packages/DbaClientX.AzureTables) [![Downloads](https://img.shields.io/nuget/dt/DbaClientX.AzureTables)](https://www.nuget.org/packages/DbaClientX.AzureTables)

Part of [DbaClientX](https://github.com/EvotecIT/DbaClientX). It builds on `Azure.Data.Tables` and `DBAClientX.Core`, and plugs Azure Tables into the provider-neutral DbaClientX table-copy engine. Targets `net472` (built on Windows only), `net8.0` and `net10.0`. The `DbaClientX` PowerShell module exposes the same features as `Get-DbaXAzureTableEntity`, `Write-DbaXAzureTableEntity` and `Copy-DbaXAzureTableData`.

## Install

```powershell
dotnet add package DbaClientX.AzureTables
```

## Quick start

```csharp
using DBAClientX.AzureTables;

var tables = new DbaAzureTablesClient(connectionString);

// Insert or replace two entities. The table is created when it does not exist.
await tables.WriteAsync("Reports", new[]
{
    new DbaAzureTableEntity("daily", "2026-12-01", new Dictionary<string, object?> { ["Status"] = "Done", ["Rows"] = 1250 }),
    new DbaAzureTableEntity("daily", "2026-12-02", new Dictionary<string, object?> { ["Status"] = "Failed", ["Rows"] = 0 })
});

// Read them back one page at a time.
string? token = null;
do
{
    var page = await tables.QueryPageAsync("Reports", filter: "PartitionKey eq 'daily'", continuationToken: token);
    foreach (var entity in page.Entities)
    {
        Console.WriteLine($"{entity.RowKey} {entity.Properties["Status"]}");
    }
    token = page.ContinuationToken;
} while (token != null);
```

The connection string can point at an Azure Storage account or a Cosmos DB Table API account. To sign in with Microsoft Entra ID instead, build the store from an `Azure.Data.Tables.TableServiceClient`: `new DbaAzureTablesClient(new AzureSdkTableStore(new TableServiceClient(serviceUri, credential)))`.

## Query entities

`QueryPageAsync(tableName, filter, select, continuationToken, pageSize)` reads one page and returns `DbaAzureTablePage`:

- `Entities` holds `DbaAzureTableEntity` objects with `PartitionKey`, `RowKey`, `Timestamp`, `ETag` and the remaining `Properties`.
- `ContinuationToken` is the service's own opaque token, passed back unchanged, or `null` when the query is complete. A page can hold fewer entities than `pageSize`, or none, while a token is still returned, so loop on the token, not on the entity count.
- `filter` is an OData filter. Build it with `TableClient.CreateQueryFilter` from `Azure.Data.Tables` when it contains user input.
- `select` limits the properties returned. `pageSize` defaults to 1000.

`CountAsync(tableName, filter)` counts matching entities by reading every page of keys, so it costs a full scan of the matching range.

## Write entities

`WriteAsync(tableName, entities, mode, batchSize, createTable)` writes entities in Azure Table transactions:

| `DbaAzureTableWriteMode` | Behavior |
| --- | --- |
| `UpsertReplace` (default) | Insert, or replace the whole existing entity |
| `UpsertMerge` | Insert, or merge the supplied properties into the existing entity |
| `Add` | Insert, and fail when the entity already exists |

Azure runs a transaction only inside one partition, so entities are grouped by `PartitionKey` and split into batches of at most `batchSize` entities (1 to 100, default 100). A batch is also split before it would repeat a `RowKey` or exceed a conservative payload estimate. Each batch commits on its own: when a later batch fails, earlier batches stay written.

Entities are validated before anything is sent:

- Property values can be `string`, `byte[]`, `bool`, `double`, `Guid`, `int`, `long`, `DateTime`, `DateTimeOffset` or `null`. `DateTime` values are stored as UTC. Strings and binary values are limited to 64 KiB.
- `PartitionKey` and `RowKey` are limited to 1 KiB and cannot contain `/`, `\`, `#`, `?` or control characters.
- `PartitionKey`, `RowKey`, `Timestamp` and `ETag` are reserved and cannot appear in `Properties`. Other property names are case-sensitive, so a custom `partitionkey` property is kept.

`CreateTableIfNotExistsAsync` creates a table, and `ClearAsync` deletes every entity while keeping the table.

## Copy tables

`DbaAzureTablesAdapter` is a source and destination for `DbaTableCopyEngine`, so it copies between Azure Tables accounts or to and from any other DbaClientX provider adapter:

```csharp
using DBAClientX.AzureTables;
using DBAClientX.DataMovement;

var source = new DbaAzureTablesAdapter(sourceConnectionString);
var destination = new DbaAzureTablesAdapter(
    destinationConnectionString,
    new DbaAzureTablesOptions
    {
        WriteMode = DbaAzureTableWriteMode.UpsertReplace,
        CreateDestinationTable = true
    });

var result = await new DbaTableCopyEngine().CopyAsync(
    source,
    destination,
    new[] { new DbaTableCopyDefinition("Reports", "ReportsArchive") });
```

- Reads keep the service's continuation tokens between pages. Source pages contain `PartitionKey`, `RowKey`, `Timestamp`, `ETag` and one column per property; an Azure destination needs `PartitionKey` and `RowKey` columns.
- `SourceFilter` and `SelectColumns` filter and project the source. `PartitionKey` and `RowKey` are always selected.
- Writes follow the same partition and 100-entity transaction rules as `WriteAsync`. `BatchSize` sets the transaction size.
- Row-count verification reads every key of the source and destination tables. Set `EnableRowCounts = false` to skip those scans on large tables.
- Clearing the destination is refused unless `AllowClearDestination = true` and the copy sets `DbaTableCopyOptions.ClearDestination`. Before a clear, the adapter also refuses a destination that is a source table on the same service in the same copy plan.
- `TableNameComparison` controls that check. `Auto` compares names case-insensitively for Azure Storage and case-sensitively for Cosmos DB Table API endpoints; set `Ordinal` or `OrdinalIgnoreCase` for custom endpoints.

## Errors

This package does not use the SQL providers' `DbaQueryExecutionException`. Service failures surface as `Azure.RequestFailedException` from `Azure.Data.Tables`, and invalid entities, keys or batch sizes throw `ArgumentException` or `ArgumentOutOfRangeException` before any request is sent.

## See also

- [PowerShell guide: Azure Tables](https://github.com/EvotecIT/DbaClientX/blob/master/docs/powershell-guide.md#azure-tables)
- [Data movement](https://github.com/EvotecIT/DbaClientX/blob/master/docs/data-movement.md)
- [Verified and resumable table copies](https://github.com/EvotecIT/DbaClientX/blob/master/docs/table-copy.md)
- [DBAClientX.Core](https://www.nuget.org/packages/DBAClientX.Core)
- [DbaClientX on GitHub](https://github.com/EvotecIT/DbaClientX)
