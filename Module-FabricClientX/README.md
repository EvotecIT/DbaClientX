# FabricClientX PowerShell Module

PowerShell commands for Microsoft Fabric and Power BI: find workspaces and items, refresh semantic models, and load
CSV files into a Fabric Warehouse.

[![PowerShell Gallery version](https://img.shields.io/powershellgallery/v/FabricClientX.svg)](https://www.powershellgallery.com/packages/FabricClientX)
[![PowerShell Gallery downloads](https://img.shields.io/powershellgallery/dt/FabricClientX.svg)](https://www.powershellgallery.com/packages/FabricClientX)

FabricClientX is released separately from DbaClientX, with its own version. It runs on Windows PowerShell 5.1 and
PowerShell 7.6 or later, and is built on the [FabricClientX.Core](../FabricClientX.Core), [FabricClientX.PowerBI](../FabricClientX.PowerBI)
and [FabricClientX.OfficeIMO](../FabricClientX.OfficeIMO) packages.

```powershell
Install-Module FabricClientX -Scope CurrentUser
```

## Commands

| Task | Commands |
| --- | --- |
| Sign in with a token you acquired | [`New-FabricXTokenProvider`](Docs/New-FabricXTokenProvider.md), [`New-FabricXWarehouseConnectionOptions`](Docs/New-FabricXWarehouseConnectionOptions.md) |
| Find workspaces and items | [`Get-FabricXWorkspace`](Docs/Get-FabricXWorkspace.md), [`Get-FabricXItem`](Docs/Get-FabricXItem.md) |
| Refresh Power BI semantic models | [`Get-FabricXPowerBISemanticModel`](Docs/Get-FabricXPowerBISemanticModel.md), [`Invoke-FabricXPowerBIRefresh`](Docs/Invoke-FabricXPowerBIRefresh.md), [`Stop-FabricXPowerBIRefresh`](Docs/Stop-FabricXPowerBIRefresh.md) |
| Load a CSV into Fabric Warehouse, then refresh | [`Invoke-FabricXCsvWorkflow`](Docs/Invoke-FabricXCsvWorkflow.md) |

## Sign in

FabricClientX never acquires or stores credentials. Get a token with `Get-AzAccessToken` or your own identity code,
and pass it with its expiry. Each API needs a token for its own resource:

| Commands | Token resource |
| --- | --- |
| Workspaces and items | `https://api.fabric.microsoft.com` |
| Power BI semantic models and refreshes | `https://analysis.windows.net/powerbi/api` |
| Fabric Warehouse loads | `https://database.windows.net` |

```powershell
$token = Get-AzAccessToken -ResourceUrl 'https://api.fabric.microsoft.com' -AsSecureString
$fabric = New-FabricXTokenProvider -AccessToken $token.Token -ExpiresOn $token.ExpiresOn
```

## Find workspaces and items

```powershell
foreach ($workspace in Get-FabricXWorkspace -TokenProvider $fabric) {
    Get-FabricXItem -TokenProvider $fabric -WorkspaceId $workspace.Id
}
```

## Refresh a semantic model

```powershell
$token = Get-AzAccessToken -ResourceUrl 'https://analysis.windows.net/powerbi/api' -AsSecureString
$powerBi = New-FabricXTokenProvider -AccessToken $token.Token -ExpiresOn $token.ExpiresOn

Get-FabricXPowerBISemanticModel -TokenProvider $powerBi -WorkspaceId $workspaceId | Where-Object IsRefreshable

Invoke-FabricXPowerBIRefresh -TokenProvider $powerBi -WorkspaceId $workspaceId -SemanticModelId $modelId -Wait -TimeoutMinutes 30
```

With `-Wait`, a refresh that does not finish in time ends the command with an error and keeps running in Power BI;
nothing cancels it for you. To be able to cancel, start the refresh without `-Wait`, which returns as soon as Power BI
accepts it, and pass that result to `Stop-FabricXPowerBIRefresh`.

```powershell
$refresh = Invoke-FabricXPowerBIRefresh -TokenProvider $powerBi -WorkspaceId $workspaceId -SemanticModelId $modelId
$refresh | Stop-FabricXPowerBIRefresh -TokenProvider $powerBi -Confirm
```

Commands that change something support `-WhatIf` and `-Confirm`.

## Load a CSV into Fabric Warehouse

`Invoke-FabricXCsvWorkflow` reads the CSV with OfficeIMO.Csv, bulk loads it into a Warehouse table through
DbaClientX's SQL Server provider and can then refresh a semantic model. It builds a plan first, with secrets
redacted, so `-WhatIf` shows what would happen:

```powershell
$token = Get-AzAccessToken -ResourceUrl 'https://database.windows.net' -AsSecureString
$warehouseOptions = New-FabricXWarehouseConnectionOptions -AccessToken $token.Token -ExpiresOn $token.ExpiresOn

Invoke-FabricXCsvWorkflow `
    -CsvPath .\sales.csv `
    -SourceName Sales `
    -WarehouseConnectionString $warehouseConnectionString `
    -WarehouseConnectionOptions $warehouseOptions `
    -DestinationTable dbo.Sales `
    -Refresh -PowerBiTokenProvider $powerBi -WorkspaceId $workspaceId -SemanticModelId $modelId -Wait `
    -WhatIf
```

Pass `-CsvReaderOptions` (an `OfficeIMO.Csv.CsvLoadOptions`) to change delimiters, quoting or schema inference.

## .NET

The commands are thin over the FabricClientX packages, which .NET code can use directly. `FabricClientX.Core` and
`FabricClientX.PowerBI` need no database provider; only `FabricClientX.OfficeIMO` brings in the DbaClientX SQL Server
provider for Warehouse loads.

```powershell
dotnet add package FabricClientX.PowerBI
```

## More

- [Command help](Docs/Readme.md), also available through `Get-Help`
- [Why FabricClientX and DbaClientX share a repository](../docs/architecture-decision.md)
- [DbaClientX](../README.md), the database module
