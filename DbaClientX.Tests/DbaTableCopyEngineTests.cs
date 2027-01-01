using System.Data;
using DBAClientX.DataMovement;

namespace DbaClientX.Tests;

public partial class DbaTableCopyEngineTests
{
    [Fact]
    public async Task CopyAsync_CopiesPagedRowsClearsDestinationAndReportsProgress()
    {
        var sourceTable = CreateRows(7);
        var source = new MemoryTableCopySource(sourceTable);
        var destination = new MemoryTableCopyDestination();
        var progress = new List<DbaTableCopyProgress>();

        var result = await new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[] { new DbaTableCopyDefinition("SourceRows", "DestinationRows", new[] { "Id" }, "Rows") },
            new DbaTableCopyOptions
            {
                PageSize = 3,
                BatchSize = 2,
                BulkCopyTimeout = 30,
                ClearDestination = true,
                Progress = progress.Add
            });

        Assert.True(destination.ClearCalled);
        Assert.Equal(new[] { 3, 3, 1 }, source.RequestedPageSizes);
        Assert.Equal(new long[] { 0, 3, 6 }, source.RequestedOffsets);
        Assert.Equal(7, destination.Rows.Rows.Count);
        Assert.Equal(7, result.CopiedRows);
        Assert.Equal(7, result.SourceRows);
        Assert.Equal(7, result.DestinationRows);
        Assert.True(result.Verified);
        Assert.Collection(
            progress,
            first => AssertProgress(first, 3, 7, 3),
            second => AssertProgress(second, 6, 7, 3),
            third => AssertProgress(third, 7, 7, 1));
    }

    [Fact]
    public async Task CopyAsync_UnverifiedCopyKeepsInitialSourceBound()
    {
        var source = new MemoryTableCopySource(CreateRows(4)) { SourceRowCountOverride = 2 };
        var destination = new MemoryTableCopyDestination();

        var result = await new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[] { new DbaTableCopyDefinition("SourceRows", "DestinationRows", new[] { "Id" }) },
            new DbaTableCopyOptions { PageSize = 1, VerifyRowCounts = false });

        Assert.Equal(1, source.CountCalls);
        Assert.Equal(2, result.CopiedRows);
        Assert.Equal(new long[] { 0, 1 }, source.RequestedOffsets);
        Assert.False(result.VerificationRequested);
        Assert.False(result.Manifest!.VerificationRequested);
    }

    [Fact]
    public async Task CopyAsync_ReportsVerificationMismatch()
    {
        var source = new MemoryTableCopySource(CreateRows(2));
        var destination = new MemoryTableCopyDestination(destinationRowCountOverride: 1);

        var result = await new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[] { new DbaTableCopyDefinition("SourceRows", "DestinationRows") });

        var tableResult = Assert.Single(result.Tables);
        Assert.False(result.Verified);
        Assert.False(tableResult.Verified);
        Assert.Equal(2, tableResult.SourceRows);
        Assert.Equal(2, tableResult.CopiedRows);
        Assert.Equal(1, tableResult.DestinationRows);
    }

    [Fact]
    public async Task CopyAsync_SkipsReadWhenSourceCountIsZero()
    {
        var source = new MemoryTableCopySource(CreateRows(0));
        var destination = new MemoryTableCopyDestination();

        var result = await new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[] { new DbaTableCopyDefinition("SourceRows", "DestinationRows") },
            new DbaTableCopyOptions { ClearDestination = true });

        Assert.Equal(0, source.ReadCalls);
        Assert.True(destination.ClearCalled);
        Assert.True(result.Verified);
        Assert.Equal(0, result.SourceRows);
        Assert.Equal(0, result.CopiedRows);
        Assert.Equal(0, result.DestinationRows);
    }

    [Fact]
    public async Task CopyAsync_WritesSchemaPageWhenDestinationRequestsEmptyPages()
    {
        var source = new MemoryTableCopySource(CreateRows(0));
        var destination = new MemoryTableCopyDestination { WriteEmptyPages = true };

        var result = await new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[] { new DbaTableCopyDefinition("SourceRows", "DestinationRows") });

        Assert.Equal(1, source.ReadCalls);
        Assert.Equal(new long[] { 0 }, source.RequestedOffsets);
        Assert.Equal(new[] { "DestinationRows" }, destination.WriteOrder);
        Assert.Equal(2, destination.Rows.Columns.Count);
        Assert.Equal(0, destination.Rows.Rows.Count);
        Assert.True(result.Verified);
        Assert.Equal(0, result.SourceRows);
        Assert.Equal(0, result.CopiedRows);
        Assert.Equal(0, result.DestinationRows);
    }

    [Fact]
    public async Task CopyAsync_CopiesRowsFromStaleZeroCountSchemaPage()
    {
        var source = new MemoryTableCopySource(CreateRows(2))
        {
            SourceRowCountOverride = 0
        };
        var destination = new MemoryTableCopyDestination { WriteEmptyPages = true };

        var result = await new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[] { new DbaTableCopyDefinition("SourceRows", "DestinationRows") },
            new DbaTableCopyOptions { PageSize = 1 });

        Assert.Equal(new long[] { 0, 1 }, source.RequestedOffsets);
        Assert.Equal(2, destination.Rows.Rows.Count);
        Assert.Null(result.SourceRows);
        Assert.Equal(2, result.CopiedRows);
        Assert.Equal(2, result.DestinationRows);
    }

    [Fact]
    public async Task CopyAsync_BoundsReadsToKnownSourceRows()
    {
        var source = new MemoryTableCopySource(CreateRows(4))
        {
            SourceRowCountOverride = 2
        };
        var destination = new MemoryTableCopyDestination();

        var result = await new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[] { new DbaTableCopyDefinition("SourceRows", "DestinationRows") },
            new DbaTableCopyOptions { PageSize = 3 });

        Assert.Equal(new long[] { 0 }, source.RequestedOffsets);
        Assert.Equal(new[] { 2 }, source.RequestedPageSizes);
        Assert.Equal(2, destination.Rows.Rows.Count);
        Assert.Equal(2, result.SourceRows);
        Assert.Equal(2, result.CopiedRows);
    }

    [Fact]
    public async Task CopyAsync_BoundsPreflightReadToKnownSourceRows()
    {
        var source = new MemoryTableCopySource(CreateRows(4))
        {
            SourceRowCountOverride = 2
        };
        var destination = new MemoryTableCopyDestination();

        var result = await new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[] { new DbaTableCopyDefinition("SourceRows", "DestinationRows") },
            new DbaTableCopyOptions
            {
                PageSize = 3,
                ClearDestination = true
            });

        Assert.Equal(new long[] { 0 }, source.RequestedOffsets);
        Assert.Equal(new[] { 2 }, source.RequestedPageSizes);
        Assert.Equal(2, destination.Rows.Rows.Count);
        Assert.Equal(2, result.SourceRows);
        Assert.Equal(2, result.CopiedRows);
    }

    [Fact]
    public async Task CopyAsync_DefersInitialDestinationCountWhenDestinationCreatesOnWrite()
    {
        var source = new MemoryTableCopySource(CreateRows(2));
        var destination = new MemoryTableCopyDestination
        {
            ThrowMissingTableOnCountBeforeWrite = true,
            WriteEmptyPages = true
        };

        var result = await new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[] { new DbaTableCopyDefinition("SourceRows", "DestinationRows") });

        Assert.Equal(2, destination.CountCalls);
        Assert.Equal(2, result.SourceRows);
        Assert.Equal(2, result.CopiedRows);
        Assert.Equal(2, result.DestinationRows);
        Assert.True(result.Verified);
    }

    [Fact]
    public async Task CopyAsync_ClearsDestinationTablesInReverseOrderBeforeCopying()
    {
        var source = new MemoryTableCopySource(CreateRows(1));
        var destination = new MemoryTableCopyDestination();

        await new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[]
            {
                new DbaTableCopyDefinition("ProbeResults", "ProbeResults"),
                new DbaTableCopyDefinition("ProbeResultMetadata", "ProbeResultMetadata")
            },
            new DbaTableCopyOptions
            {
                ClearDestination = true,
                VerifyRowCounts = false
            });

        Assert.Equal(new[] { "ProbeResultMetadata", "ProbeResults" }, destination.ClearOrder);
        Assert.Equal(new[] { "ProbeResults", "ProbeResultMetadata" }, destination.WriteOrder);
    }

    [Fact]
    public async Task CopyAsync_DoesNotClearDestinationWhenSourceCountFails()
    {
        var source = new MemoryTableCopySource(CreateRows(1)) { ThrowOnCountRows = true };
        var destination = new MemoryTableCopyDestination();

        await Assert.ThrowsAsync<InvalidOperationException>(() => new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[] { new DbaTableCopyDefinition("SourceRows", "DestinationRows") },
            new DbaTableCopyOptions { ClearDestination = true }));

        Assert.False(destination.ClearCalled);
    }

    [Fact]
    public async Task CopyAsync_DoesNotClearDestinationWhenFirstSourcePageFails()
    {
        var source = new MemoryTableCopySource(CreateRows(1)) { ThrowOnRead = true };
        var destination = new MemoryTableCopyDestination();

        await Assert.ThrowsAsync<InvalidOperationException>(() => new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[] { new DbaTableCopyDefinition("SourceRows", "DestinationRows") },
            new DbaTableCopyOptions { ClearDestination = true }));

        Assert.False(destination.ClearCalled);
    }

    [Fact]
    public async Task CopyAsync_DoesNotClearDestinationWhenFirstSourcePageTransformFails()
    {
        var source = new MemoryTableCopySource(CreateRows(1));
        var destination = new MemoryTableCopyDestination();

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() => new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[]
            {
                new DbaTableCopyDefinition(
                    "SourceRows",
                    "DestinationRows",
                    ColumnMappings: new Dictionary<string, string>
                    {
                        ["DisplayName"] = "Id"
                    })
            },
            new DbaTableCopyOptions { ClearDestination = true }));

        Assert.Contains("duplicate destination column 'Id'", exception.Message);
        Assert.Contains("Id", exception.Message);
        Assert.False(destination.ClearCalled);
    }

    [Fact]
    public async Task CopyAsync_DoesNotClearDestinationWhenFirstSourcePageHasNoDestinationColumns()
    {
        var source = new MemoryTableCopySource(CreateRows(1));
        var destination = new MemoryTableCopyDestination();

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() => new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[]
            {
                new DbaTableCopyDefinition(
                    "SourceRows",
                    "DestinationRows",
                    ExcludedColumns: new[] { "Id", "DisplayName" })
            },
            new DbaTableCopyOptions { ClearDestination = true }));

        Assert.Contains("produced no destination columns", exception.Message);
        Assert.False(destination.ClearCalled);
    }

    [Fact]
    public async Task CopyAsync_DoesNotClearDestinationWhenDestinationPagePreflightFails()
    {
        var source = new MemoryTableCopySource(CreateRows(1));
        var destination = new MemoryTableCopyDestination
        {
            ThrowOnValidatePage = true
        };

        await Assert.ThrowsAsync<InvalidOperationException>(() => new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[] { new DbaTableCopyDefinition("SourceRows", "DestinationRows") },
            new DbaTableCopyOptions { ClearDestination = true }));

        Assert.Equal(1, destination.ValidatePageCalls);
        Assert.False(destination.ClearCalled);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task CopyAsync_PreflightsEverySourcePageBeforeClear(bool verifyContent)
    {
        var source = new MemoryTableCopySource(CreateRows(2));
        var destination = new SessionPreflightDestination(rejectedId: 2);

        await Assert.ThrowsAsync<InvalidOperationException>(() => new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[] { new DbaTableCopyDefinition("SourceRows", "DestinationRows", new[] { "Id" }) { UseKeysetPagination = true } },
            new DbaTableCopyOptions { ClearDestination = true, VerifyContent = verifyContent, PageSize = 1 }));

        Assert.Equal(new[] { 1, 2 }, destination.PreflightIds);
        Assert.False(destination.ClearCalled);
    }

    [Fact]
    public async Task CopyAsync_PreflightsMultipleDefinitionsThroughOneBatchSession()
    {
        var source = new MemoryTableCopySource(CreateRows(2));
        var destination = new BatchSessionPreflightDestination();
        var definitions = new[]
        {
            new DbaTableCopyDefinition("ParentSource", "ParentDestination"),
            new DbaTableCopyDefinition("ChildSource", "ChildDestination")
        };

        await new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            definitions,
            new DbaTableCopyOptions { ClearDestination = true, PageSize = 1 });

        Assert.Equal(1, destination.BatchOpenCalls);
        Assert.Equal(0, destination.SingleOpenCalls);
        Assert.Equal(
            new[] { "ParentDestination:1", "ParentDestination:2", "ChildDestination:1", "ChildDestination:2" },
            destination.PreflightRows);
        Assert.Equal(new[] { "ChildDestination", "ParentDestination" }, destination.ClearOrder);
        Assert.Equal(
            new[] { "ParentDestination", "ParentDestination", "ChildDestination", "ChildDestination" },
            destination.WriteOrder);
    }

    [Fact]
    public async Task CopyAsync_DisposesFirstPageWhenDestinationPagePreflightFails()
    {
        var pageData = CreateRows(1);
        var disposed = false;
        pageData.Disposed += (_, _) => disposed = true;
        var source = new ScriptedTableCopySource(1, new DbaTableCopyPage(pageData));
        var destination = new MemoryTableCopyDestination { ThrowOnValidatePage = true };

        await Assert.ThrowsAsync<InvalidOperationException>(() => new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[] { new DbaTableCopyDefinition("SourceRows", "DestinationRows") },
            new DbaTableCopyOptions { ClearDestination = true }));

        Assert.True(disposed);
        Assert.False(destination.ClearCalled);
    }

    [Fact]
    public async Task CopyAsync_DoesNotPartiallyClearDestinationWhenDestinationPreflightFails()
    {
        var source = new MemoryTableCopySource(CreateRows(1));
        var destination = new MemoryTableCopyDestination
        {
            ThrowOnCountDestinationName = "MissingRows"
        };

        await Assert.ThrowsAsync<InvalidOperationException>(() => new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[]
            {
                new DbaTableCopyDefinition("MissingRows", "MissingRows"),
                new DbaTableCopyDefinition("ExistingRows", "ExistingRows")
            },
            new DbaTableCopyOptions { ClearDestination = true }));

        Assert.False(destination.ClearCalled);
    }

    [Fact]
    public async Task CopyAsync_DoesNotClearDestinationWhenDestinationIsMissingForNonEmptySource()
    {
        var source = new MemoryTableCopySource(CreateRows(1));
        var destination = new MemoryTableCopyDestination
        {
            NullCountDestinationName = "MissingRows"
        };

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() => new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[]
            {
                new DbaTableCopyDefinition("MissingRows", "MissingRows"),
                new DbaTableCopyDefinition("ExistingRows", "ExistingRows")
            },
            new DbaTableCopyOptions { ClearDestination = true }));

        Assert.Contains("could not be counted before ClearDestination", exception.Message);
        Assert.False(destination.ClearCalled);
    }

    [Fact]
    public async Task CopyAsync_DoesNotClearDestinationWhenSourceCountUnknownButFirstPageHasRows()
    {
        var source = new MemoryTableCopySource(CreateRows(1))
        {
            ReturnUnknownSourceRowCount = true
        };
        var destination = new MemoryTableCopyDestination
        {
            NullCountDestinationName = "MissingRows"
        };

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() => new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[]
            {
                new DbaTableCopyDefinition("MissingRows", "MissingRows"),
                new DbaTableCopyDefinition("ExistingRows", "ExistingRows")
            },
            new DbaTableCopyOptions { ClearDestination = true }));

        Assert.Contains("could not be counted before ClearDestination", exception.Message);
        Assert.False(destination.ClearCalled);
    }

    [Fact]
    public async Task CopyAsync_RejectsDuplicateClearDestinationsBeforePreflight()
    {
        var source = new MemoryTableCopySource(CreateRows(1));
        var destination = new MemoryTableCopyDestination();

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() => new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[]
            {
                new DbaTableCopyDefinition("UsersA", "dbo.Users"),
                new DbaTableCopyDefinition("UsersB", "[dbo].[Users]")
            },
            new DbaTableCopyOptions { ClearDestination = true }));

        Assert.Contains("ClearDestination cannot be used with multiple definitions targeting destination", exception.Message);
        Assert.Equal(0, source.CountCalls);
        Assert.False(destination.ClearCalled);
    }

    [Fact]
    public async Task CopyAsync_AllowsCaseDistinctClearDestinations()
    {
        var source = new MemoryTableCopySource(CreateRows(1));
        var destination = new MemoryTableCopyDestination();

        await new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[]
            {
                new DbaTableCopyDefinition("\"Rows\"", "\"Rows\""),
                new DbaTableCopyDefinition("\"rows\"", "\"rows\"")
            },
            new DbaTableCopyOptions
            {
                ClearDestination = true,
                VerifyRowCounts = false
            });

        Assert.Equal(new[] { "\"rows\"", "\"Rows\"" }, destination.ClearOrder);
    }

    [Fact]
    public async Task CopyAsync_AllowsQuotedAndUnquotedClearDestinations()
    {
        var source = new MemoryTableCopySource(CreateRows(1));
        var destination = new MemoryTableCopyDestination();

        await new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[]
            {
                new DbaTableCopyDefinition("\"Rows\"", "\"Rows\""),
                new DbaTableCopyDefinition("Rows", "Rows")
            },
            new DbaTableCopyOptions
            {
                ClearDestination = true,
                VerifyRowCounts = false
            });

        Assert.Equal(new[] { "Rows", "\"Rows\"" }, destination.ClearOrder);
    }

    [Fact]
    public async Task CopyAsync_VerifiesAppendAgainstInitialDestinationRows()
    {
        var source = new MemoryTableCopySource(CreateRows(2));
        var destination = new MemoryTableCopyDestination();
        destination.Rows.Columns.Add("Id", typeof(int));
        destination.Rows.Columns.Add("DisplayName", typeof(string));
        destination.Rows.Rows.Add(100, "Existing");

        var result = await new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[] { new DbaTableCopyDefinition("SourceRows", "DestinationRows", new[] { "Id" }) },
            new DbaTableCopyOptions
            {
                ClearDestination = false,
                VerifyRowCounts = true
            });

        Assert.True(result.Verified);
        Assert.Equal(2, result.SourceRows);
        Assert.Equal(2, result.CopiedRows);
        Assert.Equal(3, result.DestinationRows);
    }

    [Fact]
    public async Task CopyAsync_VerifiesExistingAutoCreateDestinationAgainstInitialRows()
    {
        var source = new MemoryTableCopySource(CreateRows(2));
        var destination = new MemoryTableCopyDestination { WriteEmptyPages = true };
        destination.Rows.Columns.Add("Id", typeof(int));
        destination.Rows.Columns.Add("DisplayName", typeof(string));
        destination.Rows.Rows.Add(100, "Existing");

        var result = await new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[] { new DbaTableCopyDefinition("SourceRows", "DestinationRows", new[] { "Id" }) },
            new DbaTableCopyOptions
            {
                ClearDestination = false,
                VerifyRowCounts = true
            });

        Assert.Equal(2, destination.CountCalls);
        Assert.True(result.Verified);
        Assert.Equal(2, result.CopiedRows);
        Assert.Equal(3, result.DestinationRows);
    }

    [Fact]
    public async Task CopyAsync_AllowsAutoCreateDestinationWhenInitialCountFails()
    {
        var source = new MemoryTableCopySource(CreateRows(2));
        var destination = new MemoryTableCopyDestination
        {
            ThrowMissingTableOnCountBeforeWrite = true,
            WriteEmptyPages = true
        };

        var result = await new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[] { new DbaTableCopyDefinition("SourceRows", "DestinationRows", new[] { "Id" }) },
            new DbaTableCopyOptions
            {
                ClearDestination = false,
                VerifyRowCounts = true
            });

        Assert.Equal(2, destination.CountCalls);
        Assert.True(result.Verified);
        Assert.Equal(2, result.CopiedRows);
        Assert.Equal(2, result.DestinationRows);
    }

    [Fact]
    public async Task CopyAsync_AllowsClearDestinationAutoCreateWhenInitialCountFails()
    {
        var source = new MemoryTableCopySource(CreateRows(2));
        var destination = new MemoryTableCopyDestination
        {
            ThrowMissingTableOnCountBeforeWrite = true,
            WriteEmptyPages = true
        };

        var result = await new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[] { new DbaTableCopyDefinition("SourceRows", "DestinationRows", new[] { "Id" }) },
            new DbaTableCopyOptions
            {
                ClearDestination = true,
                VerifyRowCounts = true
            });

        Assert.True(destination.ClearCalled);
        Assert.True(result.Verified);
        Assert.Equal(2, result.SourceRows);
        Assert.Equal(2, result.CopiedRows);
        Assert.Equal(2, result.DestinationRows);
    }

    [Fact]
    public async Task CopyAsync_FailsAutoCreateVerificationWhenInitialCountFailsAndFinalRowsDoNotMatchCopiedRows()
    {
        var source = new MemoryTableCopySource(CreateRows(2));
        var destination = new MemoryTableCopyDestination(destinationRowCountOverride: 1)
        {
            ThrowMissingTableOnCountBeforeWrite = true,
            WriteEmptyPages = true
        };

        var result = await new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[] { new DbaTableCopyDefinition("SourceRows", "DestinationRows", new[] { "Id" }) },
            new DbaTableCopyOptions
            {
                ClearDestination = false,
                VerifyRowCounts = true
            });

        Assert.False(result.Verified);
        Assert.Equal(2, result.SourceRows);
        Assert.Equal(2, result.CopiedRows);
        Assert.Equal(1, result.DestinationRows);
    }

    [Fact]
    public async Task CopyAsync_DoesNotSuppressNonMissingDestinationCountFailureBeforeClear()
    {
        var source = new MemoryTableCopySource(CreateRows(1));
        var destination = new MemoryTableCopyDestination
        {
            ThrowOnCountBeforeWrite = true,
            WriteEmptyPages = true
        };

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() => new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[] { new DbaTableCopyDefinition("SourceRows", "DestinationRows", new[] { "Id" }) },
            new DbaTableCopyOptions
            {
                ClearDestination = true,
                VerifyRowCounts = true
            }));

        Assert.Contains("Destination count before write failed.", exception.Message);
        Assert.False(destination.ClearCalled);
    }

    [Fact]
    public async Task CopyAsync_ClearDestinationVerificationRequiresCopiedRowsToMatchKnownSourceRows()
    {
        var source = new MemoryTableCopySource(CreateRows(2))
        {
            SourceRowCountOverride = 3
        };
        var destination = new MemoryTableCopyDestination(destinationRowCountOverride: 3);

        var result = await new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[] { new DbaTableCopyDefinition("SourceRows", "DestinationRows", new[] { "Id" }) },
            new DbaTableCopyOptions
            {
                ClearDestination = true,
                VerifyRowCounts = true
            });

        Assert.False(result.Verified);
        Assert.Equal(3, result.SourceRows);
        Assert.Equal(2, result.CopiedRows);
        Assert.Equal(3, result.DestinationRows);
    }

    [Fact]
    public async Task CopyAsync_FailsAppendVerificationForExistingAutoCreateDestinationMismatch()
    {
        var source = new MemoryTableCopySource(CreateRows(2));
        var destination = new MemoryTableCopyDestination(destinationRowCountOverride: 7) { WriteEmptyPages = true };
        destination.Rows.Columns.Add("Id", typeof(int));
        destination.Rows.Columns.Add("DisplayName", typeof(string));
        destination.Rows.Rows.Add(100, "Existing");

        var result = await new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[] { new DbaTableCopyDefinition("SourceRows", "DestinationRows", new[] { "Id" }) },
            new DbaTableCopyOptions
            {
                ClearDestination = false,
                VerifyRowCounts = true
            });

        Assert.False(result.Verified);
        Assert.Equal(2, result.CopiedRows);
        Assert.Equal(7, result.DestinationRows);
    }

    [Fact]
    public async Task CopyAsync_AppendVerificationRequiresCopiedRowsToMatchKnownSourceRows()
    {
        var source = new MemoryTableCopySource(CreateRows(2))
        {
            SourceRowCountOverride = 3
        };
        var destination = new MemoryTableCopyDestination();
        destination.Rows.Columns.Add("Id", typeof(int));
        destination.Rows.Columns.Add("DisplayName", typeof(string));
        destination.Rows.Rows.Add(100, "Existing");

        var result = await new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[] { new DbaTableCopyDefinition("SourceRows", "DestinationRows", new[] { "Id" }) },
            new DbaTableCopyOptions
            {
                ClearDestination = false,
                VerifyRowCounts = true
            });

        Assert.False(result.Verified);
        Assert.Equal(3, result.SourceRows);
        Assert.Equal(2, result.CopiedRows);
        Assert.Equal(3, result.DestinationRows);
    }

    [Fact]
    public async Task CopyAsync_ClearDestinationVerificationUsesCopiedRowsWhenSourceCountUnknown()
    {
        var source = new MemoryTableCopySource(CreateRows(2))
        {
            ReturnUnknownSourceRowCount = true
        };
        var destination = new MemoryTableCopyDestination(destinationRowCountOverride: 1);

        var result = await new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[] { new DbaTableCopyDefinition("SourceRows", "DestinationRows", new[] { "Id" }) },
            new DbaTableCopyOptions
            {
                ClearDestination = true,
                VerifyRowCounts = true
            });

        Assert.False(result.Verified);
        Assert.Null(result.SourceRows);
        Assert.Equal(2, result.CopiedRows);
        Assert.Equal(1, result.DestinationRows);
    }

    [Fact]
    public async Task CopyAsync_AppendVerificationUsesCopiedRowsWhenSourceCountUnknown()
    {
        var source = new MemoryTableCopySource(CreateRows(2))
        {
            ReturnUnknownSourceRowCount = true
        };
        var destination = new MemoryTableCopyDestination(destinationRowCountOverride: 5);
        destination.Rows.Columns.Add("Id", typeof(int));
        destination.Rows.Columns.Add("DisplayName", typeof(string));
        destination.Rows.Rows.Add(100, "Existing");

        var result = await new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[] { new DbaTableCopyDefinition("SourceRows", "DestinationRows", new[] { "Id" }) },
            new DbaTableCopyOptions
            {
                ClearDestination = false,
                VerifyRowCounts = true
            });

        Assert.False(result.Verified);
        Assert.Null(result.SourceRows);
        Assert.Equal(2, result.CopiedRows);
        Assert.Equal(5, result.DestinationRows);
    }

    [Fact]
    public async Task CopyAsync_AppliesColumnMappingsExclusionsAndTypeConversions()
    {
        var sourceTable = new DataTable("SourceRows");
        sourceTable.Columns.Add("Id", typeof(long));
        sourceTable.Columns.Add("DisplayName", typeof(string));
        sourceTable.Columns.Add("IsMaintenance", typeof(int));
        sourceTable.Columns.Add("DurationText", typeof(string));
        sourceTable.Columns.Add("__MigrationRowId", typeof(long));
        sourceTable.Rows.Add(1L, "First", 1, "42", 100L);
        sourceTable.Rows.Add(2L, "Second", 0, "55", 101L);
        var source = new MemoryTableCopySource(sourceTable);
        var destination = new MemoryTableCopyDestination();

        await new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[]
            {
                new DbaTableCopyDefinition(
                    "SourceRows",
                    "DestinationRows",
                    ColumnMappings: new Dictionary<string, string>
                    {
                        ["DisplayName"] = "Name"
                    },
                    ExcludedColumns: new[] { "__MigrationRowId" },
                    ColumnTypeConversions: new Dictionary<string, DbaTableCopyColumnType>
                    {
                        ["IsMaintenance"] = DbaTableCopyColumnType.Boolean,
                        ["DurationText"] = DbaTableCopyColumnType.Int32
                    })
            });

        Assert.DoesNotContain("__MigrationRowId", destination.Rows.Columns.Cast<DataColumn>().Select(static column => column.ColumnName));
        Assert.Contains("Name", destination.Rows.Columns.Cast<DataColumn>().Select(static column => column.ColumnName));
        Assert.Equal(typeof(bool), destination.Rows.Columns["IsMaintenance"]!.DataType);
        Assert.Equal(typeof(int), destination.Rows.Columns["DurationText"]!.DataType);
        Assert.Equal(true, destination.Rows.Rows[0]["IsMaintenance"]);
        Assert.Equal(false, destination.Rows.Rows[1]["IsMaintenance"]);
        Assert.Equal(42, destination.Rows.Rows[0]["DurationText"]);
        Assert.Equal("First", destination.Rows.Rows[0]["Name"]);
    }

    [Fact]
    public async Task CopyAsync_ExcludesMappedColumnsByDestinationName()
    {
        var sourceTable = new DataTable("SourceRows");
        sourceTable.Columns.Add("Id", typeof(long));
        sourceTable.Columns.Add("DisplayName", typeof(string));
        sourceTable.Rows.Add(1L, "First");
        var source = new MemoryTableCopySource(sourceTable);
        var destination = new MemoryTableCopyDestination();

        await new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[]
            {
                new DbaTableCopyDefinition(
                    "SourceRows",
                    "DestinationRows",
                    ColumnMappings: new Dictionary<string, string>
                    {
                        ["DisplayName"] = "Name"
                    },
                    ExcludedColumns: new[] { "Name" })
            });

        Assert.DoesNotContain("DisplayName", destination.Rows.Columns.Cast<DataColumn>().Select(static column => column.ColumnName));
        Assert.DoesNotContain("Name", destination.Rows.Columns.Cast<DataColumn>().Select(static column => column.ColumnName));
        Assert.Contains("Id", destination.Rows.Columns.Cast<DataColumn>().Select(static column => column.ColumnName));
    }

    [Fact]
    public async Task CopyAsync_AppliesColumnMappingsWithExactSourceColumnCase()
    {
        var sourceTable = new DataTable("SourceRows");
        sourceTable.Columns.Add("Name", typeof(string));
        sourceTable.Columns.Add("name", typeof(string));
        sourceTable.Rows.Add("Upper", "Lower");
        var source = new MemoryTableCopySource(sourceTable);
        var destination = new MemoryTableCopyDestination();

        await new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[]
            {
                new DbaTableCopyDefinition(
                    "SourceRows",
                    "DestinationRows",
                    ColumnMappings: new Dictionary<string, string>
                    {
                        ["Name"] = "FullName"
                    })
            });

        Assert.Equal(new[] { "FullName", "name" }, destination.Rows.Columns.Cast<DataColumn>().Select(static column => column.ColumnName));
        Assert.Equal("Upper", destination.Rows.Rows[0]["FullName"]);
        Assert.Equal("Lower", destination.Rows.Rows[0]["name"]);
    }

    [Fact]
    public async Task CopyAsync_ExcludesColumnsUsingSuppliedCollectionComparer()
    {
        var sourceTable = new DataTable("SourceRows");
        sourceTable.Columns.Add("Id", typeof(int));
        sourceTable.Columns.Add("Helper", typeof(string));
        sourceTable.Rows.Add(1, "Skip");
        var source = new MemoryTableCopySource(sourceTable);
        var destination = new MemoryTableCopyDestination();

        await new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[]
            {
                new DbaTableCopyDefinition(
                    "SourceRows",
                    "DestinationRows",
                    ExcludedColumns: new HashSet<string>(new[] { "helper" }, StringComparer.OrdinalIgnoreCase))
            });

        Assert.Equal(new[] { "Id" }, destination.Rows.Columns.Cast<DataColumn>().Select(static column => column.ColumnName));
    }

    [Fact]
    public async Task CopyAsync_AppliesColumnTypeConversionsUsingSuppliedDictionaryComparer()
    {
        var sourceTable = new DataTable("SourceRows");
        sourceTable.Columns.Add("ScoreText", typeof(string));
        sourceTable.Rows.Add("42");
        var source = new MemoryTableCopySource(sourceTable);
        var destination = new MemoryTableCopyDestination();

        await new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[]
            {
                new DbaTableCopyDefinition(
                    "SourceRows",
                    "DestinationRows",
                    ColumnTypeConversions: new Dictionary<string, DbaTableCopyColumnType>(StringComparer.OrdinalIgnoreCase)
                    {
                        ["scoretext"] = DbaTableCopyColumnType.Int32
                    })
            });

        Assert.Equal(typeof(int), destination.Rows.Columns["ScoreText"]!.DataType);
        Assert.Equal(42, destination.Rows.Rows[0]["ScoreText"]);
    }

    public static TheoryData<object, DbaTableCopyColumnType> InexactConversions => new()
    {
        { new byte[] { 1, 2 }, DbaTableCopyColumnType.String },
        { "0.1234567890123456789012345678901", DbaTableCopyColumnType.Decimal }
    };

    // Binary data became the text "System.Byte[]" and long decimals were rounded, and both still verified as equal.
    [Theory]
    [MemberData(nameof(InexactConversions))]
    public async Task CopyAsync_ConversionThatCannotKeepTheValue_WritesNothing(object value, DbaTableCopyColumnType conversion)
    {
        var sourceTable = new DataTable("SourceRows");
        sourceTable.Columns.Add("Value", value.GetType());
        sourceTable.Rows.Add(value);
        var destination = new MemoryTableCopyDestination();

        await Assert.ThrowsAnyAsync<Exception>(() => new DbaTableCopyEngine().CopyAsync(
            new MemoryTableCopySource(sourceTable),
            destination,
            new[]
            {
                new DbaTableCopyDefinition("SourceRows", "DestinationRows",
                    ColumnTypeConversions: new Dictionary<string, DbaTableCopyColumnType> { ["Value"] = conversion })
            }));

        Assert.Empty(destination.Rows.Rows);
    }

    [Fact]
    public async Task CopyAsync_RenamedUtcColumn_StaysUtc()
    {
        var sourceTable = new DataTable("SourceRows");
        sourceTable.Columns.Add("Created", typeof(DateTime)).DateTimeMode = DataSetDateTime.Utc;
        sourceTable.Rows.Add(new DateTime(2026, 1, 2, 3, 4, 5, DateTimeKind.Utc));
        var destination = new MemoryTableCopyDestination();

        await new DbaTableCopyEngine().CopyAsync(
            new MemoryTableCopySource(sourceTable),
            destination,
            new[]
            {
                new DbaTableCopyDefinition("SourceRows", "DestinationRows",
                    ColumnMappings: new Dictionary<string, string> { ["Created"] = "CreatedUtc" })
            });

        Assert.Equal(DateTimeKind.Utc, Assert.IsType<DateTime>(destination.Rows.Rows[0]["CreatedUtc"]).Kind);
    }

    // Column conversions do not depend on the session culture: text dates are ISO with their fraction, and decimal
    // text is never read with thousands separators ("14,5" became 145).
    [Fact]
    public async Task CopyAsync_ColumnTypeConversionsUnderPolishCulture_AreCultureIndependent()
    {
        var sourceTable = new DataTable("SourceRows");
        sourceTable.Columns.Add("Created", typeof(DateTime));
        sourceTable.Columns.Add("Amount", typeof(string));
        sourceTable.Rows.Add(new DateTime(2026, 11, 14, 13, 5, 6, 789).AddTicks(1234), "1234.25");
        sourceTable.Rows.Add(new DateTime(2026, 1, 2, 3, 4, 5), "14,5");
        var destination = new MemoryTableCopyDestination();
        System.Globalization.CultureInfo culture = System.Globalization.CultureInfo.CurrentCulture;
        System.Globalization.CultureInfo.CurrentCulture = new System.Globalization.CultureInfo("pl-PL");
        try
        {
            await new DbaTableCopyEngine().CopyAsync(
                new MemoryTableCopySource(sourceTable),
                destination,
                new[]
                {
                    new DbaTableCopyDefinition(
                        "SourceRows",
                        "DestinationRows",
                        ColumnTypeConversions: new Dictionary<string, DbaTableCopyColumnType>
                        {
                            ["Created"] = DbaTableCopyColumnType.String,
                            ["Amount"] = DbaTableCopyColumnType.Decimal
                        })
                });
        }
        finally
        {
            System.Globalization.CultureInfo.CurrentCulture = culture;
        }

        Assert.Equal(new object[] { "2026-11-14 13:05:06.7891234", "2026-01-02 03:04:05.0000000" },
            destination.Rows.Rows.Cast<DataRow>().Select(static row => row["Created"]).ToArray());
        Assert.Equal(new object[] { 1234.25m, 14.5m },
            destination.Rows.Rows.Cast<DataRow>().Select(static row => row["Amount"]).ToArray());
    }

    [Theory]
    [InlineData(0, null, null)]
    [InlineData(100, 0, null)]
    [InlineData(100, null, -1)]
    public async Task CopyAsync_RejectsInvalidOptions(int pageSize, int? batchSize, int? timeout)
    {
        var source = new MemoryTableCopySource(CreateRows(1));
        var destination = new MemoryTableCopyDestination();

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[] { new DbaTableCopyDefinition("SourceRows", "DestinationRows") },
            new DbaTableCopyOptions
            {
                PageSize = pageSize,
                BatchSize = batchSize,
                BulkCopyTimeout = timeout
            }));
    }

    [Fact]
    public async Task CopyAsync_AllowsInfiniteBulkCopyTimeout()
    {
        var source = new MemoryTableCopySource(CreateRows(1));
        var destination = new MemoryTableCopyDestination();

        var result = await new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[] { new DbaTableCopyDefinition("SourceRows", "DestinationRows") },
            new DbaTableCopyOptions { BulkCopyTimeout = 0 });

        Assert.Equal(1, result.CopiedRows);
    }

    [Fact]
    public async Task CopyAsync_RejectsInvalidDefinitions()
    {
        var source = new MemoryTableCopySource(CreateRows(1));
        var destination = new MemoryTableCopyDestination();

        await Assert.ThrowsAsync<ArgumentException>(() => new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[] { new DbaTableCopyDefinition("", "DestinationRows") }));
    }

    [Fact]
    public async Task CopyAsync_RejectsDuplicateMappedDestinationColumns()
    {
        var source = new MemoryTableCopySource(CreateRows(1));
        var destination = new MemoryTableCopyDestination();

        var exception = await Assert.ThrowsAsync<ArgumentException>(() => new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[]
            {
                new DbaTableCopyDefinition(
                    "SourceRows",
                    "DestinationRows",
                    ColumnMappings: new Dictionary<string, string>
                    {
                        ["FirstName"] = "Name",
                        ["LastName"] = "Name"
                    })
            }));

        Assert.Contains("destination column names cannot contain duplicates", exception.Message);
        Assert.False(destination.ClearCalled);
    }

    [Fact]
    public async Task CopyAsync_AllowsCaseDistinctMappedDestinationColumns()
    {
        var sourceTable = new DataTable("SourceRows");
        sourceTable.Columns.Add("FirstName", typeof(string));
        sourceTable.Columns.Add("LastName", typeof(string));
        sourceTable.Rows.Add("Upper", "Lower");
        var source = new MemoryTableCopySource(sourceTable);
        var destination = new MemoryTableCopyDestination();

        await new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[]
            {
                new DbaTableCopyDefinition(
                    "SourceRows",
                    "DestinationRows",
                    ColumnMappings: new Dictionary<string, string>
                    {
                        ["FirstName"] = "Name",
                        ["LastName"] = "name"
                    })
            });

        Assert.Equal(new[] { "Name", "name" }, destination.Rows.Columns.Cast<DataColumn>().Select(static column => column.ColumnName));
    }

    [Fact]
    public async Task CopyAsync_RejectsMappedDestinationCollisionWithPassthroughColumn()
    {
        var sourceTable = new DataTable("SourceRows");
        sourceTable.Columns.Add("A", typeof(string));
        sourceTable.Columns.Add("B", typeof(string));
        sourceTable.Rows.Add("Mapped", "Passthrough");
        var source = new MemoryTableCopySource(sourceTable);
        var destination = new MemoryTableCopyDestination();

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() => new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[]
            {
                new DbaTableCopyDefinition(
                    "SourceRows",
                    "DestinationRows",
                    ColumnMappings: new Dictionary<string, string>
                    {
                        ["A"] = "B"
                    })
            },
            new DbaTableCopyOptions { ClearDestination = true }));

        Assert.Contains("duplicate destination column 'B'", exception.Message);
        Assert.False(destination.ClearCalled);
    }

    [Fact]
    public async Task CopyAsync_FollowsContinuationTokenAfterShortPage()
    {
        var source = new ScriptedTableCopySource(
            count: null,
            new DbaTableCopyPage(CreateRows(1), "page-2"),
            new DbaTableCopyPage(CreateRows(1), continuationToken: null));
        var destination = new MemoryTableCopyDestination();

        var result = await new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[] { new DbaTableCopyDefinition("SourceRows", "DestinationRows") },
            new DbaTableCopyOptions { PageSize = 100 });

        Assert.Equal(new string?[] { null, "page-2" }, source.RequestedTokens);
        Assert.Equal(2, result.CopiedRows);
        Assert.Equal(2, destination.Rows.Rows.Count);
    }

    [Fact]
    public async Task CopyAsync_FollowsContinuationTokenAfterEmptyPage()
    {
        var source = new ScriptedTableCopySource(
            count: null,
            new DbaTableCopyPage(CreateRows(0), "page-2"),
            new DbaTableCopyPage(CreateRows(1), continuationToken: null));
        var destination = new MemoryTableCopyDestination();

        var result = await new DbaTableCopyEngine().CopyAsync(
            source,
            destination,
            new[] { new DbaTableCopyDefinition("SourceRows", "DestinationRows") });

        Assert.Equal(new string?[] { null, "page-2" }, source.RequestedTokens);
        Assert.Equal(1, result.CopiedRows);
        Assert.Equal(1, destination.Rows.Rows.Count);
    }

    [Fact]
    public async Task CopyAsync_RejectsRepeatedContinuationToken()
    {
        var source = new ScriptedTableCopySource(
            count: null,
            new DbaTableCopyPage(CreateRows(1), "same-token"),
            new DbaTableCopyPage(CreateRows(0), "same-token"));

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() => new DbaTableCopyEngine().CopyAsync(
            source,
            new MemoryTableCopyDestination(),
            new[] { new DbaTableCopyDefinition("SourceRows", "DestinationRows") }));

        Assert.Contains("repeated continuation token", exception.Message);
    }

    [Fact]
    public async Task CopyAsync_ReportsCountedStreamThatEndsEarlyAsUnverified()
    {
        var source = new ScriptedTableCopySource(
            count: 2,
            new DbaTableCopyPage(CreateRows(1), continuationToken: null));

        var result = await new DbaTableCopyEngine().CopyAsync(
            source,
            new MemoryTableCopyDestination(),
            new[] { new DbaTableCopyDefinition("SourceRows", "DestinationRows") });

        Assert.Equal(1, result.CopiedRows);
        Assert.False(result.Verified);
    }

    private static void AssertProgress(DbaTableCopyProgress progress, long rowsCopied, long sourceRows, int pageRows)
    {
        Assert.Equal("Rows", progress.TableName);
        Assert.Equal(rowsCopied, progress.RowsCopied);
        Assert.Equal(sourceRows, progress.SourceRows);
        Assert.Equal(pageRows, progress.PageRows);
        Assert.Equal(rowsCopied * 100d / sourceRows, progress.PercentComplete);
    }

    private static DataTable CreateRows(int rows)
    {
        var table = new DataTable("SourceRows");
        table.Columns.Add("Id", typeof(int));
        table.Columns.Add("DisplayName", typeof(string));

        for (var i = 1; i <= rows; i++)
        {
            table.Rows.Add(i, $"Row {i}");
        }

        return table;
    }

    private sealed class MemoryTableCopySource : IDbaTableCopySource
    {
        private readonly DataTable _rows;

        public MemoryTableCopySource(DataTable rows)
            => _rows = rows;

        public List<long> RequestedOffsets { get; } = new();

        public List<int> RequestedPageSizes { get; } = new();

        public int CountCalls { get; private set; }

        public int ReadCalls { get; private set; }

        public bool ThrowOnCountRows { get; init; }

        public bool ThrowOnRead { get; init; }

        public long? SourceRowCountOverride { get; init; }

        public bool ReturnUnknownSourceRowCount { get; init; }

        public Task<long?> CountRowsAsync(DbaTableCopyDefinition definition, CancellationToken cancellationToken = default)
        {
            CountCalls++;
            if (ThrowOnCountRows)
            {
                throw new InvalidOperationException("Count failed.");
            }

            return Task.FromResult<long?>(ReturnUnknownSourceRowCount ? null : SourceRowCountOverride ?? _rows.Rows.Count);
        }

        public Task<DbaTableCopyPage> ReadPageAsync(DbaTableCopyPageRequest request, CancellationToken cancellationToken = default)
        {
            if (ThrowOnRead)
            {
                throw new InvalidOperationException("Read failed.");
            }

            ReadCalls++;
#pragma warning disable CS0618
            var offset = request.Offset;
#pragma warning restore CS0618
            RequestedOffsets.Add(offset);
            RequestedPageSizes.Add(request.PageSize);

            var page = _rows.Clone();
            page.TableName = request.Definition.DestinationName;
            foreach (var row in _rows.AsEnumerable().Skip((int)offset).Take(request.PageSize))
            {
                page.ImportRow(row);
            }

            long nextOffset = offset + page.Rows.Count;
            return Task.FromResult(DbaTableCopyPage.FromOffset(
                page,
                page.Rows.Count == request.PageSize && nextOffset < _rows.Rows.Count ? nextOffset : null));
        }
    }

    private sealed class ScriptedTableCopySource : IDbaTableCopySource
    {
        private readonly long? _count;
        private readonly Queue<DbaTableCopyPage> _pages;

        public ScriptedTableCopySource(long? count, params DbaTableCopyPage[] pages)
        {
            _count = count;
            _pages = new Queue<DbaTableCopyPage>(pages);
        }

        public List<string?> RequestedTokens { get; } = new();

        public Task<long?> CountRowsAsync(DbaTableCopyDefinition definition, CancellationToken cancellationToken = default)
            => Task.FromResult(_count);

        public Task<DbaTableCopyPage> ReadPageAsync(DbaTableCopyPageRequest request, CancellationToken cancellationToken = default)
        {
            RequestedTokens.Add(request.ContinuationToken);
            if (_pages.Count == 0)
            {
                throw new InvalidOperationException("The scripted source has no page for this request.");
            }

            return Task.FromResult(_pages.Dequeue());
        }
    }

    private sealed class MemoryTableCopyDestination : IDbaTableCopyDestination, IDbaTableCopyPagePreflightDestination, IDbaTableCopyEmptyPageDestination, IDbaTableCopyMissingTableClassifier
    {
        private readonly long? _destinationRowCountOverride;

        public MemoryTableCopyDestination(long? destinationRowCountOverride = null)
            => _destinationRowCountOverride = destinationRowCountOverride;

        public bool ClearCalled { get; private set; }

        public List<string> ClearOrder { get; } = new();

        public List<string> WriteOrder { get; } = new();

        public DataTable Rows { get; } = new("DestinationRows");

        public string? ThrowOnCountDestinationName { get; init; }

        public string? NullCountDestinationName { get; init; }

        public bool ThrowOnCountBeforeWrite { get; init; }

        public bool ThrowMissingTableOnCountBeforeWrite { get; init; }

        public int CountCalls { get; private set; }

        public bool ThrowOnValidatePage { get; init; }

        public int ValidatePageCalls { get; private set; }

        public bool WriteEmptyPages { get; init; }

        public Task ClearAsync(DbaTableCopyDefinition definition, CancellationToken cancellationToken = default)
        {
            ClearCalled = true;
            ClearOrder.Add(definition.DestinationName);
            Rows.Rows.Clear();
            return Task.CompletedTask;
        }

        public Task WritePageAsync(DbaTableCopyDefinition definition, DataTable page, DbaTableCopyOptions options, CancellationToken cancellationToken = default)
        {
            WriteOrder.Add(definition.DestinationName);
            if (Rows.Columns.Count == 0)
            {
                foreach (DataColumn column in page.Columns)
                {
                    var added = Rows.Columns.Add(column.ColumnName, column.DataType);
                    if (column.DataType == typeof(DateTime)) added.DateTimeMode = column.DateTimeMode;
                }
            }

            foreach (DataRow row in page.Rows)
            {
                Rows.ImportRow(row);
            }

            return Task.CompletedTask;
        }

        public Task<long?> CountRowsAsync(DbaTableCopyDefinition definition, CancellationToken cancellationToken = default)
        {
            CountCalls++;
            if (string.Equals(definition.DestinationName, ThrowOnCountDestinationName, StringComparison.Ordinal))
            {
                throw new InvalidOperationException("Destination count failed.");
            }

            if (string.Equals(definition.DestinationName, NullCountDestinationName, StringComparison.Ordinal))
            {
                return Task.FromResult<long?>(null);
            }

            if (ThrowMissingTableOnCountBeforeWrite && WriteOrder.Count == 0)
            {
                throw new InvalidOperationException("no such table: DestinationRows");
            }

            if (ThrowOnCountBeforeWrite && WriteOrder.Count == 0)
            {
                throw new InvalidOperationException("Destination count before write failed.");
            }

            return Task.FromResult<long?>(_destinationRowCountOverride ?? Rows.Rows.Count);
        }

        public void ValidatePage(DbaTableCopyDefinition definition, DataTable page)
        {
            ValidatePageCalls++;
            if (ThrowOnValidatePage)
            {
                throw new InvalidOperationException("Destination page preflight failed.");
            }
        }

        public bool ShouldWriteEmptyPage(DbaTableCopyDefinition definition)
            => WriteEmptyPages;

        public bool IsMissingTableException(Exception exception)
            => exception.Message.Contains("no such table", StringComparison.OrdinalIgnoreCase);
    }

    private sealed class SessionPreflightDestination : IDbaTableCopyDestination, IDbaTableCopySource, IDbaTableCopySchemaPreflightSessionDestination
    {
        private readonly int _rejectedId;

        internal SessionPreflightDestination(int rejectedId) => _rejectedId = rejectedId;

        internal List<int> PreflightIds { get; } = new();

        internal bool ClearCalled { get; private set; }

        public Task<long?> CountRowsAsync(DbaTableCopyDefinition definition, CancellationToken cancellationToken = default)
            => Task.FromResult<long?>(1);

        public Task<DbaTableCopyPage> ReadPageAsync(DbaTableCopyPageRequest request, CancellationToken cancellationToken = default)
            => throw new InvalidOperationException("Destination readback must not run after failed source preflight.");

        public Task ClearAsync(DbaTableCopyDefinition definition, CancellationToken cancellationToken = default)
        {
            ClearCalled = true;
            return Task.CompletedTask;
        }

        public Task WritePageAsync(DbaTableCopyDefinition definition, DataTable page, DbaTableCopyOptions options, CancellationToken cancellationToken = default)
            => Task.CompletedTask;

        public Task<IDbaTableCopySchemaPreflightSession> OpenSchemaPreflightSessionAsync(
            DbaTableCopyDefinition definition,
            DataTable firstPage,
            DbaTableCopyOptions options,
            CancellationToken cancellationToken)
        {
            var session = new Session(this);
            return session.OpenAsync(firstPage, cancellationToken);
        }

        private sealed class Session : IDbaTableCopySchemaPreflightSession
        {
            private readonly SessionPreflightDestination _owner;

            internal Session(SessionPreflightDestination owner) => _owner = owner;

            internal async Task<IDbaTableCopySchemaPreflightSession> OpenAsync(DataTable page, CancellationToken cancellationToken)
            {
                await ValidatePageAsync(page, cancellationToken);
                return this;
            }

            public Task ValidatePageAsync(DataTable page, CancellationToken cancellationToken)
            {
                foreach (DataRow row in page.Rows)
                {
                    int id = Convert.ToInt32(row["Id"], System.Globalization.CultureInfo.InvariantCulture);
                    _owner.PreflightIds.Add(id);
                    if (id == _owner._rejectedId) throw new InvalidOperationException("Later source page rejected.");
                }
                return Task.CompletedTask;
            }

            public ValueTask DisposeAsync() => default;
        }
    }

    private sealed class BatchSessionPreflightDestination :
        IDbaTableCopyDestination,
        IDbaTableCopySchemaPreflightSessionDestination,
        IDbaTableCopySchemaPreflightBatchSessionDestination
    {
        internal int BatchOpenCalls { get; private set; }
        internal int SingleOpenCalls { get; private set; }
        internal List<string> PreflightRows { get; } = new();
        internal List<string> ClearOrder { get; } = new();
        internal List<string> WriteOrder { get; } = new();

        public Task<long?> CountRowsAsync(DbaTableCopyDefinition definition, CancellationToken cancellationToken = default)
            => Task.FromResult<long?>(0);

        public Task ClearAsync(DbaTableCopyDefinition definition, CancellationToken cancellationToken = default)
        {
            ClearOrder.Add(definition.DestinationName);
            return Task.CompletedTask;
        }

        public Task WritePageAsync(DbaTableCopyDefinition definition, DataTable page, DbaTableCopyOptions options, CancellationToken cancellationToken = default)
        {
            WriteOrder.Add(definition.DestinationName);
            return Task.CompletedTask;
        }

        public Task<IDbaTableCopySchemaPreflightSession> OpenSchemaPreflightSessionAsync(
            DbaTableCopyDefinition definition,
            DataTable firstPage,
            DbaTableCopyOptions options,
            CancellationToken cancellationToken)
        {
            SingleOpenCalls++;
            throw new InvalidOperationException("Multiple definitions must use coordinated preflight.");
        }

        public Task<IDbaTableCopySchemaPreflightBatchSession> OpenSchemaPreflightBatchSessionAsync(
            IReadOnlyList<DbaTableCopyDefinition> definitions,
            IReadOnlyList<DataTable?> firstPages,
            DbaTableCopyOptions options,
            CancellationToken cancellationToken)
        {
            BatchOpenCalls++;
            return Task.FromResult<IDbaTableCopySchemaPreflightBatchSession>(new BatchSession(this, definitions));
        }

        private sealed class BatchSession : IDbaTableCopySchemaPreflightBatchSession
        {
            private readonly BatchSessionPreflightDestination _owner;
            private readonly IReadOnlyList<DbaTableCopyDefinition> _definitions;

            internal BatchSession(
                BatchSessionPreflightDestination owner,
                IReadOnlyList<DbaTableCopyDefinition> definitions)
            {
                _owner = owner;
                _definitions = definitions;
            }

            public Task ValidatePageAsync(int definitionIndex, DataTable page, CancellationToken cancellationToken)
            {
                foreach (DataRow row in page.Rows)
                {
                    _owner.PreflightRows.Add(
                        _definitions[definitionIndex].DestinationName + ":" +
                        Convert.ToString(row["Id"], System.Globalization.CultureInfo.InvariantCulture));
                }
                return Task.CompletedTask;
            }

            public ValueTask DisposeAsync() => default;
        }
    }
}
