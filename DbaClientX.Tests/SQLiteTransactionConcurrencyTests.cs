using System.Reflection;
using System.Threading.Tasks;
using Xunit;

namespace DbaClientX.Tests;

public class SQLiteTransactionConcurrencyTests
{
    [Fact]
    public async Task CommitAndRollback_AreThreadSafe()
    {
        using var sqlite = new DBAClientX.SQLite();
        sqlite.BeginTransaction(":memory:");

        bool commitThrows = false;
        bool rollbackThrows = false;

        var commitTask = Task.Run(() =>
        {
            try
            {
                sqlite.Commit();
            }
            catch (DBAClientX.DbaTransactionException)
            {
                commitThrows = true;
            }
        });

        var rollbackTask = Task.Run(() =>
        {
            try
            {
                sqlite.Rollback();
            }
            catch (DBAClientX.DbaTransactionException)
            {
                rollbackThrows = true;
            }
        });

        await Task.WhenAll(commitTask, rollbackTask);

        Assert.True(commitThrows ^ rollbackThrows);
        Assert.False(sqlite.IsInTransaction);
    }

    [Theory]
    [InlineData(typeof(DBAClientX.SQLite))]
    [InlineData(typeof(DBAClientX.SqlServer))]
    [InlineData(typeof(DBAClientX.PostgreSql))]
    [InlineData(typeof(DBAClientX.MySql))]
    [InlineData(typeof(DBAClientX.Oracle))]
    public async Task BeginTransactionAsync_RejectedStart_KeepsTheStartInProgressReserved(Type clientType)
    {
        using var client = (DBAClientX.DatabaseClientBase)Activator.CreateInstance(clientType)!;
        clientType.GetField("_transactionInitializing", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(client, true);

        // Every further start is refused until the one in progress ends, not only the first.
        for (var attempt = 0; attempt < 2; attempt++)
        {
            await Assert.ThrowsAsync<DBAClientX.DbaTransactionException>(() => client switch
            {
                DBAClientX.SQLite sqlite => sqlite.BeginTransactionAsync(":memory:"),
                DBAClientX.SqlServer sqlServer => sqlServer.BeginTransactionAsync("Server=unreachable.invalid;Database=d;Encrypt=True;Connect Timeout=1"),
                DBAClientX.PostgreSql postgreSql => postgreSql.BeginTransactionAsync("Host=unreachable.invalid;Database=d;SslMode=Require;Timeout=1"),
                DBAClientX.MySql mySql => mySql.BeginTransactionAsync("Server=unreachable.invalid;Database=d;SslMode=Required;Connection Timeout=1"),
                _ => ((DBAClientX.Oracle)client).BeginTransactionAsync("Data Source=unreachable.invalid/x;User Id=u;Password=p;Connection Timeout=1")
            });
        }
    }
}
