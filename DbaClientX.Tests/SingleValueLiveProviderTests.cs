using DBAClientX;

namespace DbaClientX.Tests;

/// <summary>Single values from each server provider; each test runs when its connection variable is set.</summary>
public class SingleValueLiveProviderTests
{
    private const string FirstOfMany = "SELECT 42 AS answer, 'ignored' AS other UNION ALL SELECT 7, 'x'";
    private const string NullValue = "SELECT NULL AS answer";

    [Fact]
    [Trait("Category", "LiveProvider")]
    public async Task SqlServer_ReturnsTheFirstValueOrNull()
    {
        using var client = new SqlServer { ReturnType = ReturnType.SingleValue };
        var connection = LiveConnectionString("DBACLIENTX_SQLSERVER_TEST_CONNECTION", "SQL Server");

        Assert.Equal(42L, Convert.ToInt64(client.Query(connection, FirstOfMany)));
        Assert.Equal(42L, Convert.ToInt64(await client.QueryAsync(connection, FirstOfMany)));
        Assert.Null(client.Query(connection, NullValue));
        Assert.Null(await client.QueryAsync(connection, "SELECT 1 AS answer WHERE 1 = 0"));
    }

    [Fact]
    [Trait("Category", "LiveProvider")]
    public async Task PostgreSql_ReturnsTheFirstValueOrNull()
    {
        using var client = new DBAClientX.PostgreSql { ReturnType = ReturnType.SingleValue };
        var connection = LiveConnectionString("DBACLIENTX_POSTGRESQL_TEST_CONNECTION", "PostgreSQL");

        Assert.Equal(42L, Convert.ToInt64(client.Query(connection, FirstOfMany)));
        Assert.Equal(42L, Convert.ToInt64(await client.QueryAsync(connection, FirstOfMany)));
        Assert.Null(client.Query(connection, NullValue));
        Assert.Null(await client.QueryAsync(connection, "SELECT 1 AS answer WHERE 1 = 0"));
    }

    [Fact]
    [Trait("Category", "LiveProvider")]
    public async Task MySql_ReturnsTheFirstValueOrNull()
    {
        using var client = new DBAClientX.MySql { ReturnType = ReturnType.SingleValue };
        var connection = LiveConnectionString("DBACLIENTX_MYSQL_TEST_CONNECTION", "MySQL");

        Assert.Equal(42L, Convert.ToInt64(client.Query(connection, FirstOfMany)));
        Assert.Equal(42L, Convert.ToInt64(await client.QueryAsync(connection, FirstOfMany)));
        Assert.Null(client.Query(connection, NullValue));
        Assert.Null(await client.QueryAsync(connection, "SELECT 1 AS answer FROM DUAL WHERE 1 = 0"));
    }

    private static string LiveConnectionString(string variable, string provider)
    {
        var connectionString = Environment.GetEnvironmentVariable(variable);
        Assert.SkipWhen(string.IsNullOrWhiteSpace(connectionString), $"Set {variable} to an isolated {provider} database.");
        return connectionString!;
    }
}
