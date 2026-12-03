using DBAClientX;
using DBAClientX.SqlServerMonitoring;
using Microsoft.Data.SqlClient;
using Xunit;

namespace DbaClientX.Tests;

public class SqlServerMonitoringTests
{
    private sealed class TokenlessCancellationSqlServer : SqlServer
    {
        private readonly CancellationTokenSource _cancellationSource;

        public TokenlessCancellationSqlServer(CancellationTokenSource cancellationSource)
            => _cancellationSource = cancellationSource;

        protected override Task OpenConnectionAsync(SqlConnection connection, CancellationToken cancellationToken)
        {
            _cancellationSource.Cancel();
            return Task.FromException(new OperationCanceledException());
        }
    }

    [Fact]
    public void BuildConnectionString_WithMonitoringOptions_KeepsEncryptionAndAppliesDiagnosticsSettings()
    {
        string connectionString = SqlServer.BuildConnectionString(
            "sql01",
            "master",
            integratedSecurity: true,
            port: 14330,
            ssl: true,
            trustServerCertificate: true,
            connectTimeoutSeconds: 7,
            applicationName: "unit-test");

        var builder = new SqlConnectionStringBuilder(connectionString);

        Assert.Equal("sql01,14330", builder.DataSource);
        Assert.Equal("master", builder.InitialCatalog);
        Assert.True(builder.IntegratedSecurity);
        Assert.True(builder.Encrypt);
        Assert.True(builder.TrustServerCertificate);
        Assert.Equal(7, builder.ConnectTimeout);
        Assert.Equal("unit-test", builder.ApplicationName);
    }

    [Fact]
    public void BuildConnectionString_WithInvalidTimeout_ThrowsArgumentOutOfRangeException()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            SqlServer.BuildConnectionString("sql01", "master", true, connectTimeoutSeconds: 0));
    }

    [Fact]
    public void BuildConnectionString_WithLegacySignature_RemainsCallable()
    {
        string connectionString = SqlServer.BuildConnectionString(
            "sql01",
            "master",
            true,
            null,
            null,
            1433,
            true);

        var builder = new SqlConnectionStringBuilder(connectionString);

        Assert.Equal("sql01,1433", builder.DataSource);
        Assert.Equal("master", builder.InitialCatalog);
        Assert.True(builder.IntegratedSecurity);
        Assert.True(builder.Encrypt);
    }

    [Fact]
    public void NormalizeSqlDateTimeUtc_WithUnspecifiedKind_TreatsValueAsUtc()
    {
        var value = new DateTime(2026, 5, 25, 12, 30, 0, DateTimeKind.Unspecified);

        DateTime normalized = SqlServerMonitoringMappers.NormalizeSqlDateTimeUtc(value);

        Assert.Equal(DateTimeKind.Utc, normalized.Kind);
        Assert.Equal(value.Ticks, normalized.Ticks);
    }

    [Fact]
    public void MonitoringOptions_Includes_ReturnsTrueOnlyForRequestedScopes()
    {
        var options = new SqlServerMonitoringOptions
        {
            Scope = SqlServerMonitoringScope.Connectivity | SqlServerMonitoringScope.DatabaseState
        };

        Assert.True(options.Includes(SqlServerMonitoringScope.Connectivity));
        Assert.True(options.Includes(SqlServerMonitoringScope.DatabaseState));
        Assert.False(options.Includes(SqlServerMonitoringScope.AgentJobs));
    }

    [Fact]
    public void MonitoringScope_All_RetainsPublishedValueAndWorkloadIsOptIn()
    {
        var options = new SqlServerMonitoringOptions
        {
            Scope = SqlServerMonitoringScope.All
        };

        Assert.True(options.Includes(SqlServerMonitoringScope.AvailabilityGroups));
        Assert.Equal(127, (int)options.Scope);
        Assert.False(options.Includes(SqlServerMonitoringScope.QueryStore));
        Assert.False(options.Includes(SqlServerMonitoringScope.IndexUsage));
        options.Scope |= SqlServerMonitoringScope.Workload;
        Assert.True(options.Includes(SqlServerMonitoringScope.QueryStore));
        Assert.True(options.Includes(SqlServerMonitoringScope.IndexUsage));
    }

    [Fact]
    public void AvailabilityGroupHealth_WithMissingState_IsNotHealthy()
    {
        var health = new SqlServerAvailabilityGroupHealth
        {
            AvailabilityGroupName = "ag01",
            ReplicaServerName = "sql01"
        };

        Assert.False(health.IsHealthy);
    }

    [Fact]
    public void MonitoringTarget_DefaultsToIntegratedSecurityAndMaster()
    {
        var target = new SqlServerMonitoringTarget
        {
            ServerOrInstance = "sql01"
        };

        Assert.True(target.IntegratedSecurity);
        Assert.Equal("master", target.Database);
        Assert.Equal("DbaClientX.Monitoring", target.ApplicationName);
    }

    [Fact]
    public async Task GetConnectionDiagnosticsAsync_WhenProviderThrowsTokenlessCancellation_NormalizesCallerCancellation()
    {
        using var cancellation = new CancellationTokenSource();
        using var sqlServer = new TokenlessCancellationSqlServer(cancellation);
        var target = new SqlServerMonitoringTarget
        {
            ServerOrInstance = "sql01",
            TrustServerCertificate = true
        };

        var exception = await Assert.ThrowsAsync<OperationCanceledException>(() =>
            sqlServer.GetConnectionDiagnosticsAsync(target, cancellation.Token));

        Assert.Equal(cancellation.Token, exception.CancellationToken);
        var providerException = Assert.IsType<OperationCanceledException>(exception.InnerException);
        Assert.Equal(default, providerException.CancellationToken);
    }

    [Fact]
    public async Task GetConnectionDiagnosticsAsync_WithTokenConnection_OpensWithTheTokenCallback()
    {
        using var cancellation = new CancellationTokenSource();
        using var sqlServer = new CallbackCapturingSqlServer(cancellation);
        var connection = new SqlServerConnectionSettings("sql01")
        {
            AccessTokenCallback = SqlServerConnectionSettings.CreateAccessTokenCallback("token", DateTimeOffset.UtcNow.AddHours(1))
        };
        var target = new SqlServerMonitoringTarget { ServerOrInstance = "sql01", Connection = connection };

        await Assert.ThrowsAsync<OperationCanceledException>(() =>
            sqlServer.GetConnectionDiagnosticsAsync(target, cancellation.Token));

        Assert.Same(connection.AccessTokenCallback, Assert.Single(sqlServer.Callbacks));
    }

    [Fact]
    public async Task GetConnectionDiagnosticsAsync_AfterATokenTarget_OpensTheNextTargetWithoutTheToken()
    {
        using var sqlServer = new CallbackCapturingSqlServer(cancellationSource: null);
        var tokenTarget = new SqlServerMonitoringTarget
        {
            ServerOrInstance = "sql01",
            Connection = new SqlServerConnectionSettings("sql01")
            {
                AccessTokenCallback = SqlServerConnectionSettings.CreateAccessTokenCallback("token", DateTimeOffset.UtcNow.AddHours(1))
            }
        };
        var loginTarget = new SqlServerMonitoringTarget
        {
            ServerOrInstance = "sql02",
            Connection = new SqlServerConnectionSettings("sql02") { UserName = "reader" }
        };
        var windowsTarget = new SqlServerMonitoringTarget { ServerOrInstance = "sql03", Connection = new SqlServerConnectionSettings("sql03") };

        foreach (var target in new[] { tokenTarget, loginTarget, windowsTarget })
        {
            await sqlServer.GetConnectionDiagnosticsAsync(target);
        }

        Assert.Equal(3, sqlServer.Callbacks.Count);
        Assert.Same(tokenTarget.Connection.AccessTokenCallback, sqlServer.Callbacks[0]);
        Assert.Null(sqlServer.Callbacks[1]);
        Assert.Null(sqlServer.Callbacks[2]);
        Assert.Null(sqlServer.ConnectionOptions.AccessTokenCallback);
    }

    [Fact]
    public async Task GetConnectionDiagnosticsAsync_ClientWithAToken_OpensAWindowsTargetWithoutIt()
    {
        using var sqlServer = new CallbackCapturingSqlServer(cancellationSource: null);
        sqlServer.ConnectionOptions.AccessTokenCallback = SqlServerConnectionSettings.CreateAccessTokenCallback("token", DateTimeOffset.UtcNow.AddHours(1));
        var windowsTarget = new SqlServerMonitoringTarget { ServerOrInstance = "sql03", Connection = new SqlServerConnectionSettings("sql03") };

        var diagnostics = await sqlServer.GetConnectionDiagnosticsAsync(windowsTarget);

        // SqlClient refuses a token callback on an integrated-security connection, so reaching Open shows none was set.
        Assert.Null(Assert.Single(sqlServer.Callbacks));
        Assert.False(diagnostics.Connected);
    }

    [Fact]
    public async Task GetConnectionDiagnosticsAsync_TargetWithConnection_UsesTheCreateConnectionOverride()
    {
        using var sqlServer = new OverridingSqlServer();
        sqlServer.ConnectionOptions.AccessTokenCallback = SqlServerConnectionSettings.CreateAccessTokenCallback("client", DateTimeOffset.UtcNow.AddHours(1));
        var tokenTarget = new SqlServerMonitoringTarget
        {
            ServerOrInstance = "sql01",
            Connection = new SqlServerConnectionSettings("sql01")
            {
                AccessTokenCallback = SqlServerConnectionSettings.CreateAccessTokenCallback("target", DateTimeOffset.UtcNow.AddHours(1))
            }
        };
        var windowsTarget = new SqlServerMonitoringTarget { ServerOrInstance = "sql02", Connection = new SqlServerConnectionSettings("sql02") };

        await sqlServer.GetConnectionDiagnosticsAsync(tokenTarget);
        await sqlServer.GetConnectionDiagnosticsAsync(windowsTarget);

        Assert.Equal(2, sqlServer.Created.Count);
        Assert.Same(tokenTarget.Connection.AccessTokenCallback, sqlServer.Created[0].AccessTokenCallback);
        Assert.Null(sqlServer.Created[1].AccessTokenCallback);
    }

    private sealed class OverridingSqlServer : SqlServer
    {
        internal List<SqlConnection> Created { get; } = new();

        protected override SqlConnection CreateConnection(string connectionString)
        {
            var connection = base.CreateConnection(connectionString);
            Created.Add(connection);
            return connection;
        }

        protected override Task OpenConnectionAsync(SqlConnection connection, CancellationToken cancellationToken)
            => Task.FromException(new InvalidOperationException("No server in tests."));
    }

    private sealed class CallbackCapturingSqlServer(CancellationTokenSource? cancellationSource) : SqlServer
    {
        internal List<object?> Callbacks { get; } = new();

        protected override Task OpenConnectionAsync(SqlConnection connection, CancellationToken cancellationToken)
        {
            Callbacks.Add(connection.AccessTokenCallback);
            cancellationSource?.Cancel();
            return Task.FromException(cancellationSource is null
                ? new InvalidOperationException("No server in tests.")
                : new OperationCanceledException());
        }
    }

    [Theory]
    [InlineData(18456, "authentication")]
    [InlineData(4060, "database-unavailable")]
    [InlineData(-2, "timeout")]
    public void MonitoringClassification_UsesSanitizedProviderErrorCodes(int providerErrorCode, string expected)
    {
        var exception = new DbaQueryExecutionException(
            "The database operation failed.",
            query: null,
            innerException: new InvalidOperationException("sensitive provider text"),
            providerErrorCode);

        Assert.Equal(expected, SqlServer.ClassifySqlMonitoringError(exception));
    }

    [Fact]
    public void MonitoringClassification_UsesSanitizedTimeoutType()
    {
        var exception = new DbaQueryExecutionException(
            "The database operation failed.",
            query: null,
            innerException: new TimeoutException("sensitive provider text"),
            providerErrorCode: null);

        Assert.Equal("timeout", SqlServer.ClassifySqlMonitoringError(exception));
    }
}
