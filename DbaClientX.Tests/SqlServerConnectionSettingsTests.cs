using System.Text;
using DBAClientX;
using Microsoft.Data.SqlClient;

namespace DbaClientX.Tests;

public class SqlServerConnectionSettingsTests
{
    [Fact]
    public void ServerName_UsesEncryptedWindowsSignInToMaster()
    {
        var builder = Build(new SqlServerConnectionSettings("sql01"));

        Assert.Equal("sql01", builder.DataSource);
        Assert.Equal("master", builder.InitialCatalog);
        Assert.True(builder.IntegratedSecurity);
        Assert.Equal(SqlConnectionEncryptOption.Mandatory, builder.Encrypt);
    }

    [Fact]
    public void ConnectionString_KeepsItsValuesUnlessASettingOverridesThem()
    {
        var settings = new SqlServerConnectionSettings("Server=sql01;Database=app;User ID=reader;Password=secret;Encrypt=Optional;Application Name=Reports");

        Assert.Equal("sql01", settings.Server);
        Assert.Equal(SqlServerAuthenticationKind.ConnectionString, settings.Authentication);
        var kept = Build(settings);
        Assert.Equal("app", kept.InitialCatalog);
        Assert.Equal("reader", kept.UserID);
        Assert.Equal(SqlConnectionEncryptOption.Optional, kept.Encrypt);
        Assert.Equal("Reports", kept.ApplicationName);

        settings.Database = "other";
        settings.ApplicationIntent = ApplicationIntent.ReadOnly;
        var changed = Build(settings);
        Assert.Equal("other", changed.InitialCatalog);
        Assert.Equal(ApplicationIntent.ReadOnly, changed.ApplicationIntent);
        Assert.Equal("reader", changed.UserID);
    }

    [Fact]
    public void SqlLogin_ReplacesWindowsSignIn()
    {
        var settings = new SqlServerConnectionSettings("sql01") { UserName = "app" };
        settings.SetPassword("p@ss");

        var builder = Build(settings);

        Assert.Equal(SqlServerAuthenticationKind.SqlLogin, settings.Authentication);
        Assert.False(builder.IntegratedSecurity);
        Assert.Equal("app", builder.UserID);
        Assert.Equal("p@ss", builder.Password);
        Assert.True(settings.HasPassword);
        Assert.DoesNotContain("p@ss", settings.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public void AccessToken_RemovesEveryOtherSignIn()
    {
        var settings = new SqlServerConnectionSettings("Server=sql01;Database=app;User ID=reader;Password=secret")
        {
            AccessTokenCallback = SqlServerConnectionSettings.CreateAccessTokenCallback("token", DateTimeOffset.UtcNow.AddHours(1))
        };

        var builder = Build(settings);

        Assert.Equal(SqlServerAuthenticationKind.AccessToken, settings.Authentication);
        Assert.False(builder.IntegratedSecurity);
        Assert.False(builder.ContainsKey("User ID") && !string.IsNullOrEmpty(builder.UserID));
        Assert.True(string.IsNullOrEmpty(builder.Password));
        Assert.Equal(SqlAuthenticationMethod.NotSpecified, builder.Authentication);
    }

    [Fact]
    public void AvailabilityGroupOptions_AreWrittenToTheConnectionString()
    {
        var settings = new SqlServerConnectionSettings("aglistener")
        {
            ApplicationIntent = ApplicationIntent.ReadOnly,
            MultiSubnetFailover = true,
            TrustServerCertificate = true,
            ConnectTimeoutSeconds = 5,
            ApplicationName = "Nightly"
        };

        var builder = Build(settings);

        Assert.Equal(ApplicationIntent.ReadOnly, builder.ApplicationIntent);
        Assert.True(builder.MultiSubnetFailover);
        Assert.True(builder.TrustServerCertificate);
        Assert.Equal(5, builder.ConnectTimeout);
        Assert.Equal("Nightly", builder.ApplicationName);
    }

    [Theory]
    [InlineData("sql01", "sql01,1500")]
    [InlineData("sql01,1433", "sql01,1500")]
    [InlineData(@"sql01\APP", @"sql01\APP,1500")]
    public void Port_ReplacesAnyPortInTheServerName(string server, string expected)
    {
        var settings = new SqlServerConnectionSettings(server) { Port = 1500 };

        Assert.Equal(expected, Build(settings).DataSource);
        Assert.Equal(expected, settings.ToString());
    }

    [Fact]
    public void Clone_IsIndependentOfTheOriginal()
    {
        var original = new SqlServerConnectionSettings("sql01") { Database = "app", UserName = "reader" };
        original.SetPassword("secret");

        var copy = original.Clone();
        copy.Database = "other";
        copy.SetPassword(null);

        Assert.Equal("app", original.Database);
        Assert.True(original.HasPassword);
        Assert.False(copy.HasPassword);
    }

    [Fact]
    public void ApplyTo_SetsTheTokenCallbackOnTheClient()
    {
        var callback = SqlServerConnectionSettings.CreateAccessTokenCallback("token", DateTimeOffset.UtcNow.AddHours(1));
        using var client = new SqlServer();

        new SqlServerConnectionSettings("sql01") { AccessTokenCallback = callback }.ApplyTo(client);

        Assert.Same(callback, client.ConnectionOptions.AccessTokenCallback);
    }

    [Fact]
    public async Task TokenCallback_ReadsTheExpiryFromAJsonWebToken()
    {
        var expires = DateTimeOffset.UtcNow.AddMinutes(30);
        var token = CreateJwt(expires.ToUnixTimeSeconds());

        var result = await SqlServerConnectionSettings.CreateAccessTokenCallback(token)(null!, CancellationToken.None);

        Assert.Equal(token, result.AccessToken);
        Assert.Equal(expires.ToUnixTimeSeconds(), result.ExpiresOn.ToUnixTimeSeconds());
    }

    [Fact]
    public async Task TokenCallback_RefusesAnExpiredToken()
    {
        var token = CreateJwt(DateTimeOffset.UtcNow.AddMinutes(-5).ToUnixTimeSeconds());

        var error = await Assert.ThrowsAsync<InvalidOperationException>(
            () => SqlServerConnectionSettings.CreateAccessTokenCallback(token)(null!, CancellationToken.None));

        Assert.Contains("expired", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void TokenWithoutExpiry_IsAccepted()
        => Assert.Null(SqlServerConnectionSettings.ReadTokenExpiry("opaque-token"));

    [Fact]
    public void ConnectionStringPassword_IsHiddenButStillUsed()
    {
        var settings = new SqlServerConnectionSettings("Server=sql01;User ID=reader;Password=secret");

        Assert.DoesNotContain("secret", settings.ConnectionString, StringComparison.Ordinal);
        Assert.True(settings.HasPassword);
        Assert.Equal("secret", Build(settings).Password);
        Assert.Equal("secret", Build(settings.Clone()).Password);
    }

    [Fact]
    public void PasswordAlone_CompletesTheConnectionStringLogin()
    {
        var settings = new SqlServerConnectionSettings("Server=sql01;User ID=reader");
        settings.SetPassword("new");

        var builder = Build(settings);

        Assert.Equal("reader", builder.UserID);
        Assert.Equal("new", builder.Password);
    }

    [Fact]
    public void SqlLogin_ClearsAnEntraModeFromTheConnectionString()
    {
        var settings = new SqlServerConnectionSettings("Server=sql01;Authentication=Active Directory Password;User ID=a@contoso.com")
        {
            UserName = "reader"
        };
        settings.SetPassword("pw");

        var builder = Build(settings);

        Assert.Equal(SqlAuthenticationMethod.NotSpecified, builder.Authentication);
        Assert.Equal("reader", builder.UserID);
    }

    [Fact]
    public void ApplyTo_ClearsAnEarlierTokenWithoutChangingSharedOptions()
    {
        var shared = new SqlServerConnectionOptions
        {
            AccessTokenCallback = SqlServerConnectionSettings.CreateAccessTokenCallback("token", DateTimeOffset.UtcNow.AddHours(1)),
            CompatibilityProfile = SqlServerCompatibilityProfile.FabricWarehouse
        };
        using var client = new SqlServer { ConnectionOptions = shared };

        new SqlServerConnectionSettings("sql02").ApplyTo(client);

        Assert.Null(client.ConnectionOptions.AccessTokenCallback);
        Assert.Equal(SqlServerCompatibilityProfile.FabricWarehouse, client.ConnectionOptions.CompatibilityProfile);
        Assert.NotNull(shared.AccessTokenCallback);
    }

    private static SqlConnectionStringBuilder Build(SqlServerConnectionSettings settings)
        => new(settings.BuildConnectionString());

    private static string CreateJwt(long expiresOn)
    {
        static string Encode(string json)
            => Convert.ToBase64String(Encoding.UTF8.GetBytes(json)).TrimEnd('=').Replace('+', '-').Replace('/', '_');

        return $"{Encode("{\"alg\":\"none\"}")}.{Encode($"{{\"aud\":\"https://database.windows.net/\",\"exp\":{expiresOn}}}")}.sig";
    }
}
