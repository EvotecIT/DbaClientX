using System.Text;
using Microsoft.Data.SqlClient;

namespace DBAClientX;

/// <summary>How a <see cref="SqlServerConnectionSettings"/> signs in.</summary>
public enum SqlServerAuthenticationKind
{
    /// <summary>Windows authentication (integrated security) as the current user.</summary>
    Windows,

    /// <summary>A SQL Server login with a user name and password.</summary>
    SqlLogin,

    /// <summary>A Microsoft Entra ID access token supplied by the caller.</summary>
    AccessToken,

    /// <summary>Whatever the supplied connection string configures.</summary>
    ConnectionString
}

/// <summary>
/// Describes how to reach one SQL Server instance: server, database, sign-in and connection options. It holds no
/// open connection, so one value can be reused for any number of commands and servers.
/// </summary>
/// <remarks>
/// Values left unset keep the defaults of <see cref="SqlServer.BuildConnectionString(string, string, bool, string?, string?, int?, bool?, bool, int?, string?)"/>
/// (encrypted, pooled, Windows authentication), or the values of <see cref="ConnectionString"/> when one is given.
/// Passwords and access tokens are never shown by <see cref="ToString"/>.
/// </remarks>
public sealed class SqlServerConnectionSettings
{
    private string? _password;
    private string? _connectionString;
    private string? _connectionStringPassword;

    /// <summary>Creates settings for a server, or from a SQL Server connection string.</summary>
    /// <param name="server">
    /// Server name, <c>server\instance</c>, <c>server,port</c>, or a full connection string such as
    /// <c>Server=sql01;Database=app;Integrated Security=true</c>.
    /// </param>
    /// <remarks>
    /// An empty value is refused. A value of only spaces is accepted here and fails when the connection string is
    /// built, so in a list of servers only that entry fails.
    /// </remarks>
    /// <exception cref="ArgumentException"><paramref name="server"/> is null or empty.</exception>
    public SqlServerConnectionSettings(string server)
    {
        if (string.IsNullOrEmpty(server))
        {
            // An empty name is a usage error; a blank one is reported against that server when it runs.
            throw new ArgumentException("A server name is required.", nameof(server));
        }

        if (LooksLikeConnectionString(server))
        {
            var builder = new SqlConnectionStringBuilder(server);
            ConnectionString = builder.ConnectionString;
            Server = builder.DataSource;
        }
        else
        {
            Server = server.Trim();
        }
    }

    /// <summary>Server name, <c>server\instance</c> or <c>server,port</c>.</summary>
    public string Server { get; set; }

    /// <summary>Optional TCP port added to <see cref="Server"/>.</summary>
    public int? Port { get; set; }

    /// <summary>Database to connect to. When unset, the connection string's database is used, or master.</summary>
    public string? Database { get; set; }

    /// <summary>SQL login name. Setting it, with <see cref="SetPassword"/>, signs in with SQL authentication.</summary>
    public string? UserName { get; set; }

    /// <summary>
    /// Whether a password has been set, or came with <see cref="ConnectionString"/>. The password itself is never
    /// returned.
    /// </summary>
    public bool HasPassword => _password is not null || _connectionStringPassword is not null;

    /// <summary>
    /// Supplies Microsoft Entra ID access tokens. Reuse the same delegate across connections to keep SqlClient
    /// connection pooling. <see cref="CreateAccessTokenCallback"/> builds one for a token you already have.
    /// </summary>
    public Func<SqlAuthenticationParameters, CancellationToken, Task<SqlAuthenticationToken>>? AccessTokenCallback { get; set; }

    /// <summary>Trusts the server certificate without validating its chain. Unset keeps the default (validate).</summary>
    public bool? TrustServerCertificate { get; set; }

    /// <summary>Declares a read-only workload so an availability group listener can route to a readable secondary.</summary>
    public ApplicationIntent? ApplicationIntent { get; set; }

    /// <summary>Connects to all IP addresses of an availability group listener in parallel for faster failover.</summary>
    public bool? MultiSubnetFailover { get; set; }

    /// <summary>Seconds to wait for a connection to open.</summary>
    public int? ConnectTimeoutSeconds { get; set; }

    /// <summary>Application name reported to SQL Server, shown in sessions and traces.</summary>
    public string? ApplicationName { get; set; }

    /// <summary>
    /// Base connection string. The other settings are applied on top of it, so a value set here is kept unless the
    /// matching setting is also set.
    /// </summary>
    /// <remarks>
    /// A password in the assigned string is kept apart and used by <see cref="BuildConnectionString"/>, so this
    /// property never returns it. <see cref="HasPassword"/> reports whether one was given.
    /// </remarks>
    public string? ConnectionString
    {
        get => _connectionString;
        set
        {
            _connectionStringPassword = null;
            if (value is null)
            {
                _connectionString = null;
                return;
            }

            var builder = new SqlConnectionStringBuilder(value);
            if (builder.ContainsKey("Password"))
            {
                _connectionStringPassword = builder.Password;
                builder.Remove("Password");
            }

            _connectionString = builder.ConnectionString;
        }
    }

    /// <summary>How these settings sign in.</summary>
    public SqlServerAuthenticationKind Authentication
        => AccessTokenCallback is not null
            ? SqlServerAuthenticationKind.AccessToken
            : !string.IsNullOrEmpty(UserName)
                ? SqlServerAuthenticationKind.SqlLogin
                : ConnectionString is not null
                    ? SqlServerAuthenticationKind.ConnectionString
                    : SqlServerAuthenticationKind.Windows;

    /// <summary>Sets the SQL login password. Pass <see langword="null"/> to clear it.</summary>
    public void SetPassword(string? password) => _password = password;

    /// <summary>Copies these settings, password and token callback included.</summary>
    public SqlServerConnectionSettings Clone()
        => (SqlServerConnectionSettings)MemberwiseClone();

    /// <summary>Builds the SQL Server connection string these settings describe.</summary>
    public string BuildConnectionString()
    {
        var builder = _connectionString is null
            ? new SqlConnectionStringBuilder { Encrypt = true, Pooling = true }
            : new SqlConnectionStringBuilder(_connectionString);
        if (_connectionStringPassword is not null)
        {
            builder.Password = _connectionStringPassword;
        }

        if (!string.IsNullOrWhiteSpace(Server))
        {
            builder.DataSource = Port.HasValue ? $"{StripPort(Server)},{Port.Value}" : Server;
        }
        else if (Port.HasValue && !string.IsNullOrEmpty(builder.DataSource))
        {
            builder.DataSource = $"{StripPort(builder.DataSource)},{Port.Value}";
        }

        if (string.IsNullOrWhiteSpace(builder.DataSource))
        {
            throw new ArgumentException("A server name is required.", nameof(Server));
        }

        if (!string.IsNullOrWhiteSpace(Database))
        {
            builder.InitialCatalog = Database;
        }
        else if (string.IsNullOrWhiteSpace(builder.InitialCatalog))
        {
            builder.InitialCatalog = "master";
        }

        switch (Authentication)
        {
            case SqlServerAuthenticationKind.AccessToken:
                // SqlClient refuses a token callback next to any other sign-in.
                builder.IntegratedSecurity = false;
                builder.Authentication = SqlAuthenticationMethod.NotSpecified;
                builder.Remove("User ID");
                builder.Remove("Password");
                break;
            case SqlServerAuthenticationKind.SqlLogin:
                // A SQL login replaces any Entra ID mode the base connection string selects.
                builder.IntegratedSecurity = false;
                builder.Authentication = SqlAuthenticationMethod.NotSpecified;
                builder.UserID = UserName;
                builder.Password = _password ?? _connectionStringPassword ?? string.Empty;
                break;
            case SqlServerAuthenticationKind.ConnectionString when _password is not null:
                // A password set on its own completes the login the connection string names.
                builder.Password = _password;
                break;
            case SqlServerAuthenticationKind.Windows:
                builder.IntegratedSecurity = true;
                break;
        }

        if (TrustServerCertificate.HasValue)
        {
            builder.TrustServerCertificate = TrustServerCertificate.Value;
        }

        if (ApplicationIntent.HasValue)
        {
            builder.ApplicationIntent = ApplicationIntent.Value;
        }

        if (MultiSubnetFailover.HasValue)
        {
            builder.MultiSubnetFailover = MultiSubnetFailover.Value;
        }

        if (ConnectTimeoutSeconds.HasValue)
        {
            if (ConnectTimeoutSeconds.Value <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(ConnectTimeoutSeconds), "Connection timeout must be greater than zero.");
            }

            builder.ConnectTimeout = ConnectTimeoutSeconds.Value;
        }

        if (!string.IsNullOrWhiteSpace(ApplicationName))
        {
            builder.ApplicationName = ApplicationName;
        }

        return builder.ConnectionString;
    }

    /// <summary>
    /// Configures a client to connect with these settings: it sets the token callback when one is used, and clears a
    /// callback left by other settings when not. Returns the same client.
    /// </summary>
    public T ApplyTo<T>(T client) where T : SqlServer
    {
        if (client is null)
        {
            throw new ArgumentNullException(nameof(client));
        }

        var current = client.ConnectionOptions;
        if (ReferenceEquals(current?.AccessTokenCallback, AccessTokenCallback))
        {
            return client;
        }

        // Options can be shared by several clients, so the client gets its own copy. A client reused for settings
        // that sign in another way does not keep an earlier token.
        client.ConnectionOptions = new SqlServerConnectionOptions
        {
            AccessTokenCallback = AccessTokenCallback,
            ConnectionFactory = current?.ConnectionFactory,
            CompatibilityProfile = current?.CompatibilityProfile ?? default
        };
        return client;
    }

    /// <summary>
    /// Creates a token callback for an access token the caller already holds, for example from
    /// <c>Get-AzAccessToken -ResourceUrl https://database.windows.net/</c>.
    /// </summary>
    /// <param name="accessToken">The access token.</param>
    /// <param name="expiresOn">
    /// When the token expires. When unset, the expiry is read from the token itself, or assumed to be an hour away
    /// for tokens that do not carry one.
    /// </param>
    public static Func<SqlAuthenticationParameters, CancellationToken, Task<SqlAuthenticationToken>> CreateAccessTokenCallback(
        string accessToken,
        DateTimeOffset? expiresOn = null)
    {
        if (string.IsNullOrWhiteSpace(accessToken))
        {
            throw new ArgumentException("The access token is empty.", nameof(accessToken));
        }

        var knownExpiry = expiresOn ?? ReadTokenExpiry(accessToken);
        return (_, cancellationToken) =>
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (knownExpiry.HasValue && knownExpiry.Value <= DateTimeOffset.UtcNow.AddMinutes(1))
            {
                throw new InvalidOperationException(
                    $"The access token expired at {knownExpiry.Value:u}. Get a new token and connect again.");
            }

            return Task.FromResult(new SqlAuthenticationToken(accessToken, knownExpiry ?? DateTimeOffset.UtcNow.AddHours(1)));
        };
    }

    /// <summary>Returns the server name, which labels results from this server. Never includes secrets.</summary>
    public override string ToString()
        => Port.HasValue ? $"{StripPort(Server)},{Port.Value}" : Server;

    private static bool LooksLikeConnectionString(string value)
        => value.IndexOf('=') > 0;

    private static string StripPort(string dataSource)
    {
        var comma = dataSource.LastIndexOf(',');
        return comma > 0 ? dataSource.Substring(0, comma) : dataSource;
    }

    /// <summary>Reads the <c>exp</c> claim of a JSON web token, or returns null when the token is not one.</summary>
    internal static DateTimeOffset? ReadTokenExpiry(string token)
    {
        var parts = token.Split('.');
        if (parts.Length < 2)
        {
            return null;
        }

        try
        {
            var payload = parts[1].Replace('-', '+').Replace('_', '/');
            payload = payload.PadRight(payload.Length + ((4 - payload.Length % 4) % 4), '=');
            var json = Encoding.UTF8.GetString(Convert.FromBase64String(payload));
            var index = json.IndexOf("\"exp\"", StringComparison.Ordinal);
            if (index < 0)
            {
                return null;
            }

            index = json.IndexOf(':', index) + 1;
            while (index < json.Length && char.IsWhiteSpace(json[index]))
            {
                index++;
            }

            var end = index;
            while (end < json.Length && char.IsDigit(json[end]))
            {
                end++;
            }

            return long.TryParse(json.Substring(index, end - index), out var seconds)
                ? DateTimeOffset.FromUnixTimeSeconds(seconds)
                : null;
        }
        catch (FormatException)
        {
            return null;
        }
    }
}
