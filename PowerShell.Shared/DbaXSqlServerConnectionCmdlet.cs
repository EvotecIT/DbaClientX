using System;
using System.Management.Automation;
using System.Runtime.InteropServices;
using System.Security;
using System.Threading;
using System.Threading.Tasks;
using DBAClientX;
using Microsoft.Data.SqlClient;

#if FABRICCLIENTX_POWERSHELL
namespace FabricClientX.PowerShell;
#elif DBACLIENTX_POWERSHELL
namespace DBAClientX.PowerShell;
#else
#error The PowerShell brand must be selected by the consuming project.
#endif

/// <summary>
/// Sign-in and connection parameters shared by every SQL Server cmdlet, so each one connects the same way.
/// </summary>
/// <remarks>
/// A cmdlet names its servers with its own <c>-Server</c> parameter, typed as <see cref="SqlServerConnectionSettings"/>
/// so it takes server names, connection strings and the output of <c>New-DbaXConnection</c> alike. The parameters
/// here are applied on top of whatever the server value carries: a parameter you pass wins, and anything you leave
/// out keeps the value from the connection.
/// </remarks>
public abstract partial class DbaXSqlServerConnectionCmdlet : AsyncPSCmdlet
{
    private Func<SqlAuthenticationParameters, CancellationToken, Task<SqlAuthenticationToken>>? _accessTokenCallback;

    /// <summary>Optional user name for SQL authentication. Windows authentication is used when no credential is given.</summary>
    [Parameter]
    public string Username { get; set; } = string.Empty;

    /// <summary>Optional password for SQL authentication.</summary>
    [Parameter]
    public string Password { get; set; } = string.Empty;

    /// <summary>Optional SQL authentication credential.</summary>
    [Parameter]
    [Alias("SqlCredential")]
    [Credential]
    public PSCredential? Credential { get; set; }

    /// <summary>
    /// Microsoft Entra ID access token for Azure SQL, Managed Instance or Fabric. Takes a string, a SecureString,
    /// or the output of Get-AzAccessToken. The token must be for the https://database.windows.net/ resource.
    /// </summary>
    [Parameter]
    [ValidateNotNull]
    public object? AccessToken { get; set; }

    /// <summary>Trusts the SQL Server TLS certificate without validating the certificate chain.</summary>
    [Parameter]
    public SwitchParameter TrustServerCertificate { get; set; }

    /// <summary>
    /// Declares the workload. ReadOnly lets an availability group listener route the connection to a readable
    /// secondary replica.
    /// </summary>
    [Parameter]
    public ApplicationIntent ApplicationIntent { get; set; }

    /// <summary>Connects to every IP address of an availability group listener in parallel, for faster failover.</summary>
    [Parameter]
    public SwitchParameter MultiSubnetFailover { get; set; }

    /// <summary>Optional TCP port, for servers that do not listen on the default port.</summary>
    [Parameter]
    [ValidateRange(1, 65535)]
    public int Port { get; set; }

    /// <summary>Seconds to wait for a connection to open.</summary>
    [Parameter]
    [Alias("ConnectTimeoutSeconds")]
    [ValidateRange(1, int.MaxValue)]
    public int ConnectTimeout { get; set; }

    /// <summary>Application name reported to SQL Server, shown in sessions and traces.</summary>
    [Parameter]
    public string ApplicationName { get; set; } = string.Empty;

    /// <summary>Application name used when neither the parameter nor the connection sets one.</summary>
    private protected virtual string? DefaultApplicationName => null;

    /// <summary>
    /// Combines a server value with this cmdlet's connection parameters. The server value is copied, never changed.
    /// </summary>
    /// <param name="server">Server name, connection string or <c>New-DbaXConnection</c> output.</param>
    /// <param name="database">Database to use, or null to keep the one the server value carries.</param>
    private protected SqlServerConnectionSettings ResolveConnection(SqlServerConnectionSettings server, string? database)
    {
        if (server is null)
        {
            throw new PSArgumentNullException(nameof(server));
        }

        var bound = MyInvocation.BoundParameters;
        var settings = server.Clone();
        if (!string.IsNullOrWhiteSpace(database))
        {
            settings.Database = database;
        }

        if (bound.ContainsKey(nameof(AccessToken)))
        {
            settings.AccessTokenCallback = GetAccessTokenCallback();
            settings.UserName = null;
            settings.SetPassword(null);
        }
        else if (Credential is not null)
        {
            var networkCredential = Credential.GetNetworkCredential();
            settings.AccessTokenCallback = null;
            settings.UserName = networkCredential.UserName;
            settings.SetPassword(networkCredential.Password);
        }
        else if (!string.IsNullOrEmpty(Username) || !string.IsNullOrEmpty(Password))
        {
            // Each part replaces only its own value, so -Password alone keeps the connection's login.
            if (!string.IsNullOrEmpty(Username))
            {
                settings.UserName = Username;
            }

            if (!string.IsNullOrEmpty(Password))
            {
                settings.SetPassword(Password);
            }

            if (!string.IsNullOrEmpty(settings.UserName))
            {
                settings.AccessTokenCallback = null;
            }
        }

        if (bound.ContainsKey(nameof(TrustServerCertificate)))
        {
            settings.TrustServerCertificate = TrustServerCertificate.IsPresent;
        }

        if (bound.ContainsKey(nameof(ApplicationIntent)))
        {
            settings.ApplicationIntent = ApplicationIntent;
        }

        if (bound.ContainsKey(nameof(MultiSubnetFailover)))
        {
            settings.MultiSubnetFailover = MultiSubnetFailover.IsPresent;
        }

        if (bound.ContainsKey(nameof(Port)))
        {
            settings.Port = Port;
        }

        if (bound.ContainsKey(nameof(ConnectTimeout)))
        {
            settings.ConnectTimeoutSeconds = ConnectTimeout;
        }

        if (!string.IsNullOrWhiteSpace(ApplicationName))
        {
            settings.ApplicationName = ApplicationName;
        }
        else if (string.IsNullOrWhiteSpace(settings.ApplicationName) && DefaultApplicationName is not null
            && (settings.ConnectionString is null || !new SqlConnectionStringBuilder(settings.ConnectionString).ContainsKey("Application Name")))
        {
            settings.ApplicationName = DefaultApplicationName;
        }

        return settings;
    }

    /// <summary>Combines a connection string with this cmdlet's connection parameters.</summary>
    private protected SqlServerConnectionSettings ResolveConnection(string connectionString)
        => ResolveConnection(new SqlServerConnectionSettings(connectionString), database: null);

    /// <summary>True when any SQL Server connection parameter was passed, for cmdlets that also serve other providers.</summary>
    private protected bool HasSqlServerConnectionParameters()
    {
        var bound = MyInvocation.BoundParameters;
        return bound.ContainsKey(nameof(Username)) || bound.ContainsKey(nameof(Password)) || bound.ContainsKey(nameof(Credential))
            || bound.ContainsKey(nameof(AccessToken)) || bound.ContainsKey(nameof(TrustServerCertificate))
            || bound.ContainsKey(nameof(ApplicationIntent)) || bound.ContainsKey(nameof(MultiSubnetFailover))
            || bound.ContainsKey(nameof(Port)) || bound.ContainsKey(nameof(ConnectTimeout)) || bound.ContainsKey(nameof(ApplicationName));
    }

    /// <summary>
    /// Builds the token callback once per command, so every connection shares one delegate and SqlClient keeps
    /// pooling them.
    /// </summary>
    private Func<SqlAuthenticationParameters, CancellationToken, Task<SqlAuthenticationToken>> GetAccessTokenCallback()
        => _accessTokenCallback ??= CreateAccessTokenCallback(AccessToken);

    /// <summary>Reads a token from a string, a SecureString, or an object with Token and ExpiresOn properties.</summary>
    internal static Func<SqlAuthenticationParameters, CancellationToken, Task<SqlAuthenticationToken>> CreateAccessTokenCallback(object? accessToken)
    {
        var value = accessToken is PSObject wrapped ? wrapped.BaseObject : accessToken;
        DateTimeOffset? expiresOn = null;
        if (value is not string && value is not SecureString && value is not null)
        {
            var item = PSObject.AsPSObject(accessToken);
            var expires = item.Properties["ExpiresOn"]?.Value;
            expiresOn = expires switch
            {
                DateTimeOffset offset => offset,
                DateTime time => new DateTimeOffset(time.ToUniversalTime()),
                _ => null
            };
            value = item.Properties["Token"]?.Value ?? item.Properties["AccessToken"]?.Value;
            value = value is PSObject inner ? inner.BaseObject : value;
        }

        var token = value switch
        {
            string text => text,
            SecureString secure => ReadSecureString(secure),
            _ => throw new PSArgumentException(
                "AccessToken takes a string, a SecureString, or an object with a Token property such as the output of Get-AzAccessToken.",
                nameof(AccessToken))
        };

        if (string.IsNullOrWhiteSpace(token))
        {
            throw new PSArgumentException("The access token is empty.", nameof(AccessToken));
        }

        return SqlServerConnectionSettings.CreateAccessTokenCallback(token, expiresOn);
    }

    private static string ReadSecureString(SecureString value)
    {
        var pointer = IntPtr.Zero;
        try
        {
            pointer = Marshal.SecureStringToGlobalAllocUnicode(value);
            return Marshal.PtrToStringUni(pointer) ?? string.Empty;
        }
        finally
        {
            if (pointer != IntPtr.Zero)
            {
                Marshal.ZeroFreeGlobalAllocUnicode(pointer);
            }
        }
    }
}
