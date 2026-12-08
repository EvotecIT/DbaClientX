using System;
using System.Collections;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Linq;
using System.Management.Automation;
using System.Net;
using System.Runtime.ExceptionServices;
using System.Threading.Tasks;
using Azure;
using Azure.Data.Tables;
using DBAClientX.Invoker;

namespace DBAClientX.PowerShell;

/// <summary>
/// Shared helpers for PowerShell cmdlets to reduce duplication and keep behaviors consistent.
/// </summary>
internal static class PowerShellHelpers
{
    internal static readonly IReadOnlyCollection<string> MySqlBulkCopyAllowedUnsupportedOptions = new[] { "AllowLoadLocalInfile", "Allow Load Local Infile" };

    internal static void ApplyQueryTimeout(DatabaseClientBase client, int queryTimeout, bool queryTimeoutBound)
    {
        if (client == null)
        {
            throw new ArgumentNullException(nameof(client));
        }

        if (queryTimeoutBound)
        {
            client.CommandTimeout = queryTimeout;
        }
    }

    /// <summary>
    /// Converts a Hashtable of parameters (as supplied from PowerShell) into a nullable
    /// dictionary with string keys and CLR values, filtering out null keys.
    /// Returns null when <paramref name="parameters"/> is null to preserve existing semantics.
    /// </summary>
    internal static IDictionary<string, object?>? ToDictionaryOrNull(Hashtable? parameters)
        => parameters is null
            ? null
            : parameters
                .Cast<DictionaryEntry>()
                .Where(de => de.Key != null)
                .ToDictionary(de => de.Key!.ToString()!, de => NormalizeParameterValue(de.Value));

    /// <summary>
    /// Removes PowerShell wrappers before type inference while preserving explicit binding metadata.
    /// </summary>
    internal static object? NormalizeParameterValue(object? value)
    {
        var unwrapped = UnwrapPowerShellObject(value);
        if (unwrapped is DbaParameterValue metadata && metadata.Value is PSObject wrappedValue)
        {
            return new DbaParameterValue(wrappedValue.BaseObject, metadata.Type, metadata.Size);
        }

        return unwrapped;
    }

    internal static StringComparer GetHashtableComparer(Hashtable values)
    {
        var keys = values
            .Cast<DictionaryEntry>()
            .Select(static entry => entry.Key?.ToString())
            .Where(static key => !string.IsNullOrEmpty(key))
            .Select(static key => key!)
            .ToArray();
        for (var index = 0; index < keys.Length; index++)
        {
            for (var otherIndex = index + 1; otherIndex < keys.Length; otherIndex++)
            {
                if (!string.Equals(keys[index], keys[otherIndex], StringComparison.Ordinal) &&
                    string.Equals(keys[index], keys[otherIndex], StringComparison.OrdinalIgnoreCase))
                {
                    return StringComparer.Ordinal;
                }
            }
        }

        foreach (DictionaryEntry entry in values)
        {
            var key = entry.Key?.ToString();
            if (string.IsNullOrEmpty(key))
            {
                continue;
            }

            var sourceKey = key!;
            var alternateKey = sourceKey.Any(char.IsLower)
                ? sourceKey.ToUpperInvariant()
                : sourceKey.ToLowerInvariant();
            if (!string.Equals(sourceKey, alternateKey, StringComparison.Ordinal) &&
                values.ContainsKey(alternateKey))
            {
                return StringComparer.OrdinalIgnoreCase;
            }
        }

        return StringComparer.Ordinal;
    }

    internal static IReadOnlyList<DbParameter>? ToDbParameters(
        IDictionary<string, object?>? parameters,
        Func<string, object, DbParameter> factory)
        => parameters?.Select(pair =>
        {
            var value = DbaParameterValue.Unwrap(pair.Value, out var metadata);
            var parameter = factory(pair.Key, value);
            if (metadata?.Type is DbType type)
            {
                parameter.DbType = type;
            }

            DbaParameterValue.ApplySize(parameter, metadata);
            return parameter;
        }).ToList();

    internal static IReadOnlyList<DbParameter>? ToInMemoryDbParameters(IDictionary<string, object?>? parameters)
        => ToDbParameters(parameters, static (name, value) => new InMemoryDbParameter {
            ParameterName = name,
            Value = value
        });

    internal static (string Username, string Password, bool IntegratedSecurity) ResolveSqlServerCredential(
        string? username,
        string? password,
        PSCredential? credential)
    {
        if (credential != null)
        {
            NetworkCredential networkCredential = credential.GetNetworkCredential();
            return (networkCredential.UserName ?? string.Empty, networkCredential.Password ?? string.Empty, false);
        }

        var resolvedUsername = username ?? string.Empty;
        var resolvedPassword = password ?? string.Empty;
        return (resolvedUsername, resolvedPassword, string.IsNullOrEmpty(resolvedUsername) && string.IsNullOrEmpty(resolvedPassword));
    }

    internal static (string Username, string Password) ResolveExplicitCredential(
        string? username,
        string? password,
        PSCredential? credential,
        string providerName)
    {
        if (credential != null)
        {
            NetworkCredential networkCredential = credential.GetNetworkCredential();
            return (networkCredential.UserName ?? string.Empty, networkCredential.Password ?? string.Empty);
        }

        var resolvedUsername = username ?? string.Empty;
        var resolvedPassword = password ?? string.Empty;
        if (string.IsNullOrEmpty(resolvedUsername) || string.IsNullOrEmpty(resolvedPassword))
        {
            throw new PSArgumentException($"Provide either -Credential or both -Username and -Password for {providerName} authentication.");
        }

        return (resolvedUsername, resolvedPassword);
    }

    internal static bool TryValidateConnection(
        PSCmdlet cmdlet,
        string providerAlias,
        string connectionString,
        ActionPreference errorAction,
        Action<string>? writeWarning = null,
        Action<ErrorRecord>? throwTerminatingError = null,
        IReadOnlyCollection<string>? allowedUnsupportedOptions = null)
    {
        writeWarning ??= cmdlet is AsyncPSCmdlet asyncCmdlet
            ? asyncCmdlet.WriteWarning
            : cmdlet.WriteWarning;
        throwTerminatingError ??= cmdlet.ThrowTerminatingError;

        var result = DbaConnectionFactory.Validate(providerAlias, connectionString, allowedUnsupportedOptions);
        if (result.IsValid)
        {
            return true;
        }

        var message = DbaConnectionFactory.ToUserMessage(result);
        if (errorAction == ActionPreference.Stop)
        {
            throwTerminatingError(new ErrorRecord(new PSArgumentException(message), result.Code.ToString(), ErrorCategory.InvalidArgument, providerAlias));
        }
        else
        {
            writeWarning(message);
        }

        return false;
    }

    internal static bool TryRequireMySqlBulkCopyLocalInfile(
        PSCmdlet cmdlet,
        string connectionString,
        ActionPreference errorAction,
        Action<string>? writeWarning = null,
        Action<ErrorRecord>? throwTerminatingError = null)
    {
        if (HasEnabledMySqlLocalInfileOption(connectionString))
        {
            return true;
        }

        writeWarning ??= cmdlet is AsyncPSCmdlet asyncCmdlet
            ? asyncCmdlet.WriteWarning
            : cmdlet.WriteWarning;
        throwTerminatingError ??= cmdlet.ThrowTerminatingError;

        const string message =
            "MySQL bulk writes require AllowLoadLocalInfile=true or Allow Load Local Infile=true in the connection string. " +
            "Set one of these options before using Write-DbaXTableData with -Provider MySql.";
        if (errorAction == ActionPreference.Stop)
        {
            throwTerminatingError(new ErrorRecord(new PSArgumentException(message), "MySqlLocalInfileRequired", ErrorCategory.InvalidArgument, "MySql"));
        }
        else
        {
            writeWarning(message);
        }

        return false;
    }

    internal static bool HasEnabledMySqlLocalInfileOption(string connectionString)
    {
        try
        {
            var builder = new DbConnectionStringBuilder
            {
                ConnectionString = connectionString.Trim()
            };

            return IsEnabledConnectionStringOption(builder, "AllowLoadLocalInfile") ||
                   IsEnabledConnectionStringOption(builder, "Allow Load Local Infile");
        }
        catch (ArgumentException)
        {
            return false;
        }
    }

    internal static string GetSafeErrorMessage(Exception exception, string? commandText = null, bool redactProviderMessages = false)
    {
        if (exception == null) throw new ArgumentNullException(nameof(exception));
        if (exception is DbException providerException)
        {
            return CreateSafeProviderFailure(providerException, commandText).CopyForErrorRecord(redactProviderMessages).Message;
        }

        if (exception is DbaQueryExecutionException queryException)
        {
            return queryException.CopyForErrorRecord(redactProviderMessages).Message;
        }

        return IsTrustedLibraryException(exception)
            ? exception.Message
            : $"The database operation failed with {exception.GetType().Name}.";
    }

    /// <summary>Projects a native streaming or connection failure using the same provider diagnostics as buffered queries.</summary>
    private static DbaQueryExecutionException CreateSafeProviderFailure(DbException exception, string? commandText)
    {
        using DatabaseClientBase? provider = exception switch
        {
            Microsoft.Data.SqlClient.SqlException => new SqlServer(),
            Npgsql.NpgsqlException => new PostgreSql(),
            MySqlConnector.MySqlException => new MySql(),
            global::Oracle.ManagedDataAccess.Client.OracleException => new Oracle(),
            Microsoft.Data.Sqlite.SqliteException => new SQLite(),
            _ => null
        };
        return provider?.CreateProviderFailureException(exception, commandText)
            ?? new DbaQueryExecutionException("The database operation failed.", commandText, exception);
    }

    /// <summary>Writes informational server messages, such as SQL Server PRINT output, to the verbose stream.</summary>
    internal static T WriteProviderMessagesToVerbose<T>(T client, Action<string> writeVerbose) where T : DatabaseClientBase
    {
        client.ProviderMessageReceived += (_, e) => writeVerbose(e.Message.ToString());
        return client;
    }

    /// <summary>Name of the preference variable that keeps database server messages out of cmdlet errors.</summary>
    internal const string RedactProviderMessagesVariable = "DbaXRedactProviderMessages";

    /// <summary>
    /// Returns whether <c>$DbaXRedactProviderMessages</c> asks cmdlet errors to leave out the database server's own messages.
    /// Server messages are shown by default, the way SQL Server Management Studio, psql and the mysql client show them.
    /// </summary>
    internal static bool ShouldRedactProviderMessages(PSCmdlet? cmdlet)
        => cmdlet != null && LanguagePrimitives.IsTrue(cmdlet.SessionState.PSVariable.GetValue(RedactProviderMessagesVariable));

    /// <summary>Honors ErrorAction while keeping native exception objects, query text and parameters out of cmdlet errors.</summary>
    internal static void ReportExecutionError(PSCmdlet cmdlet, Exception exception, ActionPreference errorAction, string errorId, object? target, string? commandText = null)
    {
        if (errorAction == ActionPreference.Stop)
        {
            ThrowExecutionError(cmdlet, exception, commandText);
            return;
        }

        var error = CreateSafeErrorRecord(exception, errorId, target, commandText, ShouldRedactProviderMessages(cmdlet));
        if (cmdlet is AsyncPSCmdlet asyncCmdlet)
        {
            asyncCmdlet.WriteError(error);
        }
        else
        {
            cmdlet.WriteError(error);
        }
    }

    private static void ThrowExecutionError(PSCmdlet cmdlet, Exception exception, string? commandText)
    {
        if (exception is DbException providerException)
        {
            exception = CreateSafeProviderFailure(providerException, commandText);
        }

        if (exception is DbaQueryExecutionException queryFailure && ShouldRedactProviderMessages(cmdlet))
        {
            exception = queryFailure.CopyForErrorRecord(redactProviderMessages: true);
        }

        // Match the error record PowerShell previously made from the thrown exception.
        var error = exception switch
        {
            DbaQueryExecutionException failure => new ErrorRecord(failure, failure.GetType().FullName, ErrorCategory.NotSpecified, null)
            {
                ErrorDetails = CreateProviderErrorDetails(failure)
            },
            RequestFailedException failure => CreateAzureTableErrorRecord(failure, failure.GetType().FullName!, null),
            _ => null
        };
        if (error == null)
        {
            ExceptionDispatchInfo.Capture(exception).Throw();
            return;
        }

        if (cmdlet is AsyncPSCmdlet asyncCmdlet) asyncCmdlet.ThrowTerminatingError(error);
        else cmdlet.ThrowTerminatingError(error);
    }

    /// <summary>Sanitizes native failures in commands that already report execution failures as terminating errors.</summary>
    internal static async Task ExecuteWithSafeProviderErrorsAsync(AsyncPSCmdlet cmdlet, Func<Task> execute, string? commandText = null)
    {
        try
        {
            await execute().ConfigureAwait(false);
        }
        catch (Exception exception) when (exception is DbException or DbaQueryExecutionException or RequestFailedException)
        {
            ThrowExecutionError(cmdlet, exception, commandText);
        }
    }

    private static bool IsTrustedLibraryException(Exception exception)
        => exception is DbaClientXException ||
           (exception is ArgumentException or InvalidOperationException or NotSupportedException &&
            IsDbaClientXAssembly(exception.TargetSite?.DeclaringType?.Assembly.GetName().Name));

    private static bool IsDbaClientXAssembly(string? assemblyName)
        => string.Equals(assemblyName, "DbaClientX.Core", StringComparison.OrdinalIgnoreCase) ||
           assemblyName?.StartsWith("DbaClientX.", StringComparison.OrdinalIgnoreCase) == true;

    internal static ErrorRecord CreateSafeErrorRecord(
        Exception exception,
        string errorId,
        object? target = null,
        string? commandText = null,
        bool redactProviderMessages = false)
    {
        if (exception == null) throw new ArgumentNullException(nameof(exception));
        if (string.IsNullOrWhiteSpace(errorId)) throw new ArgumentException("Error identifier cannot be empty.", nameof(errorId));

        if (exception is RequestFailedException azureFailure)
            return CreateAzureTableErrorRecord(azureFailure, errorId + "." + azureFailure.GetType().Name, target);

        var category = exception switch
        {
            ArgumentException => ErrorCategory.InvalidArgument,
            NotSupportedException => ErrorCategory.NotImplemented,
            InvalidOperationException or DbaClientXException => ErrorCategory.InvalidOperation,
            _ => ErrorCategory.NotSpecified
        };
        DbaClientXException safeException = exception switch
        {
            DbException providerException => CreateSafeProviderFailure(providerException, commandText).CopyForErrorRecord(redactProviderMessages),
            DbaQueryExecutionException queryException => queryException.CopyForErrorRecord(redactProviderMessages),
            _ => new DbaClientXException(GetSafeErrorMessage(exception, commandText))
        };
        var record = new ErrorRecord(
            safeException,
            errorId + "." + exception.GetType().Name,
            category,
            target);

        if (safeException is DbaQueryExecutionException failure)
        {
            record.ErrorDetails = CreateProviderErrorDetails(failure);
        }

        return record;
    }

    private static ErrorDetails CreateProviderErrorDetails(DbaQueryExecutionException failure)
    {
        var (message, action) = failure.ProviderDiagnosis;
        // Show what the server said, as SSMS, psql and the mysql client do; fall back to the portable diagnosis.
        if (failure.ProviderMessages.Count > 0) message = DbaProviderMessage.Format(failure.ProviderMessages);
        var details = new ErrorDetails(message ?? failure.AppendProviderDetails("The database operation failed.", includeCategory: false));
        if (action != null) details.RecommendedAction = action;
        return details;
    }

    private static ErrorRecord CreateAzureTableErrorRecord(RequestFailedException failure, string errorId, object? target)
    {
        string? code = failure.ErrorCode is { Length: > 0 and <= 80 } candidate &&
            candidate.All(static character => character is >= 'A' and <= 'Z' or >= 'a' and <= 'z' or >= '0' and <= '9' or '_')
            ? candidate
            : null;
        var (diagnosis, action) = (failure.Status, code) switch
        {
            (404, "TableNotFound") => ("The Azure table was not found.", "Check the account and table name."),
            (404, "EntityNotFound") => ("The Azure Table entity was not found.", "Check the partition and row keys."),
            (409, "EntityAlreadyExists") => ("An entity with the same partition and row keys already exists.", "Check the keys and use an upsert mode if updating the existing entity is intended."),
            (400, "EntityTooLarge") => ("The Azure Table entity exceeds the size limit.", "Reduce the entity size or move large values to separate storage."),
            (400, "PropertyValueTooLarge") => ("An Azure Table property value exceeds the size limit.", "Reduce the property value or move it to separate storage."),
            (413, "RequestBodyTooLarge") => ("The Azure Table request exceeds the size limit.", "Use a smaller batch and check the size of individual entities."),
            _ => ((string?)null, (string?)null)
        };
        string context = failure.Status > 0
            ? $"The Azure Tables service returned HTTP {failure.Status}{(code == null ? string.Empty : $" ({code})")}."
            : "The Azure Tables request failed before a service status was available.";
        string message = diagnosis == null ? context : $"{diagnosis} {context}";
        RequestFailedException safeFailure = new(failure.Status, message, code, innerException: null);
        if (failure is TableTransactionFailedException transactionFailure)
        {
            if (transactionFailure.FailedTransactionActionIndex is int index)
            {
                // The SDK constructor reads this string to restore FailedTransactionActionIndex.
                safeFailure.Data["FailedEntity"] = index.ToString(System.Globalization.CultureInfo.InvariantCulture);
            }
            safeFailure = new TableTransactionFailedException(safeFailure);
        }

        var details = new ErrorDetails(diagnosis ?? context);
        if (action != null) details.RecommendedAction = action;
        return new ErrorRecord(safeFailure, errorId, ErrorCategory.NotSpecified, target) { ErrorDetails = details };
    }

    internal static void RejectFullConnectionTransactionSwitch(SwitchParameter useTransaction, string cmdletName)
    {
        if (!useTransaction.IsPresent)
        {
            return;
        }

        throw new PSArgumentException(
            $"{cmdletName} creates its own provider client, so -UseTransaction cannot attach to an active transaction. Use Invoke-DbaXTransaction and call methods on the transaction client instead.",
            "UseTransaction");
    }

    private static bool IsEnabledConnectionStringOption(DbConnectionStringBuilder builder, string key)
    {
        if (!builder.TryGetValue(key, out var value) || value == null)
        {
            return false;
        }

        if (value is bool boolean)
        {
            return boolean;
        }

        var text = value.ToString();
        return string.Equals(text, "true", StringComparison.OrdinalIgnoreCase) ||
               string.Equals(text, "yes", StringComparison.OrdinalIgnoreCase) ||
               string.Equals(text, "1", StringComparison.Ordinal);
    }

    internal static async Task<T?> InvokeOverrideAsync<T>(ScriptBlock overrideBlock, params object?[] args)
    {
        var result = UnwrapPowerShellObject(overrideBlock.InvokeReturnAsIs(args));
        switch (result)
        {
            case null:
                return default;
            case Task<T> typedTask:
                return await typedTask.ConfigureAwait(false);
            case Task task:
                await task.ConfigureAwait(false);
                var taskResult = TryGetTaskResult(task);
                return taskResult is T typedTaskResult ? typedTaskResult : (T?)taskResult;
            default:
                return result is T typed ? typed : (T?)result;
        }
    }

    internal static IEnumerable<DataRow> InvokeDataRowOverride(ScriptBlock overrideBlock, params object?[] args)
    {
        var result = UnwrapPowerShellObject(overrideBlock.InvokeReturnAsIs(args));
        return result switch
        {
            null => Array.Empty<DataRow>(),
            DataRow row => new[] { row },
            IEnumerable<DataRow> rows => rows,
            IEnumerable enumerable => enumerable.Cast<object?>().Select(UnwrapPowerShellObject).OfType<DataRow>(),
            _ => Array.Empty<DataRow>()
        };
    }

    internal static object? UnwrapPowerShellObject(object? value)
        => value is PSObject psObject ? psObject.BaseObject : value;

    private static object? TryGetTaskResult(Task task)
    {
        var taskType = task.GetType();
        if (!taskType.IsGenericType || taskType.GetGenericTypeDefinition() != typeof(Task<>))
        {
            return null;
        }

        return taskType.GetProperty(nameof(Task<object>.Result))?.GetValue(task);
    }
}

internal sealed class InMemoryDbParameter : DbParameter
{
    private string _parameterName = string.Empty;
    private string _sourceColumn = string.Empty;

    public override DbType DbType { get; set; } = DbType.Object;
    public override ParameterDirection Direction { get; set; } = ParameterDirection.Input;
    public override bool IsNullable { get; set; }
#pragma warning disable CS8765
    public override string ParameterName {
        get => _parameterName;
        set => _parameterName = value ?? string.Empty;
    }
    public override string SourceColumn {
        get => _sourceColumn;
        set => _sourceColumn = value ?? string.Empty;
    }
#pragma warning restore CS8765
    public override object? Value { get; set; }
    public override bool SourceColumnNullMapping { get; set; }
    public override int Size { get; set; }

    public override void ResetDbType()
    {
        DbType = DbType.Object;
    }
}

internal static class CmdletExtensions
{
    /// <summary>
    /// Reads ErrorActionPreference and optionally overrides it with the explicit -ErrorAction bound parameter.
    /// </summary>
    public static ActionPreference ResolveErrorAction(this PSCmdlet cmdlet)
    {
        var pref = ToActionPreference(
            cmdlet.SessionState.PSVariable.GetValue("ErrorActionPreference"),
            ActionPreference.Continue);
        if (cmdlet.MyInvocation.BoundParameters.TryGetValue("ErrorAction", out var value) &&
            value != null)
        {
            pref = ToActionPreference(value, pref);
        }
        return pref;
    }

    internal static ActionPreference ToActionPreference(object? value, ActionPreference fallback)
        => value switch
        {
            ActionPreference actionPreference => actionPreference,
            string text when Enum.TryParse(text, true, out ActionPreference actionPreference) => actionPreference,
            _ => fallback
        };
}
