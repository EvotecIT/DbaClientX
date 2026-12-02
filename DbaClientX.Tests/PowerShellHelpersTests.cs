using System;
using System.Collections;
using System.Collections.Generic;
using System.Management.Automation;
using DBAClientX;
using DBAClientX.DataMovement;
using DBAClientX.Invoker;
using DBAClientX.PowerShell;

namespace DbaClientX.Tests;

public class PowerShellHelpersTests
{
    private sealed class TestTerminatingErrorException : Exception
    {
        public TestTerminatingErrorException(ErrorRecord errorRecord) : base(errorRecord.ToString())
        {
            ErrorRecord = errorRecord;
        }

        public ErrorRecord ErrorRecord { get; }
    }

    private sealed class FakeCmdlet : PSCmdlet
    {
    }

    [Fact]
    public void TryValidateConnection_InvalidConnection_WritesWarning()
    {
        var cmdlet = new FakeCmdlet();

        var warnings = new List<string>();

        var success = PowerShellHelpers.TryValidateConnection(
            cmdlet,
            "sqlserver",
            string.Empty,
            ActionPreference.Continue,
            warnings.Add);

        Assert.False(success);
        Assert.Single(warnings);
        Assert.Contains("connection string", warnings[0], StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void TryValidateConnection_StopPreference_ThrowsTerminatingError()
    {
        var cmdlet = new FakeCmdlet();
        ErrorRecord? terminatingError = null;

        var exception = Assert.Throws<TestTerminatingErrorException>(() =>
            PowerShellHelpers.TryValidateConnection(
                cmdlet,
                "sqlserver",
                string.Empty,
                ActionPreference.Stop,
                _ => { },
                error =>
                {
                    terminatingError = error;
                    throw new TestTerminatingErrorException(error);
                }));

        Assert.NotNull(exception.ErrorRecord);
        Assert.Equal(DbaConnectionFactory.ConnectionValidationErrorCode.MissingConnectionString.ToString(), exception.ErrorRecord.FullyQualifiedErrorId);
        Assert.Equal(ErrorCategory.InvalidArgument, exception.ErrorRecord.CategoryInfo.Category);
        Assert.Equal("sqlserver", exception.ErrorRecord.TargetObject);
        Assert.Same(terminatingError, exception.ErrorRecord);
    }

    [Fact]
    public void TryValidateConnection_AllowsScopedUnsupportedOption_WhenExplicitlyPermitted()
    {
        var cmdlet = new FakeCmdlet();
        var warnings = new List<string>();

        var success = PowerShellHelpers.TryValidateConnection(
            cmdlet,
            "mysql",
            "Server=dbhost;Database=app;User ID=user;Password=password;SslMode=Required;AllowLoadLocalInfile=true",
            ActionPreference.Continue,
            warnings.Add,
            allowedUnsupportedOptions: new[] { "AllowLoadLocalInfile" });

        Assert.True(success);
        Assert.Empty(warnings);
    }

    [Fact]
    public void TryValidateConnection_AllowedUnsupportedOption_DoesNotBypassRemainingValidation()
    {
        var cmdlet = new FakeCmdlet();
        var warnings = new List<string>();

        var success = PowerShellHelpers.TryValidateConnection(
            cmdlet,
            "mysql",
            "AllowLoadLocalInfile=true",
            ActionPreference.Continue,
            warnings.Add,
            allowedUnsupportedOptions: PowerShellHelpers.MySqlBulkCopyAllowedUnsupportedOptions);

        Assert.False(success);
        Assert.Single(warnings);
        Assert.Contains("Server", warnings[0], StringComparison.OrdinalIgnoreCase);
    }

    [Theory]
    [InlineData("AllowLoadLocalInfile=true")]
    [InlineData("Allow Load Local Infile=1")]
    public void HasEnabledMySqlLocalInfileOption_AcceptsSupportedEnabledOptions(string option)
    {
        var enabled = PowerShellHelpers.HasEnabledMySqlLocalInfileOption(
            $"Server=dbhost;Database=app;User ID=user;Password=password;SslMode=Required;{option}");

        Assert.True(enabled);
    }

    [Theory]
    [InlineData("Server=dbhost;Database=app;User ID=user;Password=password;SslMode=Required")]
    [InlineData("Server=dbhost;Database=app;User ID=user;Password=password;SslMode=Required;AllowLoadLocalInfile=false")]
    [InlineData("Server=dbhost;Database=app;User ID=user;Password=password;SslMode=Required;LoadLocalInfile=true")]
    public void HasEnabledMySqlLocalInfileOption_RejectsMissingDisabledOrUnsupportedOptions(string connectionString)
    {
        var enabled = PowerShellHelpers.HasEnabledMySqlLocalInfileOption(connectionString);

        Assert.False(enabled);
    }

    [Fact]
    public void TryRequireMySqlBulkCopyLocalInfile_StopPreference_ThrowsTerminatingError()
    {
        var cmdlet = new FakeCmdlet();
        ErrorRecord? terminatingError = null;

        var exception = Assert.Throws<TestTerminatingErrorException>(() =>
            PowerShellHelpers.TryRequireMySqlBulkCopyLocalInfile(
                cmdlet,
                "Server=dbhost;Database=app;User ID=user;Password=password;SslMode=Required",
                ActionPreference.Stop,
                _ => { },
                error =>
                {
                    terminatingError = error;
                    throw new TestTerminatingErrorException(error);
                }));

        Assert.Equal("MySqlLocalInfileRequired", exception.ErrorRecord.FullyQualifiedErrorId);
        Assert.Equal(ErrorCategory.InvalidArgument, exception.ErrorRecord.CategoryInfo.Category);
        Assert.Equal("MySql", exception.ErrorRecord.TargetObject);
        Assert.DoesNotContain("Password", exception.ErrorRecord.ToString(), StringComparison.OrdinalIgnoreCase);
        Assert.Same(terminatingError, exception.ErrorRecord);
    }

    [Fact]
    public void GetSafeErrorMessage_DoesNotExposeArbitraryProviderMessages()
    {
        var exception = new InvalidOperationException("Password=super-secret");

        string message = PowerShellHelpers.GetSafeErrorMessage(exception);

        Assert.DoesNotContain("super-secret", message, StringComparison.Ordinal);
    }

    [Fact]
    public void CreateSafeErrorRecord_PreservesKnownLibraryMessageAndErrorType()
    {
        var exception = new DbaClientXException("The destination checkpoint changed.");

        ErrorRecord record = PowerShellHelpers.CreateSafeErrorRecord(
            exception,
            "CopyDbaXTableData",
            "destination");

        Assert.Equal("The destination checkpoint changed.", record.Exception.Message);
        Assert.Equal("CopyDbaXTableData.DbaClientXException", record.FullyQualifiedErrorId);
        Assert.Equal(ErrorCategory.InvalidOperation, record.CategoryInfo.Category);
        Assert.Equal("destination", record.TargetObject);
    }

    [Fact]
    public void CreateSafeErrorRecord_ShowsServerMessagesLikeSqlServerManagementStudio()
    {
        var failure = new DbaQueryExecutionException(
            "Failed to execute query.",
            "select @@version2 v",
            null,
            137,
            null,
            DbaProviderErrorKind.UndeclaredVariable,
            new[]
            {
                new DbaProviderMessage(
                    "Must declare the scalar variable \"@@version2\".",
                    number: 137,
                    level: 15,
                    state: 2,
                    lineNumber: 1,
                    header: "Msg 137, Level 15, State 2, Line 1")
            });

        ErrorRecord record = PowerShellHelpers.CreateSafeErrorRecord(failure, "InvokeDbaXQuery");
        ErrorRecord redacted = PowerShellHelpers.CreateSafeErrorRecord(failure, "InvokeDbaXQuery", redactProviderMessages: true);

        Assert.Equal(
            "Msg 137, Level 15, State 2, Line 1" + Environment.NewLine + "Must declare the scalar variable \"@@version2\".",
            record.ErrorDetails.Message);
        Assert.Equal("Declare the variable in the statement or supply a matching query parameter.", record.ErrorDetails.RecommendedAction);
        Assert.Contains("@@version2", record.Exception.Message, StringComparison.Ordinal);
        Assert.Equal("The SQL Server statement references an undeclared scalar variable.", redacted.ErrorDetails.Message);
        Assert.DoesNotContain("@@version2", redacted.Exception.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public void GetSafeErrorMessage_RedactsServerMessagesOfLibraryFailures()
    {
        var failure = new DbaQueryExecutionException(
            "Failed to execute query.",
            null,
            null,
            2627,
            null,
            DbaProviderErrorKind.UniqueViolation,
            new[] { new DbaProviderMessage("Violation of PRIMARY KEY constraint. The duplicate key value is (private-key).") });

        Assert.Contains("private-key", PowerShellHelpers.GetSafeErrorMessage(failure), StringComparison.Ordinal);
        string redacted = PowerShellHelpers.GetSafeErrorMessage(failure, redactProviderMessages: true);
        Assert.DoesNotContain("private-key", redacted, StringComparison.Ordinal);
        Assert.Contains("duplicate key", redacted, StringComparison.Ordinal);
    }

    [Fact]
    public void CreateSafeErrorRecord_RedactsUnknownProviderMessageButKeepsType()
    {
        var exception = new Exception("Password=super-secret");

        ErrorRecord record = PowerShellHelpers.CreateSafeErrorRecord(exception, "InvokeDbaXQuery");

        Assert.DoesNotContain("super-secret", record.ToString(), StringComparison.Ordinal);
        Assert.Contains(nameof(Exception), record.FullyQualifiedErrorId, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(409, "EntityAlreadyExists", "An entity with the same partition and row keys already exists.", "upsert mode")]
    [InlineData(400, "EntityTooLarge", "The Azure Table entity exceeds the size limit.", "Reduce the entity size")]
    [InlineData(400, "PropertyValueTooLarge", "An Azure Table property value exceeds the size limit.", "Reduce the property value")]
    public void CreateSafeErrorRecord_ProvidesAzureTableGuidanceWithoutResponseContent(int status, string code, string diagnosis, string action)
    {
        var native = new Azure.RequestFailedException(status, "private storage response data", code, null);
        native.Data["body"] = "private entity properties";

        var record = PowerShellHelpers.CreateSafeErrorRecord(native, "CopyDbaXTableData");

        Assert.Equal(diagnosis, record.ErrorDetails.Message);
        Assert.Contains(action, record.ErrorDetails.RecommendedAction);
        var failure = Assert.IsType<Azure.RequestFailedException>(record.Exception);
        Assert.Equal(status, failure.Status);
        Assert.Equal(code, failure.ErrorCode);
        Assert.Null(failure.InnerException);
        Assert.Empty(failure.Data);
        Assert.DoesNotContain("private storage response data", failure.ToString());
    }

    [Fact]
    public void CreateSafeErrorRecord_PreservesAzureFailedBatchIndexWithoutOtherSdkData()
    {
        var service = new Azure.RequestFailedException(409, "private failed row data", "EntityAlreadyExists", null);
        service.Data["FailedEntity"] = "3";
        service.Data["body"] = "private entity details";
        var transaction = new Azure.Data.Tables.TableTransactionFailedException(service);

        var record = PowerShellHelpers.CreateSafeErrorRecord(transaction, "CopyDbaXAzureTableData");

        var failure = Assert.IsType<Azure.Data.Tables.TableTransactionFailedException>(record.Exception);
        Assert.Equal(3, failure.FailedTransactionActionIndex);
        Assert.Equal("CopyDbaXAzureTableData.TableTransactionFailedException", record.FullyQualifiedErrorId);
        Assert.Single(failure.Data);
        Assert.DoesNotContain("private failed row data", failure.ToString());
    }

    [Fact]
    public void CreateSafeErrorRecord_PreservesActionableCoreValidationMessage()
    {
        var definition = new DbaTableCopyDefinition(string.Empty, "destination");
        var exception = Assert.Throws<ArgumentException>(definition.Validate);

        ErrorRecord record = PowerShellHelpers.CreateSafeErrorRecord(exception, "CopyDbaXTableData");

        Assert.Contains("Source name", record.Exception.Message, StringComparison.Ordinal);
        Assert.Equal(ErrorCategory.InvalidArgument, record.CategoryInfo.Category);
    }

    [Fact]
    public void GetHashtableComparer_UsesIgnoreCaseForPowerShellHashtableLiterals()
    {
        var hashtable = new Hashtable(StringComparer.OrdinalIgnoreCase)
        {
            ["displayname"] = "Name"
        };

        var comparer = PowerShellHelpers.GetHashtableComparer(hashtable);

        Assert.True(comparer.Equals("displayname", "DisplayName"));
    }

    [Fact]
    public void GetHashtableComparer_UsesOrdinalForExplicitCaseSensitiveHashtables()
    {
        var hashtable = new Hashtable(StringComparer.Ordinal)
        {
            ["Name"] = "DisplayName",
            ["name"] = "displayname"
        };

        var comparer = PowerShellHelpers.GetHashtableComparer(hashtable);

        Assert.False(comparer.Equals("Name", "name"));
    }

    [Fact]
    public void GetHashtableComparer_UsesOrdinalForUpperAndLowerCaseSensitiveKeys()
    {
        var hashtable = new Hashtable(StringComparer.Ordinal)
        {
            ["NAME"] = "DisplayName",
            ["name"] = "displayname"
        };

        var comparer = PowerShellHelpers.GetHashtableComparer(hashtable);

        Assert.False(comparer.Equals("NAME", "name"));
    }

    [Fact]
    public void ResolveSqlServerCredential_UsesIntegratedSecurity_WhenNoCredentialsProvided()
    {
        var result = PowerShellHelpers.ResolveSqlServerCredential(string.Empty, string.Empty, null);

        Assert.True(result.IntegratedSecurity);
        Assert.Equal(string.Empty, result.Username);
        Assert.Equal(string.Empty, result.Password);
    }

    [Fact]
    public void ResolveSqlServerCredential_PrefersPSCredential_WhenProvided()
    {
        using var securePassword = new System.Security.SecureString();
        foreach (var character in "secret")
        {
            securePassword.AppendChar(character);
        }

        var credential = new PSCredential("sql-user", securePassword);

        var result = PowerShellHelpers.ResolveSqlServerCredential("ignored", "ignored", credential);

        Assert.False(result.IntegratedSecurity);
        Assert.Equal("sql-user", result.Username);
        Assert.Equal("secret", result.Password);
    }

    [Fact]
    public void ResolveExplicitCredential_PrefersPSCredential_WhenProvided()
    {
        using var securePassword = new System.Security.SecureString();
        foreach (var character in "secret")
        {
            securePassword.AppendChar(character);
        }

        var credential = new PSCredential("provider-user", securePassword);

        var result = PowerShellHelpers.ResolveExplicitCredential("ignored", "ignored", credential, "MySQL");

        Assert.Equal("provider-user", result.Username);
        Assert.Equal("secret", result.Password);
    }

    [Fact]
    public void ResolveExplicitCredential_Throws_WhenCredentialsAreMissing()
    {
        var exception = Assert.Throws<PSArgumentException>(() =>
            PowerShellHelpers.ResolveExplicitCredential(string.Empty, string.Empty, null, "Oracle"));

        Assert.Contains("-Credential", exception.Message, StringComparison.Ordinal);
        Assert.Contains("Oracle", exception.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("Stop", ActionPreference.Stop)]
    [InlineData("continue", ActionPreference.Continue)]
    public void ToActionPreference_AcceptsStringValues(string value, ActionPreference expected)
    {
        var result = CmdletExtensions.ToActionPreference(value, ActionPreference.SilentlyContinue);

        Assert.Equal(expected, result);
    }

    [Fact]
    public void ToActionPreference_AcceptsTypedValues()
    {
        var result = CmdletExtensions.ToActionPreference(ActionPreference.Stop, ActionPreference.Continue);

        Assert.Equal(ActionPreference.Stop, result);
    }

    [Fact]
    public void ToActionPreference_UsesFallbackForUnsupportedValues()
    {
        var result = CmdletExtensions.ToActionPreference("NotAPreference", ActionPreference.Continue);

        Assert.Equal(ActionPreference.Continue, result);
    }
}
