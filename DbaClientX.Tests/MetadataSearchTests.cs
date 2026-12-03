using System.Management.Automation;
using System.Management.Automation.Runspaces;
using DBAClientX.Metadata;
using DBAClientX.PowerShell;

namespace DbaClientX.Tests;

public class MetadataSearchTests
{
    [Fact]
    public void Routines_MatchByNameOrDefinitionIgnoringCase()
    {
        var routines = new[]
        {
            new DbaRoutineInfo("dbo", "GetOrders", DbaRoutineKind.Procedure) { Definition = "SELECT * FROM dbo.Orders" },
            new DbaRoutineInfo("dbo", "Archive", DbaRoutineKind.Procedure) { Definition = "DELETE FROM dbo.ORDERS WHERE 1 = 0" },
            new DbaRoutineInfo("dbo", "GetUsers", DbaRoutineKind.Procedure) { Definition = "SELECT * FROM dbo.Users" },
            new DbaRoutineInfo("dbo", "Hidden", DbaRoutineKind.Function)
        };

        var found = DbaMetadataSearch.FindRoutines(routines, @"dbo\.orders");

        Assert.Equal(new[] { "GetOrders", "Archive" }, found.Select(routine => routine.Name));
    }

    [Fact]
    public void Columns_MatchByNameOnly()
    {
        var columns = new[]
        {
            new DbaColumnInfo("dbo", "Users", "Email", "nvarchar"),
            new DbaColumnInfo("dbo", "Email", "Id", "int"),
            new DbaColumnInfo("dbo", "Users", "BackupEmailAddress", "nvarchar")
        };

        var found = DbaMetadataSearch.FindColumns(columns, "email");

        Assert.Equal(new[] { "Email", "BackupEmailAddress" }, found.Select(column => column.Name));
    }

    [Fact]
    public void InvalidPattern_SaysWhatIsWrong()
    {
        var error = Assert.Throws<ArgumentException>(() => DbaMetadataSearch.FindColumns(Array.Empty<DbaColumnInfo>(), "(unclosed"));

        Assert.Contains("not a valid regular expression", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Cmdlet_SearchesColumnsOnAnyProvider()
    {
        var path = Path.Combine(Path.GetTempPath(), "dbax-search-" + Guid.NewGuid().ToString("N") + ".sqlite");
        try
        {
            using (var sqlite = new DBAClientX.SQLite())
            {
                sqlite.ExecuteNonQuery(path, "CREATE TABLE Users (Id INTEGER PRIMARY KEY, Email TEXT, Name TEXT); CREATE TABLE Contacts (ContactEmail TEXT);");
            }

            var output = Invoke($"Get-DbaXMetadata -Provider SQLite -Type Column -ConnectionString '{path}' -Pattern 'email'");

            Assert.Equal(
                new[] { "Contacts.ContactEmail", "Users.Email" },
                output.Select(item => (DbaColumnInfo)item.BaseObject).Select(column => $"{column.Table}.{column.Name}").OrderBy(name => name, StringComparer.Ordinal));
        }
        finally
        {
            Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
            File.Delete(path);
        }
    }

    [Fact]
    public void Cmdlet_RejectsPatternForOtherTypes()
    {
        var state = InitialSessionState.CreateDefault();
        state.Commands.Add(new SessionStateCmdletEntry("Get-DbaXMetadata", typeof(CmdletGetDbaXMetadata), null));
        using var powerShell = PowerShell.Create(state);
        powerShell.AddScript("Get-DbaXMetadata -Provider SQLite -Type Table -ConnectionString 'unused.db' -Pattern 'x'");

        var output = powerShell.Invoke();

        Assert.Empty(output);
        Assert.Contains("-Type Routine and -Type Column only", Assert.Single(powerShell.Streams.Error).Exception.Message, StringComparison.Ordinal);
    }

    private static List<PSObject> Invoke(string script)
    {
        var state = InitialSessionState.CreateDefault();
        state.Commands.Add(new SessionStateCmdletEntry("Get-DbaXMetadata", typeof(CmdletGetDbaXMetadata), null));
        using var powerShell = PowerShell.Create(state);
        powerShell.AddScript(script);
        var output = powerShell.Invoke().ToList();
        Assert.False(powerShell.HadErrors, string.Join(Environment.NewLine, powerShell.Streams.Error.Select(e => e.ToString())));
        return output;
    }
}
