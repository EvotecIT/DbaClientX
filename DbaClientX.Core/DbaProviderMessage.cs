using System.Globalization;
using System.Text;

namespace DBAClientX;

/// <summary>
/// A message reported by the database server or provider for a failed operation, such as SQL Server's
/// <c>Msg 137, Level 15, State 2, Line 1</c> followed by <c>Must declare the scalar variable "@x".</c>
/// </summary>
/// <remarks>
/// Native messages can name objects and include data values from the failing statement, for example a duplicate key.
/// Set <see cref="DatabaseClientBase.RedactProviderMessages"/> to keep them out of exceptions.
/// </remarks>
public sealed class DbaProviderMessage
{
    /// <summary>Initializes a new provider message.</summary>
    /// <param name="message">The message text reported by the provider.</param>
    /// <param name="number">The provider-native error number, when available.</param>
    /// <param name="sqlState">The SQLSTATE, when available.</param>
    /// <param name="severity">The provider severity name, such as PostgreSQL's <c>ERROR</c>, when available.</param>
    /// <param name="level">The numeric severity level, such as SQL Server's error class, when available.</param>
    /// <param name="state">The provider error state, when available.</param>
    /// <param name="lineNumber">The line within the batch or routine that failed, when available.</param>
    /// <param name="procedure">The routine that raised the message, when available.</param>
    /// <param name="detail">Additional detail reported by the provider, when available.</param>
    /// <param name="hint">A provider suggestion for fixing the failure, when available.</param>
    /// <param name="position">The one-based character position in the statement where the failure was detected, when available.</param>
    /// <param name="header">A provider-specific heading line, such as SQL Server's <c>Msg N, Level L, State S, Line X</c>.</param>
    public DbaProviderMessage(
        string message,
        int? number = null,
        string? sqlState = null,
        string? severity = null,
        int? level = null,
        int? state = null,
        int? lineNumber = null,
        string? procedure = null,
        string? detail = null,
        string? hint = null,
        int? position = null,
        string? header = null)
    {
        Message = message ?? string.Empty;
        Number = number;
        SqlState = NullIfEmpty(sqlState);
        Severity = NullIfEmpty(severity);
        Level = level;
        State = state;
        LineNumber = lineNumber;
        Procedure = NullIfEmpty(procedure);
        Detail = NullIfEmpty(detail);
        Hint = NullIfEmpty(hint);
        Position = position is > 0 ? position : null;
        Header = NullIfEmpty(header);
    }

    /// <summary>Gets the message text reported by the provider.</summary>
    public string Message { get; }

    /// <summary>Gets the provider-native error number, when available.</summary>
    public int? Number { get; }

    /// <summary>Gets the SQLSTATE, when available.</summary>
    public string? SqlState { get; }

    /// <summary>Gets the provider severity name, such as PostgreSQL's <c>ERROR</c>, when available.</summary>
    public string? Severity { get; }

    /// <summary>Gets the numeric severity level, such as SQL Server's error class, when available.</summary>
    public int? Level { get; }

    /// <summary>Gets the provider error state, when available.</summary>
    public int? State { get; }

    /// <summary>Gets the line within the batch or routine that failed, when available.</summary>
    public int? LineNumber { get; }

    /// <summary>Gets the routine that raised the message, when available.</summary>
    public string? Procedure { get; }

    /// <summary>Gets additional detail reported by the provider, when available.</summary>
    public string? Detail { get; }

    /// <summary>Gets a provider suggestion for fixing the failure, when available.</summary>
    public string? Hint { get; }

    /// <summary>Gets the one-based character position in the statement where the failure was detected, when available.</summary>
    public int? Position { get; }

    /// <summary>Gets the provider-specific heading line, when the provider has a conventional one.</summary>
    public string? Header { get; }

    /// <summary>Formats the message the way the provider's own tools show it.</summary>
    public override string ToString()
    {
        var text = new StringBuilder();
        if (Header != null) text.Append(Header).AppendLine();
        text.Append(Message);
        if (Detail != null) text.AppendLine().Append("DETAIL: ").Append(Detail);
        if (Hint != null) text.AppendLine().Append("HINT: ").Append(Hint);
        if (Position is int position)
            text.AppendLine().Append("POSITION: ").Append(position.ToString(CultureInfo.InvariantCulture));
        return text.ToString();
    }

    internal static string Format(IReadOnlyList<DbaProviderMessage> messages)
        => string.Join(Environment.NewLine + Environment.NewLine, messages.Select(static message => message.ToString()));

    private static string? NullIfEmpty(string? value) => string.IsNullOrWhiteSpace(value) ? null : value;
}
