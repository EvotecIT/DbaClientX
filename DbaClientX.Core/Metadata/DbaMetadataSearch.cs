using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.RegularExpressions;

namespace DBAClientX.Metadata;

/// <summary>
/// Searches metadata from any provider, the way Find-style commands look for a routine or column by name or text.
/// </summary>
public static class DbaMetadataSearch
{
    private static readonly TimeSpan MatchTimeout = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Returns the routines whose name or definition matches a regular expression, ignoring case. Plain text matches
    /// anywhere in the name or definition.
    /// </summary>
    /// <param name="routines">Routines read from any provider.</param>
    /// <param name="pattern">Regular expression to look for.</param>
    /// <exception cref="ArgumentException">The pattern is empty or not a valid regular expression.</exception>
    public static IReadOnlyList<DbaRoutineInfo> FindRoutines(IEnumerable<DbaRoutineInfo> routines, string pattern)
    {
        if (routines is null)
        {
            throw new ArgumentNullException(nameof(routines));
        }

        var regex = CreateRegex(pattern);
        return routines
            .Where(routine => regex.IsMatch(routine.Name)
                || (routine.Definition is not null && regex.IsMatch(routine.Definition)))
            .ToList();
    }

    /// <summary>Returns the columns whose name matches a regular expression, ignoring case.</summary>
    /// <param name="columns">Columns read from any provider.</param>
    /// <param name="pattern">Regular expression to look for.</param>
    /// <exception cref="ArgumentException">The pattern is empty or not a valid regular expression.</exception>
    public static IReadOnlyList<DbaColumnInfo> FindColumns(IEnumerable<DbaColumnInfo> columns, string pattern)
    {
        if (columns is null)
        {
            throw new ArgumentNullException(nameof(columns));
        }

        var regex = CreateRegex(pattern);
        return columns.Where(column => regex.IsMatch(column.Name)).ToList();
    }

    private static Regex CreateRegex(string pattern)
    {
        if (string.IsNullOrEmpty(pattern))
        {
            throw new ArgumentException("A search pattern is required.", nameof(pattern));
        }

        try
        {
            return new Regex(pattern, RegexOptions.IgnoreCase | RegexOptions.CultureInvariant, MatchTimeout);
        }
        catch (ArgumentException ex)
        {
            throw new ArgumentException($"'{pattern}' is not a valid regular expression: {ex.Message}", nameof(pattern), ex);
        }
    }
}
