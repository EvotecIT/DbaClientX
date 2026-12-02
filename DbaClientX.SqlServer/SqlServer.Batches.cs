using System;
using System.Collections.Generic;
using System.Globalization;
using DBAClientX.QueryPlans;

namespace DBAClientX;

public partial class SqlServer
{
    /// <summary>
    /// Splits a script on <c>GO</c> batch separators the way SQL Server Management Studio and sqlcmd do.
    /// </summary>
    /// <remarks>
    /// A separator is <c>GO</c> alone on its line, optionally followed by a repeat count and a <c>--</c> comment.
    /// <c>GO</c> inside strings, quoted identifiers and comments is ordinary text. Batches with only whitespace or
    /// comments are dropped, and a script without separators is returned as one batch.
    /// </remarks>
    /// <param name="script">The script text.</param>
    /// <returns>The batches in order; a batch followed by <c>GO n</c> appears <c>n</c> times.</returns>
    public static IReadOnlyList<string> SplitBatches(string script)
    {
        if (script == null)
        {
            throw new ArgumentNullException(nameof(script));
        }

        var batches = new List<string>();
        var batchStart = 0;
        var tokens = SqlTokenizer.Tokenize(script, nestedBlockComments: true);
        for (var i = 0; i < tokens.Count; i++)
        {
            var token = tokens[i];
            if (token.Kind != SqlTokenKind.Word ||
                !string.Equals(token.Text, "GO", StringComparison.OrdinalIgnoreCase) ||
                !IsLineStart(script, token.Position) ||
                !TryReadSeparatorTail(script, token.Position + token.Text.Length, out var count, out var lineEnd))
            {
                continue;
            }

            AddBatch(batches, script.Substring(batchStart, token.Position - batchStart), count);
            batchStart = lineEnd;
            while (i + 1 < tokens.Count && tokens[i + 1].Position < lineEnd)
            {
                i++;
            }
        }

        AddBatch(batches, script.Substring(batchStart), 1);
        return batches;
    }

    private static bool IsLineStart(string script, int position)
    {
        for (var index = position - 1; index >= 0; index--)
        {
            var character = script[index];
            if (character == '\n')
            {
                return true;
            }

            if (!char.IsWhiteSpace(character) && character != '﻿')
            {
                return false;
            }
        }

        return true;
    }

    private static bool TryReadSeparatorTail(string script, int index, out int count, out int lineEnd)
    {
        count = 1;
        lineEnd = script.IndexOf('\n', index);
        if (lineEnd < 0)
        {
            lineEnd = script.Length;
        }

        var tail = script.Substring(index, lineEnd - index);
        var comment = tail.IndexOf("--", StringComparison.Ordinal);
        if (comment >= 0)
        {
            tail = tail.Substring(0, comment);
        }

        tail = tail.Trim();
        if (lineEnd < script.Length)
        {
            lineEnd++;
        }

        if (tail.Length == 0)
        {
            return true;
        }

        return int.TryParse(tail, NumberStyles.None, CultureInfo.InvariantCulture, out count) && count > 0;
    }

    private static void AddBatch(List<string> batches, string batch, int count)
    {
        if (SqlTokenizer.Tokenize(batch, nestedBlockComments: true).Count == 0)
        {
            return;
        }

        var text = batch.TrimEnd();
        for (var repeat = 0; repeat < count; repeat++)
        {
            batches.Add(text);
        }
    }
}
