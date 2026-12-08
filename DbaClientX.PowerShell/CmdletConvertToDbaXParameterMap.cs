using System.Collections;
using System.Runtime.CompilerServices;
using DBAClientX.Mapping;

namespace DBAClientX.PowerShell;

/// <summary>Converts objects into provider parameter dictionaries using the DbaClientX parameter mapper.</summary>
/// <example>
/// <summary>Map object properties to SQL parameters.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>[pscustomobject]@{ UserName = 'Ada' } | ConvertTo-DbaXParameterMap -Map @{ UserName = '@UserName' }</code>
/// <para>Returns a dictionary containing the provider parameter name and value.</para>
/// </example>
[Cmdlet(VerbsData.ConvertTo, "DbaXParameterMap")]
[CmdletBinding()]
public sealed class CmdletConvertToDbaXParameterMap : PSCmdlet
{
    /// <summary>Input object whose properties should be mapped to provider parameters.</summary>
    [Parameter(Mandatory = true, ValueFromPipeline = true)]
    [AllowNull]
    public object? InputObject { get; set; }

    /// <summary>Logical property name to provider parameter name map.</summary>
    [Parameter(Mandatory = true)]
    [ValidateNotNullOrEmpty]
    public Hashtable Map { get; set; } = new();

    /// <summary>Optional ambient values used when the input object does not contain a mapped property.</summary>
    [Parameter(Mandatory = false)]
    public Hashtable? Ambient { get; set; }

    /// <summary>Converts enum values to strings rather than their underlying numeric value.</summary>
    [Parameter(Mandatory = false)]
    public SwitchParameter EnumsAsString { get; set; }

    /// <summary>Preserves DateTimeOffset values instead of converting them to UTC DateTime values.</summary>
    [Parameter(Mandatory = false)]
    public SwitchParameter PreserveDateTimeOffset { get; set; }

    /// <inheritdoc />
    protected override void ProcessRecord()
    {
        var map = DbaXProviderHelpers.ToStringDictionary(Map)!;
        var ambient = DbaXProviderHelpers.ToObjectDictionary(Ambient);
        var options = new DbParameterMapperOptions
        {
            EnumsAsString = EnumsAsString.IsPresent,
            DateTimeOffsetAsUtcDateTime = !PreserveDateTimeOffset.IsPresent,
            NormalizeValue = PowerShellHelpers.NormalizeParameterValue,
            ReadPathSegment = new ParameterPathReader().TryReadSegment
        };

        var result = DbParameterMapper.MapItem(InputObject, map, options, ambient);
        WriteObject(result);
    }

    private sealed class ParameterPathReader
    {
        // A parent member or sequence may supply multiple mapped paths from the same input.
        private readonly ConditionalWeakTable<PSObject, Dictionary<string, object?>> _memberValues = new();
        private readonly ConditionalWeakTable<object, object?[]> _sequenceValues = new();

        internal bool TryReadSegment(object item, string segment, out object? value)
        {
            if (item is PSObject wrapped)
            {
                item = wrapped.BaseObject;
                // Dictionary keys take precedence over adapted members such as Count.
                if (item is IDictionary && DbPropertyAccessor.TryGetValue(item, segment, out value))
                {
                    return true;
                }

                if (wrapped.Properties[segment] is { IsGettable: true } property)
                {
                    var members = _memberValues.GetValue(wrapped, static _ => new(StringComparer.OrdinalIgnoreCase));
                    if (!members.TryGetValue(property.Name, out value))
                    {
                        value = property.Value;
                        members.Add(property.Name, value);
                    }

                    return true;
                }
            }

            if (DbPropertyAccessor.TryGetValue(item, segment, out value))
            {
                return true;
            }

            // Only snapshot non-indexable sequences when a path asks for an element.
            if (item is IEnumerable and not string and not IDictionary and not IList &&
                int.TryParse(segment, out var index) && index >= 0)
            {
                var elements = _sequenceValues.GetValue(item, static sequence => ((IEnumerable)sequence).Cast<object?>().ToArray());
                if (index < elements.Length)
                {
                    value = elements[index];
                    return true;
                }
            }

            return false;
        }
    }
}
