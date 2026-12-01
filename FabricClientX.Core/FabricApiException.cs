using System.Net;

namespace FabricClientX;

/// <summary>Represents a normalized Fabric or Power BI REST failure.</summary>
public sealed class FabricApiException : Exception
{
    /// <summary>Creates a normalized service exception.</summary>
    public FabricApiException(
        HttpStatusCode statusCode,
        string? errorCode,
        string? requestId)
        : this(statusCode, errorCode, requestId, retryAfter: null)
    {
    }

    internal FabricApiException(HttpStatusCode statusCode, string? errorCode, string? requestId, TimeSpan? retryAfter)
        : this(statusCode, errorCode, requestId, retryAfter, Describe(statusCode, errorCode))
    {
    }

    private FabricApiException(
        HttpStatusCode statusCode,
        string? errorCode,
        string? requestId,
        TimeSpan? retryAfter,
        (string? Diagnosis, string? Action) guidance)
        : base(CreateMessage(statusCode, errorCode, requestId, guidance))
    {
        StatusCode = statusCode;
        ErrorCode = errorCode;
        RequestId = requestId;
        RetryAfter = retryAfter is { Ticks: < 0 } ? TimeSpan.Zero : retryAfter;
        RecommendedAction = guidance.Action;
    }

    /// <summary>Gets the HTTP response status.</summary>
    public HttpStatusCode StatusCode { get; }

    /// <summary>Gets the normalized service error code.</summary>
    public string? ErrorCode { get; }

    /// <summary>Gets the service request identifier when supplied.</summary>
    public string? RequestId { get; }

    /// <summary>Gets the server's requested delay before sending another eligible request, when supplied.</summary>
    public TimeSpan? RetryAfter { get; }

    /// <summary>Gets a safe recommendation for this failure, when the service identifies its cause.</summary>
    public string? RecommendedAction { get; }

    private static (string? Diagnosis, string? Action) Describe(HttpStatusCode statusCode, string? errorCode)
        => ((int)statusCode, errorCode) switch
        {
            (429, "RequestBlocked") =>
                ("The caller hit the Fabric API rate limit.", "Wait for the Retry-After interval when supplied and spread out subsequent requests."),
            (429, "CapacityLimitExceeded") =>
                ("The Fabric capacity has reached its compute limit.", "Check capacity usage and try again after the load subsides."),
            (401, "InsufficientScopes") =>
                ("The access token is missing a scope required by this API.", "Check the endpoint's required scopes and acquire a token with the appropriate consent."),
            (403, "InsufficientPrivileges") =>
                ("The caller lacks permission for this Fabric resource or operation.", "Check the caller's access to the target workspace or item."),
            _ => default
        };

    private static string CreateMessage(
        HttpStatusCode statusCode,
        string? errorCode,
        string? requestId,
        (string? Diagnosis, string? Action) guidance)
    {
        var code = string.IsNullOrWhiteSpace(errorCode) ? statusCode.ToString() : errorCode;
        var request = string.IsNullOrWhiteSpace(requestId) ? string.Empty : $" Request ID: {requestId}.";
        var diagnosis = guidance.Diagnosis == null ? string.Empty : $"{guidance.Diagnosis} {guidance.Action} ";
        return $"{diagnosis}{code}: The service returned HTTP {(int)statusCode} ({statusCode}).{request}";
    }
}
