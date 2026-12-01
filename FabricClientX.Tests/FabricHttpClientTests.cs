using System.Net;
using System.Net.Http.Headers;
using FabricClientX;

namespace FabricClientX.Tests;

public sealed class FabricHttpClientTests
{
    [Fact]
    public void Constructor_RejectsBaseAddressWithoutTrailingSlash()
    {
        var handler = new QueueHttpMessageHandler();

        var exception = Assert.Throws<ArgumentException>(() =>
            TestClients.Create(
                handler,
                baseAddress: new Uri("https://service.example/v1")));

        Assert.Contains("must end with '/'", exception.Message);
        Assert.Empty(handler.Requests);
    }

    [Fact]
    public async Task GetAllPages_HonorsRetryAfterAndPreservesCorrelation()
    {
        var handler = new QueueHttpMessageHandler();
        handler.Enqueue(
            (HttpStatusCode)429,
            """{"errorCode":"RequestBlocked","message":"wait"}""",
            response => response.Headers.RetryAfter = new RetryConditionHeaderValue(TimeSpan.FromSeconds(2)));
        handler.Enqueue(
            HttpStatusCode.OK,
            """
            {
              "value": [{"id":"11111111-1111-1111-1111-111111111111","displayName":"One","type":"Workspace"}],
              "continuationUri":"https://api.fabric.microsoft.com/v1/workspaces?continuationToken=next"
            }
            """);
        handler.Enqueue(
            HttpStatusCode.OK,
            """
            {
              "value": [{"id":"22222222-2222-2222-2222-222222222222","displayName":"Two","type":"Workspace"}]
            }
            """);
        var delays = new List<TimeSpan>();
        var client = TestClients.Create(
            handler,
            delayAsync: (delay, _) =>
            {
                delays.Add(delay);
                return Task.CompletedTask;
            });

        var result = await client.GetAllPagesResultAsync<FabricWorkspace>("workspaces");

        Assert.Equal(2, result.Values.Count);
        Assert.Equal(32, result.OperationId.Length);
        Assert.Equal(new[] { TimeSpan.FromSeconds(2) }, delays);
        Assert.Equal(3, handler.Requests.Count);
        Assert.All(handler.Requests, request =>
        {
            Assert.Equal("Bearer", request.Authorization?.Scheme);
            Assert.Equal(StaticTokenProvider.Token, request.Authorization?.Parameter);
        });
    }

    [Fact]
    public async Task GetAllPages_RejectsContinuationOnAnotherHostBeforeSendingToken()
    {
        var handler = new QueueHttpMessageHandler();
        handler.Enqueue(
            HttpStatusCode.OK,
            """
            {
              "value": [],
              "continuationUri":"https://attacker.invalid/collect"
            }
            """);
        var client = TestClients.Create(handler);

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            client.GetAllPagesAsync<FabricWorkspace>("workspaces"));

        Assert.Contains("configured service authority", exception.Message);
        Assert.Single(handler.Requests);
    }

    [Fact]
    public async Task GetAllPages_RejectsContinuationOnAnotherPortBeforeSendingToken()
    {
        var handler = new QueueHttpMessageHandler();
        handler.Enqueue(
            HttpStatusCode.OK,
            """
            {
              "value": [],
              "continuationUri":"https://service.example:9443/collect"
            }
            """);
        var client = TestClients.Create(
            handler,
            baseAddress: new Uri("https://service.example:8443/v1/"));

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            client.GetAllPagesAsync<FabricWorkspace>("workspaces"));

        Assert.Contains("configured service authority", exception.Message);
        Assert.Single(handler.Requests);
    }

    [Fact]
    public async Task GetAllPages_RejectsRepeatedContinuation()
    {
        const string continuation =
            "https://api.fabric.microsoft.com/v1/workspaces?continuationToken=same";
        var handler = new QueueHttpMessageHandler();
        handler.Enqueue(
            HttpStatusCode.OK,
            $$"""{"value":[],"continuationUri":"{{continuation}}"}""");
        handler.Enqueue(
            HttpStatusCode.OK,
            $$"""{"value":[],"continuationUri":"{{continuation}}"}""");
        var client = TestClients.Create(handler);

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            client.GetAllPagesAsync<FabricWorkspace>("workspaces"));

        Assert.Contains("repeated pagination continuation", exception.Message);
        Assert.Equal(2, handler.Requests.Count);
    }

    [Fact]
    public async Task GetAllPages_RejectsCollectionsAboveConfiguredItemLimit()
    {
        var handler = new QueueHttpMessageHandler();
        handler.Enqueue(
            HttpStatusCode.OK,
            """{"value":[{"id":"1"},{"id":"2"}],"continuationUri":"https://api.fabric.microsoft.com/v1/items?continuationToken=next"}""");
        handler.Enqueue(HttpStatusCode.OK, """{"value":[{"id":"3"},{"id":"4"}]}""");
        var client = TestClients.Create(handler, maxPaginationItems: 3);

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            client.GetAllPagesAsync<TestItem>("items"));

        Assert.Contains("pagination item limit", exception.Message);
        Assert.Equal(2, handler.Requests.Count);
    }

    [Fact]
    public async Task GetPages_StreamsPagesWithoutRequiringCollectionAccumulation()
    {
        var handler = new QueueHttpMessageHandler();
        handler.Enqueue(
            HttpStatusCode.OK,
            """{"value":[{"id":"1"}],"continuationUri":"https://api.fabric.microsoft.com/v1/items?continuationToken=next"}""");
        handler.Enqueue(HttpStatusCode.OK, """{"value":[{"id":"2"}]}""");
        var client = TestClients.Create(handler, maxPaginationItems: 1);
        var ids = new List<string?>();

        await foreach (var page in client.GetPagesAsync<TestItem>("items"))
        {
            ids.AddRange(page.Value?.Value.Select(item => item.Id) ?? Array.Empty<string?>());
        }

        Assert.Equal(new[] { "1", "2" }, ids);
        Assert.Equal(2, handler.Requests.Count);
    }

    [Fact]
    public async Task Get_RejectsResponseAboveConfiguredByteLimit()
    {
        var handler = new QueueHttpMessageHandler();
        handler.Enqueue(HttpStatusCode.OK, """{"value":[{"id":"1234567890"}]}""");
        var client = TestClients.Create(handler, maxResponseContentBytes: 12);

        var exception = await Assert.ThrowsAnyAsync<InvalidOperationException>(() =>
            client.GetAsync<FabricPage<TestItem>>("items"));

        Assert.Contains("content-size limit", exception.Message);
    }

    [Fact]
    public async Task OversizedError_PreservesStatusAndRequestIdWithoutRetainingBody()
    {
        var handler = new QueueHttpMessageHandler();
        handler.Enqueue(
            HttpStatusCode.Forbidden,
            "oversized service error body",
            response => response.Headers.Add("x-ms-request-id", "request-oversized"));
        var client = TestClients.Create(handler, maxResponseContentBytes: 8);

        var exception = await Assert.ThrowsAsync<FabricApiException>(() =>
            client.GetAsync<object>("workspaces"));

        Assert.Equal(HttpStatusCode.Forbidden, exception.StatusCode);
        Assert.Equal("request-oversized", exception.RequestId);
        Assert.Null(exception.ErrorCode);
        Assert.DoesNotContain("oversized service error body", exception.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task Post_DoesNotRetryNonIdempotentRequest()
    {
        var handler = new QueueHttpMessageHandler();
        handler.Enqueue((HttpStatusCode)429, """{"errorCode":"RequestBlocked"}""");
        var client = TestClients.Create(handler);

        var exception = await Assert.ThrowsAsync<FabricApiException>(() =>
            client.PostAsync("workspaces", new { displayName = "Example" }));

        Assert.Equal((HttpStatusCode)429, exception.StatusCode);
        Assert.Single(handler.Requests);
    }

    [Fact]
    public async Task Post_AcceptsEmptyNonSeekableSuccessBody()
    {
        var handler = new QueueHttpMessageHandler();
        handler.Enqueue((_, _) => Task.FromResult(
            new HttpResponseMessage(HttpStatusCode.Accepted)
            {
                Content = new UnreadableUnknownLengthContent()
            }));
        var client = TestClients.Create(handler);

        var response = await client.PostAsync("workspaces", new { displayName = "Example" });

        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        Assert.Single(handler.Requests);
    }

    [Fact]
    public async Task Delete_AcceptsEmptyNonSeekableSuccessBody()
    {
        var handler = new QueueHttpMessageHandler();
        handler.Enqueue((_, _) => Task.FromResult(
            new HttpResponseMessage(HttpStatusCode.NoContent)
            {
                Content = new UnreadableUnknownLengthContent()
            }));
        var client = TestClients.Create(handler);

        var response = await client.DeleteAsync("workspaces/example");

        Assert.Equal(HttpStatusCode.NoContent, response.StatusCode);
        Assert.Single(handler.Requests);
    }

    [Fact]
    public async Task Get_RetriesTransientTransportFailureWithFreshRequest()
    {
        var handler = new QueueHttpMessageHandler();
        handler.Enqueue((_, _) =>
            throw new HttpRequestException($"transport {StaticTokenProvider.Token}"));
        handler.Enqueue(HttpStatusCode.OK, """{"value":[]}""");
        var delays = new List<TimeSpan>();
        var client = TestClients.Create(
            handler,
            delayAsync: (delay, _) =>
            {
                delays.Add(delay);
                return Task.CompletedTask;
            });

        var response = await client.GetAsync<FabricPage<FabricWorkspace>>("workspaces");

        Assert.NotNull(response.Value);
        Assert.Equal(2, handler.Requests.Count);
        Assert.Single(delays);
    }

    [Fact]
    public async Task TransportFailure_DoesNotExposeUnderlyingMessage()
    {
        var handler = new QueueHttpMessageHandler();
        handler.Enqueue((_, _) =>
            throw new HttpRequestException($"transport {StaticTokenProvider.Token}"));
        var client = TestClients.Create(handler, maxRetries: 0);

        var exception = await Assert.ThrowsAsync<HttpRequestException>(() =>
            client.GetAsync<object>("workspaces"));

        Assert.DoesNotContain(StaticTokenProvider.Token, exception.ToString());
        Assert.IsType<HttpRequestException>(exception.InnerException);
        Assert.Single(handler.Requests);
    }

    [Fact]
    public async Task Error_DoesNotExposeTokenOrRawServiceMessage()
    {
        var handler = new QueueHttpMessageHandler();
        handler.Enqueue(
            HttpStatusCode.BadRequest,
            $$"""{"errorCode":"BadInput","message":"leaked {{StaticTokenProvider.Token}}"}""",
            response => response.Headers.Add("x-ms-request-id", "request-123"));
        var client = TestClients.Create(handler);

        var exception = await Assert.ThrowsAsync<FabricApiException>(() =>
            client.GetAsync<object>("workspaces"));

        Assert.Equal("BadInput", exception.ErrorCode);
        Assert.Equal("request-123", exception.RequestId);
        Assert.DoesNotContain(StaticTokenProvider.Token, exception.ToString());
        Assert.DoesNotContain("leaked", exception.ToString());
    }

    [Theory]
    [InlineData(429, "RequestBlocked", "API rate limit", "Retry-After")]
    [InlineData(429, "CapacityLimitExceeded", "capacity has reached its compute limit", "Check capacity usage")]
    [InlineData(401, "InsufficientScopes", "token is missing a scope", "appropriate consent")]
    [InlineData(403, "InsufficientPrivileges", "caller lacks permission", "workspace or item")]
    public async Task TerminalServiceError_PreservesIdentityAndAction(int status, string code, string diagnosis, string action)
    {
        const string requestId = "75dc81d3-50b5-48a2-b948-98fd621e3ac3";
        var handler = new QueueHttpMessageHandler();
        handler.Enqueue(
            (HttpStatusCode)status,
            $$"""{"errorCode":"{{code}}","requestId":"{{requestId}}","message":"private raw service detail"}""",
            response => response.Headers.RetryAfter = new System.Net.Http.Headers.RetryConditionHeaderValue(TimeSpan.FromSeconds(15)));
        var client = TestClients.Create(handler, maxRetries: 0);

        var failure = await Assert.ThrowsAsync<FabricApiException>(() => client.GetAsync<object>("workspaces"));

        Assert.Equal((HttpStatusCode)status, failure.StatusCode);
        Assert.Equal(code, failure.ErrorCode);
        Assert.Equal(requestId, failure.RequestId);
        Assert.Equal(TimeSpan.FromSeconds(15), failure.RetryAfter);
        Assert.Contains(action, failure.RecommendedAction);
        Assert.Contains(diagnosis, failure.Message);
        Assert.DoesNotContain("private raw service detail", failure.ToString());
    }

    [Fact]
    public async Task ErrorWithNonObjectJson_PreservesHttpStatusAndRequestHeader()
    {
        var handler = new QueueHttpMessageHandler();
        handler.Enqueue(HttpStatusCode.BadGateway, "[]", response => response.Headers.Add("x-ms-request-id", "request-123"));
        var client = TestClients.Create(handler, maxRetries: 0);

        var failure = await Assert.ThrowsAsync<FabricApiException>(() => client.GetAsync<object>("workspaces"));

        Assert.Equal(HttpStatusCode.BadGateway, failure.StatusCode);
        Assert.Equal("request-123", failure.RequestId);
        Assert.Null(failure.ErrorCode);
    }

    [Fact]
    public async Task RequestCancellation_RemainsCancellation()
    {
        var handler = new QueueHttpMessageHandler();
        handler.Enqueue(async (_, cancellationToken) =>
        {
            await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
            return new HttpResponseMessage(HttpStatusCode.OK);
        });
        var client = TestClients.Create(handler);
        using var cancellation = new CancellationTokenSource(TimeSpan.FromMilliseconds(50));

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            client.GetAsync<object>("workspaces", cancellationToken: cancellation.Token));
    }

    private sealed class TestItem
    {
        public string? Id { get; set; }
    }
}
