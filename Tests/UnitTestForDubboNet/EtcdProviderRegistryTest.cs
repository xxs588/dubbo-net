/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

using System.Net;
using System.Text;
using System.Text.Json;
using DubboNet.Registry;
using DubboNet.Clients;
using Xunit;

namespace UnitTestForDubboNet;

public class EtcdProviderRegistryTest
{
    [Fact]
    public void EtcdRequiresAnExplicitMetadataCenter()
    {
        Assert.Throws<ArgumentException>(() => new DubboClient("etcd://127.0.0.1:2379"));
    }

    [Theory]
    [InlineData("etcd://user:pass@localhost:2379")]
    [InlineData("etcd://localhost:2379?username=test")]
    [InlineData("etcd://localhost:2379/proxy")]
    public void UnsupportedGatewayConfigurationIsRejected(string address)
    {
        Assert.Throws<ArgumentException>(() => new DubboClient(address, new DubboClient.DubboClientConf { MetadataCenterAddress = "127.0.0.1:2181" }));
    }

    [Fact]
    public async Task ReadsProviderKeyAndWatchesFromNextRevision()
    {
        string key = "/dubbo/demo.Service/providers/dubbo%3A%2F%2F127.0.0.1%3A20880%2Fdemo.Service%3Finterface%3Ddemo.Service";
        var watch = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var changed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var handler = new Handler(async request =>
        {
            string body = await request.Content!.ReadAsStringAsync();
            if (request.RequestUri!.AbsolutePath == "/v3/kv/range")
            {
                using var json = JsonDocument.Parse(body);
                Assert.Equal("/dubbo/demo.Service/providers/", Encoding.UTF8.GetString(Convert.FromBase64String(json.RootElement.GetProperty("key").GetString()!)));
                return Response(HttpStatusCode.OK, "{\"header\":{\"revision\":\"7\"},\"kvs\":[{\"key\":\"" + Convert.ToBase64String(Encoding.UTF8.GetBytes(key)) + "\",\"value\":\"MTIz\"}]}");
            }
            watch.TrySetResult(body);
            return Response(HttpStatusCode.OK, "{\"result\":{\"created\":true}}\n{\"result\":{\"events\":[{\"kv\":{}}]}}\n");
        });
        using var registry = new EtcdProviderRegistry(new Uri("http://localhost:2379"), "/dubbo", handler);
        ProviderRegistrySnapshot snapshot = await registry.GetSnapshotAsync("demo.Service", _ => { changed.TrySetResult(true); return Task.CompletedTask; });
        Assert.Equal(ProviderRegistrySnapshotState.Available, snapshot.State);
        Assert.Equal(7, snapshot.Revision);
        Assert.Equal(20880, Assert.Single(snapshot.EndPoints).EndPoint.Port);
        using var watchRequest = JsonDocument.Parse(await watch.Task.WaitAsync(TimeSpan.FromSeconds(3)));
        Assert.Equal("8", watchRequest.RootElement.GetProperty("create_request").GetProperty("start_revision").GetString());
        await changed.Task.WaitAsync(TimeSpan.FromSeconds(3));
    }

    [Fact]
    public async Task ReusesAnActiveWatchForSubsequentSnapshots()
    {
        int watchRequests = 0;
        var watchStarted = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var handler = new Handler(request =>
        {
            if (request.RequestUri!.AbsolutePath == "/v3/kv/range")
                return Task.FromResult(Response(HttpStatusCode.OK, "{\"header\":{\"revision\":\"7\"}}"));

            Interlocked.Increment(ref watchRequests);
            watchStarted.TrySetResult(true);
            return Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new StreamContent(new BlockingStream())
            });
        });
        using var registry = new EtcdProviderRegistry(new Uri("http://localhost:2379"), "/dubbo", handler);

        await registry.GetSnapshotAsync("demo.Service", _ => Task.CompletedTask);
        await watchStarted.Task.WaitAsync(TimeSpan.FromSeconds(3));
        await registry.GetSnapshotAsync("demo.Service", _ => Task.CompletedTask);
        await Task.Delay(100);

        Assert.Equal(1, watchRequests);
    }

    [Fact]
    public async Task IgnoresNestedProviderKeys()
    {
        string valid = "/dubbo/demo.Service/providers/dubbo%3A%2F%2F127.0.0.1%3A20880%2Fdemo.Service";
        string nested = valid + "/unexpected-child";
        using var registry = new EtcdProviderRegistry(new Uri("http://localhost:2379"), "/dubbo", new Handler(request =>
        {
            string body = "{\"header\":{\"revision\":\"7\"},\"kvs\":["
                + "{\"key\":\"" + Convert.ToBase64String(Encoding.UTF8.GetBytes(valid)) + "\"},"
                + "{\"key\":\"" + Convert.ToBase64String(Encoding.UTF8.GetBytes(nested)) + "\"}]}";
            return Task.FromResult(Response(HttpStatusCode.OK, body));
        }));

        ProviderRegistrySnapshot snapshot = await registry.GetSnapshotAsync("demo.Service", _ => Task.CompletedTask);

        Assert.Single(snapshot.EndPoints);
    }

    [Fact]
    public async Task StopsRetryingWhenWatchIsForbidden()
    {
        int watchRequests = 0;
        using var registry = new EtcdProviderRegistry(new Uri("http://localhost:2379"), "/dubbo", new Handler(request =>
        {
            if (request.RequestUri!.AbsolutePath == "/v3/kv/range")
                return Task.FromResult(Response(HttpStatusCode.OK, "{\"header\":{\"revision\":\"7\"}}"));
            Interlocked.Increment(ref watchRequests);
            return Task.FromResult(Response(HttpStatusCode.Forbidden, "{}"));
        }));

        await registry.GetSnapshotAsync("demo.Service", _ => Task.CompletedTask);
        await Task.Delay(1200);

        Assert.Equal(1, watchRequests);
    }

    [Fact]
    public async Task IdleWatchTriggersRefresh()
    {
        var changed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var registry = new EtcdProviderRegistry(
            new Uri("http://localhost:2379"),
            "/dubbo",
            new Handler(request =>
            {
                if (request.RequestUri!.AbsolutePath == "/v3/kv/range")
                    return Task.FromResult(Response(HttpStatusCode.OK, "{\"header\":{\"revision\":\"7\"}}"));
                return Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = new StreamContent(new BlockingStream())
                });
            }),
            TimeSpan.FromMilliseconds(50));

        await registry.GetSnapshotAsync("demo.Service", _ =>
        {
            changed.TrySetResult(true);
            return Task.CompletedTask;
        });

        await changed.Task.WaitAsync(TimeSpan.FromSeconds(3));
    }

    [Fact]
    public async Task ReleaseServiceDisposesPendingWatchStream()
    {
        var stream = new BlockingStream();
        using var registry = new EtcdProviderRegistry(new Uri("http://localhost:2379"), "/dubbo", new Handler(request =>
        {
            if (request.RequestUri!.AbsolutePath == "/v3/kv/range")
                return Task.FromResult(Response(HttpStatusCode.OK, "{\"header\":{\"revision\":\"7\"}}"));
            return Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new StreamContent(stream)
            });
        }));

        await registry.GetSnapshotAsync("demo.Service", _ => Task.CompletedTask);
        registry.ReleaseService("demo.Service");

        await stream.Disposed.WaitAsync(TimeSpan.FromSeconds(3));
    }

    [Theory]
    [InlineData(HttpStatusCode.Forbidden, (int)ProviderRegistrySnapshotState.PermissionDenied)]
    [InlineData(HttpStatusCode.NotFound, (int)ProviderRegistrySnapshotState.InvalidRequest)]
    [InlineData(HttpStatusCode.ServiceUnavailable, (int)ProviderRegistrySnapshotState.Unavailable)]
    public async Task RangeErrorsAreNotEmptySnapshots(HttpStatusCode status, int expected)
    {
        using var registry = new EtcdProviderRegistry(new Uri("http://localhost:2379"), "/dubbo", new Handler(_ => Task.FromResult(Response(status, "{}"))));
        Assert.Equal((ProviderRegistrySnapshotState)expected, (await registry.GetSnapshotAsync("demo.Service", _ => Task.CompletedTask)).State);
    }

    [Theory]
    [InlineData("{\"result\":{\"canceled\":true,\"compact_revision\":\"12\"}}\n")]
    [InlineData("")]
    public async Task CompactionOrDisconnectedWatchInvalidatesSnapshot(string watchResponse)
    {
        var changed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var registry = new EtcdProviderRegistry(new Uri("http://localhost:2379"), "/dubbo", new Handler(request =>
            Task.FromResult(request.RequestUri!.AbsolutePath == "/v3/kv/range"
                ? Response(HttpStatusCode.OK, "{\"header\":{\"revision\":\"7\"}}")
                : Response(HttpStatusCode.OK, watchResponse))));
        var snapshot = await registry.GetSnapshotAsync("demo.Service", _ => { changed.TrySetResult(true); return Task.CompletedTask; });
        Assert.Equal(ProviderRegistrySnapshotState.Empty, snapshot.State);
        await changed.Task.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task CompactionRefreshesSnapshotAndRestartsWatchAtNewRevision()
    {
        int reads = 0;
        var secondWatch = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        EtcdProviderRegistry? registry = null;
        var handler = new Handler(async request =>
        {
            if (request.RequestUri!.AbsolutePath == "/v3/kv/range")
            {
                int revision = Interlocked.Increment(ref reads) == 1 ? 7 : 20;
                return Response(HttpStatusCode.OK, "{\"header\":{\"revision\":\"" + revision + "\"}}");
            }
            string body = await request.Content!.ReadAsStringAsync();
            using var json = JsonDocument.Parse(body);
            string revisionText = json.RootElement.GetProperty("create_request").GetProperty("start_revision").GetString()!;
            if (revisionText == "8") return Response(HttpStatusCode.OK, "{\"result\":{\"canceled\":true,\"compact_revision\":\"12\"}}\n");
            secondWatch.TrySetResult(revisionText);
            return Response(HttpStatusCode.OK, "");
        });
        registry = new EtcdProviderRegistry(new Uri("http://localhost:2379"), "/dubbo", handler);
        using (registry)
        {
            Func<ProviderRegistryChange, Task>? refresh = null;
            refresh = async _ => { await registry.GetSnapshotAsync("demo.Service", refresh!); };
            await registry.GetSnapshotAsync("demo.Service", refresh);
            Assert.Equal("21", await secondWatch.Task.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.True(reads >= 2);
        }
    }

    [EtcdGatewayFact]
    public async Task RealGatewaySnapshotAndChanges()
    {
        string address = Environment.GetEnvironmentVariable("DUBBONET_TEST_ETCD_GATEWAY")!;
        string root = "/dubbonet-test-" + Guid.NewGuid().ToString("N");
        string key = root + "/demo.Service/providers/tri%3A%2F%2F127.0.0.1%3A50051%2Fdemo.Service%3Finterface%3Ddemo.Service";
        string encodedKey = Convert.ToBase64String(Encoding.UTF8.GetBytes(key));
        using var http = new HttpClient { BaseAddress = new Uri(address) };
        using var registry = new EtcdProviderRegistry(new Uri(address), root);
        var changed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            var first = await registry.GetSnapshotAsync("demo.Service", _ => { changed.TrySetResult(true); return Task.CompletedTask; });
            Assert.Equal(ProviderRegistrySnapshotState.Empty, first.State);
            using var put = await http.PostAsync("v3/kv/put", new StringContent(JsonSerializer.Serialize(new { key = encodedKey, value = "MQ==" }), Encoding.UTF8, "application/json"));
            put.EnsureSuccessStatusCode();
            await changed.Task.WaitAsync(TimeSpan.FromSeconds(10));
            changed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var second = await registry.GetSnapshotAsync("demo.Service", _ => { changed.TrySetResult(true); return Task.CompletedTask; });
            Assert.Equal(ProviderRegistrySnapshotState.Available, second.State);
            Assert.Equal("tri", Assert.Single(second.EndPoints).Scheme);
            using var delete = await http.PostAsync("v3/kv/deleterange", new StringContent(JsonSerializer.Serialize(new { key = encodedKey }), Encoding.UTF8, "application/json"));
            delete.EnsureSuccessStatusCode();
            await changed.Task.WaitAsync(TimeSpan.FromSeconds(10));
            var third = await registry.GetSnapshotAsync("demo.Service", _ => Task.CompletedTask);
            Assert.Equal(ProviderRegistrySnapshotState.Empty, third.State);
        }
        finally
        {
            using var cleanup = await http.PostAsync("v3/kv/deleterange", new StringContent(JsonSerializer.Serialize(new { key = encodedKey }), Encoding.UTF8, "application/json"));
        }
    }

    private sealed class EtcdGatewayFactAttribute : FactAttribute
    {
        public EtcdGatewayFactAttribute()
        {
            if (string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DUBBONET_TEST_ETCD_GATEWAY")))
                Skip = "Set DUBBONET_TEST_ETCD_GATEWAY to run against an isolated etcd gateway.";
        }
    }

    private static HttpResponseMessage Response(HttpStatusCode status, string body) => new(status) { Content = new StringContent(body) };

    private sealed class BlockingStream : Stream
    {
        private readonly TaskCompletionSource<bool> _closed = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal Task Disposed => _closed.Task;

        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => 0;
        public override long Position { get; set; }
        public override void Flush() { }
        public override int Read(byte[] buffer, int offset, int count) => 0;
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            await _closed.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            return 0;
        }
        protected override void Dispose(bool disposing)
        {
            if (disposing) _closed.TrySetResult(true);
            base.Dispose(disposing);
        }
    }

    private sealed class Handler : HttpMessageHandler
    {
        private readonly Func<HttpRequestMessage, Task<HttpResponseMessage>> _send;
        internal Handler(Func<HttpRequestMessage, Task<HttpResponseMessage>> send) => _send = send;
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) => _send(request);
    }
}
