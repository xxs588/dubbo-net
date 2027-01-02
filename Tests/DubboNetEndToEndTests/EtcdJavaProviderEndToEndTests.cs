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

using System.Diagnostics;
using System.Text;
using System.Text.Json;
using DubboNet.Clients;
using DubboNet.DubboService.DataModle;
using DubboNet.Registry;
using Xunit;

namespace DubboNetEndToEndTests;

[Collection(EndToEndTestCollection.Name)]
public sealed class EtcdJavaProviderEndToEndTests
{
    private const string Service = "com.example.dubbonet.api.EchoService";

    [EtcdFact]
    public async Task Java_provider_registration_invocation_and_lifecycle()
    {
        string gateway = Environment.GetEnvironmentVariable("DUBBONET_ETCD_E2E_GATEWAY")!;
        string jar = Environment.GetEnvironmentVariable("DUBBONET_ETCD_E2E_PROVIDER_JAR")
            ?? throw new InvalidOperationException("DUBBONET_ETCD_E2E_PROVIDER_JAR is required.");
        string host = Environment.GetEnvironmentVariable("DUBBONET_PROVIDER_HOST")
            ?? throw new InvalidOperationException("DUBBONET_PROVIDER_HOST is required.");
        string root = "/dubbonet-etcd-e2e-" + Guid.NewGuid().ToString("N");
        using var http = new HttpClient { BaseAddress = new Uri(gateway), Timeout = TimeSpan.FromSeconds(5) };
        using var registry = new EtcdProviderRegistry(new Uri(gateway), root);
        var changes = System.Threading.Channels.Channel.CreateUnbounded<bool>();
        Task OnChanged(ProviderRegistryChange change)
        {
            changes.Writer.TryWrite(true);
            return Task.CompletedTask;
        }

        Process? provider = null;
        try
        {
            var initial = await registry.GetSnapshotAsync(Service, OnChanged);
            Assert.Equal(ProviderRegistrySnapshotState.Empty, initial.State);
            provider = StartProvider(jar, host, root, gateway);
            var published = await WaitForSnapshotAsync(registry, OnChanged, ProviderRegistrySnapshotState.Available, provider);
            Assert.Contains(published.EndPoints, endpoint => endpoint.Scheme == "dubbo" && endpoint.EndPoint.Port == 21880);
            Assert.Contains(published.EndPoints, endpoint => endpoint.Scheme == "tri" && endpoint.EndPoint.Port == 51051);

            using var client = new DubboClient("etcd://" + new Uri(gateway).Authority, new DubboClient.DubboClientConf
            {
                DubboRootPath = root,
                MetadataCenterAddress = Environment.GetEnvironmentVariable("DUBBONET_E2E_ZOOKEEPER_ADDRESS") ?? "127.0.0.1:2181",
                DubboRequestTimeout = 10000
            });
            var invocation = new DubboInvocation(Service, "echo", new[] { "java.lang.String" }, new object[] { "etcd-e2e" })
            {
                Group = "dubbonet-3.3.6",
                Version = "1.0.0"
            };
            var response = await client.QueryAsync(invocation);
            Assert.True(response.QuerySuccess, response.ErrorMeaasge);
            Assert.Equal("\"etcd-e2e\"", response.Result);

            while (changes.Reader.TryRead(out _)) { }
            using (var terminate = Process.Start(new ProcessStartInfo("kill", $"-TERM {provider.Id}") { UseShellExecute = false }))
            {
                Assert.NotNull(terminate);
                await terminate!.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(0, terminate.ExitCode);
            }
            await provider.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(30));
            await changes.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(15));
            await WaitForSnapshotAsync(registry, OnChanged, ProviderRegistrySnapshotState.Empty, null);
            var noProviderDeadline = Stopwatch.StartNew();
            var afterStop = await client.QueryAsync(invocation);
            while ((afterStop.QuerySuccess || afterStop.ErrorMeaasge?.Contains("no provider", StringComparison.OrdinalIgnoreCase) != true)
                && noProviderDeadline.Elapsed < TimeSpan.FromSeconds(10))
            {
                await Task.Delay(200);
                afterStop = await client.QueryAsync(invocation);
            }
            Assert.False(afterStop.QuerySuccess);
            Assert.Contains("no provider", afterStop.ErrorMeaasge, StringComparison.OrdinalIgnoreCase);
            provider.Dispose();
            provider = null;

            while (changes.Reader.TryRead(out _)) { }
            provider = StartProvider(jar, host, root, gateway);
            await changes.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(30));
            await WaitForSnapshotAsync(registry, OnChanged, ProviderRegistrySnapshotState.Available, provider);
            var restored = await client.QueryAsync(invocation);
            Assert.True(restored.QuerySuccess, restored.ErrorMeaasge);
            Assert.Equal("\"etcd-e2e\"", restored.Result);

            while (changes.Reader.TryRead(out _)) { }
            provider.Kill(entireProcessTree: true);
            await provider.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(10));
            await changes.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(60));
            await WaitForSnapshotAsync(registry, OnChanged, ProviderRegistrySnapshotState.Empty, null);
        }
        finally
        {
            if (provider != null)
            {
                if (!provider.HasExited) provider.Kill(entireProcessTree: true);
                await provider.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(10));
                provider.Dispose();
            }
            byte[] prefix = Encoding.UTF8.GetBytes(root + "/");
            byte[] end = (byte[])prefix.Clone();
            end[end.Length - 1]++;
            string body = JsonSerializer.Serialize(new { key = Convert.ToBase64String(prefix), range_end = Convert.ToBase64String(end) });
            using var result = await http.PostAsync("/v3/kv/deleterange", new StringContent(body, Encoding.UTF8, "application/json"));
            result.EnsureSuccessStatusCode();
        }
    }

    private static Process StartProvider(string jar, string host, string root, string gateway)
    {
        var start = new ProcessStartInfo("java") { UseShellExecute = false };
        start.ArgumentList.Add("-jar");
        start.ArgumentList.Add(jar);
        start.Environment["DUBBONET_PROVIDER_HOST"] = host;
        start.Environment["DUBBO_REGISTRY_GROUP"] = root.TrimStart('/');
        start.Environment["DUBBONET_ETCD_REGISTRY_ADDRESS"] = "etcd3://" + new Uri(gateway).Authority;
        return Process.Start(start) ?? throw new InvalidOperationException("Cannot start Java Provider.");
    }

    private static async Task<ProviderRegistrySnapshot> WaitForSnapshotAsync(
        EtcdProviderRegistry registry, Func<ProviderRegistryChange, Task> onChanged,
        ProviderRegistrySnapshotState expected, Process? provider)
    {
        var deadline = Stopwatch.StartNew();
        ProviderRegistrySnapshot? snapshot = null;
        while (deadline.Elapsed < TimeSpan.FromSeconds(30))
        {
            if (provider != null && provider.HasExited)
                throw new InvalidOperationException($"Java Provider exited with code {provider.ExitCode}.");
            snapshot = await registry.GetSnapshotAsync(Service, onChanged);
            if (snapshot.State == expected && (expected != ProviderRegistrySnapshotState.Available || snapshot.EndPoints.Count >= 2))
                return snapshot;
            await Task.Delay(200);
        }
        throw new TimeoutException($"Expected {expected}; last result was {snapshot?.State}: {snapshot?.ErrorInfo}");
    }

    private sealed class EtcdFactAttribute : FactAttribute
    {
        public EtcdFactAttribute()
        {
            if (string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DUBBONET_ETCD_E2E_GATEWAY")))
                Skip = "Set DUBBONET_ETCD_E2E_GATEWAY to enable the Java etcd test.";
        }
    }
}
