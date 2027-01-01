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

using DubboNet.Clients.DataModle;
using MyCommonHelper;
using System;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace DubboNet.Registry
{
    // Experimental etcd v3 JSON gateway transport for classic interface discovery.
    internal sealed class EtcdProviderRegistry : IProviderRegistryAdapter, IProviderRegistrySubscriptionCleanup
    {
        private readonly HttpClient _client;
        private readonly string _root;
        private readonly object _sync = new object();
        private readonly Dictionary<string, CancellationTokenSource> _watches = new Dictionary<string, CancellationTokenSource>(StringComparer.Ordinal);
        private readonly CancellationTokenSource _lifetime = new CancellationTokenSource();
        private bool _disposed;

        internal EtcdProviderRegistry(Uri gateway, string root, HttpMessageHandler handler = null)
        {
            if (gateway == null || (gateway.Scheme != Uri.UriSchemeHttp && gateway.Scheme != Uri.UriSchemeHttps))
                throw new ArgumentException("etcd gateway must be an HTTP or HTTPS URL.", nameof(gateway));
            if (string.IsNullOrWhiteSpace(root)) throw new ArgumentException("Registry root is required.", nameof(root));
            _root = root.Trim('/').Length == 0 ? "" : "/" + root.Trim('/');
            _client = handler == null ? new HttpClient() : new HttpClient(handler);
            _client.BaseAddress = new Uri(gateway.GetLeftPart(UriPartial.Authority) + "/");
            _client.Timeout = Timeout.InfiniteTimeSpan;
        }

        public async Task<ProviderRegistrySnapshot> GetSnapshotAsync(string serviceName, Func<ProviderRegistryChange, Task> onChanged)
        {
            if (onChanged == null) throw new ArgumentNullException(nameof(onChanged));
            if (string.IsNullOrWhiteSpace(serviceName)) return Failure(serviceName, ProviderRegistrySnapshotState.InvalidRequest, "Service name is required.");
            lock (_sync) if (_disposed) throw new ObjectDisposedException(nameof(EtcdProviderRegistry));
            string prefix = _root + "/" + EncodeServiceName(serviceName) + "/providers/";
            byte[] key = Encoding.UTF8.GetBytes(prefix);
            string body = JsonSerializer.Serialize(new { key = Convert.ToBase64String(key), range_end = Convert.ToBase64String(PrefixEnd(key)) });
            try
            {
                using (var timeout = CancellationTokenSource.CreateLinkedTokenSource(_lifetime.Token))
                using (var content = new StringContent(body, Encoding.UTF8, "application/json"))
                {
                    timeout.CancelAfter(TimeSpan.FromSeconds(10));
                    using (var response = await _client.PostAsync("v3/kv/range", content, timeout.Token).ConfigureAwait(false))
                    {
                        if (!response.IsSuccessStatusCode)
                            return Failure(serviceName, Classify(response.StatusCode), "etcd range returned HTTP " + (int)response.StatusCode);
                        using (JsonDocument json = JsonDocument.Parse(await response.Content.ReadAsStringAsync().ConfigureAwait(false)))
                        {
                            JsonElement root = json.RootElement;
                            if (!root.TryGetProperty("header", out JsonElement header) || !header.TryGetProperty("revision", out JsonElement rev) || !long.TryParse(rev.ToString(), out long revision) || revision <= 0)
                                return Failure(serviceName, ProviderRegistrySnapshotState.Unavailable, "etcd range response is missing its revision.");
                            var endpoints = new List<DubboServiceEndPointInfo>();
                            if (root.TryGetProperty("kvs", out JsonElement kvs))
                            {
                                foreach (JsonElement kv in kvs.EnumerateArray())
                                {
                                    string decoded = Encoding.UTF8.GetString(Convert.FromBase64String(kv.GetProperty("key").GetString()));
                                    if (!decoded.StartsWith(prefix, StringComparison.Ordinal)) throw new FormatException("etcd returned a key outside the requested prefix.");
                                    if (ProviderUrlParser.TryParse(decoded.Substring(prefix.Length), out DubboServiceEndPointInfo endpoint)) endpoints.Add(endpoint);
                                }
                            }
                            StartWatch(serviceName, body, revision, onChanged);
                            return new ProviderRegistrySnapshot(serviceName, endpoints, endpoints.Count == 0 ? ProviderRegistrySnapshotState.Empty : ProviderRegistrySnapshotState.Available, revision: revision);
                        }
                    }
                }
            }
            catch (ObjectDisposedException) { lock (_sync) if (_disposed) throw; return Failure(serviceName, ProviderRegistrySnapshotState.Unavailable, "etcd connection was disposed."); }
            catch (Exception error) { return Failure(serviceName, ProviderRegistrySnapshotState.Unavailable, "etcd range failed: " + error.Message); }
        }

        private void StartWatch(string serviceName, string rangeBody, long revision, Func<ProviderRegistryChange, Task> onChanged)
        {
            CancellationTokenSource current;
            lock (_sync)
            {
                if (_disposed) throw new ObjectDisposedException(nameof(EtcdProviderRegistry));
                if (_watches.TryGetValue(serviceName, out CancellationTokenSource active))
                {
                    if (!active.IsCancellationRequested)
                        return;
                    _watches.Remove(serviceName);
                }
                current = new CancellationTokenSource();
                _watches[serviceName] = current;
            }
            _ = WatchAsync(serviceName, rangeBody, revision, onChanged, current);
        }

        private bool RetireWatch(string serviceName, CancellationTokenSource lifetime)
        {
            lock (_sync)
            {
                if (!_watches.TryGetValue(serviceName, out CancellationTokenSource active)
                    || !ReferenceEquals(active, lifetime))
                    return false;
                _watches.Remove(serviceName);
                return !_disposed && !lifetime.IsCancellationRequested;
            }
        }

        private async Task WatchAsync(string serviceName, string rangeBody, long revision, Func<ProviderRegistryChange, Task> onChanged, CancellationTokenSource lifetime)
        {
            try
            {
                using (JsonDocument range = JsonDocument.Parse(rangeBody))
                using (var request = new HttpRequestMessage(HttpMethod.Post, "v3/watch"))
                {
                    string body = JsonSerializer.Serialize(new { create_request = new { key = range.RootElement.GetProperty("key").GetString(), range_end = range.RootElement.GetProperty("range_end").GetString(), start_revision = (revision + 1).ToString() } });
                    request.Content = new StringContent(body, Encoding.UTF8, "application/json");
                    using (var response = await _client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, lifetime.Token).ConfigureAwait(false))
                    {
                        response.EnsureSuccessStatusCode();
                        using (lifetime.Token.Register(() => response.Dispose()))
                        using (var stream = await response.Content.ReadAsStreamAsync().ConfigureAwait(false))
                        using (var reader = new StreamReader(stream))
                        {
                            while (!lifetime.IsCancellationRequested)
                            {
                                string line = await reader.ReadLineAsync().ConfigureAwait(false);
                                if (line == null) break;
                                using (JsonDocument message = JsonDocument.Parse(line))
                                {
                                    JsonElement document = message.RootElement;
                                    if (document.TryGetProperty("error", out _)) break;
                                    if (!document.TryGetProperty("result", out JsonElement result)) throw new FormatException("Invalid etcd watch response.");
                                    if (result.TryGetProperty("canceled", out JsonElement canceled) && canceled.ValueKind == JsonValueKind.True) break;
                                    if (result.TryGetProperty("events", out JsonElement events) && events.GetArrayLength() > 0)
                                    {
                                        RetireWatch(serviceName, lifetime);
                                        await onChanged(new ProviderRegistryChange(serviceName)).ConfigureAwait(false);
                                        return;
                                    }
                                }
                            }
                        }
                    }
                }
            }
            catch (Exception error)
            {
                if (!lifetime.IsCancellationRequested) MyLogger.LogWarning($"[EtcdProviderWatch] {serviceName}: {error.Message}");
            }
            finally
            {
                bool recover = RetireWatch(serviceName, lifetime);
                while (recover)
                {
                    // Retry invalidation until a successful snapshot installs a new watch.
                    try { await Task.Delay(1000, lifetime.Token).ConfigureAwait(false); await onChanged(new ProviderRegistryChange(serviceName)).ConfigureAwait(false); }
                    catch (Exception error) { if (!lifetime.IsCancellationRequested) MyLogger.LogWarning($"[EtcdProviderWatch] refresh failed: {error.Message}"); }
                    lock (_sync) recover = !_disposed && !lifetime.IsCancellationRequested && _watches.TryGetValue(serviceName, out var active) && ReferenceEquals(active, lifetime);
                }
                lifetime.Dispose();
            }
        }

        public void ReleaseService(string serviceName)
        {
            CancellationTokenSource watch;
            lock (_sync) { if (!_watches.TryGetValue(serviceName, out watch)) return; _watches.Remove(serviceName); }
            watch.Cancel();
        }

        public void Dispose()
        {
            CancellationTokenSource[] watches;
            lock (_sync) { if (_disposed) return; _disposed = true; watches = new List<CancellationTokenSource>(_watches.Values).ToArray(); _watches.Clear(); }
            _lifetime.Cancel();
            foreach (CancellationTokenSource watch in watches) watch.Cancel();
            _client.Dispose();
        }

        private static string EncodeServiceName(string serviceName)
        {
            string encoded = System.Web.HttpUtility.UrlEncode(serviceName, Encoding.UTF8);
            var result = new StringBuilder(encoded);
            for (int i = 0; i + 2 < result.Length; i++)
                if (result[i] == '%')
                {
                    result[i + 1] = char.ToUpperInvariant(result[i + 1]);
                    result[i + 2] = char.ToUpperInvariant(result[i + 2]);
                    i += 2;
                }
            return result.ToString();
        }

        private static byte[] PrefixEnd(byte[] key)
        {
            byte[] end = (byte[])key.Clone();
            for (int i = end.Length - 1; i >= 0; i--) if (end[i] < 255) { end[i]++; Array.Resize(ref end, i + 1); return end; }
            return new byte[] { 0 };
        }

        private static ProviderRegistrySnapshotState Classify(HttpStatusCode status) =>
            status == HttpStatusCode.Unauthorized || status == HttpStatusCode.Forbidden ? ProviderRegistrySnapshotState.PermissionDenied :
            status == HttpStatusCode.BadRequest || status == HttpStatusCode.NotFound ? ProviderRegistrySnapshotState.InvalidRequest : ProviderRegistrySnapshotState.Unavailable;

        private static ProviderRegistrySnapshot Failure(string service, ProviderRegistrySnapshotState state, string message) =>
            new ProviderRegistrySnapshot(service, Array.Empty<DubboServiceEndPointInfo>(), state, message);
    }
}
