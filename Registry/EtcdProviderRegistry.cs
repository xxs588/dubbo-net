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
        private readonly HashSet<string> _subscriptions = new HashSet<string>(StringComparer.Ordinal);
        private readonly CancellationTokenSource _lifetime = new CancellationTokenSource();
        private readonly TimeSpan _watchIdleTimeout;
        private bool _disposed;

        private static readonly TimeSpan RangeTimeout = TimeSpan.FromSeconds(10);
        private static readonly TimeSpan WatchConnectTimeout = TimeSpan.FromSeconds(10);
        private static readonly TimeSpan WatchIdleTimeout = TimeSpan.FromSeconds(60);
        private static readonly TimeSpan WatchRecoveryDelay = TimeSpan.FromSeconds(1);

        internal EtcdProviderRegistry(Uri gateway, string root, HttpMessageHandler handler = null, TimeSpan? watchIdleTimeout = null)
        {
            if (gateway == null || (gateway.Scheme != Uri.UriSchemeHttp && gateway.Scheme != Uri.UriSchemeHttps))
                throw new ArgumentException("etcd gateway must be an HTTP or HTTPS URL.", nameof(gateway));
            if (string.IsNullOrWhiteSpace(root)) throw new ArgumentException("Registry root is required.", nameof(root));
            _root = root.Trim('/').Length == 0 ? "" : "/" + root.Trim('/');
            _client = handler == null ? new HttpClient() : new HttpClient(handler);
            _client.BaseAddress = new Uri(gateway.GetLeftPart(UriPartial.Authority) + "/");
            _client.Timeout = Timeout.InfiniteTimeSpan;
            _watchIdleTimeout = watchIdleTimeout ?? WatchIdleTimeout;
            if (_watchIdleTimeout <= TimeSpan.Zero)
                throw new ArgumentOutOfRangeException(nameof(watchIdleTimeout));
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
                    timeout.CancelAfter(RangeTimeout);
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
                                    string providerKey = decoded.Substring(prefix.Length);
                                    if (providerKey.IndexOf('/') >= 0)
                                    {
                                        MyLogger.LogWarning($"[EtcdProviderRegistry] Ignoring nested provider key {decoded}");
                                        continue;
                                    }
                                    if (ProviderUrlParser.TryParse(providerKey, out DubboServiceEndPointInfo endpoint)) endpoints.Add(endpoint);
                                }
                            }
                            lock (_sync) _subscriptions.Add(serviceName);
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

        private bool IsSubscribed(string serviceName)
        {
            lock (_sync) return !_disposed && _subscriptions.Contains(serviceName);
        }

        private bool HasActiveWatch(string serviceName)
        {
            lock (_sync) return _watches.ContainsKey(serviceName);
        }

        private async Task WatchAsync(string serviceName, string rangeBody, long revision, Func<ProviderRegistryChange, Task> onChanged, CancellationTokenSource lifetime)
        {
            bool recover = true;
            try
            {
                using (JsonDocument range = JsonDocument.Parse(rangeBody))
                using (var request = new HttpRequestMessage(HttpMethod.Post, "v3/watch"))
                {
                    string body = JsonSerializer.Serialize(new { create_request = new { key = range.RootElement.GetProperty("key").GetString(), range_end = range.RootElement.GetProperty("range_end").GetString(), start_revision = (revision + 1).ToString() } });
                    request.Content = new StringContent(body, Encoding.UTF8, "application/json");
                    using (var connectTimeout = CancellationTokenSource.CreateLinkedTokenSource(lifetime.Token))
                    {
                        connectTimeout.CancelAfter(WatchConnectTimeout);
                        using (var response = await _client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, connectTimeout.Token).ConfigureAwait(false))
                        {
                            if (!response.IsSuccessStatusCode)
                            {
                                recover = IsTransient(response.StatusCode);
                                throw new HttpRequestException("etcd watch returned HTTP " + (int)response.StatusCode);
                            }
                            using (lifetime.Token.Register(() => response.Dispose()))
                            using (var stream = await response.Content.ReadAsStreamAsync().ConfigureAwait(false))
                            using (var reader = new StreamReader(stream))
                            {
                                while (!lifetime.IsCancellationRequested)
                                {
                                    string line = await ReadLineWithTimeoutAsync(reader, response, lifetime.Token).ConfigureAwait(false);
                                    if (line == null) break;
                                    using (JsonDocument message = JsonDocument.Parse(line))
                                    {
                                        JsonElement document = message.RootElement;
                                        if (document.TryGetProperty("error", out _))
                                        {
                                            recover = false;
                                            break;
                                        }
                                        if (!document.TryGetProperty("result", out JsonElement result)) throw new FormatException("Invalid etcd watch response.");
                                        if (result.TryGetProperty("error", out JsonElement error))
                                        {
                                            recover = !IsPermissionError(result, error);
                                            break;
                                        }
                                        if (result.TryGetProperty("canceled", out JsonElement canceled) && canceled.ValueKind == JsonValueKind.True)
                                        {
                                            recover = !IsPermissionError(result, result);
                                            break;
                                        }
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
            }
            catch (Exception error)
            {
                if (!lifetime.IsCancellationRequested)
                    MyLogger.LogWarning($"[EtcdProviderWatch] {serviceName}: {error.Message}");
            }
            finally
            {
                RetireWatch(serviceName, lifetime);
                while (recover && IsSubscribed(serviceName) && !HasActiveWatch(serviceName))
                {
                    try
                    {
                        await Task.Delay(WatchRecoveryDelay, lifetime.Token).ConfigureAwait(false);
                        await onChanged(new ProviderRegistryChange(serviceName)).ConfigureAwait(false);
                    }
                    catch (Exception error) { if (!lifetime.IsCancellationRequested) MyLogger.LogWarning($"[EtcdProviderWatch] refresh failed: {error.Message}"); }
                }
                lifetime.Dispose();
            }
        }

        public void ReleaseService(string serviceName)
        {
            CancellationTokenSource watch;
            lock (_sync)
            {
                _subscriptions.Remove(serviceName);
                if (!_watches.TryGetValue(serviceName, out watch)) return;
                _watches.Remove(serviceName);
            }
            watch.Cancel();
        }

        public void Dispose()
        {
            CancellationTokenSource[] watches;
            lock (_sync)
            {
                if (_disposed) return;
                _disposed = true;
                watches = new List<CancellationTokenSource>(_watches.Values).ToArray();
                _watches.Clear();
                _subscriptions.Clear();
            }
            _lifetime.Cancel();
            foreach (CancellationTokenSource watch in watches) watch.Cancel();
            _client.Dispose();
        }

        private async Task<string> ReadLineWithTimeoutAsync(StreamReader reader, HttpResponseMessage response, CancellationToken cancellationToken)
        {
            Task<string> read = reader.ReadLineAsync();
            using var timeoutSource = new CancellationTokenSource();
            timeoutSource.CancelAfter(_watchIdleTimeout);
            Task timeout = Task.Delay(Timeout.InfiniteTimeSpan, timeoutSource.Token);
            Task canceled = Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
            Task completed = await Task.WhenAny(read, timeout, canceled).ConfigureAwait(false);
            if (completed == read) return await read.ConfigureAwait(false);
            response.Dispose();
            try { await read.ConfigureAwait(false); }
            catch { }
            cancellationToken.ThrowIfCancellationRequested();
            throw new TimeoutException("etcd watch was idle for too long.");
        }

        private static bool IsTransient(HttpStatusCode status) =>
            (int)status >= 500 || status == HttpStatusCode.RequestTimeout || status == (HttpStatusCode)429;

        private static bool IsPermissionError(JsonElement result, JsonElement error)
        {
            if (result.TryGetProperty("grpc_code", out JsonElement code)
                && int.TryParse(code.ToString(), out int grpcCode)
                && (grpcCode == 7 || grpcCode == 16))
                return true;
            string text = error.ToString();
            return text.IndexOf("permission", StringComparison.OrdinalIgnoreCase) >= 0
                || text.IndexOf("unauthorized", StringComparison.OrdinalIgnoreCase) >= 0;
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
