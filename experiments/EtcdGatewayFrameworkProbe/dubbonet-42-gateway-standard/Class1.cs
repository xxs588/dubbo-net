using System;
using System.IO;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
public sealed class GatewayProbe : IDisposable
{
    // The discovery client must reach the configured endpoint directly. This
    // also keeps loopback gateway tests independent of machine proxy settings.
    private readonly HttpClient _client = new HttpClient(new HttpClientHandler { UseProxy = false }) { Timeout = Timeout.InfiniteTimeSpan };
    public async Task<string> SecondLineAsync(Uri uri, string body, Action ready, CancellationToken token)
    {
        using (var request = new HttpRequestMessage(HttpMethod.Post, uri))
        {
            request.Content = new StringContent(body);
            using (var response = await _client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, token))
            {
                response.EnsureSuccessStatusCode();
                using (var stream = await response.Content.ReadAsStreamAsync())
                using (var registration = token.Register(() => response.Dispose()))
                using (var reader = new StreamReader(stream))
                {
                    var first = await reader.ReadLineAsync();
                    if (first == null || !first.Contains("\"created\":true")) throw new InvalidOperationException("watch was not created: " + first);
                    ready();
                    return await reader.ReadLineAsync();
                }
            }
        }
    }
    public void Dispose() => _client.Dispose();
}
