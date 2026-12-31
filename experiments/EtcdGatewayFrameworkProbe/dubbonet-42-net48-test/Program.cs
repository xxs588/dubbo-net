using System;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.RegularExpressions;
using System.Net.Http;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using System.Text.Json;
using System.Collections.Generic;
class Program {
 static async Task Main() {
  await Check(false); await Check(true); Console.WriteLine("PASS stream event and cancellation");
  if (!string.IsNullOrEmpty(Environment.GetEnvironmentVariable("ETCD_ENDPOINT"))) await CheckRealEtcd();
 }
 static async Task Check(bool cancel) {
  var listener=new TcpListener(IPAddress.Loopback,0); listener.Start();
  var release=new TaskCompletionSource<bool>();
  var endpoint=(IPEndPoint)listener.LocalEndpoint;
  var server=Task.Run(async ()=> {
   using(var sock=await listener.AcceptTcpClientAsync()) using(var stream=sock.GetStream()) {
    var buf=new byte[8192]; var request="";
    while(!request.Contains("\r\n\r\n")) { int n=await stream.ReadAsync(buf,0,buf.Length); if(n==0) throw new Exception("client closed before headers"); request+=Encoding.ASCII.GetString(buf,0,n); }
    string response="HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: keep-alive\r\n\r\n" + Chunk("{\"result\":{\"created\":true}}\n");
    byte[] first=Encoding.UTF8.GetBytes(response); await stream.WriteAsync(first,0,first.Length); await stream.FlushAsync();
    if(cancel) await release.Task;
    else {byte[] data=Encoding.UTF8.GetBytes(Chunk("{\"result\":{\"events\":[{}]}}\n")+"0\r\n\r\n"); await stream.WriteAsync(data,0,data.Length);await stream.FlushAsync(); await Task.Delay(100);}
   }
  });
  try {
   using(var probe=new GatewayProbe()) using(var cts=new CancellationTokenSource()) {
    var ready=new TaskCompletionSource<bool>();
    Task<string> read=probe.SecondLineAsync(new Uri("http://127.0.0.1:"+endpoint.Port+"/v3/watch"),"{}",()=>ready.TrySetResult(true),cts.Token);
    await Bounded(ready.Task);
    if(cancel) { cts.Cancel(); try {var result=await Bounded(read); if(result != null) throw new Exception("Unexpected response after cancellation"); Console.WriteLine("Canceled blocked read: EOF");} catch(Exception ex) {if(ex.Message=="Unexpected response after cancellation" || ex is TimeoutException) throw; Console.WriteLine("Canceled blocked read: "+ex.GetType().Name);} }
    else { string line=await Bounded(read); if(line==null || !line.Contains("events")) throw new Exception("Missing event"); }
   }
  } finally {release.TrySetResult(true); listener.Stop();}
  await Bounded(server);
 }
 static async Task<T> Bounded<T>(Task<T> task) {if(await Task.WhenAny(task,Task.Delay(5000)) != task) throw new TimeoutException();return await task;}
 static async Task Bounded(Task task) {if(await Task.WhenAny(task,Task.Delay(5000)) != task) throw new TimeoutException();await task;}
 static string Chunk(string value) {var bytes=Encoding.UTF8.GetBytes(value);return bytes.Length.ToString("X")+"\r\n"+value+"\r\n";}

 static async Task CheckRealEtcd() {
  var endpoint=Environment.GetEnvironmentVariable("ETCD_ENDPOINT").TrimEnd('/');
  using(var client=new HttpClient(new HttpClientHandler { UseProxy=false }) { Timeout=Timeout.InfiniteTimeSpan }) {
   var prefix="/dubbonet-42/"+Guid.NewGuid().ToString("N")+"/";
   var key=prefix+"provider-a"; var second=prefix+"provider-b";
   await Put(client,endpoint,key,"dubbo://127.0.0.1:20880/Echo");
   var revision=await RangeRevision(client,endpoint,key);
   await WatchEvent(client,endpoint, key, revision+1, async ()=>await Put(client,endpoint,key,"tri://127.0.0.1:50051/Echo"), "PUT");
   var current=await RangeRevision(client,endpoint,key);
   await WatchEvent(client,endpoint, key, current+1, async ()=>await Delete(client,endpoint,key), "DELETE");
   await Put(client,endpoint,second,"dubbo://127.0.0.1:20881/Echo");
   var snapshot=await RangeRevision(client,endpoint,prefix);
   if (snapshot <= revision) throw new Exception("Range revision did not advance");
   Console.WriteLine("PASS real etcd gateway PUT, range, watch PUT/DELETE, revision");
   await CheckPrefixSnapshotAndWatch(client,endpoint,prefix);
  }
 }
 static async Task CheckPrefixSnapshotAndWatch(HttpClient c,string endpoint,string prefix) {
  var first=prefix+"snapshot-a"; var second=prefix+"snapshot-b"; var later=prefix+"after-snapshot";
  var outside=prefix.TrimEnd('/')+"-outside";
  await Put(c,endpoint,first,"first"); await Put(c,endpoint,second,"second"); await Put(c,endpoint,outside,"outside");
  var body="{\"key\":\""+B64(prefix)+"\",\"range_end\":\""+PrefixEnd(prefix)+"\"}";
  long revision;
  using(var response=await c.PostAsync(endpoint+"/v3/kv/range",new StringContent(body,Encoding.UTF8,"application/json"))) {
   response.EnsureSuccessStatusCode();
   using(var json=JsonDocument.Parse(await response.Content.ReadAsStringAsync())) {
    revision=long.Parse(json.RootElement.GetProperty("header").GetProperty("revision").GetString());
    var values=new Dictionary<string,string>();
    foreach(var kv in json.RootElement.GetProperty("kvs").EnumerateArray())
     values.Add(FromB64(kv.GetProperty("key").GetString()),FromB64(kv.GetProperty("value").GetString()));
    if (!values.TryGetValue(first,out var a) || a!="first" || !values.TryGetValue(second,out var b) || b!="second" || values.ContainsKey(outside) || values.ContainsKey(later))
     throw new Exception("prefix snapshot contents were incorrect");
   }
  }
  // This write occurs in the gap between the snapshot and starting the watch.
  await Put(c,endpoint,later,"gap-write");
  body="{\"create_request\":{\"key\":\""+B64(prefix)+"\",\"range_end\":\""+PrefixEnd(prefix)+"\",\"start_revision\":"+(revision+1)+"}}";
  using(var timeout=new CancellationTokenSource(TimeSpan.FromSeconds(20))) using(var request=new HttpRequestMessage(HttpMethod.Post,endpoint+"/v3/watch")) {
   request.Content=new StringContent(body,Encoding.UTF8,"application/json");
   using(var response=await c.SendAsync(request,HttpCompletionOption.ResponseHeadersRead,timeout.Token)) using(timeout.Token.Register(()=>response.Dispose())) {
    response.EnsureSuccessStatusCode();
    using(var stream=await response.Content.ReadAsStreamAsync()) using(var reader=new StreamReader(stream)) {
     for(var i=0;i<20;i++) {
      var line=await ReadLineBounded(reader,"prefix event"); if(line==null) break;
      using(var json=JsonDocument.Parse(line)) {
       var result=json.RootElement.GetProperty("result");
       if (!result.TryGetProperty("events",out var events)) continue;
       foreach(var evt in events.EnumerateArray()) {
        var kv=evt.GetProperty("kv");
        if (FromB64(kv.GetProperty("key").GetString())==later && FromB64(kv.GetProperty("value").GetString())=="gap-write" && (!evt.TryGetProperty("type",out var kind) || kind.GetString()=="PUT")) {
         Console.WriteLine("PASS real etcd prefix snapshot and revision gap watch"); return;
        }
       }
      }
     }
     throw new Exception("prefix watch missed write between snapshot and subscription");
    }
   }
  }
 }
 static string FromB64(string value) {return Encoding.UTF8.GetString(Convert.FromBase64String(value));}
 static string PrefixEnd(string prefix) {var bytes=Encoding.UTF8.GetBytes(prefix); for(var i=bytes.Length-1;i>=0;i--) if(bytes[i]<255) {bytes[i]++; Array.Resize(ref bytes,i+1); return Convert.ToBase64String(bytes);} return Convert.ToBase64String(new byte[]{0});}
 static async Task Put(HttpClient c,string endpoint,string key,string value) {
  var body="{\"key\":\""+B64(key)+"\",\"value\":\""+B64(value)+"\"}";
  using(var r=await c.PostAsync(endpoint+"/v3/kv/put",new StringContent(body,Encoding.UTF8,"application/json"))) {r.EnsureSuccessStatusCode();}
 }
 static async Task Delete(HttpClient c,string endpoint,string key) {
  var body="{\"key\":\""+B64(key)+"\"}";
  using(var r=await c.PostAsync(endpoint+"/v3/kv/deleterange",new StringContent(body,Encoding.UTF8,"application/json"))) {r.EnsureSuccessStatusCode();}
 }
 static async Task<long> RangeRevision(HttpClient c,string endpoint,string key) {
  var body="{\"key\":\""+B64(key)+"\"}";
  using(var r=await c.PostAsync(endpoint+"/v3/kv/range",new StringContent(body,Encoding.UTF8,"application/json"))) {
   r.EnsureSuccessStatusCode(); return Revision(await r.Content.ReadAsStringAsync());
  }
 }
 static async Task WatchEvent(HttpClient c,string endpoint,string key,long start,Func<Task> action,string type) {
  var body="{\"create_request\":{\"key\":\""+B64(key)+"\",\"start_revision\":"+start+"}}";
  using(var timeout=new CancellationTokenSource(TimeSpan.FromSeconds(20))) using(var request=new HttpRequestMessage(HttpMethod.Post,endpoint+"/v3/watch")) {
   request.Content=new StringContent(body,Encoding.UTF8,"application/json");
   using(var response=await c.SendAsync(request,HttpCompletionOption.ResponseHeadersRead,timeout.Token)) {
   using(var registration=timeout.Token.Register(()=>response.Dispose())) {
   response.EnsureSuccessStatusCode();
   using(var stream=await response.Content.ReadAsStreamAsync()) using(var reader=new StreamReader(stream)) {
    var created=await ReadLineBounded(reader,"created"); Console.WriteLine("REAL WATCH CREATED: "+created); if (!created.Contains("created")) throw new Exception("watch was not created: "+created);
    await action();
    for (var i=0;i<20;i++) {var line=await ReadLineBounded(reader,"event"); Console.WriteLine("REAL WATCH LINE: "+line); if(line==null) break; if(line.Contains("\"events\"") && (type=="PUT" ? !line.Contains("\"type\":\"DELETE\"") : line.Contains("\"type\":\"DELETE\""))) return;}
    throw new Exception("missing real etcd "+type+" event");
   }
  }
  }
 }
 }
 static async Task<string> ReadLineBounded(StreamReader reader,string phase) {var read=reader.ReadLineAsync(); if(await Task.WhenAny(read,Task.Delay(10000)) != read) throw new TimeoutException("real etcd watch timed out waiting for "+phase); return await read;}
 static string B64(string value) {return Convert.ToBase64String(Encoding.UTF8.GetBytes(value));}
 static long Revision(string json) {var m=Regex.Match(json, "revision[^0-9]*(\\d+)"); if(!m.Success) throw new Exception("missing revision: "+json); return long.Parse(m.Groups[1].Value);}
}
