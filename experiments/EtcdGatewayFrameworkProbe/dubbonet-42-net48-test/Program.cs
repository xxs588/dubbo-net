using System;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
class Program {
 static async Task Main() {
  await Check(false); await Check(true); Console.WriteLine("PASS stream event and cancellation");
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
}
