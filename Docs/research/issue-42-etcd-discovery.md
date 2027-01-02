# Issue #42: etcd interface discovery

Status: updated 2027-01-02

## Scope

PR B implements classic interface-level Provider discovery through the existing
`IProviderRegistryAdapter` contract. It does not implement application-level
discovery, etcd Metadata, or Consumer Registration.

Provider snapshots remain owned by `ProviderDiscovery`, while callable Provider
state remains owned by `DubboServiceDriver`.

## Provider key format

Apache Dubbo's `dubbo-registry-etcd3` writes dynamic Provider records below the
following layout:

```text
/{registry-root}/{service-interface}/providers/{encoded-provider-url}
```

The implementation performs a prefix range query, accepts only a single
encoded Provider URL after the `providers/` prefix, and ignores nested keys.
Both `dubbo://` and `tri://` Provider URLs are supported when the host is an IP
address and the port is valid. This preserves the existing ZooKeeper parser
acceptance rules.

## Transport

The adapter uses the etcd v3 HTTP/JSON gateway.

```text
etcd://host:port     HTTP gateway
etcds://host:port    HTTPS gateway
```

The current configuration accepts one gateway authority without credentials,
query parameters, fragments, or proxy paths. HTTPS uses the platform's normal
certificate validation. Authentication credentials, token refresh, client
certificates, proxy paths, and multiple gateway endpoints are outside this
implementation's supported configuration.

The etcd gateway must be enabled on the server. A gateway-disabled endpoint is
an unavailable or invalid deployment and is not interpreted as an empty
Provider directory.

## Snapshot and Watch behavior

The adapter first reads a complete prefix snapshot and records the etcd
revision. A Watch is created from `revision + 1`.

Each service has at most one active Watch. A later snapshot read reuses an
active Watch, which prevents a Metadata lookup from replacing the Watch used by
business Provider discovery. This is required because not every snapshot caller
applies the returned endpoints to the business driver.

The adapter retires a Watch before dispatching an invalidation. The refresh
callback then creates the next Watch after obtaining a new snapshot. If a
refresh fails while the subscription is still in use, the adapter retries the
invalidation with a one-second delay. Releasing a service removes the desired
subscription and cancels its Watch.

The Watch implementation has the following recovery behavior:

- HTTP 5xx, 408, and 429 responses are treated as transient.
- HTTP 401, 403, 400, and 404 responses stop Watch retrying.
- Stream-level permission errors stop Watch retrying.
- Compaction, connection closure, idle timeout, and other transient stream
  failures trigger a fresh invalidation and snapshot.
- Watch connection establishment has a ten-second timeout.
- An idle Watch read is considered unavailable after sixty seconds. This also
  detects proxies that keep a connection open without forwarding data.
- Disposed and released Watches cancel their response stream and release their
  cancellation source.

## Provider URL decoding

The outer Provider key is decoded with percent-decoding rather than form
decoding. This preserves a literal `+` that was encoded as `%2B` in the
Provider URL. Dubbo's historical form encoding cannot distinguish an original
space from a literal `+` when both are written as `+`. An unescaped `&` inside a
Provider query value is also ambiguous after the outer URL encoding. The parser
rejects query segments without a key/value separator instead of silently using a
truncated group or interface value. Providers that need such values must publish
an unambiguous URL encoding.

## Metadata and Consumer Registration

An etcd registry requires an explicit ZooKeeper or Nacos Metadata center. The
etcd registry address is never reused as a Metadata center address.

Consumer Registration is disabled for an etcd registry. The existing ZooKeeper
and Nacos registration behavior remains unchanged.

The etcd Metadata record formats observed in other Dubbo implementations do not
match DubboNet's existing `FullServiceDefinition` Metadata contract. Metadata
support therefore requires a separate compatibility investigation with an
actual Java Provider record and is not included in PR B.

## Verification

The following tests are included in the repository:

- prefix snapshot and Watch creation from the next revision;
- active Watch reuse across subsequent snapshots;
- Provider key filtering for nested keys;
- Watch permission failure without an infinite retry loop;
- idle Watch invalidation;
- compaction and disconnected Watch recovery;
- HTTP range error classification;
- Provider URL parsing for `dubbo` and `tri` schemes;
- preservation of a literal plus in an encoded Provider URL;
- real Gateway snapshot, PUT, and DELETE behavior when
  `DUBBONET_TEST_ETCD_GATEWAY` is configured.

The local verification performed on 2027-01-02 passed the .NET 8 UnitTest
project and the `netstandard2.0` library build. The local machine does not have
the .NET 10 SDK, so the .NET 10 target requires CI or another SDK installation.

The real Java Provider invocation path, Java Provider crash and lease-expiry
behavior, authenticated Gateway runtime, TLS client-certificate behavior,
multi-node failover, and Windows .NET Framework runtime execution of this exact
adapter still require an environment that provides those dependencies.

## References

- Apache Dubbo etcd registry implementation
  https://github.com/apache/dubbo/blob/3.3.6/dubbo-registry/dubbo-registry-etcd3/src/main/java/org/apache/dubbo/registry/etcd/EtcdRegistry.java
- etcd v3 gRPC/JSON gateway
  https://etcd.io/docs/v3.5/dev-guide/api_grpc_gateway/
- etcd RBAC
  https://etcd.io/docs/v3.5/op-guide/authentication/rbac/
