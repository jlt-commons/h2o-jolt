# h2o-jolt

A Ring adapter for [jolt](https://github.com/jolt-lang/jolt) over the
[h2o](https://github.com/h2o/h2o) HTTP server. It serves HTTP/1.1 and HTTP/2,
both cleartext (prior knowledge) and over TLS, where ALPN negotiates h2. The
user-facing API follows
[ring-chez-adapter](https://github.com/jolt-lang/ring-chez-adapter), so
switching between the two is mostly a matter of changing the require.

```clojure
(require '[h2o-jolt.adapter :as h2o])

(def server (h2o/run-server (fn [req] {:status 200 :body "hi"}) {:port 3000}))
;; ... later ...
(h2o/stop-server server)
```

## Install

Add the git dependency:

```clojure
{:deps {io.github.jlt-commons/h2o-jolt {:git/url "https://github.com/jlt-commons/h2o-jolt"
                                        :git/sha "..."}}}
```

The first run builds the native library inside the dependency's checkout (in
`~/.jolt/gitlibs`). It fetches the pinned h2o commit, builds h2o's static
`libh2o-evloop` with CMake, and links the shim against it. This happens once
and takes about half a minute; later runs load the result. The build needs:

- jolt 0.8.31 or newer
- git, CMake, a C compiler and perl
- the OpenSSL 3 headers (`libssl-dev` / `openssl-devel`; `brew install openssl@3` on macOS)

To build against an existing h2o checkout instead of fetching one, set
`H2O_HOME`. `JOLT_NATIVE_BUILD=0` turns the automatic build off, for CI that
builds ahead of time with `jolt native` in the checkout.

`jolt build` links the shim and OpenSSL into the binary statically, so the
binary runs without the shared library or OpenSSL on the host. On an Intel
Mac, point the `ssl` and `crypto` specs' `:libdir` at
`/usr/local/opt/openssl@3/lib` in your `deps.local.edn`.

## How it works

h2o's event loops run on their own pthreads inside a small C shim
(`native/h2o_jolt.c`). They accept connections, speak HTTP/1.1 and HTTP/2, and
terminate TLS. When a request is complete, the shim copies it into a job and
puts that on a queue. A pool of jolt worker threads takes jobs, runs your
synchronous Ring handler, and hands the response back. h2o's multithread queue
delivers it to the loop that owns the connection. C never calls back into
jolt, and only the loop thread touches h2o's request objects. A client that
disconnects while its handler runs cannot crash the process.

## Options

`run-server` takes an opts map:

- `:port` (default 3000). `0` asks the kernel for any free port, and the
  returned handle's `:port` says which one it picked.
- `:host` (default `"127.0.0.1"`): an IPv4 or IPv6 literal, or a hostname.
  Every address the name resolves to is bound, so `"localhost"` serves both
  `::1` and `127.0.0.1`. `"0.0.0.0"` serves every IPv4 interface.
- `:worker-threads` (default: core count): jolt threads that run the
  handler. This bounds how many requests run at once. A streamed response
  (a channel, an `InputStream`, SSE) holds its worker until it ends.
- `:io-threads` (default 1): h2o event loops. One loop handles a lot of
  plaintext traffic; add more for heavy TLS.
- `:max-request-bytes` (default 1048576): the largest request body. A larger
  one gets `413` on HTTP/1.1. On HTTP/2, h2o refuses the stream instead.
- `:keep-alive-timeout-ms` (default 30000): how long an idle connection stays
  open (h2o's HTTP/1 request timeout and HTTP/2 idle timeout).
- `:read-timeout-ms` (default 60000): the longest gap between reads while a
  request arrives.
- `:tls`: `{:cert-file "cert.pem" :key-file "key.pem"}` serves HTTPS on this
  port and offers `h2` and `http/1.1` through ALPN.
- `:on-failure`: a fn of `(request throwable)`, called when the handler throws
  or returns `nil`. If it returns a response map, that response is served.
  Otherwise the client gets a plain `500`. It is also called when a streamed
  body fails after its head has gone out. That response can no longer change,
  so it is cut off, and the client can tell it was truncated. A `nil` response
  arrives tagged `{:type :h2o-jolt/nil-response}` in `ex-data`.
- `:reuse-port` (default false): bind with `SO_REUSEPORT`.
- `:server-header`: the value of the `server` response header (h2o's own by default).
- `:drain-timeout-ms` (default 5000): the default for `stop-server`.

Options are validated before anything binds. A bad value throws with
`{:key :given :expected}` in `ex-data`. A taken port throws `port N is already
in use; ...` with `:errno-name "EADDRINUSE"`. Unknown keys are ignored.

## Requests

The request map has the Ring keys: `:server-port`, `:server-name`,
`:remote-addr`, `:uri`, `:query-string`, `:scheme`, `:request-method`,
`:protocol` (`"HTTP/1.1"`, `"HTTP/2"`, ...), `:headers` and `:body`.

- Header names are lowercase. Repeated headers are joined into one value with
  `", "`, except `cookie`, which is joined with `"; "`. HTTP/2 carries the host
  in `:authority`, so `"host"` is filled in from it when the request has no
  `Host` header.
- `:body` is a `java.io.InputStream` over the body's exact bytes, or `nil` when
  the request has none.
- `:uri` is normalized: `//` collapses and `.` and `..` resolve, without ever
  escaping the root. So a guard like `(str/starts-with? uri "/admin")` sees the
  same path a router does. The target exactly as it arrived is in
  `:h2o-jolt/raw-uri`. Percent-decoding is left to middleware, as Ring expects.

## Responses

- A `String` (encoded as UTF-8), a byte array, a seq or vector of those, or
  `nil` is sent with `Content-Length`.
- A `java.io.File` is streamed from disk with `Content-Length`.
- An `InputStream` that ends within 64 KiB is sent with `Content-Length`. A
  longer one is streamed (chunked on HTTP/1.1).
- A `core.async` channel is streamed: each value (a string or a byte array) is
  one chunk, and closing the channel ends the response. If the client
  disconnects, the channel is closed, so the producer's next put returns
  `false`.
- Anything that satisfies `ring.core.protocols/StreamableResponseBody` is
  written through `write-body-to-stream`. If the body never flushes, it goes
  out in one piece with `Content-Length`. A `flush`, or more than 64 KiB,
  switches to streaming.
- A header value that is a seq is sent as one field per element. Names or
  values that contain CR, LF or NUL are dropped, so echoing user input into a
  header cannot inject another header. The framing headers
  (`content-length`, `transfer-encoding`, `connection`) are always set by the
  server.
- `1xx`, `204` and `304` responses, and responses to `HEAD`, never carry a body.

Streamed writes are flow-controlled. A worker that writes faster than the
client reads blocks once about 1 MiB is waiting to be sent.

## Server-Sent Events

```clojure
(require '[h2o-jolt.sse :as sse]
         '[clojure.core.async :as async])

(fn [req]
  (let [events (async/chan)]
    (async/go (async/>! events {:id 1 :event "greet" :data "hello\nworld"})
              (async/>! events {:data "bye"})
              (async/close! events))
    (sse/event-response events)))
```

Each value on the channel is one event: a map (`:data`, plus optional `:id`,
`:event` and `:retry`) or a string already formatted with `sse/format-event`.
`sse/send!` puts an event from a thread and returns `false` once the client
has gone.

## Running servers

```clojure
(h2o/server-stats server)
;; {:connections 3 :active 1 :requests 48122 :uptime-ms 903111 :faults 0 :last-fault nil}

(h2o/swap-handler! server new-handler)               ; takes effect on the next request

(h2o/stop-server server)                             ; drain, then stop
(h2o/stop-server server {:drain-timeout-ms 0})       ; stop now
```

`stop-server` stops accepting, closes idle keep-alive connections (HTTP/2
clients get a GOAWAY), and lets in-flight requests finish, up to
`:drain-timeout-ms`. Connections still open at the deadline are shut down. It
returns `:stopped`, or `:incomplete` if it had to cut connections or a handler
was still running. Either way it returns in bounded time and the port can be
bound again. Calling it a second time is a no-op. `:active` in the stats
counts requests handed to workers and not yet answered. `:faults` counts the
adapter's own failures, which are also printed to stderr. Handler failures go
to `:on-failure` instead.

## Differences from ring-chez-adapter

- No WebSockets yet: `:ws-handler`, `:ws-guard`, `swap-ws-handler!` and Ring
  websocket responses are not supported.
- One concurrency model, worker threads, so there is no `:strategy`.
  Connections cost nothing while idle because h2o holds them, not a worker.
- No `:handler-timeout-ms` and no `force-stop!`. `stop-server` itself is
  bounded by `:drain-timeout-ms`.
- The raw request target is `:h2o-jolt/raw-uri` rather than `:ring-chez/raw-uri`.
  h2o handles the protocol-level parsing, framing and limits.

## Performance

On a 4-core Linux machine with a `{:status 200 :body "ok"}` handler:

| load                              | requests/s |
|-----------------------------------|-----------:|
| `ab -k -c 50`, HTTP/1.1 keep-alive |     66,000 |
| `ab -c 200`, a new connection each |     13,000 |
| `ab -k -c 20`, TLS 1.2             |     28,700 |

## Build tasks

```bash
jolt native    # fetch h2o, build libh2o-evloop, link the shim (.so/.dylib and .a)
jolt test      # build if needed, then run the tests (they drive the server with curl)
jolt clean     # remove the build output (keeps vendor/h2o)
```

## License

Copyright © 2026

Distributed under the Eclipse Public License 2.0. h2o is distributed under
the MIT license.
