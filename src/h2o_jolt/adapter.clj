(ns h2o-jolt.adapter
  "A Ring adapter for jolt over the h2o HTTP server: HTTP/1.1 and HTTP/2
  (cleartext prior-knowledge, or negotiated with ALPN over TLS).

  h2o's event loops run on their own threads in C and do all of the protocol
  work. Each request is handed to a pool of jolt worker threads that run the
  synchronous Ring handler and pass the response back.

      (require '[h2o-jolt.adapter :as h2o])
      (def server (h2o/run-server (fn [req] {:status 200 :body \"hi\"}) {:port 3000}))
      ;; ... later ...
      (h2o/stop-server server)"
  (:require [clojure.core.async :as async]
            [clojure.string :as str]
            [jolt.ffi :as ffi]
            [ring.core.protocols :as rp]
            [h2o-jolt.ffi :as h]))

;; --- options --------------------------------------------------------------------

(def ^:private defaults
  {:port                  3000
   :host                  "127.0.0.1"
   :io-threads            1
   :max-request-bytes     1048576
   :keep-alive-timeout-ms 30000
   :read-timeout-ms       60000
   :drain-timeout-ms      5000
   :reuse-port            false})

(defn- cores [] (.availableProcessors (Runtime/getRuntime)))

(defn- invalid! [k given expected]
  (throw (ex-info (str "invalid " k ": " (pr-str given) ", expected " expected)
                  {:key k :given given :expected expected})))

(defn- validate! [opts]
  (let [{:keys [port host io-threads worker-threads max-request-bytes keep-alive-timeout-ms
                read-timeout-ms on-failure tls server-header]} opts]
    (when-not (and (int? port) (<= 0 port 65535))
      (invalid! :port port "an integer in 0..65535"))
    (when-not (string? host)
      (invalid! :host host "a string"))
    (doseq [[k v] [[:io-threads io-threads] [:worker-threads worker-threads]]]
      (when-not (and (int? v) (pos? v))
        (invalid! k v "a positive integer")))
    (doseq [[k v] [[:max-request-bytes max-request-bytes]
                   [:keep-alive-timeout-ms keep-alive-timeout-ms]
                   [:read-timeout-ms read-timeout-ms]]]
      (when-not (and (int? v) (pos? v))
        (invalid! k v "a positive integer")))
    (when (and (some? on-failure) (not (fn? on-failure)))
      (invalid! :on-failure on-failure "a fn of (request throwable)"))
    (when (and (some? server-header) (not (string? server-header)))
      (invalid! :server-header server-header "a string"))
    (when (some? tls)
      (when-not (and (map? tls) (string? (:cert-file tls)) (string? (:key-file tls)))
        (invalid! :tls tls "{:cert-file \"cert.pem\" :key-file \"key.pem\"}")))
    opts))

;; --- request ----------------------------------------------------------------------

(defn- protocol-name [version]
  (case (int version)
    0x100 "HTTP/1.0"
    0x101 "HTTP/1.1"
    0x200 "HTTP/2"
    0x300 "HTTP/3"
    (str "HTTP/" (bit-shift-right version 8) "." (bit-and version 0xff))))

(defn- host-name
  "The host part of an authority: the port is stripped, and an IPv6 literal
  keeps its brackets off."
  [^String authority]
  (cond
    (str/blank? authority) nil
    (str/starts-with? authority "[")
    (let [i (str/index-of authority "]")]
      (if i (subs authority 1 i) authority))
    :else
    (let [i (str/index-of authority ":")]
      (if i (subs authority 0 i) authority))))

(defn- read-headers
  "Request headers as Ring wants them: lowercase names, repeated fields joined
  into one value (cookies with \"; \", everything else with \", \")."
  [job]
  (let [n (h/req-header-count job)]
    (loop [i 0 m (transient {})]
      (if (< i n)
        (let [k (h/req-header-name job i)
              v (h/req-header-value job i)
              prev (get m k)]
          (recur (inc i)
                 (assoc! m k (cond
                               (nil? prev) v
                               (= "cookie" k) (str prev "; " v)
                               :else (str prev ", " v)))))
        (persistent! m)))))

(defn- read-body [job]
  (when (pos? (h/req-has-body job))
    (let [n (h/req-body-len job)]
      (java.io.ByteArrayInputStream.
       (if (pos? n) (ffi/read-array (h/req-body job) n) (byte-array 0))))))

(defn- normalize-uri
  "Collapse // and resolve . and .. without escaping the root. A router drops
  empty segments, so //admin/x routes like /admin/x, while a guard such as
  (str/starts-with? uri \"/admin\") compares the raw string and would not
  match; normalizing here closes that gap. Percent-decoding is left to
  middleware, as Ring expects."
  [^String uri]
  (if (or (str/includes? uri "/.") (str/includes? uri "//"))
    (let [segs (reduce (fn [acc s]
                         (case s
                           ("" ".") acc
                           ".." (if (seq acc) (pop acc) acc)
                           (conj acc s)))
                       [] (str/split uri #"/"))
          trailing? (or (str/ends-with? uri "/") (str/ends-with? uri "/.") (str/ends-with? uri "/.."))]
      (str "/" (str/join "/" segs) (when (and trailing? (seq segs)) "/")))
    uri))

(defn- build-request [job]
  (let [path      (h/req-path job)
        authority (h/req-authority job)
        headers   (read-headers job)
        ;; HTTP/2 carries the host in :authority, and Ring code reads "host"
        headers   (if (and (not (contains? headers "host")) (not (str/blank? authority)))
                    (assoc headers "host" authority)
                    headers)]
    {:server-port    (h/req-server-port job)
     :server-name    (or (host-name authority) "localhost")
     :remote-addr    (h/req-remote-addr job)
     :uri            (normalize-uri path)
     :h2o-jolt/raw-uri path
     :query-string   (h/req-query job)
     :scheme         (keyword (h/req-scheme job))
     :request-method (keyword (str/lower-case (h/req-method job)))
     :protocol       (protocol-name (h/req-version job))
     :headers        headers
     :body           (read-body job)}))

;; --- response: native buffers ------------------------------------------------------

(def ^:private chunk-size 65536)

(defmacro ^:private with-bytes
  "Bind p to native memory holding the bytes of arr for the body."
  [[p arr] & body]
  `(let [^bytes a# ~arr
         n# (alength a#)
         ~p (ffi/alloc (max 1 n#))]
     (try
       (when (pos? n#) (ffi/write-array ~p a#))
       ~@body
       (finally (ffi/free ~p)))))

(defn- unsafe-text? [^String s]
  (or (str/index-of s "\r") (str/index-of s "\n") (str/index-of s (str (char 0)))))

(defn- header-name [k]
  (str/lower-case (if (keyword? k) (name k) (str k))))

(defn- header-bytes
  "Response headers as name\\0value\\0..., names lowercased. A seq value is
  written as one field per element. Names or values carrying CR, LF or NUL are
  dropped rather than written, so echoing user input into a header cannot
  inject headers of its own."
  ^bytes [headers]
  (let [out (java.io.ByteArrayOutputStream.)]
    (doseq [[k v] headers
            v (if (sequential? v) v [v])
            :when (some? v)
            :let [n (header-name k) v (str v)]
            :when (and (seq n) (not (unsafe-text? n)) (not (unsafe-text? v)))]
      (let [nb (.getBytes ^String n "UTF-8")
            vb (.getBytes ^String v "UTF-8")]
        (.write out nb 0 (alength nb))
        (.write out 0)
        (.write out vb 0 (alength vb))
        (.write out 0)))
    (.toByteArray out)))

(defn- respond-bytes! [job status headers ^bytes body]
  (let [hb (header-bytes headers)]
    (with-bytes [hp hb]
      (with-bytes [bp body]
        (h/respond job status hp (alength hb) bp (alength body))))))

(defn- start-stream! [job status headers content-length]
  (let [hb (header-bytes headers)]
    (with-bytes [hp hb]
      (h/stream-start job status hp (alength hb) (if content-length content-length -1)))))

(defn- write-chunk!
  "Copy arr[off, off+len) out through the worker's staging buffer. False once
  the client has gone."
  [job buf ^bytes arr off len]
  (loop [off off left len]
    (if (pos? left)
      (let [n (min left chunk-size)]
        (ffi/write-array buf :byte arr 0 off n)
        (if (zero? (h/stream-write job buf n))
          (recur (+ off n) (- left n))
          false))
      true)))

(defn- write-bytes! [job buf ^bytes arr]
  (write-chunk! job buf arr 0 (alength arr)))

;; --- response: body types ---------------------------------------------------------

(defn- utf8 ^bytes [^String s] (.getBytes s "UTF-8"))

(defn- seq-bytes
  "A seq or vector body: each element's octets in turn."
  ^bytes [xs]
  (let [out (java.io.ByteArrayOutputStream.)]
    (doseq [x xs]
      (let [^bytes b (cond (bytes? x) x
                           (nil? x) (byte-array 0)
                           :else (utf8 (str x)))]
        (.write out b 0 (alength b))))
    (.toByteArray out)))

(defn- read-up-to
  "Read until n bytes or EOF. [bytes eof?]"
  [^java.io.InputStream in n]
  (let [buf (byte-array n)]
    (loop [off 0]
      (if (< off n)
        (let [r (.read in buf off (- n off))]
          (if (neg? r)
            [(java.util.Arrays/copyOfRange buf 0 off) true]
            (recur (+ off r))))
        [buf false]))))

(defn- pump-stream!
  "Copy an InputStream to the response. False once the client has gone."
  [job buf ^java.io.InputStream in]
  (let [arr (byte-array chunk-size)]
    (loop []
      (let [r (.read in arr 0 chunk-size)]
        (cond
          (neg? r) true
          (zero? r) (recur)
          (write-chunk! job buf arr 0 r) (recur)
          :else false)))))

(defn- chunk->bytes ^bytes [v]
  (cond
    (bytes? v) v
    (string? v) (utf8 v)
    :else (throw (ex-info (str "channel body values must be strings or byte arrays, got " (type v))
                          {:type :h2o-jolt/bad-chunk :value v}))))

(defn- pump-channel!
  "Copy a channel's values to the response until it closes. When the client
  goes away the channel is closed, so a producer's next put returns false.
  False once the client has gone."
  [job buf ch]
  (loop []
    (let [[v port] (async/alts!! [ch (async/timeout 1000)])]
      (cond
        (not= port ch) (if (pos? (h/job-cancelled job))
                         (do (async/close! ch) false)
                         (recur))
        (nil? v) true
        (write-bytes! job buf (chunk->bytes v)) (recur)
        :else (do (async/close! ch) false)))))

(defn- body-stream
  "An OutputStream for StreamableResponseBody. Writes collect in a window; a
  body that closes without flushing goes out in one response with
  Content-Length, while a flush or a full window commits to a streamed
  response so the body reaches the client as it is written. `state` is
  :pending (nothing sent), :streaming, :closed or :gone; `ended` is set once
  the job is released."
  [job buf status headers state ended]
  (let [win (java.io.ByteArrayOutputStream. 8192)
        drain! (fn []
                 (when (identical? :pending @state)
                   (start-stream! job status headers nil)
                   (vreset! state :streaming))
                 (let [bs (.toByteArray win)]
                   (.reset win)
                   (when-not (write-bytes! job buf bs)
                     (vreset! state :gone)
                     (throw (java.io.IOException. "client went away")))))
        check! (fn []
                 (case @state
                   :gone (throw (java.io.IOException. "client went away"))
                   :closed (throw (java.io.IOException. "response body is closed"))
                   nil))]
    (proxy [java.io.OutputStream] []
      (write
        ([b]
         (check!)
         ;; jolt hands write(byte[]) to this arity, as well as write(int)
         (if (bytes? b)
           (.write win ^bytes b 0 (alength ^bytes b))
           (.write win (int b)))
         (when (>= (.size win) chunk-size) (drain!)))
        ([bs off len]
         (check!)
         (.write win ^bytes bs (int off) (int len))
         (when (>= (.size win) chunk-size) (drain!))))
      (flush []
        (check!)
        (drain!))
      (close []
        (case @state
          :pending (do (respond-bytes! job status headers (.toByteArray win))
                       (vreset! state :closed)
                       (vreset! ended true))
          :streaming (do (drain!)
                         (h/stream-end job 0)
                         (vreset! state :closed)
                         (vreset! ended true))
          nil)))))

(defn- status-forbids-body? [status]
  (or (<= 100 status 199) (= 204 status) (= 304 status)))

(defn- streamable? [b]
  (and (some? b)
       (not (string? b)) (not (bytes? b)) (not (seq? b)) (not (vector? b))
       (satisfies? rp/StreamableResponseBody b)))

(defn- send-response!
  "Write resp for job. `ended` is a volatile the caller reads to know whether
  the job was released; a streamed body that fails partway is cut off rather
  than completed, and the throwable is rethrown for :on-failure to observe."
  [job buf req resp ended]
  (let [status  (or (:status resp) 200)
        headers (:headers resp)
        b       (:body resp)
        ch      (when (async/chan? b) b)
        stream! (fn [content-length pump]
                  (start-stream! job status headers content-length)
                  (let [ok? (try (pump)
                                 (catch Throwable t
                                   (h/stream-end job 1)
                                   (vreset! ended true)
                                   (throw t)))]
                    (h/stream-end job (if ok? 0 1))
                    (vreset! ended true)))]
    (cond
      (or (status-forbids-body? status) (= :head (:request-method req)))
      (do (when ch (async/close! ch))
          (when (instance? java.io.Closeable b)
            (try (.close ^java.io.Closeable b) (catch Throwable _)))
          ;; h2o writes the head of a HEAD response itself; the length a GET
          ;; would carry is only known for bodies already in memory
          (respond-bytes! job status headers
                          (cond (string? b) (utf8 b)
                                (bytes? b) b
                                :else (byte-array 0)))
          (vreset! ended true))

      (nil? b) (do (respond-bytes! job status headers (byte-array 0)) (vreset! ended true))
      (string? b) (do (respond-bytes! job status headers (utf8 b)) (vreset! ended true))
      (bytes? b) (do (respond-bytes! job status headers b) (vreset! ended true))
      (or (seq? b) (vector? b)) (do (respond-bytes! job status headers (seq-bytes b)) (vreset! ended true))

      ch (stream! nil #(pump-channel! job buf ch))

      (instance? java.io.File b)
      (let [^java.io.File f b]
        (with-open [in (java.io.FileInputStream. f)]
          (stream! (.length f) #(pump-stream! job buf in))))

      (instance? java.io.InputStream b)
      (with-open [^java.io.InputStream in b]
        (let [[prefix eof?] (read-up-to in chunk-size)]
          (if eof?
            (do (respond-bytes! job status headers prefix) (vreset! ended true))
            (stream! nil #(and (write-bytes! job buf prefix) (pump-stream! job buf in))))))

      (streamable? b)
      (let [state (volatile! :pending)
            ^java.io.OutputStream os (body-stream job buf status headers state ended)]
        (try
          (rp/write-body-to-stream b resp os)
          ;; Ring: the adapter closes the stream once the value is written
          (.close os)
          (catch Throwable t
            (when (and (not @ended) (not (identical? :pending @state)))
              (h/stream-end job 1)
              (vreset! ended true))
            ;; the peer leaving stops the writer; there is nothing to report
            (when-not (identical? :gone @state) (throw t)))))

      :else (do (respond-bytes! job status headers (utf8 (str b))) (vreset! ended true)))))

;; --- serving -----------------------------------------------------------------------

(def ^:private plain-500
  {:status 500 :headers {"content-type" "text/plain; charset=utf-8"} :body "Internal Server Error"})

(defn- log-fault! [stats where t]
  (let [n (swap! (:faults stats) inc)]
    (reset! (:last-fault stats) {:kind where :error t :at (System/currentTimeMillis)})
    (when (<= n 20)
      (binding [*out* *err*]
        (println "h2o-jolt:" (name where) "fault:" (or (ex-message t) (str t)))))))

(defn- failure-response [on-failure req t]
  (or (when on-failure
        (try
          (let [r (on-failure req t)]
            (when (and (map? r) (:status r)) r))
          (catch Throwable _ nil)))
      plain-500))

(defn- serve!
  "Run one job through the handler and answer it. Never throws, and always
  releases the job."
  [{:keys [handler on-failure stats]} buf job]
  (let [ended (volatile! false)
        req   (volatile! nil)]
    (try
      (vreset! req (build-request job))
      (let [resp (try
                   (let [r (@handler @req)]
                     (if (nil? r)
                       (throw (ex-info "handler returned nil" {:type :h2o-jolt/nil-response}))
                       r))
                   (catch Throwable t
                     (failure-response on-failure @req t)))]
        (try
          (send-response! job buf @req resp ended)
          (catch Throwable t
            ;; nothing sent yet: the failure can still be answered properly
            (if @ended
              (when on-failure (try (on-failure @req t) (catch Throwable _ nil)))
              (send-response! job buf @req (failure-response on-failure @req t) ended)))))
      (catch Throwable t
        (log-fault! stats :serve t))
      (finally
        (when-not @ended
          (try (respond-bytes! job 500 (:headers plain-500) (utf8 (:body plain-500)))
               (catch Throwable t (log-fault! stats :serve t))))))))

(defn- worker-loop [srv state]
  (let [buf (ffi/alloc chunk-size)]
    (try
      (loop []
        (let [job (h/next-job srv 250)]
          (if (zero? job)
            (when (zero? (h/server-closed srv)) (recur))
            (do (serve! state buf job)
                (recur)))))
      (catch Throwable t
        (log-fault! (:stats state) :worker t))
      (finally (ffi/free buf)))))

;; --- public API ----------------------------------------------------------------------

(defn run-server
  "Start serving handler, a synchronous Ring handler, and return a server
  handle for stop-server, server-stats and swap-handler!. See the README for
  options; the common ones are :port (3000, 0 for any free port; the handle's
  :port says which), :host (\"127.0.0.1\"), :worker-threads (core count),
  :io-threads (1), :tls {:cert-file :key-file} and :on-failure."
  [handler opts]
  (let [opts (validate! (merge defaults {:worker-threads (cores)} opts))
        {:keys [port host io-threads worker-threads max-request-bytes keep-alive-timeout-ms
                read-timeout-ms reuse-port tls server-header on-failure]} opts
        srv (ffi/with-alloc [err 512]
              (ffi/write err :uint8 0)
              (let [p (h/server-start host port io-threads max-request-bytes keep-alive-timeout-ms
                                      read-timeout-ms (if reuse-port 1 0)
                                      (or (:cert-file tls) "") (or (:key-file tls) "")
                                      (or server-header "") err 512)]
                (when (zero? p)
                  (let [msg (ffi/ptr->string err)]
                    (throw (ex-info (if (str/starts-with? msg "EADDRINUSE: ")
                                      (str (subs msg 12) "; stop it or pass a different :port")
                                      msg)
                                    (cond-> {:host host :port port}
                                      (str/starts-with? msg "EADDRINUSE") (assoc :errno-name "EADDRINUSE"))))))
                p))
        stats {:faults (atom 0) :last-fault (atom nil)}
        state {:handler    (atom handler)
               :on-failure on-failure
               :stats      stats}
        workers (vec (for [_ (range worker-threads)]
                       (future (worker-loop srv state))))]
    {::server   srv
     ::state    state
     ::workers  workers
     ::stopped  (atom false)
     ::started  (System/currentTimeMillis)
     ::drain-ms (:drain-timeout-ms opts)
     :port      (h/server-port srv)
     :host      host
     :scheme    (if tls :https :http)}))

(defn stop-server
  "Stop accepting, let in-flight requests finish (bounded by :drain-timeout-ms,
  default 5000), close every connection and wait for the workers. Returns
  :stopped, or :incomplete when connections were still open at the deadline.
  Calling it again returns :stopped."
  ([server] (stop-server server {}))
  ([server {:keys [drain-timeout-ms]}]
   (if (compare-and-set! (::stopped server) false true)
     (let [srv (::server server)
           workers (::workers server)
           leftover (h/server-stop srv (or drain-timeout-ms (::drain-ms server)))
           ;; idle workers leave hj_next at once; one still inside a handler
           ;; is not waited for past this, and the server's memory is freed
           ;; only after the last worker has left it
           done? (fn [] (every? realized? workers))
           deadline (+ (System/currentTimeMillis) 250)]
       (while (and (not (done?)) (< (System/currentTimeMillis) deadline))
         (Thread/sleep 5))
       (if (done?)
         (h/server-free srv)
         (future (doseq [w workers] @w) (h/server-free srv)))
       (if (and (zero? leftover) (done?)) :stopped :incomplete))
     :stopped)))

(defn server-stats
  "{:connections :active :requests :uptime-ms :faults :last-fault}. :active
  counts requests handed to the workers and not yet answered."
  [server]
  (let [srv (::server server)
        stats (:stats (::state server))]
    (if @(::stopped server)
      {:connections 0 :active 0 :requests nil :uptime-ms 0
       :faults @(:faults stats) :last-fault @(:last-fault stats) :stopped true}
      {:connections (h/server-connections srv)
       :active      (h/server-inflight srv)
       :requests    (h/server-requests srv)
       :uptime-ms   (- (System/currentTimeMillis) (::started server))
       :faults      @(:faults stats)
       :last-fault  @(:last-fault stats)})))

(defn swap-handler!
  "Point a running server at a new handler; takes effect on the next request."
  [server handler]
  (reset! (:handler (::state server)) handler)
  server)
