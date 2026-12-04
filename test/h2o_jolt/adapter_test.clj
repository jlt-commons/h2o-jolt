(ns h2o-jolt.adapter-test
  "End-to-end tests: each one runs a server on a free port and drives it with
  curl, which speaks HTTP/1.1, h2c prior-knowledge and HTTP/2 over TLS."
  (:require [clojure.core.async :as async]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing use-fixtures]]
            [jolt.process :as p]
            [ring.core.protocols :as rp]
            [h2o-jolt.adapter :as h2o]
            [h2o-jolt.sse :as sse]))

(def ^:dynamic *server* nil)

(defn- url [path] (str (name (:scheme *server*)) "://127.0.0.1:" (:port *server*) path))

(defn- curl
  "Run curl; answers {:status :headers :body :exit}. Header names lowercased."
  [path & args]
  (let [{:keys [out exit]} (apply p/sh "curl" "-s" "-k" "-i" "--max-time" "10"
                                  (concat args [(url path)]))
        [head body] (str/split out #"\r\n\r\n" 2)
        [status-line & lines] (str/split-lines (or head ""))]
    {:exit    exit
     :status  (some->> status-line (re-find #"^HTTP/\S+ (\d+)") second parse-long)
     :proto   (some->> status-line (re-find #"^(HTTP/\S+)") second)
     :headers (reduce (fn [m l]
                        (if-let [[_ k v] (re-find #"^([^:]+):\s*(.*?)\s*$" l)]
                          (update m (str/lower-case k) #(if % (str % "\n" v) v))
                          m))
                      {} lines)
     :body    (or body "")}))

(defmacro with-server [handler opts & body]
  `(let [s# (h2o/run-server ~handler (merge {:port 0 :worker-threads 4} ~opts))]
     (try
       (binding [*server* s#] ~@body)
       (finally (h2o/stop-server s# {:drain-timeout-ms 200})))))

(def echo
  (fn [req]
    {:status 200
     :headers {"content-type" "application/edn"}
     :body (pr-str (-> req
                       (dissoc :body)
                       (assoc :body-text (some-> (:body req) slurp))))}))

(defn- read-echo [resp] (read-string (:body resp)))

;; --- requests ------------------------------------------------------------------------

(deftest request-map
  (with-server echo {}
    (let [r (read-echo (curl "/a/b?x=1&y=two" "-H" "X-Thing: 1" "-H" "X-Thing: 2"))]
      (is (= :get (:request-method r)))
      (is (= "/a/b" (:uri r)))
      (is (= "x=1&y=two" (:query-string r)))
      (is (= :http (:scheme r)))
      (is (= "HTTP/1.1" (:protocol r)))
      (is (= "127.0.0.1" (:remote-addr r)))
      (is (= "127.0.0.1" (:server-name r)))
      (is (= (:port *server*) (:server-port r)))
      (is (= "1, 2" (get-in r [:headers "x-thing"])))
      (is (nil? (:body-text r))))
    (testing ":uri is normalized, the raw target kept"
      (let [r (read-echo (curl "//x/./y/../../admin/%2e" "--path-as-is"))]
        (is (= "/admin/%2e" (:uri r)))
        (is (= "//x/./y/../../admin/%2e" (:h2o-jolt/raw-uri r))))
      (is (= "/" (:uri (read-echo (curl "/../../.." "--path-as-is"))))))
    (testing "no query string is nil"
      (is (nil? (:query-string (read-echo (curl "/p"))))))
    (testing "request body"
      (let [r (read-echo (curl "/post" "--data-binary" "héllo body"))]
        (is (= :post (:request-method r)))
        (is (= "héllo body" (:body-text r)))))
    (testing "cookies coalesce with ;"
      (let [r (read-echo (curl "/c" "--http2-prior-knowledge" "-H" "Cookie: a=1" "-H" "Cookie: b=2"))]
        (is (= "a=1; b=2" (get-in r [:headers "cookie"])))))))

(deftest http2-cleartext
  (with-server echo {}
    (let [resp (curl "/h2" "--http2-prior-knowledge")
          r (read-echo resp)]
      (is (= "HTTP/2" (:proto resp)))
      (is (= "HTTP/2" (:protocol r)))
      (is (= (str "127.0.0.1:" (:port *server*)) (get-in r [:headers "host"]))
          "host is filled in from :authority"))))

(deftest oversized-request
  (with-server echo {:max-request-bytes 1024}
    (is (= 413 (:status (curl "/" "--data-binary" (apply str (repeat 2000 "x"))))))
    (is (= 200 (:status (curl "/" "--data-binary" "small"))))))

;; --- responses -----------------------------------------------------------------------

(defrecord Lines [xs]
  rp/StreamableResponseBody
  (write-body-to-stream [_ _ out]
    (let [w (java.io.OutputStreamWriter. out "UTF-8")]
      (doseq [x xs] (.write w (str x "\n")) (.flush w)))))

(defrecord Sized [s]
  rp/StreamableResponseBody
  (write-body-to-stream [_ _ out]
    (.write ^java.io.OutputStream out (.getBytes ^String s "UTF-8"))))

(def big (apply str (repeat 20000 "0123456789")))

(defn- body-handler [tmp]
  (fn [req]
    (case (:uri req)
      "/string" {:status 200 :headers {"x-multi" ["a" "b"]} :body "héllo"}
      "/bytes" {:status 200 :body (.getBytes "raw" "UTF-8")}
      "/seq" {:status 201 :body ["x" "y" (.getBytes "z" "UTF-8")]}
      "/nil" {:status 200}
      "/file" {:status 200 :body tmp}
      "/small-stream" {:status 200 :body (java.io.ByteArrayInputStream. (.getBytes "tiny" "UTF-8"))}
      "/big-stream" {:status 200 :body (java.io.ByteArrayInputStream. (.getBytes ^String big "UTF-8"))}
      "/chan" (let [ch (async/chan)]
                (async/go (async/>! ch "one\n") (async/>! ch (.getBytes "two\n" "UTF-8")) (async/close! ch))
                {:status 200 :body ch})
      "/lines" {:status 200 :body (->Lines ["a" "b" "c"])}
      "/sized" {:status 200 :body (->Sized "all at once")}
      "/204" {:status 204 :body "ignored"}
      "/inject" {:status 200 :headers {"x-bad" "a\r\nx-evil: 1" "x-ok" "fine"} :body "ok"}
      "/framing" {:status 200 :headers {"content-length" "999" "transfer-encoding" "gzip"} :body "short"}
      {:status 404 :body "not found"})))

(deftest response-bodies
  (let [tmp (java.io.File/createTempFile "h2o-jolt" ".txt")]
    (spit tmp big)
    (try
      (with-server (body-handler tmp) {}
        (let [r (curl "/string")]
          (is (= 200 (:status r)))
          (is (= "héllo" (:body r)))
          (is (= "6" (get-in r [:headers "content-length"])))
          (is (= "a\nb" (get-in r [:headers "x-multi"]))))
        (is (= "raw" (:body (curl "/bytes"))))
        (let [r (curl "/seq")] (is (= [201 "xyz"] [(:status r) (:body r)])))
        (is (= ["0" ""] ((juxt #(get-in % [:headers "content-length"]) :body) (curl "/nil"))))
        (testing "a File is sent with its length"
          (let [r (curl "/file")]
            (is (= big (:body r)))
            (is (= (str (count big)) (get-in r [:headers "content-length"])))))
        (testing "a short InputStream is sized, a long one chunked"
          (let [r (curl "/small-stream")]
            (is (= "tiny" (:body r)))
            (is (= "4" (get-in r [:headers "content-length"]))))
          (let [r (curl "/big-stream")]
            (is (= big (:body r)))
            (is (= "chunked" (get-in r [:headers "transfer-encoding"])))))
        (testing "channel bodies stream"
          (let [r (curl "/chan")]
            (is (= "one\ntwo\n" (:body r)))
            (is (= "chunked" (get-in r [:headers "transfer-encoding"]))))
          (is (= "one\ntwo\n" (:body (curl "/chan" "--http2-prior-knowledge")))))
        (testing "StreamableResponseBody"
          (let [r (curl "/lines")]
            (is (= "a\nb\nc\n" (:body r)))
            (is (= "chunked" (get-in r [:headers "transfer-encoding"]))))
          (let [r (curl "/sized")]
            (is (= "all at once" (:body r)))
            (is (= "11" (get-in r [:headers "content-length"])))))
        (testing "bodyless statuses and HEAD"
          (let [r (curl "/204")]
            (is (= 204 (:status r)))
            (is (= "" (:body r))))
          (let [r (curl "/string" "-I")]
            (is (= 200 (:status r)))
            (is (= "6" (get-in r [:headers "content-length"])))))
        (testing "CR/LF in a header value drops the header"
          (let [r (curl "/inject")]
            (is (nil? (get-in r [:headers "x-bad"])))
            (is (nil? (get-in r [:headers "x-evil"])))
            (is (= "fine" (get-in r [:headers "x-ok"])))))
        (testing "framing headers are the server's"
          (let [r (curl "/framing")]
            (is (= "short" (:body r)))
            (is (= "5" (get-in r [:headers "content-length"])))))
        (is (= 404 (:status (curl "/missing")))))
      (finally (.delete tmp)))))

(deftest sse-events
  (with-server (fn [_]
                 (let [ch (async/chan)]
                   (async/go (async/>! ch {:id 1 :event "greet" :data "hello\nworld"})
                             (async/>! ch {:data "bye"})
                             (async/close! ch))
                   (sse/event-response ch)))
    {}
    (let [r (curl "/")]
      (is (= "text/event-stream" (get-in r [:headers "content-type"])))
      (is (= "id: 1\nevent: greet\ndata: hello\ndata: world\n\ndata: bye\n\n" (:body r))))))

(deftest client-disconnect-closes-channel
  (let [result (promise)]
    (with-server (fn [_]
                   (let [ch (async/chan)]
                     (future (loop [i 0]
                               (if (sse/send! ch {:data i})
                                 (do (Thread/sleep 20) (recur (inc i)))
                                 (deliver result i))))
                     (sse/event-response ch)))
      {}
      (curl "/" "--max-time" "0.5")
      (let [n (deref result 5000 :timeout)]
        (is (int? n) "the producer's put returns false once the client has gone"))
      (Thread/sleep 100)
      (is (zero? (:active (h2o/server-stats *server*)))))))

;; --- failures ------------------------------------------------------------------------

(deftest handler-failures
  (testing "a throw or a nil response is a 500"
    (with-server (fn [req] (when (= "/throw" (:uri req)) (throw (ex-info "boom" {})))) {}
      (is (= 500 (:status (curl "/throw"))))
      (is (= 500 (:status (curl "/nil"))))
      (is (= 500 (:status (curl "/throw" "--http2-prior-knowledge"))))))
  (testing ":on-failure answers"
    (let [seen (atom [])]
      (with-server (fn [req] (when (= "/throw" (:uri req)) (throw (ex-info "boom" {:k 1}))))
        {:on-failure (fn [req t]
                       (swap! seen conj [(:uri req) (or (:type (ex-data t)) (ex-message t))])
                       {:status 503 :body "sorry"})}
        (let [r (curl "/throw")]
          (is (= [503 "sorry"] [(:status r) (:body r)])))
        (is (= 503 (:status (curl "/nil"))))
        (is (= [["/throw" "boom"] ["/nil" :h2o-jolt/nil-response]] @seen)))))
  (testing "an :on-failure that throws falls back to 500"
    (with-server (fn [_] (throw (ex-info "boom" {})))
      {:on-failure (fn [_ _] (throw (ex-info "worse" {})))}
      (is (= 500 (:status (curl "/")))))))

;; --- TLS -----------------------------------------------------------------------------

(def tls {:cert-file "test/fixtures/tls/cert.pem" :key-file "test/fixtures/tls/key.pem"})

(deftest tls-alpn
  (with-server echo {:tls tls}
    (let [r (curl "/s")]
      (is (= "HTTP/2" (:proto r)) "h2 negotiated with ALPN")
      (is (= :https (:scheme (read-echo r)))))
    (let [r (curl "/s" "--http1.1")]
      (is (= "HTTP/1.1" (:proto r)))
      (is (= :https (:scheme (read-echo r)))))))

;; --- lifecycle -----------------------------------------------------------------------

(deftest options-are-validated
  (doseq [[opts k] [[{:port -1} :port]
                    [{:port 70000} :port]
                    [{:worker-threads 0} :worker-threads]
                    [{:io-threads "2"} :io-threads]
                    [{:on-failure :nope} :on-failure]
                    [{:tls {:cert-file "x"}} :tls]]]
    (is (= k (:key (ex-data (try (h2o/run-server echo opts) (catch Exception e e)))))
        (pr-str opts))))

(deftest port-in-use
  (with-server echo {}
    (let [e (try (h2o/run-server echo {:port (:port *server*)}) (catch Exception e e))]
      (is (re-find #"already in use" (ex-message e)))
      (is (= "EADDRINUSE" (:errno-name (ex-data e)))))))

(deftest bad-tls-files
  (let [e (try (h2o/run-server echo {:port 0 :tls {:cert-file "/nope.pem" :key-file "/nope.pem"}})
               (catch Exception e e))]
    (is (re-find #"certificate" (ex-message e)))))

(deftest swap-and-stats
  (with-server (constantly {:status 200 :body "one"}) {}
    (is (= "one" (:body (curl "/"))))
    (h2o/swap-handler! *server* (constantly {:status 200 :body "two"}))
    (is (= "two" (:body (curl "/"))))
    (let [st (h2o/server-stats *server*)]
      (is (= 2 (:requests st)))
      (is (zero? (:active st)))
      (is (zero? (:faults st))))))

(deftest stop-drains-in-flight
  (let [s (h2o/run-server (fn [_] (Thread/sleep 500) {:status 200 :body "done"}) {:port 0})
        port (:port s)
        resp (binding [*server* s] (future (curl "/")))]
    (Thread/sleep 150)
    (is (= :stopped (h2o/stop-server s)))
    (is (= "done" (:body @resp)) "the in-flight request finishes")
    (is (= :stopped (h2o/stop-server s)) "stopping twice is fine")
    (testing "the port is free again"
      (let [s2 (h2o/run-server echo {:port port})]
        (is (= port (:port s2)))
        (h2o/stop-server s2)))))

(deftest stop-is-bounded
  (let [s (h2o/run-server (fn [_] (Thread/sleep 3000) {:status 200 :body "late"}) {:port 0})
        resp (binding [*server* s] (future (curl "/")))]
    (Thread/sleep 150)
    (let [t0 (System/currentTimeMillis)
          r (h2o/stop-server s {:drain-timeout-ms 200})
          took (- (System/currentTimeMillis) t0)]
      (is (= :incomplete r))
      (is (< took 2500) (str "took " took "ms"))
      (is (not= "late" (:body @resp)) "the connection is cut, not answered"))))

(deftest concurrent-load
  (with-server (constantly {:status 200 :body "ok"}) {:io-threads 2}
    (let [futs (doall (for [_ (range 8)]
                        (future (p/sh "curl" "-s" "--max-time" "10" "--parallel" "--parallel-max" "10"
                                      (str "http://127.0.0.1:" (:port *server*) "/[1-50]")))))]
      (is (every? #(= (apply str (repeat 50 "ok")) (:out @%)) futs)))
    (is (= 400 (:requests (h2o/server-stats *server*))))))
