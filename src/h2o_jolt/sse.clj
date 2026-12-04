(ns h2o-jolt.sse
  "Server-Sent Events over a channel body.

      (fn [req]
        (let [events (async/chan)]
          (async/go (async/>! events {:id 1 :event \"greet\" :data \"hello\"})
                    (async/close! events))
          (sse/event-response events)))"
  (:require [clojure.core.async :as async]
            [clojure.string :as str]))

(defn format-event
  "Event map {:id :event :data :retry} -> wire string. Multi-line data is split
  (CRLF, LF or bare CR) into one data: line per source line; the trailing blank
  line dispatches the event."
  [{:keys [id event data retry]}]
  (let [sb (StringBuilder.)]
    (when id (.append sb (str "id: " id "\n")))
    (when event (.append sb (str "event: " event "\n")))
    (when retry (.append sb (str "retry: " retry "\n")))
    (doseq [line (str/split (str data) #"\r\n|\n|\r" -1)]
      (.append sb (str "data: " line "\n")))
    (.append sb "\n")
    (.toString sb)))

(defn event-response
  "A Ring response streaming Server-Sent Events from ch. Put event maps (as
  format-event takes) or preformatted strings on ch, and close it to end the
  stream. When the client goes away ch is closed, so the producer's next put
  returns false."
  [ch]
  (let [out (async/chan)]
    (async/go
      (try
        (loop []
          (let [v (async/<! ch)]
            (if (nil? v)
              (async/close! out)
              (if (async/>! out (if (map? v) (format-event v) v))
                (recur)
                (async/close! ch)))))
        (catch Throwable _
          (async/close! out)
          (async/close! ch))))
    {:status 200
     :headers {"content-type" "text/event-stream"
               "cache-control" "no-cache"}
     :body out}))

(defn send!
  "Put one event map on the SSE channel, blocking. False once the channel is
  closed (the client went away)."
  [ch event]
  (async/>!! ch (format-event event)))
