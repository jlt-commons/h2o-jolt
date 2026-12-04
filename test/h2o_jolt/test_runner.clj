(ns h2o-jolt.test-runner
  "Entry point for `jolt -M:test`; exits non-zero on any failure."
  (:require [clojure.test :as t]
            [h2o-jolt.adapter-test]))

(defn -main [& _]
  (let [{:keys [fail error]} (t/run-tests 'h2o-jolt.adapter-test)]
    (System/exit (if (zero? (+ fail error)) 0 1))))
