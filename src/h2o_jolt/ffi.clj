(ns h2o-jolt.ffi
  "Raw bindings to the h2o shim in native/h2o_jolt.c: a defcfn layer with no
  logic. native/h2o_jolt.h documents the ABI. Server and job handles are
  :pointer numbers; NULL comes back as 0."
  (:require [jolt.ffi :as ffi]))

;; --- server ---------------------------------------------------------------------
(ffi/defcfn server-start "hj_server_start"
  [:string :int :int :int64 :int64 :int64 :int :string :string :string :pointer :size_t] :pointer)
(ffi/defcfn server-port        "hj_server_port"        [:pointer] :int)
(ffi/defcfn server-stop        "hj_server_stop"        [:pointer :int64] :int :blocking)
(ffi/defcfn server-free        "hj_server_free"        [:pointer] :void)
(ffi/defcfn server-requests    "hj_server_requests"    [:pointer] :int64)
(ffi/defcfn server-inflight    "hj_server_inflight"    [:pointer] :int64)
(ffi/defcfn server-connections "hj_server_connections" [:pointer] :int64)

;; --- workers --------------------------------------------------------------------
(ffi/defcfn next-job      "hj_next"          [:pointer :int] :pointer :blocking)
(ffi/defcfn server-closed "hj_server_closed" [:pointer] :int)

;; --- request snapshot -------------------------------------------------------------
(ffi/defcfn req-method       "hj_req_method"       [:pointer] :string)
(ffi/defcfn req-path         "hj_req_path"         [:pointer] :string)
(ffi/defcfn req-query        "hj_req_query"        [:pointer] :string)
(ffi/defcfn req-authority    "hj_req_authority"    [:pointer] :string)
(ffi/defcfn req-scheme       "hj_req_scheme"       [:pointer] :string)
(ffi/defcfn req-remote-addr  "hj_req_remote_addr"  [:pointer] :string)
(ffi/defcfn req-version      "hj_req_version"      [:pointer] :int)
(ffi/defcfn req-server-port  "hj_req_server_port"  [:pointer] :int)
(ffi/defcfn req-header-count "hj_req_header_count" [:pointer] :int)
(ffi/defcfn req-header-name  "hj_req_header_name"  [:pointer :int] :string)
(ffi/defcfn req-header-value "hj_req_header_value" [:pointer :int] :string)
(ffi/defcfn req-has-body     "hj_req_has_body"     [:pointer] :int)
(ffi/defcfn req-body         "hj_req_body"         [:pointer] :pointer)
(ffi/defcfn req-body-len     "hj_req_body_len"     [:pointer] :int64)
(ffi/defcfn job-cancelled    "hj_job_cancelled"    [:pointer] :int)

;; --- response ---------------------------------------------------------------------
(ffi/defcfn respond      "hj_respond"      [:pointer :int :pointer :int64 :pointer :int64] :void)
(ffi/defcfn stream-start "hj_stream_start" [:pointer :int :pointer :int64 :int64] :void)
(ffi/defcfn stream-write "hj_stream_write" [:pointer :pointer :int64] :int :blocking)
(ffi/defcfn stream-end   "hj_stream_end"   [:pointer :int] :void)
