/* h2o_jolt: flat API over h2o for jolt.ffi. See h2o_jolt.c. */
#ifndef H2O_JOLT_H
#define H2O_JOLT_H

#include <stddef.h>
#include <stdint.h>

/* server */
void *hj_server_start(const char *host, int port, int io_threads, int64_t max_request_bytes, int64_t keep_alive_timeout_ms,
                      int64_t read_timeout_ms, int reuse_port, const char *cert_file, const char *key_file,
                      const char *server_name, char *err, size_t errlen);
int hj_server_port(void *srv);
int hj_server_stop(void *srv, int64_t drain_ms);
void hj_server_free(void *srv);
int64_t hj_server_requests(void *srv);
int64_t hj_server_inflight(void *srv);
int64_t hj_server_connections(void *srv);

/* workers */
void *hj_next(void *srv, int timeout_ms);
int hj_server_closed(void *srv);

/* request snapshot */
const char *hj_req_method(void *job);
const char *hj_req_path(void *job);
const char *hj_req_query(void *job);
int hj_req_has_query(void *job);
const char *hj_req_authority(void *job);
const char *hj_req_scheme(void *job);
const char *hj_req_remote_addr(void *job);
int hj_req_version(void *job);
int hj_req_server_port(void *job);
int hj_req_header_count(void *job);
const char *hj_req_header_name(void *job, int i);
const char *hj_req_header_value(void *job, int i);
int hj_req_has_body(void *job);
void *hj_req_body(void *job);
int64_t hj_req_body_len(void *job);
int hj_job_cancelled(void *job);

/* response: hj_respond, or hj_stream_start + hj_stream_write* + hj_stream_end */
void hj_respond(void *job, int status, const void *hdrs, int64_t hdrs_len, const void *body, int64_t body_len);
void hj_stream_start(void *job, int status, const void *hdrs, int64_t hdrs_len, int64_t content_length);
int hj_stream_write(void *job, const void *data, int64_t len);
void hj_stream_end(void *job, int error);

#endif
