/*
 * h2o_jolt: a flat C shim between h2o's event loop and jolt.
 *
 * h2o runs on its own pthreads (one evloop per thread, all accepting on the
 * same listen sockets). jolt never gets called back: each request is copied
 * into an hj_job_t and put on a ready queue, and jolt worker threads take jobs
 * with hj_next (a blocking call), run the Ring handler, and answer with
 * hj_respond or the hj_stream_* calls. The answer reaches the owning loop
 * through h2o's multithread queue, and only the loop thread ever touches
 * h2o_req_t.
 *
 * Job lifetime: a job is reference counted. One reference belongs to jolt
 * (dropped by hj_respond / hj_stream_end / hj_job_drop), one to the h2o
 * request (dropped when its pool is disposed: the request finished or the
 * client went away), and one to each message in flight to the loop.
 */
#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

#include <openssl/err.h>
#include <openssl/ssl.h>

#include "h2o.h"
#include "h2o/http1.h"
#include "h2o/http2.h"

#include "h2o_jolt.h"

#define HJ_MAX_LISTENERS 16
#define HJ_STREAM_HIGH_WATER (1024 * 1024)

typedef struct hj_server hj_server_t;
typedef struct hj_loop hj_loop_t;
typedef struct hj_job hj_job_t;

typedef struct hj_chunk {
    struct hj_chunk *next;
    size_t len;
    char data[];
} hj_chunk_t;

enum { HJ_MODE_NONE = 0, HJ_MODE_FULL = 1, HJ_MODE_STREAM = 2 };

struct hj_job {
    h2o_multithread_message_t msg;
    h2o_generator_t gen;
    hj_loop_t *loop;
    atomic_int refs;
    atomic_int cancelled;

    /* loop thread only */
    h2o_req_t *req; /* NULL once the request is disposed */
    int aborted;    /* generator stop was called */
    int started;
    int inflight;
    int final_sent;
    hj_chunk_t *sending;
    size_t sending_bytes;

    /* request snapshot, immutable once the job is queued */
    char *method, *path, *query, *authority, *scheme, *remote_addr;
    int version;
    int server_port;
    size_t nheaders;
    char **hnames, **hvalues;
    char *body;
    size_t body_len;

    /* the answer, written by jolt before the message that announces it */
    int mode;
    int status;
    char *rhdrs;
    size_t rhdrs_len;
    char *rbody;
    size_t rbody_len;
    int64_t stream_len; /* declared length of a streamed body, -1 if unknown */

    /* streaming queue, under mu */
    pthread_mutex_t mu;
    pthread_cond_t cv;
    int msg_pending;
    hj_chunk_t *q_head, *q_tail;
    size_t q_bytes;
    int q_closed;
    int q_error;

    hj_job_t *next_ready;
};

struct hj_loop {
    hj_server_t *srv;
    pthread_t tid;
    int thread_started;
    h2o_context_t ctx;
    h2o_accept_ctx_t accept_ctx;
    h2o_multithread_receiver_t receiver;
    h2o_socket_t *listeners[HJ_MAX_LISTENERS];
    int nlisteners;
    int shutdown_started;
    int forced;
    long force_deadline_ms;
    h2o_linklist_t socks; /* every accepted socket still open */
    int dead; /* under srv->post_mu */
    int clean;
};

struct hj_server {
    h2o_globalconf_t config;
    SSL_CTX *ssl_ctx;
    int fds[HJ_MAX_LISTENERS];
    int nfds;
    int port;
    int nloops;
    hj_loop_t *loops;

    pthread_mutex_t qmu;
    pthread_cond_t qcv;
    hj_job_t *qhead, *qtail;
    int jobs_closed;

    pthread_mutex_t post_mu;

    atomic_int stopping;
    atomic_long deadline_ms;
    atomic_long inflight;
    atomic_long requests;
    int stopped;
};

static long now_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static void set_err(char *err, size_t errlen, const char *fmt, const char *a, const char *b)
{
    if (err == NULL || errlen == 0)
        return;
    snprintf(err, errlen, fmt, a ? a : "", b ? b : "");
}

/* --- jobs ------------------------------------------------------------------ */

static char *dup_iov(const char *base, size_t len)
{
    char *s = malloc(len + 1);
    if (len)
        memcpy(s, base, len);
    s[len] = '\0';
    return s;
}

static void free_chunks(hj_chunk_t *c)
{
    while (c != NULL) {
        hj_chunk_t *n = c->next;
        free(c);
        c = n;
    }
}

static void job_free(hj_job_t *job)
{
    free(job->method);
    free(job->path);
    free(job->query);
    free(job->authority);
    free(job->scheme);
    free(job->remote_addr);
    for (size_t i = 0; i < job->nheaders; ++i) {
        free(job->hnames[i]);
        free(job->hvalues[i]);
    }
    free(job->hnames);
    free(job->hvalues);
    free(job->body);
    free(job->rhdrs);
    free(job->rbody);
    free_chunks(job->q_head);
    free_chunks(job->sending);
    pthread_mutex_destroy(&job->mu);
    pthread_cond_destroy(&job->cv);
    free(job);
}

static void job_decref(hj_job_t *job)
{
    if (atomic_fetch_sub(&job->refs, 1) == 1)
        job_free(job);
}

/* Announce new state to the loop that owns the job. Caller holds job->mu. */
static void post_locked(hj_job_t *job)
{
    if (job->msg_pending)
        return;
    hj_server_t *srv = job->loop->srv;
    pthread_mutex_lock(&srv->post_mu);
    if (!job->loop->dead) {
        job->msg_pending = 1;
        atomic_fetch_add(&job->refs, 1);
        h2o_multithread_send_message(&job->loop->receiver, &job->msg);
    }
    pthread_mutex_unlock(&srv->post_mu);
}

static void on_req_dispose(void *p)
{
    hj_job_t *job = *(hj_job_t **)p;
    job->req = NULL;
    atomic_store(&job->cancelled, 1);
    pthread_mutex_lock(&job->mu);
    pthread_cond_broadcast(&job->cv);
    pthread_mutex_unlock(&job->mu);
    job_decref(job);
}

static const char *reason_phrase(int status)
{
    switch (status) {
    case 100: return "Continue";
    case 101: return "Switching Protocols";
    case 200: return "OK";
    case 201: return "Created";
    case 202: return "Accepted";
    case 203: return "Non-Authoritative Information";
    case 204: return "No Content";
    case 205: return "Reset Content";
    case 206: return "Partial Content";
    case 300: return "Multiple Choices";
    case 301: return "Moved Permanently";
    case 302: return "Found";
    case 303: return "See Other";
    case 304: return "Not Modified";
    case 307: return "Temporary Redirect";
    case 308: return "Permanent Redirect";
    case 400: return "Bad Request";
    case 401: return "Unauthorized";
    case 402: return "Payment Required";
    case 403: return "Forbidden";
    case 404: return "Not Found";
    case 405: return "Method Not Allowed";
    case 406: return "Not Acceptable";
    case 408: return "Request Timeout";
    case 409: return "Conflict";
    case 410: return "Gone";
    case 411: return "Length Required";
    case 412: return "Precondition Failed";
    case 413: return "Content Too Large";
    case 414: return "URI Too Long";
    case 415: return "Unsupported Media Type";
    case 416: return "Range Not Satisfiable";
    case 417: return "Expectation Failed";
    case 418: return "I'm a teapot";
    case 421: return "Misdirected Request";
    case 422: return "Unprocessable Content";
    case 425: return "Too Early";
    case 426: return "Upgrade Required";
    case 428: return "Precondition Required";
    case 429: return "Too Many Requests";
    case 431: return "Request Header Fields Too Large";
    case 451: return "Unavailable For Legal Reasons";
    case 500: return "Internal Server Error";
    case 501: return "Not Implemented";
    case 502: return "Bad Gateway";
    case 503: return "Service Unavailable";
    case 504: return "Gateway Timeout";
    case 505: return "HTTP Version Not Supported";
    default: return "";
    }
}

static int status_forbids_length(int status)
{
    return (status >= 100 && status < 200) || status == 204 || status == 304;
}

/* rhdrs is "name\0value\0name\0value\0...". Names arrive lowercased; framing
 * headers are h2o's to write and are dropped here. */
static void apply_headers(hj_job_t *job, h2o_req_t *req)
{
    const char *p = job->rhdrs, *end = job->rhdrs + job->rhdrs_len;
    while (p < end) {
        const char *name = p;
        size_t nlen = strnlen(p, end - p);
        p += nlen + 1;
        if (p > end)
            break;
        const char *value = p;
        size_t vlen = strnlen(p, end - p);
        p += vlen + 1;
        if (nlen == 0)
            continue;
#define SKIP(lit) (nlen == sizeof(lit) - 1 && memcmp(name, lit, nlen) == 0)
        if (SKIP("content-length") || SKIP("transfer-encoding") || SKIP("connection") || SKIP("keep-alive") ||
            SKIP("upgrade"))
            continue;
#undef SKIP
        h2o_add_header_by_str(&req->pool, &req->res.headers, name, nlen, 1, NULL, value, vlen);
    }
}

static void stream_flush(hj_job_t *job);

static void on_stream_proceed(h2o_generator_t *gen, h2o_req_t *req)
{
    hj_job_t *job = H2O_STRUCT_FROM_MEMBER(hj_job_t, gen, gen);
    size_t sent = job->sending_bytes;
    free_chunks(job->sending);
    job->sending = NULL;
    job->sending_bytes = 0;
    job->inflight = 0;
    pthread_mutex_lock(&job->mu);
    job->q_bytes -= sent;
    pthread_cond_broadcast(&job->cv);
    pthread_mutex_unlock(&job->mu);
    stream_flush(job);
}

static void on_stream_stop(h2o_generator_t *gen, h2o_req_t *req)
{
    hj_job_t *job = H2O_STRUCT_FROM_MEMBER(hj_job_t, gen, gen);
    job->aborted = 1;
    atomic_store(&job->cancelled, 1);
    pthread_mutex_lock(&job->mu);
    pthread_cond_broadcast(&job->cv);
    pthread_mutex_unlock(&job->mu);
}

/* Hand everything queued to h2o, unless a send is still in flight. The
 * h2o_send call is the last thing done: it may call proceed re-entrantly. */
static void stream_flush(hj_job_t *job)
{
    h2o_req_t *req = job->req;
    if (req == NULL || job->aborted || job->inflight || job->final_sent)
        return;

    pthread_mutex_lock(&job->mu);
    hj_chunk_t *chunks = job->q_head;
    int closed = job->q_closed, error = job->q_error;
    job->q_head = job->q_tail = NULL;
    pthread_mutex_unlock(&job->mu);

    size_t n = 0, bytes = 0;
    for (hj_chunk_t *c = chunks; c != NULL; c = c->next) {
        ++n;
        bytes += c->len;
    }
    /* an empty send mid-stream is only allowed to push the headers out */
    if (n == 0 && !closed && job->started > 1)
        return;
    job->started = 2;

    h2o_iovec_t *bufs = n ? h2o_mem_alloc_pool(&req->pool, h2o_iovec_t, n) : NULL;
    size_t i = 0;
    for (hj_chunk_t *c = chunks; c != NULL; c = c->next)
        bufs[i++] = h2o_iovec_init(c->data, c->len);

    job->sending = chunks;
    job->sending_bytes = bytes;
    job->inflight = 1;
    if (closed)
        job->final_sent = 1;
    h2o_send(req, bufs, n, !closed ? H2O_SEND_STATE_IN_PROGRESS : error ? H2O_SEND_STATE_ERROR : H2O_SEND_STATE_FINAL);
}

static void process_job(hj_job_t *job)
{
    h2o_req_t *req = job->req;
    if (req == NULL || job->aborted)
        return;
    if (!job->started) {
        if (job->mode == HJ_MODE_NONE)
            return;
        req->res.status = job->status;
        req->res.reason = reason_phrase(job->status);
        apply_headers(job, req);
        if (job->mode == HJ_MODE_FULL) {
            job->started = 2;
            job->final_sent = 1;
            job->gen.proceed = NULL;
            job->gen.stop = NULL;
            if (!status_forbids_length(job->status))
                req->res.content_length = job->rbody_len;
            h2o_start_response(req, &job->gen);
            h2o_iovec_t body = h2o_iovec_init(job->rbody, job->rbody_len);
            h2o_send(req, &body, job->rbody_len ? 1 : 0, H2O_SEND_STATE_FINAL);
            return;
        }
        job->started = 1;
        job->gen.proceed = on_stream_proceed;
        job->gen.stop = on_stream_stop;
        req->res.content_length =
            (job->stream_len >= 0 && !status_forbids_length(job->status)) ? (size_t)job->stream_len : SIZE_MAX;
        h2o_start_response(req, &job->gen);
    }
    if (job->mode == HJ_MODE_STREAM)
        stream_flush(job);
}

static void on_job_messages(h2o_multithread_receiver_t *receiver, h2o_linklist_t *messages)
{
    while (!h2o_linklist_is_empty(messages)) {
        h2o_multithread_message_t *msg = H2O_STRUCT_FROM_MEMBER(h2o_multithread_message_t, link, messages->next);
        h2o_linklist_unlink(&msg->link);
        hj_job_t *job = H2O_STRUCT_FROM_MEMBER(hj_job_t, msg, msg);
        pthread_mutex_lock(&job->mu);
        job->msg_pending = 0;
        pthread_mutex_unlock(&job->mu);
        process_job(job);
        job_decref(job);
    }
}

/* --- the h2o handler -------------------------------------------------------- */

typedef struct {
    h2o_handler_t super;
    hj_server_t *srv;
} hj_handler_t;

static int on_req(h2o_handler_t *self, h2o_req_t *req)
{
    hj_server_t *srv = ((hj_handler_t *)self)->srv;
    hj_loop_t *loop = NULL;
    for (int i = 0; i < srv->nloops; ++i)
        if (&srv->loops[i].ctx == req->conn->ctx)
            loop = &srv->loops[i];
    if (loop == NULL)
        return -1;

    hj_job_t *job = calloc(1, sizeof(*job));
    job->loop = loop;
    job->req = req;
    atomic_init(&job->refs, 2);
    atomic_init(&job->cancelled, 0);
    pthread_mutex_init(&job->mu, NULL);
    pthread_cond_init(&job->cv, NULL);

    job->method = dup_iov(req->method.base, req->method.len);
    if (req->query_at != SIZE_MAX) {
        job->path = dup_iov(req->path.base, req->query_at);
        job->query = dup_iov(req->path.base + req->query_at + 1, req->path.len - req->query_at - 1);
    } else {
        job->path = dup_iov(req->path.base, req->path.len);
    }
    job->authority = dup_iov(req->authority.base, req->authority.len);
    job->scheme = dup_iov(req->scheme->name.base, req->scheme->name.len);
    job->version = req->version;

    struct sockaddr_storage ss;
    socklen_t sslen;
    char host[NI_MAXHOST] = "";
    if ((sslen = req->conn->callbacks->get_peername(req->conn, (void *)&ss)) != 0) {
        size_t l = h2o_socket_getnumerichost((void *)&ss, sslen, host);
        if (l == SIZE_MAX)
            host[0] = '\0';
        else
            host[l] = '\0';
    }
    job->remote_addr = strdup(host);
    job->server_port = srv->port;
    if ((sslen = req->conn->callbacks->get_sockname(req->conn, (void *)&ss)) != 0) {
        int p = h2o_socket_getport((void *)&ss);
        if (p > 0)
            job->server_port = p;
    }

    job->nheaders = req->headers.size;
    job->hnames = calloc(job->nheaders ? job->nheaders : 1, sizeof(char *));
    job->hvalues = calloc(job->nheaders ? job->nheaders : 1, sizeof(char *));
    for (size_t i = 0; i < job->nheaders; ++i) {
        h2o_header_t *h = req->headers.entries + i;
        job->hnames[i] = dup_iov(h->name->base, h->name->len);
        for (char *c = job->hnames[i]; *c; ++c)
            if (*c >= 'A' && *c <= 'Z')
                *c += 'a' - 'A';
        job->hvalues[i] = dup_iov(h->value.base, h->value.len);
    }
    if (req->entity.base != NULL) {
        job->body_len = req->entity.len;
        job->body = malloc(job->body_len ? job->body_len : 1);
        if (job->body_len)
            memcpy(job->body, req->entity.base, job->body_len);
    }

    hj_job_t **slot = h2o_mem_alloc_shared(&req->pool, sizeof(*slot), on_req_dispose);
    *slot = job;

    atomic_fetch_add(&srv->inflight, 1);
    atomic_fetch_add(&srv->requests, 1);
    pthread_mutex_lock(&srv->qmu);
    if (srv->qtail)
        srv->qtail->next_ready = job;
    else
        srv->qhead = job;
    srv->qtail = job;
    pthread_cond_signal(&srv->qcv);
    pthread_mutex_unlock(&srv->qmu);
    return 0;
}

/* --- loops ------------------------------------------------------------------ */

typedef struct {
    h2o_linklist_t link;
    h2o_socket_t *sock;
} hj_tracked_t;

static void on_tracked_close(void *data)
{
    hj_tracked_t *t = data;
    h2o_linklist_unlink(&t->link);
    free(t);
}

static void on_accept(h2o_socket_t *listener, const char *err)
{
    if (err != NULL)
        return;
    hj_loop_t *loop = listener->data;
    h2o_socket_t *sock;
    if ((sock = h2o_evloop_socket_accept(listener)) == NULL)
        return;
    /* tracked so a stop past its deadline can end connections h2o would
     * otherwise keep waiting on; the entry goes when h2o closes the socket */
    hj_tracked_t *t = calloc(1, sizeof(*t));
    t->sock = sock;
    h2o_linklist_insert(&loop->socks, &t->link);
    sock->on_close.cb = on_tracked_close;
    sock->on_close.data = t;
    h2o_accept(&loop->accept_ctx, sock);
}

/* Shut every open connection down. h2o sees the error, disposes the requests
 * (so workers streaming to them see the client gone) and closes the sockets
 * itself; the fd numbers stay owned by h2o until it does. */
static void force_close(hj_loop_t *loop)
{
    for (h2o_linklist_t *n = loop->socks.next; n != &loop->socks; n = n->next) {
        hj_tracked_t *t = H2O_STRUCT_FROM_MEMBER(hj_tracked_t, link, n);
        int fd = h2o_socket_get_fd(t->sock);
        if (fd >= 0)
            shutdown(fd, SHUT_RDWR);
    }
}

static size_t loop_conns(hj_loop_t *loop)
{
    return loop->ctx._conns.num_conns.idle + loop->ctx._conns.num_conns.active + loop->ctx._conns.num_conns.shutdown;
}

static void *loop_main(void *arg)
{
    hj_loop_t *loop = arg;
    hj_server_t *srv = loop->srv;
    for (;;) {
        h2o_evloop_run(loop->ctx.loop, 50);
        if (atomic_load(&srv->stopping)) {
            if (!loop->shutdown_started) {
                loop->shutdown_started = 1;
                for (int i = 0; i < loop->nlisteners; ++i) {
                    h2o_socket_read_stop(loop->listeners[i]);
                    h2o_socket_close(loop->listeners[i]);
                }
                loop->nlisteners = 0;
                h2o_context_request_shutdown(&loop->ctx);
            }
            if (loop_conns(loop) == 0) {
                loop->clean = 1;
                break;
            }
            long now = now_ms();
            if (!loop->forced && now >= atomic_load(&srv->deadline_ms)) {
                loop->forced = 1;
                loop->force_deadline_ms = now + 1000;
                force_close(loop);
            } else if (loop->forced && now >= loop->force_deadline_ms) {
                break;
            }
        }
    }
    pthread_mutex_lock(&srv->post_mu);
    loop->dead = 1;
    pthread_mutex_unlock(&srv->post_mu);
    /* deliver anything posted before the loop was marked dead */
    h2o_evloop_run(loop->ctx.loop, 0);
    return NULL;
}

/* --- listening -------------------------------------------------------------- */

static int bind_all(hj_server_t *srv, const char *host, int port, int reuse_port, char *err, size_t errlen)
{
    struct addrinfo hints, *res = NULL, *ai;
    char portbuf[16];
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    /* no AI_ADDRCONFIG: it hides ::1 on a host without a global IPv6
     * address, and a loopback server should still answer on it */
    hints.ai_flags = AI_PASSIVE | AI_NUMERICSERV;
    snprintf(portbuf, sizeof(portbuf), "%d", port);
    int gai = getaddrinfo(host[0] ? host : NULL, portbuf, &hints, &res);
    if (gai != 0) {
        set_err(err, errlen, "cannot resolve host %s: %s", host, gai_strerror(gai));
        return -1;
    }

    int bound_port = port;
    for (ai = res; ai != NULL && srv->nfds < HJ_MAX_LISTENERS; ai = ai->ai_next) {
        if (ai->ai_family == AF_INET)
            ((struct sockaddr_in *)ai->ai_addr)->sin_port = htons(bound_port);
        else if (ai->ai_family == AF_INET6)
            ((struct sockaddr_in6 *)ai->ai_addr)->sin6_port = htons(bound_port);
        else
            continue;

        int fd = socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
        if (fd < 0)
            goto SysError;
        int on = 1;
        setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &on, sizeof(on));
#ifdef SO_REUSEPORT
        if (reuse_port)
            setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &on, sizeof(on));
#endif
        if (ai->ai_family == AF_INET6)
            setsockopt(fd, IPPROTO_IPV6, IPV6_V6ONLY, &on, sizeof(on));
        if (bind(fd, ai->ai_addr, ai->ai_addrlen) != 0 || listen(fd, SOMAXCONN) != 0) {
            int e = errno;
            close(fd);
            errno = e;
            goto SysError;
        }
        fcntl(fd, F_SETFL, fcntl(fd, F_GETFL) | O_NONBLOCK);
        fcntl(fd, F_SETFD, FD_CLOEXEC);
        if (bound_port == 0) {
            struct sockaddr_storage ss;
            socklen_t sl = sizeof(ss);
            getsockname(fd, (void *)&ss, &sl);
            bound_port = h2o_socket_getport((void *)&ss);
        }
        srv->fds[srv->nfds++] = fd;
    }
    freeaddrinfo(res);
    if (srv->nfds == 0) {
        set_err(err, errlen, "no address to bind for host %s%s", host, "");
        return -1;
    }
    srv->port = bound_port;
    return 0;

SysError : {
    int e = errno;
    char msg[64];
    snprintf(msg, sizeof(msg), "%d", port);
    if (e == EADDRINUSE)
        set_err(err, errlen, "EADDRINUSE: port %s is already in use%s", msg, "");
    else
        set_err(err, errlen, "cannot listen on port %s: %s", msg, strerror(e));
    freeaddrinfo(res);
    for (int i = 0; i < srv->nfds; ++i)
        close(srv->fds[i]);
    srv->nfds = 0;
    return -1;
}
}

static int setup_tls(hj_server_t *srv, const char *cert, const char *key, char *err, size_t errlen)
{
    srv->ssl_ctx = SSL_CTX_new(TLS_server_method());
    if (srv->ssl_ctx == NULL) {
        set_err(err, errlen, "SSL_CTX_new failed%s%s", NULL, NULL);
        return -1;
    }
    SSL_CTX_set_min_proto_version(srv->ssl_ctx, TLS1_2_VERSION);
    SSL_CTX_set_options(srv->ssl_ctx, SSL_OP_NO_COMPRESSION | SSL_OP_CIPHER_SERVER_PREFERENCE);
    if (SSL_CTX_use_certificate_chain_file(srv->ssl_ctx, cert) != 1) {
        set_err(err, errlen, "cannot load certificate chain %s%s", cert, NULL);
        return -1;
    }
    if (SSL_CTX_use_PrivateKey_file(srv->ssl_ctx, key, SSL_FILETYPE_PEM) != 1) {
        set_err(err, errlen, "cannot load private key %s%s", key, NULL);
        return -1;
    }
    if (SSL_CTX_check_private_key(srv->ssl_ctx) != 1) {
        set_err(err, errlen, "private key %s does not match certificate %s", key, cert);
        return -1;
    }
    h2o_ssl_register_alpn_protocols(srv->ssl_ctx, h2o_http2_alpn_protocols);
    return 0;
}

static void server_free(hj_server_t *srv)
{
    if (srv->ssl_ctx)
        SSL_CTX_free(srv->ssl_ctx);
    h2o_config_dispose(&srv->config);
    for (int i = 0; i < srv->nfds; ++i)
        close(srv->fds[i]);
    free(srv->loops);
    pthread_mutex_destroy(&srv->qmu);
    pthread_cond_destroy(&srv->qcv);
    pthread_mutex_destroy(&srv->post_mu);
    free(srv);
}

/* --- public API ------------------------------------------------------------- */

void *hj_server_start(const char *host, int port, int io_threads, int64_t max_request_bytes, int64_t idle_timeout_ms,
                      int64_t request_timeout_ms, int reuse_port, const char *cert_file, const char *key_file,
                      const char *server_name, char *err, size_t errlen)
{
    if (err && errlen)
        err[0] = '\0';
    if (io_threads < 1)
        io_threads = 1;

    /* a peer resetting mid-write must not kill the process */
    struct sigaction sa;
    if (sigaction(SIGPIPE, NULL, &sa) == 0 && sa.sa_handler == SIG_DFL)
        signal(SIGPIPE, SIG_IGN);

    hj_server_t *srv = calloc(1, sizeof(*srv));
    pthread_mutex_init(&srv->qmu, NULL);
    pthread_cond_init(&srv->qcv, NULL);
    pthread_mutex_init(&srv->post_mu, NULL);

    h2o_config_init(&srv->config);
    if (max_request_bytes > 0)
        srv->config.max_request_entity_size = (size_t)max_request_bytes;
    /* h2o's http1 request timeout doubles as the keep-alive idle timeout */
    if (idle_timeout_ms > 0) {
        srv->config.http1.req_timeout = idle_timeout_ms;
        srv->config.http2.idle_timeout = idle_timeout_ms;
        srv->config.http3.idle_timeout = idle_timeout_ms;
    }
    if (request_timeout_ms > 0)
        srv->config.http1.req_io_timeout = request_timeout_ms;
    if (server_name != NULL && server_name[0] != '\0')
        srv->config.server_name = h2o_strdup(NULL, server_name, SIZE_MAX);

    h2o_hostconf_t *hostconf = h2o_config_register_host(&srv->config, h2o_iovec_init(H2O_STRLIT("default")), 65535);
    h2o_pathconf_t *pathconf = h2o_config_register_path(hostconf, "/", 0);
    hj_handler_t *handler = (hj_handler_t *)h2o_create_handler(pathconf, sizeof(*handler));
    handler->super.on_req = on_req;
    handler->srv = srv;

    if (cert_file != NULL && cert_file[0] != '\0') {
        if (setup_tls(srv, cert_file, key_file, err, errlen) != 0)
            goto Error;
    }
    if (bind_all(srv, host ? host : "", port, reuse_port, err, errlen) != 0)
        goto Error;

    srv->nloops = io_threads;
    srv->loops = calloc(io_threads, sizeof(hj_loop_t));
    for (int i = 0; i < io_threads; ++i) {
        hj_loop_t *loop = &srv->loops[i];
        loop->srv = srv;
        h2o_linklist_init_anchor(&loop->socks);
        h2o_context_init(&loop->ctx, h2o_evloop_create(), &srv->config);
        h2o_multithread_register_receiver(loop->ctx.queue, &loop->receiver, on_job_messages);
        loop->accept_ctx.ctx = &loop->ctx;
        loop->accept_ctx.hosts = srv->config.hosts;
        loop->accept_ctx.ssl_ctx = srv->ssl_ctx;
        for (int j = 0; j < srv->nfds; ++j) {
            int fd = dup(srv->fds[j]);
            fcntl(fd, F_SETFD, FD_CLOEXEC);
            h2o_socket_t *sock = h2o_evloop_socket_create(loop->ctx.loop, fd, H2O_SOCKET_FLAG_DONT_READ);
            sock->data = loop;
            h2o_socket_read_start(sock, on_accept);
            loop->listeners[loop->nlisteners++] = sock;
        }
    }
    for (int i = 0; i < io_threads; ++i) {
        if (pthread_create(&srv->loops[i].tid, NULL, loop_main, &srv->loops[i]) != 0) {
            set_err(err, errlen, "pthread_create failed: %s%s", strerror(errno), NULL);
            /* threads already running are stopped by hj_server_stop */
            atomic_store(&srv->deadline_ms, now_ms());
            atomic_store(&srv->stopping, 1);
            for (int j = 0; j < i; ++j)
                pthread_join(srv->loops[j].tid, NULL);
            return NULL; /* leaks the half-built server; this does not happen in practice */
        }
        srv->loops[i].thread_started = 1;
    }
    return srv;

Error:
    server_free(srv);
    return NULL;
}

int hj_server_port(void *s)
{
    return ((hj_server_t *)s)->port;
}

/* Stop accepting, let in-flight requests finish (bounded by drain_ms), close
 * every connection and join the loop threads. Returns the number of
 * connections still open when the deadline passed (0 for a clean stop). */
int hj_server_stop(void *s, int64_t drain_ms)
{
    hj_server_t *srv = s;
    if (srv->stopped)
        return 0;
    srv->stopped = 1;
    atomic_store(&srv->deadline_ms, now_ms() + (drain_ms < 0 ? 0 : drain_ms));
    atomic_store(&srv->stopping, 1);
    int leftover = 0;
    for (int i = 0; i < srv->nloops; ++i) {
        if (srv->loops[i].thread_started)
            pthread_join(srv->loops[i].tid, NULL);
        leftover += (int)loop_conns(&srv->loops[i]);
    }
    pthread_mutex_lock(&srv->qmu);
    srv->jobs_closed = 1;
    pthread_cond_broadcast(&srv->qcv);
    pthread_mutex_unlock(&srv->qmu);
    return leftover;
}

/* Free the server once its workers have left hj_next. A server stopped with
 * connections or jobs still out is leaked instead: its memory may still be
 * reachable from them. */
void hj_server_free(void *s)
{
    hj_server_t *srv = s;
    if (!srv->stopped)
        return;
    int clean = atomic_load(&srv->inflight) == 0 && srv->qhead == NULL;
    for (int i = 0; i < srv->nloops; ++i)
        clean = clean && srv->loops[i].clean;
    if (!clean)
        return;
    for (int i = 0; i < srv->nloops; ++i) {
        hj_loop_t *loop = &srv->loops[i];
        h2o_evloop_t *evloop = loop->ctx.loop;
        h2o_multithread_unregister_receiver(loop->ctx.queue, &loop->receiver);
        h2o_context_dispose(&loop->ctx);
        h2o_evloop_destroy(evloop);
    }
    server_free(srv);
}

int64_t hj_server_requests(void *s)
{
    return atomic_load(&((hj_server_t *)s)->requests);
}

int64_t hj_server_inflight(void *s)
{
    return atomic_load(&((hj_server_t *)s)->inflight);
}

int64_t hj_server_connections(void *s)
{
    hj_server_t *srv = s;
    size_t n = 0;
    for (int i = 0; i < srv->nloops; ++i)
        n += loop_conns(&srv->loops[i]); /* racy read, good enough for stats */
    return (int64_t)n;
}

/* Next job, waiting at most timeout_ms. NULL on timeout, or once the server
 * has stopped and the queue is empty (hj_server_closed then answers 1). */
void *hj_next(void *s, int timeout_ms)
{
    hj_server_t *srv = s;
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    ts.tv_sec += timeout_ms / 1000;
    ts.tv_nsec += (long)(timeout_ms % 1000) * 1000000;
    if (ts.tv_nsec >= 1000000000) {
        ts.tv_sec += 1;
        ts.tv_nsec -= 1000000000;
    }
    pthread_mutex_lock(&srv->qmu);
    while (srv->qhead == NULL && !srv->jobs_closed) {
        if (pthread_cond_timedwait(&srv->qcv, &srv->qmu, &ts) == ETIMEDOUT)
            break;
    }
    hj_job_t *job = srv->qhead;
    if (job != NULL) {
        srv->qhead = job->next_ready;
        if (srv->qhead == NULL)
            srv->qtail = NULL;
        job->next_ready = NULL;
    }
    pthread_mutex_unlock(&srv->qmu);
    return job;
}

int hj_server_closed(void *s)
{
    hj_server_t *srv = s;
    pthread_mutex_lock(&srv->qmu);
    int closed = srv->jobs_closed && srv->qhead == NULL;
    pthread_mutex_unlock(&srv->qmu);
    return closed;
}

const char *hj_req_method(void *j) { return ((hj_job_t *)j)->method; }
const char *hj_req_path(void *j) { return ((hj_job_t *)j)->path; }
const char *hj_req_query(void *j) { return ((hj_job_t *)j)->query; }
int hj_req_has_query(void *j) { return ((hj_job_t *)j)->query != NULL; }
const char *hj_req_authority(void *j) { return ((hj_job_t *)j)->authority; }
const char *hj_req_scheme(void *j) { return ((hj_job_t *)j)->scheme; }
const char *hj_req_remote_addr(void *j) { return ((hj_job_t *)j)->remote_addr; }
int hj_req_version(void *j) { return ((hj_job_t *)j)->version; }
int hj_req_server_port(void *j) { return ((hj_job_t *)j)->server_port; }
int hj_req_header_count(void *j) { return (int)((hj_job_t *)j)->nheaders; }
const char *hj_req_header_name(void *j, int i) { return ((hj_job_t *)j)->hnames[i]; }
const char *hj_req_header_value(void *j, int i) { return ((hj_job_t *)j)->hvalues[i]; }
int hj_req_has_body(void *j) { return ((hj_job_t *)j)->body != NULL; }
void *hj_req_body(void *j) { return ((hj_job_t *)j)->body; }
int64_t hj_req_body_len(void *j) { return (int64_t)((hj_job_t *)j)->body_len; }

int hj_job_cancelled(void *j)
{
    return atomic_load(&((hj_job_t *)j)->cancelled);
}

static void release_jolt_ref(hj_job_t *job)
{
    atomic_fetch_sub(&job->loop->srv->inflight, 1);
    job_decref(job);
}

static void set_head(hj_job_t *job, int mode, int status, const void *hdrs, int64_t hdrs_len)
{
    job->mode = mode;
    job->status = status;
    job->rhdrs_len = hdrs_len > 0 ? (size_t)hdrs_len : 0;
    job->rhdrs = malloc(job->rhdrs_len ? job->rhdrs_len : 1);
    if (job->rhdrs_len)
        memcpy(job->rhdrs, hdrs, job->rhdrs_len);
}

/* Answer with a complete response. Releases jolt's hold on the job. */
void hj_respond(void *j, int status, const void *hdrs, int64_t hdrs_len, const void *body, int64_t body_len)
{
    hj_job_t *job = j;
    set_head(job, HJ_MODE_FULL, status, hdrs, hdrs_len);
    job->rbody_len = body_len > 0 ? (size_t)body_len : 0;
    job->rbody = malloc(job->rbody_len ? job->rbody_len : 1);
    if (job->rbody_len)
        memcpy(job->rbody, body, job->rbody_len);
    pthread_mutex_lock(&job->mu);
    post_locked(job);
    pthread_mutex_unlock(&job->mu);
    release_jolt_ref(job);
}

/* Begin a streamed response; follow with hj_stream_write and hj_stream_end.
 * content_length is the body's length when known (it is then sent as
 * Content-Length and the writes must add up to it), or -1 for chunked. */
void hj_stream_start(void *j, int status, const void *hdrs, int64_t hdrs_len, int64_t content_length)
{
    hj_job_t *job = j;
    job->stream_len = content_length;
    set_head(job, HJ_MODE_STREAM, status, hdrs, hdrs_len);
    pthread_mutex_lock(&job->mu);
    post_locked(job);
    pthread_mutex_unlock(&job->mu);
}

/* Queue a chunk. Blocks while more than the high-water mark is unsent.
 * Returns 0, or -1 once the client has gone. */
int hj_stream_write(void *j, const void *data, int64_t len)
{
    hj_job_t *job = j;
    if (atomic_load(&job->cancelled))
        return -1;
    if (len <= 0)
        return 0;
    hj_chunk_t *c = malloc(sizeof(*c) + (size_t)len);
    c->next = NULL;
    c->len = (size_t)len;
    memcpy(c->data, data, (size_t)len);
    pthread_mutex_lock(&job->mu);
    while (job->q_bytes > HJ_STREAM_HIGH_WATER && !atomic_load(&job->cancelled) && !job->loop->dead) {
        struct timespec ts;
        clock_gettime(CLOCK_REALTIME, &ts);
        ts.tv_sec += 1;
        pthread_cond_timedwait(&job->cv, &job->mu, &ts);
    }
    if (atomic_load(&job->cancelled) || job->loop->dead) {
        pthread_mutex_unlock(&job->mu);
        free(c);
        return -1;
    }
    if (job->q_tail)
        job->q_tail->next = c;
    else
        job->q_head = c;
    job->q_tail = c;
    job->q_bytes += c->len;
    post_locked(job);
    pthread_mutex_unlock(&job->mu);
    return 0;
}

/* End a streamed response. With error set the response is cut off rather
 * than completed (no terminating chunk on HTTP/1.1, RST_STREAM on HTTP/2), so
 * the client can tell it was truncated. Releases jolt's hold on the job. */
void hj_stream_end(void *j, int error)
{
    hj_job_t *job = j;
    pthread_mutex_lock(&job->mu);
    job->q_closed = 1;
    job->q_error = error;
    post_locked(job);
    pthread_mutex_unlock(&job->mu);
    release_jolt_ref(job);
}
