package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"embed"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"mime"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"
)

//go:embed web/index.html web/app.js web/style.css
var assets embed.FS

func execute(j Job) (int, string) {
	if j.Attempts <= j.Spec.FailAttempts {
		return 0, "simulated transient failure"
	}
	switch j.Spec.Kind {
	case "word_count":
		return len(strings.Fields(j.Spec.Input)), ""
	case "csv_count":
		reader := csv.NewReader(strings.NewReader(j.Spec.Input))
		count := 0
		for {
			_, err := reader.Read()
			if err == io.EOF {
				return count, ""
			}
			if err != nil {
				return 0, "invalid CSV (records must have consistent fields)"
			}
			count++
		}
	default:
		return 0, "unsupported task"
	}
}

const (
	storeTimeout   = 3 * time.Second
	workerInterval = 250 * time.Millisecond
)

func worker(ctx context.Context, q queueStore) {
	wait := workerInterval
	for {
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		op, cancel := context.WithTimeout(ctx, storeTimeout)
		j, ok, err := q.claimJob(op)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			// Back off on a dependency outage rather than continuously
			// flooding the primary or logs. A lost claim response leaves
			// a lease for later recovery, not an automatic replay.
			if wait == workerInterval {
				log.Print("queue claim unavailable")
			}
			wait = min(wait*2, 4*time.Second)
			continue
		}
		wait = workerInterval
		if !ok {
			continue
		}
		n, why := execute(j)
		op, cancel = context.WithTimeout(ctx, storeTimeout)
		err = q.finishJob(op, j.ID, j.Version, n, why)
		cancel()
		if err != nil && ctx.Err() == nil {
			log.Print("queue finish unconfirmed or stale")
			wait = 2 * time.Second
		}
	}
}
func equal(a, b string) bool {
	x, y := sha256.Sum256([]byte(a)), sha256.Sum256([]byte(b))
	return subtle.ConstantTimeCompare(x[:], y[:]) == 1
}

type app struct {
	q                      queueStore
	origin, host, password string
	apiSlots               chan struct{}
}

func jsonReply(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
func errorReply(w http.ResponseWriter, status int, message string) {
	jsonReply(w, status, map[string]string{"error": message})
}

// Database outages and timeouts must not masquerade as missing jobs or
// successful empty lists. Never expose database errors or retry a write
// with an ambiguous commit result.
func storageError(w http.ResponseWriter, message string) {
	errorReply(w, http.StatusServiceUnavailable, message)
}

// Reject ambiguous object fields before the typed decoder accepts them.
// Duplicate names and case aliases otherwise silently choose the last value,
// undermining idempotency and version-guarded actions.
func unambiguousObject(raw []byte) bool {
	if !utf8.Valid(raw) {
		return false
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	tok, err := d.Token()
	if err != nil || tok != json.Delim('{') {
		return false
	}
	seen := make(map[string]bool)
	for d.More() {
		key, err := d.Token()
		name, ok := key.(string)
		if err != nil || !ok || seen[strings.ToLower(name)] {
			return false
		}
		seen[strings.ToLower(name)] = true
		var value json.RawMessage
		if d.Decode(&value) != nil {
			return false
		}
	}
	if tok, err := d.Token(); err != nil || tok != json.Delim('}') {
		return false
	}
	_, err = d.Token()
	return err == io.EOF
}

func decode(w http.ResponseWriter, r *http.Request, dst any) bool {
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" {
		errorReply(w, 415, "use application/json")
		return false
	}
	r.Body = http.MaxBytesReader(w, r.Body, 32<<10)
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			errorReply(w, 413, "request exceeds 32 KiB")
		} else {
			errorReply(w, 400, "invalid JSON request")
		}
		return false
	}
	if !unambiguousObject(raw) {
		errorReply(w, 400, "send one unambiguous UTF-8 JSON object")
		return false
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if err := d.Decode(dst); err != nil {
		errorReply(w, 400, "invalid JSON request")
		return false
	}
	return true
}
func (a app) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h := w.Header()
	h.Set("Cache-Control", "no-store")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Referrer-Policy", "no-referrer")
	h.Set("X-Frame-Options", "DENY")
	h.Set("Content-Security-Policy", "default-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'")
	if !strings.EqualFold(a.host, r.Host) {
		errorReply(w, 403, "unexpected host")
		return
	}
	if r.URL.Path == "/healthz" || r.URL.Path == "/readyz" {
		if r.Method != http.MethodGet {
			h.Set("Allow", "GET")
			errorReply(w, 405, "method not allowed")
			return
		}
		if r.URL.Path == "/readyz" {
			ctx, cancel := context.WithTimeout(r.Context(), time.Second)
			defer cancel()
			if (a.apiSlots != nil && len(a.apiSlots) == cap(a.apiSlots)) || a.q.ready(ctx) != nil {
				errorReply(w, 503, "not ready")
				return
			}
		}
		jsonReply(w, 200, map[string]string{"status": "ok"})
		return
	}
	if a.password != "" {
		u, p, ok := r.BasicAuth()
		if !ok || !equal(u, "queuepilot") || !equal(p, a.password) {
			h.Set("WWW-Authenticate", `Basic realm="QueuePilot", charset="UTF-8"`)
			errorReply(w, 401, "authentication required")
			return
		}
	}
	if r.Method == "POST" {
		if origin := r.Header.Get("Origin"); origin != "" && origin != a.origin {
			errorReply(w, 403, "unexpected origin")
			return
		}
		if site := r.Header.Get("Sec-Fetch-Site"); site != "" && site != "same-origin" {
			errorReply(w, 403, "cross-origin mutation denied")
			return
		}
	}
	if r.URL.Path == "/api/jobs" || strings.HasPrefix(r.URL.Path, "/api/jobs/") {
		if a.apiSlots != nil {
			select {
			case a.apiSlots <- struct{}{}:
				defer func() { <-a.apiSlots }()
			default:
				h.Set("Retry-After", "1")
				errorReply(w, 503, "service busy")
				return
			}
		}
		ctx, cancel := context.WithTimeout(r.Context(), storeTimeout)
		defer cancel()
		r = r.WithContext(ctx)
	}
	if r.URL.Path == "/api/jobs" {
		switch r.Method {
		case "GET":
			jobs, err := a.q.listJobs(r.Context())
			if err != nil {
				storageError(w, "queue unavailable")
				return
			}
			jsonReply(w, 200, map[string]any{"jobs": jobs, "capacity": maxJobs, "max_attempts": maxAttempts, "max_redrives": maxRedrives, "diagnostics": summarizeQueue(jobs)})
		case "POST":
			var spec Spec
			if !decode(w, r, &spec) {
				return
			}
			key := r.Header.Values("Idempotency-Key")
			if len(key) != 1 || !keyPattern.MatchString(key[0]) {
				errorReply(w, 400, "supply exactly one valid Idempotency-Key")
				return
			}
			if err := spec.validate(); err != nil {
				errorReply(w, 400, err.Error())
				return
			}
			j, reused, err := a.q.submitJob(r.Context(), key[0], spec)
			if err != nil {
				if errors.Is(err, errConflict) || errors.Is(err, errCapacity) {
					errorReply(w, 409, err.Error())
				} else {
					storageError(w, "job submission unconfirmed")
				}
				return
			}
			status := 201
			if reused {
				status = 200
			}
			h.Set("Location", fmt.Sprintf("/api/jobs/%d", j.ID))
			jsonReply(w, status, map[string]any{"job": j, "reused": reused})
		default:
			h.Set("Allow", "GET, POST")
			errorReply(w, 405, "method not allowed")
		}
		return
	}
	if strings.HasPrefix(r.URL.Path, "/api/jobs/") {
		raw, redrive := strings.CutSuffix(strings.TrimPrefix(r.URL.Path, "/api/jobs/"), "/redrive")
		id, err := strconv.Atoi(raw)
		if err != nil || id < 1 || id > math.MaxInt32 || strconv.Itoa(id) != raw {
			errorReply(w, 404, "job not found")
			return
		}
		if redrive && r.Method == "POST" {
			var body struct {
				Version int `json:"version"`
			}
			if !decode(w, r, &body) {
				return
			}
			if body.Version < 1 {
				errorReply(w, 400, "supply the last observed version")
				return
			}
			j, err := a.q.redriveJob(r.Context(), id, body.Version)
			if err != nil {
				switch {
				case errors.Is(err, errNotFound):
					errorReply(w, 404, err.Error())
				case errors.Is(err, errState):
					errorReply(w, 409, err.Error())
				default:
					storageError(w, "redrive unconfirmed")
				}
				return
			}
			jsonReply(w, 200, map[string]any{"job": j})
			return
		}
		if !redrive && r.Method == "GET" {
			j, err := a.q.getJob(r.Context(), id)
			if err != nil {
				if errors.Is(err, errNotFound) {
					errorReply(w, 404, "job not found")
				} else {
					storageError(w, "queue unavailable")
				}
				return
			}
			jsonReply(w, 200, map[string]any{"job": j})
			return
		}
		if redrive {
			h.Set("Allow", "POST")
		} else {
			h.Set("Allow", "GET")
		}
		errorReply(w, 405, "method not allowed")
		return
	}
	file, contentType := "", ""
	switch r.URL.Path {
	case "/":
		file, contentType = "index.html", "text/html; charset=utf-8"
	case "/app.js":
		file, contentType = "app.js", "text/javascript; charset=utf-8"
	case "/style.css":
		file, contentType = "style.css", "text/css; charset=utf-8"
	default:
		errorReply(w, 404, "not found")
		return
	}
	if r.Method != "GET" && r.Method != "HEAD" {
		h.Set("Allow", "GET, HEAD")
		errorReply(w, 405, "method not allowed")
		return
	}
	b, err := assets.ReadFile("web/" + file)
	if err != nil {
		errorReply(w, 500, "asset unavailable")
		return
	}
	h.Set("Content-Type", contentType)
	h.Set("Content-Length", strconv.Itoa(len(b)))
	if r.Method == "GET" {
		_, _ = w.Write(b)
	}
}
func env(key, def string) string {
	if s := os.Getenv(key); s != "" {
		return s
	}
	return def
}
func configuration() (listen, origin, password string, err error) {
	listen = env("QUEUEPILOT_LISTEN", "127.0.0.1:8080")
	origin = env("QUEUEPILOT_ORIGIN", "http://127.0.0.1:8080")
	password = os.Getenv("QUEUEPILOT_PASSWORD")
	host, _, e := net.SplitHostPort(listen)
	if e != nil {
		return "", "", "", errors.New("QUEUEPILOT_LISTEN must be host:port")
	}
	u, e := url.Parse(origin)
	if e != nil || u.Hostname() == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" || u.ForceQuery || (u.Scheme != "http" && u.Scheme != "https") {
		return "", "", "", errors.New("QUEUEPILOT_ORIGIN must be an exact HTTP(S) origin")
	}
	addr := net.ParseIP(host)
	local := addr != nil && addr.IsLoopback()
	ip := net.ParseIP(u.Hostname())
	localOrigin := ip != nil && ip.IsLoopback()
	if !local || !localOrigin {
		if u.Scheme != "https" || len(password) < 16 {
			return "", "", "", errors.New("non-loopback use requires HTTPS origin and password of at least 16 bytes")
		}
	}
	if password != "" && len(password) < 16 {
		return "", "", "", errors.New("password must be at least 16 bytes")
	}
	return listen, origin, password, nil
}
func main() {
	listen, origin, password, err := configuration()
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	q, closeStore, err := configureStore(ctx, env("QUEUEPILOT_DATA", "data/queue.json"), os.Getenv("QUEUEPILOT_POSTGRES_URL"))
	if err != nil {
		log.Fatal("open queue: ", err)
	}
	defer closeStore()
	u, _ := url.Parse(origin)
	listener, err := net.Listen("tcp", listen)
	if err != nil {
		log.Fatal("listen: ", err)
	}
	done := make(chan struct{})
	go func() { worker(ctx, q); close(done) }()
	server := http.Server{Addr: listen, Handler: app{q: q, origin: origin, host: u.Host, password: password, apiSlots: make(chan struct{}, 16)},
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10}
	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			_ = server.Close()
		}
	}()
	log.Print("QueuePilot listening on ", listen)
	if err := server.Serve(listener); err != nil && err != http.ErrServerClosed {
		log.Print("server stopped: ", err)
		stop()
		<-done
		<-shutdownDone
		os.Exit(1)
	}
	stop()
	<-done
	<-shutdownDone
}
