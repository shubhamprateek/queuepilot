package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestAPIValidationAuthAndIdempotency(t *testing.T) {
	q := newQueue(t)
	const origin = "https://queue.example.test"
	const pass = "synthetic-local-test-only" // Test fixture, not a service secret.
	a := app{q: q, origin: origin, host: "queue.example.test", password: pass}
	call := func(method, path, body, key, auth, originHeader, site string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, origin+path, strings.NewReader(body))
		if auth != "" {
			req.SetBasicAuth("queuepilot", auth)
		}
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		if originHeader != "" {
			req.Header.Set("Origin", originHeader)
		}
		if site != "" {
			req.Header.Set("Sec-Fetch-Site", site)
		}
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		a.ServeHTTP(w, req)
		return w
	}
	valid := `{"kind":"word_count","input":"one two","fail_attempts":0}`
	for _, tc := range []struct {
		method, path, body, key, auth, origin, site string
		want                                        int
	}{
		{"GET", "/api/jobs", "", "", "", "", "", 401},
		{"GET", "/healthz", "", "", "", "", "", 200},
		{"POST", "/api/jobs", valid, "key", "", "", "", 401},
		{"POST", "/api/jobs", valid, "key", pass, "https://other.test", "", 403},
		{"POST", "/api/jobs", valid, "key", pass, origin, "cross-site", 403},
		{"POST", "/api/jobs", valid, "", pass, origin, "", 400},
		{"POST", "/api/jobs", `{"kind":"shell","input":"no","fail_attempts":0}`, "key", pass, origin, "", 400},
		{"POST", "/api/jobs", valid + " {}", "key", pass, origin, "", 400},
		{"POST", "/api/jobs", `{"kind":"word_count","Kind":"csv_count","input":"one","fail_attempts":0}`, "key", pass, origin, "", 400},
		{"POST", "/api/jobs", `{"kind":"word_count","input":"one","input":"two","fail_attempts":0}`, "key", pass, origin, "", 400},
		{"POST", "/api/jobs", "{\"kind\":\"word_count\",\"input\":\"" + string([]byte{0xff}) + "\"}", "key", pass, origin, "", 400},
		{"POST", "/api/jobs", `{"kind":"word_count","input":"one","unknown":true}`, "key", pass, origin, "", 400},
		{"POST", "/api/jobs", valid, "key", pass, origin, "same-origin", 201},
		{"POST", "/api/jobs", valid, "key", pass, origin, "same-origin", 200},
		{"POST", "/api/jobs", `{"kind":"word_count","input":"changed","fail_attempts":0}`, "key", pass, origin, "", 409},
		{"GET", "/api/jobs/1", "", "", pass, "", "", 200},
		{"GET", "/api/jobs/2", "", "", pass, "", "", 404},
		{"POST", "/api/jobs/1/redrive", `{"version":1,"Version":2}`, "", pass, origin, "same-origin", 400},
		{"POST", "/api/jobs/1/redrive", `{"version":1}`, "", pass, origin, "same-origin", 409},
		{"GET", "/", "", "", pass, "", "", 200},
	} {
		w := call(tc.method, tc.path, tc.body, tc.key, tc.auth, tc.origin, tc.site)
		if w.Code != tc.want {
			t.Fatalf("%s %s got %d want %d: %s", tc.method, tc.path, w.Code, tc.want, w.Body.String())
		}
		if w.Header().Get("Cache-Control") != "no-store" {
			t.Fatal("private response cacheable")
		}
	}
	if len(q.list()) != 1 {
		t.Fatal("unexpected extra jobs")
	}
	w := call("GET", "/api/jobs", "", "", pass, "", "")
	var listing struct {
		Jobs []Job `json:"jobs"`
	}
	if json.Unmarshal(w.Body.Bytes(), &listing) != nil || len(listing.Jobs) != 1 || listing.Jobs[0].Key != "key" {
		t.Fatal("list mismatch")
	}
	req := httptest.NewRequest("GET", "https://other.test/", nil)
	req.SetBasicAuth("queuepilot", pass)
	w = httptest.NewRecorder()
	a.ServeHTTP(w, req)
	if w.Code != 403 {
		t.Fatalf("unexpected host accepted: %d", w.Code)
	}
	req = httptest.NewRequest("POST", origin+"/api/jobs", strings.NewReader(valid))
	req.SetBasicAuth("queuepilot", pass)
	req.Header.Set("Idempotency-Key", "another")
	req.Header.Set("Content-Type", "text/plain")
	w = httptest.NewRecorder()
	a.ServeHTTP(w, req)
	if w.Code != 415 {
		t.Fatalf("non-JSON accepted: %d", w.Code)
	}
	req = httptest.NewRequest("POST", origin+"/api/jobs", strings.NewReader(`{"kind":"word_count","input":"`+strings.Repeat("a", 33000)+`"}`))
	req.SetBasicAuth("queuepilot", pass)
	req.Header.Set("Idempotency-Key", "another")
	req.Header.Set("Content-Type", "application/json")
	w = httptest.NewRecorder()
	a.ServeHTTP(w, req)
	if w.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversize body: %d", w.Code)
	}
}
func TestConfigurationRequiresProtectionForRemote(t *testing.T) {
	t.Setenv("QUEUEPILOT_LISTEN", "127.0.0.1:8080")
	t.Setenv("QUEUEPILOT_ORIGIN", "http://127.0.0.1:8080")
	t.Setenv("QUEUEPILOT_PASSWORD", "")
	if _, _, _, err := configuration(); err != nil {
		t.Fatal(err)
	}
	t.Setenv("QUEUEPILOT_LISTEN", "0.0.0.0:8080")
	if _, _, _, err := configuration(); err == nil {
		t.Fatal("remote no password accepted")
	}
	t.Setenv("QUEUEPILOT_ORIGIN", "https://queue.example.test")
	t.Setenv("QUEUEPILOT_PASSWORD", "synthetic-test-password")
	if _, _, _, err := configuration(); err != nil {
		t.Fatal(err)
	}
}
