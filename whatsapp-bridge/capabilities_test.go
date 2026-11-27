package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

const capTestToken = "supersecrettoken1234567890abcdef"

func capRequest(t *testing.T, method, path, authHeader, host string) *httptest.ResponseRecorder {
	t.Helper()
	handler := newRESTMux(newTestClient(&mockLIDStore{}), newTestMessageStore(t), 8080, capTestToken, nil)
	req := httptest.NewRequest(method, "http://127.0.0.1:8080"+path, nil)
	if host != "" {
		req.Host = host
	}
	if authHeader != "" {
		req.Header.Set("Authorization", authHeader)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

// CAPB-1: valid token → 200 and exactly the two capabilities, nothing else.
func TestCapabilities_ValidToken_ReturnsExactlyTwoCapabilities(t *testing.T) {
	rec := capRequest(t, http.MethodGet, "/api/capabilities", "Bearer "+capTestToken, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if got := rec.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("unexpected content type %q", got)
	}
	body := rec.Body.String()
	if body != `{"sender_jid":true,"send_message_id":true}` {
		t.Fatalf("unexpected body %q", body)
	}
	var m map[string]interface{}
	if err := json.Unmarshal([]byte(body), &m); err != nil {
		t.Fatalf("body is not JSON: %v", err)
	}
	if len(m) != 2 || m["sender_jid"] != true || m["send_message_id"] != true {
		t.Fatalf("unexpected fields: %#v", m)
	}
}

// CAPB-2: the body is constant — it does not depend on connection, QR or store state.
func TestCapabilities_BodyDoesNotLeakState(t *testing.T) {
	setCurrentQR("2@pairing-payload-that-must-never-leak")
	defer setCurrentQR("")
	rec := capRequest(t, http.MethodGet, "/api/capabilities", "Bearer "+capTestToken, "")
	body := rec.Body.String()
	for _, banned := range []string{"pairing-payload", "code", "connected", "pending", "@", "token", capTestToken, "status", "timestamp"} {
		if strings.Contains(body, banned) {
			t.Fatalf("capabilities body leaks %q: %q", banned, body)
		}
	}
}

// CAPB-3: rejected without token, with a wrong token, and with a foreign Host — like /api/health.
func TestCapabilities_RejectsLikeHealth(t *testing.T) {
	cases := []struct {
		name, auth, host string
		want             int
	}{
		{"sin token", "", "", http.StatusUnauthorized},
		{"token inválido", "Bearer xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx", "", http.StatusUnauthorized},
		{"esquema incorrecto", "Basic " + capTestToken, "", http.StatusUnauthorized},
		{"token más largo", "Bearer " + capTestToken + "x", "", http.StatusUnauthorized},
		{"host ajeno", "Bearer " + capTestToken, "evil.example.com:8080", http.StatusForbidden},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, path := range []string{"/api/capabilities", "/api/health"} {
				rec := capRequest(t, http.MethodGet, path, tc.auth, tc.host)
				if rec.Code != tc.want {
					t.Fatalf("%s: expected %d, got %d", path, tc.want, rec.Code)
				}
				if strings.Contains(rec.Body.String(), "sender_jid") {
					t.Fatalf("%s: rejected response leaks capabilities: %q", path, rec.Body.String())
				}
			}
		})
	}
}

// CAPB-4: only GET.
func TestCapabilities_OnlyGET(t *testing.T) {
	rec := capRequest(t, http.MethodPost, "/api/capabilities", "Bearer "+capTestToken, "")
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", rec.Code)
	}
}

// CAPB-5: /api/health keeps its shape (status, connected, timestamp) and its
// 503 when disconnected; the test client has no socket.
func TestCapabilities_HealthUnchanged(t *testing.T) {
	rec := capRequest(t, http.MethodGet, "/api/health", "Bearer "+capTestToken, "")
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 for a disconnected client, got %d", rec.Code)
	}
	var m map[string]interface{}
	if err := json.Unmarshal(rec.Body.Bytes(), &m); err != nil {
		t.Fatalf("health body not JSON: %v", err)
	}
	if m["status"] != "disconnected" || m["connected"] != false {
		t.Fatalf("unexpected health body: %#v", m)
	}
	if _, ok := m["timestamp"]; !ok || len(m) != 3 {
		t.Fatalf("health fields changed: %#v", m)
	}
}

// CAPB-6: /api/qr keeps its shape, with and without a pending QR, and its auth.
func TestCapabilities_QRUnchanged(t *testing.T) {
	rec := capRequest(t, http.MethodGet, "/api/qr", "", "")
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("/api/qr without token: expected 401, got %d", rec.Code)
	}

	setCurrentQR("")
	rec = capRequest(t, http.MethodGet, "/api/qr", "Bearer "+capTestToken, "")
	var m map[string]interface{}
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &m) != nil {
		t.Fatalf("/api/qr: code %d body %q", rec.Code, rec.Body.String())
	}
	if len(m) != 3 || m["pending"] != false || m["connected"] != false || m["code"] != nil {
		t.Fatalf("/api/qr without pending QR changed: %#v", m)
	}

	setCurrentQR("fake-qr")
	defer setCurrentQR("")
	rec = capRequest(t, http.MethodGet, "/api/qr", "Bearer "+capTestToken, "")
	m = nil
	if json.Unmarshal(rec.Body.Bytes(), &m) != nil || m["pending"] != true || m["code"] != "fake-qr" || len(m) != 3 {
		t.Fatalf("/api/qr with pending QR changed: %#v", m)
	}
}
