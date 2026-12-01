package main

import (
	"net/http"
	"strings"
	"testing"

	"go.mau.fi/whatsmeow/store"
)

// WMV-1: el cliente no puede volver a anunciarse con una versión que WhatsApp ya
// rechazó con «Client outdated (405)» (2026-12-01: 2.3000.1044142122).
func TestWhatsmeowVersion_NewerThanRejected(t *testing.T) {
	rechazada := store.WAVersionContainer{2, 3000, 1044142122}
	actual := store.GetWAVersion()
	if !rechazada.LessThan(actual) {
		t.Fatalf("la versión de cliente %s no es posterior a la rechazada %s", actual, rechazada)
	}
}

// QRS-1: /api/qr rechaza igual que /api/health un token inválido, un esquema
// incorrecto y un Host ajeno, y la respuesta rechazada no filtra el código.
func TestQR_RejectsInvalidAuthAndForeignHost(t *testing.T) {
	setCurrentQR("2@pairing-payload-that-must-never-leak")
	defer setCurrentQR("")
	cases := []struct {
		name, auth, host string
		want             int
	}{
		{"token inválido", "Bearer xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx", "", http.StatusUnauthorized},
		{"esquema incorrecto", "Basic " + capTestToken, "", http.StatusUnauthorized},
		{"host ajeno", "Bearer " + capTestToken, "evil.example.com:8080", http.StatusForbidden},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := capRequest(t, http.MethodGet, "/api/qr", tc.auth, tc.host)
			if rec.Code != tc.want {
				t.Fatalf("expected %d, got %d", tc.want, rec.Code)
			}
			if body := rec.Body.String(); len(body) > 0 && (strings.Contains(body, "pairing-payload") || strings.Contains(body, "code")) {
				t.Fatalf("rejected /api/qr leaks the code: %q", body)
			}
		})
	}
}
