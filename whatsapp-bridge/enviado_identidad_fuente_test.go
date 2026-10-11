package main

import (
	"os"
	"strings"
	"testing"
)

func leerFuentePrincipal(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile("main.go")
	if err != nil {
		t.Fatalf("read main.go: %v", err)
	}
	return string(b)
}

func recorteDelHandlerDeSend(t *testing.T, fuente string) string {
	t.Helper()
	i := strings.Index(fuente, `mux.HandleFunc("/api/send"`)
	if i < 0 {
		t.Fatalf("the /api/send handler moved")
	}
	j := strings.Index(fuente[i:], "\n\tmux.HandleFunc(")
	if j < 0 {
		return fuente[i:]
	}
	return fuente[i : i+j]
}
