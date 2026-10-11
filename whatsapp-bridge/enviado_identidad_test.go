package main

import (
	"encoding/json"
	"strings"
	"testing"
)

// The contract of /api/send after P2-CB: on success the response names the
// message WhatsApp accepted, verbatim; when the bridge cannot name it, the
// fields are absent rather than empty, and nothing is fabricated.

func TestSendResponseCarriesIdentityOnSuccess(t *testing.T) {
	raw, err := json.Marshal(SendMessageResponse{
		Success: true,
		Message: "Message sent to 123@g.us",
		ID:      "3EB0ABCDEF1234567890",
		ChatJID: "123@g.us",
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var back map[string]any
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if back["id"] != "3EB0ABCDEF1234567890" {
		t.Fatalf("the id has to travel verbatim, got %v", back["id"])
	}
	if back["chat_jid"] != "123@g.us" {
		t.Fatalf("the chat has to travel verbatim, got %v", back["chat_jid"])
	}
}

func TestSendResponseOmitsIdentityWhenUnknown(t *testing.T) {
	// Absence is the signal. An empty string would be a value a caller could
	// store and later try to match against a real id.
	raw, err := json.Marshal(SendMessageResponse{Success: true, Message: "sent, id unavailable"})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	texto := string(raw)
	if strings.Contains(texto, `"id"`) || strings.Contains(texto, `"chat_jid"`) {
		t.Fatalf("an unknown identity must not appear as a field at all: %s", texto)
	}
}

func TestSendResponseOmitsIdentityOnFailure(t *testing.T) {
	raw, err := json.Marshal(SendMessageResponse{Success: false, Message: "Not connected to WhatsApp"})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if strings.Contains(string(raw), `"id"`) {
		t.Fatalf("a failed send cannot report an identity: %s", raw)
	}
}

// Structural: the send path must not log the identity it now knows. A message
// id and a JID are the kind of thing these logs exist to keep out.
func TestSendDoesNotLogTheIdentity(t *testing.T) {
	fuente := leerFuentePrincipal(t)
	bloque := recorteDelHandlerDeSend(t, fuente)
	for _, prohibido := range []string{"sent.ID)", "sent.ChatJID)", "sent.ID,", "sent.ChatJID,"} {
		for _, linea := range strings.Split(bloque, "\n") {
			if strings.Contains(linea, "Printf") && strings.Contains(linea, prohibido) {
				t.Fatalf("the identity must not reach a log line: %s", strings.TrimSpace(linea))
			}
		}
	}
	if !strings.Contains(bloque, "has_id=%v") {
		t.Fatalf("the log should say whether an id exists, without saying which")
	}
}
