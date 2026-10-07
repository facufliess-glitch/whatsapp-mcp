package main

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	waBin "go.mau.fi/whatsmeow/binary/proto"
	waCommon "go.mau.fi/whatsmeow/proto/waCommon"
	waProto "go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

// Quoted replies: the resolution of ContextInfo.Participant, and the native
// message object that carries it.
//
// These tests exist because the previous ones did not. The only coverage of
// quoted replies was TestSendHandler_QuotedReplyFields_PassedThrough, which
// POSTs a body with an empty recipient and asserts a 400 — it never looks at
// what the body turns into. Worse, its body carries
// "quoted_sender_jid":"1234@s.whatsapp.net", a full JID; the bridge's own
// messages.sender column stores a bare user part, so the only input the test
// ever exercised was the one that already worked. Every quoted reply the bridge
// sent in production was delivered and silently shown as an ordinary message,
// with the suite green.
//
// So the assertions below are on the waProto.Message itself.

const (
	// A phone user part, as messages.sender stores it.
	barePhone = "5491122334455"
	// A LID user part, as messages.sender stores it when the peer's LID cannot
	// be mapped to a phone (see TestHandleMessage_LIDWithoutMapping_SenderFallsBackToLID).
	bareLID = "123456789012345"
)

func phoneJID(user string) types.JID { return types.JID{User: user, Server: types.DefaultUserServer} }
func lidJID(user string) types.JID   { return types.JID{User: user, Server: types.HiddenUserServer} }
func groupJID(user string) types.JID { return types.JID{User: user, Server: types.GroupServer} }

// clientKnowing builds a test client whose LID store maps the given pairs.
func clientKnowing(pairs ...[2]types.JID) *whatsmeow.Client {
	m := &mockLIDStore{lidByPN: map[types.JID]types.JID{}, pnByLID: map[types.JID]types.JID{}}
	for _, p := range pairs {
		pn, lid := p[0], p[1]
		m.lidByPN[pn] = lid
		m.pnByLID[lid] = pn
	}
	return newTestClient(m)
}

// clientKnowingNothing has an empty LID store: no value maps in either direction.
func clientKnowingNothing() *whatsmeow.Client {
	return clientKnowing()
}

// ─────────── 1. El resolvedor ───────────

func TestResolveQuotedParticipant_BareSenderBecomesFullJID(t *testing.T) {
	// THE BUG. The bridge stores a bare user part and the caller sends it back;
	// before this change it went into ContextInfo.Participant verbatim and
	// WhatsApp dropped the quote without a word.
	//
	// The LID store knows this number as a phone, which is what makes "phone"
	// a demonstrated answer rather than a guess.
	client := clientKnowing([2]types.JID{phoneJID(barePhone), lidJID(bareLID)})

	got, err := resolveQuotedParticipant(client, barePhone, groupJID("1234567890-1111"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.String() != barePhone+"@s.whatsapp.net" {
		t.Errorf("Participant = %q, want %q", got.String(), barePhone+"@s.whatsapp.net")
	}
	if !strings.Contains(got.String(), "@") {
		t.Error("a Participant without a server is exactly the defect under test")
	}
}

func TestResolveQuotedParticipant_FullPhoneJIDPreserved(t *testing.T) {
	want := barePhone + "@s.whatsapp.net"
	got, err := resolveQuotedParticipant(clientKnowingNothing(), want, groupJID("1234567890-1111"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.String() != want {
		t.Errorf("Participant = %q, want %q unchanged", got.String(), want)
	}
}

func TestResolveQuotedParticipant_FullLIDPreserved(t *testing.T) {
	// A LID must NOT be rewritten to a phone JID: in a LID-addressed group the
	// participant WhatsApp knows is the LID.
	want := bareLID + "@lid"
	got, err := resolveQuotedParticipant(clientKnowingNothing(), want, groupJID("1234567890-1111"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.String() != want {
		t.Errorf("Participant = %q, want %q unchanged", got.String(), want)
	}
}

func TestResolveQuotedParticipant_BareLIDResolvedAsLID(t *testing.T) {
	// The store maps this value as a LID, so it is a LID — not a phone number
	// that happens to be long.
	client := clientKnowing([2]types.JID{phoneJID(barePhone), lidJID(bareLID)})

	got, err := resolveQuotedParticipant(client, bareLID, groupJID("1234567890-1111"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.String() != bareLID+"@lid" {
		t.Errorf("Participant = %q, want %q", got.String(), bareLID+"@lid")
	}
}

func TestResolveQuotedParticipant_AmbiguousBareValueFailsClosed(t *testing.T) {
	// The same digits map as a LID (to one person) and as a phone (to another).
	// Picking either would attribute the quote to somebody who may not have
	// written it, so it fails instead.
	const both = "999999999999"
	m := &mockLIDStore{
		lidByPN: map[types.JID]types.JID{phoneJID(both): lidJID("111111111111111")},
		pnByLID: map[types.JID]types.JID{lidJID(both): phoneJID("5491199999999")},
	}
	_, err := resolveQuotedParticipant(newTestClient(m), both, groupJID("1234567890-1111"))
	if !errors.Is(err, errQuotedParticipantUnresolvable) {
		t.Fatalf("ambiguous value must fail closed, got err=%v", err)
	}
	if !strings.Contains(err.Error(), "both") {
		t.Errorf("the error should say the value is ambiguous, got %q", err)
	}
}

func TestResolveQuotedParticipant_UnmappedBareValueInGroupFailsClosed(t *testing.T) {
	// A group chat JID says nothing about how its participants are addressed.
	// With no mapping there is no local evidence, so this is the case that is
	// NOT silently assumed to be a phone number.
	_, err := resolveQuotedParticipant(clientKnowingNothing(), barePhone, groupJID("1234567890-1111"))
	if !errors.Is(err, errQuotedParticipantUnresolvable) {
		t.Fatalf("an unmappable bare value in a group must fail closed, got err=%v", err)
	}
}

func TestResolveQuotedParticipant_BareValueInDMUsesChatAddressing(t *testing.T) {
	// A one-to-one chat carries its own addressing form, and its only other
	// author is the peer — that is evidence, not a guess.
	got, err := resolveQuotedParticipant(clientKnowingNothing(), barePhone, phoneJID(barePhone))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.String() != barePhone+"@s.whatsapp.net" {
		t.Errorf("Participant = %q, want the phone form", got.String())
	}

	got, err = resolveQuotedParticipant(clientKnowingNothing(), bareLID, lidJID(bareLID))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.String() != bareLID+"@lid" {
		t.Errorf("Participant = %q, want the LID form", got.String())
	}
}

func TestResolveQuotedParticipant_OwnAccountResolves(t *testing.T) {
	// The bridge stores our own outgoing messages under this account's phone
	// user part (see senderAltForMessage), so quoting ourselves in a group has
	// to work even with an empty LID store.
	client := newTestClientWithSelf(&mockLIDStore{}, phoneJID(barePhone))
	got, err := resolveQuotedParticipant(client, barePhone, groupJID("1234567890-1111"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.String() != barePhone+"@s.whatsapp.net" {
		t.Errorf("Participant = %q, want own phone JID", got.String())
	}
}

func TestResolveQuotedParticipant_InvalidInputsFailClosed(t *testing.T) {
	for _, raw := range []string{
		"",                   // nothing at all
		"   ",                // blank
		"nafta",              // a word: what a user answers, not an author
		"549-11-2233-4455",   // punctuation
		"5491122334455@g.us", // a GROUP: the chat, not the author
		"@s.whatsapp.net",    // no user part
		"not a jid@@@",       // unparseable
	} {
		if _, err := resolveQuotedParticipant(clientKnowingNothing(), raw, groupJID("1234567890-1111")); err == nil {
			t.Errorf("raw %q must be rejected, got no error", raw)
		} else if !errors.Is(err, errQuotedParticipantUnresolvable) {
			t.Errorf("raw %q: want errQuotedParticipantUnresolvable, got %v", raw, err)
		}
	}
}

func TestResolveQuotedParticipant_NeverGuessesFromDigitLength(t *testing.T) {
	// A long phone number and a short LID both exist. If resolution leaned on
	// length or a prefix, one of these two would come back with the wrong
	// server — and a Participant with the wrong server names nobody.
	const longPhone = "549112233445566"
	const shortLID = "12345678901"
	client := clientKnowing(
		[2]types.JID{phoneJID(longPhone), lidJID("777777777777777")},
		[2]types.JID{phoneJID("5491100000000"), lidJID(shortLID)},
	)

	got, err := resolveQuotedParticipant(client, longPhone, groupJID("1234567890-1111"))
	if err != nil || got.String() != longPhone+"@s.whatsapp.net" {
		t.Errorf("long phone resolved to %q (err=%v), want the phone form", got.String(), err)
	}
	got, err = resolveQuotedParticipant(client, shortLID, groupJID("1234567890-1111"))
	if err != nil || got.String() != shortLID+"@lid" {
		t.Errorf("short LID resolved to %q (err=%v), want the LID form", got.String(), err)
	}
}

// ─────────── 2. El objeto nativo que sale hacia WhatsApp ───────────

func TestApplyOutboundText_QuoteBuildsFullContextInfo(t *testing.T) {
	participant, err := resolveQuotedParticipant(
		clientKnowing([2]types.JID{phoneJID(barePhone), lidJID(bareLID)}),
		barePhone,
		groupJID("1234567890-1111"),
	)
	if err != nil {
		t.Fatalf("resolver: %v", err)
	}

	msg := &waProto.Message{}
	applyOutboundText(msg, "✅ Gasto registrado", "3AORIGINALSTANZA", participant, "Alois, pagué 45678", nil)

	if msg.Conversation != nil {
		t.Error("a quoted message must NOT be a plain Conversation: ContextInfo cannot ride on one")
	}
	ext := msg.ExtendedTextMessage
	if ext == nil {
		t.Fatal("want ExtendedTextMessage")
	}
	if ext.GetText() != "✅ Gasto registrado" {
		t.Errorf("Text = %q", ext.GetText())
	}
	ctx := ext.GetContextInfo()
	if ctx == nil {
		t.Fatal("want ContextInfo")
	}
	if ctx.GetStanzaID() != "3AORIGINALSTANZA" {
		t.Errorf("StanzaID = %q, want the quoted message id", ctx.GetStanzaID())
	}
	if ctx.GetParticipant() != barePhone+"@s.whatsapp.net" {
		t.Errorf("Participant = %q, want a full JID", ctx.GetParticipant())
	}
	if got := ctx.GetQuotedMessage().GetConversation(); got != "Alois, pagué 45678" {
		t.Errorf("QuotedMessage.Conversation = %q", got)
	}
}

func TestApplyOutboundText_QuoteAndMentionDoNotClobberEachOther(t *testing.T) {
	participant, err := resolveQuotedParticipant(clientKnowingNothing(), barePhone+"@s.whatsapp.net", groupJID("1234567890-1111"))
	if err != nil {
		t.Fatalf("resolver: %v", err)
	}
	mentions := []string{"5491100000000@s.whatsapp.net"}

	msg := &waProto.Message{}
	applyOutboundText(msg, "@5491100000000 mirá esto", "3AORIGINALSTANZA", participant, "el original", mentions)

	ctx := msg.ExtendedTextMessage.GetContextInfo()
	if ctx.GetStanzaID() == "" || ctx.GetParticipant() == "" || ctx.GetQuotedMessage() == nil {
		t.Error("the mention wiped part of the quote")
	}
	if len(ctx.GetMentionedJID()) != 1 || ctx.GetMentionedJID()[0] != mentions[0] {
		t.Errorf("the quote wiped the mention: MentionedJID = %v", ctx.GetMentionedJID())
	}
}

func TestApplyOutboundText_MentionOnlyCarriesNoQuote(t *testing.T) {
	msg := &waProto.Message{}
	applyOutboundText(msg, "@5491100000000 hola", "", noParticipant, "", []string{"5491100000000@s.whatsapp.net"})

	ctx := msg.ExtendedTextMessage.GetContextInfo()
	if ctx.StanzaID != nil || ctx.Participant != nil || ctx.QuotedMessage != nil {
		t.Error("a mention-only message must not carry quote fields")
	}
	if len(ctx.GetMentionedJID()) != 1 {
		t.Error("want the mention")
	}
}

func TestApplyOutboundText_PlainTextStaysConversation(t *testing.T) {
	msg := &waProto.Message{}
	applyOutboundText(msg, "hola", "", noParticipant, "", nil)
	if msg.GetConversation() != "hola" {
		t.Errorf("Conversation = %q", msg.GetConversation())
	}
	if msg.ExtendedTextMessage != nil {
		t.Error("a plain message should not become an ExtendedTextMessage")
	}
}

func TestApplyChatEphemeralSettings_PreservesTheQuote(t *testing.T) {
	// A disappearing-messages chat stamps its own fields on the SAME
	// ContextInfo. If that stamping replaced the object instead of merging into
	// it, every quote in an ephemeral chat would vanish — and the symptom would
	// be indistinguishable from the bug this file is about.
	participant, err := resolveQuotedParticipant(clientKnowingNothing(), barePhone+"@s.whatsapp.net", groupJID("1234567890-1111"))
	if err != nil {
		t.Fatalf("resolver: %v", err)
	}
	msg := &waProto.Message{}
	applyOutboundText(msg, "respuesta", "3AORIGINALSTANZA", participant, "el original", nil)

	applyChatEphemeralSettings(msg, ChatEphemeralSettings{Expiration: 604800, SettingTimestamp: 1760000000})

	ctx := msg.ExtendedTextMessage.GetContextInfo()
	if ctx.GetStanzaID() != "3AORIGINALSTANZA" {
		t.Error("ephemeral settings wiped StanzaID")
	}
	if ctx.GetParticipant() != barePhone+"@s.whatsapp.net" {
		t.Error("ephemeral settings wiped Participant")
	}
	if ctx.GetQuotedMessage().GetConversation() != "el original" {
		t.Error("ephemeral settings wiped QuotedMessage")
	}
	if ctx.GetExpiration() != 604800 {
		t.Error("the ephemeral settings themselves were not applied")
	}
}

// ─────────── 3. El cuerpo HTTP entrante ───────────

func TestSendHandler_BareQuotedSenderIsAcceptedNotRejected(t *testing.T) {
	// The form the bridge's own mirror hands out has to be accepted by the
	// endpoint. It reaches the send attempt and fails there for want of a
	// connection — 500, not the 400 the resolver returns when it refuses.
	const token = "supersecrettoken1234567890abcdef"
	client := clientKnowing([2]types.JID{phoneJID(barePhone), lidJID(bareLID)})
	handler := newRESTMux(client, newTestMessageStore(t), 8080, token, nil)

	body := `{"recipient":"1234567890-1111@g.us","message":"hola","quoted_message_id":"3AORIGINAL",` +
		`"quoted_sender_jid":"` + barePhone + `","quoted_content":"el original"}`
	resp := postSend(t, handler, token, body)

	if resp.Code == http.StatusBadRequest {
		t.Fatalf("a bare quoted_sender_jid must NOT be rejected: body=%s", resp.Body.String())
	}
}

func TestSendHandler_UnresolvableQuotedSenderReturns400AndSendsNothing(t *testing.T) {
	// Fail closed, and loudly: the caller is told, instead of believing it sent
	// a reply that WhatsApp will render as an ordinary message.
	const token = "supersecrettoken1234567890abcdef"
	handler := newRESTMux(clientKnowingNothing(), newTestMessageStore(t), 8080, token, nil)

	body := `{"recipient":"1234567890-1111@g.us","message":"hola","quoted_message_id":"3AORIGINAL",` +
		`"quoted_sender_jid":"nafta","quoted_content":"el original"}`
	resp := postSend(t, handler, token, body)

	if resp.Code != http.StatusBadRequest {
		t.Fatalf("want 400, got %d: %s", resp.Code, resp.Body.String())
	}
	if !strings.Contains(resp.Body.String(), "quoted_sender_jid") {
		t.Errorf("the error must name the offending field, got %s", resp.Body.String())
	}
}

func TestSendHandler_QuoteWithoutSenderReturns400(t *testing.T) {
	const token = "supersecrettoken1234567890abcdef"
	handler := newRESTMux(clientKnowingNothing(), newTestMessageStore(t), 8080, token, nil)

	body := `{"recipient":"1234567890-1111@g.us","message":"hola","quoted_message_id":"3AORIGINAL","quoted_content":"x"}`
	resp := postSend(t, handler, token, body)
	if resp.Code != http.StatusBadRequest {
		t.Fatalf("a quote with no author cannot render: want 400, got %d", resp.Code)
	}
}

func postSend(t *testing.T, handler http.Handler, token, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8080/api/send", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	resp := httptest.NewRecorder()
	handler.ServeHTTP(resp, req)
	return resp
}

// ─────────── 4. Guarda estructural ───────────

func TestStructural_ParticipantOnlyAssignedFromResolvedValue(t *testing.T) {
	// The compiler already blocks the original mistake: sendWhatsAppMessage
	// takes a resolvedParticipant, so handing it req.QuotedSenderJID does not
	// build. This guard covers what the compiler cannot — somebody assigning
	// ContextInfo.Participant from a string again, somewhere new.
	src, err := os.ReadFile("main.go")
	if err != nil {
		t.Fatalf("reading main.go: %v", err)
	}
	asignaciones := regexp.MustCompile(`(?m)^\s*ctx\.Participant\s*=\s*(.+)$`).FindAllStringSubmatch(string(src), -1)
	if len(asignaciones) != 1 {
		t.Fatalf("want exactly one assignment to ctx.Participant in the send path, found %d", len(asignaciones))
	}
	if got := strings.TrimSpace(asignaciones[0][1]); got != "proto.String(quotedParticipant.String())" {
		t.Errorf("ctx.Participant is assigned from %q; it may only come from the resolved value", got)
	}

	// And the raw request field must never reach the sender.
	if strings.Contains(string(src), "req.QuotedSenderJID, req.QuotedContent") {
		t.Error("req.QuotedSenderJID is being passed straight through to the send path again")
	}
}

// ─────────── 5. La identidad completa, desde el ingreso hasta la salida ───────────
//
// Resolver el servidor al momento de enviar siempre fue una reconstrucción: el
// dato existía al recibir el mensaje y se tiraba. Estas pruebas cubren la
// cadena entera —se recibe, se guarda entero, sale entero— que es lo que hace
// que un mensaje nuevo no pase por ninguna heurística.

// querySenderJID returns the sender_jid column, and whether it was non-NULL.
func querySenderJID(ms *MessageStore, chatJID string) (string, bool) {
	var s *string
	_ = ms.db.QueryRow("SELECT sender_jid FROM messages WHERE chat_jid = ? LIMIT 1", chatJID).Scan(&s)
	if s == nil {
		return "", false
	}
	return *s, true
}

func TestHandleMessage_PhoneSender_FullJIDPersisted(t *testing.T) {
	client := newTestClient(&mockLIDStore{})
	ms := newTestMessageStore(t)

	msg := buildTextMessage(phonePN, phonePN, types.EmptyJID, types.EmptyJID, false, "hola")
	handleMessage(client, ms, msg, testLogger())

	got, ok := querySenderJID(ms, phonePN.String())
	if !ok {
		t.Fatal("sender_jid is NULL for a message this bridge resolved itself")
	}
	if got != phonePN.String() {
		t.Errorf("sender_jid = %q, want %q", got, phonePN.String())
	}
	// The bare column keeps its historical shape: this is additive, and every
	// existing consumer keys on it.
	if bare := querySender(ms, phonePN.String()); bare != phonePN.User {
		t.Errorf("sender = %q, want the bare user part %q unchanged", bare, phonePN.User)
	}
}

func TestHandleMessage_LIDSender_PersistedAsLIDNotDegraded(t *testing.T) {
	// The peer is LID-only and nothing maps it. Before this column, the stored
	// identity was a bare LID user part indistinguishable from a phone number —
	// which is exactly the value no amount of later resolution can disambiguate.
	client := newTestClient(&mockLIDStore{})
	ms := newTestMessageStore(t)

	msg := buildTextMessage(phoneLID, phoneLID, types.EmptyJID, types.EmptyJID, false, "hola")
	handleMessage(client, ms, msg, testLogger())

	got, ok := querySenderJID(ms, phoneLID.String())
	if !ok {
		t.Fatal("sender_jid is NULL for a LID sender")
	}
	if got != phoneLID.String() {
		t.Errorf("sender_jid = %q, want the LID form %q — it must NOT be rewritten to a phone JID", got, phoneLID.String())
	}
}

func TestHandleMessage_SenderJIDMatchesTheBareColumn(t *testing.T) {
	// The two columns describe the same person. If they could disagree, a quote
	// built from one and validated against the other would attribute the
	// message to somebody else.
	client := newTestClient(&mockLIDStore{
		pnByLID: map[types.JID]types.JID{phoneLID: phonePN},
		lidByPN: map[types.JID]types.JID{phonePN: phoneLID},
	})
	ms := newTestMessageStore(t)

	msg := buildTextMessage(phoneLID, phoneLID, types.EmptyJID, types.EmptyJID, false, "hola")
	handleMessage(client, ms, msg, testLogger())

	full, ok := querySenderJID(ms, phonePN.String())
	if !ok {
		t.Fatal("sender_jid is NULL")
	}
	bare := querySender(ms, phonePN.String())
	parsed, err := types.ParseJID(full)
	if err != nil {
		t.Fatalf("sender_jid %q is not a JID: %v", full, err)
	}
	if parsed.User != bare {
		t.Errorf("sender_jid user part %q != sender %q — the two columns name different people", parsed.User, bare)
	}
}

func TestStoreMessage_HistoricalRowKeepsSenderJIDNull(t *testing.T) {
	// No backfill and no guessing: a row written before this column existed
	// stays NULL, and NULL is the signal that the identity is not known. The
	// alternative — inventing a server — would attribute a quote to somebody
	// who may not have written the message.
	ms := newTestMessageStore(t)
	if err := ms.StoreMessage("old", "1234567890-1111@g.us", barePhone, "", "texto viejo",
		timeFixture(), false, "", "", "", nil, nil, nil, 0, ""); err != nil {
		t.Fatalf("store: %v", err)
	}
	if _, ok := querySenderJID(ms, "1234567890-1111@g.us"); ok {
		t.Error("an empty senderJID must be stored as NULL, not as an empty string")
	}
}

func TestStoreMessage_ReStoreNeverClobbersAKnownJID(t *testing.T) {
	// The same message can be stored twice (live handling and then a history
	// sync that carries less information). The merge must keep what it knows.
	const chat = "1234567890-1111@g.us"
	ms := newTestMessageStore(t)
	if err := ms.StoreMessage("m1", chat, barePhone, barePhone+"@s.whatsapp.net", "hola",
		timeFixture(), false, "", "", "", nil, nil, nil, 0, ""); err != nil {
		t.Fatalf("first store: %v", err)
	}
	if err := ms.StoreMessage("m1", chat, barePhone, "", "hola",
		timeFixture(), false, "", "", "", nil, nil, nil, 0, ""); err != nil {
		t.Fatalf("second store: %v", err)
	}
	got, ok := querySenderJID(ms, chat)
	if !ok || got != barePhone+"@s.whatsapp.net" {
		t.Errorf("sender_jid = %q (present=%v); a later write with no JID must not erase a known one", got, ok)
	}
}

// ─────────── 6. Costo: el campo viaja en el INSERT que ya existía ───────────

func TestStructural_SenderJIDWritesNoExtraStatement(t *testing.T) {
	// "Zero additional round trips" is a property of the code, so it is asserted
	// against the code: StoreMessage must still issue exactly one statement, and
	// that statement must be the INSERT that now carries sender_jid.
	src, err := os.ReadFile("main.go")
	if err != nil {
		t.Fatalf("reading main.go: %v", err)
	}
	cuerpo := funcBody(string(src), "func (store *MessageStore) StoreMessage(")
	if cuerpo == "" {
		t.Fatal("could not isolate StoreMessage")
	}
	if n := strings.Count(cuerpo, "store.db.Exec("); n != 1 {
		t.Errorf("StoreMessage issues %d Exec calls, want exactly 1", n)
	}
	for _, prohibido := range []string{"store.db.Query(", "store.db.QueryRow(", "store.db.Begin("} {
		if strings.Contains(cuerpo, prohibido) {
			t.Errorf("StoreMessage must not call %s: the column rides along in the INSERT, it does not cost a trip", prohibido)
		}
	}
	if !strings.Contains(cuerpo, "sender_jid") {
		t.Error("sender_jid is not written by StoreMessage's own statement")
	}
}

// funcBody returns the source of the function whose declaration starts with
// decl, up to the closing brace in column 0.
func funcBody(src, decl string) string {
	i := strings.Index(src, decl)
	if i < 0 {
		return ""
	}
	rest := src[i:]
	if j := strings.Index(rest, "\n}\n"); j >= 0 {
		return rest[:j]
	}
	return rest
}

func timeFixture() time.Time { return time.Unix(1760000000, 0) }

func TestHandleHistorySync_FullJIDPersisted(t *testing.T) {
	// El cuarto camino de persistencia. Una mutación que lo dejara sin escribir
	// no la detectaba nadie: la prueba existente de history sync mira `sender` y
	// no la identidad completa.
	chatJID := phonePN.String()
	participantLID := types.JID{User: "445566778899", Server: types.HiddenUserServer}
	participantPhone := types.JID{User: "11234567890", Server: types.DefaultUserServer}

	client := newTestClientWithSelf(&mockLIDStore{
		pnByLID: map[types.JID]types.JID{participantLID: participantPhone},
	}, selfPhone)
	ms := newTestMessageStore(t)

	historySync := &events.HistorySync{
		Data: &waBin.HistorySync{
			SyncType: waBin.HistorySync_RECENT.Enum(),
			Conversations: []*waBin.Conversation{
				{
					ID: proto.String(chatJID),
					Messages: []*waBin.HistorySyncMsg{
						{
							Message: &waBin.WebMessageInfo{
								Key: &waCommon.MessageKey{
									ID:          proto.String("hist-jid-001"),
									FromMe:      proto.Bool(false),
									Participant: proto.String(participantLID.String()),
								},
								MessageTimestamp: proto.Uint64(uint64(timeFixture().Unix())),
								Message:          &waProto.Message{Conversation: proto.String("history payload")},
							},
						},
					},
				},
			},
		},
	}

	handleHistorySync(client, ms, historySync, testLogger())

	got, ok := querySenderJID(ms, chatJID)
	if !ok {
		t.Fatal("history sync did not persist sender_jid")
	}
	if got != participantPhone.String() {
		t.Errorf("sender_jid = %q, want the resolved phone JID %q", got, participantPhone.String())
	}
}
