package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
)

func newMockSession(t *testing.T, agentCode, ownPhone, ownLID string) *AgentSession {
	t.Helper()
	ownID := types.NewJID(ownPhone, types.DefaultUserServer)
	dev := &store.Device{ID: &ownID}
	if ownLID != "" {
		dev.LID = types.NewJID(ownLID, types.HiddenUserServer)
	}
	client := &whatsmeow.Client{Store: dev}
	return &AgentSession{
		AgentCode:  agentCode,
		sessionDir: t.TempDir(),
		client:     client,
		jidByPhone: make(map[string]jidCacheEntry),
	}
}

func TestSamePhoneNumber(t *testing.T) {
	if !samePhoneNumber("5493874643825", "5493874643825") {
		t.Fatal("expected exact match")
	}
	if !samePhoneNumber("5493874643825", "543874643825") {
		t.Fatal("expected AR 549/54 match")
	}
	if !samePhoneNumber("5493874643825", "3874643825") {
		t.Fatal("expected AR 10-digit match")
	}
	if !samePhoneNumber("+54 9 387 464-3825", "03874643825") {
		t.Fatal("expected formatted AR match")
	}
	if samePhoneNumber("5493874643825", "5493874484511") {
		t.Fatal("different numbers must NOT match")
	}
	if samePhoneNumber("5493874643825", "5493875977777") {
		t.Fatal("different numbers must NOT match")
	}
}

func TestRememberPeerJIDRejectsPoisoning(t *testing.T) {
	s := newMockSession(t, "Matias_Gutierrez", "5493874643825", "111222333444555")

	// Attempt to poison agent's own phone with a third-party PN JID (Santiago Correa)
	thirdPartyPN := types.NewJID("5493874484511", types.DefaultUserServer)
	s.rememberPeerJID("5493874643825", thirdPartyPN)
	if jid, ok, _ := s.lookupPeerJID("5493874643825"); ok {
		t.Fatalf("expected poisoned own-phone PN mapping to be rejected, got %s", jid.String())
	}

	// Attempt to poison agent's own phone with a third-party LID JID
	thirdPartyLID := types.NewJID("999888777666555", types.HiddenUserServer)
	s.rememberPeerJID("5493874643825", thirdPartyLID)
	if jid, ok, _ := s.lookupPeerJID("5493874643825"); ok {
		t.Fatalf("expected poisoned own-phone LID mapping to be rejected, got %s", jid.String())
	}

	// Attempt to map phone A -> phone B @s.whatsapp.net
	s.rememberPeerJID("5493874484511", types.NewJID("5493875977777", types.DefaultUserServer))
	if jid, ok, _ := s.lookupPeerJID("5493874484511"); ok {
		t.Fatalf("expected cross-phone PN mapping to be rejected, got %s", jid.String())
	}

	// Valid mapping for a third-party contact works
	s.rememberPeerJID("5493874484511", thirdPartyPN)
	if jid, ok, _ := s.lookupPeerJID("5493874484511"); !ok || jid.User != "5493874484511" {
		t.Fatalf("expected valid mapping to succeed, got ok=%v jid=%s", ok, jid.String())
	}
}

func TestEnrichJIDsIsFromMeDoesNotUseOwnSender(t *testing.T) {
	s := newMockSession(t, "Matias_Gutierrez", "5493874643825", "111222333444555")

	// Simulate outgoing message from agent's phone to Santiago Correa (@s.whatsapp.net, RecipientAlt empty)
	info := types.MessageInfo{
		MessageSource: types.MessageSource{
			Chat:     types.NewJID("5493874484511", types.DefaultUserServer),
			Sender:   types.NewJID("5493874643825", types.DefaultUserServer),
			IsFromMe: true,
			IsGroup:  false,
		},
	}

	chatJID, senderPN, _ := s.enrichJIDs(info)
	if senderPN != "5493874484511" {
		t.Fatalf("expected recipient phone 5493874484511, got %q", senderPN)
	}
	if chatJID != "5493874484511@s.whatsapp.net" {
		t.Fatalf("expected chatJID 5493874484511@s.whatsapp.net, got %q", chatJID)
	}

	s.rememberInboundPeer(info, senderPN, chatJID)
	resolved := s.resolveSendJID(s.client, "5493874643825")
	if resolved.User == "5493874484511" {
		t.Fatalf("own phone must NEVER resolve to third-party contact, got %s", resolved.String())
	}
	if resolved.String() != "111222333444555@lid" {
		t.Fatalf("expected own LID 111222333444555@lid, got %s", resolved.String())
	}
}

func TestResolveSelfOnlyJID(t *testing.T) {
	s := newMockSession(t, "Matias_Gutierrez", "5493874643825", "111222333444555")

	// Rejects third-party phone
	if _, err := s.resolveSelfOnlyJID(s.client, "5493874484511"); err == nil {
		t.Fatal("expected error for third-party phone in self_only mode")
	}
	// Rejects third-party JID
	if _, err := s.resolveSelfOnlyJID(s.client, "999888777666555@lid"); err == nil {
		t.Fatal("expected error for third-party LID in self_only mode")
	}
	// Rejects group / broadcast JIDs
	if _, err := s.resolveSelfOnlyJID(s.client, "120363012345678901@g.us"); err == nil {
		t.Fatal("expected error for group JID in self_only mode")
	}
	if _, err := s.resolveSelfOnlyJID(s.client, "status@broadcast"); err == nil {
		t.Fatal("expected error for broadcast JID in self_only mode")
	}
	// Accepts own phone, own LID, and "self"
	for _, input := range []string{"5493874643825", "3874643825", "self", "", "111222333444555@lid"} {
		jid, err := s.resolveSelfOnlyJID(s.client, input)
		if err != nil {
			t.Fatalf("expected self_only to accept %q, got err: %v", input, err)
		}
		if jid.String() != "111222333444555@lid" {
			t.Fatalf("expected 111222333444555@lid for %q, got %s", input, jid.String())
		}
	}
}

func TestLoadJIDCacheRemovesLegacyPoisonedFile(t *testing.T) {
	s := newMockSession(t, "Matias_Gutierrez", "5493874643825", "")
	legacy := filepath.Join(s.sessionDir, "jid_cache.json")
	if err := os.WriteFile(legacy, []byte(`{"5493874643825":{"jid":"5493874484511@s.whatsapp.net","present":true}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	s.loadJIDCacheFromDisk()
	if _, err := os.Stat(legacy); !os.IsNotExist(err) {
		t.Fatal("expected legacy jid_cache.json to be deleted")
	}
	if jid, ok, _ := s.lookupPeerJID("5493874643825"); ok {
		t.Fatalf("expected empty cache after legacy purge, got %s", jid.String())
	}
}

func TestIsInternalSelfOnlyContent(t *testing.T) {
	positives := []string{
		"📊 *Resumen Agenda Productiva*\nHola *Sebastian*, este es tu progreso semanal:\n🎯 *Fórmula 10-1-3*",
		"Resumen del día martes\n_NoaTech — Tu asistente de productividad_ 🚀",
		"🤖 *Acción comercial detectada*\n_REMAX NOA · Asistente Comercial IA_",
	}
	for _, msg := range positives {
		if !isInternalSelfOnlyContent(msg) {
			t.Fatalf("expected internal self-only detection for: %q", msg)
		}
	}
	negatives := []string{
		"Hola Juan, te paso las propiedades que vimos hoy",
		"⏰ Recordatorio de Entrevista - REMAX NOA",
		"Buenas tardes, confirmamos la visita para mañana a las 17hs",
	}
	for _, msg := range negatives {
		if isInternalSelfOnlyContent(msg) {
			t.Fatalf("did NOT expect internal self-only detection for normal message: %q", msg)
		}
	}
}

func TestWireGuardBlocksAgendaProductivaToThirdParty(t *testing.T) {
	s := newMockSession(t, "Sebastian_Tais", "5493875241501", "240982159302763")
	agendaMsg := &waE2E.Message{
		Conversation: proto.String("📊 *Resumen Agenda Productiva*\nHola *Sebastian*\n🎯 *Fórmula 10-1-3*\n_NoaTech — Tu asistente de productividad_ 🚀"),
	}

	forbiddenTargets := []types.JID{
		types.NewJID("5493875393014", types.DefaultUserServer),
		types.NewJID("999888777666555", types.HiddenUserServer),
		types.NewJID("120363012345678901", types.GroupServer),
	}
	for _, target := range forbiddenTargets {
		_, err := s.sendWithHumanPacing(s.client, target, agendaMsg)
		if err == nil || !strings.Contains(err.Error(), "self_only wire guard blocked") {
			t.Fatalf("expected wire guard block for target %s, got err=%v", target.String(), err)
		}
	}
}


