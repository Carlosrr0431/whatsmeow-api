package main

import (
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
)

func TestDigitsOnly(t *testing.T) {
	if got := digitsOnly("+54 9 381 555-1234"); got != "5493815551234" {
		t.Fatalf("got %q", got)
	}
	if got := digitsOnly(""); got != "" {
		t.Fatalf("got %q", got)
	}
}

func TestPairDisplayName(t *testing.T) {
	cases := []struct {
		in, want string
		kind     whatsmeow.PairClientType
	}{
		{"", "Chrome (Linux)", whatsmeow.PairClientChrome},
		{"REMAX CRM", "Chrome (Linux)", whatsmeow.PairClientChrome},
		{"Chrome (Android)", "Chrome (Linux)", whatsmeow.PairClientChrome},
		{"Firefox (Windows)", "Firefox (Windows)", whatsmeow.PairClientFirefox},
		{"  Safari (Mac OS) ", "Safari (Mac OS)", whatsmeow.PairClientSafari},
		{"Edge (Linux)", "Edge (Linux)", whatsmeow.PairClientEdge},
	}
	for _, tc := range cases {
		got := pairDisplayName(tc.in)
		if got != tc.want {
			t.Fatalf("%q: got %q want %q", tc.in, got, tc.want)
		}
		if kind := pairClientType(got); kind != tc.kind {
			t.Fatalf("%q: type %q want %q", tc.in, kind, tc.kind)
		}
	}
}

func TestQREventEndsPairing(t *testing.T) {
	if !qrEventEndsPairing("timeout") || !qrEventEndsPairing("success") || !qrEventEndsPairing("err-client-outdated") {
		t.Fatal("terminal events should end pairing")
	}
	if qrEventEndsPairing("code") || qrEventEndsPairing("passkey-request") {
		t.Fatal("qr rotation and passkey must keep the pairing code")
	}
}

func TestPasskeyRequestLifecycle(t *testing.T) {
	s := &AgentSession{AgentCode: "test_agent"}
	if s.passkeyRequestLiveLocked() {
		t.Fatal("empty session must not have live passkey")
	}
	s.passkeyPubKey = &types.WebAuthnPublicKey{RelyingPartID: "whatsapp.com"}
	s.passkeyReqAt = time.Now()
	if !s.passkeyRequestLiveLocked() {
		t.Fatal("fresh passkey request must be live")
	}
	s.passkeyReqAt = time.Now().Add(-6 * time.Minute)
	if s.passkeyRequestLiveLocked() {
		t.Fatal("expired passkey request must not be live")
	}
	s.passkeyReqAt = time.Now()
	s.passkeyCode = "ABCD-1234"
	s.passkeyReady = true
	s.passkeyErr = "boom"
	s.clearPasskeyLocked()
	if s.passkeyPubKey != nil || s.passkeyCode != "" || s.passkeyReady || s.passkeyErr != "" {
		t.Fatal("clearPasskeyLocked must clear all passkey state")
	}
}
