package main

import (
	"testing"

	"go.mau.fi/whatsmeow"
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
