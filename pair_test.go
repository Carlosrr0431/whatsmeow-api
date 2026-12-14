package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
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

func TestStatusDataFromInfoIncludesPasskeyFields(t *testing.T) {
	data := statusDataFromInfo(SessionStatusInfo{
		AgentCode:       "AGENTE_1",
		Status:          "need_scan",
		PasskeyRequired: true,
		PasskeyCode:     "WXYZ-1234",
		PasskeySkipUX:   false,
		PasskeyError:    "invalid assertion",
	})
	if data["passkey_required"] != true {
		t.Fatalf("expected passkey_required=true, got %#v", data["passkey_required"])
	}
	if data["passkey_code"] != "WXYZ-1234" {
		t.Fatalf("expected passkey_code=WXYZ-1234, got %#v", data["passkey_code"])
	}
	if data["passkey_skip_handoff"] != false {
		t.Fatalf("expected passkey_skip_handoff=false, got %#v", data["passkey_skip_handoff"])
	}
	if data["passkey_error"] != "invalid assertion" {
		t.Fatalf("expected passkey_error, got %#v", data["passkey_error"])
	}
}

func TestWaitPasskeyOutcomeSurfacesErrorImmediately(t *testing.T) {
	s := &AgentSession{
		AgentCode:  "test_agent",
		passkeyErr: "challenge expired",
	}
	start := time.Now()
	code, skip, ready, errMsg := s.WaitPasskeyOutcome(3 * time.Second)
	if time.Since(start) > 500*time.Millisecond {
		t.Fatalf("WaitPasskeyOutcome should return immediately on error, took %s", time.Since(start))
	}
	if code != "" || skip || ready || errMsg != "challenge expired" {
		t.Fatalf("unexpected outcome: code=%q skip=%v ready=%v err=%q", code, skip, ready, errMsg)
	}

	s.passkeyErr = ""
	s.passkeyCode = "1234-ABCD"
	s.passkeySkip = false
	s.passkeyReady = true
	code, skip, ready, errMsg = s.WaitPasskeyOutcome(1 * time.Second)
	if code != "1234-ABCD" || skip || !ready || errMsg != "" {
		t.Fatalf("unexpected confirmation outcome: code=%q skip=%v ready=%v err=%q", code, skip, ready, errMsg)
	}
}

func TestPasskeyOptionsExpiredSocketReturnsConflict(t *testing.T) {
	s := &AgentSession{AgentCode: "test_agent"}
	app := &App{
		manager: &SessionManager{
			sessions: map[string]*AgentSession{"test_agent": s},
		},
	}
	body := bytes.NewBufferString(`{"agent_code":"test_agent"}`)
	req := httptest.NewRequest(http.MethodPost, "/api/session/passkey/options", body)
	rec := httptest.NewRecorder()
	app.handlePasskeyOptions(rec, req)

	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409 Conflict when socket is closed, got %d (%s)", rec.Code, rec.Body.String())
	}
	var resp APIResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("invalid json response: %v", err)
	}
	if resp.Success {
		t.Fatal("expected success=false when socket expired")
	}
	m, _ := resp.Data.(map[string]interface{})
	if m["expired"] != true {
		t.Fatalf("expected data.expired=true, got %#v", m)
	}
}

func TestPasskeyStopsQREmitter(t *testing.T) {
	s := &AgentSession{AgentCode: "test_agent", qrGen: 1}
	s.mu.Lock()
	s.startQREmitterLocked(1, []string{"qr1", "qr2"})
	if s.qrCode != "qr1" || s.qrStop == nil {
		s.mu.Unlock()
		t.Fatalf("expected qr1 and active qrStop, got qr=%q stop=%v", s.qrCode, s.qrStop)
	}
	s.passkeyPubKey = &types.WebAuthnPublicKey{RelyingPartID: "whatsapp.com"}
	s.passkeyReqAt = time.Now()
	s.qrCode = ""
	s.stopQREmitterLocked()
	s.mu.Unlock()

	if s.qrStop != nil {
		t.Fatal("expected qrStop to be nil after stopping emitter")
	}
	if !s.passkeyRequestLiveLocked() {
		t.Fatal("expected passkey request to stay live after stopping QR emitter")
	}
}
