package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func TestShouldPersistFailedWebhook(t *testing.T) {
	mustPersist := []string{
		"messages.upsert",
		"messages.button",
		"messages.list",
		"messages.poll",
		"messages.reaction",
		"messages.deleted",
		"messages.edit",
	}
	for _, ev := range mustPersist {
		if !shouldPersistFailedWebhook(ev) {
			t.Fatalf("expected event %s to persist on failure", ev)
		}
	}
	skipPersist := []string{"session.status", "messages.status", "unknown.event"}
	for _, ev := range skipPersist {
		if shouldPersistFailedWebhook(ev) {
			t.Fatalf("expected event %s not to persist", ev)
		}
	}
}

func TestIsPermanentWebhookHTTPStatus(t *testing.T) {
	if isPermanentWebhookHTTPStatus(http.StatusInternalServerError, 10) {
		t.Fatal("500 must keep retrying")
	}
	if isPermanentWebhookHTTPStatus(http.StatusTooManyRequests, 10) {
		t.Fatal("429 must keep retrying")
	}
	if isPermanentWebhookHTTPStatus(http.StatusBadRequest, 1) {
		t.Fatal("first 400 retry allows secret/deploy rotation")
	}
	if !isPermanentWebhookHTTPStatus(http.StatusBadRequest, 2) {
		t.Fatal("repeated 400 must stop retrying")
	}
	if isPermanentWebhookHTTPStatus(http.StatusNotFound, 5) {
		t.Fatal("404 retries briefly across deploys")
	}
	if !isPermanentWebhookHTTPStatus(http.StatusNotFound, 6) {
		t.Fatal("repeated 404 must stop retrying")
	}
}

func TestEventsStoreArchiveAndOutboxFlush(t *testing.T) {
	initRuntimeConfig()
	dir := t.TempDir()
	es, err := NewEventsStore(dir, nil)
	if err != nil {
		t.Fatalf("NewEventsStore: %v", err)
	}
	defer es.Close()

	baseTS := time.Now().Unix() - 100
	es.ArchiveMessage("TestAgent", MessageEvent{ID: "m1", Timestamp: baseTS, Body: "hola"})
	es.ArchiveMessage("TestAgent", MessageEvent{ID: "m2", Timestamp: baseTS + 10, Body: "chau"})

	// Esperar al flush periódico (500ms) o comprobar que llega dentro de 2s.
	deadline := time.Now().Add(2 * time.Second)
	var archived []MessageEvent
	for time.Now().Before(deadline) {
		archived, err = es.GetArchivedMessages("TestAgent", 0, 10)
		if err == nil && len(archived) == 2 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if len(archived) != 2 || archived[0].ID != "m1" || archived[1].ID != "m2" {
		t.Fatalf("unexpected archived messages: %+v (err=%v)", archived, err)
	}
	if byID, ok := es.GetArchivedMessageByID("TestAgent", "m1"); !ok || byID.Body != "hola" {
		t.Fatalf("GetArchivedMessageByID failed: ok=%v msg=%+v", ok, byID)
	}
	if _, ok := es.GetArchivedMessageByID("TestAgent", "missing"); ok {
		t.Fatal("expected missing archived message not found")
	}

	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Webhook-Secret") != "sec123" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	if err := es.EnqueueWebhook("TestAgent", "messages.upsert", srv.URL, "sec123", []byte(`{"ok":true}`), "HTTP 502"); err != nil {
		t.Fatalf("EnqueueWebhook: %v", err)
	}

	sent, failed := es.FlushOutboxNow(context.Background(), 10)
	if sent != 1 || failed != 0 || atomic.LoadInt32(&calls) != 1 {
		t.Fatalf("expected 1 sent / 0 failed, got sent=%d failed=%d calls=%d", sent, failed, calls)
	}

	stats := es.Stats()
	if pending, _ := stats["pending_webhooks"].(int); pending != 0 {
		t.Fatalf("expected 0 pending webhooks after flush, got %v (db=%s)", pending, filepath.Join(dir, "events_store.db"))
	}
}
