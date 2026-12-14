package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const (
	outboxPollInterval   = 8 * time.Second
	outboxBatchSize      = 50
	outboxMaxAttempts    = 50
	maxOutboxPendingRows = 100000
	archiveFlushInterval = 500 * time.Millisecond
	archivePruneInterval = 1 * time.Hour
	archiveChanSize      = 2048
)

var outboxBackoffSteps = []int64{15, 30, 60, 120, 300, 600, 1200, 1800}

type archiveItem struct {
	AgentCode string
	Msg       MessageEvent
}

type outboxRow struct {
	ID          int64
	AgentCode   string
	Event       string
	URL         string
	Secret      string
	Payload     []byte
	Attempts    int
	NextRetryAt int64
	CreatedAt   int64
	LastError   string
}

// EventsStore persiste en SQLite los webhooks fallidos (reintento con backoff)
// y el archivo histórico de mensajes de los últimos N días en /app/data.
type EventsStore struct {
	db         *sql.DB
	manager    *SessionManager
	httpClient *http.Client
	archiveCh  chan archiveItem
	stopCh     chan struct{}
	closeOnce  sync.Once
	wg         sync.WaitGroup
}

func shouldPersistFailedWebhook(event string) bool {
	switch event {
	case "messages.upsert",
		"messages.button",
		"messages.list",
		"messages.poll",
		"messages.reaction",
		"messages.deleted",
		"messages.edit":
		return true
	default:
		return false
	}
}

func isPermanentWebhookHTTPStatus(status int, attempts int) bool {
	switch status {
	case http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden, http.StatusUnprocessableEntity:
		// Reintentar al menos 2 veces por si un deploy/secret está rotando.
		return attempts >= 2
	case http.StatusNotFound:
		// 404 suele ser ruta temporal durante deploy; reintentar hasta 6 veces.
		return attempts >= 6
	default:
		return false
	}
}

func outboxBackoffSeconds(attempts int) int64 {
	if attempts < 0 {
		attempts = 0
	}
	if attempts >= len(outboxBackoffSteps) {
		return outboxBackoffSteps[len(outboxBackoffSteps)-1]
	}
	return outboxBackoffSteps[attempts]
}

func NewEventsStore(dataDir string, manager *SessionManager) (*EventsStore, error) {
	if strings.TrimSpace(dataDir) == "" {
		dataDir = "/app/data"
	}
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, fmt.Errorf("mkdir events store dir: %w", err)
	}
	dbPath := filepath.Join(dataDir, "events_store.db")
	busyMS := sqliteBusyTimeoutMS
	if busyMS <= 0 {
		busyMS = 15000
	}
	dsn := fmt.Sprintf(
		"file:%s?_journal_mode=WAL&_busy_timeout=%d&_synchronous=NORMAL&cache_size=-4000",
		dbPath, busyMS,
	)
	db, err := sql.Open("sqlite3", dsn)
	if err != nil {
		return nil, fmt.Errorf("open events_store.db: %w", err)
	}
	// SQLite admite un único escritor; limitar a 1 conexión abierta evita SQLITE_BUSY.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	schema := `
	CREATE TABLE IF NOT EXISTS webhook_outbox (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		agent_code TEXT NOT NULL,
		event TEXT NOT NULL,
		url TEXT NOT NULL,
		secret TEXT NOT NULL DEFAULT '',
		payload BLOB NOT NULL,
		attempts INTEGER NOT NULL DEFAULT 0,
		next_retry_at INTEGER NOT NULL,
		last_error TEXT NOT NULL DEFAULT '',
		created_at INTEGER NOT NULL
	);
	CREATE INDEX IF NOT EXISTS idx_webhook_outbox_due ON webhook_outbox(next_retry_at, id);

	CREATE TABLE IF NOT EXISTS message_archive (
		agent_code TEXT NOT NULL,
		msg_id TEXT NOT NULL,
		ts INTEGER NOT NULL,
		payload_json BLOB NOT NULL,
		PRIMARY KEY (agent_code, msg_id)
	);
	CREATE INDEX IF NOT EXISTS idx_message_archive_agent_ts ON message_archive(agent_code, ts DESC);
	CREATE INDEX IF NOT EXISTS idx_message_archive_ts ON message_archive(ts);
	`
	if _, err := db.Exec(schema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("init events_store schema: %w", err)
	}

	if res, err := db.Exec(`DELETE FROM webhook_outbox WHERE instr(CAST(payload AS TEXT), '"is_history_sync":true') > 0`); err == nil {
		if purged, _ := res.RowsAffected(); purged > 0 {
			fmt.Printf("[WEBHOOK-OUTBOX] descartados %d webhooks de HistorySync acumulados\n", purged)
		}
	}

	es := &EventsStore{
		db:         db,
		manager:    manager,
		httpClient: &http.Client{Timeout: 30 * time.Second},
		archiveCh:  make(chan archiveItem, archiveChanSize),
		stopCh:     make(chan struct{}),
	}

	es.wg.Add(2)
	go es.archiveLoop()
	go es.outboxLoop()

	return es, nil
}

func (es *EventsStore) Close() {
	if es == nil {
		return
	}
	es.closeOnce.Do(func() {
		close(es.stopCh)
		es.wg.Wait()
		if es.db != nil {
			_ = es.db.Close()
		}
	})
}

func (es *EventsStore) ArchiveMessage(agentCode string, msg MessageEvent) {
	if es == nil || agentCode == "" || msg.ID == "" {
		return
	}
	select {
	case <-es.stopCh:
		return
	default:
	}
	select {
	case es.archiveCh <- archiveItem{AgentCode: agentCode, Msg: msg}:
	default:
		// Cola saturada: no bloquear el loop de eventos de WhatsApp.
	}
}

func (es *EventsStore) archiveLoop() {
	defer es.wg.Done()
	flushTicker := time.NewTicker(archiveFlushInterval)
	pruneTicker := time.NewTicker(archivePruneInterval)
	defer flushTicker.Stop()
	defer pruneTicker.Stop()

	batch := make([]archiveItem, 0, 64)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		es.flushArchiveBatch(batch)
		batch = batch[:0]
	}

	for {
		select {
		case item := <-es.archiveCh:
			batch = append(batch, item)
			if len(batch) >= 50 {
				flush()
			}
		case <-flushTicker.C:
			flush()
		case <-pruneTicker.C:
			flush()
			es.pruneOldRecords()
		case <-es.stopCh:
			for {
				select {
				case item := <-es.archiveCh:
					batch = append(batch, item)
					if len(batch) >= 100 {
						flush()
					}
				default:
					flush()
					return
				}
			}
		}
	}
}

func (es *EventsStore) flushArchiveBatch(batch []archiveItem) {
	if es == nil || es.db == nil || len(batch) == 0 {
		return
	}
	tx, err := es.db.Begin()
	if err != nil {
		return
	}
	stmt, err := tx.Prepare(`INSERT OR IGNORE INTO message_archive(agent_code, msg_id, ts, payload_json) VALUES (?, ?, ?, ?)`)
	if err != nil {
		_ = tx.Rollback()
		return
	}
	defer stmt.Close()

	for _, item := range batch {
		raw, err := json.Marshal(item.Msg)
		if err != nil {
			continue
		}
		ts := item.Msg.Timestamp
		if ts <= 0 {
			ts = time.Now().Unix()
		}
		_, _ = stmt.Exec(item.AgentCode, item.Msg.ID, ts, raw)
	}
	_ = tx.Commit()
}

func (es *EventsStore) pruneOldRecords() {
	if es == nil || es.db == nil {
		return
	}
	now := time.Now().Unix()
	archDays := messageArchiveDays
	if archDays > 0 {
		cutoff := now - int64(archDays)*86400
		_, _ = es.db.Exec(`DELETE FROM message_archive WHERE ts < ?`, cutoff)
	}
	retHours := outboxRetentionHours
	if retHours > 0 {
		cutoff := now - int64(retHours)*3600
		_, _ = es.db.Exec(`DELETE FROM webhook_outbox WHERE created_at < ?`, cutoff)
	}
}

func (es *EventsStore) GetArchivedMessages(agentCode string, sinceUnix int64, limit int) ([]MessageEvent, error) {
	if es == nil || es.db == nil {
		return nil, fmt.Errorf("events store not initialized")
	}
	if limit <= 0 {
		limit = 300
	}
	if limit > 5000 {
		limit = 5000
	}
	rows, err := es.db.Query(
		`SELECT payload_json FROM message_archive WHERE agent_code = ? AND ts >= ? ORDER BY ts DESC LIMIT ?`,
		agentCode, sinceUnix, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	desc := make([]MessageEvent, 0, 64)
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			continue
		}
		var msg MessageEvent
		if err := json.Unmarshal(raw, &msg); err != nil {
			continue
		}
		desc = append(desc, msg)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	// Devolver en orden cronológico ascendente (más antiguo primero), igual que s.Messages().
	for i, j := 0, len(desc)-1; i < j; i, j = i+1, j-1 {
		desc[i], desc[j] = desc[j], desc[i]
	}
	return desc, nil
}

func (es *EventsStore) GetArchivedMessageByID(agentCode, msgID string) (MessageEvent, bool) {
	var msg MessageEvent
	if es == nil || es.db == nil || agentCode == "" || msgID == "" {
		return msg, false
	}
	var raw []byte
	err := es.db.QueryRow(
		`SELECT payload_json FROM message_archive WHERE agent_code = ? AND msg_id = ? LIMIT 1`,
		agentCode, msgID,
	).Scan(&raw)
	if err != nil || len(raw) == 0 {
		return msg, false
	}
	if err := json.Unmarshal(raw, &msg); err != nil {
		return msg, false
	}
	return msg, true
}

func (es *EventsStore) EnqueueWebhook(agentCode, event, url, secret string, payload []byte, lastErr string) error {
	if es == nil || es.db == nil || len(payload) == 0 || url == "" {
		return nil
	}
	if bytes.Contains(payload, []byte(`"is_history_sync":true`)) {
		return nil
	}
	var count int
	if err := es.db.QueryRow(`SELECT COUNT(*) FROM webhook_outbox`).Scan(&count); err == nil && count >= maxOutboxPendingRows {
		_, _ = es.db.Exec(`DELETE FROM webhook_outbox WHERE id IN (SELECT id FROM webhook_outbox ORDER BY id ASC LIMIT 1000)`)
	}
	now := time.Now().Unix()
	nextAt := now + outboxBackoffSeconds(0)
	if len(lastErr) > 300 {
		lastErr = lastErr[:300]
	}
	_, err := es.db.Exec(
		`INSERT INTO webhook_outbox(agent_code, event, url, secret, payload, attempts, next_retry_at, last_error, created_at)
		 VALUES (?, ?, ?, ?, ?, 0, ?, ?, ?)`,
		agentCode, event, url, secret, payload, nextAt, lastErr, now,
	)
	return err
}

func (es *EventsStore) outboxLoop() {
	defer es.wg.Done()
	ticker := time.NewTicker(outboxPollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-es.stopCh:
			return
		case <-ticker.C:
			if es.manager != nil && es.manager.IsDraining() {
				return
			}
			ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
			sent, _ := es.ProcessOutboxBatch(ctx, outboxBatchSize)
			cancel()
			if sent > 0 {
				fmt.Printf("[WEBHOOK-OUTBOX] reenviados con éxito: %d\n", sent)
			}
		}
	}
}

func (es *EventsStore) ProcessOutboxBatch(ctx context.Context, limit int) (sent, failed int) {
	if es == nil || es.db == nil {
		return 0, 0
	}
	if limit <= 0 {
		limit = outboxBatchSize
	}
	now := time.Now().Unix()
	rows, err := es.db.Query(
		`SELECT id, agent_code, event, url, secret, payload, attempts, next_retry_at, created_at, last_error
		 FROM webhook_outbox
		 WHERE next_retry_at <= ?
		 ORDER BY CASE WHEN agent_code IN ('RRHH_NOA', 'RRHH_JUJUY', 'Carlos_RR') THEN 0 ELSE 1 END ASC, id ASC
		 LIMIT ?`,
		now, limit,
	)
	if err != nil {
		return 0, 0
	}

	var due []outboxRow
	for rows.Next() {
		var r outboxRow
		if err := rows.Scan(&r.ID, &r.AgentCode, &r.Event, &r.URL, &r.Secret, &r.Payload, &r.Attempts, &r.NextRetryAt, &r.CreatedAt, &r.LastError); err == nil {
			due = append(due, r)
		}
	}
	_ = rows.Close()

	if len(due) == 0 {
		return 0, 0
	}

	retSec := int64(outboxRetentionHours) * 3600
	if retSec <= 0 {
		retSec = 168 * 3600
	}

	for _, item := range due {
		select {
		case <-es.stopCh:
			return sent, failed
		case <-ctx.Done():
			return sent, failed
		default:
		}
		if es.manager != nil && es.manager.IsDraining() {
			return sent, failed
		}

		targetURL := item.URL
		targetSecret := item.Secret
		client := es.httpClient
		if es.manager != nil {
			if s, ok := es.manager.GetSession(item.AgentCode); ok {
				s.mu.RLock()
				if s.WebhookURL != "" {
					targetURL = s.WebhookURL
				}
				if s.WebhookSecret != "" {
					targetSecret = s.WebhookSecret
				}
				if s.httpClient != nil {
					client = s.httpClient
				}
				s.mu.RUnlock()
			}
		}

		reqCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, targetURL, bytes.NewReader(item.Payload))
		if err != nil {
			cancel()
			_, _ = es.db.Exec(`DELETE FROM webhook_outbox WHERE id = ?`, item.ID)
			failed++
			continue
		}
		req.Header.Set("Content-Type", "application/json; charset=utf-8")
		req.Header.Set("X-Webhook-Retry", fmt.Sprintf("%d", item.Attempts+1))
		if targetSecret != "" {
			req.Header.Set("X-Webhook-Secret", targetSecret)
		}

		resp, err := client.Do(req)
		cancel()

		if err == nil {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
			resp.Body.Close()

			if resp.StatusCode >= 200 && resp.StatusCode < 300 {
				_, _ = es.db.Exec(`DELETE FROM webhook_outbox WHERE id = ?`, item.ID)
				sent++
				time.Sleep(60 * time.Millisecond)
				continue
			}

			nextAttempts := item.Attempts + 1
			errMsg := fmt.Sprintf("HTTP %d %s", resp.StatusCode, strings.TrimSpace(string(body)))
			if len(errMsg) > 300 {
				errMsg = errMsg[:300]
			}
			nowSec := time.Now().Unix()
			if nextAttempts >= outboxMaxAttempts || (nowSec-item.CreatedAt) > retSec || isPermanentWebhookHTTPStatus(resp.StatusCode, nextAttempts) {
				fmt.Printf("[WEBHOOK-OUTBOX] descartando %s %s tras %d intentos (%s)\n", item.AgentCode, item.Event, nextAttempts, errMsg)
				_, _ = es.db.Exec(`DELETE FROM webhook_outbox WHERE id = ?`, item.ID)
			} else {
				nextAt := nowSec + outboxBackoffSeconds(nextAttempts)
				_, _ = es.db.Exec(
					`UPDATE webhook_outbox SET attempts = ?, next_retry_at = ?, last_error = ? WHERE id = ?`,
					nextAttempts, nextAt, errMsg, item.ID,
				)
			}
			failed++
			time.Sleep(60 * time.Millisecond)
			continue
		}

		nextAttempts := item.Attempts + 1
		errMsg := err.Error()
		if len(errMsg) > 300 {
			errMsg = errMsg[:300]
		}
		nowSec := time.Now().Unix()
		if nextAttempts >= outboxMaxAttempts || (nowSec-item.CreatedAt) > retSec {
			fmt.Printf("[WEBHOOK-OUTBOX] descartando %s %s tras %d intentos (%s)\n", item.AgentCode, item.Event, nextAttempts, errMsg)
			_, _ = es.db.Exec(`DELETE FROM webhook_outbox WHERE id = ?`, item.ID)
		} else {
			nextAt := nowSec + outboxBackoffSeconds(nextAttempts)
			_, _ = es.db.Exec(
				`UPDATE webhook_outbox SET attempts = ?, next_retry_at = ?, last_error = ? WHERE id = ?`,
				nextAttempts, nextAt, errMsg, item.ID,
			)
		}
		failed++
		time.Sleep(60 * time.Millisecond)
	}

	return sent, failed
}

func (es *EventsStore) Stats() map[string]interface{} {
	if es == nil || es.db == nil {
		return map[string]interface{}{"enabled": false}
	}
	var pending int
	var oldestCreated int64
	_ = es.db.QueryRow(`SELECT COUNT(*), COALESCE(MIN(created_at), 0) FROM webhook_outbox`).Scan(&pending, &oldestCreated)

	var archived int
	_ = es.db.QueryRow(`SELECT COUNT(*) FROM message_archive`).Scan(&archived)

	return map[string]interface{}{
		"enabled":              true,
		"pending_webhooks":     pending,
		"oldest_pending_unix":  oldestCreated,
		"archived_messages":    archived,
		"archive_days":         messageArchiveDays,
		"outbox_retention_hrs": outboxRetentionHours,
	}
}

func (es *EventsStore) FlushOutboxNow(ctx context.Context, limit int) (int, int) {
	if es == nil || es.db == nil {
		return 0, 0
	}
	now := time.Now().Unix()
	_, _ = es.db.Exec(`UPDATE webhook_outbox SET next_retry_at = ? WHERE next_retry_at > ?`, now, now)
	return es.ProcessOutboxBatch(ctx, limit)
}
