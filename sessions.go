package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type AgentRegistryEntry struct {
	AgentCode     string `json:"agent_code"`
	WebhookURL    string `json:"webhook_url"`
	WebhookSecret string `json:"webhook_secret,omitempty"`
	UpdatedAt     string `json:"updated_at,omitempty"`
}

type SessionRegistry struct {
	Agents map[string]*AgentRegistryEntry `json:"agents"`
}

type SessionStatusInfo struct {
	AgentCode          string `json:"agent_code"`
	Status             string `json:"status"`
	Phone              string `json:"phone"`
	LID                string `json:"lid,omitempty"`
	HasSession         bool   `json:"has_session"`
	WebhookURL         string `json:"webhook_url,omitempty"`
	Connected          bool   `json:"connected"`
	LastMessageAt      int64  `json:"last_message_at,omitempty"`
	LastDisconnectAt   int64  `json:"last_disconnect_at,omitempty"`
	DisconnectCount    int    `json:"disconnect_count,omitempty"`
	UndecryptableCount int    `json:"undecryptable_count,omitempty"`
	PDORequestsSent    int    `json:"pdo_requests_sent,omitempty"`
	PasskeyRequired    bool   `json:"passkey_required,omitempty"`
	PasskeyCode        string `json:"passkey_code,omitempty"`
	PasskeySkipUX      bool   `json:"passkey_skip_handoff,omitempty"`
	PasskeyError       string `json:"passkey_error,omitempty"`
}

type AgentSession struct {
	AgentCode     string
	WebhookURL    string
	WebhookSecret string

	container    *sqlstore.Container
	client       *whatsmeow.Client
	qrCode       string
	qrGen        uint64
	qrStop       chan struct{}
	qrRotateAdv  chan *events.RotateADVSecret
	passkeyTimer *time.Timer
	// Llave de un solo uso. No se guarda en disco ni en Supabase.
	passkeyPubKey *types.WebAuthnPublicKey
	passkeyReqAt  time.Time
	passkeyCode   string
	passkeySkip   bool
	passkeyReady  bool
	passkeyErr    string
	// Código de vinculación por teléfono. Solo en memoria: muere con el socket (~160s).
	pairCode    string
	pairPhone   string
	pairExpires time.Time
	pairing     bool
	pairBusy    bool
	pairMu      sync.Mutex
	connected   bool
	messages    []MessageEvent
	rawMedia    map[string]*waE2E.Message
	rawOrder    []string
	// pollOptions: message_id del PollCreation → textos de opciones (para DecryptPollVote)
	pollOptions        map[string][]string
	pollOrder          []string
	undecryptableSeen  map[string]struct{}
	undecryptableOrder []string
	jidByPhone         map[string]jidCacheEntry
	lastOnWAQuery      time.Time
	lastPollVoteKey    string
	lastPollVoteAt     time.Time
	statusNotifyMu     sync.Mutex
	disconnectTimer    *time.Timer
	disconnectNotified bool
	loggedOut          bool
	reconnecting       bool
	reconnectAttempt   int
	nextReconnectAt    time.Time
	lastDisconnectAt   time.Time
	lastConnectedAt    time.Time
	lastMessageAt      time.Time
	disconnectCount    int
	undecryptableCount int
	pdoRequestsSent    int
	mu                 sync.RWMutex

	manager    *SessionManager
	httpClient *http.Client
	sessionDir string
}

type SessionManager struct {
	dataDir       string
	registryPath  string
	defaultSecret string
	registry      *SessionRegistry
	sessions      map[string]*AgentSession
	eventsStore   *EventsStore
	draining      bool
	mu            sync.RWMutex
	httpClient    *http.Client
}

func NewSessionManager(dataDir, defaultSecret string) (*SessionManager, error) {
	initRuntimeConfig()
	fmt.Printf("[CONFIG] max_msg_history=%d max_raw_media=%d history_sync_days=%d archive_days=%d outbox_hours=%d skip_groups=%v client_log=%s sqlite_busy_ms=%d connect_stagger_sec=%d connect_delay_sec=%d reconnect_watch_sec=%d shutdown_wait_sec=%d status_debounce_sec=%d send_delay=%d-%dms jitter=%dms webhook_retry=%d/%dms\n",
		maxMsgHistLimit, maxRawMediaLimit, historySyncDays, messageArchiveDays, outboxRetentionHours, skipGroupsAndBroadcast, clientLogLevel, sqliteBusyTimeoutMS, autoConnectStaggerSec, autoConnectDelaySec, reconnectWatchSec, shutdownWaitSec, sessionStatusDebounceSec,
		sendMinDelayMs, sendMaxDelayMs, sendJitterMs, webhookRetryMax, webhookRetryDelayMs)

	if dataDir == "" {
		dataDir = "/app/data"
	}
	sessionsDir := filepath.Join(dataDir, "sessions")
	if err := os.MkdirAll(sessionsDir, 0o755); err != nil {
		return nil, fmt.Errorf("mkdir sessions: %w", err)
	}

	sm := &SessionManager{
		dataDir:       dataDir,
		registryPath:  filepath.Join(sessionsDir, "registry.json"),
		defaultSecret: defaultSecret,
		registry:      &SessionRegistry{Agents: map[string]*AgentRegistryEntry{}},
		sessions:      map[string]*AgentSession{},
		httpClient:    &http.Client{Timeout: 15 * time.Second},
	}

	if store, err := NewEventsStore(dataDir, sm); err != nil {
		fmt.Printf("[EVENTS-STORE] Warning initializing SQLite store: %v\n", err)
	} else {
		sm.eventsStore = store
	}

	if err := sm.loadRegistry(); err != nil {
		fmt.Printf("[SESSIONS] Warning loading registry: %v\n", err)
	}
	sm.migrateLegacySession()

	for code, entry := range sm.registry.Agents {
		if _, err := sm.initSession(code, entry.WebhookURL, entry.WebhookSecret); err != nil {
			fmt.Printf("[SESSIONS] Init %s: %v\n", code, err)
		}
	}

	return sm, nil
}

func safeAgentDir(agentCode string) string {
	var b strings.Builder
	for _, r := range agentCode {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
			b.WriteRune(r)
		} else {
			b.WriteRune('_')
		}
	}
	out := b.String()
	if out == "" {
		return "agent"
	}
	return out
}

func (sm *SessionManager) sessionDBPath(agentCode string) string {
	return filepath.Join(sm.dataDir, "sessions", safeAgentDir(agentCode), "whatsapp.db")
}

func (sm *SessionManager) loadRegistry() error {
	data, err := os.ReadFile(sm.registryPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	return json.Unmarshal(data, sm.registry)
}

func (sm *SessionManager) saveRegistry() error {
	if sm.registry.Agents == nil {
		sm.registry.Agents = map[string]*AgentRegistryEntry{}
	}
	data, err := json.MarshalIndent(sm.registry, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(sm.registryPath, data, 0o644)
}

func (sm *SessionManager) migrateLegacySession() {
	if len(sm.registry.Agents) > 0 {
		return
	}

	legacyDB := filepath.Join(sm.dataDir, "whatsapp.db")
	if _, err := os.Stat(legacyDB); os.IsNotExist(err) {
		// Also try file: prefix path residue
		legacyDB = filepath.Join(sm.dataDir, "whatsapp.db")
	}

	agentCode := os.Getenv("AGENT_CODE")
	webhookURL := os.Getenv("WEBHOOK_URL")
	if agentCode == "" {
		return
	}

	// Move legacy DB into per-agent folder if it exists
	targetDir := filepath.Dir(sm.sessionDBPath(agentCode))
	_ = os.MkdirAll(targetDir, 0o755)
	targetDB := sm.sessionDBPath(agentCode)

	for _, candidate := range []string{legacyDB, "/app/data/whatsapp.db"} {
		if info, err := os.Stat(candidate); err == nil && !info.IsDir() {
			if _, err := os.Stat(targetDB); os.IsNotExist(err) {
				if err := os.Rename(candidate, targetDB); err == nil {
					fmt.Printf("[SESSIONS] Migrated legacy DB → %s\n", targetDB)
				}
			}
			break
		}
	}

	secret := os.Getenv("WEBHOOK_SECRET")
	if secret == "" {
		secret = sm.defaultSecret
	}
	sm.registry.Agents[agentCode] = &AgentRegistryEntry{
		AgentCode:     agentCode,
		WebhookURL:    webhookURL,
		WebhookSecret: secret,
		UpdatedAt:     time.Now().UTC().Format(time.RFC3339),
	}
	_ = sm.saveRegistry()
	fmt.Printf("[SESSIONS] Migrated legacy config for agent %s\n", agentCode)
}

func (sm *SessionManager) sqliteDSN(agentCode string) string {
	path := sm.sessionDBPath(agentCode)
	return fmt.Sprintf(
		"file:%s?_foreign_keys=on&_journal_mode=WAL&_busy_timeout=%d&_synchronous=NORMAL&cache_size=-2000",
		path, sqliteBusyTimeoutMS,
	)
}

func newClientLogger(agentCode string) waLog.Logger {
	return newFilteredClientLogger(agentCode)
}

func configureWhatsAppClient(client *whatsmeow.Client) {
	client.EnableAutoReconnect = true
	client.InitialAutoReconnect = true
	// Fuerza recibos de entrega activos (doble tilde gris ✓✓) aunque el teléfono físico
	// esté apagado/sin internet (p. ej. RRHH_NOA y RRHH_JUJUY), sin marcar presencia "En línea".
	client.SetForceActiveDeliveryReceipts(true)
}

func (sm *SessionManager) initSession(agentCode, webhookURL, webhookSecret string) (*AgentSession, error) {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	if s, ok := sm.sessions[agentCode]; ok {
		return s, nil
	}

	dbDir := filepath.Dir(sm.sessionDBPath(agentCode))
	if err := os.MkdirAll(dbDir, 0o755); err != nil {
		return nil, err
	}

	dbPath := sm.sqliteDSN(agentCode)
	dbLog := waLog.Stdout("Database-"+safeAgentDir(agentCode), "ERROR", true)
	container, err := sqlstore.New(context.Background(), "sqlite3", dbPath, dbLog)
	if err != nil {
		return nil, err
	}

	if webhookSecret == "" {
		webhookSecret = sm.defaultSecret
	}

	s := &AgentSession{
		AgentCode:          agentCode,
		WebhookURL:         webhookURL,
		WebhookSecret:      webhookSecret,
		container:          container,
		messages:           make([]MessageEvent, 0),
		rawMedia:           make(map[string]*waE2E.Message),
		rawOrder:           make([]string, 0),
		pollOptions:        make(map[string][]string),
		pollOrder:          make([]string, 0),
		undecryptableSeen:  make(map[string]struct{}),
		undecryptableOrder: make([]string, 0),
		jidByPhone:         make(map[string]jidCacheEntry),
		manager:            sm,
		httpClient:         sm.httpClient,
		sessionDir:         dbDir,
	}
	s.loadPollOptionsFromDisk()
	s.loadJIDCacheFromDisk()
	if sm.eventsStore != nil && maxMsgHistLimit > 0 {
		if archived, err := sm.eventsStore.GetArchivedMessages(agentCode, 0, maxMsgHistLimit); err == nil && len(archived) > 0 {
			s.messages = archived
		}
	}
	sm.sessions[agentCode] = s
	return s, nil
}

func (sm *SessionManager) EnsureSession(agentCode, webhookURL, webhookSecret string) (*AgentSession, error) {
	if agentCode == "" {
		return nil, fmt.Errorf("agent_code is required")
	}

	sm.mu.Lock()
	entry, exists := sm.registry.Agents[agentCode]
	if !exists {
		entry = &AgentRegistryEntry{AgentCode: agentCode}
		sm.registry.Agents[agentCode] = entry
	}
	if webhookURL != "" {
		entry.WebhookURL = webhookURL
	}
	if webhookSecret != "" {
		entry.WebhookSecret = webhookSecret
	}
	entry.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
	sm.mu.Unlock()

	if err := sm.saveRegistry(); err != nil {
		fmt.Printf("[SESSIONS] saveRegistry error: %v\n", err)
	}

	return sm.initSession(agentCode, entry.WebhookURL, entry.WebhookSecret)
}

func (sm *SessionManager) GetSession(agentCode string) (*AgentSession, bool) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	s, ok := sm.sessions[agentCode]
	return s, ok
}

func (sm *SessionManager) UpdateWebhook(agentCode, webhookURL, webhookSecret string) error {
	s, err := sm.EnsureSession(agentCode, webhookURL, webhookSecret)
	if err != nil {
		return err
	}
	s.mu.Lock()
	if webhookURL != "" {
		s.WebhookURL = webhookURL
	}
	if webhookSecret != "" {
		s.WebhookSecret = webhookSecret
	} else if s.WebhookSecret == "" {
		s.WebhookSecret = sm.defaultSecret
	}
	s.mu.Unlock()
	return nil
}

func (sm *SessionManager) ListRegistry() map[string]*AgentRegistryEntry {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	out := make(map[string]*AgentRegistryEntry, len(sm.registry.Agents))
	for k, v := range sm.registry.Agents {
		copy := *v
		out[k] = &copy
	}
	return out
}

func (sm *SessionManager) ListStatus() []SessionStatusInfo {
	sm.mu.RLock()
	codes := make([]string, 0, len(sm.registry.Agents))
	for code := range sm.registry.Agents {
		codes = append(codes, code)
	}
	sm.mu.RUnlock()

	result := make([]SessionStatusInfo, 0, len(codes))
	for _, code := range codes {
		if s, ok := sm.GetSession(code); ok {
			result = append(result, s.StatusInfo())
		}
	}
	return result
}

func (sm *SessionManager) IsDraining() bool {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	return sm.draining
}

// DisconnectAll cierra los websockets de WhatsApp antes de apagar el proceso (SIGTERM en Railway).
// Evita que el contenedor viejo y el nuevo compitan por la misma sesión.
func (sm *SessionManager) DisconnectAll() {
	sm.mu.Lock()
	sm.draining = true
	sessions := make([]*AgentSession, 0, len(sm.sessions))
	for _, s := range sm.sessions {
		sessions = append(sessions, s)
	}
	sm.mu.Unlock()

	fmt.Println("[SESSIONS] Graceful shutdown: disconnecting WhatsApp clients...")
	for _, s := range sessions {
		s.mu.RLock()
		connected := s.connected && s.client != nil
		code := s.AgentCode
		s.mu.RUnlock()
		if !connected {
			continue
		}
		fmt.Printf("[SESSIONS] Disconnecting %s...\n", code)
		s.Disconnect()
	}
	if sm.eventsStore != nil {
		sm.eventsStore.Close()
	}
	fmt.Println("[SESSIONS] All WhatsApp clients disconnected")
}

func priorityRankForAgent(code string) int {
	switch code {
	case "RRHH_NOA":
		return 0
	case "RRHH_JUJUY":
		return 1
	case "Remax_Oficina":
		return 2
	case "Carlos_RR":
		return 3
	default:
		return 10
	}
}

func (sm *SessionManager) sortedAgentCodes() []string {
	sm.mu.RLock()
	codes := make([]string, 0, len(sm.registry.Agents))
	for code := range sm.registry.Agents {
		codes = append(codes, code)
	}
	sm.mu.RUnlock()
	sort.Slice(codes, func(i, j int) bool {
		pi, pj := priorityRankForAgent(codes[i]), priorityRankForAgent(codes[j])
		if pi != pj {
			return pi < pj
		}
		return codes[i] < codes[j]
	})
	return codes
}

func (sm *SessionManager) AutoConnectAll() {
	codes := sm.sortedAgentCodes()
	started := 0
	for _, code := range codes {
		if sm.IsDraining() {
			return
		}
		s, ok := sm.GetSession(code)
		if !ok {
			continue
		}
		deviceStore, err := s.container.GetFirstDevice(context.Background())
		if err != nil || deviceStore.ID == nil {
			continue
		}
		if started > 0 && autoConnectStaggerSec > 0 {
			fmt.Printf("[SESSIONS] Esperando %ds antes de conectar la siguiente línea...\n", autoConnectStaggerSec)
			time.Sleep(time.Duration(autoConnectStaggerSec) * time.Second)
			if sm.IsDraining() {
				return
			}
		}
		started++
		fmt.Printf("[SESSIONS] Auto-connecting %s (%d/%d)...\n", code, started, len(codes))
		if err := s.connectExisting(); err != nil {
			s.noteReconnectFailure()
			fmt.Printf("[SESSIONS] Auto-connect %s failed: %v (próximo reintento con backoff)\n", s.AgentCode, err)
		}
	}
}

// ReconnectDisconnected reconecta sesiones con device que quedaron offline.
// Una por vez, con backoff. No toca pairing/QR ni hace logout.
func (sm *SessionManager) ReconnectDisconnected() {
	if sm.IsDraining() {
		return
	}
	codes := sm.sortedAgentCodes()
	started := 0
	for _, code := range codes {
		if sm.IsDraining() {
			return
		}
		s, ok := sm.GetSession(code)
		if !ok {
			continue
		}
		if !s.shouldAutoReconnectNow() {
			continue
		}
		deviceStore, err := s.container.GetFirstDevice(context.Background())
		if err != nil || deviceStore.ID == nil {
			continue
		}
		if started > 0 && autoConnectStaggerSec > 0 {
			time.Sleep(time.Duration(autoConnectStaggerSec) * time.Second)
			if sm.IsDraining() {
				return
			}
			if !s.shouldAutoReconnectNow() {
				continue
			}
		}
		started++
		fmt.Printf("[SESSIONS] ReconnectDisconnected %s (intento backoff)...\n", code)
		if err := s.connectExisting(); err != nil {
			s.noteReconnectFailure()
			fmt.Printf("[SESSIONS] ReconnectDisconnected %s failed: %v\n", s.AgentCode, err)
		}
	}
}

func (s *AgentSession) isLoggedInLocked() bool {
	return s.client != nil && s.client.Store != nil && s.client.Store.ID != nil
}

func (s *AgentSession) isLiveLocked() bool {
	return s.client != nil && s.client.IsConnected() && s.isLoggedInLocked()
}

func (s *AgentSession) StatusInfo() SessionStatusInfo {
	s.mu.RLock()
	defer s.mu.RUnlock()

	info := SessionStatusInfo{
		AgentCode:  s.AgentCode,
		WebhookURL: s.WebhookURL,
		Status:     "disconnected",
	}

	loggedIn := s.isLoggedInLocked()
	if loggedIn {
		info.HasSession = true
		info.Phone = s.client.Store.ID.User
		if !s.client.Store.LID.IsEmpty() {
			info.LID = normalizeLIDJID(s.client.Store.LID.ToNonAD()).String()
		}
	}

	liveWS := s.client != nil && s.client.IsConnected()
	// Preferir websocket real; flag stale con WS caído → disconnected (has_session true)
	if loggedIn && liveWS {
		info.Connected = true
		info.Status = "connected"
	} else if loggedIn && !liveWS {
		info.Connected = false
		info.HasSession = true
		info.Status = "disconnected"
	} else if s.client != nil && s.qrCode != "" {
		info.Status = "need_scan"
	} else if s.client != nil {
		info.Status = "need_scan"
	} else if s.container != nil {
		deviceStore, err := s.container.GetFirstDevice(context.Background())
		if err == nil && deviceStore.ID != nil {
			info.HasSession = true
			info.Phone = deviceStore.ID.User
			info.Status = "disconnected"
		} else {
			info.Status = "logged_out"
		}
	} else {
		info.Status = "logged_out"
	}
	if !s.lastMessageAt.IsZero() {
		info.LastMessageAt = s.lastMessageAt.Unix()
	}
	if !s.lastDisconnectAt.IsZero() {
		info.LastDisconnectAt = s.lastDisconnectAt.Unix()
	}
	info.DisconnectCount = s.disconnectCount
	info.UndecryptableCount = s.undecryptableCount
	info.PDORequestsSent = s.pdoRequestsSent
	if !loggedIn && liveWS {
		info.PasskeyRequired = s.passkeyRequestLiveLocked()
		info.PasskeyCode = s.passkeyCode
		info.PasskeySkipUX = s.passkeySkip
	}
	if !loggedIn && s.passkeyErr != "" {
		info.PasskeyError = s.passkeyErr
	}
	return info
}

func (s *AgentSession) dispatchWebhook(event string, data interface{}) {
	s.mu.RLock()
	url := s.WebhookURL
	secret := s.WebhookSecret
	agentCode := s.AgentCode
	client := s.httpClient
	s.mu.RUnlock()

	if url == "" {
		fmt.Printf("[WEBHOOK] %s: sin webhook_url configurada\n", agentCode)
		return
	}

	go func() {
		payload, err := json.Marshal(map[string]interface{}{
			"event":      event,
			"data":       data,
			"agent_code": agentCode,
		})
		if err != nil {
			return
		}

		maxRetries := webhookRetryMax
		if maxRetries < 0 {
			maxRetries = 0
		}
		retryDelayMs := webhookRetryDelayMs
		if retryDelayMs < 0 {
			retryDelayMs = 0
		}

		for attempt := 0; attempt <= maxRetries; attempt++ {
			if attempt > 0 {
				time.Sleep(time.Duration(retryDelayMs) * time.Millisecond)
			}

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewReader(payload))
			if err != nil {
				cancel()
				return
			}
			req.Header.Set("Content-Type", "application/json; charset=utf-8")
			if secret != "" {
				req.Header.Set("X-Webhook-Secret", secret)
			}

			resp, err := client.Do(req)
			cancel()
			if err != nil {
				if attempt < maxRetries {
					fmt.Printf("[WEBHOOK] %s %s → error (reintento %d/%d): %v\n", agentCode, event, attempt+1, maxRetries, err)
					continue
				}
				fmt.Printf("[WEBHOOK] %s %s → error: %v\n", agentCode, event, err)
				if shouldPersistFailedWebhook(event) && s.manager != nil && s.manager.eventsStore != nil {
					if qErr := s.manager.eventsStore.EnqueueWebhook(agentCode, event, url, secret, payload, err.Error()); qErr == nil {
						fmt.Printf("[WEBHOOK-OUTBOX] %s %s encolado en SQLite para reintento\n", agentCode, event)
					}
				}
				return
			}
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
			resp.Body.Close()

			if resp.StatusCode >= 500 && attempt < maxRetries {
				fmt.Printf("[WEBHOOK] %s %s → HTTP %d (reintento %d/%d)\n", agentCode, event, resp.StatusCode, attempt+1, maxRetries)
				continue
			}
			if resp.StatusCode < 200 || resp.StatusCode >= 300 {
				errMsg := fmt.Sprintf("HTTP %d %s", resp.StatusCode, strings.TrimSpace(string(body)))
				fmt.Printf("[WEBHOOK] %s %s → %s: %s\n", agentCode, event, url, errMsg)
				if shouldPersistFailedWebhook(event) && !isPermanentWebhookHTTPStatus(resp.StatusCode, 1) && s.manager != nil && s.manager.eventsStore != nil {
					if qErr := s.manager.eventsStore.EnqueueWebhook(agentCode, event, url, secret, payload, errMsg); qErr == nil {
						fmt.Printf("[WEBHOOK-OUTBOX] %s %s encolado en SQLite para reintento (%d)\n", agentCode, event, resp.StatusCode)
					}
				}
				return
			}
			if event == "messages.upsert" {
				fmt.Printf("[WEBHOOK] %s messages.upsert → OK\n", agentCode)
			} else if event == "messages.button" || event == "messages.list" {
				if msg, ok := data.(MessageEvent); ok {
					fmt.Printf("[WEBHOOK] %s %s id=%s button_id=%s → OK\n", agentCode, event, msg.ID, msg.ButtonID)
				} else {
					fmt.Printf("[WEBHOOK] %s %s → OK\n", agentCode, event)
				}
			} else if event == "messages.status" {
				if dataMap, ok := data.(map[string]interface{}); ok {
					fmt.Printf("[WEBHOOK] %s messages.status id=%v status=%v → OK\n", agentCode, dataMap["id"], dataMap["status"])
				} else {
					fmt.Printf("[WEBHOOK] %s messages.status → OK\n", agentCode)
				}
			} else {
				logVerbose("[WEBHOOK] %s %s → %s: %d\n", agentCode, event, url, resp.StatusCode)
			}
			return
		}
	}()
}

func (s *AgentSession) bindEvents(client *whatsmeow.Client) {
	client.AddEventHandler(func(evt interface{}) {
		s.mu.RLock()
		current := s.client
		s.mu.RUnlock()
		if current != client {
			return
		}
		s.eventHandler(evt)
	})
}

func (s *AgentSession) eventHandler(evt interface{}) {
	switch v := evt.(type) {
	case *events.Message:
		if v.Message == nil {
			return
		}
		if !shouldProcessChat(v.Info) {
			logVerbose("[SKIP][%s] grupo/broadcast chat=%s\n", s.AgentCode, v.Info.Chat.String())
			return
		}
		if v.Message.GetSenderKeyDistributionMessage() != nil {
			return
		}
		if v.Message.GetReactionMessage() != nil {
			s.handleReactionMessage(v.Info, v.Message.GetReactionMessage())
			return
		}
		if v.Message.GetEncReactionMessage() != nil {
			s.handleEncReaction(v)
			return
		}
		if pm := v.Message.GetProtocolMessage(); pm != nil {
			s.handleProtocolMessage(v.Info, pm)
			return
		}
		if v.Message.GetPollUpdateMessage() != nil {
			s.handlePollVote(v)
			return
		}
		msg := s.messageFromEvent(v.Info, v.Message)
		s.mu.Lock()
		s.lastMessageAt = time.Now()
		s.mu.Unlock()
		if v.UnavailableRequestID != "" {
			fmt.Printf("[PDO-RECOVERED][%s] id=%s req_id=%s pn=%s type=%s\n",
				s.AgentCode, msg.ID, v.UnavailableRequestID, msg.SenderPN, msg.Type)
		}
		logVerbose("[MSG][%s] from=%s chat=%s pn=%s isFromMe=%v type=%s hasMedia=%v\n",
			s.AgentCode, msg.From, msg.ChatJID, msg.SenderPN, msg.IsFromMe, msg.Type, msg.HasMedia)
		if msg.HasMedia && v.Message != nil {
			s.storeRawMedia(msg.ID, v.Message)
		}
		s.appendMessage(msg)
		// Respuestas a botones/listas: upsert (pipeline CRM) + eventos dedicados
		if msg.Type == "button_reply" {
			fmt.Printf("[BUTTON_REPLY][%s] id=%s button_id=%q body=%q\n", s.AgentCode, msg.ID, msg.ButtonID, msg.Body)
			s.dispatchWebhook("messages.upsert", msg)
			s.dispatchWebhook("messages.button", msg)
		} else if msg.Type == "list_reply" {
			fmt.Printf("[LIST_REPLY][%s] id=%s row_id=%q body=%q\n", s.AgentCode, msg.ID, msg.ButtonID, msg.Body)
			s.dispatchWebhook("messages.upsert", msg)
			s.dispatchWebhook("messages.list", msg)
			// Compat: clientes/configs que solo escuchan messages.button
			s.dispatchWebhook("messages.button", msg)
		} else {
			s.dispatchWebhook("messages.upsert", msg)
		}

	case *events.UndecryptableMessage:
		s.handleUndecryptableMessage(v)

	case *events.Receipt:
		s.handleReceipt(v)

	case *events.Connected:
		s.handleConnected()

	case *events.QR:
		s.mu.Lock()
		if !s.isLoggedInLocked() && s.client != nil {
			s.startQREmitterLocked(s.qrGen, v.Codes)
		}
		s.mu.Unlock()

	case *events.RotateADVSecret:
		s.mu.RLock()
		rotCh := s.qrRotateAdv
		s.mu.RUnlock()
		if rotCh != nil {
			select {
			case rotCh <- v:
			default:
			}
		}

	case *events.PairPasskeyRequest:
		s.mu.Lock()
		s.passkeyPubKey = v.PublicKey
		s.passkeyReqAt = time.Now()
		s.passkeyCode = ""
		s.passkeySkip = false
		s.passkeyReady = false
		s.passkeyErr = ""
		s.qrCode = ""
		s.stopQREmitterLocked()
		s.startPasskeyDeadlineLocked(s.qrGen, passkeyRequestTTL)
		s.mu.Unlock()
		rpID := ""
		if v.PublicKey != nil {
			rpID = v.PublicKey.RelyingPartID
		}
		fmt.Printf("🔑 [%s] PairPasskeyRequest recibido (rpId=%s)\n", s.AgentCode, rpID)
		if s.manager == nil || !s.manager.IsDraining() {
			s.dispatchWebhook("session.status", map[string]interface{}{
				"status":           "need_scan",
				"passkey_required": true,
			})
		}

	case *events.PairPasskeyConfirmation:
		// Como ya no usamos GetQRChannel, esta rama confirma tanto SkipHandoffUX=true como false
		// una sola vez y expone el código XXXX-XXXX si corresponde.
		s.mu.Lock()
		s.passkeyPubKey = nil
		s.passkeyReqAt = time.Time{}
		s.passkeyErr = ""
		s.passkeyCode = v.Code
		s.passkeySkip = v.SkipHandoffUX
		s.passkeyReady = true
		s.stopQREmitterLocked()
		s.startPasskeyDeadlineLocked(s.qrGen, 2*time.Minute)
		client := s.client
		qrGen := s.qrGen
		s.mu.Unlock()
		fmt.Printf("… [%s] passkey confirmation skip=%v code=%s\n", s.AgentCode, v.SkipHandoffUX, v.Code)
		if client == nil {
			return
		}
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
			defer cancel()
			if err := client.SendPasskeyConfirmation(ctx); err != nil {
				fmt.Printf("✗ [%s] SendPasskeyConfirmation: %v\n", s.AgentCode, err)
				s.mu.Lock()
				if s.qrGen == qrGen && !s.isLoggedInLocked() {
					s.passkeyErr = err.Error()
					s.passkeyReady = false
				}
				s.mu.Unlock()
			}
		}()

	case *events.PairPasskeyError:
		errMsg := "error en llave de acceso"
		if v.Error != nil {
			errMsg = v.Error.Error()
		}
		s.mu.Lock()
		s.passkeyPubKey = nil
		s.passkeyReqAt = time.Time{}
		s.passkeyCode = ""
		s.passkeySkip = false
		s.passkeyReady = false
		s.passkeyErr = errMsg
		s.mu.Unlock()
		fmt.Printf("✗ [%s] passkey: %v\n", s.AgentCode, v.Error)

	case *events.PairError:
		s.mu.Lock()
		s.qrCode = ""
		s.stopQREmitterLocked()
		s.stopPasskeyDeadlineLocked()
		s.clearPairLocked()
		s.clearPasskeyLocked()
		s.mu.Unlock()
		fmt.Printf("✗ [%s] pair error: %v\n", s.AgentCode, v.Error)
		if s.manager == nil || !s.manager.IsDraining() {
			msg := "pair_error"
			if v.Error != nil {
				msg = v.Error.Error()
			}
			s.dispatchWebhook("session.status", map[string]string{
				"status": "pair_error",
				"error":  msg,
			})
		}

	case *events.PairSuccess:
		// Pairing nuevo: Store.ID ya existe. No toca sesiones ajenas.
		s.mu.Lock()
		s.qrCode = ""
		s.stopQREmitterLocked()
		s.stopPasskeyDeadlineLocked()
		s.clearPasskeyLocked()
		s.clearPairLocked()
		phone := v.ID.User
		if s.isLoggedInLocked() {
			s.connected = true
			phone = s.client.Store.ID.User
		}
		s.mu.Unlock()
		fmt.Printf("✓ [%s] PairSuccess (%s)\n", s.AgentCode, phone)
		payload := map[string]string{"status": "connected"}
		if phone != "" {
			payload["phone"] = phone
		}
		if s.manager == nil || !s.manager.IsDraining() {
			s.dispatchWebhook("session.status", payload)
		}

	case *events.HistorySync:
		s.handleHistorySync(v)

	case *events.Disconnected:
		s.handleDisconnected()

	case *events.KeepAliveTimeout:
		fmt.Printf("[KEEPALIVE-TIMEOUT][%s] errors=%d last_success=%s\n",
			s.AgentCode, v.ErrorCount, v.LastSuccess.Format(time.RFC3339))

	case *events.KeepAliveRestored:
		fmt.Printf("[KEEPALIVE-RESTORED][%s]\n", s.AgentCode)

	case *events.StreamError:
		fmt.Printf("[STREAM-ERROR][%s] code=%s\n", s.AgentCode, v.Code)

	case *events.ConnectFailure:
		fmt.Printf("[CONNECT-FAILURE][%s] reason=%v message=%q\n", s.AgentCode, v.Reason, v.Message)

	case *events.ClientOutdated:
		fmt.Printf("[CLIENT-OUTDATED][%s] whatsmeow client version marcada como desactualizada por WhatsApp\n", s.AgentCode)

	case *events.StreamReplaced:
		s.handleStreamReplaced()

	case *events.LoggedOut:
		s.cancelDisconnectNotify()
		s.mu.Lock()
		s.connected = false
		s.loggedOut = true
		s.reconnecting = false
		s.reconnectAttempt = 0
		s.nextReconnectAt = time.Time{}
		s.client = nil
		s.qrCode = ""
		s.stopQREmitterLocked()
		s.stopPasskeyDeadlineLocked()
		s.clearPairLocked()
		s.clearPasskeyLocked()
		s.mu.Unlock()
		fmt.Printf("✗ [%s] WhatsApp logged out (sin auto-reconnect)\n", s.AgentCode)
		if s.manager == nil || !s.manager.IsDraining() {
			s.dispatchWebhook("session.status", map[string]string{"status": "logged_out"})
		}
	}
}

func (s *AgentSession) cancelDisconnectNotify() {
	s.statusNotifyMu.Lock()
	defer s.statusNotifyMu.Unlock()
	if s.disconnectTimer != nil {
		s.disconnectTimer.Stop()
		s.disconnectTimer = nil
	}
}

func (s *AgentSession) handleStreamReplaced() {
	if s.manager != nil && s.manager.IsDraining() {
		s.mu.Lock()
		s.connected = false
		s.reconnecting = false
		s.mu.Unlock()
		return
	}

	s.cancelDisconnectNotify()
	s.mu.Lock()
	if s.client != nil {
		s.client.EnableAutoReconnect = false
	}
	s.connected = false
	s.reconnecting = false
	s.lastDisconnectAt = time.Now()
	s.nextReconnectAt = time.Now().Add(streamReplacedBackoff)
	s.mu.Unlock()
	fmt.Printf("[SESSIONS] %s StreamReplaced: otra conexión tomó el socket. Reintento en %s (sin logout).\n",
		s.AgentCode, streamReplacedBackoff)
}

func (s *AgentSession) handleHistorySync(v *events.HistorySync) {
	if v == nil || v.Data == nil {
		return
	}
	isOnDemand := v.Data.GetSyncType() == waHistorySync.HistorySync_ON_DEMAND
	if !isOnDemand && historySyncDays <= 0 {
		return
	}
	s.mu.RLock()
	client := s.client
	s.mu.RUnlock()
	if client == nil {
		return
	}
	convs := v.Data.GetConversations()
	if len(convs) == 0 {
		return
	}

	lidToPN := make(map[string]string)
	for _, m := range v.Data.GetPhoneNumberToLidMappings() {
		if m == nil {
			continue
		}
		pnParsed, err1 := types.ParseJID(m.GetPnJID())
		lidParsed, err2 := types.ParseJID(m.GetLidJID())
		if err1 == nil && err2 == nil && pnParsed.User != "" && lidParsed.User != "" {
			pnUser := stripDeviceFromUser(pnParsed.User)
			lidUser := stripDeviceFromUser(lidParsed.User)
			if pnUser != "" && lidUser != "" {
				lidToPN[lidUser] = pnUser
				s.rememberPeerJID(pnUser, normalizeLIDJID(lidParsed))
			}
		}
	}

	var cutoff int64
	if !isOnDemand {
		cutoff = time.Now().AddDate(0, 0, -historySyncDays).Unix()
	}

	var recovered []MessageEvent
	for _, conv := range convs {
		if conv == nil {
			continue
		}
		chatJID, err := types.ParseJID(conv.GetID())
		if err != nil {
			continue
		}
		if chatJID.Server != types.DefaultUserServer && chatJID.Server != types.HiddenUserServer {
			continue
		}
		if pnRaw := strings.TrimSpace(conv.GetPnJID()); pnRaw != "" {
			if pnParsed, err := types.ParseJID(pnRaw); err == nil && pnParsed.User != "" {
				pnUser := stripDeviceFromUser(pnParsed.User)
				if pnUser != "" && chatJID.Server == types.HiddenUserServer {
					lidUser := stripDeviceFromUser(chatJID.User)
					if lidUser != "" {
						lidToPN[lidUser] = pnUser
					}
					s.rememberPeerJID(pnUser, normalizeLIDJID(chatJID))
				}
			}
		}
		for _, hmsg := range conv.GetMessages() {
			if hmsg == nil {
				continue
			}
			webMsg := hmsg.GetMessage()
			if webMsg == nil {
				continue
			}
			ts := int64(webMsg.GetMessageTimestamp())
			if cutoff > 0 && ts < cutoff {
				continue
			}
			parsed, err := client.ParseWebMessage(chatJID, webMsg)
			if err != nil || parsed == nil || parsed.Message == nil {
				continue
			}
			if !shouldProcessChat(parsed.Info) {
				continue
			}
			if parsed.Message.GetProtocolMessage() != nil ||
				parsed.Message.GetReactionMessage() != nil ||
				parsed.Message.GetEncReactionMessage() != nil ||
				parsed.Message.GetSenderKeyDistributionMessage() != nil ||
				parsed.Message.GetPollUpdateMessage() != nil {
				continue
			}
			msg := s.messageFromEvent(parsed.Info, parsed.Message)
			if msg.ID == "" {
				continue
			}
			if msg.SenderPN == "" && msg.SenderLID != "" {
				if pn := lidToPN[stripDeviceFromUser(msg.SenderLID)]; pn != "" {
					msg.SenderPN = pn
					pnJIDStr := types.NewJID(pn, types.DefaultUserServer).String()
					msg.ChatJID = pnJIDStr
					msg.To = pnJIDStr
				}
			}
			if msg.HasMedia {
				s.storeRawMedia(msg.ID, parsed.Message)
			}
			msg.IsHistorySync = true
			recovered = append(recovered, msg)
			if len(recovered) >= 500 {
				break
			}
		}
		if len(recovered) >= 500 {
			break
		}
	}
	if len(recovered) == 0 {
		return
	}
	sort.Slice(recovered, func(i, j int) bool {
		return recovered[i].Timestamp < recovered[j].Timestamp
	})
	syncLabel := fmt.Sprintf("ultimos_%dd", historySyncDays)
	if isOnDemand {
		syncLabel = "on_demand"
	}
	fmt.Printf("[HISTORY_SYNC][%s] (%s) procesando %d mensajes\n", s.AgentCode, syncLabel, len(recovered))
	go func(items []MessageEvent) {
		for _, msg := range items {
			if s.manager != nil && s.manager.IsDraining() {
				return
			}
			s.appendMessage(msg)
			s.dispatchWebhook("messages.upsert", msg)
			time.Sleep(150 * time.Millisecond)
		}
	}(recovered)
}

func (s *AgentSession) RequestHistorySync(
	ctx context.Context,
	phone, chatJIDStr, oldestMsgID string,
	oldestFromMe bool,
	oldestTs int64,
	count int,
) (string, string, error) {
	client, connected := s.Client()
	if !connected || client == nil {
		return "", "", fmt.Errorf("WhatsApp not connected for agent %s", s.AgentCode)
	}
	oldestMsgID = strings.TrimSpace(oldestMsgID)
	if oldestMsgID == "" {
		return "", "", fmt.Errorf("oldest_msg_id is required")
	}
	if oldestTs > 1_000_000_000_000 {
		oldestTs /= 1000
	}
	if oldestTs <= 0 {
		return "", "", fmt.Errorf("oldest_msg_timestamp is required")
	}
	if count <= 0 {
		count = 50
	}
	if count > 50 {
		count = 50
	}

	var targetJID types.JID
	if strings.TrimSpace(chatJIDStr) != "" {
		parsed := parseJID(chatJIDStr)
		if parsed.Server == types.HiddenUserServer {
			targetJID = normalizeLIDJID(parsed)
		} else {
			targetJID = parsed.ToNonAD()
		}
	} else {
		targetJID = s.resolveSendJID(client, phone)
	}
	if targetJID.IsEmpty() {
		return "", "", fmt.Errorf("invalid phone or chat_jid")
	}

	anchor := &types.MessageInfo{
		MessageSource: types.MessageSource{
			Chat:     targetJID,
			IsGroup:  false,
			IsFromMe: oldestFromMe,
		},
		ID:        types.MessageID(oldestMsgID),
		Timestamp: time.Unix(oldestTs, 0),
	}
	reqMsg := client.BuildHistorySyncRequest(anchor, count)
	resp, err := client.SendPeerMessage(ctx, reqMsg)
	if err != nil {
		return "", targetJID.String(), err
	}
	return string(resp.ID), targetJID.String(), nil
}

func (s *AgentSession) handleDisconnected() {
	if s.manager != nil && s.manager.IsDraining() {
		s.mu.Lock()
		s.connected = false
		s.mu.Unlock()
		return
	}

	s.mu.Lock()
	s.disconnectCount++
	s.markDisconnectedLocked()
	if !s.isLoggedInLocked() {
		s.qrCode = ""
		s.stopQREmitterLocked()
		s.stopPasskeyDeadlineLocked()
		s.clearPairLocked()
		s.passkeyPubKey = nil
		s.passkeyReqAt = time.Time{}
		s.passkeyReady = false
	}
	s.mu.Unlock()

	delay := time.Duration(sessionStatusDebounceSec) * time.Second
	if delay <= 0 {
		fmt.Printf("✗ [%s] WhatsApp disconnected\n", s.AgentCode)
		s.dispatchWebhook("session.status", map[string]string{"status": "disconnected"})
		s.statusNotifyMu.Lock()
		s.disconnectNotified = true
		s.statusNotifyMu.Unlock()
		return
	}

	s.statusNotifyMu.Lock()
	if s.disconnectTimer != nil {
		s.disconnectTimer.Stop()
	}
	code := s.AgentCode
	s.disconnectTimer = time.AfterFunc(delay, func() {
		s.statusNotifyMu.Lock()
		s.disconnectTimer = nil
		s.statusNotifyMu.Unlock()

		s.mu.RLock()
		stillDown := !s.connected
		s.mu.RUnlock()
		if !stillDown {
			return
		}

		fmt.Printf("✗ [%s] WhatsApp disconnected (sin reconexión tras %ds)\n", code, sessionStatusDebounceSec)
		s.statusNotifyMu.Lock()
		s.disconnectNotified = true
		s.statusNotifyMu.Unlock()
		if s.manager == nil || !s.manager.IsDraining() {
			s.dispatchWebhook("session.status", map[string]string{"status": "disconnected"})
		}
	})
	s.statusNotifyMu.Unlock()

	logVerbose("↻ [%s] corte de websocket (reconexión automática en curso)\n", s.AgentCode)
}

func (s *AgentSession) handleConnected() {
	s.statusNotifyMu.Lock()
	notified := s.disconnectNotified
	hadPendingTimer := s.disconnectTimer != nil
	if s.disconnectTimer != nil {
		s.disconnectTimer.Stop()
		s.disconnectTimer = nil
	}
	s.statusNotifyMu.Unlock()

	s.mu.Lock()
	// Connected del websocket puede llegar ANTES del login/QR.
	// Sin Store.ID no hay sesión usable (SendMessage → ErrNotLoggedIn).
	// NO hace Disconnect/Logout: solo evita marcar connected=true a sesiones sin device.
	if !s.isLoggedInLocked() {
		s.connected = false
		s.mu.Unlock()
		fmt.Printf("… [%s] WebSocket up, esperando login/QR\n", s.AgentCode)
		return
	}
	s.connected = true
	s.lastConnectedAt = time.Now()
	s.resetReconnectStateLocked()
	s.qrCode = ""
	s.stopQREmitterLocked()
	s.stopPasskeyDeadlineLocked()
	s.clearPairLocked()
	s.clearPasskeyLocked()
	phone := s.client.Store.ID.User
	if s.client != nil {
		s.client.AutoReconnectErrors = 0
	}
	s.mu.Unlock()

	if notified {
		fmt.Printf("✓ [%s] WhatsApp connected (%s)\n", s.AgentCode, phone)
		s.statusNotifyMu.Lock()
		s.disconnectNotified = false
		s.statusNotifyMu.Unlock()
		if s.manager == nil || !s.manager.IsDraining() {
			s.dispatchWebhook("session.status", map[string]string{"status": "connected", "phone": phone})
		}
		return
	}

	if hadPendingTimer {
		logVerbose("✓ [%s] reconectado tras corte breve de red\n", s.AgentCode)
		return
	}

	fmt.Printf("✓ [%s] WhatsApp connected (%s)\n", s.AgentCode, phone)
	if s.manager == nil || !s.manager.IsDraining() {
		s.dispatchWebhook("session.status", map[string]string{"status": "connected", "phone": phone})
	}
}

func (s *AgentSession) handleReceipt(receipt *events.Receipt) {
	// Recibos delivered/read son tráfico interno de WhatsApp. Reenviarlos al
	// dashboard satura Vercel y no alimenta el agente (Agente_IA los ignora).
	if skipGroupsAndBroadcast && (receipt.IsGroup || !shouldProcessChatJID(receipt.Chat.String())) {
		return
	}
	status := receiptTypeToStatus(receipt.Type)
	if status < 0 {
		return
	}
	logVerbose("[RECEIPT][%s] chat=%s type=%s status=%d (no webhook)\n",
		s.AgentCode, receipt.Chat.String(), receipt.Type, status)
}

func (s *AgentSession) appendMessage(msg MessageEvent) {
	if s.manager != nil && s.manager.eventsStore != nil {
		s.manager.eventsStore.ArchiveMessage(s.AgentCode, msg)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, existing := range s.messages {
		if existing.ID == msg.ID {
			return
		}
	}
	if msg.IsHistorySync && maxMsgHistLimit > 0 && len(s.messages) >= maxMsgHistLimit && msg.Timestamp < s.messages[0].Timestamp {
		return
	}
	s.messages = append(s.messages, msg)
	if maxMsgHistLimit > 0 && len(s.messages) > maxMsgHistLimit {
		s.messages = s.messages[len(s.messages)-maxMsgHistLimit:]
	}
}

func (s *AgentSession) shouldAutoReconnectNow() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.isLiveLocked() {
		return false
	}
	return !shouldSkipAutoReconnect(s.loggedOut, false, s.reconnecting, time.Now(), s.nextReconnectAt)
}

func (s *AgentSession) noteReconnectFailure() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reconnectAttempt = reconnectAttemptCapped(s.reconnectAttempt + 1)
	s.nextReconnectAt = time.Now().Add(reconnectDelayAfterAttempt(s.reconnectAttempt))
	s.reconnecting = false
	fmt.Printf("[SESSIONS] %s próximo reintento en %s (intento %d)\n",
		s.AgentCode, reconnectDelayAfterAttempt(s.reconnectAttempt), s.reconnectAttempt)
}

func (s *AgentSession) resetReconnectStateLocked() {
	s.reconnectAttempt = 0
	s.nextReconnectAt = time.Time{}
	s.loggedOut = false
	s.reconnecting = false
}

func (s *AgentSession) markDisconnectedLocked() {
	now := time.Now()
	dur := time.Duration(0)
	if !s.lastConnectedAt.IsZero() {
		dur = now.Sub(s.lastConnectedAt)
	}
	next, attempt := nextReconnectAtAfterDisconnect(now, s.lastConnectedAt, s.nextReconnectAt, s.reconnectAttempt, dur)
	s.lastDisconnectAt = now
	s.reconnectAttempt = attempt
	s.nextReconnectAt = next
	s.connected = false
}

func (s *AgentSession) connectExisting() error {
	s.mu.Lock()
	if s.loggedOut {
		s.mu.Unlock()
		return fmt.Errorf("session logged out; scan QR to login")
	}
	if s.isLiveLocked() {
		s.connected = true
		s.mu.Unlock()
		return nil
	}
	if s.reconnecting {
		s.mu.Unlock()
		return fmt.Errorf("reconnect already in progress")
	}

	disconnectAge := time.Duration(0)
	if !s.lastDisconnectAt.IsZero() {
		disconnectAge = time.Since(s.lastDisconnectAt)
	}
	neverConnected := s.lastConnectedAt.IsZero()
	clientExists := s.client != nil
	if !shouldReplaceWhatsAppClient(false, clientExists, neverConnected, disconnectAge) {
		s.mu.Unlock()
		return nil
	}

	s.reconnecting = true

	if s.client != nil {
		if s.isLiveLocked() {
			s.reconnecting = false
			s.connected = true
			s.mu.Unlock()
			return nil
		}
		s.client.Disconnect()
		s.client = nil
		s.connected = false
	}

	clientLog := newClientLogger(s.AgentCode)
	deviceStore, err := s.container.GetFirstDevice(context.Background())
	if err != nil {
		s.reconnecting = false
		s.mu.Unlock()
		return err
	}

	client := whatsmeow.NewClient(deviceStore, clientLog)
	configureWhatsAppClient(client)
	s.bindEvents(client)
	s.client = client
	s.mu.Unlock()

	err = client.Connect()
	if err != nil {
		s.mu.Lock()
		s.reconnecting = false
		s.mu.Unlock()
	}
	return err
}

func (s *AgentSession) Connect() (needsQR bool, err error) {
	return s.connect(false)
}

func (s *AgentSession) connect(fromPair bool) (needsQR bool, err error) {
	s.mu.Lock()
	if s.isLiveLocked() {
		s.connected = true
		s.resetReconnectStateLocked()
		s.mu.Unlock()
		return false, nil
	}

	s.resetReconnectStateLocked()

	// Sesión ya vinculada: no cortar el cliente para generar QR.
	if s.client != nil && s.isLoggedInLocked() {
		s.mu.Unlock()
		return false, s.connectExisting()
	}

	// /pair en curso, código vigente o llave de acceso pendiente/en confirmación: no recrear el socket.
	codeLive := s.pairCode != "" && time.Now().Before(s.pairExpires)
	passkeyLive := s.passkeyRequestLiveLocked() || s.passkeyReady
	if !fromPair && s.client != nil && s.client.IsConnected() && (s.pairBusy || codeLive || passkeyLive) {
		s.mu.Unlock()
		return true, nil
	}
	if fromPair && codeLive && s.client != nil && s.client.IsConnected() {
		s.mu.Unlock()
		return true, nil
	}

	// El socket viejo puede emitir timeout después del reemplazo. Esa generación se ignora.
	s.qrGen++
	s.stopQREmitterLocked()
	s.stopPasskeyDeadlineLocked()
	s.clearPasskeyLocked()
	if s.client != nil {
		s.client.Disconnect()
		s.client = nil
		s.connected = false
	}

	deviceStore, err := s.container.GetFirstDevice(context.Background())
	if err != nil {
		s.mu.Unlock()
		return false, err
	}

	clientLog := newClientLogger(s.AgentCode)
	client := whatsmeow.NewClient(deviceStore, clientLog)
	configureWhatsAppClient(client)
	s.bindEvents(client)
	s.client = client

	if client.Store.ID == nil {
		err = client.Connect()
		if err != nil {
			s.mu.Unlock()
			return false, err
		}
		s.pairCode = ""
		s.pairPhone = ""
		// 60s del primer QR + 20s × 5. Si llega PairPasskeyRequest, el socket se extiende hasta passkeyRequestTTL.
		s.pairExpires = time.Now().Add(pairSocketLifetime)
		s.mu.Unlock()
		return true, nil
	}

	err = client.Connect()
	s.mu.Unlock()
	return false, err
}

var (
	errPasskeyYaEmparejada = errors.New("sesión ya emparejada")
	errPasskeySinSocket    = errors.New("socket de emparejamiento no está listo")
	errPairYaVinculada     = errors.New("sesión ya vinculada")
	errPairSinSocket       = errors.New("socket de vinculación no está listo")
)

// Primer QR dura 60s y los cinco siguientes 20s. Ahí whatsmeow cierra el websocket.
const pairSocketLifetime = 160 * time.Second

// Whatsmeow conserva passkeyHandoffKey durante 5 minutos.
const passkeyRequestTTL = 4*time.Minute + 45*time.Second

func (s *AgentSession) stopQREmitterLocked() {
	if s.qrStop != nil {
		close(s.qrStop)
		s.qrStop = nil
	}
	s.qrRotateAdv = nil
}

func (s *AgentSession) stopPasskeyDeadlineLocked() {
	if s.passkeyTimer != nil {
		s.passkeyTimer.Stop()
		s.passkeyTimer = nil
	}
}

// startPasskeyDeadlineLocked mantiene vivo el socket de pairing durante la ventana de passkey
// (en vez de desconectarlo a los 160s del ciclo QR) y limpia el socket si el usuario abandona.
func (s *AgentSession) startPasskeyDeadlineLocked(qrGen uint64, d time.Duration) {
	s.stopPasskeyDeadlineLocked()
	if d <= 0 {
		return
	}
	s.passkeyTimer = time.AfterFunc(d, func() {
		s.mu.Lock()
		if s.qrGen != qrGen || s.isLoggedInLocked() {
			s.mu.Unlock()
			return
		}
		s.qrCode = ""
		s.stopQREmitterLocked()
		s.passkeyTimer = nil
		s.clearPairLocked()
		s.clearPasskeyLocked()
		client := s.client
		s.mu.Unlock()
		if client != nil {
			client.Disconnect()
		}
	})
}

func (s *AgentSession) startQREmitterLocked(qrGen uint64, codes []string) {
	s.stopQREmitterLocked()
	if len(codes) == 0 || s.passkeyRequestLiveLocked() || s.passkeyReady {
		return
	}
	list := append([]string(nil), codes...)
	stop := make(chan struct{})
	rotCh := make(chan *events.RotateADVSecret, 4)
	s.qrStop = stop
	s.qrRotateAdv = rotCh
	// Primer QR disponible de inmediato para GetQR() y waitPairSocket().
	s.qrCode = list[0]
	go s.runQREmitter(qrGen, list, stop, rotCh)
}

func (s *AgentSession) runQREmitter(qrGen uint64, codes []string, stop <-chan struct{}, rotCh <-chan *events.RotateADVSecret) {
	for {
		if len(codes) == 0 {
			s.mu.Lock()
			if s.qrGen != qrGen || s.isLoggedInLocked() || s.passkeyRequestLiveLocked() || s.passkeyReady {
				s.mu.Unlock()
				return
			}
			s.qrCode = ""
			s.stopQREmitterLocked()
			s.clearPairLocked()
			s.clearPasskeyLocked()
			client := s.client
			s.mu.Unlock()
			if client != nil {
				client.Disconnect()
			}
			return
		}

		timeout := 20 * time.Second
		if len(codes) == 6 {
			timeout = 60 * time.Second
		}
		nextCode := codes[0]
		codes = codes[1:]

		s.mu.Lock()
		if s.qrGen != qrGen || s.isLoggedInLocked() || s.passkeyRequestLiveLocked() || s.passkeyReady {
			s.mu.Unlock()
			return
		}
		s.qrCode = nextCode
		pairing := s.pairing
		s.mu.Unlock()

		// Durante la vinculación por teléfono el QR se ignora: no abrir el modal del CRM.
		if nextCode != "" && !pairing {
			s.dispatchWebhook("session.status", map[string]string{
				"status":  "need_scan",
				"qr_code": nextCode,
			})
		}

		timer := time.NewTimer(timeout)
		select {
		case <-timer.C:
		case <-stop:
			timer.Stop()
			return
		case rot := <-rotCh:
			timer.Stop()
			if rot != nil && rot.OldSecret != "" {
				updated := make([]string, len(codes)+1)
				updated[0] = strings.Replace(nextCode, rot.OldSecret, rot.NewSecret, 1)
				for i, c := range codes {
					updated[i+1] = strings.Replace(c, rot.OldSecret, rot.NewSecret, 1)
				}
				codes = updated
			}
		}
	}
}

func (s *AgentSession) clearPairLocked() {
	s.pairCode = ""
	s.pairPhone = ""
	s.pairExpires = time.Time{}
	s.pairing = false
}

func (s *AgentSession) clearPasskeyLocked() {
	s.passkeyPubKey = nil
	s.passkeyReqAt = time.Time{}
	s.passkeyCode = ""
	s.passkeySkip = false
	s.passkeyReady = false
	s.passkeyErr = ""
}

func (s *AgentSession) passkeyRequestLiveLocked() bool {
	return s.passkeyPubKey != nil && !s.passkeyReqAt.IsZero() && time.Since(s.passkeyReqAt) < passkeyRequestTTL
}

func qrEventEndsPairing(event string) bool {
	switch event {
	case "timeout", "success", "error":
		return true
	default:
		return strings.HasPrefix(event, "err-")
	}
}

func (s *AgentSession) GetQR() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.qrCode
}

func digitsOnly(phone string) string {
	var b strings.Builder
	b.Grow(len(phone))
	for _, r := range phone {
		if r >= '0' && r <= '9' {
			b.WriteRune(r)
		}
	}
	return b.String()
}

// WhatsApp responde 400 si el nombre no es "Navegador (Sistema)" de una lista corta.
var pairBrowserType = map[string]whatsmeow.PairClientType{
	"Chrome":  whatsmeow.PairClientChrome,
	"Edge":    whatsmeow.PairClientEdge,
	"Firefox": whatsmeow.PairClientFirefox,
	"Opera":   whatsmeow.PairClientOpera,
	"Safari":  whatsmeow.PairClientSafari,
}

var pairOSOK = map[string]bool{
	"Windows": true,
	"Mac OS":  true,
	"Linux":   true,
}

func splitPairDisplayName(name string) (browser, osName string, ok bool) {
	open := strings.IndexByte(name, '(')
	if open <= 1 || !strings.HasSuffix(name, ")") {
		return "", "", false
	}
	browser = strings.TrimSpace(name[:open])
	osName = strings.TrimSpace(name[open+1 : len(name)-1])
	if browser == "" || osName == "" {
		return "", "", false
	}
	return browser, osName, true
}

func pairDisplayName(name string) string {
	name = strings.TrimSpace(name)
	browser, osName, ok := splitPairDisplayName(name)
	if !ok || pairBrowserType[browser] == "" || !pairOSOK[osName] {
		return "Chrome (Linux)"
	}
	return browser + " (" + osName + ")"
}

func pairClientType(name string) whatsmeow.PairClientType {
	browser, _, ok := splitPairDisplayName(name)
	if !ok {
		return whatsmeow.PairClientChrome
	}
	if t, found := pairBrowserType[browser]; found {
		return t
	}
	return whatsmeow.PairClientChrome
}

// RequestPairCode devuelve el código de 8 dígitos para vincular sin QR.
// El teléfono va con código de país, sin +. El nombre que ve el celular es "Chrome (Linux)":
// WhatsApp rechaza cualquier texto que no sea Navegador (Sistema).
func (s *AgentSession) RequestPairCode(ctx context.Context, phone, displayName string) (code, normalized string, expiresIn int, err error) {
	s.pairMu.Lock()
	defer s.pairMu.Unlock()

	normalized = digitsOnly(phone)
	if len(normalized) <= 6 {
		return "", normalized, 0, whatsmeow.ErrPhoneNumberTooShort
	}
	if strings.HasPrefix(normalized, "0") {
		return "", normalized, 0, whatsmeow.ErrPhoneNumberIsNotInternational
	}
	displayName = pairDisplayName(displayName)

	if err = s.rejectIfAlreadyLinked(ctx); err != nil {
		return "", normalized, 0, err
	}

	s.mu.Lock()
	s.pairing = true
	s.pairBusy = true
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.pairBusy = false
		s.mu.Unlock()
	}()

	if _, err = s.connect(true); err != nil {
		s.mu.Lock()
		s.pairing = false
		s.mu.Unlock()
		return "", normalized, 0, err
	}

	client, err := s.waitPairSocket(ctx)
	if err != nil {
		s.mu.Lock()
		s.pairing = false
		s.mu.Unlock()
		return "", normalized, 0, err
	}

	code, err = client.PairPhone(ctx, normalized, true, pairClientType(displayName), displayName)
	if err != nil {
		s.mu.Lock()
		s.pairing = false
		s.mu.Unlock()
		return "", normalized, 0, err
	}

	s.mu.Lock()
	s.pairCode = code
	s.pairPhone = normalized
	if s.pairExpires.IsZero() || !time.Now().Before(s.pairExpires) {
		s.pairExpires = time.Now().Add(pairSocketLifetime)
	}
	expiresIn = int(time.Until(s.pairExpires).Seconds())
	s.mu.Unlock()
	if expiresIn < 1 {
		expiresIn = 1
	}
	return code, normalized, expiresIn, nil
}

func (s *AgentSession) rejectIfAlreadyLinked(ctx context.Context) error {
	s.mu.RLock()
	client := s.client
	loggedIn := s.isLoggedInLocked()
	container := s.container
	s.mu.RUnlock()
	if loggedIn || (client != nil && client.Store != nil && client.Store.ID != nil) {
		return errPairYaVinculada
	}
	if client != nil || container == nil {
		return nil
	}
	device, err := container.GetFirstDevice(ctx)
	if err != nil {
		return err
	}
	if device != nil && device.ID != nil {
		return errPairYaVinculada
	}
	return nil
}

func (s *AgentSession) waitPairSocket(ctx context.Context) (*whatsmeow.Client, error) {
	deadline := time.Now().Add(12 * time.Second)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	for {
		s.mu.RLock()
		client := s.client
		qr := s.qrCode
		loggedIn := s.isLoggedInLocked()
		s.mu.RUnlock()
		if loggedIn {
			return nil, errPairYaVinculada
		}
		if client != nil && client.IsConnected() && qr != "" {
			return client, nil
		}
		if time.Now().After(deadline) {
			return nil, errPairSinSocket
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// RequestPasskeyOptions devuelve el challenge recibido en PairPasskeyRequest si todavía
// está vigente (preservando passkeyHandoffKey), o pide uno nuevo al servidor si forceFresh es true
// o no llegó notificación previa. No llama a Connect y no toca una sesión ya emparejada.
func (s *AgentSession) RequestPasskeyOptions(ctx context.Context, forceFresh bool) (*types.WebAuthnPublicKey, bool, error) {
	s.mu.Lock()
	client := s.client
	loggedIn := s.isLoggedInLocked()
	live := client != nil && client.IsConnected()
	cached := s.passkeyPubKey
	cacheLive := !forceFresh && s.passkeyRequestLiveLocked()
	if !cacheLive {
		s.passkeyCode = ""
		s.passkeyReady = false
		s.passkeyErr = ""
	}
	s.mu.Unlock()
	if loggedIn || (client != nil && client.Store != nil && client.Store.ID != nil) {
		return nil, false, errPasskeyYaEmparejada
	}
	if client == nil || !live {
		return nil, false, errPasskeySinSocket
	}
	if cacheLive && cached != nil {
		return cached, true, nil
	}
	pub, err := client.DangerousInternals().GetPasskeyRequestOptions(ctx)
	if err != nil {
		return nil, false, err
	}
	s.mu.Lock()
	s.passkeyPubKey = pub
	s.passkeyReqAt = time.Now()
	s.passkeyErr = ""
	s.qrCode = ""
	s.stopQREmitterLocked()
	s.startPasskeyDeadlineLocked(s.qrGen, passkeyRequestTTL)
	s.mu.Unlock()
	return pub, false, nil
}

func (s *AgentSession) SendPasskey(ctx context.Context, resp *types.WebAuthnResponse) error {
	s.mu.Lock()
	client := s.client
	loggedIn := s.isLoggedInLocked()
	s.passkeyPubKey = nil
	s.passkeyReqAt = time.Time{}
	s.passkeyCode = ""
	s.passkeySkip = false
	s.passkeyReady = false
	s.passkeyErr = ""
	if !loggedIn && client != nil && client.IsConnected() {
		s.startPasskeyDeadlineLocked(s.qrGen, 2*time.Minute)
	}
	s.mu.Unlock()
	if loggedIn || client == nil || (client.Store != nil && client.Store.ID != nil) {
		return errPasskeyYaEmparejada
	}
	if !client.IsConnected() {
		return errPasskeySinSocket
	}
	return client.SendPasskeyResponse(ctx, resp)
}

func (s *AgentSession) WaitPasskeyOutcome(timeout time.Duration) (code string, skip bool, ready bool, passkeyErr string) {
	deadline := time.Now().Add(timeout)
	for {
		s.mu.RLock()
		code, skip, ready, passkeyErr = s.passkeyCode, s.passkeySkip, s.passkeyReady, s.passkeyErr
		loggedIn := s.isLoggedInLocked()
		s.mu.RUnlock()
		if loggedIn {
			return "", false, true, ""
		}
		if passkeyErr != "" {
			return "", false, false, passkeyErr
		}
		if ready {
			return code, skip, true, ""
		}
		if time.Now().After(deadline) {
			return "", false, false, ""
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func (s *AgentSession) Disconnect() {
	s.cancelDisconnectNotify()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stopQREmitterLocked()
	s.stopPasskeyDeadlineLocked()
	if s.client != nil {
		s.client.Disconnect()
	}
	s.client = nil
	s.connected = false
	s.qrCode = ""
	s.clearPairLocked()
	s.clearPasskeyLocked()
}

func (s *AgentSession) Logout(ctx context.Context) error {
	s.cancelDisconnectNotify()
	s.mu.Lock()
	client := s.client
	container := s.container
	s.client = nil
	s.connected = false
	s.loggedOut = true
	s.reconnecting = false
	s.reconnectAttempt = 0
	s.nextReconnectAt = time.Time{}
	s.qrCode = ""
	s.stopQREmitterLocked()
	s.stopPasskeyDeadlineLocked()
	s.clearPairLocked()
	s.clearPasskeyLocked()
	s.mu.Unlock()

	if client != nil {
		_ = client.Logout(ctx)
		client.Disconnect()
	}
	// El número bloqueado a veces no responde el logout. Igual se borra el aparato
	// guardado para que el próximo Connect pida un QR nuevo.
	if container != nil {
		device, err := container.GetFirstDevice(ctx)
		if err == nil && device != nil && device.ID != nil {
			_ = device.Delete(ctx)
		}
	}
	return nil
}

func (s *AgentSession) Client() (*whatsmeow.Client, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.client == nil || !s.isLoggedInLocked() {
		return nil, false
	}
	// No confiar solo en s.connected: puede quedar true con websocket muerto
	// (luego falla usync: "websocket not connected").
	if !s.client.IsConnected() {
		return nil, false
	}
	return s.client, true
}

// EnsureConnected espera la reconexión automática. No hace login nuevo en cada envío.
func (s *AgentSession) EnsureConnected() error {
	if _, ok := s.Client(); ok {
		return nil
	}

	s.mu.RLock()
	loggedOut := s.loggedOut
	nextAt := s.nextReconnectAt
	s.mu.RUnlock()
	if loggedOut {
		return fmt.Errorf("session logged out")
	}

	deadline := time.Now().Add(ensureConnectedWait)
	for time.Now().Before(deadline) {
		if _, ok := s.Client(); ok {
			return nil
		}
		time.Sleep(ensureConnectedStep)
	}
	if _, ok := s.Client(); ok {
		return nil
	}

	if !nextAt.IsZero() && time.Now().Before(nextAt) {
		return fmt.Errorf("websocket not connected; reconnect scheduled in %s", time.Until(nextAt).Round(time.Second))
	}

	if err := s.connectExisting(); err != nil {
		return err
	}
	waitDeadline := time.Now().Add(ensureConnectedWait)
	for time.Now().Before(waitDeadline) {
		if _, ok := s.Client(); ok {
			return nil
		}
		time.Sleep(ensureConnectedStep)
	}
	if _, ok := s.Client(); ok {
		return nil
	}
	return fmt.Errorf("websocket still not connected after reconnect")
}

func (s *AgentSession) Messages() []MessageEvent {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]MessageEvent, len(s.messages))
	copy(out, s.messages)
	return out
}

func (s *AgentSession) storeSentMessage(id, toJID, body, msgType string, timestamp int64, phoneHint ...string) {
	myJID := ""
	s.mu.RLock()
	if s.client != nil && s.client.Store.ID != nil {
		myJID = s.client.Store.ID.String()
	}
	s.mu.RUnlock()

	msg := MessageEvent{
		ID:        id,
		From:      myJID,
		To:        toJID,
		ChatJID:   toJID,
		Body:      body,
		Type:      msgType,
		Timestamp: timestamp,
		IsGroup:   strings.Contains(toJID, "@g.us"),
		IsFromMe:  true,
		PushName:  "Yo",
	}

	// Completar sender_pn / sender_lid para que el CRM pueda resolver el teléfono
	// (los envíos vía API no generan events.Message de WhatsApp).
	parsed := parseJID(toJID)
	if parsed.Server == types.DefaultUserServer && parsed.User != "" {
		msg.SenderPN = parsed.User
	} else if parsed.Server == types.HiddenUserServer {
		msg.SenderLID = stripDeviceFromUser(parsed.User)
		if _, pnUser := s.resolvePNFromLID(parsed); pnUser != "" {
			msg.SenderPN = pnUser
		}
	}
	if msg.SenderPN == "" && len(phoneHint) > 0 && phoneHint[0] != "" {
		msg.SenderPN = phoneHint[0]
	}
	if !parsed.IsEmpty() && msg.SenderPN != "" {
		s.rememberPeerJID(msg.SenderPN, parsed)
	}

	s.appendMessage(msg)
	// Persistir en CRM: sin esto, los recordatorios/cron aparecen "enviados"
	// en logs pero nunca llegan a chats/messages de Supabase.
	s.dispatchWebhook("messages.upsert", msg)
}

const maxPollOptionsStored = 200

func (s *AgentSession) pollOptionsPath() string {
	if s.sessionDir == "" {
		return ""
	}
	return filepath.Join(s.sessionDir, "poll_options.json")
}

func (s *AgentSession) loadPollOptionsFromDisk() {
	path := s.pollOptionsPath()
	if path == "" {
		return
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return
	}
	var stored map[string][]string
	if err := json.Unmarshal(data, &stored); err != nil || len(stored) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, opts := range stored {
		if id == "" || len(opts) == 0 {
			continue
		}
		s.pollOptions[id] = opts
		s.pollOrder = append(s.pollOrder, id)
	}
	fmt.Printf("[POLL][%s] loaded %d poll option maps from disk\n", s.AgentCode, len(s.pollOptions))
}

func (s *AgentSession) persistPollOptionsLocked() {
	path := s.pollOptionsPath()
	if path == "" {
		return
	}
	data, err := json.Marshal(s.pollOptions)
	if err != nil {
		return
	}
	_ = os.WriteFile(path, data, 0o644)
}

func (s *AgentSession) storePollOptions(messageID string, options []string) {
	if messageID == "" || len(options) == 0 {
		return
	}
	copied := make([]string, len(options))
	copy(copied, options)

	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.pollOptions[messageID]; !exists {
		s.pollOrder = append(s.pollOrder, messageID)
	}
	s.pollOptions[messageID] = copied
	for len(s.pollOrder) > maxPollOptionsStored {
		oldest := s.pollOrder[0]
		s.pollOrder = s.pollOrder[1:]
		delete(s.pollOptions, oldest)
	}
	s.persistPollOptionsLocked()
}

func (s *AgentSession) getPollOptions(messageID string) []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	opts, ok := s.pollOptions[messageID]
	if !ok || len(opts) == 0 {
		return nil
	}
	out := make([]string, len(opts))
	copy(out, opts)
	return out
}

func matchPollSelection(options []string, selected [][]byte) (int, string) {
	if len(options) == 0 || len(selected) == 0 {
		return -1, ""
	}
	hashes := whatsmeow.HashPollOptions(options)
	for _, sel := range selected {
		for i, h := range hashes {
			if bytes.Equal(sel, h) {
				return i, options[i]
			}
		}
	}
	return -1, ""
}

func (s *AgentSession) resolvePollVote(pollID string, selected [][]byte) (options []string, idx int, text string) {
	if pollID != "" {
		options = s.getPollOptions(pollID)
		if idx, text = matchPollSelection(options, selected); idx >= 0 {
			return options, idx, text
		}
	}

	s.mu.RLock()
	ids := append([]string(nil), s.pollOrder...)
	copied := make(map[string][]string, len(s.pollOptions))
	for id, opts := range s.pollOptions {
		next := make([]string, len(opts))
		copy(next, opts)
		copied[id] = next
	}
	s.mu.RUnlock()

	for i := len(ids) - 1; i >= 0; i-- {
		opts := copied[ids[i]]
		if idx, text = matchPollSelection(opts, selected); idx >= 0 {
			return opts, idx, text
		}
	}
	return nil, -1, ""
}

func (s *AgentSession) pollVoterPhone(info types.MessageInfo) string {
	if phone := s.resolveJIDToPhone(info.Chat); phone != "" {
		return phone
	}
	if info.RecipientAlt.User != "" {
		if phone := s.resolveJIDToPhone(info.RecipientAlt); phone != "" {
			return phone
		}
	}
	if info.SenderAlt.User != "" {
		if phone := s.resolveJIDToPhone(info.SenderAlt); phone != "" {
			return phone
		}
	}
	return s.resolveJIDToPhone(info.Sender)
}

// handlePollVote desencripta el voto y lo reenvía al CRM como button_reply (opt_N / body=N).
func (s *AgentSession) handlePollVote(evt *events.Message) {
	if evt == nil || evt.Message == nil {
		return
	}
	pollUpdate := evt.Message.GetPollUpdateMessage()
	if pollUpdate == nil {
		return
	}

	s.mu.RLock()
	client := s.client
	s.mu.RUnlock()
	if client == nil {
		fmt.Printf("[POLL_VOTE][%s] no client\n", s.AgentCode)
		return
	}

	vote, err := client.DecryptPollVote(context.Background(), evt)
	if err != nil {
		fmt.Printf("[POLL_VOTE][%s] decrypt failed: %v\n", s.AgentCode, err)
		return
	}

	pollKey := pollUpdate.GetPollCreationMessageKey()
	pollID := ""
	if pollKey != nil {
		pollID = pollKey.GetID()
	}
	_, selectedIdx, selectedText := s.resolvePollVote(pollID, vote.GetSelectedOptions())

	msg := s.messageFromEvent(evt.Info, evt.Message)
	msg.Type = "button_reply"
	msg.PollID = pollID
	msg.IsFromMe = false
	if voter := s.pollVoterPhone(evt.Info); voter != "" {
		msg.SenderPN = voter
	}
	if selectedIdx >= 0 {
		num := selectedIdx + 1
		msg.ButtonID = fmt.Sprintf("opt_%d", num)
		msg.Body = selectedText
		msg.PollOption = selectedText
	} else if selectedText != "" {
		msg.Body = selectedText
		msg.PollOption = selectedText
	} else {
		fmt.Printf("[POLL_VOTE][%s] id=%s poll=%s — sin opciones guardadas (hashes=%d)\n",
			s.AgentCode, msg.ID, pollID, len(vote.GetSelectedOptions()))
		msg.Body = ""
		msg.Type = "poll_vote"
	}

	fmt.Printf("[POLL_VOTE][%s] id=%s poll=%s fromMe=%v pn=%s button_id=%q body=%q option=%q\n",
		s.AgentCode, msg.ID, pollID, evt.Info.IsFromMe, msg.SenderPN, msg.ButtonID, msg.Body, selectedText)

	if msg.Body == "" && msg.ButtonID == "" {
		return
	}

	s.appendMessage(msg)

	voteKey := strings.TrimSpace(pollID) + "|" + strings.TrimSpace(msg.SenderPN) + "|" + strings.TrimSpace(msg.PollOption+msg.ButtonID+msg.Body)
	s.mu.Lock()
	if voteKey != "" && voteKey == s.lastPollVoteKey && time.Since(s.lastPollVoteAt) < 15*time.Second {
		s.mu.Unlock()
		fmt.Printf("[POLL_VOTE][%s] duplicado ignorado key=%s\n", s.AgentCode, voteKey)
		return
	}
	s.lastPollVoteKey = voteKey
	s.lastPollVoteAt = time.Now()
	s.mu.Unlock()

	// Un solo webhook: upsert+button+poll disparaba 3 respuestas y Meta lo marca como spam.
	s.dispatchWebhook("messages.poll", msg)
}

func jidPhoneUser(jid types.JID) string {
	if jid.Server == types.DefaultUserServer && jid.User != "" {
		return jid.User
	}
	return ""
}

func stripDeviceFromUser(user string) string {
	if idx := strings.Index(user, ":"); idx > 0 {
		return user[:idx]
	}
	return user
}

func normalizeLIDJID(jid types.JID) types.JID {
	if jid.IsEmpty() || jid.Server != types.HiddenUserServer {
		return jid
	}
	user := stripDeviceFromUser(jid.User)
	if user == jid.User {
		return jid
	}
	return types.NewJID(user, types.HiddenUserServer)
}

func lidUserFromJID(jid types.JID) string {
	if jid.Server != types.HiddenUserServer {
		return ""
	}
	return stripDeviceFromUser(jid.User)
}

func (s *AgentSession) resolvePNFromLID(jid types.JID) (types.JID, string) {
	jid = normalizeLIDJID(jid)
	if jid.IsEmpty() || jid.Server != types.HiddenUserServer {
		return jid, ""
	}
	s.mu.RLock()
	client := s.client
	s.mu.RUnlock()
	if client == nil {
		return jid, ""
	}
	pn, err := client.Store.LIDs.GetPNForLID(context.Background(), jid)
	if err != nil || pn.IsEmpty() {
		return jid, ""
	}
	return pn, pn.User
}

func (s *AgentSession) resolveJIDToPhone(jid types.JID) string {
	if phone := jidPhoneUser(jid); phone != "" {
		return phone
	}
	if jid.Server == types.HiddenUserServer {
		if _, phone := s.resolvePNFromLID(jid); phone != "" {
			return phone
		}
	}
	return ""
}

func (s *AgentSession) enrichJIDs(info types.MessageInfo) (chatJID, senderPN, senderLID string) {
	chatJID = info.Chat.String()

	// En chats 1:1 salientes (IsFromMe), info.Sender/info.SenderAlt son del PROPIO agente,
	// nunca del contacto destino. El destinatario está en info.RecipientAlt / info.Chat.
	if !info.IsGroup && info.IsFromMe {
		if info.Chat.Server == types.HiddenUserServer {
			senderLID = lidUserFromJID(info.Chat)
		} else if info.RecipientAlt.Server == types.HiddenUserServer {
			senderLID = lidUserFromJID(info.RecipientAlt)
		}

		if info.RecipientAlt.User != "" {
			chatJID = info.RecipientAlt.String()
			senderPN = s.resolveJIDToPhone(info.RecipientAlt)
		}
		if senderPN == "" {
			senderPN = s.resolveJIDToPhone(info.Chat)
		}
	} else {
		if info.Sender.Server == types.HiddenUserServer {
			senderLID = lidUserFromJID(info.Sender)
		} else if info.SenderAlt.Server == types.HiddenUserServer {
			senderLID = lidUserFromJID(info.SenderAlt)
		} else if !info.IsGroup && info.Chat.Server == types.HiddenUserServer {
			senderLID = lidUserFromJID(info.Chat)
		}

		if !info.IsGroup && info.SenderAlt.User != "" {
			chatJID = info.SenderAlt.String()
			senderPN = info.SenderAlt.User
		} else if info.Chat.Server == types.HiddenUserServer && info.RecipientAlt.User != "" {
			chatJID = info.RecipientAlt.String()
			senderPN = info.RecipientAlt.User
		}

		if senderPN == "" {
			senderPN = s.resolveJIDToPhone(info.SenderAlt)
		}
		if senderPN == "" {
			senderPN = s.resolveJIDToPhone(info.Sender)
		}
	}

	if chatParsed, err := types.ParseJID(chatJID); err == nil {
		if resolved, phone := s.resolvePNFromLID(chatParsed); phone != "" {
			chatJID = resolved.ToNonAD().String()
			if senderPN == "" {
				senderPN = phone
			}
		} else if chatParsed.Server == types.HiddenUserServer {
			chatJID = normalizeLIDJID(chatParsed).String()
		} else if chatParsed.Server == types.DefaultUserServer {
			chatJID = chatParsed.ToNonAD().String()
		}
	}

	if senderPN == "" && chatJID != "" {
		if chatParsed, err := types.ParseJID(chatJID); err == nil {
			senderPN = s.resolveJIDToPhone(chatParsed)
		}
	}

	return chatJID, senderPN, senderLID
}

func savedContactName(info types.ContactInfo) string {
	if !info.Found {
		return ""
	}
	name := strings.TrimSpace(info.FullName)
	if name == "" {
		name = strings.TrimSpace(info.FirstName)
	}
	return name
}

func (s *AgentSession) lookupSavedName(jids []types.JID) string {
	s.mu.RLock()
	client := s.client
	s.mu.RUnlock()
	if client == nil || client.Store == nil || client.Store.Contacts == nil {
		return ""
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for _, jid := range jids {
		if jid.IsEmpty() || jid.Server == types.GroupServer || jid.Server == types.BroadcastServer {
			continue
		}
		contact, err := client.Store.Contacts.GetContact(ctx, jid.ToNonAD())
		if err != nil {
			continue
		}
		if name := savedContactName(contact); name != "" {
			return name
		}
	}
	return ""
}

func (s *AgentSession) savedNameForMessage(info types.MessageInfo, senderPN, senderLID string) string {
	if info.IsGroup {
		return ""
	}
	jids := make([]types.JID, 0, 4)
	add := func(j types.JID) {
		if j.IsEmpty() || j.Server == types.GroupServer || j.Server == types.BroadcastServer {
			return
		}
		j = j.ToNonAD()
		for _, existing := range jids {
			if existing == j {
				return
			}
		}
		jids = append(jids, j)
	}
	if info.IsFromMe {
		add(info.Chat)
	} else {
		add(info.Sender)
		add(info.Chat)
	}
	phone := strings.TrimPrefix(strings.TrimSpace(senderPN), "+")
	if phone != "" {
		add(types.NewJID(phone, types.DefaultUserServer))
	}
	lid := strings.TrimSuffix(strings.TrimSpace(senderLID), "@lid")
	if lid != "" {
		add(types.NewJID(lid, types.HiddenUserServer))
	}
	return s.lookupSavedName(jids)
}

func (s *AgentSession) messageFromEvent(info types.MessageInfo, message *waE2E.Message) MessageEvent {
	chatJID, senderPN, senderLID := s.enrichJIDs(info)

	msg := MessageEvent{
		ID:        info.ID,
		From:      info.Sender.String(),
		To:        chatJID,
		ChatJID:   chatJID,
		SenderPN:  senderPN,
		SenderLID: senderLID,
		Timestamp: info.Timestamp.Unix(),
		IsGroup:   info.IsGroup,
		IsFromMe:  info.IsFromMe,
		PushName:  info.PushName,
		FullName:  s.savedNameForMessage(info, senderPN, senderLID),
	}
	extractMessageContent(message, &msg)
	if msg.Type == "" {
		msg.Type = "unknown"
		if fields := describeUnknownProtoFields(message); fields != "" {
			fmt.Printf("[UNKNOWN-TYPE][%s] id=%s pn=%s fromMe=%v fields=%s\n",
				s.AgentCode, info.ID, senderPN, info.IsFromMe, fields)
		}
	}
	s.rememberInboundPeer(info, senderPN, chatJID)
	return msg
}

func (s *AgentSession) storeRawMedia(id string, message *waE2E.Message) {
	if id == "" || message == nil || maxRawMediaLimit <= 0 {
		return
	}
	slim := slimMediaMessage(message)
	if slim == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.rawMedia[id]; !exists {
		s.rawOrder = append(s.rawOrder, id)
	}
	s.rawMedia[id] = slim
	for len(s.rawOrder) > maxRawMediaLimit {
		oldest := s.rawOrder[0]
		s.rawOrder = s.rawOrder[1:]
		delete(s.rawMedia, oldest)
	}
}

func (s *AgentSession) getRawMedia(id string) (*waE2E.Message, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	msg, ok := s.rawMedia[id]
	return msg, ok
}

func (s *AgentSession) getMessageByID(id string) (MessageEvent, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, msg := range s.messages {
		if msg.ID == id {
			return msg, true
		}
	}
	return MessageEvent{}, false
}

func messageEventToProto(evt MessageEvent) *waE2E.Message {
	if !evt.HasMedia || (evt.MediaURL == "" && evt.DirectPath == "") {
		return nil
	}
	mk, _ := base64.StdEncoding.DecodeString(evt.MediaKey)
	fe, _ := base64.StdEncoding.DecodeString(evt.FileEncSHA256)
	fs, _ := base64.StdEncoding.DecodeString(evt.FileSHA256)
	msg := &waE2E.Message{}
	switch evt.Type {
	case "image":
		msg.ImageMessage = &waE2E.ImageMessage{
			URL:           proto.String(evt.MediaURL),
			Mimetype:      proto.String(evt.Mimetype),
			MediaKey:      mk,
			DirectPath:    proto.String(evt.DirectPath),
			FileEncSHA256: fe,
			FileSHA256:    fs,
			FileLength:    proto.Uint64(evt.FileLength),
			Width:         proto.Uint32(evt.Width),
			Height:        proto.Uint32(evt.Height),
		}
	case "video":
		msg.VideoMessage = &waE2E.VideoMessage{
			URL:           proto.String(evt.MediaURL),
			Mimetype:      proto.String(evt.Mimetype),
			MediaKey:      mk,
			DirectPath:    proto.String(evt.DirectPath),
			FileEncSHA256: fe,
			FileSHA256:    fs,
			FileLength:    proto.Uint64(evt.FileLength),
			Width:         proto.Uint32(evt.Width),
			Height:        proto.Uint32(evt.Height),
			Seconds:       proto.Uint32(evt.Seconds),
		}
	case "sticker":
		msg.StickerMessage = &waE2E.StickerMessage{
			URL:           proto.String(evt.MediaURL),
			Mimetype:      proto.String(evt.Mimetype),
			MediaKey:      mk,
			DirectPath:    proto.String(evt.DirectPath),
			FileEncSHA256: fe,
			FileSHA256:    fs,
			FileLength:    proto.Uint64(evt.FileLength),
			Width:         proto.Uint32(evt.Width),
			Height:        proto.Uint32(evt.Height),
		}
	case "audio", "ptt":
		msg.AudioMessage = &waE2E.AudioMessage{
			URL:           proto.String(evt.MediaURL),
			Mimetype:      proto.String(evt.Mimetype),
			MediaKey:      mk,
			DirectPath:    proto.String(evt.DirectPath),
			FileEncSHA256: fe,
			FileSHA256:    fs,
			FileLength:    proto.Uint64(evt.FileLength),
			Seconds:       proto.Uint32(evt.Seconds),
			PTT:           proto.Bool(evt.Type == "ptt"),
		}
	case "document":
		msg.DocumentMessage = &waE2E.DocumentMessage{
			URL:           proto.String(evt.MediaURL),
			Mimetype:      proto.String(evt.Mimetype),
			MediaKey:      mk,
			DirectPath:    proto.String(evt.DirectPath),
			FileEncSHA256: fe,
			FileSHA256:    fs,
			FileLength:    proto.Uint64(evt.FileLength),
			FileName:      proto.String(evt.FileName),
		}
	default:
		return nil
	}
	return msg
}

func b64(data []byte) string {
	if len(data) == 0 {
		return ""
	}
	return base64.StdEncoding.EncodeToString(data)
}

func unwrapMessage(msg *waE2E.Message) *waE2E.Message {
	return unwrapMessageDepth(msg, 0)
}

func unwrapMessageDepth(msg *waE2E.Message, depth int) *waE2E.Message {
	if msg == nil || depth >= 8 {
		return msg
	}
	switch {
	case msg.GetDeviceSentMessage() != nil && msg.GetDeviceSentMessage().GetMessage() != nil:
		return unwrapMessageDepth(msg.GetDeviceSentMessage().GetMessage(), depth+1)
	case msg.GetEphemeralMessage() != nil && msg.GetEphemeralMessage().GetMessage() != nil:
		return unwrapMessageDepth(msg.GetEphemeralMessage().GetMessage(), depth+1)
	case msg.GetViewOnceMessage() != nil && msg.GetViewOnceMessage().GetMessage() != nil:
		return unwrapMessageDepth(msg.GetViewOnceMessage().GetMessage(), depth+1)
	case msg.GetViewOnceMessageV2() != nil && msg.GetViewOnceMessageV2().GetMessage() != nil:
		return unwrapMessageDepth(msg.GetViewOnceMessageV2().GetMessage(), depth+1)
	case msg.GetViewOnceMessageV2Extension() != nil && msg.GetViewOnceMessageV2Extension().GetMessage() != nil:
		return unwrapMessageDepth(msg.GetViewOnceMessageV2Extension().GetMessage(), depth+1)
	case msg.GetDocumentWithCaptionMessage() != nil && msg.GetDocumentWithCaptionMessage().GetMessage() != nil:
		return unwrapMessageDepth(msg.GetDocumentWithCaptionMessage().GetMessage(), depth+1)
	case msg.GetEditedMessage() != nil && msg.GetEditedMessage().GetMessage() != nil:
		return unwrapMessageDepth(msg.GetEditedMessage().GetMessage(), depth+1)
	case msg.GetLottieStickerMessage() != nil && msg.GetLottieStickerMessage().GetMessage() != nil:
		return unwrapMessageDepth(msg.GetLottieStickerMessage().GetMessage(), depth+1)
	case msg.GetAssociatedChildMessage() != nil && msg.GetAssociatedChildMessage().GetMessage() != nil:
		return unwrapMessageDepth(msg.GetAssociatedChildMessage().GetMessage(), depth+1)
	case msg.GetBotInvokeMessage() != nil && msg.GetBotInvokeMessage().GetMessage() != nil:
		return unwrapMessageDepth(msg.GetBotInvokeMessage().GetMessage(), depth+1)
	case msg.GetGroupMentionedMessage() != nil && msg.GetGroupMentionedMessage().GetMessage() != nil:
		return unwrapMessageDepth(msg.GetGroupMentionedMessage().GetMessage(), depth+1)
	case msg.GetPollCreationMessageV4() != nil && msg.GetPollCreationMessageV4().GetMessage() != nil:
		return unwrapMessageDepth(msg.GetPollCreationMessageV4().GetMessage(), depth+1)
	default:
		return msg
	}
}

func describeUnknownProtoFields(msg *waE2E.Message) string {
	u := unwrapMessage(msg)
	if u == nil {
		return ""
	}
	var names []string
	u.ProtoReflect().Range(func(fd protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
		n := string(fd.Name())
		// Ignorar metadatos estructurales sin contenido visible (ej. cabecera de álbum o contextInfo solo)
		if n == "messageContextInfo" || n == "albumMessage" {
			return true
		}
		names = append(names, n)
		return true
	})
	if len(names) == 0 {
		return ""
	}
	sort.Strings(names)
	return strings.Join(names, ",")
}

func firstPollCreationMessage(msg *waE2E.Message) *waE2E.PollCreationMessage {
	if msg == nil {
		return nil
	}
	switch {
	case msg.GetPollCreationMessage() != nil:
		return msg.GetPollCreationMessage()
	case msg.GetPollCreationMessageV2() != nil:
		return msg.GetPollCreationMessageV2()
	case msg.GetPollCreationMessageV3() != nil:
		return msg.GetPollCreationMessageV3()
	case msg.GetPollCreationMessageV5() != nil:
		return msg.GetPollCreationMessageV5()
	case msg.GetPollCreationMessageV6() != nil:
		return msg.GetPollCreationMessageV6()
	default:
		return nil
	}
}

func formatPollCreationText(pm *waE2E.PollCreationMessage) string {
	if pm == nil {
		return ""
	}
	title := strings.TrimSpace(pm.GetName())
	var lines []string
	if title != "" {
		lines = append(lines, "📊 "+title)
	}
	for i, opt := range pm.GetOptions() {
		if opt == nil {
			continue
		}
		name := strings.TrimSpace(opt.GetOptionName())
		if name != "" {
			lines = append(lines, fmt.Sprintf("%d. %s", i+1, name))
		}
	}
	if len(lines) == 0 {
		return "📊 Encuesta"
	}
	return strings.Join(lines, "\n")
}

func joinNonEmptyLines(parts ...string) string {
	var out []string
	for _, p := range parts {
		if s := strings.TrimSpace(p); s != "" {
			out = append(out, s)
		}
	}
	return strings.Join(out, "\n")
}

func fillMediaFields(evt *MessageEvent, url, mimetype, directPath string, mediaKey, fileEnc, fileSha []byte, fileLength uint64, fileName string, width, height, seconds uint32) {
	evt.HasMedia = true
	evt.MediaURL = url
	evt.Mimetype = mimetype
	evt.DirectPath = directPath
	evt.MediaKey = b64(mediaKey)
	evt.FileEncSHA256 = b64(fileEnc)
	evt.FileSHA256 = b64(fileSha)
	evt.FileLength = fileLength
	if fileName != "" {
		evt.FileName = fileName
	}
	if width > 0 {
		evt.Width = width
	}
	if height > 0 {
		evt.Height = height
	}
	if seconds > 0 {
		evt.Seconds = seconds
	}
}

func extractMessageContent(msg *waE2E.Message, evt *MessageEvent) {
	msg = unwrapMessage(msg)
	if msg == nil {
		return
	}
	switch {
	case msg.GetConversation() != "":
		evt.Body = msg.GetConversation()
		evt.Type = "text"
	case msg.GetExtendedTextMessage() != nil:
		evt.Body = msg.GetExtendedTextMessage().GetText()
		evt.Type = "text"
	case msg.GetImageMessage() != nil:
		im := msg.GetImageMessage()
		evt.Type = "image"
		evt.Body = im.GetCaption()
		fillMediaFields(evt, im.GetURL(), im.GetMimetype(), im.GetDirectPath(), im.GetMediaKey(), im.GetFileEncSHA256(), im.GetFileSHA256(), im.GetFileLength(), "", im.GetWidth(), im.GetHeight(), 0)
	case msg.GetVideoMessage() != nil || msg.GetPtvMessage() != nil:
		vm := msg.GetVideoMessage()
		if vm == nil {
			vm = msg.GetPtvMessage()
		}
		mime := vm.GetMimetype()
		if vm.GetGifPlayback() || strings.Contains(mime, "webp") {
			evt.Type = "sticker"
			evt.IsAnimatedSticker = vm.GetGifPlayback()
			fillMediaFields(evt, vm.GetURL(), mime, vm.GetDirectPath(), vm.GetMediaKey(), vm.GetFileEncSHA256(), vm.GetFileSHA256(), vm.GetFileLength(), "", vm.GetWidth(), vm.GetHeight(), vm.GetSeconds())
		} else {
			evt.Type = "video"
			evt.Body = vm.GetCaption()
			fillMediaFields(evt, vm.GetURL(), mime, vm.GetDirectPath(), vm.GetMediaKey(), vm.GetFileEncSHA256(), vm.GetFileSHA256(), vm.GetFileLength(), "", vm.GetWidth(), vm.GetHeight(), vm.GetSeconds())
		}
	case msg.GetStickerMessage() != nil:
		sm := msg.GetStickerMessage()
		evt.Type = "sticker"
		fillMediaFields(evt, sm.GetURL(), sm.GetMimetype(), sm.GetDirectPath(), sm.GetMediaKey(), sm.GetFileEncSHA256(), sm.GetFileSHA256(), sm.GetFileLength(), "", sm.GetWidth(), sm.GetHeight(), 0)
	case msg.GetDocumentMessage() != nil:
		dm := msg.GetDocumentMessage()
		evt.Type = "document"
		evt.Body = dm.GetCaption()
		if evt.Body == "" {
			evt.Body = dm.GetFileName()
		}
		fillMediaFields(evt, dm.GetURL(), dm.GetMimetype(), dm.GetDirectPath(), dm.GetMediaKey(), dm.GetFileEncSHA256(), dm.GetFileSHA256(), dm.GetFileLength(), dm.GetFileName(), 0, 0, 0)
	case msg.GetAudioMessage() != nil:
		am := msg.GetAudioMessage()
		evt.Type = "audio"
		if am.GetPTT() {
			evt.Type = "ptt"
		}
		fillMediaFields(evt, am.GetURL(), am.GetMimetype(), am.GetDirectPath(), am.GetMediaKey(), am.GetFileEncSHA256(), am.GetFileSHA256(), am.GetFileLength(), "", 0, 0, am.GetSeconds())
	case msg.GetContactMessage() != nil:
		evt.Type = "contact"
		evt.Body = msg.GetContactMessage().GetDisplayName()
	case msg.GetContactsArrayMessage() != nil:
		ca := msg.GetContactsArrayMessage()
		evt.Type = "contact"
		var names []string
		for _, c := range ca.GetContacts() {
			if c != nil && strings.TrimSpace(c.GetDisplayName()) != "" {
				names = append(names, strings.TrimSpace(c.GetDisplayName()))
			}
		}
		if len(names) > 0 {
			evt.Body = strings.Join(names, ", ")
		} else {
			evt.Body = strings.TrimSpace(ca.GetDisplayName())
		}
	case msg.GetLocationMessage() != nil:
		evt.Type = "location"
		loc := msg.GetLocationMessage()
		evt.Latitude = loc.GetDegreesLatitude()
		evt.Longitude = loc.GetDegreesLongitude()
		evt.Address = strings.TrimSpace(loc.GetName())
		if addr := strings.TrimSpace(loc.GetAddress()); addr != "" {
			if evt.Address != "" {
				evt.Address = evt.Address + " — " + addr
			} else {
				evt.Address = addr
			}
		}
		evt.Body = fmt.Sprintf("📍 %.6f, %.6f", evt.Latitude, evt.Longitude)
		if evt.Address != "" {
			evt.Body = evt.Address
		}
	case msg.GetLiveLocationMessage() != nil:
		evt.Type = "location"
		loc := msg.GetLiveLocationMessage()
		evt.Latitude = loc.GetDegreesLatitude()
		evt.Longitude = loc.GetDegreesLongitude()
		evt.Address = strings.TrimSpace(loc.GetCaption())
		evt.Body = fmt.Sprintf("📍 Ubicación en vivo: %.6f, %.6f", evt.Latitude, evt.Longitude)
		if evt.Address != "" {
			evt.Body = "📍 " + evt.Address
		}
	case msg.GetReactionMessage() != nil:
		rm := msg.GetReactionMessage()
		evt.Type = "reaction"
		evt.Body = rm.GetText()
		if key := rm.GetKey(); key != nil {
			evt.ReactionTargetID = key.GetID()
		}
	case msg.GetButtonsResponseMessage() != nil:
		br := msg.GetButtonsResponseMessage()
		evt.Type = "button_reply"
		evt.Body = strings.TrimSpace(br.GetSelectedDisplayText())
		evt.ButtonID = strings.TrimSpace(br.GetSelectedButtonID())
		if evt.Body == "" {
			evt.Body = evt.ButtonID
		}
	case msg.GetTemplateButtonReplyMessage() != nil:
		tr := msg.GetTemplateButtonReplyMessage()
		evt.Type = "button_reply"
		evt.Body = strings.TrimSpace(tr.GetSelectedDisplayText())
		evt.ButtonID = strings.TrimSpace(tr.GetSelectedID())
		if evt.Body == "" {
			evt.Body = evt.ButtonID
		}
	case msg.GetListResponseMessage() != nil:
		lr := msg.GetListResponseMessage()
		evt.Type = "list_reply"
		evt.Body = strings.TrimSpace(lr.GetTitle())
		if single := lr.GetSingleSelectReply(); single != nil {
			evt.ButtonID = strings.TrimSpace(single.GetSelectedRowID())
			if evt.Body == "" {
				evt.Body = evt.ButtonID
			}
		}
	case msg.GetInteractiveResponseMessage() != nil:
		ir := msg.GetInteractiveResponseMessage()
		evt.Type = "button_reply"
		if body := ir.GetBody(); body != nil {
			if t := strings.TrimSpace(body.GetText()); t != "" {
				evt.Body = t
			}
		}
		if nf := ir.GetNativeFlowResponseMessage(); nf != nil {
			params := strings.TrimSpace(nf.GetParamsJSON())
			if id := extractButtonIDFromParams(params); id != "" {
				evt.ButtonID = id
			}
			if display := extractButtonDisplayFromParams(params); display != "" {
				evt.Body = display
			}
			// Si params_json viene anidado (string JSON dentro de JSON)
			if evt.ButtonID == "" {
				if nested := extractJSONStringField(params, "params_json"); nested != "" {
					if id := extractButtonIDFromParams(nested); id != "" {
						evt.ButtonID = id
					}
					if display := extractButtonDisplayFromParams(nested); display != "" {
						evt.Body = display
					}
				}
			}
			if evt.Body == "" && nf.GetName() != "" && evt.ButtonID == "" {
				evt.Body = strings.TrimSpace(nf.GetName())
			}
		}
		if evt.Body == "" && evt.ButtonID != "" {
			evt.Body = evt.ButtonID
		}
		if evt.Body == "" {
			evt.Body = "button_reply"
		}
	case firstPollCreationMessage(msg) != nil:
		evt.Type = "text"
		evt.Body = formatPollCreationText(firstPollCreationMessage(msg))
	case msg.GetEventMessage() != nil:
		em := msg.GetEventMessage()
		evt.Type = "text"
		header := strings.TrimSpace(em.GetName())
		if header != "" {
			header = "📅 " + header
		} else {
			header = "📅 Evento"
		}
		evt.Body = joinNonEmptyLines(header, em.GetDescription(), em.GetJoinLink())
	case msg.GetButtonsMessage() != nil:
		bm := msg.GetButtonsMessage()
		evt.Type = "text"
		evt.Body = joinNonEmptyLines(bm.GetText(), bm.GetContentText(), bm.GetFooterText())
	case msg.GetListMessage() != nil:
		lm := msg.GetListMessage()
		evt.Type = "text"
		evt.Body = joinNonEmptyLines(lm.GetTitle(), lm.GetDescription(), lm.GetFooterText())
	case msg.GetInteractiveMessage() != nil:
		im := msg.GetInteractiveMessage()
		evt.Type = "text"
		var header, body, footer string
		if h := im.GetHeader(); h != nil {
			header = joinNonEmptyLines(h.GetTitle(), h.GetSubtitle())
		}
		if b := im.GetBody(); b != nil {
			body = b.GetText()
		}
		if f := im.GetFooter(); f != nil {
			footer = f.GetText()
		}
		evt.Body = joinNonEmptyLines(header, body, footer)
	case msg.GetTemplateMessage() != nil:
		tm := msg.GetTemplateMessage()
		if ht := tm.GetHydratedTemplate(); ht != nil {
			evt.Type = "text"
			evt.Body = joinNonEmptyLines(ht.GetHydratedTitleText(), ht.GetHydratedContentText(), ht.GetHydratedFooterText())
		} else if ht := tm.GetHydratedFourRowTemplate(); ht != nil {
			evt.Type = "text"
			evt.Body = joinNonEmptyLines(ht.GetHydratedTitleText(), ht.GetHydratedContentText(), ht.GetHydratedFooterText())
		} else if im := tm.GetInteractiveMessageTemplate(); im != nil {
			extractMessageContent(&waE2E.Message{InteractiveMessage: im}, evt)
		}
	case msg.GetOrderMessage() != nil:
		om := msg.GetOrderMessage()
		evt.Type = "text"
		title := strings.TrimSpace(om.GetOrderTitle())
		if title == "" {
			title = fmt.Sprintf("Pedido (%d ítems)", om.GetItemCount())
		}
		evt.Body = joinNonEmptyLines("🛒 "+title, om.GetMessage())
	case msg.GetProductMessage() != nil:
		pm := msg.GetProductMessage()
		evt.Type = "text"
		var prodTitle, prodDesc string
		if p := pm.GetProduct(); p != nil {
			prodTitle = p.GetTitle()
			prodDesc = p.GetDescription()
		}
		evt.Body = joinNonEmptyLines(prodTitle, pm.GetBody(), prodDesc, pm.GetFooter())
	case msg.GetGroupInviteMessage() != nil:
		gi := msg.GetGroupInviteMessage()
		evt.Type = "text"
		evt.Body = joinNonEmptyLines("👥 Invitación a grupo: "+strings.TrimSpace(gi.GetGroupName()), gi.GetCaption())
	}
}

func extractButtonIDFromParams(params string) string {
	for _, key := range []string{"id", "button_id", "selectedId", "selected_id", "row_id"} {
		if id := extractJSONStringField(params, key); id != "" {
			return id
		}
	}
	return ""
}

func extractButtonDisplayFromParams(params string) string {
	for _, key := range []string{"display_text", "displayText", "title", "text", "selectedDisplayText"} {
		if t := extractJSONStringField(params, key); t != "" {
			return t
		}
	}
	return ""
}

// extractJSONStringField lee un campo string de un JSON plano (o JSON stringificado).
func extractJSONStringField(raw, key string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" || key == "" {
		return ""
	}
	var m map[string]interface{}
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		return ""
	}
	if v, ok := m[key]; ok {
		switch t := v.(type) {
		case string:
			return strings.TrimSpace(t)
		case float64:
			return strings.TrimSpace(strconv.FormatInt(int64(t), 10))
		}
	}
	return ""
}

func extractTextFromMessage(msg *waE2E.Message) string {
	msg = unwrapMessage(msg)
	if msg == nil {
		return ""
	}
	if c := msg.GetConversation(); c != "" {
		return c
	}
	if e := msg.GetExtendedTextMessage(); e != nil {
		return e.GetText()
	}
	return ""
}

func (s *AgentSession) senderPhone(info types.MessageInfo) string {
	_, senderPN, _ := s.enrichJIDs(info)
	return senderPN
}

func (s *AgentSession) rememberUndecryptable(id string) bool {
	if id == "" {
		return true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, seen := s.undecryptableSeen[id]; seen {
		return false
	}
	s.undecryptableSeen[id] = struct{}{}
	s.undecryptableOrder = append(s.undecryptableOrder, id)
	const maxUndecryptableSeen = 500
	for len(s.undecryptableOrder) > maxUndecryptableSeen {
		oldest := s.undecryptableOrder[0]
		s.undecryptableOrder = s.undecryptableOrder[1:]
		delete(s.undecryptableSeen, oldest)
	}
	return true
}

func (s *AgentSession) handleUndecryptableMessage(evt *events.UndecryptableMessage) {
	chatJID, senderPN, senderLID := s.enrichJIDs(evt.Info)
	if !shouldProcessChat(evt.Info) {
		logVerbose("[SKIP-UNDECRYPTABLE][%s] id=%s chat=%s\n", s.AgentCode, evt.Info.ID, chatJID)
		return
	}
	firstLog := s.rememberUndecryptable(evt.Info.ID)
	if firstLog {
		s.mu.Lock()
		s.undecryptableCount++
		s.mu.Unlock()
		fmt.Printf("[UNDECRYPTABLE][%s] id=%s from=%s chat=%s pn=%s lid=%s unavailable=%v type=%q failMode=%q\n",
			s.AgentCode, evt.Info.ID, evt.Info.Sender, chatJID, senderPN, senderLID,
			evt.IsUnavailable, evt.UnavailableType, evt.DecryptFailMode)

		// Cuando WhatsApp entrega un placeholder (IsUnavailable=true, no view_once),
		// el remitente no cifró el mensaje para este dispositivo vinculado.
		// Pedimos al teléfono principal (PDO PlaceholderMessageResend) que reenvíe la copia;
		// cuando responda, whatsmeow emitirá el *events.Message normal automáticamente.
		if evt.IsUnavailable && evt.UnavailableType != events.UnavailableTypeViewOnce && evt.Info.ID != "" {
			s.requestUnavailableMessageResend(evt.Info)
		}
	} else {
		logVerbose("[UNDECRYPTABLE-RETRY][%s] id=%s pn=%s\n", s.AgentCode, evt.Info.ID, senderPN)
	}
}

func (s *AgentSession) requestUnavailableMessageResend(info types.MessageInfo) {
	client, connected := s.Client()
	if !connected || client == nil {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		req := client.BuildUnavailableMessageRequest(info.Chat, info.Sender, info.ID)
		resp, err := client.SendPeerMessage(ctx, req)
		if err != nil {
			fmt.Printf("[UNDECRYPTABLE-PDO][%s] id=%s error pidiendo reenvío al celular principal: %v\n",
				s.AgentCode, info.ID, err)
			return
		}
		s.mu.Lock()
		s.pdoRequestsSent++
		s.mu.Unlock()
		fmt.Printf("[UNDECRYPTABLE-PDO][%s] id=%s solicitado reenvío al celular principal (req_id=%s)\n",
			s.AgentCode, info.ID, resp.ID)
	}()
}

func (s *AgentSession) handleReactionMessage(info types.MessageInfo, rm *waE2E.ReactionMessage) {
	targetID := ""
	if key := rm.GetKey(); key != nil {
		targetID = key.GetID()
	}
	fromPhone := s.senderPhone(info)
	logVerbose("[REACTION][%s] target=%s emoji=%q from=%s\n", s.AgentCode, targetID, rm.GetText(), fromPhone)
}

func (s *AgentSession) handleEncReaction(evt *events.Message) {
	s.mu.RLock()
	client := s.client
	s.mu.RUnlock()
	if client == nil {
		return
	}
	rm, err := client.DecryptReaction(context.Background(), evt)
	if err != nil || rm == nil {
		fmt.Printf("[REACTION][%s] decrypt error: %v\n", s.AgentCode, err)
		return
	}
	s.handleReactionMessage(evt.Info, rm)
}

func (s *AgentSession) handleProtocolMessage(info types.MessageInfo, pm *waE2E.ProtocolMessage) {
	targetID := ""
	if key := pm.GetKey(); key != nil {
		targetID = key.GetID()
	}
	switch pm.GetType() {
	case waE2E.ProtocolMessage_REVOKE:
		logVerbose("[REVOKE][%s] id=%s chat=%s\n", s.AgentCode, targetID, info.Chat.String())
	case waE2E.ProtocolMessage_MESSAGE_EDIT:
		newBody := extractTextFromMessage(pm.GetEditedMessage())
		logVerbose("[EDIT][%s] id=%s body=%q\n", s.AgentCode, targetID, newBody)
	}
}
