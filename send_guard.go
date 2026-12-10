package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
)

const (
	jidPositiveTTL    = 24 * time.Hour
	jidNegativeTTL    = 30 * time.Minute
	onWAMinInterval   = 8 * time.Second
	typingPollDelay   = 800 * time.Millisecond
)

type jidCacheEntry struct {
	JID     types.JID `json:"-"`
	JIDStr  string    `json:"jid,omitempty"`
	Present bool      `json:"present"`
	At      time.Time `json:"at"`
}

func digitsOnlyPhone(phone string) string {
	var b strings.Builder
	for _, r := range phone {
		if r >= '0' && r <= '9' {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func canonicalPhoneDigits(phone string) string {
	d := strings.TrimLeft(digitsOnlyPhone(phone), "0")
	if len(d) < 8 {
		return ""
	}
	if strings.HasPrefix(d, "549") && len(d) >= 12 && len(d) <= 14 {
		return d
	}
	if strings.HasPrefix(d, "54") && !strings.HasPrefix(d, "549") && len(d) >= 11 && len(d) <= 13 {
		return "549" + d[2:]
	}
	if len(d) == 10 {
		return "549" + d
	}
	return d
}

func samePhoneNumber(a, b string) bool {
	ca := canonicalPhoneDigits(a)
	cb := canonicalPhoneDigits(b)
	if ca == "" || cb == "" {
		return false
	}
	return ca == cb
}

func (s *AgentSession) clientSnapshot() *whatsmeow.Client {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	client := s.client
	s.mu.RUnlock()
	return client
}

func ownIdentityFromClient(client *whatsmeow.Client) (ownPhone string, ownPN types.JID, ownLID types.JID) {
	if client == nil || client.Store == nil || client.Store.ID == nil {
		return "", types.EmptyJID, types.EmptyJID
	}
	ownPN = client.Store.ID.ToNonAD()
	ownPhone = stripDeviceFromUser(ownPN.User)
	if !client.Store.LID.IsEmpty() {
		ownLID = normalizeLIDJID(client.Store.LID.ToNonAD())
	} else if client.Store.LIDs != nil && !ownPN.IsEmpty() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if lid, err := client.Store.LIDs.GetLIDForPN(ctx, ownPN); err == nil && !lid.IsEmpty() {
			candidate := normalizeLIDJID(lid.ToNonAD())
			// Verificación cruzada inversa: confirmar que ese LID corresponde al propio teléfono.
			if pnBack, err2 := client.Store.LIDs.GetPNForLID(ctx, candidate); err2 == nil && !pnBack.IsEmpty() && !samePhoneNumber(ownPhone, pnBack.User) {
				fmt.Printf("[SELF-GUARD] discarded inconsistent own LID lookup ownPhone=%s lid=%s pnBack=%s\n", ownPhone, candidate.String(), pnBack.User)
			} else {
				ownLID = candidate
			}
		}
	}
	return ownPhone, ownPN, ownLID
}

func normalizeForGuard(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	if s == "" {
		return ""
	}
	replacer := strings.NewReplacer(
		"á", "a", "à", "a", "ä", "a", "â", "a",
		"é", "e", "è", "e", "ë", "e", "ê", "e",
		"í", "i", "ì", "i", "ï", "i", "î", "i",
		"ó", "o", "ò", "o", "ö", "o", "ô", "o",
		"ú", "u", "ù", "u", "ü", "u", "û", "u",
		"ñ", "n",
		"*", " ", "_", " ", "—", "-", "–", "-",
	)
	return strings.Join(strings.Fields(replacer.Replace(s)), " ")
}

// isInternalSelfOnlyContent detecta mensajes internos del CRM (Agenda Productiva,
// Fórmula 10-1-3, Asistente de Productividad, Acciones Comerciales IA) que NUNCA
// pueden enviarse a un tercero o grupo: solo al chat propio del agente.
func isInternalSelfOnlyContent(text string) bool {
	norm := normalizeForGuard(text)
	if norm == "" {
		return false
	}
	markers := []string{
		"resumen agenda productiva",
		"formula 10-1-3",
		"tu asistente de productividad",
		"noatech - tu asistente de productividad",
		"accion comercial detectada",
		"asistente comercial ia",
	}
	for _, m := range markers {
		if strings.Contains(norm, m) {
			return true
		}
	}
	return false
}

func extractMessageTextForGuard(msg *waE2E.Message) string {
	if msg == nil {
		return ""
	}
	var parts []string
	if v := strings.TrimSpace(msg.GetConversation()); v != "" {
		parts = append(parts, v)
	}
	if ext := msg.GetExtendedTextMessage(); ext != nil {
		if v := strings.TrimSpace(ext.GetText()); v != "" {
			parts = append(parts, v)
		}
	}
	if img := msg.GetImageMessage(); img != nil {
		if v := strings.TrimSpace(img.GetCaption()); v != "" {
			parts = append(parts, v)
		}
	}
	if vid := msg.GetVideoMessage(); vid != nil {
		if v := strings.TrimSpace(vid.GetCaption()); v != "" {
			parts = append(parts, v)
		}
	}
	if doc := msg.GetDocumentMessage(); doc != nil {
		if v := strings.TrimSpace(doc.GetCaption()); v != "" {
			parts = append(parts, v)
		}
	}
	if poll := msg.GetPollCreationMessage(); poll != nil {
		if v := strings.TrimSpace(poll.GetName()); v != "" {
			parts = append(parts, v)
		}
	}
	if poll3 := msg.GetPollCreationMessageV3(); poll3 != nil {
		if v := strings.TrimSpace(poll3.GetName()); v != "" {
			parts = append(parts, v)
		}
	}
	if inter := msg.GetInteractiveMessage(); inter != nil {
		if body := inter.GetBody(); body != nil {
			if v := strings.TrimSpace(body.GetText()); v != "" {
				parts = append(parts, v)
			}
		}
		if footer := inter.GetFooter(); footer != nil {
			if v := strings.TrimSpace(footer.GetText()); v != "" {
				parts = append(parts, v)
			}
		}
	}
	if wrapped := msg.GetDocumentWithCaptionMessage(); wrapped != nil && wrapped.GetMessage() != nil {
		if v := extractMessageTextForGuard(wrapped.GetMessage()); v != "" {
			parts = append(parts, v)
		}
	}
	if wrapped := msg.GetViewOnceMessageV2Extension(); wrapped != nil && wrapped.GetMessage() != nil {
		if v := extractMessageTextForGuard(wrapped.GetMessage()); v != "" {
			parts = append(parts, v)
		}
	}
	return strings.Join(parts, "\n")
}

func isOwnPhoneForClient(client *whatsmeow.Client, phone string) bool {
	ownPhone, _, _ := ownIdentityFromClient(client)
	return ownPhone != "" && samePhoneNumber(ownPhone, phone)
}

func isOwnJIDForClient(client *whatsmeow.Client, jid types.JID) bool {
	if jid.IsEmpty() {
		return false
	}
	ownPhone, _, ownLID := ownIdentityFromClient(client)
	if ownPhone == "" {
		return false
	}
	if jid.Server == types.DefaultUserServer {
		return samePhoneNumber(ownPhone, jid.User)
	}
	if jid.Server == types.HiddenUserServer {
		norm := normalizeLIDJID(jid)
		if !ownLID.IsEmpty() && lidUserFromJID(norm) == lidUserFromJID(ownLID) {
			return true
		}
		if client != nil && client.Store != nil && client.Store.LIDs != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if pn, err := client.Store.LIDs.GetPNForLID(ctx, norm); err == nil && !pn.IsEmpty() {
				return samePhoneNumber(ownPhone, pn.User)
			}
		}
	}
	return false
}

func selfChatJIDFromClient(client *whatsmeow.Client) types.JID {
	_, ownPN, ownLID := ownIdentityFromClient(client)
	if !ownLID.IsEmpty() {
		return ownLID
	}
	return ownPN
}

func isValidPhoneJIDMappingWithClient(client *whatsmeow.Client, phone string, jid types.JID) bool {
	digits := digitsOnlyPhone(phone)
	if len(digits) < 8 || jid.IsEmpty() {
		return false
	}
	if len(digits) > 13 && !strings.HasPrefix(digits, "54") {
		return false
	}
	if jid.Server != types.DefaultUserServer && jid.Server != types.HiddenUserServer {
		return false
	}

	ownPhone, _, ownLID := ownIdentityFromClient(client)
	isSelfPhone := ownPhone != "" && samePhoneNumber(ownPhone, digits)

	if jid.Server == types.DefaultUserServer {
		return samePhoneNumber(digits, jid.User)
	}

	normLID := normalizeLIDJID(jid)
	if isSelfPhone {
		return isOwnJIDForClient(client, normLID)
	}
	if !ownLID.IsEmpty() && lidUserFromJID(normLID) == lidUserFromJID(ownLID) {
		return false
	}
	if client != nil && client.Store != nil && client.Store.LIDs != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if pn, err := client.Store.LIDs.GetPNForLID(ctx, normLID); err == nil && !pn.IsEmpty() {
			if !samePhoneNumber(digits, pn.User) {
				return false
			}
		}
	}
	return true
}

func (s *AgentSession) ownPhone() string {
	ownPhone, _, _ := ownIdentityFromClient(s.clientSnapshot())
	return ownPhone
}

func (s *AgentSession) isOwnPhone(phone string) bool {
	return isOwnPhoneForClient(s.clientSnapshot(), phone)
}

func (s *AgentSession) selfChatJID(client *whatsmeow.Client) types.JID {
	if client == nil {
		client = s.clientSnapshot()
	}
	return selfChatJIDFromClient(client)
}

func (s *AgentSession) resolveSelfOnlyJID(client *whatsmeow.Client, reqPhone string) (types.JID, error) {
	if s == nil {
		return types.EmptyJID, fmt.Errorf("self_only blocked: session is nil")
	}
	if client == nil {
		client = s.clientSnapshot()
	}
	ownPhone, ownPN, _ := ownIdentityFromClient(client)
	if ownPhone == "" || ownPN.IsEmpty() {
		return types.EmptyJID, fmt.Errorf("self_only blocked: session %s has no authenticated phone", s.AgentCode)
	}
	trimmed := strings.TrimSpace(reqPhone)
	if trimmed != "" && !strings.EqualFold(trimmed, "self") {
		if strings.Contains(trimmed, "@") {
			parsed := parseJID(trimmed)
			if parsed.IsEmpty() || (parsed.Server != types.DefaultUserServer && parsed.Server != types.HiddenUserServer) {
				return types.EmptyJID, fmt.Errorf("self_only blocked: invalid/non-personal jid %s for agent %s", trimmed, s.AgentCode)
			}
			if !isOwnJIDForClient(client, parsed) {
				return types.EmptyJID, fmt.Errorf("self_only blocked: jid %s does not belong to agent %s (%s)", parsed.String(), s.AgentCode, ownPhone)
			}
		} else if !samePhoneNumber(ownPhone, trimmed) {
			return types.EmptyJID, fmt.Errorf("self_only blocked: phone %s does not match agent %s own phone %s", trimmed, s.AgentCode, ownPhone)
		}
	}
	target := selfChatJIDFromClient(client)
	if target.IsEmpty() || (target.Server != types.DefaultUserServer && target.Server != types.HiddenUserServer) || !isOwnJIDForClient(client, target) {
		return types.EmptyJID, fmt.Errorf("self_only blocked: unable to verify own self-chat JID for %s", s.AgentCode)
	}
	return target, nil
}

func phoneLookupKeys(digits string) []string {
	digits = strings.TrimSpace(digits)
	if digits == "" {
		return nil
	}
	seen := map[string]struct{}{digits: {}}
	keys := []string{digits}
	add := func(k string) {
		if k == "" {
			return
		}
		if _, ok := seen[k]; ok {
			return
		}
		seen[k] = struct{}{}
		keys = append(keys, k)
	}
	if strings.HasPrefix(digits, "549") && len(digits) > 3 {
		add(digits[3:])
	} else if strings.HasPrefix(digits, "54") && len(digits) > 2 {
		rest := digits[2:]
		add(rest)
		if !strings.HasPrefix(rest, "9") {
			add("549" + rest)
		}
	} else if len(digits) >= 8 && len(digits) <= 11 {
		add("549" + digits)
		add("54" + digits)
	}
	return keys
}

func (s *AgentSession) jidCachePath() string {
	if s == nil || s.sessionDir == "" {
		return ""
	}
	return filepath.Join(s.sessionDir, "jid_cache_v2.json")
}

func (s *AgentSession) loadJIDCacheFromDisk() {
	if s == nil {
		return
	}
	if s.sessionDir != "" {
		legacyPath := filepath.Join(s.sessionDir, "jid_cache.json")
		if err := os.Remove(legacyPath); err == nil {
			fmt.Printf("[JID-CACHE][%s] removed legacy poisoned jid_cache.json\n", s.AgentCode)
		}
	}
	path := s.jidCachePath()
	if path == "" {
		return
	}
	data, err := os.ReadFile(path)
	if err != nil || len(data) == 0 {
		return
	}
	var stored map[string]jidCacheEntry
	if err := json.Unmarshal(data, &stored); err != nil || len(stored) == 0 {
		return
	}
	client := s.clientSnapshot()
	now := time.Now()
	validated := make(map[string]jidCacheEntry, len(stored))
	dropped := 0
	for phone, entry := range stored {
		if !entry.Present || entry.JIDStr == "" {
			continue
		}
		if !entry.At.IsZero() && now.Sub(entry.At) > jidPositiveTTL {
			continue
		}
		jid, err := types.ParseJID(entry.JIDStr)
		if err != nil || jid.IsEmpty() {
			continue
		}
		if jid.Server == types.HiddenUserServer {
			jid = normalizeLIDJID(jid)
		} else {
			jid = jid.ToNonAD()
		}
		if !isValidPhoneJIDMappingWithClient(client, phone, jid) {
			dropped++
			continue
		}
		entry.JID = jid
		entry.JIDStr = jid.String()
		validated[phone] = entry
	}
	s.mu.Lock()
	if s.jidByPhone == nil {
		s.jidByPhone = map[string]jidCacheEntry{}
	}
	for phone, entry := range validated {
		s.jidByPhone[phone] = entry
	}
	if dropped > 0 {
		s.persistJIDCacheLocked()
	}
	s.mu.Unlock()
	if len(validated) > 0 || dropped > 0 {
		fmt.Printf("[JID-CACHE][%s] loaded %d entries (dropped=%d)\n", s.AgentCode, len(validated), dropped)
	}
}

func (s *AgentSession) persistJIDCacheLocked() {
	path := s.jidCachePath()
	if path == "" || s.jidByPhone == nil {
		return
	}
	out := make(map[string]jidCacheEntry, len(s.jidByPhone))
	for phone, entry := range s.jidByPhone {
		if !entry.Present {
			continue
		}
		jidStr := entry.JIDStr
		if jidStr == "" && !entry.JID.IsEmpty() {
			jidStr = entry.JID.ToNonAD().String()
		}
		if jidStr == "" {
			continue
		}
		out[phone] = jidCacheEntry{JIDStr: jidStr, Present: true, At: entry.At}
	}
	data, err := json.Marshal(out)
	if err != nil {
		return
	}
	_ = os.WriteFile(path, data, 0o644)
}

func (s *AgentSession) rememberPeerJID(phone string, jid types.JID) {
	if s == nil || jid.IsEmpty() {
		return
	}
	if jid.Server == types.HiddenUserServer {
		jid = normalizeLIDJID(jid)
	} else {
		jid = jid.ToNonAD()
	}
	digits := digitsOnlyPhone(phone)
	client := s.clientSnapshot()
	if !isValidPhoneJIDMappingWithClient(client, digits, jid) {
		if digits != "" {
			fmt.Printf("[JID-GUARD][%s] rejected invalid mapping phone=%s -> jid=%s\n", s.AgentCode, digits, jid.String())
		}
		return
	}
	keys := phoneLookupKeys(digits)
	if len(keys) == 0 {
		return
	}
	entry := jidCacheEntry{JID: jid, JIDStr: jid.String(), Present: true, At: time.Now()}
	s.mu.Lock()
	if s.jidByPhone == nil {
		s.jidByPhone = map[string]jidCacheEntry{}
	}
	for _, key := range keys {
		s.jidByPhone[key] = entry
	}
	s.persistJIDCacheLocked()
	s.mu.Unlock()
}

func (s *AgentSession) rememberMissingPhone(phone string) {
	if s == nil {
		return
	}
	keys := phoneLookupKeys(digitsOnlyPhone(phone))
	if len(keys) == 0 {
		return
	}
	entry := jidCacheEntry{Present: false, At: time.Now()}
	s.mu.Lock()
	if s.jidByPhone == nil {
		s.jidByPhone = map[string]jidCacheEntry{}
	}
	for _, key := range keys {
		s.jidByPhone[key] = entry
	}
	s.mu.Unlock()
}

func (s *AgentSession) rememberInboundPeer(info types.MessageInfo, senderPN, chatJID string) {
	if s == nil || info.IsGroup {
		return
	}
	chat := info.Chat
	if chatJID != "" {
		if parsed, err := types.ParseJID(chatJID); err == nil && !parsed.IsEmpty() {
			chat = parsed
		}
	}
	if chat.IsEmpty() {
		return
	}
	if chat.Server != types.DefaultUserServer && chat.Server != types.HiddenUserServer {
		return
	}
	client := s.clientSnapshot()
	if info.IsFromMe && senderPN != "" && isOwnPhoneForClient(client, senderPN) && !isOwnJIDForClient(client, chat) {
		fmt.Printf("[JID-GUARD][%s] blocked IsFromMe self-phone poisoning phone=%s -> chat=%s\n", s.AgentCode, senderPN, chat.String())
		return
	}
	if senderPN != "" {
		s.rememberPeerJID(senderPN, chat)
	}
	if senderPN == "" && chat.Server == types.DefaultUserServer {
		s.rememberPeerJID(chat.User, chat)
	}
}

func (s *AgentSession) lookupPeerJID(phone string) (types.JID, bool, bool) {
	if s == nil {
		return types.EmptyJID, false, false
	}
	digits := digitsOnlyPhone(phone)
	keys := phoneLookupKeys(digits)
	if len(keys) == 0 {
		return types.EmptyJID, false, false
	}
	now := time.Now()
	s.mu.RLock()
	client := s.client
	var found bool
	var entry jidCacheEntry
	if s.jidByPhone != nil {
		for _, key := range keys {
			e, ok := s.jidByPhone[key]
			if !ok {
				continue
			}
			ttl := jidPositiveTTL
			if !e.Present {
				ttl = jidNegativeTTL
			}
			if !e.At.IsZero() && now.Sub(e.At) > ttl {
				continue
			}
			entry = e
			found = true
			break
		}
	}
	s.mu.RUnlock()

	if !found {
		return types.EmptyJID, false, false
	}
	if !entry.Present {
		return types.EmptyJID, false, true
	}
	jid := entry.JID
	if jid.IsEmpty() && entry.JIDStr != "" {
		if parsed, err := types.ParseJID(entry.JIDStr); err == nil {
			jid = parsed
		}
	}
	if jid.IsEmpty() {
		return types.EmptyJID, false, false
	}
	if jid.Server == types.HiddenUserServer {
		jid = normalizeLIDJID(jid)
	} else {
		jid = jid.ToNonAD()
	}
	if !isValidPhoneJIDMappingWithClient(client, digits, jid) {
		fmt.Printf("[JID-GUARD][%s] ignored poisoned cache entry phone=%s -> jid=%s\n", s.AgentCode, digits, jid.String())
		return types.EmptyJID, false, false
	}
	return jid, true, false
}

func (s *AgentSession) allowOnWhatsAppQuery() bool {
	if s == nil {
		return true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lastOnWAQuery.IsZero() || time.Since(s.lastOnWAQuery) >= onWAMinInterval {
		s.lastOnWAQuery = time.Now()
		return true
	}
	return false
}

// resolveSendJIDCached evita IsOnWhatsApp en cada envío: usa JID de chats
// entrantes / envíos previos. IsOnWhatsApp es la consulta que más bloqueos genera.
func resolveSendJIDCached(s *AgentSession, client *whatsmeow.Client, phone string) types.JID {
	phone = strings.TrimSpace(phone)
	if phone == "" {
		return types.EmptyJID
	}
	if client == nil && s != nil {
		client = s.clientSnapshot()
	}
	if strings.Contains(phone, "@") {
		jid := parseJID(phone)
		if jid.Server == types.HiddenUserServer {
			jid = normalizeLIDJID(jid)
		} else {
			jid = jid.ToNonAD()
		}
		if s != nil && !jid.IsEmpty() && jid.Server == types.DefaultUserServer {
			s.rememberPeerJID(jid.User, jid)
		}
		return jid
	}

	digits := digitsOnlyPhone(phone)
	// Fast path seguro para auto-mensajes al propio número del agente:
	// NUNCA consultar jidByPhone (evita desvío a terceros); resolver directo desde el Store propio.
	if isOwnPhoneForClient(client, digits) {
		if selfJID := selfChatJIDFromClient(client); !selfJID.IsEmpty() {
			return selfJID
		}
	}

	if s != nil {
		if cached, ok, missing := s.lookupPeerJID(digits); missing {
			return parseJID(digits)
		} else if ok {
			return cached
		}
	}

	// Nunca IsOnWhatsApp en el send: Meta lo usa para detectar scrapers y banea
	// la sesión. El JID se arma con el número; el cache se llena con chats entrantes.
	return parseJID(digits)
}

func resolveSendJID(client *whatsmeow.Client, phone string) types.JID {
	return resolveSendJIDCached(nil, client, phone)
}

func (s *AgentSession) resolveSendJID(client *whatsmeow.Client, phone string) types.JID {
	return resolveSendJIDCached(s, client, phone)
}

// typingDelayForMessage calcula cuánto tiempo "escribir" antes de enviar.
// Usa el largo del texto como base y agrega jitter aleatorio para parecer
// más humano y reducir riesgo de bloqueo por Meta.
func typingDelayForMessage(msg *waE2E.Message) time.Duration {
	minMs := sendMinDelayMs
	maxMs := sendMaxDelayMs
	if minMs <= 0 {
		minMs = 800
	}
	if maxMs <= 0 || maxMs < minMs {
		maxMs = minMs + 2700
	}
	jitterRange := sendJitterMs
	if jitterRange < 0 {
		jitterRange = 0
	}

	if msg == nil {
		return withJitter(minMs, jitterRange, maxMs)
	}
	if msg.GetPollCreationMessage() != nil {
		return typingPollDelay
	}
	text := strings.TrimSpace(msg.GetConversation())
	if text == "" {
		if ext := msg.GetExtendedTextMessage(); ext != nil {
			text = strings.TrimSpace(ext.GetText())
		}
	}
	if text == "" {
		return withJitter(minMs, jitterRange, maxMs)
	}
	n := utf8.RuneCountInString(text)
	baseMs := minMs + n*20
	return withJitter(baseMs, jitterRange, maxMs)
}

// withJitter suma un valor aleatorio [0, jitterRange] al base y acota al máximo.
func withJitter(baseMs, jitterRange, maxMs int) time.Duration {
	ms := baseMs
	if jitterRange > 0 {
		ms += rand.Intn(jitterRange + 1)
	}
	if ms > maxMs {
		ms = maxMs
	}
	return time.Duration(ms) * time.Millisecond
}

func (s *AgentSession) sendWithHumanPacing(
	client *whatsmeow.Client,
	jid types.JID,
	msg *waE2E.Message,
	extra ...whatsmeow.SendRequestExtra,
) (whatsmeow.SendResponse, error) {
	// Candado físico final (wire-level): NUNCA transmitir un mensaje interno de productividad
	// (ej. Agenda Productiva / Fórmula 10-1-3) a ningún JID que no sea la propia línea conectada.
	if guardText := extractMessageTextForGuard(msg); isInternalSelfOnlyContent(guardText) {
		if !isOwnJIDForClient(client, jid) {
			agentCode := "unknown"
			if s != nil && s.AgentCode != "" {
				agentCode = s.AgentCode
			}
			errMsg := fmt.Sprintf("self_only wire guard blocked internal message to non-self JID %s on agent %s", jid.String(), agentCode)
			fmt.Printf("[WIRE-GUARD-BLOCKED][%s] %s\n", agentCode, errMsg)
			return whatsmeow.SendResponse{}, fmt.Errorf("%s", errMsg)
		}
	}

	ctx := context.Background()
	_ = client.SendChatPresence(ctx, jid, types.ChatPresenceComposing, types.ChatPresenceMediaText)
	time.Sleep(typingDelayForMessage(msg))

	var resp whatsmeow.SendResponse
	var err error
	if len(extra) > 0 {
		resp, err = client.SendMessage(ctx, jid, msg, extra...)
	} else {
		resp, err = client.SendMessage(ctx, jid, msg)
	}
	_ = client.SendChatPresence(ctx, jid, types.ChatPresencePaused, types.ChatPresenceMediaText)
	if err == nil && s != nil && !jid.IsEmpty() {
		if jid.Server == types.DefaultUserServer {
			s.rememberPeerJID(jid.User, jid)
		}
	}
	return resp, err
}
