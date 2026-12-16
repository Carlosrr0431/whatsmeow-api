package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/skip2/go-qrcode"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
)

type App struct {
	manager *SessionManager
}

func NewApp() (*App, error) {
	dataDir := strings.TrimSpace(os.Getenv("DATA_DIR"))
	if dataDir == "" {
		dataDir = "/app/data"
	}
	manager, err := NewSessionManager(dataDir, strings.TrimSpace(os.Getenv("WEBHOOK_SECRET")))
	if err != nil {
		return nil, err
	}
	return &App{manager: manager}, nil
}

// clientReadyForSend reconecta websocket caído (sesión guardada) antes de enviar.
func (app *App) clientReadyForSend(w http.ResponseWriter, s *AgentSession) (*whatsmeow.Client, bool) {
	if err := s.EnsureConnected(); err != nil {
		writeJSON(w, http.StatusBadRequest, APIResponse{
			Success: false,
			Message: "WhatsApp not connected for this agent: " + err.Error(),
		})
		return nil, false
	}
	client, connected := s.Client()
	if !connected {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "WhatsApp not connected for this agent"})
		return nil, false
	}
	return client, true
}

func agentCodeFromQuery(r *http.Request) string {
	return strings.TrimSpace(r.URL.Query().Get("agent_code"))
}

func requireAgentCode(w http.ResponseWriter, r *http.Request) (string, bool) {
	code := agentCodeFromQuery(r)
	if code == "" {
		writeJSON(w, http.StatusBadRequest, APIResponse{
			Success: false,
			Message: "agent_code is required (query param or JSON body)",
		})
		return "", false
	}
	return code, true
}

func (app *App) sessionFromRequest(w http.ResponseWriter, r *http.Request, bodyAgentCode string) (*AgentSession, bool) {
	code := agentCodeFromQuery(r)
	if code == "" {
		code = strings.TrimSpace(bodyAgentCode)
	}
	if code == "" {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "agent_code is required"})
		return nil, false
	}
	s, ok := app.manager.GetSession(code)
	if !ok {
		writeJSON(w, http.StatusNotFound, APIResponse{
			Success: false,
			Message: fmt.Sprintf("Session not registered for agent %s. Configure webhook first.", code),
		})
		return nil, false
	}
	return s, true
}

func statusDataFromInfo(info SessionStatusInfo) map[string]interface{} {
	data := map[string]interface{}{
		"status":      info.Status,
		"connected":   info.Connected,
		"phone":       info.Phone,
		"has_session": info.HasSession,
		"agent_code":  info.AgentCode,
		"webhook_url": info.WebhookURL,
	}
	if info.PasskeyRequired {
		data["passkey_required"] = true
	}
	if info.PasskeyCode != "" {
		data["passkey_code"] = info.PasskeyCode
		data["passkey_skip_handoff"] = info.PasskeySkipUX
	} else if info.PasskeySkipUX {
		data["passkey_skip_handoff"] = true
	}
	if info.PasskeyError != "" {
		data["passkey_error"] = info.PasskeyError
	}
	return data
}

func (app *App) handleStatus(w http.ResponseWriter, r *http.Request) {
	code := agentCodeFromQuery(r)
	if code == "" {
		sessions := app.manager.ListStatus()
		writeJSON(w, http.StatusOK, APIResponse{
			Success: true,
			Data: map[string]interface{}{
				"sessions": sessions,
				"total":    len(sessions),
			},
		})
		return
	}

	s, ok := app.manager.GetSession(code)
	if !ok {
		writeJSON(w, http.StatusNotFound, APIResponse{Success: false, Message: "Session not found"})
		return
	}
	writeJSON(w, http.StatusOK, APIResponse{
		Success: true,
		Data:    statusDataFromInfo(s.StatusInfo()),
	})
}

func (app *App) handleConnect(w http.ResponseWriter, r *http.Request) {
	var req struct {
		AgentCode     string `json:"agent_code"`
		WebhookURL    string `json:"webhook_url"`
		WebhookSecret string `json:"webhook_secret"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	if req.AgentCode == "" {
		req.AgentCode = agentCodeFromQuery(r)
	}
	if req.AgentCode == "" {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "agent_code is required"})
		return
	}

	if _, err := app.manager.EnsureSession(req.AgentCode, req.WebhookURL, req.WebhookSecret); err != nil {
		writeJSON(w, http.StatusInternalServerError, APIResponse{Success: false, Message: err.Error()})
		return
	}

	s, ok := app.manager.GetSession(req.AgentCode)
	if !ok {
		writeJSON(w, http.StatusInternalServerError, APIResponse{Success: false, Message: "Failed to init session"})
		return
	}

	if info := s.StatusInfo(); info.Connected {
		writeJSON(w, http.StatusOK, APIResponse{
			Success: true,
			Message: "Already connected",
			Data: map[string]interface{}{
				"needs_qr":   false,
				"agent_code": req.AgentCode,
				"phone":      info.Phone,
				"status":     "connected",
			},
		})
		return
	}

	needsQR, err := s.Connect()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, APIResponse{Success: false, Message: fmt.Sprintf("Failed to connect: %v", err)})
		return
	}

	msg := "Reconnecting with existing session"
	data := map[string]interface{}{"needs_qr": needsQR, "agent_code": req.AgentCode}
	if needsQR {
		postInfo := s.StatusInfo()
		if postInfo.PasskeyRequired || postInfo.PasskeyCode != "" {
			msg = "WhatsApp solicitó llave de acceso para completar la vinculación"
			data["passkey_required"] = postInfo.PasskeyRequired
			if postInfo.PasskeyCode != "" {
				data["passkey_code"] = postInfo.PasskeyCode
				data["passkey_skip_handoff"] = postInfo.PasskeySkipUX
			}
		} else {
			msg = "QR code generated. Use GET /api/session/qr?agent_code=" + req.AgentCode
			// Connect returns before the first QR event; wait briefly so the CRM can show it without polling.
			var qr string
			for i := 0; i < 40; i++ {
				qr = s.GetQR()
				if qr != "" {
					break
				}
				if st := s.StatusInfo(); st.PasskeyRequired || st.PasskeyCode != "" {
					data["passkey_required"] = st.PasskeyRequired
					if st.PasskeyCode != "" {
						data["passkey_code"] = st.PasskeyCode
					}
					break
				}
				time.Sleep(250 * time.Millisecond)
			}
			if qr != "" {
				data["qr_code"] = qr
				if png, encErr := qrcode.Encode(qr, qrcode.Medium, 512); encErr == nil {
					data["qr_image"] = "data:image/png;base64," + base64.StdEncoding.EncodeToString(png)
				}
				data["expires_in"] = "60s"
			}
		}
	}
	writeJSON(w, http.StatusOK, APIResponse{Success: true, Message: msg, Data: data})
}

func (app *App) handlePair(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, APIResponse{Success: false, Message: "POST required"})
		return
	}
	var req struct {
		AgentCode     string `json:"agent_code"`
		WebhookURL    string `json:"webhook_url"`
		WebhookSecret string `json:"webhook_secret"`
		Phone         string `json:"phone"`
		DisplayName   string `json:"display_name"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	if req.AgentCode == "" {
		req.AgentCode = agentCodeFromQuery(r)
	}
	if req.AgentCode == "" {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "agent_code is required"})
		return
	}
	if strings.TrimSpace(req.Phone) == "" {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "phone is required"})
		return
	}

	if _, err := app.manager.EnsureSession(req.AgentCode, req.WebhookURL, req.WebhookSecret); err != nil {
		writeJSON(w, http.StatusInternalServerError, APIResponse{Success: false, Message: err.Error()})
		return
	}
	s, ok := app.manager.GetSession(req.AgentCode)
	if !ok {
		writeJSON(w, http.StatusInternalServerError, APIResponse{Success: false, Message: "Failed to init session"})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 25*time.Second)
	defer cancel()
	code, phone, expiresIn, err := s.RequestPairCode(ctx, req.Phone, req.DisplayName)
	if err != nil {
		status, msg := pairHTTPError(err)
		fmt.Printf("✗ [%s] pair phone: %v\n", req.AgentCode, err)
		writeJSON(w, status, APIResponse{Success: false, Message: msg, Data: map[string]interface{}{
			"agent_code": req.AgentCode,
		}})
		return
	}
	display := pairDisplayName(req.DisplayName)
	writeJSON(w, http.StatusOK, APIResponse{
		Success: true,
		Message: "Ingresá el código en WhatsApp: Dispositivos vinculados → Vincular un dispositivo → Vincular con número de teléfono. En el teléfono figura como " + display + ".",
		Data: map[string]interface{}{
			"pairing_code": code,
			"phone":        phone,
			"expires_in":   expiresIn,
			"display_name": display,
			"agent_code":   req.AgentCode,
		},
	})
}

func pairHTTPError(err error) (int, string) {
	switch {
	case errors.Is(err, errPairYaVinculada):
		return http.StatusConflict, "La sesión ya está vinculada. Desvinculá antes de pedir un código."
	case errors.Is(err, whatsmeow.ErrPhoneNumberTooShort):
		return http.StatusBadRequest, "El teléfono es demasiado corto."
	case errors.Is(err, whatsmeow.ErrPhoneNumberIsNotInternational):
		return http.StatusBadRequest, "El teléfono tiene que ir con código de país, sin 0 inicial."
	case errors.Is(err, errPairSinSocket):
		return http.StatusServiceUnavailable, "WhatsApp no llegó a abrir el canal de vinculación. Reintentá."
	case errors.Is(err, context.DeadlineExceeded):
		return http.StatusGatewayTimeout, "WhatsApp no respondió a tiempo. Reintentá."
	default:
		return http.StatusBadGateway, "No se pudo generar el código: " + err.Error()
	}
}

func (app *App) handlePasskeyOptions(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, APIResponse{Success: false, Message: "POST required"})
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<16))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "Body inválido"})
		return
	}
	code, s, ok := app.passkeySessionFromBody(w, r, body)
	if !ok {
		return
	}
	var optsReq struct {
		Force bool `json:"force"`
	}
	_ = json.Unmarshal(body, &optsReq)

	if s.StatusInfo().HasSession {
		writeJSON(w, http.StatusConflict, APIResponse{
			Success: false,
			Message: "La sesión ya está emparejada",
			Data:    map[string]interface{}{"passkey": false, "has_session": true, "agent_code": code},
		})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer cancel()
	pub, fromEvent, err := s.RequestPasskeyOptions(ctx, optsReq.Force)
	if errors.Is(err, errPasskeyYaEmparejada) {
		writeJSON(w, http.StatusConflict, APIResponse{
			Success: false,
			Message: "La sesión ya está emparejada",
			Data:    map[string]interface{}{"passkey": false, "has_session": true, "agent_code": code},
		})
		return
	}
	if errors.Is(err, errPasskeySinSocket) {
		fmt.Printf("… [%s] passkey sin socket activo: %v\n", code, err)
		writeJSON(w, http.StatusConflict, APIResponse{
			Success: false,
			Message: "La sesión de vinculación venció o aún no abrió. Generá un nuevo QR o código y volvé a intentar.",
			Data:    map[string]interface{}{"passkey": false, "expired": true, "agent_code": code},
		})
		return
	}
	if err != nil {
		fmt.Printf("… [%s] sin llave, sigue el QR: %v\n", code, err)
		writeJSON(w, http.StatusOK, APIResponse{
			Success: true,
			Message: "Esta cuenta sigue con el QR.",
			Data:    map[string]interface{}{"passkey": false, "agent_code": code},
		})
		return
	}
	writeJSON(w, http.StatusOK, APIResponse{
		Success: true,
		Data: map[string]interface{}{
			"passkey":    true,
			"from_event": fromEvent,
			"agent_code": code,
			"publicKey":  pub,
		},
	})
}

func (app *App) handlePasskeyResponse(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, APIResponse{Success: false, Message: "POST required"})
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "Body inválido"})
		return
	}
	code, s, ok := app.passkeySessionFromBody(w, r, body)
	if !ok {
		return
	}
	if s.StatusInfo().HasSession {
		writeJSON(w, http.StatusConflict, APIResponse{
			Success: false,
			Message: "La sesión ya está emparejada",
			Data:    map[string]interface{}{"has_session": true, "agent_code": code},
		})
		return
	}
	raw := passkeyAssertionJSON(body)
	var resp types.WebAuthnResponse
	if err := json.Unmarshal(raw, &resp); err != nil || len(resp.RawID) == 0 || len(resp.Response.Signature) == 0 {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "WebAuthnResponse inválido"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 25*time.Second)
	err = s.SendPasskey(ctx, &resp)
	cancel()
	if errors.Is(err, errPasskeyYaEmparejada) {
		writeJSON(w, http.StatusConflict, APIResponse{
			Success: false,
			Message: "La sesión ya está emparejada",
			Data:    map[string]interface{}{"has_session": true, "agent_code": code},
		})
		return
	}
	if err != nil {
		writeJSON(w, http.StatusConflict, APIResponse{
			Success: false,
			Message: "La firma no sirvió. Pedí una llave nueva: el challenge es de un solo uso.",
			Data:    map[string]interface{}{"retry": true, "agent_code": code},
		})
		return
	}
	passkeyCode, skip, ready, passkeyErr := s.WaitPasskeyOutcome(8 * time.Second)
	if passkeyErr != "" {
		writeJSON(w, http.StatusConflict, APIResponse{
			Success: false,
			Message: "WhatsApp rechazó la llave de acceso (" + passkeyErr + "). Pedí una llave nueva o regenerá el QR.",
			Data:    map[string]interface{}{"retry": true, "error": passkeyErr, "agent_code": code},
		})
		return
	}
	statusInfo := s.StatusInfo()
	data := map[string]interface{}{
		"agent_code": code,
		"accepted":   true,
		"connected":  statusInfo.Connected,
	}
	msg := "Firma enviada. Si no vincula en un momento, pedí otra llave."
	if statusInfo.Connected {
		data["status"] = "connected"
		msg = "¡WhatsApp conectado!"
	} else if ready && passkeyCode != "" && !skip {
		data["code"] = passkeyCode
		data["skip_handoff"] = false
		msg = "Confirmá en el teléfono el código " + passkeyCode
	} else if ready && skip {
		data["skip_handoff"] = true
		msg = "WhatsApp confirmó la llave. El vínculo sigue solo."
	}
	writeJSON(w, http.StatusOK, APIResponse{Success: true, Message: msg, Data: data})
}

func (app *App) passkeySessionFromBody(w http.ResponseWriter, r *http.Request, body []byte) (string, *AgentSession, bool) {
	var req struct {
		AgentCode string `json:"agent_code"`
	}
	_ = json.Unmarshal(body, &req)
	if req.AgentCode == "" {
		req.AgentCode = agentCodeFromQuery(r)
	}
	if req.AgentCode == "" {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "agent_code is required"})
		return "", nil, false
	}
	s, ok := app.manager.GetSession(req.AgentCode)
	if !ok {
		writeJSON(w, http.StatusNotFound, APIResponse{Success: false, Message: "Session not found"})
		return "", nil, false
	}
	return req.AgentCode, s, true
}

func passkeyAssertionJSON(body []byte) json.RawMessage {
	var probe struct {
		Response json.RawMessage `json:"response"`
		RawID    json.RawMessage `json:"rawId"`
	}
	if json.Unmarshal(body, &probe) != nil {
		return body
	}
	if len(probe.RawID) > 0 && string(probe.RawID) != "null" {
		return body
	}
	if len(probe.Response) > 0 && string(probe.Response) != "null" {
		var inner struct {
			RawID json.RawMessage `json:"rawId"`
		}
		if json.Unmarshal(probe.Response, &inner) == nil && len(inner.RawID) > 0 && string(inner.RawID) != "null" {
			return probe.Response
		}
	}
	return body
}

func (app *App) handleGetQR(w http.ResponseWriter, r *http.Request) {
	code, ok := requireAgentCode(w, r)
	if !ok {
		return
	}
	s, ok := app.manager.GetSession(code)
	if !ok {
		writeJSON(w, http.StatusNotFound, APIResponse{Success: false, Message: "Session not found"})
		return
	}

	qr := s.GetQR()
	if qr == "" {
		writeJSON(w, http.StatusOK, APIResponse{Success: false, Message: "No QR code available"})
		return
	}

	if r.URL.Query().Get("format") == "image" {
		png, err := qrcode.Encode(qr, qrcode.Medium, 512)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, APIResponse{Success: false, Message: "Failed to generate QR image"})
			return
		}
		w.Header().Set("Content-Type", "image/png")
		w.Write(png)
		return
	}

	png, _ := qrcode.Encode(qr, qrcode.Medium, 512)
	writeJSON(w, http.StatusOK, APIResponse{
		Success: true,
		Data: map[string]interface{}{
			"qr_code":    qr,
			"qr_image":   "data:image/png;base64," + base64.StdEncoding.EncodeToString(png),
			"agent_code": code,
			"expires_in": "60s",
		},
	})
}

func (app *App) handleDisconnect(w http.ResponseWriter, r *http.Request) {
	var req struct {
		AgentCode string `json:"agent_code"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	if req.AgentCode == "" {
		req.AgentCode = agentCodeFromQuery(r)
	}
	s, ok := app.sessionFromRequest(w, r, req.AgentCode)
	if !ok {
		return
	}
	s.Disconnect()
	writeJSON(w, http.StatusOK, APIResponse{Success: true, Message: "Disconnected successfully"})
}

func (app *App) handleLogout(w http.ResponseWriter, r *http.Request) {
	var req struct {
		AgentCode string `json:"agent_code"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	if req.AgentCode == "" {
		req.AgentCode = agentCodeFromQuery(r)
	}
	s, ok := app.sessionFromRequest(w, r, req.AgentCode)
	if !ok {
		return
	}
	if err := s.Logout(context.Background()); err != nil {
		writeJSON(w, http.StatusInternalServerError, APIResponse{Success: false, Message: err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, APIResponse{Success: true, Message: "Logged out successfully. Session deleted."})
}

func (app *App) handleSendMessage(w http.ResponseWriter, r *http.Request) {
	var req struct {
		AgentCode string `json:"agent_code"`
		Phone     string `json:"phone"`
		Message   string `json:"message"`
		SelfOnly  bool   `json:"self_only"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "Invalid request body"})
		return
	}
	s, ok := app.sessionFromRequest(w, r, req.AgentCode)
	if !ok {
		return
	}
	client, okClient := app.clientReadyForSend(w, s)
	if !okClient {
		return
	}
	forcedSelfOnly := !req.SelfOnly && isInternalSelfOnlyContent(req.Message)
	effectiveSelfOnly := req.SelfOnly || forcedSelfOnly
	if (!effectiveSelfOnly && req.Phone == "") || req.Message == "" {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "phone and message are required"})
		return
	}
	if forcedSelfOnly {
		fmt.Printf("[SELF-ONLY-FORCED][%s] internal agent message detected without self_only=true; enforcing self-chat only\n", s.AgentCode)
	}

	var jid types.JID
	if effectiveSelfOnly {
		var errSelf error
		jid, errSelf = s.resolveSelfOnlyJID(client, req.Phone)
		if errSelf != nil {
			fmt.Printf("[SELF-ONLY-BLOCKED][%s] %v\n", s.AgentCode, errSelf)
			writeJSON(w, http.StatusForbidden, APIResponse{Success: false, Message: errSelf.Error()})
			return
		}
	} else {
		jid = s.resolveSendJID(client, req.Phone)
	}
	msg := &waE2E.Message{Conversation: proto.String(req.Message)}
	resp, err := s.sendWithHumanPacing(client, jid, msg)
	if err != nil && strings.Contains(strings.ToLower(err.Error()), "websocket not connected") {
		if err2 := s.EnsureConnected(); err2 == nil {
			if c2, ok2 := s.Client(); ok2 {
				client = c2
				if effectiveSelfOnly {
					var errSelf error
					jid, errSelf = s.resolveSelfOnlyJID(client, req.Phone)
					if errSelf != nil {
						writeJSON(w, http.StatusForbidden, APIResponse{Success: false, Message: errSelf.Error()})
						return
					}
				} else {
					jid = s.resolveSendJID(client, req.Phone)
				}
				resp, err = s.sendWithHumanPacing(client, jid, msg)
			}
		}
	}
	if err != nil {
		status := http.StatusInternalServerError
		if strings.Contains(err.Error(), "self_only") {
			status = http.StatusForbidden
		}
		writeJSON(w, status, APIResponse{Success: false, Message: err.Error()})
		return
	}
	phoneHint := ""
	rawPhone := strings.TrimSpace(req.Phone)
	if !strings.Contains(rawPhone, "@") && !strings.EqualFold(rawPhone, "self") {
		phoneHint = strings.TrimPrefix(rawPhone, "+")
		phoneHint = strings.ReplaceAll(phoneHint, " ", "")
		phoneHint = strings.ReplaceAll(phoneHint, "-", "")
	} else if strings.Contains(rawPhone, "@"+types.DefaultUserServer) {
		phoneHint = strings.Split(rawPhone, "@")[0]
		phoneHint = stripDeviceFromUser(phoneHint)
	}
	if effectiveSelfOnly && phoneHint == "" {
		phoneHint = s.ownPhone()
	}
	s.storeSentMessage(resp.ID, jid.String(), req.Message, "text", resp.Timestamp.Unix(), phoneHint)
	writeJSON(w, http.StatusOK, APIResponse{
		Success: true,
		Message: "Message sent",
		Data: map[string]interface{}{
			"message_id":       resp.ID,
			"timestamp":        resp.Timestamp.Unix(),
			"to_jid":           jid.String(),
			"self_only":        effectiveSelfOnly,
			"forced_self_only": forcedSelfOnly,
		},
	})
}

func (app *App) handleSendImage(w http.ResponseWriter, r *http.Request) {
	var req struct {
		AgentCode string `json:"agent_code"`
		Phone     string `json:"phone"`
		Image     string `json:"image"`
		Caption   string `json:"caption"`
		SelfOnly  bool   `json:"self_only"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "Invalid request body"})
		return
	}
	app.sendMediaInternal(w, r, mediaSendRequest{
		AgentCode: req.AgentCode,
		Phone:     req.Phone,
		Media:     req.Image,
		Caption:   req.Caption,
		Type:      "image",
		Mimetype:  "image/jpeg",
		SelfOnly:  req.SelfOnly,
	})
}

type mediaSendRequest struct {
	AgentCode string
	Phone     string
	Media     string
	Caption   string
	Type      string
	Mimetype  string
	Filename  string
	SelfOnly  bool
}

func (app *App) handleSendMedia(w http.ResponseWriter, r *http.Request) {
	var req struct {
		AgentCode string `json:"agent_code"`
		Phone     string `json:"phone"`
		Media     string `json:"media"`
		Image     string `json:"image"` // alias compat send-image
		Caption   string `json:"caption"`
		Type      string `json:"type"`
		Mimetype  string `json:"mimetype"`
		Filename  string `json:"filename"`
		SelfOnly  bool   `json:"self_only"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "Invalid request body"})
		return
	}
	media := req.Media
	if media == "" {
		media = req.Image
	}
	app.sendMediaInternal(w, r, mediaSendRequest{
		AgentCode: req.AgentCode,
		Phone:     req.Phone,
		Media:     media,
		Caption:   req.Caption,
		Type:      req.Type,
		Mimetype:  req.Mimetype,
		Filename:  req.Filename,
		SelfOnly:  req.SelfOnly,
	})
}

func (app *App) sendMediaInternal(w http.ResponseWriter, r *http.Request, req mediaSendRequest) {
	s, ok := app.sessionFromRequest(w, r, req.AgentCode)
	if !ok {
		return
	}
	client, okClient := app.clientReadyForSend(w, s)
	if !okClient {
		return
	}
	forcedSelfOnly := !req.SelfOnly && isInternalSelfOnlyContent(req.Caption)
	effectiveSelfOnly := req.SelfOnly || forcedSelfOnly
	if (!effectiveSelfOnly && req.Phone == "") || req.Media == "" {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "phone and media are required"})
		return
	}
	if effectiveSelfOnly {
		if _, errSelf := s.resolveSelfOnlyJID(client, req.Phone); errSelf != nil {
			fmt.Printf("[SELF-ONLY-BLOCKED][%s] %v\n", s.AgentCode, errSelf)
			writeJSON(w, http.StatusForbidden, APIResponse{Success: false, Message: errSelf.Error()})
			return
		}
	}

	mediaType := strings.ToLower(strings.TrimSpace(req.Type))
	mime := strings.TrimSpace(req.Mimetype)
	if mediaType == "" {
		switch {
		case strings.HasPrefix(mime, "image/"):
			mediaType = "image"
		case strings.HasPrefix(mime, "video/"):
			mediaType = "video"
		case strings.HasPrefix(mime, "audio/"):
			mediaType = "audio"
		default:
			mediaType = "document"
		}
	}

	data, err := base64.StdEncoding.DecodeString(req.Media)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "Invalid base64 media"})
		return
	}

	var uploadType whatsmeow.MediaType
	switch mediaType {
	case "image":
		uploadType = whatsmeow.MediaImage
		if mime == "" {
			mime = "image/jpeg"
		}
	case "video":
		uploadType = whatsmeow.MediaVideo
		if mime == "" {
			mime = "video/mp4"
		}
	case "audio":
		uploadType = whatsmeow.MediaAudio
		if mime == "" {
			mime = "audio/ogg; codecs=opus"
		}
	default:
		mediaType = "document"
		uploadType = whatsmeow.MediaDocument
		if mime == "" {
			mime = "application/octet-stream"
		}
	}

	uploaded, err := client.Upload(context.Background(), data, uploadType)
	if err != nil && strings.Contains(strings.ToLower(err.Error()), "websocket not connected") {
		if err2 := s.EnsureConnected(); err2 == nil {
			if c2, ok2 := s.Client(); ok2 {
				client = c2
				uploaded, err = client.Upload(context.Background(), data, uploadType)
			}
		}
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, APIResponse{Success: false, Message: err.Error()})
		return
	}

	var jid types.JID
	if effectiveSelfOnly {
		var errSelf error
		jid, errSelf = s.resolveSelfOnlyJID(client, req.Phone)
		if errSelf != nil {
			writeJSON(w, http.StatusForbidden, APIResponse{Success: false, Message: errSelf.Error()})
			return
		}
	} else {
		jid = s.resolveSendJID(client, req.Phone)
	}
	var msg *waE2E.Message
	switch mediaType {
	case "image":
		msg = &waE2E.Message{
			ImageMessage: &waE2E.ImageMessage{
				Caption:       proto.String(req.Caption),
				URL:           proto.String(uploaded.URL),
				DirectPath:    proto.String(uploaded.DirectPath),
				MediaKey:      uploaded.MediaKey,
				Mimetype:      proto.String(mime),
				FileEncSHA256: uploaded.FileEncSHA256,
				FileSHA256:    uploaded.FileSHA256,
				FileLength:    proto.Uint64(uint64(len(data))),
			},
		}
	case "video":
		msg = &waE2E.Message{
			VideoMessage: &waE2E.VideoMessage{
				Caption:       proto.String(req.Caption),
				URL:           proto.String(uploaded.URL),
				DirectPath:    proto.String(uploaded.DirectPath),
				MediaKey:      uploaded.MediaKey,
				Mimetype:      proto.String(mime),
				FileEncSHA256: uploaded.FileEncSHA256,
				FileSHA256:    uploaded.FileSHA256,
				FileLength:    proto.Uint64(uint64(len(data))),
			},
		}
	case "audio":
		msg = &waE2E.Message{
			AudioMessage: &waE2E.AudioMessage{
				URL:           proto.String(uploaded.URL),
				DirectPath:    proto.String(uploaded.DirectPath),
				MediaKey:      uploaded.MediaKey,
				Mimetype:      proto.String(mime),
				FileEncSHA256: uploaded.FileEncSHA256,
				FileSHA256:    uploaded.FileSHA256,
				FileLength:    proto.Uint64(uint64(len(data))),
			},
		}
	default:
		fileName := req.Filename
		if fileName == "" {
			fileName = "archivo"
		}
		msg = &waE2E.Message{
			DocumentMessage: &waE2E.DocumentMessage{
				Caption:       proto.String(req.Caption),
				Title:         proto.String(fileName),
				FileName:      proto.String(fileName),
				URL:           proto.String(uploaded.URL),
				DirectPath:    proto.String(uploaded.DirectPath),
				MediaKey:      uploaded.MediaKey,
				Mimetype:      proto.String(mime),
				FileEncSHA256: uploaded.FileEncSHA256,
				FileSHA256:    uploaded.FileSHA256,
				FileLength:    proto.Uint64(uint64(len(data))),
			},
		}
	}

	resp, err := s.sendWithHumanPacing(client, jid, msg)
	if err != nil && strings.Contains(strings.ToLower(err.Error()), "websocket not connected") {
		if err2 := s.EnsureConnected(); err2 == nil {
			if c2, ok2 := s.Client(); ok2 {
				client = c2
				if effectiveSelfOnly {
					var errSelf error
					jid, errSelf = s.resolveSelfOnlyJID(client, req.Phone)
					if errSelf != nil {
						writeJSON(w, http.StatusForbidden, APIResponse{Success: false, Message: errSelf.Error()})
						return
					}
				} else {
					jid = s.resolveSendJID(client, req.Phone)
				}
				resp, err = s.sendWithHumanPacing(client, jid, msg)
			}
		}
	}
	if err != nil {
		status := http.StatusInternalServerError
		if strings.Contains(err.Error(), "self_only") {
			status = http.StatusForbidden
		}
		writeJSON(w, status, APIResponse{Success: false, Message: err.Error()})
		return
	}
	s.storeRawMedia(resp.ID, msg)

	body := req.Caption
	if body == "" {
		body = req.Filename
	}
	phoneHint := ""
	rawPhone := strings.TrimSpace(req.Phone)
	if !strings.Contains(rawPhone, "@") && !strings.EqualFold(rawPhone, "self") {
		phoneHint = strings.TrimPrefix(rawPhone, "+")
		phoneHint = strings.ReplaceAll(phoneHint, " ", "")
		phoneHint = strings.ReplaceAll(phoneHint, "-", "")
	} else if strings.HasSuffix(rawPhone, "@s.whatsapp.net") {
		phoneHint = strings.Split(rawPhone, "@")[0]
	}
	if effectiveSelfOnly && phoneHint == "" {
		phoneHint = s.ownPhone()
	}
	s.storeSentMessage(resp.ID, jid.String(), body, mediaType, resp.Timestamp.Unix(), phoneHint)
	writeJSON(w, http.StatusOK, APIResponse{
		Success: true,
		Message: "Media sent",
		Data: map[string]interface{}{
			"message_id":       resp.ID,
			"timestamp":        resp.Timestamp.Unix(),
			"type":             mediaType,
			"to_jid":           jid.String(),
			"self_only":        effectiveSelfOnly,
			"forced_self_only": forcedSelfOnly,
		},
	})
}

func (app *App) handleGetContacts(w http.ResponseWriter, r *http.Request) {
	code, ok := requireAgentCode(w, r)
	if !ok {
		return
	}
	s, ok := app.manager.GetSession(code)
	if !ok {
		writeJSON(w, http.StatusNotFound, APIResponse{Success: false, Message: "Session not found"})
		return
	}
	client, connected := s.Client()
	if !connected {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "WhatsApp not connected"})
		return
	}

	contacts, err := client.Store.Contacts.GetAllContacts(context.Background())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, APIResponse{Success: false, Message: err.Error()})
		return
	}

	type ContactInfo struct {
		JID       string `json:"jid"`
		Name      string `json:"name"`
		FullName  string `json:"full_name"`
		FirstName string `json:"first_name,omitempty"`
		Phone     string `json:"phone"`
		LID       string `json:"lid,omitempty"`
	}

	contactList := make([]ContactInfo, 0, len(contacts))
	seenPhones := make(map[string]bool)
	for jid, info := range contacts {
		phone := jid.User
		lid := ""
		displayJID := jid.String()
		if jid.Server == types.HiddenUserServer {
			lid = jid.User
			if pn, err := client.Store.LIDs.GetPNForLID(context.Background(), jid); err == nil && !pn.IsEmpty() {
				phone = pn.User
				displayJID = pn.String()
			}
		}
		if jid.Server == types.HiddenUserServer && seenPhones[phone] {
			continue
		}
		if phone != "" {
			seenPhones[phone] = true
		}
		contactList = append(contactList, ContactInfo{
			JID:       displayJID,
			Name:      strings.TrimSpace(info.PushName),
			FullName:  strings.TrimSpace(info.FullName),
			FirstName: strings.TrimSpace(info.FirstName),
			Phone:     phone,
			LID:       lid,
		})
	}
	writeJSON(w, http.StatusOK, APIResponse{Success: true, Data: map[string]interface{}{"contacts": contactList, "total": len(contactList)}})
}

func (app *App) handleGetGroups(w http.ResponseWriter, r *http.Request) {
	code, ok := requireAgentCode(w, r)
	if !ok {
		return
	}
	s, ok := app.manager.GetSession(code)
	if !ok {
		writeJSON(w, http.StatusNotFound, APIResponse{Success: false, Message: "Session not found"})
		return
	}
	client, connected := s.Client()
	if !connected {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "WhatsApp not connected"})
		return
	}
	groups, err := client.GetJoinedGroups(context.Background())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, APIResponse{Success: false, Message: err.Error()})
		return
	}
	type GroupInfo struct {
		JID          string `json:"jid"`
		Name         string `json:"name"`
		Topic        string `json:"topic"`
		Participants int    `json:"participants"`
		CreatedAt    int64  `json:"created_at"`
	}
	groupList := make([]GroupInfo, 0, len(groups))
	for _, g := range groups {
		groupList = append(groupList, GroupInfo{
			JID: g.JID.String(), Name: g.Name, Topic: g.Topic,
			Participants: len(g.Participants), CreatedAt: g.GroupCreated.Unix(),
		})
	}
	writeJSON(w, http.StatusOK, APIResponse{Success: true, Data: map[string]interface{}{"groups": groupList, "total": len(groupList)}})
}

func (app *App) handleGetMessages(w http.ResponseWriter, r *http.Request) {
	code, ok := requireAgentCode(w, r)
	if !ok {
		return
	}
	s, ok := app.manager.GetSession(code)
	if !ok {
		writeJSON(w, http.StatusNotFound, APIResponse{Success: false, Message: "Session not found"})
		return
	}

	q := r.URL.Query()
	source := strings.TrimSpace(q.Get("source"))
	sinceStr := strings.TrimSpace(q.Get("since"))
	daysStr := strings.TrimSpace(q.Get("days"))
	limitStr := strings.TrimSpace(q.Get("limit"))

	useDisk := source == "disk" || sinceStr != "" || daysStr != ""
	limit := 0
	if limitStr != "" {
		if n, err := strconv.Atoi(limitStr); err == nil && n > 0 {
			limit = n
			if limit > maxMsgHistLimit {
				useDisk = true
			}
		}
	}

	if useDisk && app.manager != nil && app.manager.eventsStore != nil {
		var sinceUnix int64
		if sinceStr != "" {
			if n, err := strconv.ParseInt(sinceStr, 10, 64); err == nil && n > 0 {
				sinceUnix = n
			}
		} else if daysStr != "" {
			if d, err := strconv.Atoi(daysStr); err == nil && d > 0 {
				sinceUnix = time.Now().AddDate(0, 0, -d).Unix()
			}
		}
		if limit <= 0 {
			limit = 1000
		}
		if msgs, err := app.manager.eventsStore.GetArchivedMessages(code, sinceUnix, limit); err == nil {
			writeJSON(w, http.StatusOK, APIResponse{
				Success: true,
				Data: map[string]interface{}{
					"messages": msgs,
					"total":    len(msgs),
					"source":   "disk",
				},
			})
			return
		}
	}

	msgs := s.Messages()
	if limit > 0 && len(msgs) > limit {
		msgs = msgs[len(msgs)-limit:]
	}
	writeJSON(w, http.StatusOK, APIResponse{Success: true, Data: map[string]interface{}{"messages": msgs, "total": len(msgs)}})
}

func (app *App) handleSyncHistory(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, APIResponse{Success: false, Message: "Method not allowed"})
		return
	}
	var req struct {
		AgentCode          string `json:"agent_code"`
		Phone              string `json:"phone"`
		ChatJID            string `json:"chat_jid"`
		OldestMsgID        string `json:"oldest_msg_id"`
		OldestMsgFromMe    bool   `json:"oldest_msg_from_me"`
		OldestMsgTimestamp int64  `json:"oldest_msg_timestamp"`
		Count              int    `json:"count"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "Invalid JSON body"})
		return
	}
	s, ok := app.sessionFromRequest(w, r, req.AgentCode)
	if !ok {
		return
	}
	if _, okClient := app.clientReadyForSend(w, s); !okClient {
		return
	}
	if strings.TrimSpace(req.Phone) == "" && strings.TrimSpace(req.ChatJID) == "" {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "phone or chat_jid is required"})
		return
	}
	if req.Count <= 0 {
		req.Count = 50
	}
	if req.Count > 50 {
		req.Count = 50
	}

	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()

	reqID, chatJIDUsed, err := s.RequestHistorySync(
		ctx,
		req.Phone,
		req.ChatJID,
		req.OldestMsgID,
		req.OldestMsgFromMe,
		req.OldestMsgTimestamp,
		req.Count,
	)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: err.Error()})
		return
	}

	writeJSON(w, http.StatusOK, APIResponse{
		Success: true,
		Message: "History sync on-demand requested",
		Data: map[string]interface{}{
			"request_id": reqID,
			"agent_code": s.AgentCode,
			"chat_jid":   chatJIDUsed,
			"count":      req.Count,
		},
	})
}

func (app *App) handleOutboxStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, APIResponse{Success: false, Message: "Method not allowed"})
		return
	}
	if app.manager == nil || app.manager.eventsStore == nil {
		writeJSON(w, http.StatusOK, APIResponse{Success: true, Data: map[string]interface{}{"enabled": false}})
		return
	}
	writeJSON(w, http.StatusOK, APIResponse{Success: true, Data: app.manager.eventsStore.Stats()})
}

func (app *App) handleOutboxFlush(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, APIResponse{Success: false, Message: "Method not allowed"})
		return
	}
	if app.manager == nil || app.manager.eventsStore == nil {
		writeJSON(w, http.StatusOK, APIResponse{Success: true, Message: "events store disabled"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 90*time.Second)
	defer cancel()
	sent, failed := app.manager.eventsStore.FlushOutboxNow(ctx, 100)
	writeJSON(w, http.StatusOK, APIResponse{
		Success: true,
		Data: map[string]interface{}{
			"sent":   sent,
			"failed": failed,
			"stats":  app.manager.eventsStore.Stats(),
		},
	})
}

func (app *App) handleDownloadMedia(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, APIResponse{Success: false, Message: "Method not allowed"})
		return
	}
	code, ok := requireAgentCode(w, r)
	if !ok {
		return
	}
	s, ok := app.manager.GetSession(code)
	if !ok {
		writeJSON(w, http.StatusNotFound, APIResponse{Success: false, Message: "Session not found"})
		return
	}
	client, connected := s.Client()
	if !connected {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "WhatsApp not connected"})
		return
	}

	id := strings.TrimPrefix(r.URL.Path, "/api/messages/media/")
	if idx := strings.Index(id, "/"); idx >= 0 {
		id = id[:idx]
	}
	id = strings.TrimSpace(id)
	if id == "" {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "message id required"})
		return
	}

	raw, ok := s.getRawMedia(id)
	if !ok {
		if evt, found := s.getMessageByID(id); found {
			if rebuilt := messageEventToProto(evt); rebuilt != nil {
				raw = rebuilt
				ok = true
				fmt.Printf("[MEDIA][%s] id=%s fallback=message_history type=%s\n", code, id, evt.Type)
			}
		}
	}
	if !ok && app.manager != nil && app.manager.eventsStore != nil {
		if evt, found := app.manager.eventsStore.GetArchivedMessageByID(code, id); found {
			if rebuilt := messageEventToProto(evt); rebuilt != nil {
				raw = rebuilt
				ok = true
				fmt.Printf("[MEDIA][%s] id=%s fallback=message_archive type=%s\n", code, id, evt.Type)
			}
		}
	}
	if !ok {
		writeJSON(w, http.StatusNotFound, APIResponse{Success: false, Message: "Media not found or expired from cache"})
		return
	}

	unwrapped := unwrapMessage(raw)
	ctx, cancel := context.WithTimeout(r.Context(), 90*time.Second)
	defer cancel()

	var (
		data     []byte
		mime     string
		fileName string
		err      error
	)

	switch {
	case unwrapped.GetImageMessage() != nil:
		im := unwrapped.GetImageMessage()
		data, err = client.Download(ctx, im)
		mime = im.GetMimetype()
	case unwrapped.GetVideoMessage() != nil:
		vm := unwrapped.GetVideoMessage()
		data, err = client.Download(ctx, vm)
		mime = vm.GetMimetype()
	case unwrapped.GetPtvMessage() != nil:
		vm := unwrapped.GetPtvMessage()
		data, err = client.Download(ctx, vm)
		mime = vm.GetMimetype()
	case unwrapped.GetAudioMessage() != nil:
		am := unwrapped.GetAudioMessage()
		data, err = client.Download(ctx, am)
		mime = am.GetMimetype()
	case unwrapped.GetDocumentMessage() != nil:
		dm := unwrapped.GetDocumentMessage()
		data, err = client.Download(ctx, dm)
		mime = dm.GetMimetype()
		fileName = dm.GetFileName()
	case unwrapped.GetStickerMessage() != nil:
		sm := unwrapped.GetStickerMessage()
		data, err = client.Download(ctx, sm)
		mime = sm.GetMimetype()
	default:
		writeJSON(w, http.StatusNotFound, APIResponse{Success: false, Message: "No downloadable media in message"})
		return
	}

	if err != nil {
		writeJSON(w, http.StatusInternalServerError, APIResponse{Success: false, Message: err.Error()})
		return
	}

	if mime == "" {
		switch r.URL.Query().Get("type") {
		case "image", "sticker":
			mime = "image/jpeg"
		case "video":
			mime = "video/mp4"
		case "audio", "ptt":
			mime = "audio/ogg"
		case "document":
			mime = "application/octet-stream"
		default:
			mime = http.DetectContentType(data)
		}
	}

	w.Header().Set("Content-Type", mime)
	w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
	if cleanName := strings.TrimSpace(strings.NewReplacer("\r", "", "\n", "").Replace(fileName)); cleanName != "" {
		w.Header().Set("X-Media-Filename", cleanName)
	}
	w.Header().Set("Cache-Control", "private, max-age=3600")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func profilePictureHidden(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "hidden their profile picture") || strings.Contains(msg, "not-authorized")
}

func profilePictureAbsent(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "does not have a profile picture") || strings.Contains(msg, "profile picture not set")
}

func downloadProfileBytes(ctx context.Context, rawURL string) ([]byte, string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, "", err
	}
	req.Header.Set("User-Agent", "Mozilla/5.0")
	req.Header.Set("Accept", "image/jpeg,image/png,image/webp,image/*;q=0.8")
	client := &http.Client{Timeout: 20 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, "", fmt.Errorf("descarga de foto %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, "", err
	}
	if len(data) < 32 {
		return nil, "", fmt.Errorf("foto vacía")
	}
	mime := strings.TrimSpace(strings.Split(resp.Header.Get("Content-Type"), ";")[0])
	if mime == "" || mime == "application/octet-stream" || !strings.HasPrefix(mime, "image/") {
		mime = http.DetectContentType(data)
	}
	return data, mime, nil
}

func addProfilePicJID(list *[]types.JID, seen map[string]bool, jid types.JID) {
	if jid.IsEmpty() {
		return
	}
	if jid.Server == types.HiddenUserServer {
		jid = normalizeLIDJID(jid)
	}
	key := jid.String()
	if seen[key] {
		return
	}
	seen[key] = true
	*list = append(*list, jid)
}

func altProfilePicJID(client *whatsmeow.Client, ctx context.Context, jid types.JID) types.JID {
	if client == nil || client.Store == nil || client.Store.LIDs == nil || jid.IsEmpty() {
		return types.EmptyJID
	}
	alt, err := client.Store.GetAltJID(ctx, jid)
	if err != nil || alt.IsEmpty() {
		return types.EmptyJID
	}
	return alt
}

func fetchProfilePicture(client *whatsmeow.Client, phone, lid string) (*types.ProfilePictureInfo, string, bool, error) {
	ctx := context.Background()
	var candidates []types.JID
	seen := map[string]bool{}

	// LID primero: el tctoken de privacidad vive en el JID @lid, no en @s.whatsapp.net.
	if strings.TrimSpace(lid) != "" {
		lidUser := strings.TrimSuffix(strings.TrimSuffix(strings.TrimSpace(lid), "@lid"), "@")
		lidUser = stripDeviceFromUser(lidUser)
		lidJID := types.NewJID(lidUser, types.HiddenUserServer)
		addProfilePicJID(&candidates, seen, lidJID)
		addProfilePicJID(&candidates, seen, altProfilePicJID(client, ctx, lidJID))
	}

	if strings.TrimSpace(phone) != "" {
		pn := parseJID(phone)
		addProfilePicJID(&candidates, seen, altProfilePicJID(client, ctx, pn))
		addProfilePicJID(&candidates, seen, pn)
	}

	var lastErr error
	for _, jid := range candidates {
		for _, preview := range []bool{false, true} {
			pic, err := client.GetProfilePictureInfo(ctx, jid, &whatsmeow.GetProfilePictureParams{Preview: preview})
			if err != nil {
				lastErr = err
				continue
			}
			if pic != nil && strings.TrimSpace(pic.URL) != "" {
				return pic, jid.String(), preview, nil
			}
		}
	}
	return nil, "", false, lastErr
}

func (app *App) handleGetProfilePic(w http.ResponseWriter, r *http.Request) {
	code, ok := requireAgentCode(w, r)
	if !ok {
		return
	}
	s, ok := app.manager.GetSession(code)
	if !ok {
		writeJSON(w, http.StatusNotFound, APIResponse{Success: false, Message: "Session not found"})
		return
	}
	client, okClient := app.clientReadyForSend(w, s)
	if !okClient {
		return
	}
	phone := strings.TrimSpace(r.URL.Query().Get("phone"))
	lid := strings.TrimSpace(r.URL.Query().Get("lid"))
	if phone == "" && lid == "" {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "phone or lid parameter is required"})
		return
	}

	pic, jidUsed, preview, err := fetchProfilePicture(client, phone, lid)
	if pic != nil && strings.TrimSpace(pic.URL) != "" {
		data := map[string]interface{}{
			"url":     pic.URL,
			"id":      pic.ID,
			"jid":     jidUsed,
			"preview": preview,
		}
		dlCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		img, mime, dlErr := downloadProfileBytes(dlCtx, pic.URL)
		cancel()
		if dlErr == nil {
			data["image_base64"] = base64.StdEncoding.EncodeToString(img)
			data["mime"] = mime
			fmt.Printf("[PROFILE-PIC][%s] ok phone=%s lid=%s jid=%s preview=%v bytes=%d\n", code, phone, lid, jidUsed, preview, len(img))
		} else {
			fmt.Printf("[PROFILE-PIC][%s] url ok, descarga falló phone=%s lid=%s: %v\n", code, phone, lid, dlErr)
		}
		writeJSON(w, http.StatusOK, APIResponse{Success: true, Data: data})
		return
	}

	msg := "profile picture not available"
	if err != nil {
		msg = err.Error()
	}
	hidden := profilePictureHidden(err)
	absent := profilePictureAbsent(err)
	fmt.Printf("[PROFILE-PIC][%s] miss phone=%s lid=%s hidden=%v absent=%v err=%s\n", code, phone, lid, hidden, absent, msg)
	writeJSON(w, http.StatusOK, APIResponse{
		Success: false,
		Message: msg,
		Data: map[string]interface{}{
			"url":    "",
			"hidden": hidden,
			"absent": absent,
		},
	})
}

func (app *App) handleCheckNumber(w http.ResponseWriter, r *http.Request) {
	code, ok := requireAgentCode(w, r)
	if !ok {
		return
	}
	s, ok := app.manager.GetSession(code)
	if !ok {
		writeJSON(w, http.StatusNotFound, APIResponse{Success: false, Message: "Session not found"})
		return
	}
	client, okClient := app.clientReadyForSend(w, s)
	if !okClient {
		return
	}
	phone := r.URL.Query().Get("phone")
	if phone == "" {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "phone parameter is required"})
		return
	}
	if isOwnPhoneForClient(client, phone) {
		if selfJID := selfChatJIDFromClient(client); !selfJID.IsEmpty() {
			writeJSON(w, http.StatusOK, APIResponse{Success: true, Data: map[string]interface{}{
				"registered": true,
				"jid":        selfJID.String(),
				"self":       true,
				"cached":     true,
			}})
			return
		}
	}
	if cached, ok, missing := s.lookupPeerJID(phone); missing {
		writeJSON(w, http.StatusOK, APIResponse{Success: true, Data: map[string]interface{}{"registered": false, "cached": true}})
		return
	} else if ok {
		writeJSON(w, http.StatusOK, APIResponse{Success: true, Data: map[string]interface{}{"registered": true, "jid": cached.String(), "cached": true}})
		return
	}
	if !s.allowOnWhatsAppQuery() {
		writeJSON(w, http.StatusTooManyRequests, APIResponse{Success: false, Message: "check-number throttled"})
		return
	}
	resp, err := client.IsOnWhatsApp(context.Background(), []string{phone})
	if err != nil {
		// Reintento único si el WS cayó mid-query
		if strings.Contains(strings.ToLower(err.Error()), "websocket not connected") {
			if err2 := s.EnsureConnected(); err2 == nil {
				client2, ok2 := s.Client()
				if ok2 {
					resp, err = client2.IsOnWhatsApp(context.Background(), []string{phone})
				}
			}
		}
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, APIResponse{Success: false, Message: err.Error()})
			return
		}
	}
	if len(resp) == 0 {
		s.rememberMissingPhone(phone)
		writeJSON(w, http.StatusOK, APIResponse{Success: true, Data: map[string]interface{}{"registered": false}})
		return
	}
	if resp[0].IsIn {
		s.rememberPeerJID(phone, resp[0].JID.ToNonAD())
	} else {
		s.rememberMissingPhone(phone)
	}
	writeJSON(w, http.StatusOK, APIResponse{Success: true, Data: map[string]interface{}{"registered": resp[0].IsIn, "jid": resp[0].JID.ToNonAD().String()}})
}

func (app *App) handleSendGroupMessage(w http.ResponseWriter, r *http.Request) {
	var req struct {
		AgentCode string `json:"agent_code"`
		GroupJID  string `json:"group_jid"`
		Message   string `json:"message"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "Invalid request body"})
		return
	}
	s, ok := app.sessionFromRequest(w, r, req.AgentCode)
	if !ok {
		return
	}
	client, connected := s.Client()
	if !connected {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "WhatsApp not connected"})
		return
	}
	if isInternalSelfOnlyContent(req.Message) {
		fmt.Printf("[SELF-ONLY-BLOCKED][%s] refused to send internal agent message to group %s\n", s.AgentCode, req.GroupJID)
		writeJSON(w, http.StatusForbidden, APIResponse{Success: false, Message: "self_only blocked: internal agent message cannot be sent to a group"})
		return
	}
	jid, err := types.ParseJID(req.GroupJID)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "Invalid group JID"})
		return
	}
	msg := &waE2E.Message{Conversation: proto.String(req.Message)}
	resp, err := client.SendMessage(context.Background(), jid, msg)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, APIResponse{Success: false, Message: err.Error()})
		return
	}
	s.storeSentMessage(resp.ID, jid.String(), req.Message, "text", resp.Timestamp.Unix())
	writeJSON(w, http.StatusOK, APIResponse{Success: true, Data: map[string]interface{}{"message_id": resp.ID}})
}

func (app *App) handleWebhookConfig(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		code := agentCodeFromQuery(r)
		if code == "" {
			registry := app.manager.ListRegistry()
			sessions := app.manager.ListStatus()
			writeJSON(w, http.StatusOK, APIResponse{
				Success: true,
				Data: map[string]interface{}{
					"sessions": sessions,
					"registry": registry,
				},
			})
			return
		}
		s, ok := app.manager.GetSession(code)
		if !ok {
			entry := app.manager.ListRegistry()[code]
			if entry == nil {
				writeJSON(w, http.StatusNotFound, APIResponse{Success: false, Message: "Agent not registered"})
				return
			}
			writeJSON(w, http.StatusOK, APIResponse{
				Success: true,
				Data: map[string]interface{}{
					"agent_code":  entry.AgentCode,
					"webhook_url": entry.WebhookURL,
					"webhook_secret": func() string {
						if entry.WebhookSecret != "" {
							return "***"
						}
						return ""
					}(),
				},
			})
			return
		}
		info := s.StatusInfo()
		writeJSON(w, http.StatusOK, APIResponse{
			Success: true,
			Data: map[string]interface{}{
				"agent_code":  info.AgentCode,
				"webhook_url": info.WebhookURL,
				"webhook_secret": func() string {
					s.mu.RLock()
					defer s.mu.RUnlock()
					if s.WebhookSecret != "" {
						return "***"
					}
					return ""
				}(),
				"status": info.Status,
				"phone":  info.Phone,
			},
		})

	case http.MethodPost:
		var req struct {
			AgentCode     string `json:"agent_code"`
			WebhookURL    string `json:"webhook_url"`
			WebhookSecret string `json:"webhook_secret"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "Invalid JSON"})
			return
		}
		if req.AgentCode == "" {
			writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "agent_code is required"})
			return
		}
		if err := app.manager.UpdateWebhook(req.AgentCode, req.WebhookURL, req.WebhookSecret); err != nil {
			writeJSON(w, http.StatusInternalServerError, APIResponse{Success: false, Message: err.Error()})
			return
		}
		s, ok := app.manager.GetSession(req.AgentCode)
		data := map[string]interface{}{
			"agent_code":  req.AgentCode,
			"webhook_url": req.WebhookURL,
		}
		if ok && s != nil {
			info := s.StatusInfo()
			data["agent_code"] = info.AgentCode
			data["webhook_url"] = info.WebhookURL
		}
		writeJSON(w, http.StatusOK, APIResponse{
			Success: true,
			Message: "Webhook config updated",
			Data:    data,
		})

	default:
		writeJSON(w, http.StatusMethodNotAllowed, APIResponse{Success: false, Message: "Method not allowed"})
	}
}

func (app *App) handleRevokeMessage(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, APIResponse{Success: false, Message: "Method not allowed"})
		return
	}
	var req struct {
		AgentCode string `json:"agent_code"`
		Phone     string `json:"phone"`
		MessageID string `json:"message_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "Invalid request body"})
		return
	}
	s, ok := app.sessionFromRequest(w, r, req.AgentCode)
	if !ok {
		return
	}
	client, connected := s.Client()
	if !connected {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "WhatsApp not connected"})
		return
	}
	if req.Phone == "" || req.MessageID == "" {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "phone and message_id are required"})
		return
	}
	jid := parseJID(req.Phone)
	_, err := client.SendMessage(context.Background(), jid, client.BuildRevoke(jid, types.EmptyJID, req.MessageID))
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, APIResponse{Success: false, Message: err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, APIResponse{Success: true, Message: "Message revoked", Data: map[string]interface{}{"message_id": req.MessageID}})
}

func (app *App) handleEditMessage(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, APIResponse{Success: false, Message: "Method not allowed"})
		return
	}
	var req struct {
		AgentCode string `json:"agent_code"`
		Phone     string `json:"phone"`
		MessageID string `json:"message_id"`
		Message   string `json:"message"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "Invalid request body"})
		return
	}
	s, ok := app.sessionFromRequest(w, r, req.AgentCode)
	if !ok {
		return
	}
	client, connected := s.Client()
	if !connected {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "WhatsApp not connected"})
		return
	}
	if req.Phone == "" || req.MessageID == "" || req.Message == "" {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "phone, message_id and message are required"})
		return
	}
	jid := parseJID(req.Phone)
	editMsg := client.BuildEdit(jid, req.MessageID, &waE2E.Message{Conversation: proto.String(req.Message)})
	_, err := client.SendMessage(context.Background(), jid, editMsg)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, APIResponse{Success: false, Message: err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, APIResponse{Success: true, Message: "Message edited", Data: map[string]interface{}{"message_id": req.MessageID}})
}

func (app *App) handleSendReaction(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, APIResponse{Success: false, Message: "Method not allowed"})
		return
	}
	var req struct {
		AgentCode string `json:"agent_code"`
		Phone     string `json:"phone"`
		MessageID string `json:"message_id"`
		Reaction  string `json:"reaction"`
		FromMe    bool   `json:"from_me"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "Invalid request body"})
		return
	}
	s, ok := app.sessionFromRequest(w, r, req.AgentCode)
	if !ok {
		return
	}
	client, connected := s.Client()
	if !connected {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "WhatsApp not connected"})
		return
	}
	if req.Phone == "" || req.MessageID == "" {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "phone and message_id are required"})
		return
	}
	jid := parseJID(req.Phone)
	sender := types.EmptyJID
	if req.FromMe {
		s.mu.RLock()
		if client.Store.ID != nil {
			sender = *client.Store.ID
		}
		s.mu.RUnlock()
	}
	reactionMsg := client.BuildReaction(jid, sender, req.MessageID, req.Reaction)
	_, err := client.SendMessage(context.Background(), jid, reactionMsg)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, APIResponse{Success: false, Message: err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, APIResponse{Success: true, Message: "Reaction sent"})
}

func (app *App) handlePNFromLID(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, APIResponse{Success: false, Message: "Method not allowed"})
		return
	}
	code, ok := requireAgentCode(w, r)
	if !ok {
		return
	}
	s, ok := app.manager.GetSession(code)
	if !ok {
		writeJSON(w, http.StatusNotFound, APIResponse{Success: false, Message: "Session not found"})
		return
	}
	client, connected := s.Client()
	if !connected {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "WhatsApp not connected"})
		return
	}

	lidStr := strings.TrimPrefix(r.URL.Path, "/api/pn-from-lid/")
	lidStr = strings.Trim(lidStr, "/")
	if lidStr == "" {
		lidStr = r.URL.Query().Get("lid")
	}
	if lidStr == "" {
		writeJSON(w, http.StatusBadRequest, APIResponse{Success: false, Message: "lid is required"})
		return
	}

	jid, err := types.ParseJID(lidStr)
	if err != nil || jid.Server != types.HiddenUserServer {
		lidUser := strings.TrimSuffix(strings.TrimSuffix(lidStr, "@lid"), "@")
		lidUser = stripDeviceFromUser(lidUser)
		jid = types.NewJID(lidUser, types.HiddenUserServer)
	}
	jid = normalizeLIDJID(jid)

	pn, err := client.Store.LIDs.GetPNForLID(context.Background(), jid)
	if err != nil || pn.IsEmpty() {
		writeJSON(w, http.StatusNotFound, APIResponse{
			Success: false,
			Message: fmt.Sprintf("PN not found for LID %s", jid.String()),
		})
		return
	}

	writeJSON(w, http.StatusOK, APIResponse{
		Success: true,
		Data: map[string]interface{}{
			"lid":   jid.User,
			"phone": pn.User,
			"pn":    pn.User,
			"jid":   pn.String(),
		},
	})
}
