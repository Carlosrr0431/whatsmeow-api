package main

import (
	"strings"
	"testing"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
)

func TestExtractMessageContent_WrappedAndRichTypes(t *testing.T) {
	t.Run("AssociatedChildMessage wraps album image", func(t *testing.T) {
		msg := &waE2E.Message{
			AssociatedChildMessage: &waE2E.FutureProofMessage{
				Message: &waE2E.Message{
					ImageMessage: &waE2E.ImageMessage{
						Caption:  proto.String("Foto de propiedad"),
						Mimetype: proto.String("image/jpeg"),
						URL:      proto.String("https://mmg.whatsapp.net/test"),
					},
				},
			},
		}
		var evt MessageEvent
		extractMessageContent(msg, &evt)
		if evt.Type != "image" || evt.Body != "Foto de propiedad" || !evt.HasMedia {
			t.Fatalf("unexpected album image parse: %+v", evt)
		}
	})

	t.Run("PtvMessage circular video note", func(t *testing.T) {
		msg := &waE2E.Message{
			PtvMessage: &waE2E.VideoMessage{
				Mimetype: proto.String("video/mp4"),
				URL:      proto.String("https://mmg.whatsapp.net/ptv"),
				Seconds:  proto.Uint32(12),
			},
		}
		var evt MessageEvent
		extractMessageContent(msg, &evt)
		if evt.Type != "video" || !evt.HasMedia || evt.Seconds != 12 {
			t.Fatalf("unexpected ptv parse: %+v", evt)
		}
		slim := slimMediaMessage(msg)
		if slim == nil || slim.GetVideoMessage() == nil {
			t.Fatalf("slimMediaMessage should preserve PtvMessage as VideoMessage")
		}
	})

	t.Run("ViewOnceMessageV2Extension wraps voice note", func(t *testing.T) {
		msg := &waE2E.Message{
			ViewOnceMessageV2Extension: &waE2E.FutureProofMessage{
				Message: &waE2E.Message{
					AudioMessage: &waE2E.AudioMessage{
						Mimetype: proto.String("audio/ogg; codecs=opus"),
						PTT:      proto.Bool(true),
						URL:      proto.String("https://mmg.whatsapp.net/ptt"),
					},
				},
			},
		}
		var evt MessageEvent
		extractMessageContent(msg, &evt)
		if evt.Type != "ptt" || !evt.HasMedia {
			t.Fatalf("unexpected view-once ptt parse: %+v", evt)
		}
	})

	t.Run("DeviceSentMessage wraps companion text", func(t *testing.T) {
		msg := &waE2E.Message{
			DeviceSentMessage: &waE2E.DeviceSentMessage{
				DestinationJID: proto.String("5493876589959@s.whatsapp.net"),
				Message: &waE2E.Message{
					Conversation: proto.String("Hola desde desktop"),
				},
			},
		}
		var evt MessageEvent
		extractMessageContent(msg, &evt)
		if evt.Type != "text" || evt.Body != "Hola desde desktop" {
			t.Fatalf("unexpected deviceSent parse: %+v", evt)
		}
	})

	t.Run("ContactsArrayMessage extracts display names", func(t *testing.T) {
		msg := &waE2E.Message{
			ContactsArrayMessage: &waE2E.ContactsArrayMessage{
				DisplayName: proto.String("2 contactos"),
				Contacts: []*waE2E.ContactMessage{
					{DisplayName: proto.String("Juan Perez")},
					{DisplayName: proto.String("Maria Gomez")},
				},
			},
		}
		var evt MessageEvent
		extractMessageContent(msg, &evt)
		if evt.Type != "contact" || evt.Body != "Juan Perez, Maria Gomez" {
			t.Fatalf("unexpected contactsArray parse: %+v", evt)
		}
	})

	t.Run("LiveLocationMessage extracts coordinates", func(t *testing.T) {
		msg := &waE2E.Message{
			LiveLocationMessage: &waE2E.LiveLocationMessage{
				DegreesLatitude:  proto.Float64(-24.7821),
				DegreesLongitude: proto.Float64(-65.4232),
				Caption:          proto.String("En camino"),
			},
		}
		var evt MessageEvent
		extractMessageContent(msg, &evt)
		if evt.Type != "location" || evt.Latitude != -24.7821 || evt.Body != "📍 En camino" {
			t.Fatalf("unexpected live location parse: %+v", evt)
		}
	})

	t.Run("EventMessage extracts event details", func(t *testing.T) {
		msg := &waE2E.Message{
			EventMessage: &waE2E.EventMessage{
				Name:        proto.String("Entrevista virtual"),
				Description: proto.String("Jueves 12:30"),
			},
		}
		var evt MessageEvent
		extractMessageContent(msg, &evt)
		if evt.Type != "text" || !strings.Contains(evt.Body, "Entrevista virtual") || !strings.Contains(evt.Body, "Jueves 12:30") {
			t.Fatalf("unexpected event parse: %+v", evt)
		}
	})

	t.Run("PollCreationMessageV3 formats title and options", func(t *testing.T) {
		msg := &waE2E.Message{
			PollCreationMessageV3: &waE2E.PollCreationMessage{
				Name: proto.String("Modalidad"),
				Options: []*waE2E.PollCreationMessage_Option{
					{OptionName: proto.String("Virtual")},
					{OptionName: proto.String("Presencial")},
				},
			},
		}
		var evt MessageEvent
		extractMessageContent(msg, &evt)
		if evt.Type != "text" || !strings.Contains(evt.Body, "Modalidad") || !strings.Contains(evt.Body, "1. Virtual") {
			t.Fatalf("unexpected poll parse: %+v", evt)
		}
	})

	t.Run("InteractiveMessage extracts header body footer", func(t *testing.T) {
		msg := &waE2E.Message{
			InteractiveMessage: &waE2E.InteractiveMessage{
				Header: &waE2E.InteractiveMessage_Header{Title: proto.String("REMAX NOA")},
				Body:   &waE2E.InteractiveMessage_Body{Text: proto.String("Confirmá tu turno")},
				Footer: &waE2E.InteractiveMessage_Footer{Text: proto.String("Equipo RRHH")},
			},
		}
		var evt MessageEvent
		extractMessageContent(msg, &evt)
		if evt.Type != "text" || !strings.Contains(evt.Body, "REMAX NOA") || !strings.Contains(evt.Body, "Confirmá tu turno") {
			t.Fatalf("unexpected interactive parse: %+v", evt)
		}
	})

	t.Run("AlbumMessage header ignored by unknown field logger", func(t *testing.T) {
		msg := &waE2E.Message{
			AlbumMessage: &waE2E.AlbumMessage{
				ExpectedImageCount: proto.Uint32(3),
			},
		}
		if fields := describeUnknownProtoFields(msg); fields != "" {
			t.Fatalf("expected empty unknown fields for albumMessage stub, got %q", fields)
		}
	})
}

func TestEnrichJIDs_StripsDeviceSuffixFromChatJID(t *testing.T) {
	s := &AgentSession{AgentCode: "RRHH_NOA"}
	info := types.MessageInfo{
		MessageSource: types.MessageSource{
			Chat:      types.JID{User: "70802653331534", Server: types.HiddenUserServer},
			Sender:    types.JID{User: "70802653331534", Device: 20, Server: types.HiddenUserServer},
			SenderAlt: types.JID{User: "5493876589959", Device: 20, Server: types.DefaultUserServer},
			IsFromMe:  false,
		},
	}
	chatJID, senderPN, senderLID := s.enrichJIDs(info)
	if chatJID != "5493876589959@s.whatsapp.net" {
		t.Fatalf("expected non-AD chatJID, got %q", chatJID)
	}
	if senderPN != "5493876589959" {
		t.Fatalf("expected senderPN 5493876589959, got %q", senderPN)
	}
	if senderLID != "70802653331534" {
		t.Fatalf("expected senderLID 70802653331534, got %q", senderLID)
	}
}
