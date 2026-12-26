// astrachat-wa: the WhatsApp helper of AstraChat.
//
// Copyright (C) 2026 Astraloo. Licensed under the GNU General Public License v3.0 (see LICENSE): it is built with
// whatsmeow (MPL-2.0) and go.mau.fi/libsignal (GPL-3.0).
//
// AstraChat starts it as a separate process and talks to it over stdin/stdout, one JSON object per line. It connects
// to WhatsApp as a linked device, keeps the session in an encrypted SQLite file whose key AstraChat sends over stdin,
// and never writes message content anywhere else (no logs, nothing on stderr).
//
// Requests:  {"id":"1","cmd":"start","dataDir":"...","key":"<64 hex>"}
//
//	{"id":"2","cmd":"pair"}  {"id":"3","cmd":"send","chat":"<jid>","text":"..."}
//	{"id":"4","cmd":"markRead","chat":"<jid>","sender":"<jid>","ids":["..."]}  {"id":"5","cmd":"logout"}
//	{"id":"6","cmd":"avatar","chat":"<jid>","known":"<photo id or empty>"}
//	  -> {"state":"unchanged"} | {"state":"none"} | {"state":"photo","id":"...","data":"<base64 JPEG preview>"}
//	{"id":"7","cmd":"download","ref":"<media ref of a message>"}  -> {"data":"<base64>"}   (at most 100 MiB)
//	  A large file comes in parts of 4 MiB: "offset" asks for the next one, the answers carry the whole "size". With
//	  "stream":true a part is answered while the rest is still being fetched; the last byte waits until all is checked.
//	{"id":"8","cmd":"sendMedia","chat":"<jid>","name":"a.jpg","mime":"image/jpeg","data":"<base64>","text":"caption"}
//	  -> {"messageId":"..."}   (JPEG and PNG go as photos, an MP4 film as a video, optionally with "poster":"<base64
//	  JPEG of its first picture>", anything else as a file)
//	"send" and "sendMedia" may carry "replyTo":"<message id>","fromMe":true|false,"quote":"<its text>": WhatsApp's
//	answer to that message (shown with the quote).
//	{"id":"9","cmd":"react","chat":"<jid>","message":"<message id>","fromMe":false,"emoji":"👍"}   ("" takes it away)
//	{"id":"10","cmd":"rejectCall","message":"<call id>"}   (declines a call that rings now)
//	{"id":"12","cmd":"typing","chat":"<jid>","typing":true}   (the owner writes in the chat, or stopped)
//	{"id":"11","cmd":"dns","dns":["..."],"reconnect":true}   (Android: the phone's network changed, see dns.go)
//
// Answers:   {"id":"1","ok":true,...} or {"id":"1","ok":false,"error":"CODE"}
// Events:    {"event":"qr","code":"..."} {"event":"paired"} {"event":"pairFailed","reason":"..."}
//
//	{"event":"connected","phone":"48600100200","name":"..."} {"event":"disconnected"} {"event":"loggedOut"}
//	{"event":"chat","chat":"<jid>","name":"...","unread":2,"messages":[...]}   (history: a conversation, newest first)
//	{"event":"message","chat":"<jid>","messageId":"...","fromMe":false,"text":"...","kind":"text",...}   (arrives now)
//	{"event":"names","names":[{"chat":"<jid>","name":"..."}]}   (contact names, once WhatsApp has told them)
//	{"event":"reaction","chat":"<jid>","isGroup":false,"messageId":"...","actor":"<jid>","fromMe":false,"emoji":"👍"}
//	{"event":"receipt","chat":"<jid>","isGroup":false,"ids":["..."],"state":"delivered"}   ("read" too; the owner's messages)
//	(the owner's history messages carry "state":"delivered"/"read" when they got that far)
//	  ("emoji":"" when taken away)
//	{"event":"typing","chat":"<jid>","alt":"<jid or empty>","typing":true}   (someone writes in the chat, or stopped)
//	{"event":"call","callId":"...","chat":"<jid>","alt":"<jid or empty>","name":"...","video":false,"state":"ringing"}
//	  (someone calls the owner; "ended" or "missed" follows with the same callId; 1:1 calls only)
//	A message answering another carries "replyTo":"<its message id>".
//	"chat" and "message" carry "phone" (digits) for a chat named by a hidden id (@lid) whose number is known.
//	A message with a photo, film, voice message, file or sticker carries "media":{"name","mime","size","ref"}; the file
//	itself is fetched only when AstraChat asks ("download" with the ref).
//
// Closing stdin disconnects and ends the helper.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"image"
	_ "image/jpeg"
	_ "image/png"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	_ "github.com/ncruces/go-sqlite3/driver"
	_ "github.com/ncruces/go-sqlite3/vfs/adiantum"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

// maxLine: one request; a part of a file to send comes as base64 (a third larger), everything else is far below this.
const maxLine = downloadPart/3*4 + 2<<20

type request struct {
	ID      string   `json:"id"`
	Cmd     string   `json:"cmd"`
	DataDir string   `json:"dataDir,omitempty"`
	Key     string   `json:"key,omitempty"`
	Chat    string   `json:"chat,omitempty"`
	Sender  string   `json:"sender,omitempty"`
	Text    string   `json:"text,omitempty"`
	IDs     []string `json:"ids,omitempty"`
	Phone   string   `json:"phone,omitempty"`
	DNS     []string `json:"dns,omitempty"`
	Known   string   `json:"known,omitempty"`
	Ref     string   `json:"ref,omitempty"`
	Offset  int64    `json:"offset,omitempty"` // "download", "upload": the part of a large file from here
	Stream  bool     `json:"stream,omitempty"` // "download": answer the part as soon as it is here (see stream.go)
	Upload  string   `json:"upload,omitempty"` // "upload", "sendMedia": the file to send, sent in parts before
	Size    int64    `json:"size,omitempty"`   // "upload": the whole file's size
	Name    string   `json:"name,omitempty"`
	Mime    string   `json:"mime,omitempty"`
	Data    string   `json:"data,omitempty"`
	ReplyTo string   `json:"replyTo,omitempty"`
	Quote   string   `json:"quote,omitempty"`
	FromMe  bool     `json:"fromMe,omitempty"`
	Message string   `json:"message,omitempty"`
	Emoji   *string  `json:"emoji,omitempty"`
	// "dns": the phone moved to another network, so the connection is made again over it
	Reconnect bool `json:"reconnect,omitempty"`
	// "sendMedia": a recorded voice message (Ogg/Opus) and its length
	Voice   bool `json:"voice,omitempty"`
	Seconds int  `json:"seconds,omitempty"`
	// Waveform comes base64 in the JSON, which Go decodes into the bytes.
	Waveform []byte `json:"waveform,omitempty"`
	// "sendMedia": a GIF (an MP4 without sound) and its size, played on a loop
	Gif    bool `json:"gif,omitempty"`
	Width  int  `json:"width,omitempty"`
	Height int  `json:"height,omitempty"`
	// "sendMedia": a film's first picture (base64 JPEG) that AstraChat made; WhatsApp shows the film's tile with it
	Poster string `json:"poster,omitempty"`
	// "presence": the owner is in AstraChat now (WhatsApp shows the owner online and tells others' presence)
	Active bool `json:"active,omitempty"`
	// "typing": the owner writes now (false: stopped)
	Typing bool `json:"typing,omitempty"`
}

// maxWatched: the most people one "watch" asks WhatsApp about (the first ones of the owner's list).
const maxWatched = 50

type helper struct {
	out       *json.Encoder
	outLock   sync.Mutex
	ctx       context.Context
	container *sqlstore.Container
	client    *whatsmeow.Client
	names     sync.Map // group JID -> name, so a group is asked for once

	sendersLock sync.Mutex
	senders     map[string]string // message id -> who wrote it, for answers and reactions in groups

	callsLock sync.Mutex
	calls     map[string]ringingCall // call id -> a call that rings now
}

// ringingCall: a call that rings now, kept to decline it and to tell "missed" from "ended".
type ringingCall struct {
	from     types.JID // the caller's device, which a decline goes to
	chat     string
	alt      string
	video    bool
	accepted bool
}

// maxRingingCalls: calls remembered at once; more than this is no real use, only a flood.
const maxRingingCalls = 16

// androidCerts: where Android keeps the system's trusted certificate authorities. Go does not look there when it is
// built for Linux (as on the emulator), so TLS to WhatsApp would fail. Only the system's store: not the CAs a user
// added, as Android's own apps do by default.
const androidCerts = "/system/etc/security/cacerts"

func main() {
	if os.Getenv("SSL_CERT_DIR") == "" {
		if info, err := os.Stat(androidCerts); err == nil && info.IsDir() {
			_ = os.Setenv("SSL_CERT_DIR", androidCerts)
		}
	}

	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	h := &helper{out: json.NewEncoder(os.Stdout), ctx: ctx, senders: map[string]string{}, calls: map[string]ringingCall{}}
	h.out.SetEscapeHTML(false)

	in := bufio.NewScanner(os.Stdin)
	in.Buffer(make([]byte, 64*1024), maxLine)
	for in.Scan() {
		var req request
		line := bytes.TrimPrefix(in.Bytes(), []byte("\xef\xbb\xbf")) // .NET may put a UTF-8 BOM before the first line
		if err := json.Unmarshal(line, &req); err != nil || req.ID == "" {
			continue
		}
		if req.Cmd == "start" {
			h.start(req) // in order: everything else reads h.client, which start sets once
			continue
		}
		go h.handle(req)
	}

	// stdin closed: AstraChat is done with us.
	if h.client != nil {
		h.client.Disconnect()
	}
	if h.container != nil {
		_ = h.container.Close()
	}
}

func (h *helper) write(v any) {
	h.outLock.Lock()
	defer h.outLock.Unlock()
	_ = h.out.Encode(v)
}

func (h *helper) reply(id string, fields map[string]any) {
	if fields == nil {
		fields = map[string]any{}
	}
	fields["id"] = id
	fields["ok"] = true
	h.write(fields)
}

func (h *helper) fail(id, code string) {
	h.write(map[string]any{"id": id, "ok": false, "error": code})
}

func (h *helper) event(name string, fields map[string]any) {
	if fields == nil {
		fields = map[string]any{}
	}
	fields["event"] = name
	h.write(fields)
}

func (h *helper) handle(req request) {
	switch req.Cmd {
	case "pair":
		h.pair(req)
	case "send":
		h.send(req)
	case "markRead":
		h.markRead(req)
	case "logout":
		h.logout(req)
	case "avatar":
		h.avatar(req)
	case "download":
		h.download(req)
	case "upload":
		h.upload(req)
	case "sendMedia":
		h.sendMedia(req)
	case "react":
		h.react(req)
	case "revoke":
		h.revoke(req)
	case "rejectCall":
		h.rejectCall(req)
	case "presence":
		h.presence(req)
	case "watch":
		h.watch(req)
	case "typing":
		h.typing(req)
	case "dns":
		h.network(req)
	default:
		h.fail(req.ID, "UNKNOWN_COMMAND")
	}
}

// ---- Session ----

func (h *helper) start(req request) {
	if h.client != nil {
		h.fail(req.ID, "ALREADY_STARTED")
		return
	}
	key, err := hex.DecodeString(req.Key)
	if err != nil || len(key) != 32 || req.DataDir == "" || !filepath.IsAbs(req.DataDir) {
		h.fail(req.ID, "BAD_REQUEST")
		return
	}
	if err := os.MkdirAll(req.DataDir, 0o700); err != nil {
		h.fail(req.ID, "STORE_FAILED")
		return
	}
	useDNS(req.DNS)

	q := url.Values{}
	q.Set("vfs", "adiantum")
	q.Set("hexkey", req.Key)
	q.Add("_pragma", "foreign_keys(1)")
	q.Add("_pragma", "busy_timeout(5000)")
	dsn := "file:" + filepath.ToSlash(filepath.Join(req.DataDir, "session.db")) + "?" + q.Encode()

	store.DeviceProps.Os = proto.String("AstraChat")
	container, err := sqlstore.New(h.ctx, "sqlite3", dsn, waLog.Noop)
	if err != nil {
		h.fail(req.ID, "STORE_FAILED")
		return
	}
	device, err := container.GetFirstDevice(h.ctx)
	if err != nil {
		_ = container.Close()
		h.fail(req.ID, "STORE_FAILED")
		return
	}

	h.container = container
	h.client = whatsmeow.NewClient(device, waLog.Noop)
	h.client.AddEventHandler(h.onEvent)

	paired := device.ID != nil
	if paired {
		// Started without network (the phone woke in a place with none): tried again until it comes. Not while
		// linking: "pair" must hear that there is no network.
		h.client.InitialAutoReconnect = true
		if err := h.client.Connect(); err != nil {
			h.reply(req.ID, map[string]any{"paired": true, "connected": false})
			return
		}
	}
	h.reply(req.ID, map[string]any{"paired": paired, "connected": paired})
}

// network: the phone's network changed (Android). The new DNS servers are used from now on; after a move to another
// network the connection still open over the old one is closed, so it comes back at once over the new one.
func (h *helper) network(req request) {
	useDNS(req.DNS)
	h.reply(req.ID, nil)
	if req.Reconnect && h.client != nil && h.client.Store.ID != nil && h.client.IsConnected() {
		h.client.ResetConnection()
	}
}

func (h *helper) pair(req request) {
	if h.client == nil {
		h.fail(req.ID, "NOT_STARTED")
		return
	}
	if h.client.Store.ID != nil {
		h.fail(req.ID, "ALREADY_PAIRED")
		return
	}
	phone := req.Phone
	if phone != "" && !validPhone(phone) {
		h.fail(req.ID, "BAD_PHONE")
		return
	}
	if h.client.IsConnected() {
		h.client.Disconnect() // a new pairing (another code or a phone number) starts from a fresh connection
	}
	codes, err := h.client.GetQRChannel(h.ctx)
	if err != nil {
		h.fail(req.ID, "PAIR_FAILED")
		return
	}
	if err := h.client.Connect(); err != nil {
		h.fail(req.ID, "NO_NETWORK")
		return
	}
	h.reply(req.ID, nil)

	asked := false
	for item := range codes {
		switch item.Event {
		case "code":
			if phone == "" {
				h.event("qr", map[string]any{"code": item.Code, "timeoutSeconds": int(item.Timeout / time.Second)})
				continue
			}
			// On the phone itself there is nothing to scan: WhatsApp shows a notification and the user types this
			// code in Linked devices > Link with phone number instead. Asked once; the QR codes are not shown.
			if asked {
				continue
			}
			asked = true
			ctx, cancel := context.WithTimeout(h.ctx, 30*time.Second)
			linkCode, err := h.client.PairPhone(ctx, phone, true, whatsmeow.PairClientChrome, "Chrome (Android)")
			cancel()
			if err != nil {
				h.event("pairFailed", map[string]any{"reason": "phone-code-failed"})
				h.client.Disconnect()
				return
			}
			h.event("phoneCode", map[string]any{"code": linkCode})
		case "success":
			h.event("paired", nil)
			return
		default:
			// "timeout", "err-client-outdated", "err-scanned-without-multidevice", "error", ...
			h.event("pairFailed", map[string]any{"reason": item.Event})
			h.client.Disconnect()
			return
		}
	}
}

func (h *helper) logout(req request) {
	if h.client == nil {
		h.fail(req.ID, "NOT_STARTED")
		return
	}
	if h.client.Store.ID == nil {
		h.reply(req.ID, nil)
		return
	}
	ctx, cancel := context.WithTimeout(h.ctx, 20*time.Second)
	defer cancel()
	if err := h.client.Logout(ctx); err != nil {
		// Offline: forget the session here anyway; the phone shows the device until it is removed there.
		_ = h.client.Store.Delete(ctx)
	}
	h.reply(req.ID, nil)
}

// ---- Sending ----

func (h *helper) send(req request) {
	chat, ok := h.chatJID(req.ID, req.Chat)
	if !ok {
		return
	}
	if strings.TrimSpace(req.Text) == "" || len(req.Text) > 65536 {
		h.fail(req.ID, "BAD_REQUEST")
		return
	}
	quoted, ok := h.replyContext(req, chat)
	if !ok {
		return
	}
	msg := &waE2E.Message{Conversation: proto.String(req.Text)}
	if quoted != nil {
		msg = &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: proto.String(req.Text), ContextInfo: quoted}}
	}
	ctx, cancel := context.WithTimeout(h.ctx, 45*time.Second)
	defer cancel()
	resp, err := h.client.SendMessage(ctx, chat, msg)
	if err != nil {
		h.fail(req.ID, sendError(err))
		return
	}
	h.reply(req.ID, map[string]any{"messageId": resp.ID, "time": resp.Timestamp.Unix()})
}

// replyContext: what makes a message WhatsApp's answer to req.ReplyTo; nil for a plain message (no answer, or a
// group message whose writer is not known in this run: the text still goes, without the quote). ok false when the
// request was bad (answered already).
func (h *helper) replyContext(req request, chat types.JID) (*waE2E.ContextInfo, bool) {
	if req.ReplyTo == "" {
		return nil, true
	}
	if len(req.ReplyTo) > 64 || len(req.Quote) > 65536 {
		h.fail(req.ID, "BAD_REQUEST")
		return nil, false
	}
	sender, known := h.senderOf(chat, req.ReplyTo, req.FromMe)
	if !known {
		return nil, true
	}
	return &waE2E.ContextInfo{
		StanzaID:      proto.String(req.ReplyTo),
		Participant:   proto.String(sender.ToNonAD().String()),
		QuotedMessage: &waE2E.Message{Conversation: proto.String(req.Quote)},
	}, true
}

// rememberSender keeps who wrote a message, so an answer or a reaction to it in a group can name them.
func (h *helper) rememberSender(id string, sender types.JID) {
	if id == "" || sender.IsEmpty() {
		return
	}
	h.sendersLock.Lock()
	defer h.sendersLock.Unlock()
	if len(h.senders) >= 20000 {
		h.senders = map[string]string{}
	}
	h.senders[id] = sender.ToNonAD().String()
}

// senderOf: who wrote message id of chat. The owner by their own id (the hidden one in a chat named by one), the
// other person in a one-to-one chat; in a group only a writer seen in this run (known false otherwise).
func (h *helper) senderOf(chat types.JID, id string, fromMe bool) (types.JID, bool) {
	h.sendersLock.Lock()
	raw, found := h.senders[id]
	h.sendersLock.Unlock()
	if found {
		if jid, err := types.ParseJID(raw); err == nil {
			return jid, true
		}
	}
	switch {
	case fromMe && chat.Server == types.HiddenUserServer && !h.client.Store.GetLID().IsEmpty():
		return h.client.Store.GetLID().ToNonAD(), true
	case fromMe:
		own := h.client.Store.GetJID()
		return own.ToNonAD(), !own.IsEmpty()
	case chat.Server != types.GroupServer:
		return chat, true
	default:
		return types.EmptyJID, false
	}
}

// react gives the owner's reaction to a message, or takes it away (emoji "").
func (h *helper) react(req request) {
	chat, ok := h.chatJID(req.ID, req.Chat)
	if !ok {
		return
	}
	if req.Emoji == nil || len(*req.Emoji) > 32 || req.Message == "" || len(req.Message) > 64 {
		h.fail(req.ID, "BAD_REQUEST")
		return
	}
	sender, known := h.senderOf(chat, req.Message, req.FromMe)
	if !known {
		h.fail(req.ID, "UNKNOWN_SENDER")
		return
	}
	ctx, cancel := context.WithTimeout(h.ctx, 45*time.Second)
	defer cancel()
	if _, err := h.client.SendMessage(ctx, chat, h.client.BuildReaction(chat, sender, req.Message, *req.Emoji)); err != nil {
		h.fail(req.ID, sendError(err))
		return
	}
	h.reply(req.ID, nil)
}

// revoke deletes one of the owner's messages for everyone in the chat.
func (h *helper) revoke(req request) {
	chat, ok := h.chatJID(req.ID, req.Chat)
	if !ok {
		return
	}
	if req.Message == "" || len(req.Message) > 64 {
		h.fail(req.ID, "BAD_REQUEST")
		return
	}
	sender, known := h.senderOf(chat, req.Message, true)
	if !known {
		h.fail(req.ID, "UNKNOWN_SENDER")
		return
	}
	ctx, cancel := context.WithTimeout(h.ctx, 45*time.Second)
	defer cancel()
	if _, err := h.client.SendMessage(ctx, chat, h.client.BuildRevoke(chat, sender, req.Message)); err != nil {
		h.fail(req.ID, sendError(err))
		return
	}
	h.reply(req.ID, nil)
}

func sendError(err error) string {
	switch {
	case errors.Is(err, whatsmeow.ErrNotLoggedIn):
		return "NOT_LOGGED_IN"
	case errors.Is(err, whatsmeow.ErrNotConnected), errors.Is(err, context.DeadlineExceeded):
		return "NO_NETWORK"
	default:
		return "SEND_FAILED"
	}
}

func (h *helper) markRead(req request) {
	chat, ok := h.chatJID(req.ID, req.Chat)
	if !ok {
		return
	}
	if len(req.IDs) == 0 || len(req.IDs) > 500 {
		h.fail(req.ID, "BAD_REQUEST")
		return
	}
	sender := types.EmptyJID
	if req.Sender != "" {
		parsed, err := types.ParseJID(req.Sender)
		if err != nil {
			h.fail(req.ID, "BAD_REQUEST")
			return
		}
		sender = parsed
	}
	ids := make([]types.MessageID, len(req.IDs))
	copy(ids, req.IDs)
	ctx, cancel := context.WithTimeout(h.ctx, 20*time.Second)
	defer cancel()
	if err := h.client.MarkRead(ctx, ids, time.Now(), chat, sender); err != nil {
		h.fail(req.ID, sendError(err))
		return
	}
	h.reply(req.ID, nil)
}

// ---- Photos and files ----

// mediaOf describes the photo, film, voice message, file or sticker of a message; nil when it has none. Its "ref" is
// what AstraChat keeps as the attachment's id and gives back to "download": only what fetching and decrypting needs
// (where it lies, its key, hashes, size and type), never the caption or preview, so the same file has the same ref
// whether it came in the history or live.
func mediaOf(m *waE2E.Message) map[string]any {
	m = unwrap(m)
	if m == nil {
		return nil
	}
	var short *waE2E.Message
	var name, mime string
	var size uint64
	var path string
	switch {
	case m.GetImageMessage() != nil:
		x := m.GetImageMessage()
		mime, size, path = x.GetMimetype(), x.GetFileLength(), x.GetDirectPath()
		name = "zdjecie" + extFor(mime, ".jpg")
		short = &waE2E.Message{ImageMessage: &waE2E.ImageMessage{DirectPath: x.DirectPath, MediaKey: x.MediaKey,
			FileSHA256: x.FileSHA256, FileEncSHA256: x.FileEncSHA256, FileLength: x.FileLength, Mimetype: x.Mimetype}}
	case m.GetVideoMessage() != nil:
		x := m.GetVideoMessage()
		mime, size, path = x.GetMimetype(), x.GetFileLength(), x.GetDirectPath()
		name = "film" + extFor(mime, ".mp4")
		short = &waE2E.Message{VideoMessage: &waE2E.VideoMessage{DirectPath: x.DirectPath, MediaKey: x.MediaKey,
			FileSHA256: x.FileSHA256, FileEncSHA256: x.FileEncSHA256, FileLength: x.FileLength, Mimetype: x.Mimetype}}
	case m.GetAudioMessage() != nil:
		x := m.GetAudioMessage()
		mime, size, path = x.GetMimetype(), x.GetFileLength(), x.GetDirectPath()
		name = "nagranie" + extFor(mime, ".ogg")
		short = &waE2E.Message{AudioMessage: &waE2E.AudioMessage{DirectPath: x.DirectPath, MediaKey: x.MediaKey,
			FileSHA256: x.FileSHA256, FileEncSHA256: x.FileEncSHA256, FileLength: x.FileLength, Mimetype: x.Mimetype}}
	case m.GetDocumentMessage() != nil:
		x := m.GetDocumentMessage()
		mime, size, path = x.GetMimetype(), x.GetFileLength(), x.GetDirectPath()
		name = strings.TrimSpace(x.GetFileName())
		if name == "" {
			name = "plik" + extFor(mime, "")
		}
		short = &waE2E.Message{DocumentMessage: &waE2E.DocumentMessage{DirectPath: x.DirectPath, MediaKey: x.MediaKey,
			FileSHA256: x.FileSHA256, FileEncSHA256: x.FileEncSHA256, FileLength: x.FileLength, Mimetype: x.Mimetype}}
	case m.GetStickerMessage() != nil:
		x := m.GetStickerMessage()
		mime, size, path = x.GetMimetype(), x.GetFileLength(), x.GetDirectPath()
		name = "naklejka" + extFor(mime, ".webp")
		short = &waE2E.Message{StickerMessage: &waE2E.StickerMessage{DirectPath: x.DirectPath, MediaKey: x.MediaKey,
			FileSHA256: x.FileSHA256, FileEncSHA256: x.FileEncSHA256, FileLength: x.FileLength, Mimetype: x.Mimetype}}
	default:
		return nil
	}
	if path == "" {
		return nil // no longer on WhatsApp's servers (or not told): nothing to fetch
	}
	ref, err := proto.MarshalOptions{Deterministic: true}.Marshal(short)
	if err != nil || len(ref) > maxRef {
		return nil
	}
	out := map[string]any{"name": name, "mime": mime, "size": size, "ref": base64.RawURLEncoding.EncodeToString(ref)}
	if poster := m.GetVideoMessage().GetJPEGThumbnail(); isPoster(poster) {
		out["posterData"] = base64.StdEncoding.EncodeToString(poster) // the film's first picture, shown before it is fetched
	}
	return out
}

// isPoster: a small JPEG a film's tile can show (WhatsApp's are a few kilobytes; AstraChat keeps at most 64 KiB).
func isPoster(b []byte) bool {
	return len(b) > 3 && len(b) <= 64<<10 && b[0] == 0xFF && b[1] == 0xD8
}

// maxRef: a ref is a few hundred bytes; AstraChat refuses ids much longer.
const maxRef = 1500

// unwrap takes a message out of the envelopes WhatsApp puts some in (disappearing, view once, file with caption).
func unwrap(m *waE2E.Message) *waE2E.Message {
	for i := 0; i < 4 && m != nil; i++ {
		switch {
		case m.GetEphemeralMessage().GetMessage() != nil:
			m = m.GetEphemeralMessage().GetMessage()
		case m.GetViewOnceMessage().GetMessage() != nil:
			m = m.GetViewOnceMessage().GetMessage()
		case m.GetViewOnceMessageV2().GetMessage() != nil:
			m = m.GetViewOnceMessageV2().GetMessage()
		case m.GetDocumentWithCaptionMessage().GetMessage() != nil:
			m = m.GetDocumentWithCaptionMessage().GetMessage()
		default:
			return m
		}
	}
	return m
}

// extFor: the file extension AstraChat knows a type by (it takes the type from the extension, never from the sender).
func extFor(mime, fallback string) string {
	mime = strings.ToLower(strings.TrimSpace(strings.Split(mime, ";")[0]))
	switch mime {
	case "image/jpeg":
		return ".jpg"
	case "image/png":
		return ".png"
	case "image/webp":
		return ".webp"
	case "image/gif":
		return ".gif"
	case "video/mp4":
		return ".mp4"
	case "video/quicktime":
		return ".mov"
	case "audio/ogg":
		return ".ogg"
	case "audio/mpeg":
		return ".mp3"
	case "audio/mp4", "audio/aac":
		return ".m4a"
	case "application/pdf":
		return ".pdf"
	default:
		return fallback
	}
}

func (h *helper) download(req request) {
	if h.client == nil || !h.client.IsLoggedIn() {
		h.fail(req.ID, "NOT_LOGGED_IN")
		return
	}
	raw, err := base64.RawURLEncoding.DecodeString(req.Ref)
	if err != nil || len(raw) == 0 || len(raw) > maxRef {
		h.fail(req.ID, "BAD_REQUEST")
		return
	}
	var m waE2E.Message
	if err := proto.Unmarshal(raw, &m); err != nil {
		h.fail(req.ID, "BAD_REQUEST")
		return
	}
	var file whatsmeow.DownloadableMessage
	var size uint64
	switch {
	case m.ImageMessage != nil:
		file, size = m.ImageMessage, m.ImageMessage.GetFileLength()
	case m.VideoMessage != nil:
		file, size = m.VideoMessage, m.VideoMessage.GetFileLength()
	case m.AudioMessage != nil:
		file, size = m.AudioMessage, m.AudioMessage.GetFileLength()
	case m.DocumentMessage != nil:
		file, size = m.DocumentMessage, m.DocumentMessage.GetFileLength()
	case m.StickerMessage != nil:
		file, size = m.StickerMessage, m.StickerMessage.GetFileLength()
	default:
		h.fail(req.ID, "BAD_REQUEST")
		return
	}
	if size > maxDownload {
		h.fail(req.ID, "TOO_LARGE")
		return
	}
	if data := received.kept(req.Ref); data != nil {
		h.replyPart(req, data)
		return
	}
	ctx, cancel := context.WithTimeout(h.ctx, 8*time.Minute)
	defer cancel()
	if req.Stream {
		client := h.client
		answer, code := streaming.answer(ctx, req.Ref, int64(size), req.Offset, func(ctx context.Context, g *growing) string {
			if len(file.GetFileEncSHA256()) != 32 {
				return "DOWNLOAD_FAILED" // not encrypted: the ordinary way
			}
			return watchSealed(g, file.GetMediaKey(), file.GetFileSHA256(), whatsmeow.GetMediaType(file), func(f whatsmeow.File) error {
				return client.DownloadToFile(ctx, file, f)
			})
		})
		h.answer(req.ID, answer, code)
		return
	}
	data, err := h.client.Download(ctx, file)
	switch {
	case errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith404), errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith410):
		h.fail(req.ID, "GONE") // WhatsApp keeps files only for a while; the phone that sent it may still have it
		return
	case err != nil:
		h.fail(req.ID, sendError(err))
		return
	case len(data) == 0 || len(data) > maxDownload:
		h.fail(req.ID, "TOO_LARGE")
		return
	}
	h.replyPart(req, data)
}

// replyPart answers a "download" with the part of data from the offset asked for (see parts.go).
func (h *helper) replyPart(req request, data []byte) {
	answer, ok := received.answer(req.Ref, data, req.Offset)
	if !ok {
		h.fail(req.ID, "BAD_REQUEST")
		return
	}
	h.reply(req.ID, answer)
}

func (h *helper) answer(id string, answer map[string]any, code string) {
	if code != "" {
		h.fail(id, code)
		return
	}
	h.reply(id, answer)
}

func (h *helper) sendMedia(req request) {
	chat, ok := h.chatJID(req.ID, req.Chat)
	if !ok {
		return
	}
	data := mediaData(req.Data, req.Upload)
	name := strings.TrimSpace(req.Name)
	if data == nil || len(req.Text) > 65536 ||
		name == "" || len(name) > 255 || !validMime(req.Mime) {
		h.fail(req.ID, "BAD_REQUEST")
		return
	}
	quoted, ok := h.replyContext(req, chat)
	if !ok {
		return
	}
	mime := req.Mime
	if mime == "video/quicktime" && movAsMP4(data) {
		// An iPhone film: WhatsApp plays only MP4 in the chat, and it already is one inside (see movAsMP4).
		mime, name = "video/mp4", mp4Name(name)
	}
	var caption *string
	if strings.TrimSpace(req.Text) != "" {
		caption = proto.String(req.Text)
	}
	ctx, cancel := context.WithTimeout(h.ctx, 8*time.Minute) // up to maxMedia on a slow network
	defer cancel()

	var msg *waE2E.Message
	if req.Voice && mime == "audio/ogg" && req.Seconds > 0 && req.Seconds <= 3600 {
		// A voice message ("ptt"): WhatsApp plays it with its own player, only as Ogg/Opus.
		up, err := h.client.Upload(ctx, data, whatsmeow.MediaAudio)
		if err != nil {
			h.fail(req.ID, sendError(err))
			return
		}
		msg = &waE2E.Message{AudioMessage: &waE2E.AudioMessage{URL: proto.String(up.URL), DirectPath: proto.String(up.DirectPath),
			MediaKey: up.MediaKey, FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256, FileLength: proto.Uint64(up.FileLength),
			Mimetype: proto.String("audio/ogg; codecs=opus"), Seconds: proto.Uint32(uint32(req.Seconds)), PTT: proto.Bool(true),
			ContextInfo: quoted}}
		// The bars WhatsApp draws for the message (64, each 0-100); its iPhone app shows it as a voice message only with them.
		if n := len(req.Waveform); n > 0 && n <= 64 {
			wave := make([]byte, n)
			for i, b := range req.Waveform {
				wave[i] = min(b, 100)
			}
			msg.AudioMessage.Waveform = wave
		}
	} else if req.Gif && mime == "video/mp4" {
		// A GIF: WhatsApp keeps GIFs as MP4 videos marked to play on a loop, without sound.
		up, err := h.client.Upload(ctx, data, whatsmeow.MediaVideo)
		if err != nil {
			h.fail(req.ID, sendError(err))
			return
		}
		video := &waE2E.VideoMessage{URL: proto.String(up.URL), DirectPath: proto.String(up.DirectPath), MediaKey: up.MediaKey,
			FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256, FileLength: proto.Uint64(up.FileLength),
			Mimetype: proto.String("video/mp4"), GifPlayback: proto.Bool(true), Caption: caption, ContextInfo: quoted}
		if req.Seconds > 0 && req.Seconds <= 600 {
			video.Seconds = proto.Uint32(uint32(req.Seconds))
		}
		if req.Width > 0 && req.Height > 0 && req.Width <= 10000 && req.Height <= 10000 {
			video.Width, video.Height = proto.Uint32(uint32(req.Width)), proto.Uint32(uint32(req.Height))
		}
		msg = &waE2E.Message{VideoMessage: video}
	} else if film := filmOf(mime, data); film.ok {
		// A film plays in WhatsApp only as a video message; sent as a document it is a file to download. Its tile shows
		// the small first picture carried inside the message.
		up, err := h.client.Upload(ctx, data, whatsmeow.MediaVideo)
		if err != nil {
			h.fail(req.ID, sendError(err))
			return
		}
		video := &waE2E.VideoMessage{URL: proto.String(up.URL), DirectPath: proto.String(up.DirectPath), MediaKey: up.MediaKey,
			FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256, FileLength: proto.Uint64(up.FileLength),
			Mimetype: proto.String(mime), Seconds: proto.Uint32(uint32(film.seconds)),
			Width: proto.Uint32(uint32(film.width)), Height: proto.Uint32(uint32(film.height)),
			StreamingSidecar: up.StreamingSidecar, Caption: caption, ContextInfo: quoted}
		if poster, _, _ := posterJPEG(req.Poster); poster != nil {
			video.JPEGThumbnail = inlinePoster(poster)
		}
		msg = &waE2E.Message{VideoMessage: video}
	} else if mime == "image/jpeg" || mime == "image/png" {
		up, err := h.client.Upload(ctx, data, whatsmeow.MediaImage)
		if err != nil {
			h.fail(req.ID, sendError(err))
			return
		}
		photo := &waE2E.ImageMessage{URL: proto.String(up.URL), DirectPath: proto.String(up.DirectPath), MediaKey: up.MediaKey,
			FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256, FileLength: proto.Uint64(up.FileLength),
			Mimetype: proto.String(mime), Caption: caption, ContextInfo: quoted}
		if cfg, _, err := image.DecodeConfig(bytes.NewReader(data)); err == nil && cfg.Width > 0 && cfg.Height > 0 {
			photo.Width, photo.Height = proto.Uint32(uint32(cfg.Width)), proto.Uint32(uint32(cfg.Height))
		}
		msg = &waE2E.Message{ImageMessage: photo}
	} else {
		up, err := h.client.Upload(ctx, data, whatsmeow.MediaDocument)
		if err != nil {
			h.fail(req.ID, sendError(err))
			return
		}
		msg = &waE2E.Message{DocumentMessage: &waE2E.DocumentMessage{URL: proto.String(up.URL), DirectPath: proto.String(up.DirectPath),
			MediaKey: up.MediaKey, FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256, FileLength: proto.Uint64(up.FileLength),
			Mimetype: proto.String(mime), FileName: proto.String(name), Title: proto.String(name), Caption: caption,
			ContextInfo: quoted}}
	}
	resp, err := h.client.SendMessage(ctx, chat, msg)
	if err != nil {
		h.fail(req.ID, sendError(err))
		return
	}
	h.reply(req.ID, map[string]any{"messageId": resp.ID, "time": resp.Timestamp.Unix()})
}

// validMime: a plain type/subtype as AstraChat names it, nothing that could carry more.
func validMime(mime string) bool {
	if len(mime) < 3 || len(mime) > 100 || strings.Count(mime, "/") != 1 {
		return false
	}
	for _, c := range mime {
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '/' || c == '.' || c == '-' || c == '+') {
			return false
		}
	}
	return true
}

// ---- Profile photos ----

// maxAvatar: the preview WhatsApp serves is a few kilobytes; anything far larger is not what we asked for.
const maxAvatar = 256 * 1024

var errBadAvatar = errors.New("bad avatar")

// avatarClient fetches only from WhatsApp's own servers over HTTPS, redirects included.
var avatarClient = &http.Client{
	Timeout: 20 * time.Second,
	CheckRedirect: func(r *http.Request, via []*http.Request) error {
		if len(via) >= 3 || !isWhatsAppURL(r.URL) {
			return errBadAvatar
		}
		return nil
	},
}

func isWhatsAppURL(u *url.URL) bool {
	host := strings.ToLower(u.Hostname())
	return u.Scheme == "https" && (host == "whatsapp.net" || strings.HasSuffix(host, ".whatsapp.net"))
}

func (h *helper) avatar(req request) {
	chat, ok := h.chatJID(req.ID, req.Chat)
	if !ok {
		return
	}
	if len(req.Known) > 128 {
		h.fail(req.ID, "BAD_REQUEST")
		return
	}
	ctx, cancel := context.WithTimeout(h.ctx, 40*time.Second)
	defer cancel()
	info, err := h.client.GetProfilePictureInfo(ctx, chat, &whatsmeow.GetProfilePictureParams{Preview: true, ExistingID: req.Known})
	switch {
	case errors.Is(err, whatsmeow.ErrProfilePictureNotSet), errors.Is(err, whatsmeow.ErrProfilePictureUnauthorized):
		h.reply(req.ID, map[string]any{"state": "none"})
		return
	case err != nil:
		h.fail(req.ID, sendError(err))
		return
	case info == nil:
		h.reply(req.ID, map[string]any{"state": "unchanged"})
		return
	case info.URL == "":
		h.reply(req.ID, map[string]any{"state": "none"})
		return
	}
	data, err := downloadAvatar(ctx, info.URL)
	if err != nil {
		h.fail(req.ID, "NO_NETWORK")
		return
	}
	h.reply(req.ID, map[string]any{"state": "photo", "id": info.ID, "data": base64.StdEncoding.EncodeToString(data)})
}

func downloadAvatar(ctx context.Context, raw string) ([]byte, error) {
	u, err := url.Parse(raw)
	if err != nil || !isWhatsAppURL(u) {
		return nil, errBadAvatar
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := avatarClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, errBadAvatar
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxAvatar+1))
	if err != nil || len(data) == 0 || len(data) > maxAvatar {
		return nil, errBadAvatar
	}
	return data, nil
}

func (h *helper) chatJID(id, raw string) (types.JID, bool) {
	if h.client == nil || !h.client.IsLoggedIn() {
		h.fail(id, "NOT_LOGGED_IN")
		return types.EmptyJID, false
	}
	jid, err := types.ParseJID(raw)
	if err != nil || jid.User == "" || !isInboxChat(jid) {
		h.fail(id, "BAD_REQUEST")
		return types.EmptyJID, false
	}
	return jid, true
}

// ---- What WhatsApp sends ----

func (h *helper) onEvent(evt any) {
	switch e := evt.(type) {
	case *events.Connected:
		h.event("connected", h.whoAmI())
		go h.emitNames() // names learnt in earlier runs, for chats stored with no name
	case *events.AppStateSyncComplete:
		if e.Name == appstate.WAPatchCriticalUnblockLow { // the address book arrived
			go h.emitNames()
		}
	case *events.Contact:
		if !e.FromFullSync { // a full sync ends with AppStateSyncComplete, which sends all names at once
			h.emitNamesOf(e.JID)
		}
	case *events.PushName:
		h.emitNamesOf(e.JID)
	case *events.Disconnected:
		h.event("disconnected", nil)
	case *events.LoggedOut:
		h.event("loggedOut", map[string]any{"reason": e.Reason.String()})
	case *events.Message:
		h.emitMessage(e)
	case *events.HistorySync:
		h.onHistory(e)
	case *events.Receipt:
		h.onReceipt(e)
	case *events.CallOffer:
		h.onCallOffer(e)
	case *events.CallAccept:
		h.onCallAnswered(e.CallID)
	case *events.CallTerminate:
		h.onCallOver(e.CallID)
	case *events.CallReject:
		h.onCallOver(e.CallID)
	case *events.Presence:
		h.onPresence(e)
	case *events.ChatPresence:
		h.onTyping(e)
	}
}

// ---- Presence (the green dot) ----
//
// WhatsApp tells whether someone is online only to a device that is online itself and asked about that person. So
// the owner shows online only while in AstraChat ("presence" with active), and the dots go when that ends.

func (h *helper) presence(req request) {
	if h.client == nil || !h.client.IsLoggedIn() {
		h.fail(req.ID, "NOT_LOGGED_IN")
		return
	}
	state := types.PresenceUnavailable
	if req.Active {
		state = types.PresenceAvailable
	}
	if err := h.client.SendPresence(h.ctx, state); err != nil {
		h.fail(req.ID, "PRESENCE_FAILED")
		return
	}
	h.reply(req.ID, nil)
}

// watch: asks WhatsApp to tell about these one-to-one chats' people (asked again after each new connection).
func (h *helper) watch(req request) {
	if h.client == nil || !h.client.IsLoggedIn() {
		h.fail(req.ID, "NOT_LOGGED_IN")
		return
	}
	if len(req.IDs) > maxWatched {
		h.fail(req.ID, "BAD_REQUEST")
		return
	}
	for _, chat := range req.IDs {
		jid, err := types.ParseJID(chat)
		if err != nil || jid.User == "" || !isInboxChat(jid) || jid.Server == types.GroupServer {
			continue
		}
		_ = h.client.SubscribePresence(h.ctx, jid) // one refused (privacy) does not stop the others
	}
	h.reply(req.ID, nil)
}

func (h *helper) onPresence(e *events.Presence) {
	from := e.From.ToNonAD()
	if from.User == "" || !isInboxChat(from) || from.Server == types.GroupServer {
		return
	}
	alt := ""
	if a := h.altJID(from); a.User != "" && isInboxChat(a) {
		alt = a.String()
	}
	h.event("presence", map[string]any{"chat": from.String(), "alt": alt, "online": !e.Unavailable})
}

// typing: shows the owner's "typing…" in the chat, or takes it away.
func (h *helper) typing(req request) {
	chat, ok := h.chatJID(req.ID, req.Chat)
	if !ok {
		return
	}
	state := types.ChatPresencePaused
	if req.Typing {
		state = types.ChatPresenceComposing
	}
	ctx, cancel := context.WithTimeout(h.ctx, 10*time.Second)
	defer cancel()
	if err := h.client.SendChatPresence(ctx, chat, state, types.ChatPresenceMediaText); err != nil {
		h.fail(req.ID, sendError(err))
		return
	}
	h.reply(req.ID, nil)
}

// onTyping: someone writes in a chat, or stopped. Recording a voice message is not writing, and the owner writing on
// another device is no news.
func (h *helper) onTyping(e *events.ChatPresence) {
	chat := e.Chat.ToNonAD()
	if e.IsFromMe || chat.User == "" || !isInboxChat(chat) {
		return
	}
	alt := ""
	if chat.Server != types.GroupServer {
		if a := h.altJID(chat); a.User != "" && isInboxChat(a) {
			alt = a.String()
		}
	}
	h.event("typing", map[string]any{"chat": chat.String(), "alt": alt, "typing": isWriting(e)})
}

func isWriting(e *events.ChatPresence) bool {
	return e.State == types.ChatPresenceComposing && e.Media == types.ChatPresenceMediaText
}

// ---- Calls ----
//
// AstraChat cannot carry a call's sound: it only shows who calls and leads to WhatsApp's own app, or declines.

func (h *helper) onCallOffer(e *events.CallOffer) {
	if e.CallID == "" || len(e.CallID) > 64 || !e.GroupJID.IsEmpty() {
		return // group calls are not shown
	}
	creator := e.CallCreator.ToNonAD()
	if creator.User == "" || !isInboxChat(creator) {
		return
	}
	alt := ""
	if a := e.CallCreatorAlt.ToNonAD(); a.User != "" && isInboxChat(a) {
		alt = a.String()
	}
	video := false
	if e.Data != nil {
		_, video = e.Data.GetOptionalChildByTag("video")
	}
	call := ringingCall{from: e.From, chat: creator.String(), alt: alt, video: video}
	h.callsLock.Lock()
	if _, known := h.calls[e.CallID]; known {
		h.callsLock.Unlock()
		return
	}
	if len(h.calls) >= maxRingingCalls {
		clear(h.calls)
	}
	h.calls[e.CallID] = call
	h.callsLock.Unlock()
	name := h.chatName(creator)
	if name == "" && alt != "" {
		if a, err := types.ParseJID(alt); err == nil {
			name = h.chatName(a)
		}
	}
	h.emitCall(e.CallID, call, name, "ringing")
}

// onCallAnswered: the owner answered on another device; the call is not missed when it ends.
func (h *helper) onCallAnswered(id string) {
	h.callsLock.Lock()
	defer h.callsLock.Unlock()
	if call, ok := h.calls[id]; ok {
		call.accepted = true
		h.calls[id] = call
	}
}

// onCallOver: the call ended. Not answered anywhere: missed (also when the owner declined it; the notification only
// needs to go then).
func (h *helper) onCallOver(id string) {
	h.callsLock.Lock()
	call, ok := h.calls[id]
	delete(h.calls, id)
	h.callsLock.Unlock()
	if !ok {
		return
	}
	state := "missed"
	if call.accepted {
		state = "ended"
	}
	h.emitCall(id, call, "", state)
}

func (h *helper) emitCall(id string, call ringingCall, name, state string) {
	h.event("call", map[string]any{
		"callId": id,
		"chat":   call.chat,
		"alt":    call.alt,
		"name":   name,
		"video":  call.video,
		"state":  state,
	})
}

func (h *helper) rejectCall(req request) {
	if h.client == nil || !h.client.IsLoggedIn() {
		h.fail(req.ID, "NOT_LOGGED_IN")
		return
	}
	h.callsLock.Lock()
	call, ok := h.calls[req.Message]
	if ok {
		call.accepted = true // declined here: "ended", not "missed"
		h.calls[req.Message] = call
	}
	h.callsLock.Unlock()
	if !ok {
		h.fail(req.ID, "UNKNOWN_CALL") // only a call that rings now, and only one WhatsApp told about
		return
	}
	ctx, cancel := context.WithTimeout(h.ctx, 20*time.Second)
	defer cancel()
	if err := h.client.RejectCall(ctx, call.from, req.Message); err != nil {
		h.fail(req.ID, sendError(err))
		return
	}
	h.reply(req.ID, nil)
	h.onCallOver(req.Message) // WhatsApp does not echo the owner's own decline
}

func (h *helper) emitNamesOf(jid types.JID) {
	if entries := h.namesOf(jid); len(entries) > 0 {
		h.event("names", map[string]any{"names": entries})
	}
}

// historyMessages is how many of the newest messages of a conversation the history brings to AstraChat.
const historyMessages = 40

func isInboxChat(chat types.JID) bool {
	return chat.Server == types.DefaultUserServer || chat.Server == types.GroupServer || chat.Server == types.HiddenUserServer
}

// onHistory turns each conversation of a history batch into one "chat" event carrying its newest messages, so
// AstraChat stores a conversation in one go.
func (h *helper) onHistory(e *events.HistorySync) {
	for _, conv := range e.Data.GetConversations() {
		chat, err := types.ParseJID(conv.GetID())
		if err != nil || !isInboxChat(chat) {
			continue // status broadcasts, newsletters: not conversations of the inbox
		}
		name := conv.GetName()
		if name == "" {
			name = conv.GetDisplayName()
		}
		if name == "" {
			name = h.chatName(chat)
		}
		phone := h.phoneOf(chat)
		if pn, err := types.ParseJID(conv.GetPnJID()); err == nil && pn.Server == types.DefaultUserServer && chat.Server == types.HiddenUserServer {
			if name == "" {
				name = h.storedName(pn.ToNonAD())
			}
			if phone == "" && validPhone(pn.User) {
				phone = pn.User
			}
		}
		messages := []map[string]any{}
		for _, hm := range conv.GetMessages() { // newest first
			if len(messages) >= historyMessages {
				break
			}
			parsed, err := h.client.ParseWebMessage(chat, hm.GetMessage())
			if err != nil {
				continue
			}
			if m := h.messageFields(parsed); m != nil {
				if parsed.Info.IsFromMe {
					if state := historyState(hm.GetMessage().GetStatus()); state != "" {
						m["state"] = state
					}
				}
				messages = append(messages, m)
			}
		}
		h.event("chat", map[string]any{
			"chat":     chat.String(),
			"name":     name,
			"phone":    phone,
			"isGroup":  chat.Server == types.GroupServer,
			"unread":   conv.GetUnreadCount(),
			"pinned":   conv.GetPinned() > 0,
			"time":     int64(conv.GetConversationTimestamp()),
			"messages": messages,
		})
	}
}

// historyState: how far one of the owner's messages from the history got ("" when only sent).
func historyState(status waWeb.WebMessageInfo_Status) string {
	switch status {
	case waWeb.WebMessageInfo_DELIVERY_ACK:
		return "delivered"
	case waWeb.WebMessageInfo_READ, waWeb.WebMessageInfo_PLAYED:
		return "read"
	default:
		return ""
	}
}

// onReceipt: the other side got (or read, or played) some of the owner's messages. Receipts of the owner's own
// devices (read-self, sender) and of messages from others are not passed on.
func (h *helper) onReceipt(e *events.Receipt) {
	state := ""
	switch e.Type {
	case types.ReceiptTypeDelivered:
		state = "delivered"
	case types.ReceiptTypeRead, types.ReceiptTypePlayed:
		state = "read"
	default:
		return
	}
	if e.IsFromMe || !isInboxChat(e.Chat) || len(e.MessageIDs) == 0 {
		return
	}
	ids := make([]string, 0, len(e.MessageIDs))
	for _, id := range e.MessageIDs {
		if id != "" && len(id) <= 64 && len(ids) < 200 {
			ids = append(ids, id)
		}
	}
	h.event("receipt", map[string]any{"chat": e.Chat.String(), "isGroup": e.IsGroup, "ids": ids, "state": state})
}

// emitMessage sends a message that arrives now (from someone, or written by the owner on another device).
func (h *helper) emitMessage(e *events.Message) {
	if r := unwrap(e.Message).GetReactionMessage(); r != nil {
		h.emitReaction(e, r)
		return
	}
	m := h.messageFields(e)
	if m == nil {
		return
	}
	m["chatName"] = h.chatName(e.Info.Chat)
	m["phone"] = h.phoneOf(e.Info.Chat)
	m["isGroup"] = e.Info.IsGroup
	h.event("message", m)
}

// emitReaction: someone (or the owner on another device) gave a reaction to a message, or took it away.
func (h *helper) emitReaction(e *events.Message, r *waE2E.ReactionMessage) {
	chat := e.Info.Chat
	id := r.GetKey().GetID()
	if !isInboxChat(chat) || id == "" || len(r.GetText()) > 32 {
		return
	}
	h.event("reaction", map[string]any{
		"chat":      chat.String(),
		"isGroup":   e.Info.IsGroup,
		"messageId": id,
		"actor":     e.Info.Sender.ToNonAD().String(),
		"fromMe":    e.Info.IsFromMe,
		"emoji":     r.GetText(),
	})
}

// contextOf: the answer details of a message (which message it answers), nil when it has none.
func contextOf(m *waE2E.Message) *waE2E.ContextInfo {
	m = unwrap(m)
	switch {
	case m == nil:
		return nil
	case m.GetExtendedTextMessage() != nil:
		return m.GetExtendedTextMessage().GetContextInfo()
	case m.GetImageMessage() != nil:
		return m.GetImageMessage().GetContextInfo()
	case m.GetVideoMessage() != nil:
		return m.GetVideoMessage().GetContextInfo()
	case m.GetAudioMessage() != nil:
		return m.GetAudioMessage().GetContextInfo()
	case m.GetDocumentMessage() != nil:
		return m.GetDocumentMessage().GetContextInfo()
	case m.GetStickerMessage() != nil:
		return m.GetStickerMessage().GetContextInfo()
	default:
		return nil
	}
}

// messageFields describes a message for AstraChat; nil for what is not shown (reactions, protocol messages, edits).
func (h *helper) messageFields(e *events.Message) map[string]any {
	chat := e.Info.Chat
	if !isInboxChat(chat) {
		return nil
	}
	text, kind := content(e.Message)
	if kind == "" {
		return nil
	}
	senderName := e.Info.PushName
	if senderName == "" && !e.Info.IsFromMe {
		senderName = h.contactName(e.Info.Sender)
	}
	fields := map[string]any{
		"chat":       chat.String(),
		"messageId":  e.Info.ID,
		"sender":     e.Info.Sender.ToNonAD().String(),
		"senderName": senderName,
		"fromMe":     e.Info.IsFromMe,
		"time":       e.Info.Timestamp.Unix(),
		"text":       text,
		"kind":       kind,
	}
	if media := mediaOf(e.Message); media != nil {
		fields["media"] = media
	}
	if replyTo := contextOf(e.Message).GetStanzaID(); replyTo != "" && len(replyTo) <= 64 {
		fields["replyTo"] = replyTo
	}
	h.rememberSender(e.Info.ID, e.Info.Sender)
	return fields
}

// content gives the text and kind of a message; kind "" for what is not shown (reactions, protocol messages).
func content(m *waE2E.Message) (string, string) {
	m = unwrap(m)
	if m == nil {
		return "", ""
	}
	switch {
	case m.GetConversation() != "":
		return m.GetConversation(), "text"
	case m.GetExtendedTextMessage() != nil:
		return m.GetExtendedTextMessage().GetText(), "text"
	case m.GetImageMessage() != nil:
		return m.GetImageMessage().GetCaption(), "image"
	case m.GetVideoMessage() != nil:
		return m.GetVideoMessage().GetCaption(), "video"
	case m.GetAudioMessage() != nil:
		return "", "audio"
	case m.GetDocumentMessage() != nil:
		return m.GetDocumentMessage().GetCaption(), "file" // the name comes with "media"
	case m.GetStickerMessage() != nil:
		return "", "sticker"
	case m.GetContactMessage() != nil:
		return m.GetContactMessage().GetDisplayName(), "contact"
	case m.GetLocationMessage() != nil:
		return m.GetLocationMessage().GetName(), "location"
	default:
		return "", ""
	}
}

// contactName: the name of a person as the owner's phone shows it. WhatsApp now names many chats by a hidden id
// (LID, "...@lid") instead of the number, while the address book is kept by number, so both are looked up.
func (h *helper) contactName(jid types.JID) string {
	jid = jid.ToNonAD()
	if n := h.storedName(jid); n != "" {
		return n
	}
	if other := h.altJID(jid); !other.IsEmpty() {
		return h.storedName(other)
	}
	return ""
}

func (h *helper) storedName(jid types.JID) string {
	info, err := h.client.Store.Contacts.GetContact(h.ctx, jid)
	if err != nil || !info.Found {
		return ""
	}
	for _, n := range []string{info.FullName, info.FirstName, info.PushName, info.BusinessName} {
		if n = strings.TrimSpace(n); n != "" {
			return n
		}
	}
	return ""
}

// altJID: the number for a hidden id, or the hidden id for a number; empty when WhatsApp has not told it.
func (h *helper) altJID(jid types.JID) types.JID {
	var other types.JID
	var err error
	switch jid.Server {
	case types.HiddenUserServer:
		other, err = h.client.Store.LIDs.GetPNForLID(h.ctx, jid)
	case types.DefaultUserServer:
		other, err = h.client.Store.LIDs.GetLIDForPN(h.ctx, jid)
	default:
		return types.EmptyJID
	}
	if err != nil {
		return types.EmptyJID
	}
	return other.ToNonAD()
}

// phoneOf: the number of a chat named by a hidden id, so AstraChat can show it when the person has no name.
func (h *helper) phoneOf(chat types.JID) string {
	if chat.Server != types.HiddenUserServer {
		return ""
	}
	if pn := h.altJID(chat); pn.Server == types.DefaultUserServer && validPhone(pn.User) {
		return pn.User
	}
	return ""
}

// emitNames sends the names of all contacts WhatsApp has told (address book and the names people set for
// themselves), under the number and the hidden id. History comes before the address book, so chats stored by then
// are named here. AstraChat renames only conversations it has; it creates none from this.
func (h *helper) emitNames() {
	if h.client == nil || !h.client.IsLoggedIn() {
		return
	}
	contacts, err := h.client.Store.Contacts.GetAllContacts(h.ctx)
	if err != nil {
		return
	}
	batch := make([]map[string]string, 0, 200)
	flush := func() {
		if len(batch) > 0 {
			h.event("names", map[string]any{"names": batch})
			batch = make([]map[string]string, 0, 200)
		}
	}
	for jid := range contacts {
		if jid.Server != types.DefaultUserServer && jid.Server != types.HiddenUserServer {
			continue
		}
		for _, entry := range h.namesOf(jid) {
			batch = append(batch, entry)
			if len(batch) >= 200 {
				flush()
			}
		}
	}
	flush()
}

// namesOf: the name of one person, under both ids WhatsApp may name their chat by.
func (h *helper) namesOf(jid types.JID) []map[string]string {
	jid = jid.ToNonAD()
	name := h.contactName(jid)
	if name == "" {
		return nil
	}
	entries := []map[string]string{{"chat": jid.String(), "name": name}}
	if other := h.altJID(jid); !other.IsEmpty() {
		entries = append(entries, map[string]string{"chat": other.String(), "name": name})
	}
	return entries
}

func (h *helper) chatName(chat types.JID) string {
	if chat.Server != types.GroupServer {
		return h.contactName(chat)
	}
	if v, ok := h.names.Load(chat); ok {
		return v.(string)
	}
	ctx, cancel := context.WithTimeout(h.ctx, 15*time.Second)
	defer cancel()
	info, err := h.client.GetGroupInfo(ctx, chat)
	if err != nil {
		return ""
	}
	h.names.Store(chat, info.Name)
	return info.Name
}

// validPhone: the number with its country code, digits only (48123456789), as WhatsApp's link code needs it.
func validPhone(phone string) bool {
	if len(phone) < 8 || len(phone) > 15 || phone[0] == '0' {
		return false
	}
	for _, c := range phone {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

// whoAmI: the linked account's number and name, so AstraChat can tell several WhatsApp accounts apart on its screen.
// They go only to AstraChat over stdout, never to a log.
func (h *helper) whoAmI() map[string]any {
	if h.client == nil || h.client.Store == nil || h.client.Store.ID == nil {
		return nil
	}
	return map[string]any{"phone": h.client.Store.ID.User, "name": h.client.Store.PushName}
}

// upload: one part of a file to send (see parts.go).
func (h *helper) upload(req request) {
	part, err := base64.StdEncoding.DecodeString(req.Data)
	if err != nil || !sending.add(req.Upload, req.Size, req.Offset, part) {
		h.fail(req.ID, "BAD_REQUEST")
		return
	}
	h.reply(req.ID, nil)
}
