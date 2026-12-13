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
//
// Answers:   {"id":"1","ok":true,...} or {"id":"1","ok":false,"error":"CODE"}
// Events:    {"event":"qr","code":"..."} {"event":"paired"} {"event":"pairFailed","reason":"..."}
//
//	{"event":"connected","phone":"48600100200","name":"..."} {"event":"disconnected"} {"event":"loggedOut"}
//	{"event":"chat","chat":"<jid>","name":"...","unread":2,"messages":[...]}   (history: a conversation, newest first)
//	{"event":"message","chat":"<jid>","messageId":"...","fromMe":false,"text":"...","kind":"text",...}   (arrives now)
//	{"event":"names","names":[{"chat":"<jid>","name":"..."}]}   (contact names, once WhatsApp has told them)
//	"chat" and "message" carry "phone" (digits) for a chat named by a hidden id (@lid) whose number is known.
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
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	_ "github.com/ncruces/go-sqlite3/driver"
	_ "github.com/ncruces/go-sqlite3/vfs/adiantum"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

const maxLine = 1 << 20 // one request; a text message is far below this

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
}

type helper struct {
	out       *json.Encoder
	outLock   sync.Mutex
	ctx       context.Context
	container *sqlstore.Container
	client    *whatsmeow.Client
	names     sync.Map // group JID -> name, so a group is asked for once
}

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
	h := &helper{out: json.NewEncoder(os.Stdout), ctx: ctx}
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
		if err := h.client.Connect(); err != nil {
			h.reply(req.ID, map[string]any{"paired": true, "connected": false})
			return
		}
	}
	h.reply(req.ID, map[string]any{"paired": paired, "connected": paired})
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
	ctx, cancel := context.WithTimeout(h.ctx, 45*time.Second)
	defer cancel()
	resp, err := h.client.SendMessage(ctx, chat, &waE2E.Message{Conversation: proto.String(req.Text)})
	if err != nil {
		h.fail(req.ID, sendError(err))
		return
	}
	h.reply(req.ID, map[string]any{"messageId": resp.ID, "time": resp.Timestamp.Unix()})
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
	}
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

// emitMessage sends a message that arrives now (from someone, or written by the owner on another device).
func (h *helper) emitMessage(e *events.Message) {
	m := h.messageFields(e)
	if m == nil {
		return
	}
	m["chatName"] = h.chatName(e.Info.Chat)
	m["phone"] = h.phoneOf(e.Info.Chat)
	m["isGroup"] = e.Info.IsGroup
	h.event("message", m)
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
	return map[string]any{
		"chat":       chat.String(),
		"messageId":  e.Info.ID,
		"sender":     e.Info.Sender.ToNonAD().String(),
		"senderName": senderName,
		"fromMe":     e.Info.IsFromMe,
		"time":       e.Info.Timestamp.Unix(),
		"text":       text,
		"kind":       kind,
	}
}

// content gives the text and kind of a message; kind "" for what is not shown (reactions, protocol messages).
func content(m *waE2E.Message) (string, string) {
	if m == nil {
		return "", ""
	}
	if inner := m.GetEphemeralMessage().GetMessage(); inner != nil {
		return content(inner)
	}
	if inner := m.GetViewOnceMessage().GetMessage(); inner != nil {
		return content(inner)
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
		return m.GetDocumentMessage().GetFileName(), "file"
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

// ---- Android ----

// useDNS points name lookups at the servers AstraChat read from the phone's network. Android has no
// /etc/resolv.conf, so without this Go asks 127.0.0.1:53, where nothing answers. Only IP addresses are taken;
// on Windows the list is empty and the system resolver stays.
func useDNS(servers []string) {
	var addrs []string
	for _, s := range servers {
		if ip := net.ParseIP(strings.TrimSpace(s)); ip != nil && !ip.IsUnspecified() && len(addrs) < 4 {
			addrs = append(addrs, net.JoinHostPort(ip.String(), "53"))
		}
	}
	if len(addrs) == 0 {
		return
	}
	var next uint32
	net.DefaultResolver = &net.Resolver{
		PreferGo: true,
		Dial: func(ctx context.Context, network, _ string) (net.Conn, error) {
			var d net.Dialer
			var last error
			for range addrs {
				addr := addrs[atomic.AddUint32(&next, 1)%uint32(len(addrs))]
				conn, err := d.DialContext(ctx, network, addr)
				if err == nil {
					return conn, nil
				}
				last = err
			}
			return nil, last
		},
	}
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