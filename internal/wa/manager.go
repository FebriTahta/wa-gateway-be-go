// Package wa wraps a single whatsmeow client and exposes its state to the HTTP layer.
package wa

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/skip2/go-qrcode"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

type Status string

const (
	StatusDisconnected Status = "disconnected" // not paired, or pairing timed out
	StatusConnecting   Status = "connecting"
	StatusQR           Status = "qr"        // waiting for the QR code to be scanned
	StatusConnected    Status = "connected" // logged in and online
)

const maxMessages = 500

var ErrNotConnected = errors.New("whatsapp belum terhubung")

type State struct {
	Status   Status `json:"status"`
	JID      string `json:"jid,omitempty"`
	PushName string `json:"pushName,omitempty"`
	QR       string `json:"qr,omitempty"` // PNG data URL
	QRExpiry int64  `json:"qrExpiry,omitempty"`
	Error    string `json:"error,omitempty"`
}

type Message struct {
	ID        string    `json:"id"`
	Chat      string    `json:"chat"`
	ChatName  string    `json:"chatName,omitempty"` // group subject, for group chats
	Sender    string    `json:"sender"`
	PushName  string    `json:"pushName,omitempty"`
	Text      string    `json:"text"`
	Type      string    `json:"type"`
	FromMe    bool      `json:"fromMe"`
	IsGroup   bool      `json:"isGroup"`
	Timestamp time.Time `json:"timestamp"`
}

// Event is pushed to SSE subscribers.
type Event struct {
	Type string `json:"type"` // "state" | "message"
	Data any    `json:"data"`
}

type Manager struct {
	container *sqlstore.Container
	log       waLog.Logger

	mu       sync.RWMutex
	client   *whatsmeow.Client
	state    State
	messages []Message
	cancelQR context.CancelFunc
	qrReady  chan struct{} // closed when the current login emits its first QR code

	subMu sync.Mutex
	subs  map[chan Event]struct{}

	groupNames sync.Map // group JID string -> subject

	bcMu       sync.Mutex
	broadcasts []*broadcastJob // newest last
}

func NewManager(ctx context.Context, dbPath string, log waLog.Logger) (*Manager, error) {
	dsn := fmt.Sprintf("file:%s?_foreign_keys=on&_journal_mode=WAL&_busy_timeout=5000", dbPath)
	container, err := sqlstore.New(ctx, "sqlite3", dsn, log.Sub("DB"))
	if err != nil {
		return nil, fmt.Errorf("open store: %w", err)
	}
	m := &Manager{
		container: container,
		log:       log,
		state:     State{Status: StatusDisconnected},
		subs:      make(map[chan Event]struct{}),
	}
	device, err := container.GetFirstDevice(ctx)
	if err != nil {
		return nil, fmt.Errorf("get device: %w", err)
	}
	m.setClient(device)
	return m, nil
}

func (m *Manager) setClient(device *store.Device) {
	cli := whatsmeow.NewClient(device, m.log.Sub("Client"))
	cli.AddEventHandler(m.handleEvent)
	m.mu.Lock()
	m.client = cli
	m.mu.Unlock()
}

// Start reconnects an existing session. Without a stored session it stays disconnected
// until Login is called.
func (m *Manager) Start() error {
	cli := m.getClient()
	if cli.Store.ID == nil {
		return nil
	}
	m.setState(func(s *State) { s.Status = StatusConnecting })
	return cli.Connect()
}

// Login starts QR pairing. QR codes are pushed through the state as they rotate.
func (m *Manager) Login() error {
	cli := m.getClient()
	if cli.Store.ID != nil {
		return errors.New("sudah login")
	}

	m.mu.Lock()
	if m.cancelQR != nil {
		m.cancelQR()
	}
	ctx, cancel := context.WithCancel(context.Background())
	m.cancelQR = cancel
	qrReady := make(chan struct{})
	m.qrReady = qrReady
	m.mu.Unlock()
	var qrOnce sync.Once

	if cli.IsConnected() {
		cli.Disconnect()
	}
	qrChan, err := cli.GetQRChannel(ctx)
	if err != nil {
		cancel()
		return err
	}
	if err := cli.Connect(); err != nil {
		cancel()
		return err
	}
	m.setState(func(s *State) { *s = State{Status: StatusConnecting} })

	go func() {
		for item := range qrChan {
			switch item.Event {
			case whatsmeow.QRChannelEventCode:
				png, err := qrcode.Encode(item.Code, qrcode.Medium, 320)
				if err != nil {
					m.log.Errorf("encode qr: %v", err)
					continue
				}
				dataURL := "data:image/png;base64," + base64.StdEncoding.EncodeToString(png)
				expiry := time.Now().Add(item.Timeout).UnixMilli()
				m.setState(func(s *State) {
					*s = State{Status: StatusQR, QR: dataURL, QRExpiry: expiry}
				})
				qrOnce.Do(func() { close(qrReady) })
			case "success":
				// events.PairSuccess / events.Connected update the state.
			case "timeout":
				cli.Disconnect()
				m.setState(func(s *State) {
					*s = State{Status: StatusDisconnected, Error: "QR kedaluwarsa, silakan generate ulang"}
				})
			case whatsmeow.QRChannelEventError:
				cli.Disconnect()
				m.setState(func(s *State) {
					*s = State{Status: StatusDisconnected, Error: fmt.Sprintf("pairing gagal: %v", item.Error)}
				})
			default:
				m.log.Infof("qr channel event: %s", item.Event)
			}
		}
	}()
	return nil
}

// PairPhone links the device with an 8-character code instead of a QR scan.
func (m *Manager) PairPhone(phone string) (string, error) {
	cli := m.getClient()
	if cli.Store.ID != nil {
		return "", errors.New("sudah login")
	}
	phone = normalizePhone(phone)
	if phone == "" {
		return "", errors.New("nomor telepon tidak valid")
	}
	// Pair codes require an open connection with a pending QR login.
	m.mu.RLock()
	qrReady := m.qrReady
	m.mu.RUnlock()
	if !cli.IsConnected() || qrReady == nil {
		if err := m.Login(); err != nil {
			return "", err
		}
		m.mu.RLock()
		qrReady = m.qrReady
		m.mu.RUnlock()
	}
	// The login handshake isn't finished until the first QR code arrives; requesting a
	// pair code before that makes WhatsApp drop the websocket ("websocket disconnected
	// before info query returned response").
	select {
	case <-qrReady:
	case <-time.After(20 * time.Second):
		return "", errors.New("timeout menunggu koneksi ke WhatsApp, coba lagi")
	}
	return cli.PairPhone(context.Background(), phone, true, whatsmeow.PairClientChrome, "Chrome (Mac OS)")
}

func (m *Manager) Logout(ctx context.Context) error {
	cli := m.getClient()
	if cli.Store.ID == nil {
		return errors.New("belum login")
	}
	if err := cli.Logout(ctx); err != nil {
		return err
	}
	// events.LoggedOut is only emitted when the logout comes from the phone.
	m.onLoggedOut("")
	return nil
}

func (m *Manager) SendText(ctx context.Context, to, text string) (Message, error) {
	return m.sendText(ctx, to, text, true)
}

// sendText sends a text message. With record=false the message is not added to the
// message feed (used by broadcasts, so they don't flood the inbox with rooms).
func (m *Manager) sendText(ctx context.Context, to, text string, record bool) (Message, error) {
	cli := m.getClient()
	if !cli.IsLoggedIn() {
		return Message{}, ErrNotConnected
	}
	jid, err := m.resolveJID(ctx, cli, to)
	if err != nil {
		return Message{}, err
	}
	resp, err := cli.SendMessage(ctx, jid, &waE2E.Message{Conversation: proto.String(text)})
	if err != nil {
		return Message{}, fmt.Errorf("kirim pesan: %w", err)
	}
	msg := Message{
		ID:        resp.ID,
		Chat:      jid.String(),
		ChatName:  m.groupName(ctx, jid),
		Sender:    cli.Store.ID.ToNonAD().String(),
		Text:      text,
		Type:      "text",
		FromMe:    true,
		IsGroup:   jid.Server == types.GroupServer,
		Timestamp: resp.Timestamp,
	}
	if record {
		m.addMessage(msg)
	}
	return msg, nil
}

func (m *Manager) resolveJID(ctx context.Context, cli *whatsmeow.Client, to string) (types.JID, error) {
	to = strings.TrimSpace(to)
	if strings.Contains(to, "@") {
		return types.ParseJID(to)
	}
	phone := normalizePhone(to)
	if phone == "" {
		return types.JID{}, errors.New("nomor tujuan tidak valid")
	}
	res, err := cli.IsOnWhatsApp(ctx, []string{"+" + phone})
	if err != nil {
		return types.JID{}, fmt.Errorf("cek nomor: %w", err)
	}
	if len(res) == 0 || !res[0].IsIn {
		return types.JID{}, fmt.Errorf("nomor %s tidak terdaftar di WhatsApp", phone)
	}
	return res[0].JID, nil
}

func (m *Manager) State() State {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.state
}

// Messages returns buffered messages with a timestamp at or after since (zero = all).
func (m *Manager) Messages(since time.Time) []Message {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]Message, 0, len(m.messages))
	for _, msg := range m.messages {
		if !msg.Timestamp.Before(since) {
			out = append(out, msg)
		}
	}
	return out
}

func (m *Manager) Subscribe() chan Event {
	ch := make(chan Event, 32)
	m.subMu.Lock()
	m.subs[ch] = struct{}{}
	m.subMu.Unlock()
	return ch
}

func (m *Manager) Unsubscribe(ch chan Event) {
	m.subMu.Lock()
	delete(m.subs, ch)
	m.subMu.Unlock()
	close(ch)
}

func (m *Manager) Close() {
	m.getClient().Disconnect()
	_ = m.container.Close()
}

func (m *Manager) getClient() *whatsmeow.Client {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.client
}

// setState runs fn while holding m.mu, so fn must not call methods that lock m.mu
// (getClient, State, ...): sync.RWMutex is not reentrant and that would deadlock.
func (m *Manager) setState(fn func(*State)) {
	m.mu.Lock()
	fn(&m.state)
	s := m.state
	m.mu.Unlock()
	m.broadcast(Event{Type: "state", Data: s})
}

func (m *Manager) addMessage(msg Message) {
	m.mu.Lock()
	m.messages = append(m.messages, msg)
	if len(m.messages) > maxMessages {
		m.messages = m.messages[len(m.messages)-maxMessages:]
	}
	m.mu.Unlock()
	m.broadcast(Event{Type: "message", Data: msg})
}

func (m *Manager) broadcast(ev Event) {
	m.subMu.Lock()
	defer m.subMu.Unlock()
	for ch := range m.subs {
		select {
		case ch <- ev:
		default: // slow subscriber, drop
		}
	}
}

func (m *Manager) handleEvent(evt any) {
	switch e := evt.(type) {
	case *events.Connected, *events.PairSuccess:
		cli := m.getClient()
		if cli.Store.ID == nil {
			return
		}
		m.setState(func(s *State) {
			*s = State{Status: StatusConnected, JID: cli.Store.ID.ToNonAD().String(), PushName: cli.Store.PushName}
		})
	case *events.PushNameSetting:
		name := m.getClient().Store.PushName
		m.setState(func(s *State) { s.PushName = name })
	case *events.Disconnected:
		if m.State().Status == StatusConnected {
			m.setState(func(s *State) { s.Status = StatusConnecting })
		}
	case *events.LoggedOut:
		m.log.Infof("logged out: %s", e.Reason.String())
		m.onLoggedOut("Sesi WhatsApp dikeluarkan dari perangkat lain. Silakan scan QR ulang.")
	case *events.StreamReplaced:
		m.setState(func(s *State) {
			*s = State{Status: StatusDisconnected, Error: "sesi diambil alih oleh koneksi lain"}
		})
	case *events.GroupInfo:
		if e.Name != nil {
			m.groupNames.Store(e.JID.String(), e.Name.Name)
		}
	case *events.Message:
		if isSystemMessage(e) {
			return
		}
		m.addMessage(m.convertMessage(e))
	}
}

func (m *Manager) onLoggedOut(reason string) {
	// Start over with a fresh, unpaired device. Don't reload from the database:
	// whatsmeow dispatches events.LoggedOut before it deletes the device row, so
	// GetFirstDevice could still return the logged-out session and Login would then
	// refuse with "sudah login".
	m.setClient(m.container.NewDevice())
	m.setState(func(s *State) { *s = State{Status: StatusDisconnected, Error: reason} })
}

// isSystemMessage reports whether e is an internal message (encryption key sharing,
// history/app-state sync, etc.) that whatsmeow dispatches but users never see as a chat.
func isSystemMessage(e *events.Message) bool {
	msg := e.Message
	if e.Info.Category == "peer" || msg == nil || msg.GetProtocolMessage() != nil {
		return true
	}
	_, typ := extractText(msg)
	return typ == "other" && msg.GetSenderKeyDistributionMessage() != nil
}

func (m *Manager) convertMessage(e *events.Message) Message {
	text, typ := extractText(e.Message)
	chatAlt := e.Info.RecipientAlt
	if !e.Info.IsFromMe {
		chatAlt = e.Info.SenderAlt
	}
	return Message{
		ID:        e.Info.ID,
		Chat:      m.toPhoneJID(e.Info.Chat, chatAlt).String(),
		ChatName:  m.groupName(context.Background(), e.Info.Chat),
		Sender:    m.toPhoneJID(e.Info.Sender.ToNonAD(), e.Info.SenderAlt).String(),
		PushName:  e.Info.PushName,
		Text:      text,
		Type:      typ,
		FromMe:    e.Info.IsFromMe,
		IsGroup:   e.Info.IsGroup,
		Timestamp: e.Info.Timestamp,
	}
}

func extractText(msg *waE2E.Message) (string, string) {
	switch {
	case msg == nil:
		return "", "unknown"
	case msg.GetConversation() != "":
		return msg.GetConversation(), "text"
	case msg.GetExtendedTextMessage() != nil:
		return msg.GetExtendedTextMessage().GetText(), "text"
	case msg.GetImageMessage() != nil:
		return msg.GetImageMessage().GetCaption(), "image"
	case msg.GetVideoMessage() != nil:
		return msg.GetVideoMessage().GetCaption(), "video"
	case msg.GetDocumentMessage() != nil:
		return msg.GetDocumentMessage().GetFileName(), "document"
	case msg.GetAudioMessage() != nil:
		return "", "audio"
	case msg.GetStickerMessage() != nil:
		return "", "sticker"
	case msg.GetLocationMessage() != nil:
		return "", "location"
	case msg.GetContactMessage() != nil:
		return msg.GetContactMessage().GetDisplayName(), "contact"
	case msg.GetPollCreationMessage() != nil:
		return msg.GetPollCreationMessage().GetName(), "poll"
	case msg.GetPollCreationMessageV3() != nil:
		return msg.GetPollCreationMessageV3().GetName(), "poll"
	case msg.GetReactionMessage() != nil:
		return msg.GetReactionMessage().GetText(), "reaction"
	default:
		return "", "other"
	}
}

// groupName returns the cached subject of a group chat, fetching it once from WhatsApp.
// Returns "" for non-group chats or when the lookup fails.
func (m *Manager) groupName(ctx context.Context, jid types.JID) string {
	if jid.Server != types.GroupServer {
		return ""
	}
	key := jid.String()
	if v, ok := m.groupNames.Load(key); ok {
		return v.(string)
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	info, err := m.getClient().GetGroupInfo(ctx, jid)
	if err != nil {
		m.log.Warnf("group info %s: %v", key, err)
		return ""
	}
	m.groupNames.Store(key, info.Name)
	return info.Name
}

// toPhoneJID converts a LID (privacy identifier, "...@lid") to the phone-number JID when
// the mapping is known, so the UI can show a real number.
func (m *Manager) toPhoneJID(jid, alt types.JID) types.JID {
	if jid.Server != types.HiddenUserServer {
		return jid
	}
	if alt.Server == types.DefaultUserServer {
		return alt.ToNonAD()
	}
	pn, err := m.getClient().Store.LIDs.GetPNForLID(context.Background(), jid)
	if err != nil || pn.IsEmpty() {
		return jid
	}
	return pn.ToNonAD()
}

// normalizePhone strips formatting and converts a local Indonesian "08..." number to "628...".
func normalizePhone(p string) string {
	var b strings.Builder
	for _, r := range p {
		if r >= '0' && r <= '9' {
			b.WriteRune(r)
		}
	}
	s := b.String()
	if strings.HasPrefix(s, "0") {
		s = "62" + s[1:]
	}
	if len(s) < 8 {
		return ""
	}
	return s
}
