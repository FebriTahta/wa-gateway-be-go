package wa

import (
	"context"
	crand "crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"time"
)

type BroadcastStatus string

const (
	BroadcastRunning   BroadcastStatus = "running"
	BroadcastPaused    BroadcastStatus = "paused"
	BroadcastDone      BroadcastStatus = "done"
	BroadcastCancelled BroadcastStatus = "cancelled"
)

type RecipientStatus string

const (
	RecipientPending RecipientStatus = "pending"
	RecipientSent    RecipientStatus = "sent"
	RecipientFailed  RecipientStatus = "failed"
)

const (
	maxRecipients      = 5000
	maxKeptBroadcasts  = 20
	maxDelaySeconds    = 3600
	maxBatchSleepHours = 24
)

var ErrBroadcastActive = errors.New("masih ada broadcast yang berjalan atau dijeda")

// BroadcastSettings controls pacing. Between two messages the job waits a random
// duration in [DelayMin, DelayMax] seconds; after every BatchSize messages it waits
// BatchSleep seconds instead.
type BroadcastSettings struct {
	DelayMin   int `json:"delayMin"`
	DelayMax   int `json:"delayMax"`
	BatchSize  int `json:"batchSize"`  // 0 = no batch pause
	BatchSleep int `json:"batchSleep"` // seconds
}

type Recipient struct {
	To     string            `json:"to"`
	Vars   map[string]string `json:"vars,omitempty"` // personalisation values, lower-case keys
	Text   string            `json:"text,omitempty"` // the message actually sent
	Status RecipientStatus   `json:"status"`
	Error  string            `json:"error,omitempty"`
	SentAt *time.Time        `json:"sentAt,omitempty"`
}

// Broadcast is the summary pushed over SSE and returned by the list endpoint.
// RecipientInput is one target of a new broadcast, with optional template variables.
type RecipientInput struct {
	To   string            `json:"to"`
	Vars map[string]string `json:"vars,omitempty"`
}

type Broadcast struct {
	ID         string            `json:"id"`
	Message    string            `json:"message"`              // template, may contain {vars} and {a|b} spintax
	Attachment *Attachment       `json:"attachment,omitempty"` // file sent with the message as caption
	Settings   BroadcastSettings `json:"settings"`
	Status     BroadcastStatus   `json:"status"`
	Note       string            `json:"note,omitempty"` // what the job is currently doing
	Total      int               `json:"total"`
	Sent       int               `json:"sent"`
	Failed     int               `json:"failed"`
	CreatedAt  time.Time         `json:"createdAt"`
	FinishedAt *time.Time        `json:"finishedAt,omitempty"`
	NextAt     *time.Time        `json:"nextAt,omitempty"` // when the next message goes out
}

type BroadcastDetail struct {
	Broadcast
	Recipients []Recipient `json:"recipients"`
}

// BroadcastEvent is pushed as SSE event "broadcast". Index/Recipient are set when a
// single recipient changed.
type BroadcastEvent struct {
	Broadcast Broadcast  `json:"broadcast"`
	Index     *int       `json:"index,omitempty"`
	Recipient *Recipient `json:"recipient,omitempty"`
}

type broadcastJob struct {
	mu         sync.Mutex
	b          Broadcast
	recipients []Recipient
	cancel     context.CancelFunc
	resume     chan struct{} // non-nil while paused; closed on resume
	send       func(ctx context.Context, to, text string) error
	rng        *rand.Rand
	// unit is the length of one "second" in the settings; only shortened in tests.
	unit time.Duration
}

func (s BroadcastSettings) validate() error {
	switch {
	case s.DelayMin < 1:
		return errors.New("delay minimal 1 detik")
	case s.DelayMax < s.DelayMin:
		return errors.New("delay maksimum harus ≥ delay minimum")
	case s.DelayMax > maxDelaySeconds:
		return fmt.Errorf("delay maksimum %d detik", maxDelaySeconds)
	case s.BatchSize < 0 || s.BatchSleep < 0:
		return errors.New("jeda per batch tidak boleh negatif")
	case s.BatchSize > 0 && s.BatchSleep < 1:
		return errors.New("lama istirahat per batch minimal 1 detik")
	case s.BatchSleep > maxBatchSleepHours*3600:
		return fmt.Errorf("lama istirahat maksimal %d jam", maxBatchSleepHours)
	}
	return nil
}

// StartBroadcast validates the input and starts sending in the background. Only one
// broadcast may be active at a time so pacing settings are never bypassed. With a file,
// it is uploaded once and sent to every recipient with the message as its caption.
func (m *Manager) StartBroadcast(ctx context.Context, message string, to []RecipientInput, settings BroadcastSettings, file *File) (BroadcastDetail, error) {
	message = strings.TrimSpace(message)
	if message == "" && file == nil {
		return BroadcastDetail{}, errors.New("pesan atau file wajib diisi")
	}
	if err := settings.validate(); err != nil {
		return BroadcastDetail{}, err
	}
	if !m.getClient().IsLoggedIn() {
		return BroadcastDetail{}, ErrNotConnected
	}

	seen := make(map[string]bool)
	var recipients []Recipient
	for _, in := range to {
		raw := strings.TrimSpace(in.To)
		if raw == "" {
			continue
		}
		key := raw
		r := Recipient{To: raw, Vars: normalizeVars(in.Vars), Status: RecipientPending}
		if !strings.Contains(raw, "@") {
			key = normalizePhone(raw)
			if key == "" {
				r.Status, r.Error = RecipientFailed, "nomor tidak valid"
				key = "invalid:" + raw
			} else {
				r.To = key
			}
		}
		if seen[key] {
			continue
		}
		seen[key] = true
		recipients = append(recipients, r)
	}
	if len(recipients) == 0 {
		return BroadcastDetail{}, errors.New("nomor tujuan kosong")
	}
	if len(recipients) > maxRecipients {
		return BroadcastDetail{}, fmt.Errorf("maksimal %d nomor per broadcast", maxRecipients)
	}

	var uploaded *uploadedFile
	if file != nil {
		// Fail fast instead of uploading a file that can't be used.
		m.bcMu.Lock()
		active := m.hasActiveBroadcastLocked()
		m.bcMu.Unlock()
		if active {
			return BroadcastDetail{}, ErrBroadcastActive
		}
		var err error
		if uploaded, err = m.uploadFile(ctx, file); err != nil {
			return BroadcastDetail{}, err
		}
	}

	m.bcMu.Lock()
	defer m.bcMu.Unlock()
	if m.hasActiveBroadcastLocked() {
		return BroadcastDetail{}, ErrBroadcastActive
	}

	jobCtx, cancel := context.WithCancel(context.Background())
	j := &broadcastJob{
		b: Broadcast{
			ID:        newID(),
			Message:   message,
			Settings:  settings,
			Status:    BroadcastRunning,
			Total:     len(recipients),
			CreatedAt: time.Now(),
		},
		recipients: recipients,
		cancel:     cancel,
		unit:       time.Second,
		rng:        rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64())),
		send: func(ctx context.Context, to, text string) error {
			if uploaded != nil {
				return m.sendFile(ctx, to, uploaded, text)
			}
			_, err := m.sendText(ctx, to, text, false)
			return err
		},
	}
	if uploaded != nil {
		j.b.Attachment = &uploaded.Attachment
	}
	for _, r := range recipients {
		if r.Status == RecipientFailed {
			j.b.Failed++
		}
	}
	m.broadcasts = append(m.broadcasts, j)
	if len(m.broadcasts) > maxKeptBroadcasts {
		m.broadcasts = m.broadcasts[len(m.broadcasts)-maxKeptBroadcasts:]
	}
	go m.runBroadcast(jobCtx, j)
	return j.detail(), nil
}

func (m *Manager) hasActiveBroadcastLocked() bool {
	for _, j := range m.broadcasts {
		if st := j.summary().Status; st == BroadcastRunning || st == BroadcastPaused {
			return true
		}
	}
	return false
}

func (m *Manager) runBroadcast(ctx context.Context, j *broadcastJob) {
	defer j.cancel()
	s := j.b.Settings
	attempts := 0 // messages actually sent or tried, used for batch pauses

	for i := 0; i < len(j.recipients); {
		if !j.waitIfPaused(ctx) {
			break
		}
		if j.recipientStatus(i) != RecipientPending {
			i++
			continue
		}

		if attempts > 0 {
			wait := time.Duration(s.DelayMin+rand.IntN(s.DelayMax-s.DelayMin+1)) * j.unit
			note := ""
			if s.BatchSize > 0 && attempts%s.BatchSize == 0 {
				wait = time.Duration(s.BatchSleep) * j.unit
				note = fmt.Sprintf("Istirahat setelah %d pesan", s.BatchSize)
			}
			m.updateJob(j, nil, func(b *Broadcast) {
				next := time.Now().Add(wait)
				b.NextAt, b.Note = &next, note
			})
			if !sleepCtx(ctx, wait) {
				break
			}
			// Paused during the wait: hold here, then send without waiting again.
			if !j.waitIfPaused(ctx) {
				break
			}
		}

		m.updateJob(j, nil, func(b *Broadcast) { b.NextAt, b.Note = nil, "Mengirim…" })
		sendCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		text := j.render(i)
		err := j.send(sendCtx, j.recipients[i].To, text)
		cancel()

		if errors.Is(err, ErrNotConnected) {
			// Keep the recipient pending and wait for the user to resume after reconnecting.
			j.pause()
			m.updateJob(j, nil, func(b *Broadcast) { b.Note = "WhatsApp terputus. Lanjutkan setelah terhubung kembali." })
			continue
		}
		if ctx.Err() != nil {
			break
		}

		attempts++
		idx := i
		m.updateJob(j, &idx, func(b *Broadcast) {
			r := &j.recipients[idx]
			if err != nil {
				r.Status, r.Error = RecipientFailed, err.Error()
				b.Failed++
			} else {
				now := time.Now()
				r.Status, r.SentAt, r.Text = RecipientSent, &now, text
				b.Sent++
			}
			b.Note = ""
		})
		i++
	}

	m.updateJob(j, nil, func(b *Broadcast) {
		now := time.Now()
		b.FinishedAt, b.NextAt, b.Note = &now, nil, ""
		if ctx.Err() != nil {
			b.Status = BroadcastCancelled
		} else {
			b.Status = BroadcastDone
		}
	})
}

// updateJob mutates the job under its lock and broadcasts the change.
func (m *Manager) updateJob(j *broadcastJob, index *int, fn func(*Broadcast)) {
	j.mu.Lock()
	fn(&j.b)
	ev := BroadcastEvent{Broadcast: j.b}
	if index != nil {
		r := j.recipients[*index]
		ev.Index, ev.Recipient = index, &r
	}
	j.mu.Unlock()
	m.broadcast(Event{Type: "broadcast", Data: ev})
}

func (m *Manager) Broadcasts() []Broadcast {
	m.bcMu.Lock()
	defer m.bcMu.Unlock()
	out := make([]Broadcast, 0, len(m.broadcasts))
	for i := len(m.broadcasts) - 1; i >= 0; i-- {
		out = append(out, m.broadcasts[i].summary())
	}
	return out
}

func (m *Manager) BroadcastDetail(id string) (BroadcastDetail, bool) {
	j := m.findJob(id)
	if j == nil {
		return BroadcastDetail{}, false
	}
	return j.detail(), true
}

// ControlBroadcast applies "pause", "resume" or "cancel" to a job.
func (m *Manager) ControlBroadcast(id, action string) (Broadcast, error) {
	j := m.findJob(id)
	if j == nil {
		return Broadcast{}, errors.New("broadcast tidak ditemukan")
	}
	switch action {
	case "pause":
		if !j.pause() {
			return Broadcast{}, errors.New("broadcast tidak sedang berjalan")
		}
		m.updateJob(j, nil, func(b *Broadcast) { b.Note = "Dijeda" })
	case "resume":
		if !m.getClient().IsLoggedIn() {
			return Broadcast{}, ErrNotConnected
		}
		if !j.resumeJob() {
			return Broadcast{}, errors.New("broadcast tidak sedang dijeda")
		}
		m.updateJob(j, nil, func(b *Broadcast) { b.Note = "" })
	case "cancel":
		if st := j.summary().Status; st != BroadcastRunning && st != BroadcastPaused {
			return Broadcast{}, errors.New("broadcast sudah selesai")
		}
		j.cancel()
	default:
		return Broadcast{}, errors.New("aksi tidak dikenal")
	}
	return j.summary(), nil
}

func (m *Manager) findJob(id string) *broadcastJob {
	m.bcMu.Lock()
	defer m.bcMu.Unlock()
	for _, j := range m.broadcasts {
		if j.b.ID == id {
			return j
		}
	}
	return nil
}

func (j *broadcastJob) summary() Broadcast {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.b
}

func (j *broadcastJob) detail() BroadcastDetail {
	j.mu.Lock()
	defer j.mu.Unlock()
	rs := make([]Recipient, len(j.recipients))
	copy(rs, j.recipients)
	return BroadcastDetail{Broadcast: j.b, Recipients: rs}
}

// render produces the personalised message for recipient i. {nomor} defaults to the
// recipient's number.
func (j *broadcastJob) render(i int) string {
	j.mu.Lock()
	r := j.recipients[i]
	tmpl := j.b.Message
	j.mu.Unlock()
	vars := map[string]string{"nomor": r.To}
	for k, v := range r.Vars {
		vars[k] = v
	}
	return RenderTemplate(tmpl, vars, j.rng)
}

func normalizeVars(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		if k = strings.ToLower(strings.TrimSpace(k)); k != "" {
			out[k] = strings.TrimSpace(v)
		}
	}
	return out
}

func (j *broadcastJob) recipientStatus(i int) RecipientStatus {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.recipients[i].Status
}

func (j *broadcastJob) pause() bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.b.Status != BroadcastRunning {
		return false
	}
	j.b.Status = BroadcastPaused
	j.resume = make(chan struct{})
	return true
}

func (j *broadcastJob) resumeJob() bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.b.Status != BroadcastPaused {
		return false
	}
	j.b.Status = BroadcastRunning
	close(j.resume)
	j.resume = nil
	return true
}

// waitIfPaused blocks while the job is paused. It returns false when the job was cancelled.
func (j *broadcastJob) waitIfPaused(ctx context.Context) bool {
	j.mu.Lock()
	ch := j.resume
	j.mu.Unlock()
	if ch != nil {
		select {
		case <-ch:
		case <-ctx.Done():
		}
	}
	return ctx.Err() == nil
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

func newID() string {
	b := make([]byte, 6)
	_, _ = crand.Read(b)
	return hex.EncodeToString(b)
}
