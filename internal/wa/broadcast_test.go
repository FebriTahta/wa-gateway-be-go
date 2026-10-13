package wa

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"testing"
	"time"
)

func newTestJob(n int, s BroadcastSettings, send func(ctx context.Context, to, text string) error) (*broadcastJob, context.Context) {
	ctx, cancel := context.WithCancel(context.Background())
	rs := make([]Recipient, n)
	for i := range rs {
		rs[i] = Recipient{To: string(rune('a' + i)), Status: RecipientPending}
	}
	return &broadcastJob{
		b:          Broadcast{ID: "t", Settings: s, Status: BroadcastRunning, Total: n},
		recipients: rs,
		cancel:     cancel,
		send:       send,
		unit:       10 * time.Millisecond,
		rng:        rand.New(rand.NewPCG(1, 1)),
	}, ctx
}

func TestBroadcastPacing(t *testing.T) {
	m := &Manager{subs: map[chan Event]struct{}{}}
	var mu sync.Mutex
	var times []time.Time
	send := func(context.Context, string, string) error {
		mu.Lock()
		times = append(times, time.Now())
		mu.Unlock()
		return nil
	}
	// delay exactly 2 units, rest 10 units after every 2 messages
	j, ctx := newTestJob(5, BroadcastSettings{DelayMin: 2, DelayMax: 2, BatchSize: 2, BatchSleep: 10}, send)
	m.runBroadcast(ctx, j)

	if j.b.Status != BroadcastDone || j.b.Sent != 5 {
		t.Fatalf("status=%s sent=%d", j.b.Status, j.b.Sent)
	}
	// gaps: 1→2 delay, 2→3 batch rest, 3→4 delay, 4→5 batch rest
	want := []time.Duration{20, 100, 20, 100}
	for i, w := range want {
		got := times[i+1].Sub(times[i])
		w *= time.Millisecond
		if got < w || got > w+40*time.Millisecond {
			t.Errorf("gap %d = %v, want ≈%v", i, got, w)
		}
	}
}

func TestBroadcastFailuresAndCancel(t *testing.T) {
	m := &Manager{subs: map[chan Event]struct{}{}}
	calls := 0
	var j *broadcastJob
	send := func(context.Context, string, string) error {
		calls++
		if calls == 1 {
			return errors.New("nomor tidak terdaftar")
		}
		if calls == 2 {
			j.cancel()
		}
		return nil
	}
	j, ctx := newTestJob(4, BroadcastSettings{DelayMin: 1, DelayMax: 1}, send)
	m.runBroadcast(ctx, j)

	if j.b.Status != BroadcastCancelled {
		t.Fatalf("status = %s, want cancelled", j.b.Status)
	}
	if j.b.Failed != 1 || j.recipients[0].Status != RecipientFailed {
		t.Errorf("failed=%d first=%s", j.b.Failed, j.recipients[0].Status)
	}
	if j.recipients[3].Status != RecipientPending {
		t.Errorf("last recipient should stay pending after cancel, got %s", j.recipients[3].Status)
	}
}

func TestBroadcastPauseOnDisconnect(t *testing.T) {
	m := &Manager{subs: map[chan Event]struct{}{}}
	calls := 0
	send := func(context.Context, string, string) error {
		calls++
		if calls == 2 {
			return ErrNotConnected
		}
		return nil
	}
	j, ctx := newTestJob(3, BroadcastSettings{DelayMin: 1, DelayMax: 1}, send)
	done := make(chan struct{})
	go func() { m.runBroadcast(ctx, j); close(done) }()

	time.Sleep(60 * time.Millisecond)
	if st := j.summary().Status; st != BroadcastPaused {
		t.Fatalf("status = %s, want paused after disconnect", st)
	}
	j.resumeJob()
	<-done
	if j.b.Status != BroadcastDone || j.b.Sent != 3 {
		t.Fatalf("status=%s sent=%d, want done/3 (disconnected recipient retried)", j.b.Status, j.b.Sent)
	}
}

func TestBroadcastPersonalises(t *testing.T) {
	m := &Manager{subs: map[chan Event]struct{}{}}
	got := map[string]string{}
	send := func(_ context.Context, to, text string) error {
		got[to] = text
		return nil
	}
	j, ctx := newTestJob(2, BroadcastSettings{DelayMin: 1, DelayMax: 1}, send)
	j.b.Message = "Halo {nama:Kak}, nomor {nomor}"
	j.recipients[0].Vars = map[string]string{"nama": "Rina"}
	m.runBroadcast(ctx, j)

	if got["a"] != "Halo Rina, nomor a" || got["b"] != "Halo Kak, nomor b" {
		t.Fatalf("rendered = %v", got)
	}
	if j.recipients[0].Text != "Halo Rina, nomor a" {
		t.Errorf("sent text not recorded: %q", j.recipients[0].Text)
	}
}
