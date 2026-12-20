package pubsub_test

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/proc"
	"braid.services/pubsub"
	pubsubv1 "braid.services/pubsub/proto/braid/pubsub/v1"
)

// Events is a topic whose events are numbers; a StringValue is of another
// type.
type Events = pubsub.Topic[*wrapperspb.Int64Value]

func ctx(t testing.TB) context.Context {
	c, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	return c
}

// within returns the next value on ch, what it is named in the failure.
func within[T any](t testing.TB, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatalf("no %s", what)
		panic("unreachable")
	}
}

// eventually polls cond until it holds, for up to 5s.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !cond(); {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// mdString is md as "k=v" pairs, sorted, after a space; "" for none.
func mdString(md proc.Metadata) string {
	var s strings.Builder
	for _, k := range slices.Sorted(maps.Keys(md)) {
		fmt.Fprintf(&s, " %s=%s", k, md[k])
	}
	return s.String()
}

// listener is a process subscribed to a topic. It reports what reaches it on
// got: "N" for an event, with its metadata after it (mdString), and "down
// REASON" for the end of the subscription. Any other message cancels it.
type listener struct {
	addr proc.Addr[proto.Message]
	sub  pubsub.Subscription
	got  chan string
}

// listen subscribes a new process of n to topic, with md on its Subscribe.
func listen(t *testing.T, n *proc.Node, topic Events, md ...proc.Metadata) *listener {
	t.Helper()
	l := &listener{got: make(chan string, 64)}
	ready := make(chan error, 1)
	addr, err := n.Spawn(func(p *proc.Process[proto.Message]) error {
		c := ctx(t)
		for _, m := range md {
			c = proc.WithMetadata(c, m)
		}
		s, err := topic.Subscribe(c, p)
		l.sub = s
		ready <- err
		if err != nil {
			return nil
		}
		for {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			switch {
			case m.Down != nil:
				l.got <- "down " + m.Down.Reason
			case m.From == s.From:
				l.got <- fmt.Sprint(m.Body.(*wrapperspb.Int64Value).GetValue()) + mdString(m.Metadata)
			default:
				s.Cancel(p)
				l.got <- "cancelled"
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := within(t, ready, "answer to Subscribe"); err != nil {
		t.Fatal(err)
	}
	l.addr = addr
	return l
}

func (l *listener) expect(t *testing.T, want ...string) {
	t.Helper()
	for _, w := range want {
		if got := within(t, l.got, fmt.Sprintf("%q", w)); got != w {
			t.Fatalf("got %q, want %q", got, w)
		}
	}
}

// quiet checks that nothing more reaches l for a while.
func (l *listener) quiet(t *testing.T) {
	t.Helper()
	select {
	case got := <-l.got:
		t.Fatalf("got %q, want nothing", got)
	case <-time.After(50 * time.Millisecond):
	}
}

func (l *listener) cancel(t *testing.T, n *proc.Node) {
	t.Helper()
	if err := l.addr.Send(ctx(t), n, wrapperspb.String("cancel")); err != nil {
		t.Fatal(err)
	}
	l.expect(t, "cancelled")
}

func publish(t *testing.T, from proc.Caller, topic Events, ns ...int64) {
	t.Helper()
	for _, n := range ns {
		if err := topic.Publish(ctx(t), from, wrapperspb.Int64(n)); err != nil {
			t.Fatal(err)
		}
	}
}

func inspect(t *testing.T, n *proc.Node, pid proc.PID, key string) string {
	t.Helper()
	info, err := n.Inspect(ctx(t), pid)
	if err != nil {
		t.Fatal(err)
	}
	return info[key]
}

func spawn(t *testing.T, n *proc.Node, cfg pubsub.Config) Events {
	t.Helper()
	topic, err := pubsub.Spawn[*wrapperspb.Int64Value](n, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return topic
}

// subscribeFrom subscribes a new process of n, whose mailbox takes M, to
// topic, and returns what Subscribe did.
func subscribeFrom[M, E proto.Message](t *testing.T, n *proc.Node, topic pubsub.Topic[E]) error {
	t.Helper()
	done := make(chan error, 1)
	if _, err := n.Spawn(func(p *proc.Process[M]) error {
		_, err := topic.Subscribe(ctx(t), p)
		done <- err
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return within(t, done, "answer to Subscribe")
}

// findRelay finds a relay in a test that expects at most one.
func findRelay(n *proc.Node) (proc.PID, bool) {
	for _, p := range n.Processes() {
		if p.Label == "pubsub.relay" {
			return p.PID, true
		}
	}
	return proc.PID{}, false
}

// slowTopic stands in for a topic registered as name on n. It answers a
// Lookup at once, reports each Subscribe it is called with on held, then
// answers it with what it is given on answer: an error, or nil for
// Subscribed.
func slowTopic(t *testing.T, n *proc.Node, name string) (held <-chan struct{}, answer chan<- error) {
	t.Helper()
	h, ans := make(chan struct{}, 4), make(chan error, 4)
	if _, err := n.Spawn(func(p *proc.Process[proto.Message]) error {
		for {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			if _, ok := m.Body.(*pubsubv1.Lookup); ok {
				_ = m.Reply(&pubsubv1.Found{From: p.PID().Proto()}, nil)
				continue
			}
			req, ok := m.Body.(*pubsubv1.Subscribe)
			if !ok || !m.IsCall() {
				continue
			}
			h <- struct{}{}
			select {
			case err := <-ans:
				_ = m.Reply(&pubsubv1.Subscribed{Attempt: req.GetAttempt()}, err)
			case <-p.Context().Done():
				return nil
			}
		}
	}, proc.WithName(name)); err != nil {
		t.Fatal(err)
	}
	return h, ans
}

// opener returns a func that closes gate, which a test that fails does too:
// called once the cluster is made, before its nodes stop.
func opener(t *testing.T, gate chan struct{}) (open func()) {
	open = sync.OnceFunc(func() { close(gate) })
	t.Cleanup(open)
	return open
}

// busyWith holds a process labelled label, as it takes a message of body's
// type, until gate is closed.
func busyWith(label string, body proto.Message, gate <-chan struct{}) proc.Hooks {
	return proc.Hooks{OnReceive: func(r proc.ReceiveInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
		if r.Label == label && r.Body != nil && proto.MessageName(r.Body) == proto.MessageName(body) {
			<-gate
		}
		return md, nil
	}}
}
