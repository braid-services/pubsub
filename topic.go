package pubsub

import (
	"cmp"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"strconv"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	"braid.services/proc"
	pubsubv1 "braid.services/pubsub/proto/braid/pubsub/v1"
)

// Spawn starts a topic of E on n. It lasts until it is asked to exit or n
// stops: a bus for the whole node, whoever publishes to it.
func Spawn[E proto.Message](n *proc.Node, cfg Config) (Topic[E], error) {
	t := newTopic[E](cfg)
	a, err := n.Spawn(t.run, t.options()...)
	return Topic[E]{a}, err
}

// SpawnOwned starts a topic of E owned by p: linked to p, it ends when p
// does, with p's reason, which its subscribers receive in their Down.
func SpawnOwned[E, M proto.Message](p *proc.Process[M], cfg Config) (Topic[E], error) {
	t := newTopic[E](cfg)
	a, err := p.Spawn(t.run, append(t.options(), proc.LinkParent())...)
	return Topic[E]{a}, err
}

// relayFor finds the relay on n for the topic at of, or starts one. It is
// named after the topic's address, so every subscriber on n that addresses
// the topic the same way finds the same relay.
func relayFor(n *proc.Node, of proc.Addr[proto.Message]) (proc.PID, error) {
	// Quote both names: either may contain @. The digest fits proc's name limit.
	pid := of.PID()
	key := fmt.Appendf(nil, "%q:%q:%d:%d", pid.Node, of.Name(), pid.Incarnation, pid.ID)
	name := fmt.Sprintf("pubsub:%x", sha256.Sum256(key))
	for {
		if pid, ok := n.Whereis(name); ok {
			return pid, nil
		}
		t := &topic{cfg: Config{Name: name, Label: "pubsub.relay"}, up: &upstream{addr: of}}
		t.isEvent = func(m proc.Msg[proto.Message]) bool { return m.From == t.up.sub.From }
		a, err := n.Spawn(t.run, t.options()...)
		if !errors.Is(err, proc.ErrNameTaken) {
			return a.PID(), err
		}
		// Another subscriber started it first: find it.
	}
}

// topic is the state of a topic's process, or of a relay's: a relay is a
// topic whose events are those of its upstream topic, on another node.
type topic struct {
	cfg     Config
	typ     string // the full name of the events' type, or ""
	isEvent func(proc.Msg[proto.Message]) bool
	up      *upstream // a relay's

	p         *proc.Process[proto.Message]
	subs      map[proc.PID]subscriber
	kept      []kept // the last cfg.Buffer events: a ring, oldest at head
	head      int
	published uint64
}

type upstream struct {
	addr proc.Addr[proto.Message]
	sub  Subscription // the relay's; zero until its first subscriber comes
	// caughtUp is set once the events the topic kept, which it sent ahead
	// of its answer to the relay's subscription, are handed on; until then
	// the relay's Subscribe calls wait in waiting.
	caughtUp bool
	waiting  []proc.Msg[proto.Message]
}

// subscriber is the topic's monitor of a subscriber, and the attempt of the
// Subscribe that added it.
type subscriber struct {
	ref     proc.Ref
	attempt uint64
}

type kept struct {
	body proto.Message
	md   proc.Metadata
}

func newTopic[E proto.Message](cfg Config) *topic {
	cfg.Buffer = min(max(cfg.Buffer, 0), math.MaxInt32) // as the wire's uint32 holds
	return &topic{
		cfg: cfg,
		typ: typeName[E](),
		// pubsub's own messages are no topic's events, of proto.Message too.
		isEvent: func(m proc.Msg[proto.Message]) bool {
			_, ok := m.Body.(E)
			return ok && proto.MessageName(m.Body).Parent() != pubsubv1.File_braid_pubsub_v1_pubsub_proto.Package()
		},
	}
}

// The mailbox must be unbounded: an Unsubscribe cannot be a dead letter.
func (t *topic) options() []proc.SpawnOption {
	return []proc.SpawnOption{
		proc.WithName(t.cfg.Name),
		proc.WithLabel(cmp.Or(t.cfg.Label, "pubsub.topic")),
		proc.WithInspect(t.inspect),
	}
}

func (t *topic) run(p *proc.Process[proto.Message]) error {
	t.p, t.subs = p, map[proc.PID]subscriber{}
	for {
		m, err := p.Receive()
		if err != nil {
			t.drain()
			return err
		}
		if err := t.handle(m); err != nil {
			return err
		}
	}
}

// drain handles as many messages as the mailbox held as Receive reported the
// exit (I04), and Receives once more, or the last would end as failed for the
// hooks.
func (t *topic) drain() {
	info, _ := t.p.Node().Process(t.p.PID())
	for range info.Mailbox.Depth + 1 {
		m, err := t.p.Receive()
		if err != nil {
			return
		}
		_ = t.handle(m)
	}
}

func (t *topic) handle(m proc.Msg[proto.Message]) error {
	if m.Down != nil {
		if t.up != nil && m.Down.Ref == t.up.sub.Ref {
			// The topic ended, or its node is gone: so does the relay, for
			// the same reason, which its subscribers see. Those still
			// waiting have what the topic sent before its Down (proc's I02).
			t.answerWaiting()
			return &proc.ExitError{Reason: m.Down.Reason}
		}
		// A peer may refuse just the monitor, leaving the relay alive.
		if m.Down.Reason == proc.ReasonNoProc && m.Down.PID.Node != t.p.PID().Node {
			_ = t.p.SendTo(m.Down.PID, &pubsubv1.Dropped{})
		}
		return t.drop(m.Down.PID)
	}
	// A topic traps no exits: no Exited reaches it, and the exit of the
	// process that owns it ends it in Receive.
	switch body := m.Body.(type) {
	case *pubsubv1.Subscribe:
		return t.subscribe(m)
	case *pubsubv1.Subscribed:
		if m.From == t.p.PID() {
			// The relay's note to itself, behind the topic's kept events:
			// they are handed on, and the waiting subscribers have them.
			t.answerWaiting()
			return nil
		}
	case *pubsubv1.Lookup:
		if m.IsCall() {
			_ = m.Reply(&pubsubv1.Found{From: t.p.PID().Proto()}, nil)
		}
		return nil
	case *pubsubv1.Dropped:
		if t.up != nil && m.From == t.up.sub.From {
			t.answerWaiting()
			return &proc.ExitError{Reason: proc.ReasonNoProc}
		}
	case *pubsubv1.Unsubscribe:
		if m.IsCall() {
			_ = m.Reply(nil, proc.ErrType)
			return nil
		}
		if s, ok := t.subs[m.From]; ok && body.GetAttempt() == s.attempt {
			t.p.Demonitor(s.ref)
			return t.drop(m.From)
		}
		if t.up != nil && len(t.subs) == 0 {
			// A relay that no Subscribe reached: its caller gave up first.
			return &proc.ExitError{Reason: proc.ReasonNormal}
		}
		return nil
	}
	if !t.isEvent(m) {
		if m.IsCall() {
			_ = m.Reply(nil, proc.ErrType)
		} else {
			t.p.Log().Warn("pubsub: dropped a message that is not an event of this topic", "from", m.From, "type", proto.MessageName(m.Body))
		}
		return nil
	}
	t.publish(m)
	return nil
}

func (t *topic) subscribe(m proc.Msg[proto.Message]) error {
	if !m.IsCall() {
		t.p.Log().Warn("pubsub: Subscribe must be a call", "from", m.From)
		return nil
	}
	if t.up != nil && t.p.Context().Err() != nil {
		return nil // unanswered as the relay ends, it goes to another (I06)
	}
	req := m.Body.(*pubsubv1.Subscribe)
	want := req.GetType()
	if t.up != nil && t.up.sub.From.IsZero() {
		// The first subscriber waits for this, within its call's deadline,
		// which m.Context ends at: the relay gives up when it does.
		ctx, cancel := m.Context(t.p.Context())
		defer cancel()
		s, r, err := subscribe(ctx, t.p, t.up.addr, want)
		ended := t.p.Context().Err() != nil // told to exit: unanswered, as above
		if err != nil && !ended {
			_ = m.Reply(nil, toRelay(err))
		}
		if err != nil || ended {
			// With no subscriber, the relay ends: the calls queued behind
			// this one fail with ErrNoProc, and Subscribe starts another
			// relay for them, which tries again.
			return &proc.ExitError{Reason: proc.ReasonNormal}
		}
		t.up.sub, t.cfg.Buffer, t.typ = s, int(r.GetBuffer()), r.GetType()
		// The topic sent the events it keeps ahead of its answer (proc's
		// I35), so they are in the relay's mailbox now, and a note to itself
		// goes behind them: until it comes back, Subscribe calls are
		// answered only once those events are handed on.
		_ = t.p.SendTo(t.p.PID(), &pubsubv1.Subscribed{})
	}
	if want != "" && t.typ != "" && want != t.typ {
		_ = m.Reply(nil, proc.ErrType)
		return nil
	}
	if _, ok := t.subs[m.From]; !ok {
		t.subs[m.From] = subscriber{t.p.Monitor(m.From), req.GetAttempt()}
		to := proc.AddrOf[proto.Message](m.From)
		for i := range t.kept {
			k := t.kept[(t.head+i)%len(t.kept)]
			_ = to.Send(proc.WithOnlyMetadata(t.p.Context(), k.md), t.p, k.body)
		}
		if len(t.subs) == 1 {
			t.demand(true)
		}
	}
	if t.up != nil && !t.up.caughtUp {
		t.up.waiting = append(t.up.waiting, m)
		return nil
	}
	_ = m.Reply(t.subscribed(m.From), nil)
	return nil
}

// answerWaiting answers the relay's subscribers waiting for the kept events,
// which are handed on.
func (t *topic) answerWaiting() {
	t.up.caughtUp = true
	for _, w := range t.up.waiting {
		_ = w.Reply(t.subscribed(w.From), nil)
	}
	t.up.waiting = nil
}

// demand tells cfg.Notify whether the topic has subscribers, with no
// metadata: not that of the subscriber's message it is handling.
func (t *topic) demand(subscribed bool) {
	if t.cfg.Notify != nil {
		_ = proc.AddrOf[proto.Message](t.cfg.Notify).Send(proc.WithOnlyMetadata(t.p.Context(), nil), t.p, &pubsubv1.Demand{Subscribed: subscribed})
	}
}

// subscribed is the answer to a subscription.
func (t *topic) subscribed(pid proc.PID) *pubsubv1.Subscribed {
	return &pubsubv1.Subscribed{
		Buffer:  uint32(t.cfg.Buffer),
		Type:    t.typ,
		Attempt: t.subs[pid].attempt,
	}
}

// drop forgets a subscriber. A relay with none left ends: the topic sees it
// go, and forgets it in turn.
func (t *topic) drop(pid proc.PID) error {
	delete(t.subs, pid)
	if len(t.subs) > 0 {
		return nil
	}
	t.demand(false)
	if t.up != nil {
		return &proc.ExitError{Reason: proc.ReasonNormal}
	}
	return nil
}

// publish sends an event to every subscriber, with the metadata it came
// with, which the topic's sends inherit while it handles it.
func (t *topic) publish(m proc.Msg[proto.Message]) {
	t.published++
	if t.cfg.Buffer > 0 {
		if len(t.kept) < t.cfg.Buffer {
			t.kept = append(t.kept, kept{m.Body, m.Metadata})
		} else {
			t.kept[t.head] = kept{m.Body, m.Metadata}
			t.head = (t.head + 1) % len(t.kept)
		}
	}
	for pid := range t.subs {
		_ = t.p.SendTo(pid, m.Body)
	}
	if m.IsCall() {
		_ = m.Reply(&emptypb.Empty{}, nil)
	}
}

func (t *topic) inspect() map[string]string {
	info := map[string]string{
		"subscribers": strconv.Itoa(len(t.subs)),
		"kept":        strconv.Itoa(len(t.kept)),
		"published":   strconv.FormatUint(t.published, 10),
	}
	if t.up != nil {
		info["upstream"] = t.up.addr.String()
	}
	return info
}
