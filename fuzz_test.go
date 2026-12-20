package pubsub_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/proc"
	"braid.services/proc/proctest"
	"braid.services/pubsub"
	pubsubv1 "braid.services/pubsub/proto/braid/pubsub/v1"
)

// FuzzTopics runs three nodes through the operations its input spells, two
// bytes each after the first, which bounds the subscribers' mailboxes and
// the links in one run of four: topics spawned, by a node or owned, and
// ended; events published, numbered by each topic's one publisher;
// subscribers spawned, on the topic's node or another, subscribing by name
// or by PID, with deadlines that may run out midway, then cancelling,
// resubscribing, cancelling an old handle or exiting; partitions, kills,
// stops and restarts; waits; and topics and relays slow to take what
// reaches them, and to send. Then it heals the
// cluster, lets it go quiet, and checks what each subscriber received, each
// topic's and relay's subscribers, and the demand each topic notified,
// against what the package promises. synctest fails a run that leaves a
// goroutine blocked once the cluster stops.
// Guards I01, I02, I03, I04, I05, I06, I07, I08, I09, I10.
func FuzzTopics(f *testing.F) {
	for _, seed := range [][]byte{
		{},
		{0, 0, 24, 1, 0, 2, 1, 3, 0, 1, 2, 11, 20},                                 // a topic, a subscriber through a relay
		{0, 0, 24, 1, 4, 2, 0, 2, 1, 2, 1, 3, 0, 3, 1, 3, 2, 1, 0, 4, 1, 11, 20},   // three subscribers, one cancels
		{0, 0, 30, 1, 2, 2, 1, 3, 0, 6, 0, 11, 20},                                 // an owned topic ends
		{0, 0, 24, 2, 1, 3, 0, 1, 0, 7, 3, 1, 0, 8, 3, 11, 30},                     // a partition
		{0, 0, 24, 2, 1, 3, 0, 9, 0, 10, 0, 0, 24, 3, 0, 11, 40},                   // a kill and a restart
		{0, 12, 12, 0, 24, 1, 1, 2, 0, 3, 192, 11, 60},                             // a slow topic, a deadline
		{0, 12, 13, 0, 24, 1, 3, 2, 1, 2, 1, 3, 0, 3, 1, 11, 60},                   // a slow relay, two subscribers
		{0, 0, 24, 2, 1, 3, 32, 3, 0, 1, 0, 11, 20},                                // by PID and by name
		{0, 0, 12, 2, 0, 3, 0, 3, 0, 4, 0, 3, 0, 11, 20, 1, 0},                     // cancel an old handle after resubscribing
		{0, 0, 12, 2, 1, 3, 0, 1, 0, 11, 45, 2, 1, 12, 12, 1, 0, 3, 1, 11, 60},     // an event on its way to the relay
		{0, 0, 12, 2, 0, 3, 0, 4, 0, 11, 20, 1, 2, 11, 20, 12, 12, 3, 128, 11, 60}, // a timed-out resubscription can replay
		{3, 0, 24, 2, 1, 3, 0, 1, 6, 1, 6, 11, 20},                                 // bounds
		{0, 12, 12, 0, 24, 2, 0, 3, 0, 1, 6, 6, 0, 11, 60},                         // a slow topic told to exit with events queued
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, ops []byte) {
		synctest.Test(t, func(t *testing.T) { newTopicsWorld(t, ops).run(ops) })
	})
}

var fuzzNodes = []string{"a", "b", "c"}

// The operations, an input's even bytes modulo opCount.
const (
	opSpawnTopic = iota
	opPublish
	opSpawnSubscriber
	opSubscribe
	opCancel
	opExitSubscriber
	opEndTopic
	opPartition
	opHeal
	opKill
	opRestart
	opSleep
	opSlow
	opCount
)

// topicsWorld is the cluster FuzzTopics drives, and what it saw.
type topicsWorld struct {
	t       *testing.T
	c       *proctest.Cluster
	bounded bool // subscribers' mailboxes and links are bounded
	up      map[string]bool
	slots   [2]*generation // each slot's running topic, or nil
	subs    []*fuzzSubscriber

	mu     sync.Mutex
	seed   uint64
	rngs   map[string]*rand.Rand
	slow   map[string]time.Duration // the longest a topic or relay of a node takes over an item
	gens   []*generation            // every topic, by id - 1
	byPID  map[proc.PID]*generation
	taken  map[proc.PID]int64  // the last event each topic took
	relays map[proc.PID]int64  // the last event each relay took, generation included
	demand map[proc.PID][]bool // each topic's Demands, in order
	broken []string
}

// generation is one topic of a slot: the slot's next is spawned once it
// ended, under the same name. Its events are numbered from 1.
type generation struct {
	id        int64
	slot      int
	node      string
	pid       proc.PID
	owner     proc.PID // zero for a topic of the node
	buffer    int
	published int64  // events published to it
	exit      string // the reason it was asked to end with, or ""
	nodeDown  bool   // its node stopped or was killed: a subscriber of that node may see shutdown first
}

// fuzzSubscriber is a process that subscribes, cancels and exits as told:
// each command goes on cmds, and a message wakes it to run what is there.
type fuzzSubscriber struct {
	id    int
	node  string
	addr  proc.Addr[proto.Message]
	cmds  chan func(*proc.Process[proto.Message]) (exit bool)
	alive bool // not told to exit, and its node runs

	// Under topicsWorld.mu.
	streams  map[proc.PID]*fuzzStream
	retired  [2]bool // slots it no longer subscribes to: a subscription may linger
	gaveUp   [2]bool // slots a Subscribe gave up on, whose events may still come
	nodeDown bool    // its node stopped or was killed: a relay of its node may end first, with shutdown
}

// fuzzStream is what one subscription brought: the events from its From,
// and its Down.
type fuzzStream struct {
	sub     *fuzzSubscriber
	from    proc.PID
	slot    int
	byPID   *generation // the topic it was addressed by, by PID
	lo, hi  map[int64]int64
	subs    []pubsub.Subscription
	events  []fuzzEvent
	down    string // the reason of the first Down, or ""
	after   bool   // an event came after a Down
	stopped bool   // cancelled
}

type fuzzEvent struct {
	gen, seq int64
	md       string
	atReturn bool // in the mailbox as the Subscribe that began the stream returned
}

func newTopicsWorld(t *testing.T, ops []byte) *topicsWorld {
	h := fnv.New64a()
	h.Write(ops)
	w := &topicsWorld{
		t:       t,
		bounded: len(ops) > 0 && ops[0]%4 == 3,
		up:      map[string]bool{},
		seed:    h.Sum64(),
		rngs:    map[string]*rand.Rand{},
		slow:    map[string]time.Duration{},
		byPID:   map[proc.PID]*generation{},
		taken:   map[proc.PID]int64{},
		relays:  map[proc.PID]int64{},
		demand:  map[proc.PID][]bool{},
	}
	w.c = proctest.NewWith(t, []proctest.Option{proctest.WithConfig(func(name string, cfg *proc.Config) {
		cfg.Hooks = []proc.Hooks{topicsHooks{w: w, node: name}.hooks()}
		if w.bounded {
			cfg.MaxQueued = 8
		}
	})}, fuzzNodes...)
	for _, n := range fuzzNodes {
		w.up[n] = true
	}
	return w
}

// run carries out ops, makes the cluster whole and quiet, and checks it.
func (w *topicsWorld) run(ops []byte) {
	if len(ops) > 0 {
		ops = ops[1:]
	}
	ops = ops[:min(len(ops), 128)]
	for ; len(ops) >= 2; ops = ops[2:] {
		w.do(ops[0], ops[1])
	}
	for i, n := range fuzzNodes {
		for _, o := range fuzzNodes[i+1:] {
			w.c.Heal(n, o)
		}
	}
	w.mu.Lock()
	clear(w.slow)
	w.mu.Unlock()
	// Past every deadline and every item held; then once more for the
	// commands whose wake-up a full mailbox refused.
	time.Sleep(10 * time.Second)
	for _, s := range w.subs {
		if w.up[s.node] {
			_ = s.addr.Send(w.t.Context(), w.c.Node(s.node), &wrapperspb.StringValue{})
		}
	}
	time.Sleep(10 * time.Second)
	synctest.Wait()
	w.check()
}

// do carries out the operation op with arg.
func (w *topicsWorld) do(op, arg byte) {
	n := fuzzNodes[arg%3]
	switch op % opCount {
	case opSpawnTopic:
		w.spawnTopic(int(arg%2), fuzzNodes[arg/2%3], arg/6%2 == 1, int(arg/12%4))
	case opPublish:
		w.publish(int(arg%2), 1+int(arg/2%4))
	case opSpawnSubscriber:
		w.spawnSubscriber(n)
	case opSubscribe:
		deadline := []time.Duration{5 * time.Second, 5 * time.Second, 3 * time.Millisecond, 30 * time.Millisecond}[arg>>6]
		w.subscribe(arg&15, int(arg>>4&1), arg>>5&1 == 1, deadline)
	case opCancel:
		w.cancel(arg&15, int(arg>>4&1))
	case opExitSubscriber:
		if s := w.subscriber(arg); s != nil {
			w.command(s, func(*proc.Process[proto.Message]) bool { return true })
			s.alive = false
		}
	case opEndTopic:
		w.endTopic(int(arg % 2))
	case opPartition, opHeal:
		if o := fuzzNodes[arg/3%3]; n != o {
			if op%opCount == opPartition {
				w.c.Partition(n, o)
			} else {
				w.c.Heal(n, o)
			}
		}
	case opKill:
		w.kill(n, arg/3%2 == 1)
	case opRestart:
		if !w.up[n] {
			w.c.Restart(n)
			w.up[n] = true
		}
	case opSleep:
		time.Sleep(time.Duration(arg%64+1) * time.Millisecond)
	case opSlow:
		w.mu.Lock()
		w.slow[n] = time.Duration(arg/3%5) * 4 * time.Millisecond
		w.mu.Unlock()
	}
}

func (w *topicsWorld) spawnTopic(slot int, node string, owned bool, buffer int) {
	if w.slots[slot] != nil || !w.up[node] {
		return
	}
	n := w.c.Node(node)
	rec, err := n.Spawn(w.recorder)
	if err != nil {
		w.t.Fatal(err)
	}
	g := &generation{slot: slot, node: node, buffer: buffer}
	cfg := pubsub.Config{Name: "t" + strconv.Itoa(slot), Buffer: buffer, Notify: rec.PID()}
	var topic pubsub.Topic[*wrapperspb.Int64Value]
	if owned {
		spawned := make(chan error, 1)
		owner, err := n.Spawn(func(p *proc.Process[proto.Message]) error {
			var err error
			topic, err = pubsub.SpawnOwned[*wrapperspb.Int64Value](p, cfg)
			spawned <- err
			for err == nil {
				_, err = p.Receive()
			}
			return err
		})
		if err != nil {
			w.t.Fatal(err)
		}
		if err := <-spawned; err != nil {
			return // the last topic of the slot is still on its way out
		}
		g.owner = owner.PID()
	} else if topic, err = pubsub.Spawn[*wrapperspb.Int64Value](n, cfg); err != nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	g.id, g.pid = int64(len(w.gens))+1, topic.Addr().PID()
	w.gens = append(w.gens, g)
	w.byPID[g.pid] = g
	w.slots[slot] = g
}

// publish publishes the slot's topic's next n events from its node, each
// numbered gen<<32 | seq, with "event" in its metadata.
func (w *topicsWorld) publish(slot, n int) {
	g := w.slots[slot]
	if g == nil {
		return
	}
	topic, node := pubsub.TopicOf[*wrapperspb.Int64Value](g.pid), w.c.Node(g.node)
	for range n {
		// Counted before it is sent, so that a count read meanwhile is never
		// short of what the topic took.
		w.mu.Lock()
		g.published++
		seq := g.published
		w.mu.Unlock()
		ctx := proc.WithMetadata(w.t.Context(), proc.Metadata{"event": fmt.Sprintf("%d.%d", g.id, seq)})
		if err := topic.Publish(ctx, node, wrapperspb.Int64(g.id<<32|seq)); err != nil {
			w.mu.Lock()
			g.published--
			w.mu.Unlock()
			return
		}
	}
}

// counts gives the number of events published to each topic of slot.
// Called with w.mu held.
func (w *topicsWorld) counts(slot int) map[int64]int64 {
	m := map[int64]int64{}
	for _, g := range w.gens {
		if g.slot == slot {
			m[g.id] = g.published
		}
	}
	return m
}

func (w *topicsWorld) endTopic(slot int) {
	g := w.slots[slot]
	if g == nil {
		return
	}
	to, reason := g.pid, fmt.Sprintf("exit-%d", g.id)
	if !g.owner.IsZero() {
		to, reason = g.owner, fmt.Sprintf("owner-%d", g.id)
	}
	w.mu.Lock()
	g.exit = reason
	w.mu.Unlock()
	if err := w.c.Node(g.node).Exit(w.t.Context(), to, reason); err != nil {
		w.t.Fatal(err)
	}
	w.slots[slot] = nil
}

func (w *topicsWorld) kill(node string, stop bool) {
	if !w.up[node] {
		return
	}
	for i, g := range w.slots {
		if g != nil && g.node == node {
			w.slots[i] = nil
		}
	}
	// A topic asked to end may not have yet: it ends with shutdown too.
	running := map[proc.PID]bool{}
	for _, i := range w.c.Node(node).Processes() {
		running[i.PID] = true
	}
	w.mu.Lock()
	for _, g := range w.gens {
		g.nodeDown = g.nodeDown || running[g.pid]
	}
	for _, s := range w.subs {
		if s.node == node {
			s.alive, s.nodeDown = false, true
		}
	}
	w.mu.Unlock()
	if stop {
		w.c.Stop(node)
	} else {
		w.c.Kill(node)
	}
	w.up[node] = false
}

func (w *topicsWorld) spawnSubscriber(node string) {
	if !w.up[node] || len(w.subs) == 12 {
		return
	}
	s := &fuzzSubscriber{
		id:      len(w.subs),
		node:    node,
		cmds:    make(chan func(*proc.Process[proto.Message]) bool, 256),
		alive:   true,
		streams: map[proc.PID]*fuzzStream{},
	}
	var opts []proc.SpawnOption
	if w.bounded {
		opts = append(opts, proc.WithMailboxLimit(4))
	}
	addr, err := w.c.Node(node).Spawn(func(p *proc.Process[proto.Message]) error { return w.serve(s, p) }, opts...)
	if err != nil {
		w.t.Fatal(err)
	}
	s.addr = addr
	w.subs = append(w.subs, s)
}

// subscriber is the subscriber arg picks, or nil.
func (w *topicsWorld) subscriber(arg byte) *fuzzSubscriber {
	if len(w.subs) == 0 {
		return nil
	}
	return w.subs[int(arg)%len(w.subs)]
}

// command has s run cmd, if it runs.
func (w *topicsWorld) command(s *fuzzSubscriber, cmd func(*proc.Process[proto.Message]) bool) {
	if !s.alive {
		return
	}
	s.cmds <- cmd
	_ = s.addr.Send(w.t.Context(), w.c.Node(s.node), &wrapperspb.StringValue{})
}

// serve is a subscriber's process: it records what it receives, and runs
// the commands queued for it when woken.
func (w *topicsWorld) serve(s *fuzzSubscriber, p *proc.Process[proto.Message]) error {
	for {
		m, err := p.Receive()
		if err != nil {
			return err
		}
		if _, wake := m.Body.(*wrapperspb.StringValue); !wake {
			w.received(s, m, false)
			continue
		}
		for len(s.cmds) > 0 {
			if (<-s.cmds)(p) {
				return nil
			}
		}
	}
}

// received records m, which s took from its mailbox.
func (w *topicsWorld) received(s *fuzzSubscriber, m proc.Msg[proto.Message], atReturn bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if m.Down != nil {
		for _, st := range s.streams {
			if slices.ContainsFunc(st.subs, func(sub pubsub.Subscription) bool { return sub.Ref == m.Down.Ref }) {
				if st.stopped {
					w.broke("DownLast: subscriber %d received a Down %s after it cancelled", s.id, m.Down.Reason)
				}
				st.down = cmp.Or(st.down, m.Down.Reason)
				return
			}
		}
		w.broke("DownLast: subscriber %d received a Down %s of no subscription", s.id, m.Down.Reason)
		return
	}
	e, ok := m.Body.(*wrapperspb.Int64Value)
	st := s.streams[m.From]
	if !ok {
		return
	}
	if st == nil {
		if g := w.gens[e.GetValue()>>32-1]; !s.gaveUp[g.slot] {
			w.broke("Strays: subscriber %d received event %d.%d from %v, of no subscription", s.id, g.id, e.GetValue()&(1<<32-1), m.From)
		}
		return
	}
	if st.stopped && s.gaveUp[st.slot] {
		return // a later Subscribe may have replayed before its cleanup
	}
	st.after = st.after || st.down != ""
	st.events = append(st.events, fuzzEvent{gen: e.GetValue() >> 32, seq: e.GetValue() & (1<<32 - 1), md: mdString(m.Metadata), atReturn: atReturn})
}

// subscribe has the subscriber arg picks subscribe to slot's topic, by its
// PID or by name, within deadline.
func (w *topicsWorld) subscribe(arg byte, slot int, byPID bool, deadline time.Duration) {
	s := w.subscriber(arg)
	if s == nil {
		return
	}
	var last *generation // the slot's latest topic, running or not
	w.mu.Lock()
	for _, g := range w.gens {
		if g.slot == slot {
			last = g
		}
	}
	lo := w.counts(slot)
	w.mu.Unlock()
	name := "t" + strconv.Itoa(slot)
	topic, addressed := pubsub.Named[*wrapperspb.Int64Value](fuzzNodes[slot], name), (*generation)(nil)
	switch {
	case last != nil && byPID:
		topic, addressed = pubsub.TopicOf[*wrapperspb.Int64Value](last.pid), last
	case last != nil:
		topic = pubsub.Named[*wrapperspb.Int64Value](last.node, name)
	}
	w.command(s, func(p *proc.Process[proto.Message]) bool {
		w.subscribeNow(s, p, slot, topic, addressed, lo, deadline)
		return false
	})
}

func (w *topicsWorld) subscribeNow(s *fuzzSubscriber, p *proc.Process[proto.Message], slot int, topic pubsub.Topic[*wrapperspb.Int64Value], addressed *generation, lo map[int64]int64, deadline time.Duration) {
	w.mu.Lock()
	if s.retired[slot] {
		w.mu.Unlock()
		return
	}
	relays := maps.Clone(w.relays)
	w.mu.Unlock()
	ctx, cancel := context.WithTimeout(proc.WithMetadata(p.Context(), proc.Metadata{"subscriber": strconv.Itoa(s.id)}), deadline)
	sub, err := topic.Subscribe(ctx, p)
	cancel()
	if err != nil {
		w.failed(s, slot, err)
		return
	}
	w.mu.Lock()
	old := s.streams[sub.From]
	st := old
	if st == nil || st.stopped {
		hi := w.counts(slot)
		// A running relay owes its own replay, not events still in flight.
		if last, ok := relays[sub.From]; ok {
			lo = relayCount(last)
			if now := w.relays[sub.From]; now != 0 {
				hi = relayCount(now)
			}
			if w.bounded {
				lo = nil // a gap can leave an older event in the relay's buffer
			}
		}
		st = &fuzzStream{sub: s, from: sub.From, slot: slot, byPID: addressed, lo: lo, hi: hi}
		s.streams[sub.From] = st
	}
	st.subs = append(st.subs, sub)
	began := len(st.subs) == 1
	w.mu.Unlock()
	for {
		m, err := p.ReceiveTimeout(0)
		if err != nil && !errors.Is(err, context.DeadlineExceeded) {
			m, err = p.ReceiveTimeout(0) // an exit comes before queued mail, once
		}
		if err != nil {
			break
		}
		if _, wake := m.Body.(*wrapperspb.StringValue); !wake {
			w.received(s, m, began && m.From == sub.From)
		}
	}
	if old != nil && old.stopped {
		old.subs[0].Cancel(p) // must leave the new subscription alone
	}
}

// relayCount gives the replay bound for the generation the relay serves.
func relayCount(last int64) map[int64]int64 {
	return map[int64]int64{last >> 32: last & (1<<32 - 1)}
}

// failed records a Subscribe that failed: with ErrNoProc, ErrNoConnection,
// its deadline, or as its node stops, which ends its relay too. One that
// gave up may have subscribed all the same, and its events may come: it
// retires the slot.
func (w *topicsWorld) failed(s *fuzzSubscriber, slot int, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	may := []error{proc.ErrNoProc, proc.ErrNoConnection, context.DeadlineExceeded, context.Canceled, proc.ErrNodeStopped}
	if !slices.ContainsFunc(may, func(e error) bool { return errors.Is(err, e) }) {
		w.broke("SubscribeFails: subscriber %d: %v", s.id, err)
	}
	if !errors.Is(err, proc.ErrNoProc) && !errors.Is(err, proc.ErrNoConnection) {
		s.retired[slot], s.gaveUp[slot] = true, true
	}
}

// cancel has the subscriber arg picks cancel its subscriptions to slot.
func (w *topicsWorld) cancel(arg byte, slot int) {
	s := w.subscriber(arg)
	if s == nil {
		return
	}
	w.command(s, func(p *proc.Process[proto.Message]) bool {
		var subs []pubsub.Subscription
		w.mu.Lock()
		for _, st := range s.streams {
			if st.slot == slot && !st.stopped {
				st.stopped = true
				subs = append(subs, st.subs...)
			}
		}
		w.mu.Unlock()
		for _, sub := range subs {
			sub.Cancel(p)
		}
		// Resubscribe only when no old event could be mistaken for replay.
		w.mu.Lock()
		for _, g := range w.gens {
			if g.slot == slot && g.published > 0 {
				s.retired[slot] = true
			}
		}
		w.mu.Unlock()
		return false
	})
}

// recorder is a topic's Notify: it records the Demands it receives.
func (w *topicsWorld) recorder(p *proc.Process[proto.Message]) error {
	for {
		m, err := p.Receive()
		if err != nil {
			return err
		}
		if d, ok := m.Body.(*pubsubv1.Demand); ok {
			w.mu.Lock()
			if len(m.Metadata) > 0 {
				w.broke("Demand: a Demand with metadata%s", mdString(m.Metadata))
			}
			w.demand[m.From] = append(w.demand[m.From], d.GetSubscribed())
			w.mu.Unlock()
		}
	}
}

// topicsHooks records the last event each topic or relay takes, and holds each
// item a topic or relay takes, and each it sends, as long as its node's
// slowness says.
type topicsHooks struct {
	w    *topicsWorld
	node string
}

func (h topicsHooks) OnReceive(r proc.ReceiveInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
	if r.Label != "pubsub.topic" && r.Label != "pubsub.relay" {
		return md, nil
	}
	w := h.w
	w.mu.Lock()
	if e, ok := r.Body.(*wrapperspb.Int64Value); ok {
		if r.Label == "pubsub.topic" {
			w.taken[r.PID] = e.GetValue() & (1<<32 - 1)
		} else {
			w.relays[r.PID] = e.GetValue()
		}
	} else if _, seen := w.relays[r.PID]; !seen && r.Label == "pubsub.relay" {
		w.relays[r.PID] = 0
	}
	w.mu.Unlock()
	h.hold("take " + r.PID.String())
	return md, nil
}

func (h topicsHooks) OnSend(s proc.SendInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
	if s.FromLabel == "pubsub.topic" || s.FromLabel == "pubsub.relay" {
		h.hold("send " + s.From.String())
	}
	return md, nil
}

// hooks are h's, for a node's Config.
func (h topicsHooks) hooks() proc.Hooks {
	return proc.Hooks{OnReceive: h.OnReceive, OnSend: h.OnSend}
}

// hold sleeps for a random time below the node's slowness, from the
// stream key names.
func (h topicsHooks) hold(key string) {
	h.w.mu.Lock()
	d := h.w.slow[h.node]
	if d > 0 {
		d = h.w.draw(key, d)
	}
	h.w.mu.Unlock()
	time.Sleep(d)
}

// draw is a random duration below n from the stream key names, seeded from
// the input. Called with w.mu held.
func (w *topicsWorld) draw(key string, n time.Duration) time.Duration {
	r, ok := w.rngs[key]
	if !ok {
		h := fnv.New64a()
		h.Write([]byte(key))
		r = rand.New(rand.NewPCG(w.seed, h.Sum64()))
		w.rngs[key] = r
	}
	return time.Duration(r.Int64N(int64(n)))
}

// broke records a promise broken, named first. Called with w.mu held.
func (w *topicsWorld) broke(format string, args ...any) {
	w.broken = append(w.broken, fmt.Sprintf(format, args...))
}

// live reports whether st is a subscription still on: its subscriber runs,
// and it was neither cancelled nor ended. Called with w.mu held.
func (w *topicsWorld) live(st *fuzzStream) bool {
	return st.sub.alive && !st.stopped && st.down == ""
}

// genOf is the topic st's events came from, or would have. Called with w.mu
// held.
func (w *topicsWorld) genOf(st *fuzzStream) *generation {
	switch {
	case len(st.events) > 0:
		return w.gens[st.events[0].gen-1]
	case w.byPID[st.from] != nil:
		return w.byPID[st.from]
	case st.byPID != nil:
		return st.byPID
	}
	for _, g := range w.gens {
		if g.slot == st.slot && st.down != "" && st.down == g.exit {
			return g
		}
	}
	if w.live(st) {
		return w.slots[st.slot]
	}
	return nil
}

// downMay reports whether a Down of st may say reason: noconnection, its
// topic's own, or shutdown from a relay of a node that went down. Called with
// w.mu held.
func (w *topicsWorld) downMay(st *fuzzStream, g *generation, reason string) bool {
	if reason == proc.ReasonNoConnection || st.sub.nodeDown && reason == proc.ReasonShutdown && w.byPID[st.from] == nil {
		return true
	}
	return slices.ContainsFunc(w.gens, func(h *generation) bool {
		return (g == nil || h == g) && h.slot == st.slot && (reason == h.exit || h.nodeDown && reason == proc.ReasonShutdown)
	})
}

// checkStream checks what one subscription brought. Called with w.mu held.
func (w *topicsWorld) checkStream(st *fuzzStream, g *generation) {
	who := fmt.Sprintf("subscriber %d's subscription from %v", st.sub.id, st.from)
	ev := st.events
	for i, e := range ev {
		if want := fmt.Sprintf(" event=%d.%d", e.gen, e.seq); e.md != want {
			w.broke("InOrder: %s: event %d.%d has the metadata%q, not%q", who, e.gen, e.seq, e.md, want)
		}
		switch {
		case i == 0:
		case e.gen != ev[0].gen:
			w.broke("InOrder: %s: events of topics %d and %d", who, ev[0].gen, e.gen)
		case e.seq <= ev[i-1].seq:
			w.broke("InOrder: %s: event %d after %d", who, e.seq, ev[i-1].seq)
		case !w.bounded && e.seq != ev[i-1].seq+1:
			w.broke("InOrder: %s: event %d after %d, those between missed", who, e.seq, ev[i-1].seq)
		}
	}
	if st.after {
		w.broke("DownLast: %s: an event after its Down", who)
	}
	if st.down != "" && !w.downMay(st, g, st.down) {
		w.broke("DownLast: %s: a Down %s", who, st.down)
	}
	if g == nil {
		return
	}
	if w.live(st) && w.slots[g.slot] != g {
		w.broke("DownLast: %s: no Down, and topic %d ended", who, g.id)
	}
	b := int64(g.buffer)
	kept := func(n int64) int64 { return n - min(b, n) + 1 } // the first event kept of n
	hi := st.hi[g.id]
	if len(ev) > 0 {
		f := ev[0].seq
		if !w.bounded && f > kept(hi) {
			w.broke("KeptFirst: %s: its first event is %d; sender for topic %d kept from %d when Subscribe returned", who, f, g.id, kept(hi))
		}
		if lo := st.lo[g.id]; lo > 0 {
			if f < kept(lo) {
				w.broke("KeptFirst: %s: its first event is %d; sender for topic %d kept from %d before Subscribe", who, f, g.id, kept(lo))
			}
			for _, e := range ev {
				if e.seq <= lo && !e.atReturn {
					w.broke("KeptFirst: %s: event %d, kept before Subscribe, came after it returned", who, e.seq)
					break
				}
			}
		}
	}
	// Every event the topic took after it is there: up to its last, which
	// a Down with its reason follows, or once quiet.
	ended := st.down != "" && st.down == g.exit
	if w.bounded || !ended && (!w.live(st) || w.slots[g.slot] != g) {
		return
	}
	last := w.taken[g.pid]
	switch {
	case len(ev) > 0 && ev[len(ev)-1].seq != last:
		w.broke("NoneMissed: %s: its last event is %d, topic %d's %d", who, ev[len(ev)-1].seq, g.id, last)
	case len(ev) == 0 && last > 0 && (b > 0 || last > hi):
		w.broke("NoneMissed: %s: no event, of the %d topic %d took", who, last, g.id)
	}
}

// check checks, once quiet, every subscription, and each topic's and
// relay's subscribers and demand.
func (w *topicsWorld) check() {
	inspected := map[proc.PID]int{} // subscribers, by topic and relay
	var relays []proc.PID
	for _, node := range fuzzNodes {
		if !w.up[node] {
			continue
		}
		n := w.c.Node(node)
		for _, i := range n.Processes() {
			if i.Label != "pubsub.topic" && i.Label != "pubsub.relay" {
				continue
			}
			info, err := n.Inspect(w.t.Context(), i.PID)
			if err != nil {
				w.t.Fatalf("inspect %s %v once quiet: %v", i.Label, i.PID, err)
			}
			inspected[i.PID], _ = strconv.Atoi(info["subscribers"])
			if i.Label == "pubsub.relay" {
				relays = append(relays, i.PID)
			}
		}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	want := map[proc.PID]map[int]bool{} // live subscribers, by topic and relay
	relayOf := map[proc.PID]*generation{}
	liveOf := map[*generation][]string{} // the live subscriptions, said
	for _, s := range w.subs {
		for _, st := range s.streams {
			g := w.genOf(st)
			w.checkStream(st, g)
			if !w.live(st) {
				continue
			}
			if want[st.from] == nil {
				want[st.from] = map[int]bool{}
			}
			want[st.from][s.id] = true
			said := fmt.Sprintf("subscriber %d on %s", s.id, s.node)
			if w.byPID[st.from] == nil {
				relayOf[st.from] = g
				said += fmt.Sprintf(" through %v, which has %d", st.from, inspected[st.from])
			}
			liveOf[g] = append(liveOf[g], said)
		}
	}
	for _, g := range w.slots {
		if g == nil {
			continue
		}
		n := len(want[g.pid])
		for _, of := range relayOf {
			if of == g {
				n++
			}
		}
		got, ok := inspected[g.pid]
		switch {
		case !ok:
			w.broke("Subscribers: topic %d does not run", g.id)
		case got != n:
			w.broke("Subscribers: topic %d has %d subscribers, %d live: %s", g.id, got, n, strings.Join(liveOf[g], "; "))
		}
		if d := w.demand[g.pid]; (len(d) > 0 && d[len(d)-1]) != (got > 0) {
			w.broke("Demand: topic %d last notified %v, with %d subscribers", g.id, d, got)
		}
	}
	for _, r := range relays {
		if got := inspected[r]; got != len(want[r]) {
			w.broke("Subscribers: relay %v has %d subscribers, %d live", r, got, len(want[r]))
		}
	}
	for r := range relayOf {
		if _, ok := inspected[r]; !ok {
			w.broke("Subscribers: relay %v of a live subscription does not run", r)
		}
	}
	for _, g := range w.gens {
		// Each was in the topic's mailbox before it was told to end, if it was.
		if last := w.taken[g.pid]; last != g.published {
			w.broke("NoneMissed: topic %d took %d of the %d events published to it", g.id, last, g.published)
		}
		for i, d := range w.demand[g.pid] {
			if d != (i%2 == 0) {
				w.broke("Demand: topic %d notified %v", g.id, w.demand[g.pid])
				break
			}
		}
	}
	if len(w.broken) > 0 {
		w.t.Fatalf("%q", w.broken)
	}
}
