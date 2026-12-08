package pubsub_test

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync/atomic"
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

// Subscribers of a topic on another node share a relay on theirs: the
// topic has one subscriber for the node, and sends each event there once.
// Guards I01, I02, I04, I08, I09.
func TestRemoteSubscribersShareARelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		topic := spawn(t, a, pubsub.Config{Buffer: 3}, proc.WithName("events"))
		publish(t, a, topic, 1, 2, 3, 4)

		remote := pubsub.Named[*wrapperspb.Int64Value]("a", "events")
		l1 := listen(t, b, remote)
		l1.expect(t, "2", "3", "4")
		l2 := listen(t, b, remote) // what the relay kept
		l2.expect(t, "2", "3", "4")
		local := listen(t, a, topic)
		local.expect(t, "2", "3", "4")

		publish(t, b, remote, 5) // from the other node, as well
		for _, l := range []*listener{l1, l2, local} {
			l.expect(t, "5")
			l.quiet(t)
		}

		relay, ok := b.Whereis("pubsub:{events@a}")
		if !ok {
			t.Fatal("no relay on b")
		}
		if l1.sub.From != relay || l2.sub.From != relay || local.sub.From != topic.Addr().PID() {
			t.Fatalf("events from %v, %v, %v; want the relay %v, and the topic %v", l1.sub.From, l2.sub.From, local.sub.From, relay, topic.Addr().PID())
		}
		if got := inspect(t, a, topic.Addr().PID(), "subscribers"); got != "2" {
			t.Fatalf("topic subscribers %s, want 2: the relay and the local one", got)
		}
		info, err := b.Inspect(ctx(t), relay)
		if err != nil {
			t.Fatal(err)
		}
		if info["subscribers"] != "2" || info["kept"] != "3" || info["published"] != "4" || info["upstream"] != "{events@a}" {
			t.Fatalf("relay inspect %v", info)
		}
		if p, ok := b.Process(relay); !ok || p.Label != "pubsub.relay" {
			t.Fatalf("relay label %q, want pubsub.relay", p.Label)
		}

		// The relay ends with the last of its subscribers, and the topic forgets it.
		l1.cancel(t, b)
		l2.cancel(t, b)
		eventually(t, "the relay to end", func() bool { _, ok := b.Whereis("pubsub:{events@a}"); return !ok })
		eventually(t, "the topic to forget the relay", func() bool { return inspect(t, a, topic.Addr().PID(), "subscribers") == "1" })
	})
}

// A topic addressed by its name and by its PID gets a relay for each.
// Guards I04.
func TestATopicByNameAndByPIDGetsTwoRelays(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		topic := spawn(t, a, pubsub.Config{}, proc.WithName("events"))
		byName := listen(t, b, pubsub.Named[*wrapperspb.Int64Value]("a", "events"))
		byPID := listen(t, b, pubsub.TopicOf[*wrapperspb.Int64Value](topic.Addr().PID()))
		if byName.sub.From == byPID.sub.From {
			t.Fatal("one relay for both addresses")
		}
		if got := inspect(t, a, topic.Addr().PID(), "subscribers"); got != "2" {
			t.Fatalf("topic subscribers %s, want 2 relays", got)
		}
		publish(t, a, topic, 1)
		byName.expect(t, "1")
		byPID.expect(t, "1")
	})
}

// slowRelay holds a relay for a second on each event it takes from its topic.
var slowRelay = proc.Hooks{OnReceive: func(r proc.ReceiveInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
	if r.Label == "pubsub.relay" && r.From.Node == "a" && r.Body != nil {
		time.Sleep(time.Second)
	}
	return md, nil
}}

// slowEvents holds a topic for a while on each event it sends.
var slowEvents = proc.Hooks{OnSend: func(s proc.SendInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
	if _, ok := s.Body.(*wrapperspb.Int64Value); ok && s.FromLabel == "pubsub.topic" {
		time.Sleep(10 * time.Millisecond)
	}
	return md, nil
}}

// Through a relay, as on the topic's own node, the events the topic keeps
// are in the subscriber's mailbox when Subscribe returns: the relay's first
// subscriber's too, for which the relay subscribes to the topic.
// Guards I01, I02.
func TestRemoteSubscriberHasTheKeptEventsWhenSubscribeReturns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// The relay is slow to take the topic's events, so they are in the
		// subscriber's mailbox only if Subscribe waited for them; the topic
		// is slow to send them, so they reach the relay before its answer
		// only if the topic sent them first.
		slow := proctest.WithConfig(func(name string, cfg *proc.Config) {
			cfg.Hooks = map[string][]proc.Hooks{"a": {slowEvents}, "b": {slowRelay}}[name]
		})
		c := proctest.NewWith(t, []proctest.Option{slow}, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		topic := spawn(t, a, pubsub.Config{Buffer: 2}, proc.WithName("events"))
		publish(t, a, topic, 1, 2, 3)
		got := make(chan []int64, 1)
		if _, err := b.Spawn(func(p *proc.Process[*wrapperspb.Int64Value]) error {
			if _, err := pubsub.Named[*wrapperspb.Int64Value]("a", "events").Subscribe(ctx(t), p); err != nil {
				return err
			}
			var ns []int64
			for {
				m, err := p.ReceiveTimeout(0)
				if err != nil {
					break
				}
				ns = append(ns, m.Body.GetValue())
			}
			got <- ns
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if ns := within(t, got, "events"); !slices.Equal(ns, []int64{2, 3}) {
			t.Fatalf("in the mailbox when Subscribe returned: %v, want [2 3]", ns)
		}
	})
}

// Guards I05.
func TestRemoteSubscribersSeeTheTopicEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		topic := spawn(t, a, pubsub.Config{}, proc.WithName("events"))
		l := listen(t, b, pubsub.Named[*wrapperspb.Int64Value]("a", "events"))
		if err := a.Exit(ctx(t), topic.Addr(), "bye"); err != nil {
			t.Fatal(err)
		}
		l.expect(t, "down bye")
	})
}

// Guards I05.
func TestRemoteSubscribersSeeTheTopicsNodeGo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		spawn(t, a, pubsub.Config{}, proc.WithName("events"))
		l := listen(t, b, pubsub.Named[*wrapperspb.Int64Value]("a", "events"))
		c.Partition("a", "b")
		l.expect(t, "down "+proc.ReasonNoConnection)
	})
}

// A topic whose node cannot reach the relay's as it monitors the relay drops
// it, though its answer goes by the next dial: the relay's link to the
// topic's node is cut too (proc's I38), so its subscriber sees the relay
// end, rather than wait for events the topic no longer sends.
// Guards I04, I08.
func TestARelayItsTopicCannotReachEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var refuse atomic.Bool // a's next dial to b fails
		once := proctest.WithConfig(func(name string, cfg *proc.Config) {
			if name != "a" {
				return
			}
			next := cfg.Resolver
			cfg.Resolver = proc.ResolverFunc(func(ctx context.Context, node string) (string, error) {
				if node == "b" && refuse.CompareAndSwap(true, false) {
					return "", errors.New("no route to b")
				}
				return next.Resolve(ctx, node)
			})
		})
		c := proctest.NewWith(t, []proctest.Option{once}, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		topic := spawn(t, a, pubsub.Config{})
		c.Partition("a", "b") // no link either way: the topic's monitor dials
		c.Heal("a", "b")
		refuse.Store(true)
		got := make(chan string, 1)
		if _, err := b.Spawn(func(p *proc.Process[proto.Message]) error {
			if _, err := topic.Subscribe(ctx(t), p); errors.Is(err, proc.ErrNoConnection) {
				got <- "no connection"
				return nil
			} else if err != nil {
				got <- "subscribe: " + err.Error()
				return nil
			}
			m, err := p.Receive()
			if err != nil {
				return err
			}
			if m.Down != nil {
				got <- "down " + m.Down.Reason
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		// b ends the session as its link is cut: the relay's call fails with
		// it, or the relay ends once it has answered.
		g := within(t, got, "the relay's end")
		if g != "down "+proc.ReasonNoConnection && g != "no connection" {
			t.Fatalf("got %q", g)
		}
		if refuse.Load() {
			t.Fatal("a never dialed b")
		}
	})
}

// A relay subscribes to its topic within the time its first subscriber has:
// when the subscriber gives up, so does the relay, and it ends.
func TestRelayGivesUpWithItsFirstSubscriber(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		b := c.Node("b")
		slowTopic(t, c.Node("a"), "slow") // never answers
		done := make(chan error, 1)
		if _, err := b.Spawn(func(p *proc.Process[proto.Message]) error {
			c, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
			defer cancel()
			_, err := pubsub.Named[*wrapperspb.Int64Value]("a", "slow").Subscribe(c, p)
			done <- err
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := within(t, done, "answer to Subscribe"); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Subscribe: %v, want DeadlineExceeded", err)
		}
		eventually(t, "the relay to end", func() bool { _, ok := b.Whereis("pubsub:{slow@a}"); return !ok })
	})
}

// A relay that fails to subscribe to its topic answers its first subscriber
// with the error and ends. Subscribers queued behind the first start
// another relay, which tries again.
// Guards I06, I09.
func TestSubscribersQueuedOnAFailedRelayStartAnother(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		b := c.Node("b")
		held, answer := slowTopic(t, c.Node("a"), "flaky")
		topic := pubsub.Named[*wrapperspb.Int64Value]("a", "flaky")

		type result struct {
			sub pubsub.Subscription
			err error
		}
		subscribe := func() <-chan result {
			done := make(chan result, 1)
			if _, err := b.Spawn(func(p *proc.Process[proto.Message]) error {
				s, err := topic.Subscribe(t.Context(), p) // no deadline: the relay waits as long as it takes
				done <- result{s, err}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			return done
		}

		first := subscribe()
		within(t, held, "the relay's Subscribe")
		relay, ok := b.Whereis("pubsub:{flaky@a}")
		if !ok {
			t.Fatal("no relay")
		}
		second := subscribe()
		eventually(t, "the second Subscribe to queue on the relay", func() bool {
			info, ok := b.Process(relay)
			return ok && info.Mailbox.Depth == 1
		})

		answer <- errors.New("not yet")
		r := within(t, first, "the first's answer")
		if re, ok := errors.AsType[*proc.RemoteError](r.err); !ok || re.Msg != "not yet" {
			t.Fatalf("first: %v, want the topic's error", r.err)
		}
		within(t, held, "the second relay's Subscribe")
		answer <- nil
		r = within(t, second, "the second's answer")
		if r.err != nil {
			t.Fatalf("second: %v", r.err)
		}
		if r.sub.From == relay || r.sub.From.Node != "b" {
			t.Fatalf("second subscribed through %v, want a new relay on b", r.sub.From)
		}
	})
}

// holdNote holds a relay's note to itself, which it sends once its topic
// answered, for a second, after telling noting.
type holdNote struct {
	noting chan<- struct{}
}

func (h holdNote) OnSend(s proc.SendInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
	if _, ok := s.Body.(*pubsubv1.Subscribed); ok && s.FromLabel == "pubsub.relay" && s.To == s.From {
		h.noting <- struct{}{}
		time.Sleep(time.Second)
	}
	return md, nil
}

// A relay whose topic ends before it has handed on the kept events answers
// its waiting subscribers all the same, once it has: they get the events,
// then the Down with the topic's reason.
// Guards I02, I05, I07.
func TestARelayAnswersItsSubscribersWhenItsTopicEndsFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		noting := make(chan struct{}, 1)
		hold := proctest.WithConfig(func(name string, cfg *proc.Config) {
			if name == "b" {
				cfg.Hooks = []proc.Hooks{{OnSend: holdNote{noting: noting}.OnSend}}
			}
		})
		c := proctest.NewWith(t, []proctest.Option{hold}, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		topic := spawn(t, a, pubsub.Config{Buffer: 2}, proc.WithName("events"))
		publish(t, a, topic, 1, 2)
		exited := make(chan error, 1)
		go func() {
			<-noting
			exited <- a.Exit(t.Context(), topic.Addr(), "bye")
		}()
		l := listen(t, b, pubsub.Named[*wrapperspb.Int64Value]("a", "events"))
		if err := <-exited; err != nil {
			t.Fatal(err)
		}
		l.expect(t, "1", "2", "down bye")
	})
}

// A topic keeps up to math.MaxInt32 events, which is what it tells its
// relays: the wire's uint32 holds it.
// Guards I01, I02.
func TestABufferAboveTheWiresIsTheMost(t *testing.T) {
	if strconv.IntSize < 64 {
		t.Skip("an int holds no Buffer above the wire's")
	}
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		shift := 32
		topic := spawn(t, a, pubsub.Config{Buffer: 1 << shift}, proc.WithName("events"))
		publish(t, a, topic, 1, 2)
		named := pubsub.Named[*wrapperspb.Int64Value]("a", "events")
		listen(t, b, named).expect(t, "1", "2")
		listen(t, b, named).expect(t, "1", "2") // from what the relay kept
	})
}

// holdRelay holds each message a relay sends for d.
type holdRelay struct {
	d time.Duration
}

func (h holdRelay) OnSend(s proc.SendInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
	if s.FromLabel == "pubsub.relay" {
		time.Sleep(h.d)
	}
	return md, nil
}

// A relay subscribing by a name of another node monitors the process its
// call reaches: one that takes the name between the two is the topic whose
// reason the subscribers see.
// Guards I05.
func TestARelayMonitorsTheTopicItsCallReaches(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hold := proctest.WithConfig(func(name string, cfg *proc.Config) {
			if name == "b" {
				cfg.Hooks = []proc.Hooks{{OnSend: holdRelay{d: time.Second}.OnSend}}
			}
		})
		c := proctest.NewWith(t, []proctest.Option{hold}, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		spawned := make(chan error, 1)
		go func() {
			time.Sleep(500 * time.Millisecond)
			_, err := pubsub.Spawn[*wrapperspb.Int64Value](a, pubsub.Config{}, proc.WithName("events"))
			spawned <- err
		}()
		l := listen(t, b, pubsub.Named[*wrapperspb.Int64Value]("a", "events"))
		if err := within(t, spawned, "the topic"); err != nil {
			t.Fatal(err)
		}
		topic, _ := a.Whereis("events")
		publish(t, a, pubsub.TopicOf[*wrapperspb.Int64Value](topic), 1)
		l.expect(t, "1")
		if err := a.Exit(ctx(t), topic, "closing"); err != nil {
			t.Fatal(err)
		}
		l.expect(t, "down closing")
	})
}

// A relay hands on only its topic's events: one sent to it by another
// process is dropped.
// Guards I12.
func TestARelayHandsOnOnlyItsTopicsEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		topic := spawn(t, a, pubsub.Config{}, proc.WithName("events"))
		l := listen(t, b, pubsub.Named[*wrapperspb.Int64Value]("a", "events"))
		if err := proc.AddrOf[*wrapperspb.Int64Value](l.sub.From).Send(ctx(t), b, wrapperspb.Int64(7)); err != nil {
			t.Fatal(err)
		}
		publish(t, a, topic, 1)
		l.expect(t, "1")
		l.quiet(t)
	})
}

// A relay subscribing by a name of another node looks it up again when the
// process it found ends before its call: the name's next holder is the
// topic.
// Guards I05, I06.
func TestARelayLooksUpANameAgainWhenItsHolderEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hold := proctest.WithConfig(func(name string, cfg *proc.Config) {
			if name == "b" {
				cfg.Hooks = []proc.Hooks{{OnSend: holdRelay{d: 400 * time.Millisecond}.OnSend}}
			}
		})
		c := proctest.NewWith(t, []proctest.Option{hold}, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		first := spawn(t, a, pubsub.Config{}, proc.WithName("events"))
		next := make(chan error, 1)
		go func() {
			// Between the relay's Lookup, sent at 400ms, and its Subscribe,
			// at 800ms.
			time.Sleep(600 * time.Millisecond)
			if err := a.Exit(t.Context(), first.Addr().PID(), "bye"); err != nil {
				next <- err
				return
			}
			if _, err := a.Wait(t.Context(), first.Addr().PID()); err != nil && !errors.Is(err, proc.ErrNoProc) {
				next <- err
				return
			}
			_, err := pubsub.Spawn[*wrapperspb.Int64Value](a, pubsub.Config{}, proc.WithName("events"))
			next <- err
		}()
		l := listen(t, b, pubsub.Named[*wrapperspb.Int64Value]("a", "events"))
		if err := within(t, next, "the next topic"); err != nil {
			t.Fatal(err)
		}
		topic, _ := a.Whereis("events")
		if topic == first.Addr().PID() {
			t.Fatal("the first topic runs")
		}
		publish(t, a, pubsub.TopicOf[*wrapperspb.Int64Value](topic), 1)
		l.expect(t, "1")
	})
}

// countSubscribes counts the Subscribe calls the topics of a node take.
type countSubscribes struct {
	n *atomic.Int32
}

func (c countSubscribes) OnReceive(r proc.ReceiveInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
	if _, ok := r.Body.(*pubsubv1.Subscribe); ok && r.Label == "pubsub.topic" {
		c.n.Add(1)
	}
	return md, nil
}

// A relay subscribes to its topic once, for its first subscriber: the
// node's later ones are its own.
// Guards I09.
func TestARelaySubscribesToItsTopicOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var n atomic.Int32
		count := proctest.WithConfig(func(name string, cfg *proc.Config) {
			if name == "a" {
				cfg.Hooks = []proc.Hooks{{OnReceive: countSubscribes{n: &n}.OnReceive}}
			}
		})
		c := proctest.NewWith(t, []proctest.Option{count}, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		spawn(t, a, pubsub.Config{}, proc.WithName("events"))
		named := pubsub.Named[*wrapperspb.Int64Value]("a", "events")
		listen(t, b, named)
		listen(t, b, named)
		if got := n.Load(); got != 1 {
			t.Fatalf("the topic took %d Subscribes, want 1", got)
		}
	})
}

// A relay outlives the subscribers that leave while another stays: one
// that exits, and one that cancels a subscription under both its Refs,
// the second Cancel finding it gone.
// Guards I13.
func TestARelayOutlivesTheSubscribersThatLeave(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		topic := spawn(t, a, pubsub.Config{}, proc.WithName("events"))
		named := pubsub.Named[*wrapperspb.Int64Value]("a", "events")
		l := listen(t, b, named)
		left := make(chan error, 2)
		if _, err := b.Spawn(func(p *proc.Process[proto.Message]) error {
			_, err := named.Subscribe(ctx(t), p)
			left <- err
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := b.Spawn(func(p *proc.Process[proto.Message]) error {
			left <- subscribeTwiceAndCancel(t, p, named)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if err := within(t, left, "a subscriber leaving"); err != nil {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		publish(t, a, topic, 1)
		l.expect(t, "1")
		if s := inspect(t, b, l.sub.From, "subscribers"); s != "1" {
			t.Fatalf("the relay has %s subscribers, want 1", s)
		}
	})
}

// holdUpstream holds a relay's Subscribe to its topic for a second, and
// slows the relay's taking of the topic's events, as slowRelay does.
var holdUpstream = proc.Hooks{OnReceive: slowRelay.OnReceive, OnSend: func(s proc.SendInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
	if _, ok := s.Body.(*pubsubv1.Subscribe); ok && s.FromLabel == "pubsub.relay" {
		time.Sleep(time.Second)
	}
	return md, nil
}}

// A relay answers its subscribers on its own note alone: a Subscribed from
// another process, ahead of the topic's kept events, answers none.
// Guards I01, I02, I09, I12.
func TestARelayAnswersOnItsOwnNoteAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hold := proctest.WithConfig(func(name string, cfg *proc.Config) {
			if name == "b" {
				cfg.Hooks = []proc.Hooks{holdUpstream}
			}
		})
		c := proctest.NewWith(t, []proctest.Option{hold}, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		topic := spawn(t, a, pubsub.Config{Buffer: 2}, proc.WithName("events"))
		publish(t, a, topic, 1, 2)
		named := pubsub.Named[*wrapperspb.Int64Value]("a", "events")
		got := make(chan []int64, 1)
		if _, err := b.Spawn(func(p *proc.Process[*wrapperspb.Int64Value]) error {
			if _, err := named.Subscribe(ctx(t), p); err != nil {
				return err
			}
			var ns []int64
			for {
				m, err := p.ReceiveTimeout(0)
				if err != nil {
					break
				}
				ns = append(ns, m.Body.GetValue())
			}
			got <- ns
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(500 * time.Millisecond) // the relay's Subscribe is held
		relay, ok := b.Whereis("pubsub:" + named.Addr().String())
		if !ok {
			t.Fatal("no relay")
		}
		if err := proc.AddrOf[proto.Message](relay).Send(ctx(t), b, &pubsubv1.Subscribed{}); err != nil {
			t.Fatal(err)
		}
		if ns := within(t, got, "events"); !slices.Equal(ns, []int64{1, 2}) {
			t.Fatalf("in the mailbox when Subscribe returned: %v, want [1 2]", ns)
		}
	})
}
