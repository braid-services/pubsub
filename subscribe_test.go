package pubsub_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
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

// Guards I06.
func TestSubscribeErrors(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b", "c")
		a, b := c.Node("a"), c.Node("b")
		topic := spawn(t, a, pubsub.Config{Name: "events"})
		nope := pubsub.Named[*wrapperspb.Int64Value]("a", "nope")
		strs := pubsub.Named[*wrapperspb.StringValue]("a", "events")
		c.Partition("b", "c")
		unreachable := pubsub.Named[*wrapperspb.Int64Value]("c", "events")
		for _, tc := range []struct {
			name string
			err  error
			want error
		}{
			{"no topic", subscribeFrom[proto.Message](t, a, nope), proc.ErrNoProc},
			{"no topic, through a relay", subscribeFrom[proto.Message](t, b, nope), proc.ErrNoProc},
			{"a node it cannot reach", subscribeFrom[proto.Message](t, b, unreachable), proc.ErrNoConnection},
			{"a mailbox of another type", subscribeFrom[*wrapperspb.StringValue](t, a, topic), proc.ErrType},
			{"a topic of another type", subscribeFrom[proto.Message](t, a, strs), proc.ErrType},
			{"a topic of another type, through a relay", subscribeFrom[proto.Message](t, b, strs), proc.ErrType},
		} {
			if !errors.Is(tc.err, tc.want) {
				t.Errorf("%s: %v, want %v", tc.name, tc.err, tc.want)
			}
		}
		eventually(t, "the relays to end", func() bool {
			_, ok := findRelay(b)
			return !ok
		})
		eventually(t, "the topic to forget who subscribed to the wrong type", func() bool {
			return inspect(t, a, topic.Addr().PID(), "subscribers") == "0"
		})
	})
}

// A subscriber whose ctx ends before the topic answers tells the topic to
// forget it, in case the topic takes the request later.
// Guards I08.
func TestSubscribeThatGivesUpUnsubscribes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		got := make(chan proto.Message, 2)
		if _, err := a.Spawn(func(p *proc.Process[proto.Message]) error {
			for { // a topic too slow to answer
				m, err := p.Receive()
				if err != nil {
					return err
				}
				got <- m.Body
			}
		}, proc.WithName("slow")); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		if _, err := a.Spawn(func(p *proc.Process[proto.Message]) error {
			c, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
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
		if _, ok := within(t, got, "Subscribe").(*pubsubv1.Subscribe); !ok {
			t.Fatal("want the Subscribe first")
		}
		if _, ok := within(t, got, "Unsubscribe").(*pubsubv1.Unsubscribe); !ok {
			t.Fatal("want an Unsubscribe after it")
		}
	})
}

// A process that subscribes twice gets each event once, with a Ref for each
// Subscribe. Cancel ends the subscription, and the other Ref's Down comes
// when From ends: the topic, or the relay, which ends with the
// subscription it stood for.
// Guards I02, I08, I09, I11.
func TestASecondSubscribeIsTheSameSubscription(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		for _, at := range []string{"a", "b"} {
			name := "events-" + at
			topic := spawn(t, a, pubsub.Config{Name: name, Buffer: 1})
			publish(t, a, topic, 1)
			got := make(chan string, 8)
			p, err := c.Node(at).Spawn(func(p *proc.Process[proto.Message]) error {
				named := pubsub.Named[*wrapperspb.Int64Value]("a", name)
				first, err := named.Subscribe(ctx(t), p)
				if err != nil {
					return err
				}
				second, err := named.Subscribe(ctx(t), p)
				if err != nil {
					return err
				}
				got <- fmt.Sprintf("refs differ %v, from the same %v", first.Ref != second.Ref, first.From == second.From)
				for {
					m, err := p.Receive()
					if err != nil {
						return err
					}
					switch {
					case m.Down != nil && m.Down.Ref == second.Ref:
						got <- "down second " + m.Down.Reason
					case m.Down != nil:
						got <- "down " + m.Down.Reason
					case m.From == first.From:
						got <- fmt.Sprint(m.Body.(*wrapperspb.Int64Value).GetValue())
					default:
						first.Cancel(p)
						got <- "cancelled"
					}
				}
			})
			if err != nil {
				t.Fatal(err)
			}
			expect := func(want ...string) {
				t.Helper()
				for _, w := range want {
					if g := within(t, got, w); g != w {
						t.Fatalf("on %s: %q, want %q", at, g, w)
					}
				}
			}
			expect("refs differ true, from the same true", "1")
			publish(t, a, topic, 2)
			expect("2")
			if err := p.Send(ctx(t), a, wrapperspb.String("cancel")); err != nil {
				t.Fatal(err)
			}
			expect("cancelled")
			if at == "b" {
				expect("down second " + proc.ReasonNormal) // the relay's last subscriber left
				continue
			}
			publish(t, a, topic, 3)
			if err := a.Exit(ctx(t), topic.Addr(), "bye"); err != nil {
				t.Fatal(err)
			}
			expect("down second bye")
		}
	})
}

// Either Ref ends a subscription, but neither ends the one after it.
// Guards I08.
func TestOldCancelLeavesNewSubscription(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		for _, at := range []string{"a", "b"} {
			n := c.Node(at)
			topic := spawn(t, a, pubsub.Config{Buffer: 1})
			publish(t, a, topic, 1)
			listen(t, n, topic).expect(t, "1") // keep the same relay alive
			got := make(chan int64, 3)
			if _, err := n.Spawn(func(p *proc.Process[*wrapperspb.Int64Value]) error {
				first, err := topic.Subscribe(ctx(t), p)
				if err != nil {
					return err
				}
				second, err := topic.Subscribe(ctx(t), p)
				if err != nil {
					return err
				}
				second.Cancel(p)
				if _, err := topic.Subscribe(ctx(t), p); err != nil {
					return err
				}
				first.Cancel(p)
				for range 3 {
					m, err := p.Receive()
					if err != nil {
						return err
					}
					got <- m.Body.GetValue()
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			publish(t, a, topic, 2)
			for _, want := range []int64{1, 1, 2} {
				if g := within(t, got, "event on "+at); g != want {
					t.Fatalf("on %s: got %d, want %d", at, g, want)
				}
			}
		}
	})
}

// Cancel leaves the events already in the mailbox, and takes back the
// subscription's Down, there already too.
// Guards I11.
func TestCancelLeavesTheEventsButNotTheDown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		topic := spawn(t, a, pubsub.Config{})
		subscribed, release, got := make(chan error, 1), make(chan struct{}), make(chan string, 8)
		if _, err := a.Spawn(func(p *proc.Process[proto.Message]) error {
			s, err := topic.Subscribe(ctx(t), p)
			subscribed <- err
			<-release
			s.Cancel(p)
			for {
				m, err := p.ReceiveTimeout(0)
				if err != nil {
					got <- "empty"
					return nil
				}
				if m.Down != nil {
					got <- "down " + m.Down.Reason
					continue
				}
				got <- fmt.Sprint(m.Body.(*wrapperspb.Int64Value).GetValue())
			}
		}); err != nil {
			t.Fatal(err)
		}
		if err := within(t, subscribed, "answer to Subscribe"); err != nil {
			t.Fatal(err)
		}
		publish(t, a, topic, 1, 2)
		if err := a.Exit(ctx(t), topic.Addr(), "bye"); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		close(release)
		for _, w := range []string{"1", "2", "empty"} {
			if g := within(t, got, w); g != w {
				t.Fatalf("%q, want %q", g, w)
			}
		}
	})
}

// A topic's node whose Policy refuses the topic to a peer refuses its
// relay's Subscribe, which fails as for a topic that does not exist.
func TestAPolicyThatRefusesTheTopic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		refuse := proctest.WithConfig(func(name string, cfg *proc.Config) {
			if name == "a" {
				cfg.Admit = func(context.Context, proc.NodeID) (proc.Policy, error) {
					return func(_ proc.Op, name string) bool { return name != "events" }, nil
				}
			}
		})
		c := proctest.NewWith(t, []proctest.Option{refuse}, "a", "b")
		spawn(t, c.Node("a"), pubsub.Config{Name: "events"})
		if err := subscribeFrom[proto.Message](t, c.Node("b"), pubsub.Named[*wrapperspb.Int64Value]("a", "events")); !errors.Is(err, proc.ErrNoProc) {
			t.Fatalf("Subscribe: %v, want ErrNoProc", err)
		}
	})
}

// A subscriber to a topic of another node starts a relay, which a node that
// is stopping does not.
func TestSubscribeOnAStoppingNode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		b := c.Node("b")
		release, done := make(chan struct{}), make(chan error, 1)
		if _, err := b.Spawn(func(p *proc.Process[proto.Message]) error {
			<-release
			_, err := pubsub.Named[*wrapperspb.Int64Value]("a", "events").Subscribe(ctx(t), p)
			done <- err
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		stopped := make(chan error, 1)
		go func() { stopped <- b.Stop(ctx(t)) }()
		eventually(t, "b to stop spawning", func() bool {
			_, err := b.Spawn(func(*proc.Process[proto.Message]) error { return nil })
			return errors.Is(err, proc.ErrNodeStopped)
		})
		close(release)
		if err := within(t, done, "answer to Subscribe"); !errors.Is(err, proc.ErrNodeStopped) {
			t.Fatalf("Subscribe: %v, want ErrNodeStopped", err)
		}
		if err := within(t, stopped, "Stop"); err != nil {
			t.Fatal(err)
		}
	})
}

// A topic of another type refuses a Subscribe before it sends anything: the
// subscriber's mailbox stays empty, the topic notifies no demand, and keeps
// no subscriber; through a relay too.
// Guards I06, I07.
func TestATopicOfAnotherTypeSendsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		demand := make(chan string, 4)
		notify, err := a.Spawn(func(p *proc.Process[proto.Message]) error {
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				demand <- fmt.Sprint(m.Body)
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		strs, err := pubsub.Spawn[*wrapperspb.StringValue](a, pubsub.Config{Name: "strs", Buffer: 2, Notify: notify.PID()})
		if err != nil {
			t.Fatal(err)
		}
		if err := strs.Publish(ctx(t), a, wrapperspb.String("one")); err != nil {
			t.Fatal(err)
		}
		for _, at := range []string{"a", "b"} {
			got := make(chan string, 1)
			if _, err := c.Node(at).Spawn(func(p *proc.Process[proto.Message]) error {
				_, err := pubsub.Named[*wrapperspb.Int64Value]("a", "strs").Subscribe(ctx(t), p)
				time.Sleep(time.Second)
				_, empty := p.ReceiveTimeout(0)
				got <- fmt.Sprintf("%v, mailbox empty: %v", errors.Is(err, proc.ErrType), empty != nil)
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if g := within(t, got, "the subscriber"); g != "true, mailbox empty: true" {
				t.Errorf("from %s: ErrType %s", at, g)
			}
		}
		if s := inspect(t, a, strs.Addr().PID(), "subscribers"); s != "0" {
			t.Errorf("%s subscribers, want 0", s)
		}
		select {
		case d := <-demand:
			t.Errorf("demand %s, want none", d)
		default:
		}
	})
}

// A global name is looked up at each send, so Subscribe refuses one: its
// call and its monitor could reach two processes.
// Guards I05.
func TestSubscribeRefusesAGlobalName(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		topic := pubsub.TopicOf[*wrapperspb.Int64Value](proc.Global{Name: "events"})
		if err := subscribeFrom[proto.Message](t, a, topic); err == nil || !strings.Contains(err.Error(), "global name") {
			t.Fatalf("%v, want a global name refused", err)
		}
	})
}

// slowSubscribe holds each Subscribe a topic takes for a second.
var slowSubscribe = proc.Hooks{OnReceive: func(r proc.ReceiveInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
	if _, ok := r.Body.(*pubsubv1.Subscribe); ok && r.Label == "pubsub.topic" {
		time.Sleep(time.Second)
	}
	return md, nil
}}

// A second Subscribe that gives up leaves the subscription the first made:
// the topic forgets only whom the one that gave up added.
// Guards I02, I05, I08.
func TestASecondSubscribeThatGivesUpLeavesTheFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		slow := proctest.WithConfig(func(_ string, cfg *proc.Config) { cfg.Hooks = []proc.Hooks{slowSubscribe} })
		a := proctest.NewWith(t, []proctest.Option{slow}, "a").Node("a")
		topic := spawn(t, a, pubsub.Config{Name: "events"})
		second, got := make(chan error, 1), make(chan int64, 1)
		if _, err := a.Spawn(func(p *proc.Process[proto.Message]) error {
			if _, err := topic.Subscribe(ctx(t), p); err != nil {
				return err
			}
			c, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
			defer cancel()
			_, err := topic.Subscribe(c, p)
			second <- err
			m, err := p.Receive()
			if err != nil {
				return err
			}
			got <- m.Body.(*wrapperspb.Int64Value).GetValue()
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := within(t, second, "the second Subscribe"); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("the second Subscribe: %v, want its deadline", err)
		}
		time.Sleep(2 * time.Second) // the topic takes it, then its Unsubscribe
		if s := inspect(t, a, topic.Addr().PID(), "subscribers"); s != "1" {
			t.Fatalf("%s subscribers, want 1", s)
		}
		publish(t, a, topic, 1)
		if n := within(t, got, "the event"); n != 1 {
			t.Fatalf("got %d", n)
		}
	})
}

// holdSubscribe holds a Subscribe a process of this node calls a relay with
// for a second, so that one with a shorter deadline is never sent.
var holdSubscribe = proc.Hooks{OnSend: func(s proc.SendInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
	if _, ok := s.Body.(*pubsubv1.Subscribe); ok && s.FromLabel != "pubsub.relay" {
		time.Sleep(time.Second)
	}
	return md, nil
}}

// A relay that no Subscribe reached, its caller having given up first,
// ends.
// Guards I08.
func TestARelayThatNoSubscribeReachedEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hold := proctest.WithConfig(func(name string, cfg *proc.Config) {
			if name == "b" {
				cfg.Hooks = []proc.Hooks{holdSubscribe}
			}
		})
		c := proctest.NewWith(t, []proctest.Option{hold}, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		spawn(t, a, pubsub.Config{Name: "events"})
		done := make(chan error, 1)
		if _, err := b.Spawn(func(p *proc.Process[proto.Message]) error {
			c, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
			defer cancel()
			_, err := pubsub.Named[*wrapperspb.Int64Value]("a", "events").Subscribe(c, p)
			done <- err
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := within(t, done, "Subscribe"); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("%v, want its deadline", err)
		}
		synctest.Wait()
		if _, ok := findRelay(b); ok {
			t.Fatal("the relay runs")
		}
	})
}

// subscribeTwiceAndCancel subscribes p to topic twice, then cancels under
// both Refs.
func subscribeTwiceAndCancel(t *testing.T, p *proc.Process[proto.Message], topic Events) error {
	var subs []pubsub.Subscription
	for range 2 {
		s, err := topic.Subscribe(ctx(t), p)
		if err != nil {
			return err
		}
		subs = append(subs, s)
	}
	for _, s := range subs {
		s.Cancel(p)
	}
	return nil
}

// A subscription cancelled under both its Refs leaves the topic: the
// second Cancel finds the subscriber gone, and the topic none.
// Guards I13.
func TestCancelUnderBothRefsLeavesTheTopic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		topic := spawn(t, a, pubsub.Config{Name: "events"})
		done := make(chan error, 1)
		if _, err := a.Spawn(func(p *proc.Process[proto.Message]) error {
			done <- subscribeTwiceAndCancel(t, p, topic)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := within(t, done, "the Cancels"); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		l := listen(t, a, topic)
		publish(t, a, topic, 1)
		l.expect(t, "1")
	})
}

// A Subscribe that gives up after the topic took it, before its answer,
// leaves the topic no subscriber: its Unsubscribe names the attempt that
// added it.
// Guards I08.
func TestASubscribeThatGivesUpLeavesTheTopicNone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		slow := proctest.WithConfig(func(_ string, cfg *proc.Config) { cfg.Hooks = []proc.Hooks{slowSubscribe} })
		a := proctest.NewWith(t, []proctest.Option{slow}, "a").Node("a")
		topic := spawn(t, a, pubsub.Config{Name: "events"})
		done := make(chan error, 1)
		if _, err := a.Spawn(func(p *proc.Process[proto.Message]) error {
			c, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
			defer cancel()
			_, err := topic.Subscribe(c, p)
			done <- err
			_, err = p.Receive() // lives on: only the Unsubscribe removes it
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if err := within(t, done, "answer to Subscribe"); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Subscribe: %v, want its deadline", err)
		}
		time.Sleep(2 * time.Second) // the topic takes the Subscribe, then the Unsubscribe
		if s := inspect(t, a, topic.Addr().PID(), "subscribers"); s != "0" {
			t.Fatalf("%s subscribers, want 0", s)
		}
	})
}
