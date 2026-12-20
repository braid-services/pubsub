package pubsub_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"testing/synctest"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/proc"
	"braid.services/proc/proctest"
	"braid.services/pubsub"
	pubsubv1 "braid.services/pubsub/proto/braid/pubsub/v1"
)

// Guards I02.
func TestSubscriberGetsWhatTheTopicKeptThenWhatFollows(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		topic := spawn(t, a, pubsub.Config{Buffer: 2})
		publish(t, a, topic, 1, 2, 3)

		l := listen(t, a, topic)
		l.expect(t, "2", "3")
		publish(t, a, topic, 4)
		l.expect(t, "4")
		l.quiet(t)
	})
}

// An event reaches a subscriber with the metadata it was published with,
// and nothing else: a kept one too, which the topic sends while it handles
// the Subscribe, whose own metadata it does not take.
// Guards I01, I03, I04.
func TestEventsKeepTheirMetadata(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		topic := spawn(t, a, pubsub.Config{Name: "events", Buffer: 1})
		with := func(v string) proc.Metadata { return proc.Metadata{"k": v} }
		if err := topic.Publish(proc.WithMetadata(ctx(t), with("kept")), a, wrapperspb.Int64(1)); err != nil {
			t.Fatal(err)
		}
		subscriber := proc.Metadata{"tenant": "acme"}
		remote := pubsub.Named[*wrapperspb.Int64Value]("a", "events")
		ls := []*listener{
			listen(t, a, topic, subscriber),
			listen(t, b, remote, subscriber), // the relay's first: the topic's replay
			listen(t, b, remote, subscriber), // the relay's own replay
		}
		for _, l := range ls {
			l.expect(t, "1 k=kept")
		}
		if err := topic.Publish(proc.WithMetadata(ctx(t), with("live")), a, wrapperspb.Int64(2)); err != nil {
			t.Fatal(err)
		}
		for _, l := range ls {
			l.expect(t, "2 k=live")
		}
	})
}

// Guards I05.
func TestOwnedTopicEndsWithItsOwner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		topics := make(chan Events, 1)
		owner, err := a.Spawn(func(p *proc.Process[proto.Message]) error {
			topic, err := pubsub.SpawnOwned[*wrapperspb.Int64Value](p, pubsub.Config{Name: "events"})
			if err != nil {
				return err
			}
			topics <- topic
			for {
				if _, err := p.Receive(); err != nil {
					return err
				}
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		topic := within(t, topics, "topic")
		l := listen(t, a, pubsub.Named[*wrapperspb.Int64Value]("a", "events"))
		publish(t, a, topic, 1)
		l.expect(t, "1")

		if err := a.Exit(ctx(t), owner, "closing"); err != nil {
			t.Fatal(err)
		}
		l.expect(t, "down closing")
	})
}

// A topic told to exit, or whose node stops, sends on the events queued by
// then, with their metadata, before its Down, and does not go on for a
// publisher that does.
// Guards I04.
func TestATopicToldToExitSendsWhatWasQueued(t *testing.T) {
	for reason, end := range map[string]func(*testing.T, *proctest.Cluster, Events){
		"bye": func(t *testing.T, c *proctest.Cluster, topic Events) {
			if err := c.Node("a").Exit(ctx(t), topic.Addr(), "bye"); err != nil {
				t.Fatal(err)
			}
		},
		proc.ReasonShutdown: func(_ *testing.T, c *proctest.Cluster, _ Events) { go c.Stop("a") },
	} {
		t.Run(reason, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var a *proc.Node
				var topic Events
				late := 0
				gate := make(chan struct{})
				c := proctest.NewWith(t, []proctest.Option{proctest.WithConfig(func(name string, cfg *proc.Config) {
					if name != "a" {
						return
					}
					cfg.Hooks = append(cfg.Hooks, proc.Hooks{OnReceive: func(r proc.ReceiveInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
						switch e, _ := r.Body.(*wrapperspb.Int64Value); {
						case e == nil:
						case e.GetValue() == 1: // the topic is busy with the first
							<-gate
						case late < 32: // each it takes after that brings another
							late++
							_ = topic.Publish(context.Background(), a, wrapperspb.Int64(9))
						}
						return md, nil
					}})
				})}, "a", "b")
				open := opener(t, gate)
				a = c.Node("a")
				topic = spawn(t, a, pubsub.Config{})
				l := listen(t, c.Node("b"), topic)
				for i := range int64(3) {
					md := proc.WithMetadata(ctx(t), proc.Metadata{"n": fmt.Sprint(i + 1)})
					if err := topic.Publish(md, a, wrapperspb.Int64(i+1)); err != nil {
						t.Fatal(err)
					}
				}
				synctest.Wait()
				end(t, c, topic)
				synctest.Wait()
				open()
				l.expect(t, "1 n=1", "2 n=2", "3 n=3", "9", "down "+reason) // one that came since at most
			})
		})
	}
}

// A topic told to exit takes a Subscribe queued by then: the subscriber has
// the events it keeps, then its Down.
// Guards I04.
func TestATopicToldToExitTakesAQueuedSubscribe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		a := proctest.NewWith(t, []proctest.Option{proctest.WithConfig(func(_ string, cfg *proc.Config) {
			cfg.Hooks = []proc.Hooks{busyWith("pubsub.topic", &wrapperspb.Int64Value{}, gate)}
		})}, "a").Node("a")
		open := opener(t, gate)
		topic := spawn(t, a, pubsub.Config{Buffer: 1})
		publish(t, a, topic, 1)
		exited := make(chan error, 1)
		go func() {
			synctest.Wait() // the Subscribe is queued
			exited <- a.Exit(t.Context(), topic.Addr(), "bye")
			open()
		}()
		l := listen(t, a, topic)
		if err := <-exited; err != nil {
			t.Fatal(err)
		}
		l.expect(t, "1", "down bye")
	})
}

// What a topic told to exit sends on has not failed, as its hooks hear it.
func TestATopicToldToExitFailsNoEvent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate, done := make(chan struct{}), make(chan error, 8)
		a := proctest.NewWith(t, []proctest.Option{proctest.WithConfig(func(_ string, cfg *proc.Config) {
			cfg.Hooks = []proc.Hooks{busyWith("pubsub.topic", &wrapperspb.Int64Value{}, gate), {
				OnReceive: func(r proc.ReceiveInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
					if r.Label != "pubsub.topic" {
						return md, nil
					}
					return md, func(err error) { done <- err }
				},
			}}
		})}, "a").Node("a")
		open := opener(t, gate)
		topic := spawn(t, a, pubsub.Config{})
		publish(t, a, topic, 1, 2, 3)
		synctest.Wait()
		if err := a.Exit(ctx(t), topic.Addr(), "bye"); err != nil {
			t.Fatal(err)
		}
		open()
		for i := range 3 {
			if err := within(t, done, "event done"); err != nil {
				t.Errorf("event %d: %v", i+1, err)
			}
		}
	})
}

// A topic told to exit takes no more than its mailbox holds: the Down of a
// subscriber that left first counts in the depth, and never comes.
func TestATopicToldToExitStopsAtTheEndOfItsMailbox(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var log bytes.Buffer
		gate, leave := make(chan struct{}), make(chan struct{})
		a := proctest.NewWith(t, []proctest.Option{proctest.WithConfig(func(_ string, cfg *proc.Config) {
			cfg.Hooks = append(cfg.Hooks, busyWith("pubsub.topic", &wrapperspb.Int64Value{}, gate))
			cfg.Logger = slog.New(slog.NewTextHandler(&log, nil))
		})}, "a").Node("a")
		open := opener(t, gate)
		topic := spawn(t, a, pubsub.Config{})
		subscribed := make(chan pubsub.Subscription, 1)
		if _, err := a.Spawn(func(p *proc.Process[proto.Message]) error {
			s, err := topic.Subscribe(ctx(t), p)
			if err != nil {
				return err
			}
			subscribed <- s
			<-leave
			s.Cancel(p)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		pid := within(t, subscribed, "the subscription").From
		publish(t, a, topic, 1)
		synctest.Wait()
		close(leave)
		synctest.Wait()
		if info, ok := a.Process(pid); !ok || info.Mailbox.Depth != 2 {
			t.Fatalf("%d queued, want the Unsubscribe and the Down", info.Mailbox.Depth)
		}
		if err := a.Exit(ctx(t), pid, "bye"); err != nil {
			t.Fatal(err)
		}
		open()
		synctest.Wait()
		if _, ok := a.Process(pid); ok || bytes.Contains(log.Bytes(), []byte("dropped a message")) {
			t.Fatalf("running: %v, logged %q", ok, log.String())
		}
	})
}

// A topic sends on only messages of its type; a call of its type publishes
// and is answered once sent on, a call of another type is refused.
// Guards I12.
func TestTopicTakesOnlyItsEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		topic := spawn(t, a, pubsub.Config{})
		l := listen(t, a, topic)
		if err := topic.Addr().Send(ctx(t), a, wrapperspb.String("one")); err != nil {
			t.Fatal(err)
		}
		if _, err := topic.Addr().Call[*emptypb.Empty](ctx(t), a, wrapperspb.String("two")); !errors.Is(err, proc.ErrType) {
			t.Fatalf("a call with another type: %v, want ErrType", err)
		}
		if _, err := topic.Addr().Call[*emptypb.Empty](ctx(t), a, wrapperspb.Int64(3)); err != nil {
			t.Fatalf("an event published with a call: %v", err)
		}
		l.expect(t, "3")
		l.quiet(t)
	})
}

func TestTopicOfAddressesATopicByPID(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		spawned := spawn(t, a, pubsub.Config{})
		topic := pubsub.TopicOf[*wrapperspb.Int64Value](spawned.Addr().PID())
		if topic.String() != spawned.Addr().PID().String() {
			t.Fatalf("%s, want %s", topic, spawned.Addr().PID())
		}
		l := listen(t, a, topic)
		publish(t, a, topic, 1)
		l.expect(t, "1")
	})
}

// A topic whose events are of an interface type takes any message of it
// but pubsub's own; and so do its subscribers.
// Guards I12.
func TestTopicOfAnyMessage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		topic, err := pubsub.Spawn[proto.Message](a, pubsub.Config{Buffer: 1})
		if err != nil {
			t.Fatal(err)
		}
		if err := topic.Publish(ctx(t), a, wrapperspb.String("kept")); err != nil {
			t.Fatal(err)
		}
		got := make(chan string, 8)
		if _, err := a.Spawn(func(p *proc.Process[proto.Message]) error {
			if _, err := topic.Subscribe(ctx(t), p); err != nil {
				return err
			}
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				got <- string(proto.MessageName(m.Body).Name())
			}
		}); err != nil {
			t.Fatal(err)
		}
		if name := within(t, got, "kept event"); name != "StringValue" {
			t.Fatalf("kept: %s, want StringValue", name)
		}
		for _, m := range []proto.Message{&pubsubv1.Subscribe{}, &pubsubv1.Unsubscribe{}, &pubsubv1.Lookup{}, &pubsubv1.Subscribed{}, &pubsubv1.Found{}, &pubsubv1.Demand{}, &pubsubv1.Dropped{}} {
			if err := topic.Addr().Send(ctx(t), a, m); err != nil {
				t.Fatal(err)
			}
		}
		if err := topic.Publish(ctx(t), a, wrapperspb.Int64(2)); err != nil {
			t.Fatal(err)
		}
		if name := within(t, got, "event"); name != "Int64Value" {
			t.Fatalf("published: %s, want Int64Value", name)
		}
	})
}

// A topic of a message whose type only a value knows, as dynamicpb's,
// starts, and takes any such message.
// Guards I12.
func TestTopicOfDynamicMessages(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		topic, err := pubsub.Spawn[*dynamicpb.Message](a, pubsub.Config{})
		if err != nil {
			t.Fatal(err)
		}
		got := make(chan proto.Message, 1)
		if _, err := a.Spawn(func(p *proc.Process[proto.Message]) error {
			if _, err := topic.Subscribe(ctx(t), p); err != nil {
				return err
			}
			m, err := p.Receive()
			if err != nil {
				return err
			}
			got <- m.Body
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		e := dynamicpb.NewMessage(wrapperspb.Int64(0).ProtoReflect().Descriptor())
		if err := topic.Publish(ctx(t), a, e); err != nil {
			t.Fatal(err)
		}
		if m := within(t, got, "the event"); m != e {
			t.Fatalf("got %v, want the event published", m)
		}
	})
}

// Guards I06, I12.
func TestDynamicEventsAcrossNodes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		topic, err := pubsub.Spawn[*dynamicpb.Message](a, pubsub.Config{Buffer: 1})
		if err != nil {
			t.Fatal(err)
		}
		if err := subscribeFrom[*dynamicpb.Message](t, a, topic); err != nil {
			t.Fatalf("local dynamic mailbox: %v", err)
		}
		if err := subscribeFrom[*dynamicpb.Message](t, b, topic); !errors.Is(err, proc.ErrType) {
			t.Fatalf("remote dynamic mailbox: %v, want ErrType", err)
		}
		if _, ok := findRelay(b); ok {
			t.Fatal("started a relay for a refused subscription")
		}

		want := wrapperspb.Int64(42)
		e := dynamicpb.NewMessage(want.ProtoReflect().Descriptor())
		proto.Merge(e, want)
		if err := topic.Publish(ctx(t), a, e); err != nil {
			t.Fatal(err)
		}
		got := make(chan proto.Message, 1)
		if _, err := b.Spawn(func(p *proc.Process[proto.Message]) error {
			if _, err := topic.Subscribe(ctx(t), proc.Self(p.Context())); err != nil {
				return err
			}
			m, err := p.Receive()
			got <- m.Body
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if m := within(t, got, "the dynamic event"); !proto.Equal(m, want) {
			t.Fatalf("got %v, want %v", m, want)
		}
	})
}

// A Subscribe that is not a call, and an Unsubscribe from a process that
// did not subscribe, change nothing. An Unsubscribe call fails.
// Guards I12.
func TestTopicIgnoresStrayRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		topic := spawn(t, a, pubsub.Config{})
		l := listen(t, a, topic)
		for _, m := range []proto.Message{&pubsubv1.Subscribe{}, &pubsubv1.Unsubscribe{}, &pubsubv1.Subscribed{}} {
			// From a process of its own that lives on, so that nothing undoes it.
			sent := make(chan error, 1)
			if _, err := a.Spawn(func(p *proc.Process[proto.Message]) error {
				sent <- topic.Addr().Send(ctx(t), p, m)
				<-p.Context().Done()
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := within(t, sent, "send"); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := topic.Addr().Call[*emptypb.Empty](ctx(t), a, &pubsubv1.Unsubscribe{}); !errors.Is(err, proc.ErrType) {
			t.Fatalf("Unsubscribe call: %v, want ErrType", err)
		}
		if got := inspect(t, a, topic.Addr().PID(), "subscribers"); got != "1" {
			t.Fatalf("subscribers %s, want 1", got)
		}
		publish(t, a, topic, 1)
		l.expect(t, "1")
	})
}

// A topic is labelled pubsub.topic unless Config.Label says otherwise, and
// its inspect map counts its subscribers, what it keeps and what it
// published.
// Guards I02, I08.
func TestTopicLabelAndInspection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		topic := spawn(t, a, pubsub.Config{Buffer: 2})
		relabelled := spawn(t, a, pubsub.Config{Label: "prices"})
		for want, pid := range map[string]proc.PID{"pubsub.topic": topic.Addr().PID(), "prices": relabelled.Addr().PID()} {
			info, ok := a.Process(pid)
			if !ok || info.Label != want {
				t.Fatalf("label %q, want %q", info.Label, want)
			}
			if info.Mailbox.Limit != 0 {
				t.Fatalf("topic mailbox limit %d, want unbounded", info.Mailbox.Limit)
			}
		}
		publish(t, a, topic, 1, 2, 3)
		listen(t, a, topic).expect(t, "2", "3")
		info, err := a.Inspect(ctx(t), topic.Addr().PID())
		if err != nil {
			t.Fatal(err)
		}
		if info["subscribers"] != "1" || info["kept"] != "2" || info["published"] != "3" || info["upstream"] != "" {
			t.Fatalf("inspect %v", info)
		}
	})
}

// A negative Buffer keeps nothing, as zero does.
func TestNegativeBufferKeepsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		topic := spawn(t, a, pubsub.Config{Buffer: -1})
		publish(t, a, topic, 1)
		l := listen(t, a, topic)
		publish(t, a, topic, 2)
		l.expect(t, "2")
	})
}

// Topics and relays run inside a testing/synctest bubble: once
// synctest.Wait returns, every event published has reached every
// subscriber, on its node or another.
func TestTopicInSynctestBubble(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		topic := spawn(t, c.Node("a"), pubsub.Config{Name: "events", Buffer: 2})
		got := make(chan int64, 8)
		_, err := c.Node("b").Spawn(func(p *proc.Process[*wrapperspb.Int64Value]) error {
			if _, err := pubsub.Named[*wrapperspb.Int64Value]("a", "events").Subscribe(t.Context(), p); err != nil {
				return err
			}
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				if m.Body != nil {
					got <- m.Body.GetValue()
				}
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		publish(t, c.Node("a"), topic, 1, 2, 3)
		synctest.Wait()
		if len(got) != 3 {
			t.Fatalf("%d of 3 events arrived once the bubble settled", len(got))
		}
		for want := range int64(3) {
			if n := <-got; n != want+1 {
				t.Fatalf("event %d, want %d", n, want+1)
			}
		}
	})
}

// A subscriber that takes any message subscribes to a topic of one type,
// and gets its events.
// Guards I06, I12.
func TestASubscriberOfAnyMessageTakesATopicOfOneType(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		topic := spawn(t, a, pubsub.Config{Name: "events", Buffer: 1})
		publish(t, a, topic, 1)
		got := make(chan proto.Message, 1)
		if _, err := a.Spawn(func(p *proc.Process[proto.Message]) error {
			if _, err := pubsub.Named[proto.Message]("a", "events").Subscribe(ctx(t), p); err != nil {
				return err
			}
			m, err := p.Receive()
			if err != nil {
				return err
			}
			got <- m.Body
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if m := within(t, got, "the kept event"); !proto.Equal(m, wrapperspb.Int64(1)) {
			t.Fatalf("got %v, want 1", m)
		}
	})
}
