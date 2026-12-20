package pubsub_test

import (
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

// A Demand carries no metadata: not that of the subscriber's Subscribe the
// topic handles as it sends it.
// Guards I08, I10.
func TestNotifyTellsWhenTheFirstSubscriberComesAndTheLastLeaves(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		topics, demand := make(chan Events, 1), make(chan bool, 8)
		_, err := a.Spawn(func(p *proc.Process[proto.Message]) error {
			topic, err := pubsub.SpawnOwned[*wrapperspb.Int64Value](p, pubsub.Config{Notify: p.PID()})
			if err != nil {
				return err
			}
			topics <- topic
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				if d, ok := m.Body.(*pubsubv1.Demand); ok && m.From == topic.Addr().PID() {
					if len(m.Metadata) > 0 {
						t.Errorf("a Demand with metadata%s", mdString(m.Metadata))
					}
					demand <- d.GetSubscribed()
				}
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		topic := within(t, topics, "topic")
		noDemand := func() {
			t.Helper()
			select {
			case d := <-demand:
				t.Fatalf("demand %v, want none", d)
			case <-time.After(50 * time.Millisecond):
			}
		}

		l1 := listen(t, a, topic, proc.Metadata{"tenant": "acme"})
		if !within(t, demand, "demand") {
			t.Fatal("first subscriber: want demand")
		}
		l2 := listen(t, a, topic)
		noDemand()
		if err := a.Exit(ctx(t), l1.addr, "bye"); err != nil { // leaving by exiting
			t.Fatal(err)
		}
		noDemand()
		l2.cancel(t, a) // leaving by cancelling
		if within(t, demand, "demand") {
			t.Fatal("last subscriber gone: want no demand")
		}
		// Nor is there any from the exit of one that left before, or from an
		// Unsubscribe of one that never came.
		if err := a.Exit(ctx(t), l2.addr, "bye"); err != nil {
			t.Fatal(err)
		}
		noDemand()
		if err := topic.Addr().Send(ctx(t), a, &pubsubv1.Unsubscribe{}); err != nil {
			t.Fatal(err)
		}
		noDemand()
		listen(t, a, topic)
		if !within(t, demand, "demand") {
			t.Fatal("a subscriber again: want demand")
		}
	})
}
