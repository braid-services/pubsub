package pubsub

import (
	"context"
	"errors"
	"fmt"
	"reflect"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/dynamicpb"

	"braid.services/proc"
	pubsubv1 "braid.services/pubsub/proto/braid/pubsub/v1"
)

// Config configures a topic.
type Config struct {
	// Name registers the topic on its node. Empty leaves it unnamed.
	Name string
	// Label tags the topic's process. Empty selects "pubsub.topic".
	Label string
	// Buffer is how many of the last events the topic and each relay
	// keep for new subscribers. Zero keeps none, as does a negative
	// Buffer; one above math.MaxInt32 keeps math.MaxInt32.
	Buffer int
	// Notify, when set, is sent a *pubsubv1.Demand when the first
	// subscriber comes and when the last one leaves: for a producer that
	// works only while someone listens. A Demand carries no metadata. None
	// says that the topic ended: a producer that does not own it monitors it.
	Notify proc.Target
}

// Topic is the address of a topic whose events are E.
type Topic[E proto.Message] struct{ addr proc.Addr[proto.Message] }

// Named addresses the topic registered as name on node.
func Named[E proto.Message](node, name string) Topic[E] {
	return Topic[E]{proc.Named[proto.Message](node, name)}
}

// TopicOf addresses a topic by its PID or its Name. A proc.Global does for
// Publish, but Subscribe refuses it: a global name is looked up at each
// send, so a subscription's call and its monitor could reach two processes.
// A topic whose E is an interface takes any message of it as an event but
// those of braid.pubsub.v1, pubsub's own.
func TopicOf[E proto.Message](t proc.Target) Topic[E] {
	return Topic[E]{proc.AddrOf[proto.Message](t)}
}

// Addr returns the address of the topic's process, to monitor it, link to
// it, or ask it to exit. A subscriber linked to it may end before it has
// handled the topic's last events, which the Down with Subscription.Ref
// follows.
func (t Topic[E]) Addr() proc.Addr[proto.Message] { return t.addr }

func (t Topic[E]) String() string { return t.addr.String() }

// Publish sends e to the topic, which sends it on to every subscriber. from
// is the Node or a Process, as for proc.Addr.Send; the subscribers receive
// e with the metadata it was published with. As proc hands a process of
// the sender's node the message itself, the topic and the subscribers on
// its node share e, as those of another node share the relay's copy: none
// may change it.
func (t Topic[E]) Publish(ctx context.Context, from proc.Caller, e E) error {
	return t.addr.Send(ctx, from, e)
}

// Subscription is a process's subscription to a topic.
type Subscription struct {
	// From is the process the events come from: the topic, or, for a topic
	// of another node, the relay on the subscriber's node.
	From proc.PID
	// Ref is the subscriber's monitor of From. The Down with Ref means no
	// more events come: its reason is the topic's exit reason, or
	// noconnection when the topic's node became unreachable. A relay
	// ends with noproc if told its topic could not monitor it, normal when
	// cancellation under another Ref ended the relay, or the reason it was
	// itself told to exit with, while the topic may run on.
	Ref proc.Ref

	attempt uint64 // the Subscribe that added p, shared by all its Refs
}

// Subscribe subscribes p to t. On success a new subscriber has the events
// its sender kept in its mailbox, unless a mailbox or link refused them.
// An existing relay replays its own buffer: events still on the way from
// t follow in order. A second Subscribe through the same address is the
// same subscription, under a new Ref: Cancel under either ends it, and the
// other Ref's monitor stays until it is cancelled too.
//
// Subscribe checks E against M and rejects mismatched known concrete
// event types with proc.ErrType before replay. [proc.Self] hides the
// mailbox type: the caller must ensure it accepts the events. Across
// nodes, register each event type in the receiver's protobuf registry:
// an event proc cannot decode is lost even if Subscribe succeeds.
// For dynamic events use a proto.Message mailbox: Subscribe rejects
// M = *dynamicpb.Message across nodes with proc.ErrType.
//
// ctx bounds the whole of it, and its deadline, for a topic of another node,
// the relay's own subscription to the topic too, when p is the relay's
// first subscriber: a ctx cancelled with no deadline ends Subscribe, but the
// relay waits on for the topic's answer, holding up the node's next
// subscribers to it. If ctx ends first, Subscribe tells the topic to forget
// p if this Subscribe added it, in case the topic got the request all the
// same; events it sent before that may still reach p. A Subscribe that
// fails leaves no Down in p's mailbox, and an earlier subscription of p to
// t as it was.
func (t Topic[E]) Subscribe[M proto.Message](ctx context.Context, p *proc.Process[M]) (Subscription, error) {
	if !reflect.TypeFor[E]().AssignableTo(reflect.TypeFor[M]()) {
		return Subscription{}, fmt.Errorf("pubsub: a process of %s cannot receive %s: %w", reflect.TypeFor[M](), reflect.TypeFor[E](), proc.ErrType)
	}
	if t.addr.Node() == "" {
		return Subscription{}, fmt.Errorf("pubsub: subscribe to %s: the address names no node, as a global name's, which is looked up at each send; subscribe by PID or Name", t)
	}
	relayed := t.addr.Node() != p.Node().ID().Name
	if relayed && reflect.TypeFor[M]() == reflect.TypeFor[*dynamicpb.Message]() {
		return Subscription{}, fmt.Errorf("pubsub: subscribe to %s: use a proto.Message mailbox for remote dynamic events: %w", t, proc.ErrType)
	}
	for {
		to := t.addr
		if relayed {
			relay, err := relayFor(p.Node(), t.addr)
			if err != nil {
				return Subscription{}, fmt.Errorf("pubsub: subscribe to %s: %w", t, err)
			}
			to = proc.AddrOf[proto.Message](relay)
		}
		s, _, err := subscribe(ctx, p, to, typeName[E]())
		// The relay ended before it answered: start another. One that
		// answered ErrNoProc, as a RemoteError, answered for its topic
		// (proc's I36).
		if _, answered := errors.AsType[*proc.RemoteError](err); relayed && !answered && errors.Is(err, proc.ErrNoProc) && ctx.Err() == nil {
			continue
		}
		if err != nil {
			return Subscription{}, fmt.Errorf("pubsub: subscribe to %s: %w", t, err)
		}
		return s, nil
	}
}

// Cancel ends the subscription: p stops monitoring s.From, so that no Down
// with s.Ref is received, not even one in p's mailbox already, and tells it
// to send no more. Events already in p's mailbox stay there, and those
// s.From sends before it takes the Unsubscribe follow. An old Cancel
// does not end a later subscription. Keep the Subscription returned by
// Subscribe: From and Ref alone do not identify it for cancellation.
func (s Subscription) Cancel[M proto.Message](p *proc.Process[M]) {
	p.Demonitor(s.Ref)
	_ = p.SendTo(s.From, &pubsubv1.Unsubscribe{Attempt: s.attempt})
}

// subscribe calls to, a topic or a relay, for events of type typ, and
// monitors it from before the call: placed after the answer, the monitor
// could find the process exited meanwhile and report noproc in place of its
// reason. Both go by PID, as a Name is looked up by each when it arrives:
// a Name of p's node is looked up first with Whereis, one of another node,
// which only a relay's call to its topic addresses, with a Lookup, made
// again if the process it found has ended when called. A call that fails
// takes the monitor back, with any Down it left (proc's I37).
// The monitor's Ref numbers the attempt, which the Unsubscribe of one that
// gave up names.
func subscribe[M proto.Message](ctx context.Context, p *proc.Process[M], addr proc.Addr[proto.Message], typ string) (Subscription, *pubsubv1.Subscribed, error) {
	for {
		to, lookedUp := addr, false
		switch {
		case to.Name() == "":
		case to.Node() == p.Node().ID().Name:
			pid, ok := p.Node().Whereis(to.Name())
			if !ok {
				return Subscription{}, nil, proc.ErrNoProc
			}
			to = proc.AddrOf[proto.Message](pid)
		default:
			f, err := to.Call[*pubsubv1.Found](ctx, p, &pubsubv1.Lookup{})
			if err != nil {
				return Subscription{}, nil, err
			}
			to, lookedUp = proc.AddrOf[proto.Message](proc.PIDFromProto(f.GetFrom())), true
		}
		ref := p.Monitor(to)
		r, err := to.Call[*pubsubv1.Subscribed](ctx, p, &pubsubv1.Subscribe{Type: typ, Attempt: ref.ID})
		if err == nil {
			return Subscription{From: to.PID(), Ref: ref, attempt: r.GetAttempt()}, r, nil
		}
		p.Demonitor(ref)
		if ctx.Err() != nil {
			_ = p.SendTo(to, &pubsubv1.Unsubscribe{Attempt: ref.ID})
		}
		// The process looked up ended since: the name may have another.
		if !lookedUp || !errors.Is(err, proc.ErrNoProc) || ctx.Err() != nil {
			return Subscription{}, nil, err
		}
	}
}

// A reply carries only an error's text, which errors.Is matches with a
// sentinel's on the caller's side (proc.RemoteError). So a relay answers
// with the sentinel its own call to the topic failed with, not the error
// that wraps it, whose text is another.
var relayErrs = []error{proc.ErrNoProc, proc.ErrNoConnection, proc.ErrLinkBusy, proc.ErrNodeStopped, proc.ErrType, context.DeadlineExceeded, context.Canceled}

func toRelay(err error) error {
	for _, e := range relayErrs {
		if errors.Is(err, e) {
			return e
		}
	}
	return err
}

// typeName is the full name of E, or "" when E's nil value panics for its
// descriptor: E is an interface, or a message whose type only a value
// knows, as dynamicpb's.
func typeName[E proto.Message]() (name string) {
	defer func() { _ = recover() }() // name stays ""
	var e E
	return string(e.ProtoReflect().Descriptor().FullName())
}
