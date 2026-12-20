<p align="center"><img src="https://raw.githubusercontent.com/braid-services/.github/main/braid.svg" alt="" width="100%"></p>

# pubsub

[![CI](https://github.com/braid-services/pubsub/actions/workflows/ci.yml/badge.svg)](https://github.com/braid-services/pubsub/actions/workflows/ci.yml)
[![Coverage: 100%](https://img.shields.io/badge/coverage-100%25-brightgreen)](https://github.com/braid-services/pubsub/actions/workflows/ci.yml)

Publish/subscribe for [braid.services/proc](https://github.com/braid-services/proc):
topics a process publishes to and any node subscribes to, the last few
events kept for whoever comes late, and each event sent once to each node.
A topic is a process, so it has a PID, a name, an exit reason and an
inspect map. It uses only proc's public API.

```sh
go get braid.services/pubsub
```

Go 1.27.1 or later, as for proc.

**Pre-1.0.** Until 1.0 a minor release may change the API and the wire;
[CHANGES.md](CHANGES.md) says what changed and how to move, from
floatdrop/grpcproc v0.17.0's `pubsub` package included.

```go
// the publisher owns the topic: it ends when the publisher does
placed, err := pubsub.SpawnOwned[*orderspb.Placed](p, pubsub.Config{Name: "placed", Buffer: 100})
err = placed.Publish(ctx, p, &orderspb.Placed{Id: id})

// a process on any node subscribes by the topic's name
sub, err := pubsub.Named[*orderspb.Placed]("orders", "placed").Subscribe(ctx, p)
for {
	m, err := p.Receive()
	// an event is a message from sub.From; the Down with sub.Ref is the end of them
}
```

The package's [example](https://pkg.go.dev/braid.services/pubsub#example-package)
runs a topic of stock levels on one node and a dashboard subscribed from
another.

## Topics

| Spawned with | The topic |
| --- | --- |
| `pubsub.SpawnOwned[E](p, cfg)` | is linked to `p`: it ends when `p` does, with `p`'s reason, which its subscribers receive in their `Down` |
| `pubsub.Spawn[E](node, cfg)` | is the node's, whoever publishes to it: it lasts until it is asked to exit or the node stops |

`Config.Name` registers the topic on its node. `Config.Label` labels its
process (`pubsub.topic` by default). `Config.Buffer` is how many of the
last events it keeps for a new subscriber; zero keeps none. A topic's
mailbox is unbounded so it cannot refuse cancellation under load.

`Topic[E]` is an address that carries the event type, as `proc.Addr[M]`
carries a mailbox's: `pubsub.Named[E](node, name)` reaches a topic by its
name, `pubsub.TopicOf[E](target)` by its PID or `Name`, and `topic.Addr()`
is its process, to monitor, link to or ask to exit. A topic whose `E` is
an interface, `proto.Message` say, takes any message of it, but those of
`braid.pubsub.v1`, pubsub's own.

`topic.Publish(ctx, from, e)` is a send to the topic, from the `Node` or
a `Process`, as `Addr.Send` is. The topic sends each event on in the order
it received them, with the metadata it was published with, trace context
included. A call to `topic.Addr()` publishes too, and is answered with
`emptypb.Empty` once the event is sent on. A message that is not an `E`
is answered with `proc.ErrType` when it is a call, and logged and dropped
when it is a send.

## Subscribing

`topic.Subscribe(ctx, p)` subscribes `p`, from inside its handler. When it
returns, a new subscriber has the events its sender kept in its mailbox,
subject to the [delivery limits](#limits). On another node an existing
relay replays its own buffer; events still on the way from the topic
follow in order. Events are plain messages from `sub.From`, so `p`'s
mailbox must accept them. `Subscribe` checks `E` against the type parameter
of the process you pass. Pass the typed process for this check: `proc.Self`
hides the mailbox type without changing what it accepts.
A mismatch fails with `proc.ErrType`, as do different known concrete event
types at the two ends. An interface or a type whose descriptor needs a
value is not checked against the other end.

A second `Subscribe` through the same address is the same subscription
under a new `Ref`, with no second replay. `Cancel` under either ends it.
Cancelling the other `Ref` later does not cancel a new subscription.

| When | The subscriber |
| --- | --- |
| the topic exits | receives the `Down` with `sub.Ref`, with the topic's reason: an owned topic's is its owner's |
| the topic's node becomes unreachable | receives that `Down` with `noconnection` |
| it calls `sub.Cancel(p)` | stops monitoring the topic, so that no `Down` with `sub.Ref` is received, not even one in its mailbox already, and tells the topic to send no more; events in its mailbox stay, and those the topic sent before it heard follow |
| it exits | is forgotten: the topic monitors its subscribers |

A subscriber that should end with the topic, rather than be told, links
to it as well: `p.Link(topic.Addr())`. It may end before it has handled the
topic's last events: those in its mailbox, and, from a topic of another
node, those still on their way through the relay. One that must have them
ends on the `Down` with `sub.Ref`, with no link, or traps exits and goes on
receiving until that `Down`.

`ctx` bounds the whole of `Subscribe`. If it ends first, `Subscribe` tells
the topic to forget `p`, if this `Subscribe` added it, in case the request
reached it all the same; events sent before that may still reach `p`, and
an earlier subscription stays. A `Subscribe` that fails leaves no `Down`
in `p`'s mailbox. A topic that does not exist is `proc.ErrNoProc`, a node
that cannot be reached `proc.ErrNoConnection`, as for a call. A global
name is refused: it is looked up at each send, so the subscription's call
and its monitor could reach two processes.

## Demand

`Config.Notify` names a process the topic tells whether anyone listens: a
`*pubsubv1.Demand` with `Subscribed` true when the first subscriber comes,
and false when the last one leaves, by `Cancel` or by exiting. It carries
no metadata. A producer whose events are costly to make makes them only
while someone wants them:

```go
topic, err := pubsub.SpawnOwned[*pricespb.Quote](p, pubsub.Config{Notify: p.PID()})
…
if d, ok := m.Body.(*pubsubv1.Demand); ok {
	polling = d.GetSubscribed()
}
```

A topic that ends with subscribers sends no `Demand` for it: a producer that
does not own the topic monitors it.

The `Demand` is a message like any other, so the notified process's
mailbox must accept it: `proto.Message`, or an interface both types
implement.

## Across nodes

A process that subscribes to a topic of another node does so through a
relay on its own node, started by the first such subscriber. Reserve the
`pubsub:` name prefix for relays. Their names use a digest of the topic's
address; their label is `pubsub.relay`. A relay keeps as many events as
its topic. The topic sends each event once per address to each node,
however many subscribers the node has, and a later subscriber gets the
relay's replay without a trip across the network.
The subscribers of a node share each event, with each other and
with the relay, which may keep it, as they do on the topic's node: none
may change it.

For a subscriber there, `sub.From` is the relay. The relay ends with the
topic, for the topic's reason, which its subscribers see in their `Down`,
and when its last subscriber leaves, after which the topic forgets it.

The relay subscribes to the topic while its first subscriber waits,
within that subscriber's deadline, which the call carries: give
`Subscribe` a deadline, or the relay waits until the topic answers or its
node becomes unreachable. A relay that addresses the topic by name asks
the process holding it for its PID first, and monitors and calls that
PID, so that both reach one process. A relay that fails ends, and the
subscribers queued behind the first start another.

Allow monitors in both directions, calls to the topic and sends to the
relay in `proc.Policy`. A topic whose monitor of its relay is refused
sends it `Dropped`: the relay ends with `noproc`, which its subscribers
see in their `Down`. This notice travels as an event does: a full link
or a policy refusing sends can drop it too.

Register each event type in the receiving node's protobuf registry. A
dynamic event may arrive as a generated Go message. Subscribe with a
`proto.Message` mailbox for such events: `Subscribe` refuses a
`*proc.Process[*dynamicpb.Message]` with `proc.ErrType`.

## Inspecting

Every topic and relay reports `subscribers`, `kept` and `published` in its
inspect map, which `Node.Inspect` returns, and a relay its `upstream`
topic.

## Limits

- Delivery is at most once, and in order from one sender, as for any
  message. A bound on a subscriber's mailbox or on a link may refuse an
  event, which is then missed with no `Down`. A subscriber that must not
  miss an event needs acknowledgements built above this.
- An event the receiving node cannot decode, including a replay of an
  unregistered type, becomes a dead letter. `Subscribe` can still succeed.
- Nothing pushes back on a publisher: a subscriber slower than its topic
  has a mailbox that grows, as any process's does, up to its bound.
- A node's topic that a supervisor restarts comes back with no
  subscribers. They receive a `Down`, and subscribe again.
- A topic addressed by its name and by its PID gets two relays on a node,
  one for each.
- A topic is for an application's events between processes. What happens
  on the node itself, spawns, exits, links up and down, is proc's `Hooks`.

## What is promised

- Subject to the [limits](#limits), a new subscriber has its sender's
  replay when `Subscribe` returns: the topic's, or an existing relay's
  own. Later events follow once, in order, with their original metadata.
- The `Down` with `sub.Ref` is the last message from `sub.From`, and its
  reason is the topic's, or `noconnection`; or, through a relay, `normal`
  when cancellation under another `Ref` ended the relay, `noproc` when the
  topic told the relay it could not monitor it, or the reason the relay was
  itself told to exit with.
- A `Subscribe` that fails says why with proc's sentinel errors, and
  leaves no `Down` behind; one that gave up leaves the topic no subscriber
  it added.
- Once quiet, a topic's subscribers are its live subscriptions, and a
  node has at most one relay for each address of a topic; a relay that a
  `Subscribe` call reached ends when its last subscriber leaves.
- A topic ends only when it is asked to exit or with its owner, and a
  relay only when it is asked to, or with its upstream subscription or its
  last subscriber.
- `Demand` alternates, true first.

[docs/INVARIANTS.md](docs/INVARIANTS.md) has each, the code that keeps it,
and the proc invariants it builds on.

## How it is checked

A fuzzer runs three nodes through topics spawned and ended, subscribers
that subscribe by name or by PID with deadlines that may run out, cancels,
partitions, kills and restarts, and slow topics and relays, and checks
each promise above on what the subscribers received. Each bug of a list
of those found in the code it was ported from, or that the checks were
written to catch, put back into the code, must be caught by a test and
found by the fuzzer. Coverage is 100%, and mutation testing runs every
week. There is no model: proc's model checks the ordering underneath.

## Documentation

- The guide on braid.services:
  [publish and subscribe](https://braid.services/docs/topics).
- [pkg.go.dev/braid.services/pubsub](https://pkg.go.dev/braid.services/pubsub):
  the API, each identifier with its contract, and a runnable example.
- [docs/DESIGN.md](docs/DESIGN.md): the relay, where the monitor goes, and
  why there is no model.
- [docs/INVARIANTS.md](docs/INVARIANTS.md): every promise, where the code
  keeps it, and the tests that fail when it breaks.
- [CHANGES.md](CHANGES.md): what changed, release by release.
- [RELEASING.md](RELEASING.md): how a release is made.

## License

MIT: see [LICENSE](LICENSE).
