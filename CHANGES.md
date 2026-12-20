# Changes

## v0.7.0 (2026-12-20)

The wire is unchanged: nodes of v0.6.0 and v0.7.0 can share a cluster.

Requires [proc v0.7.0](https://github.com/braid-services/proc/releases/tag/v0.7.0),
whose `Receive` reports an exit before queued mail. Move to both together:
on proc v0.7.0, pubsub v0.6.0 loses the events queued at a topic told to
exit, or whose node stops. pubsub v0.7.0 still sends them on before the
topic's `Down`.

```sh
go get braid.services/pubsub@v0.7.0
```

### Breaking

- A subscriber linked to its topic, with `p.Link(topic.Addr())`, may end
  before it has handled the topic's last events, which are then lost. To get
  them all, drop the link and end on the `Down` with `sub.Ref`, or trap exits
  and receive until that `Down`.

### Fixed

- A relay told to exit takes no new subscriber: `Subscribe` starts another
  relay. It could fail with `context.Canceled`, its own ctx not done, or
  subscribe through the relay that was ending and get its `Down` while the
  topic ran on.

## v0.6.0 (2026-12-16)

Upgrade all pubsub nodes together. The subscription protocol changed even
though proc's wire did not.

Requires [proc v0.6.0](https://github.com/braid-services/proc/releases/tag/v0.6.0).
Its wire is compatible with v0.5.0, but `proc.Info` now contains a slice.
Compare individual fields and use `proc.PID` rather than `proc.Info` as a map key.

```sh
go get braid.services/pubsub@v0.6.0
```

### Breaking

- `Subscribed.from` is gone: an old relay needs it to recognize events
  from a new topic. Use the PID the call went to, which
  `Subscription.From` still reports. `Found.from`
  still resolves a name to that PID.
- `Spawn` and `SpawnOwned` take only the node or owner and a `Config`.
  Move `proc.WithName` and `proc.WithLabel` to `Config.Name` and
  `Config.Label`. Topic mailboxes are unbounded so they cannot discard
  cancellation. To replace `proc.LinkChild()`, call `p.Link(topic.Addr())`
  after `SpawnOwned`. This is not atomic: if the topic has already exited,
  the link reports `noproc` instead of its exit reason.
- Keep the `Subscription` returned by `Subscribe`, not just its `From`
  and `Ref`. Cancellation uses the attempt in `Subscribed`, shared by
  repeat calls. A zero `Unsubscribe.attempt` is no longer a wildcard.
- Reserve the `pubsub:` process name prefix for relays. Their names now
  use a digest; inspect `upstream` for the address. Allow calls to the
  topic, sends to the relay and monitors in both directions.
- For dynamic events across nodes, use a `proto.Message` mailbox.
  `Subscribe` refuses a `*proc.Process[*dynamicpb.Message]` with
  `proc.ErrType`. Pass the typed process: `proc.Self` hides the mailbox type.

### Fixed

- Distinct topic addresses no longer share a relay when their display
  names coincide. Long addresses fit the relay registry too.
- An old `Cancel` leaves a later subscription alone. An `Unsubscribe`
  call fails with `proc.ErrType` instead of hanging.
- A topic whose monitor of its relay is refused sends `Dropped`, so a
  relay that receives it ends with `noproc`.
- Clarified replay: an existing relay replays its own buffer. Events
  still on the way from the topic follow in order.

## v0.5.0 (2026-12-12)

For braid.services/proc v0.5.0, whose wire is new: a cluster moves to it all
at once. pubsub's API and the messages of `braid.pubsub.v1` are v0.4.0's.

```sh
go get braid.services/pubsub@v0.5.0
```

### Breaking

- Requires braid.services/proc v0.5.0. proc v0.5.0 changed the wire: a node
  of proc v0.5 and one of an earlier release refuse each other's links. Stop
  the cluster and start it again on v0.5, or start v0.5 nodes as a cluster
  of their own and move the work to it. [proc's
  notes](https://github.com/braid-services/proc/blob/v0.5.0/CHANGES.md#v050-2026-12-12)
  list what else it breaks.
- `pubsub.proto` imports `PID` from `braid/proc/v1/pid.proto`, where proc
  v0.5.0 moved it: a program that compiles `pubsub.proto` itself gives that
  file too. The messages are as they were.

### Fixed

- With pubsub v0.4.0 and proc v0.5.0, a gRPC reflection client cannot
  resolve `pubsub.proto`'s descriptor. With v0.5.0 of both it can.

## v0.4.0 (2026-12-10)

For braid.services/proc v0.4.1, whose wire is v0.4.0's: a cluster moves
to it all at once. pubsub's API and `braid.pubsub.v1` are v0.2.0's. From
this release, pubsub's minor version is proc's, and there is no v0.3.

```sh
go get braid.services/pubsub@v0.4.0
```

### Breaking

- Requires braid.services/proc v0.4.1. proc v0.4.0 changed the wire: a
  node of proc v0.4 and one of an earlier release refuse each other's
  links. Stop the cluster and start it again on v0.4, or start v0.4
  nodes as a cluster of their own and move the work to it, as [proc's
  notes](https://github.com/braid-services/proc/blob/v0.4.0/CHANGES.md#v040-2026-12-10)
  say.

## v0.2.0 (2026-12-08)

For braid.services/proc v0.2.0, whose `Hooks` is a struct of funcs.
pubsub's API and `braid.pubsub.v1` are v0.1.0's: nodes of v0.1.0 and
v0.2.0 share topics.

```sh
go get braid.services/pubsub@v0.2.0
```

### Breaking

- Requires braid.services/proc v0.2.1. proc v0.2.0 made `Hooks` a struct of funcs
  and removed `NopHooks` and `JoinHooks`: code that implements proc's
  `Hooks`, or uses either, moves as
  [proc's notes](https://github.com/braid-services/proc/blob/v0.2.0/CHANGES.md#v020-2026-12-08)
  say.

### Fixed

- The docs: a second `Subscribe` is the same subscription when it goes
  through the same address; by name and by PID, a topic of another node
  has two relays, and each event comes twice. Through a relay, a
  subscription cancelled under another `Ref` ends with a `Down` whose
  reason is `normal`. A full link reaches a subscriber through a relay as
  `proc.ErrNoConnection`, never `proc.ErrLinkBusy`.

## v0.1.0 (2026-12-07)

The first release of `braid.services/pubsub`: topics a braid.services/proc
process publishes to and any node subscribes to, the last few events kept
for whoever comes late, and each event sent once to each node, through a
relay there.

It is pre-1.0: a minor release may break the API or the wire, and its
notes say how to move. It requires proc v0.1.1.

```sh
go get braid.services/pubsub@v0.1.0
```

[pkg.go.dev/braid.services/pubsub](https://pkg.go.dev/braid.services/pubsub)
has the API, [docs/DESIGN.md](docs/DESIGN.md) why each part is as it is,
and [docs/INVARIANTS.md](docs/INVARIANTS.md) what the package promises.

### Moving from floatdrop/grpcproc v0.17.0

The package is `github.com/floatdrop/grpcproc/pubsub` at v0.17.0, ported:
the API is the same, and what changed is what a review of the port, and a
fuzzer written for it, found. To move:

- **Imports.** Import `braid.services/pubsub` for
  `github.com/floatdrop/grpcproc/pubsub`,
  `braid.services/pubsub/proto/braid/pubsub/v1` for its `pubsubv1`, and
  braid.services/proc for grpcproc, whose own move its
  [notes](https://github.com/braid-services/proc/blob/v0.1.1/CHANGES.md)
  list.
- **The wire.** Topics speak `braid.pubsub.v1`, not `grpcproc.pubsub.v1`,
  so a `Demand` is a `*pubsubv1.Demand` of the new package. A node of
  v0.17.0 shares no topic with a node of this one, as proc's own wire
  changed.
- **A global name is refused.** `Subscribe` to a topic addressed by a
  `proc.Global` fails: a global name is looked up at each send, so the
  subscription's monitor and its call could reach two processes. Address
  the topic by its PID or its `Name`.
- **`Cancel` takes back the `Down`.** In v0.17.0 a `Down` already in the
  mailbox stayed there after `Cancel`; now none with the subscription's
  `Ref` is received once `Cancel` returns (proc's `Demonitor`, I37). Code
  that waited for that `Down` after cancelling stops waiting.
- **`Demand` carries no metadata.** In v0.17.0 it carried that of the
  subscriber's message the topic was handling.
- **`Buffer` above `math.MaxInt32`** keeps `math.MaxInt32`, which the
  wire holds; v0.17.0 sent a relay the number cut to 32 bits.

### Fixed

- A replayed event carries the metadata it was published with, and no
  other; in v0.17.0 it also carried any key of the subscriber's
  `Subscribe` call that it lacked.
- `Subscribe` monitors the topic before it calls it, by PID, on its own
  node too, so a topic that exits as it answers is a `Down` with its
  reason, not `noproc`; a failed one still leaves no `Down`. A
  relay subscribing by a name of another node asks the process holding it
  for its PID first (`Lookup`), so that its monitor and its call reach one
  process, and asks again if that process ends before its call.
- A `Subscribe` that gives up removes from the topic only the subscriber
  it added, not an earlier subscription of the same process.
- A topic of another type refuses `Subscribe` with `ErrType` before it
  sends anything; in v0.17.0 the subscriber found the type wrong after
  the topic had added it.
- A relay whose topic ends before it has handed on the kept events
  answers its waiting subscribers, who get the events, then the `Down`;
  in v0.17.0 they retried with those events left behind.
- A relay that no `Subscribe` reached, its caller having given up first,
  ends.
- A relay whose topic drops it as unreachable ends, and its subscribers
  get a `Down` with `noconnection`: the topic's monitor of the relay that
  cannot go cuts the relay's link to the topic's node (proc v0.1.1's
  I38). In v0.17.0 the relay went on, its link to the topic up, waiting
  for events the topic no longer sent.
- Through a relay, `Subscribe` fails with `proc.ErrNodeStopped` and
  `context.Canceled` as sentinels too; in v0.17.0 they came wrapped, as
  text `errors.Is` does not match.
- A topic whose `E` is an interface takes none of `braid.pubsub.v1`'s
  messages as an event; v0.17.0 published a `Demand` or a `Subscribed`
  sent to it.
- A topic of `*dynamicpb.Message` starts; v0.17.0 panicked on its type's
  name.

### What is not in it

- The pointer to `node.Subscribe` for what happens on a node: proc has
  none, and its `Hooks` are the node's tap.
- `grpcprocctl inspect`: a topic's inspect map is `Node.Inspect`'s.
