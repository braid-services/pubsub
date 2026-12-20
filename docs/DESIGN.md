# Design

Why pubsub is as it is. [INVARIANTS.md](INVARIANTS.md) lists what it
promises and the tests that fail without each promise; this file says how
the code keeps them.

## A topic is a process

A topic is one proc process: it takes one message at a time, so its
subscribers, the events it keeps and its counts need no lock, and it has
what any process has, a PID, a name, an exit reason, a label and an
inspect map. `topic.go` holds its state (`topic`) and its loop (`run`,
`handle`). Publishing is a send to it, so the order the topic takes
events in is proc's per-sender order (proc's I01), and it sends each to
every subscriber in that order. A topic's sends inherit the metadata of
the message it is handling, so each event goes on with the metadata it
was published with.

Every subscriber is a process the topic monitors, so one that exits is
forgotten without telling the topic. `Config.Notify` is told when the
first subscriber comes and after the last leaves (`demand`), with no
metadata: the topic's sends would otherwise carry that of the message it
is handling, a subscriber's `Subscribe` or `Unsubscribe`.

## Told to exit

`Receive` reports an exit, or the node's stop, ahead of what is queued
(proc's I48), so `run` then handles the queue before it returns (`drain`):
the events published by then reach the subscribers, whose `Down` follows. It
handles as many messages as the mailbox held, not until none is left, or a
busy publisher could keep the topic from ending. It then calls `Receive` once
more, and handles what came since, if anything did: that call ends the last
message for the hooks, which would hear of it as failed, with the exit's
reason, if `run` returned instead.

The topic's Context has ended by then, but its events go out with `SendTo`,
which dials a node it has no link to all the same. A replay goes over the
link the monitor of its subscriber has just used. A `Demand`, to a node with
no link, is lost.

A relay drains too, for the events it was sent, but takes no `Subscribe`: its
subscriber would get the relay's `Down` while the topic runs on. Left
unanswered, the call fails as the relay ends, and the subscriber starts
another relay. So does the call a relay was subscribing for when it was told
to exit: the error would be the relay's own end, not the topic's answer. A
subscriber already waiting for the kept events is answered, as it has some of
them, and another relay would send them again.

## Subscribing: the replay, then the answer

`Subscribe` is a call. The topic adds the caller, sends it the events it
keeps, oldest first, then answers. A reply comes after what its callee
sent the caller before it (proc's I35), so when `Subscribe` returns, the
kept events are in the mailbox, and whatever the topic publishes later
follows them from the same sender (I01). A second `Subscribe` from a
subscriber the topic has replays nothing, so nothing arrives twice.

A replayed event goes out with the metadata it was published with, and
nothing else (`proc.WithOnlyMetadata`). A plain send would merge over it
the metadata of the `Subscribe` call the topic is handling, a
subscriber's tenant or baggage, and hand that to the subscriber with an
event that was never published with it.

`Subscribe` carries the type the subscriber takes, so a topic of another
type refuses it with `ErrType` before it adds the subscriber, replays or
notifies.

## Where the monitor goes

A subscription ends with a `Down` whose reason is the topic's, so the
subscriber monitors the topic. `subscribe` in `pubsub.go` places the
monitor before the call: placed after the answer, it could find the topic
exited meanwhile, and report `noproc` in place of its reason. Monitor and
call go to one PID, as each looks a name up when it arrives, and the two
could reach two processes:
- a `Name` of the subscriber's node is looked up first, with `Whereis`;
- a `Name` of another node, which only a relay addresses, is looked up by
  asking the process holding it (`Lookup`, answered by `Found`); if that
  process has ended by the time the call reaches it, the name is looked up
  again;
- a `proc.Global` is refused: each send looks it up anew.

A call that fails takes its monitor back with `Demonitor`, which takes
back a `Down` already in the mailbox too (proc's I37), so a failed
`Subscribe` leaves nothing behind. One that gives up, its ctx done, may
have reached the topic all the same, so it sends an `Unsubscribe` naming
its attempt, the monitor's `Ref`: the topic removes the subscriber only if
that `Subscribe` added it, and an earlier subscription of the same process
stays. `Subscribed` returns the attempt that added the subscriber, even
on a repeat call. `Cancel` demonitors its own `Ref` and sends that shared
attempt in `Unsubscribe`, so an old `Ref` cannot end a later subscription.
A topic's mailbox is unbounded so neither cleanup can be refused for lack
of space.

## The relay

A subscriber of another node goes through a relay on its own node: a
topic whose events are its upstream topic's, so the topic sends each event
once per address to each node. `relayFor` finds it by name or starts it.
It hashes the node and process names (quoted separately), incarnation
and ID: either name can contain `@`, and their combination may exceed
proc's name limit. The relay subscribes upstream when its first
subscriber comes, and ends when its last one leaves (`drop`), or when its
topic does, with the topic's reason, which its subscribers see. The topic
monitors the relay as any subscriber and drops it on its `Down`; one that
fires `noconnection` because the topic's node could not reach the relay's
cuts the relay's link to it too (proc's I38), so the relay's monitor of
the topic fires and the relay ends, rather than wait for events the topic
no longer sends. A policy refusing the reverse monitor instead yields
`noproc` without cutting the link. The topic sends `Dropped` to that PID;
a relay takes this only from its own topic and ends with `noproc`.

The relay's first subscriber waits while the relay subscribes, within the
deadline its call carries (`Msg.Context`): the relay gives up when that
subscriber does. The topic sends its kept events before its answer, so
they are in the relay's mailbox when the relay's call returns, but not
yet handed on. The relay sends itself a note, behind them, and answers its
subscribers only once the note comes back (`answerWaiting`): until then a
subscriber's events would arrive after its `Subscribe` returned. If the
topic ends first, the relay answers the waiting subscribers before it
ends: they have the events it handed on, and the `Down` follows. Later
subscribers get the relay's own replay without a trip to the topic. It
may lag the topic's buffer by the events still on the way.

A relay that fails to subscribe answers its first subscriber with the
sentinel its own call failed with (`toRelay`): a reply carries only an
error's text, which `errors.Is` matches by text with a sentinel's. It then
ends, and the subscribers queued behind the first get `ErrNoProc` without
an answer, which tells them the relay ended rather than answered for its
topic (proc's I36), and start another. A relay that no `Subscribe`
reached, its caller having given up first, ends on that caller's
`Unsubscribe`.

## Bounds

A bound may cost a subscriber an event with no `Down`. A subscriber's
mailbox limit makes the topic's send a dead letter, of which the topic is
not told, and a full link to a relay's node fails the send with
`ErrLinkBusy`, which the topic ignores. Ending the relay on `ErrLinkBusy`
would show only the link's case, while a full mailbox stays silent; an
event numbered by its topic would show a subscriber every gap, and comes
later.

## Why there is no model

proc's checks cover each hop: per-sender order, the last message before
its `Down`, at most once and a monitor that fires once are proc's
invariants, and proc's model checks the ordering underneath. What
pubsub's own handling must keep (the replay before the answer, the
`Down`'s reason, one relay per node and address gone with its last
subscriber, `Demand`) shows in what subscribers receive. Each topic and
relay is one process taking one message at a time, so `FuzzTopics` runs
three nodes through topics, subscriptions, cancels, partitions, kills,
restarts and slow processes, and checks every promise on every run, and
each bug of `scripts/bugs.sh`, put back, must be found by it. A model
would check again what the simulation sees. One comes if a bug put back
escapes the fuzzer, or the relay grows state of its own.

## What is left open

- A relay whose first subscriber exits between starting it and calling
  it, or that only a `Subscribe` sent, not called, reached, waits, idle,
  for the next subscriber of that address.
- A topic addressed by its name and by its PID gets a relay for each on a
  node.
- A subscriber learns of no gap a bound made; numbered events would show
  it one, from which it could subscribe again.
