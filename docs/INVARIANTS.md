# Invariants

What `pubsub` promises, a section each, as the code keeps it now. Each says
where the code keeps the promise, the invariants of
[proc](https://github.com/braid-services/proc/blob/main/docs/INVARIANTS.md)
it **Builds on**, and which tests fail when it does not: every test named
under **Guards** failed when the invariant was broken on purpose (the edit
is under **Broken on purpose**), and says so in the line above its func
(`// Guards I07.`). **FuzzTopics** names the promise its checker reports
broken, `"Name: how"`. `scripts/invariants.sh` fails CI when no test
guards an invariant, a guard names none, two sections share an ID, or a
section's **Guards** item differs from the tests marked for it.

IDs are stable: an invariant that goes keeps its number retired, and a new
one takes the next.

The original breaks were made on 2026-12-07, each run with `go test -race`
over the package and undone. A break named in `scripts/bugs.sh` is put
back by it, and FuzzTopics must find it too: its time, its build included,
is a run of `scripts/bugs.sh fuzz` on 14 CPUs shared with other work, each
bug fuzzed from the repository's corpus alone. The fuzzer's runs are
random: a time is one run's.

- [I01](#i01-the-kept-events-are-in-the-mailbox-when-subscribe-returns): The kept events are in the mailbox when Subscribe returns
- [I02](#i02-each-event-once-in-the-order-the-topic-took-it): Each event once, in the order the topic took it
- [I03](#i03-an-event-carries-the-metadata-it-was-published-with-and-no-other): An event carries the metadata it was published with, and no other
- [I04](#i04-every-subscriber-gets-every-event-until-its-down): Every subscriber gets every event, until its Down
- [I05](#i05-the-down-ends-the-events-and-says-the-topics-reason): The Down ends the events, and says the topic's reason
- [I06](#i06-subscribe-fails-with-the-sentinel-that-says-why): Subscribe fails with the sentinel that says why
- [I07](#i07-a-subscribe-that-fails-leaves-nothing-behind): A Subscribe that fails leaves nothing behind
- [I08](#i08-a-topics-subscribers-are-its-live-subscriptions): A topic's subscribers are its live subscriptions
- [I09](#i09-one-relay-per-node-and-address-subscribed-once-gone-with-its-last-subscriber): One relay per node and address, subscribed once, gone with its last subscriber
- [I10](#i10-demand-alternates-true-first-with-no-metadata): Demand alternates, true first, with no metadata
- [I11](#i11-no-down-is-received-once-cancel-returns): No Down is received once Cancel returns
- [I12](#i12-a-topic-takes-only-its-events-and-a-relay-only-its-topics): A topic takes only its events, and a relay only its topic's
- [I13](#i13-a-topic-ends-only-when-told-to-a-relay-with-its-topic-or-its-last-subscriber): A topic ends only when told to, a relay with its topic or its last subscriber

## I01 The kept events are in the mailbox when Subscribe returns

On a new subscription, the sender's retained events are in the mailbox
when `Subscribe` returns, subject to I04's limits. A new relay waits for
the topic's replay. An existing relay replays its own buffer; events
still on the way follow in order.

- **Enforced by:** the topic's `subscribe` sends a new subscriber the
  events it keeps before it answers; a relay keeps as many as its topic
  (`Subscribed.Buffer`), and answers its subscribers only once its note to
  itself, sent behind the events its topic kept, comes back
  (`answerWaiting`)
- **Builds on:** proc's I35 (a reply comes after what its callee sent
  before it), I01 (per-sender order)
- **Guards:** TestABufferAboveTheWiresIsTheMost,
  TestARelayAnswersOnItsOwnNoteAlone, TestEventsKeepTheirMetadata,
  TestRemoteSubscriberHasTheKeptEventsWhenSubscribeReturns,
  TestRemoteSubscribersShareARelay, TestSubscriberGetsTheRelaysBuffer,
  FuzzTopics
- **FuzzTopics:** KeptFirst
- **Broken on purpose:** `answerBeforeKept`, the relay answering at once:
  TestARelayAnswersOnItsOwnNoteAlone,
  TestRemoteSubscriberHasTheKeptEventsWhenSubscribeReturns; FuzzTopics
  (KeptFirst, 13 s). `replayAfterAnswer`, the topic sending what it kept
  after its answer:
  TestRemoteSubscriberHasTheKeptEventsWhenSubscribeReturns; FuzzTopics
  (KeptFirst, 3 s). `relayKeepsNone`: TestABufferAboveTheWiresIsTheMost,
  TestEventsKeepTheirMetadata, TestRemoteSubscribersShareARelay; FuzzTopics
  (NoneMissed, 4 s: a later subscriber of the relay misses what the topic
  kept). It also breaks TestSubscriberGetsTheRelaysBuffer and FuzzTopics
  (KeptFirst, with a later event in flight). A relay answering on any
  `Subscribed` as its note:
  TestARelayAnswersOnItsOwnNoteAlone.

## I02 Each event once, in the order the topic took it

A subscription receives each event at most once, the kept ones oldest
first, in the order the topic took them.

- **Enforced by:** `publish` sends each event once to each subscriber as
  the topic takes it; the kept events are a ring replayed from its head;
  a second `Subscribe` from a subscriber the topic has replays nothing
  (`subscribe`)
- **Builds on:** proc's I01 (per-sender order), I15 (at most once)
- **Guards:** TestABufferAboveTheWiresIsTheMost,
  TestARelayAnswersItsSubscribersWhenItsTopicEndsFirst,
  TestARelayAnswersOnItsOwnNoteAlone,
  TestASecondSubscribeIsTheSameSubscription,
  TestASecondSubscribeThatGivesUpLeavesTheFirst,
  TestRemoteSubscriberHasTheKeptEventsWhenSubscribeReturns,
  TestRemoteSubscribersShareARelay,
  TestSubscriberGetsTheRelaysBuffer,
  TestSubscriberGetsWhatTheTopicKeptThenWhatFollows,
  TestTopicLabelAndInspection, FuzzTopics
- **FuzzTopics:** InOrder
- **Broken on purpose:** `replayTwice`, a second `Subscribe` replaying:
  TestASecondSubscribeIsTheSameSubscription,
  TestASecondSubscribeThatGivesUpLeavesTheFirst; FuzzTopics (Demand, 2 s:
  the second `Subscribe` notifies again, as it replays). The ring replayed
  newest first: TestABufferAboveTheWiresIsTheMost,
  TestARelayAnswersItsSubscribersWhenItsTopicEndsFirst,
  TestARelayAnswersOnItsOwnNoteAlone,
  TestRemoteSubscriberHasTheKeptEventsWhenSubscribeReturns,
  TestRemoteSubscribersShareARelay,
  TestSubscriberGetsWhatTheTopicKeptThenWhatFollows,
  TestTopicLabelAndInspection; FuzzTopics; the package's example.
  A relay with no replay: TestSubscriberGetsTheRelaysBuffer.

## I03 An event carries the metadata it was published with, and no other

A subscriber receives each event with the metadata it was published with,
a kept one too, and nothing of another message's.

- **Enforced by:** a topic's sends inherit the metadata of the event it is
  handling (`publish`); the kept events keep theirs, and are replayed with
  it alone (`proc.WithOnlyMetadata`), not merged with the `Subscribe`
  call's
- **Builds on:** proc's metadata: a process's send carries what it is
  handling, and `WithOnlyMetadata` replaces it
- **Guards:** TestEventsKeepTheirMetadata, FuzzTopics
- **FuzzTopics:** InOrder
- **Broken on purpose:** `replayInherits`, the replay merging the
  subscriber's metadata: TestEventsKeepTheirMetadata; FuzzTopics (InOrder,
  1 s).

## I04 Every subscriber gets every event, until its Down

A subscription receives every event the topic takes after it, until its
`Down`, unless a bound on a mailbox or a link refuses one. A topic told to
exit, or whose node stops, takes those queued by then first. Across nodes
this requires calls to the topic, sends to the relay, monitors both ways
and compatible protobuf registrations.

- **Enforced by:** `publish` sends each event to every subscriber; a
  relay hands on each event of its topic to every subscriber of its own;
  `run`, told to exit, handles as many messages as were queued, and one more
  at most (`drain`)
- **Builds on:** proc's I01 (per-sender order), I02 (a process's last
  message comes before its `Down`), I38 (a watch that cannot go cuts the
  peer's link: a relay its topic drops as unreachable gets its `Down`),
  I48 (an exit comes before queued mail, which a process can still take)
- **Guards:** TestARelayItsTopicCannotReachEnds,
  TestARelayToldToExitTakesNoSubscribe,
  TestATopicByNameAndByPIDGetsTwoRelays,
  TestATopicToldToExitSendsWhatWasQueued,
  TestATopicToldToExitTakesAQueuedSubscribe, TestEventsKeepTheirMetadata,
  TestRelayEndsWhenItsNodeRefusesTheMonitor,
  TestRemoteSubscribersShareARelay, FuzzTopics
- **FuzzTopics:** NoneMissed: each topic took every event published to it,
  by its end too, and, in runs with no bound, each subscription has its last
- **Broken on purpose:** `sendsToOne`, `publish` sending to one subscriber:
  TestATopicByNameAndByPIDGetsTwoRelays, TestEventsKeepTheirMetadata,
  TestRemoteSubscribersShareARelay; FuzzTopics (1 s: KeptFirst, InOrder or
  NoneMissed, as the event a subscription missed is its first, one between,
  or its last). proc v0.1.0, whose watch that gets no link cuts nothing: the
  relay its topic dropped waits with no `Down`,
  TestARelayItsTopicCannotReachEnds. No notice of a refused monitor:
  TestRelayEndsWhenItsNodeRefusesTheMonitor. `noDrain`, a topic ending as it
  is told to exit: TestARelayToldToExitTakesNoSubscribe,
  TestATopicToldToExitSendsWhatWasQueued,
  TestATopicToldToExitTakesAQueuedSubscribe,
  TestCancelLeavesTheEventsButNotTheDown; FuzzTopics (NoneMissed, 1 s).
  `drain` going on while there is mail:
  TestATopicToldToExitSendsWhatWasQueued. A relay told to exit leaving what
  was queued: TestARelayToldToExitTakesNoSubscribe. A topic, not a relay
  alone, taking no `Subscribe` once told to exit:
  TestATopicToldToExitTakesAQueuedSubscribe.

## I05 The Down ends the events, and says the topic's reason

The `Down` with the subscription's `Ref` is the last message from its
`From`, and its reason is the topic's, an owned topic's being its owner's,
or `noconnection`; or, through a relay, `normal` when the subscription
ended under another `Ref`, which ended the relay, `noproc` when the relay
received `Dropped` from its topic after a refused monitor, or the reason the
relay was itself told to exit with.

- **Enforced by:** `subscribe` monitors before it calls, and by PID: a
  `Name` of its node looked up with `Whereis`, one of another node with a
  `Lookup` of the process holding it, again if that process ends first, a
  `proc.Global` refused; a relay ends with its topic's reason
  (`&proc.ExitError{Reason: m.Down.Reason}`); `SpawnOwned` links the
  topic to its owner (`proc.LinkParent`)
- **Builds on:** proc's I02 (a process's last message comes before its
  `Down`), I21 (a monitor fires once, when it is due)
- **Guards:** TestARelayAnswersItsSubscribersWhenItsTopicEndsFirst,
  TestARelayLooksUpANameAgainWhenItsHolderEnds,
  TestARelayMonitorsTheTopicItsCallReaches,
  TestASecondSubscribeThatGivesUpLeavesTheFirst,
  TestOwnedTopicEndsWithItsOwner, TestRelayEndsWhenItsNodeRefusesTheMonitor,
  TestRemoteSubscribersSeeTheTopicEnd,
  TestRemoteSubscribersSeeTheTopicsNodeGo, TestSubscribeRefusesAGlobalName,
  FuzzTopics
- **FuzzTopics:** DownLast
- **Broken on purpose:** `monitorAfterCall`:
  TestARelayAnswersItsSubscribersWhenItsTopicEndsFirst; FuzzTopics
  (DownLast, 18 s: a `Down` `noproc`). `nameMonitor`, a relay monitoring
  a name before looking it up:
  TestARelayMonitorsTheTopicItsCallReaches; FuzzTopics (DownLast, corpus:
  a `Down` `noproc`). `relayEndsNormal`:
  TestARelayAnswersItsSubscribersWhenItsTopicEndsFirst,
  TestARelayMonitorsTheTopicItsCallReaches,
  TestRemoteSubscribersSeeTheTopicEnd,
  TestRemoteSubscribersSeeTheTopicsNodeGo; FuzzTopics (DownLast, 4 s); the
  package's example. A `proc.Global` taken: TestSubscribeRefusesAGlobalName.
  `SpawnOwned` not linking the topic: TestOwnedTopicEndsWithItsOwner;
  FuzzTopics; the package's example waits for a `Down` that never comes.
  The topic omitting `Dropped`: TestRelayEndsWhenItsNodeRefusesTheMonitor.

## I06 Subscribe fails with the sentinel that says why

`Subscribe` fails with `proc.ErrNoProc` for a topic no process is,
`proc.ErrNoConnection` for a node it cannot reach or whose link is full,
`proc.ErrType` for incompatible known types or a remote subscription
with a `*proc.Process[*dynamicpb.Message]`, or its ctx's error.
`proc.Self` hides the mailbox type from the check. A relay that ended
before it answered is tried again.

- **Enforced by:** a relay answers with the sentinel its own call failed
  with (`toRelay`), `ErrNoConnection` for a full link too, as proc's
  `LinkError` is one; a topic refuses a `Subscribe` of another type; a
  subscriber whose relay ended unanswered starts another, told apart from
  one that answered `ErrNoProc` for its topic by the `RemoteError`; a relay
  told to exit answers no `Subscribe` it takes from then on (`subscribe`),
  nor the one it was subscribing for; a relay looks a name up again when the
  process it found has ended
- **Builds on:** proc's I36 (an unanswered call fails with the sentinel)
- **Guards:** TestARelayLooksUpANameAgainWhenItsHolderEnds,
  TestARelayToldToExitAsItSubscribesLeavesItToAnother,
  TestARelayToldToExitAsItsTopicAnswersTakesNoSubscribe,
  TestARelayToldToExitTakesNoSubscribe,
  TestASubscriberOfAnyMessageTakesATopicOfOneType,
  TestATopicOfAnotherTypeSendsNothing, TestDynamicEventsAcrossNodes,
  TestSubscribeErrors,
  TestSubscribersQueuedOnAFailedRelayStartAnother, FuzzTopics
- **FuzzTopics:** SubscribeFails
- **Broken on purpose:** `wrappedRelayError`: TestSubscribeErrors;
  FuzzTopics (SubscribeFails, 2 s). The topic's type check gone:
  TestATopicOfAnotherTypeSendsNothing, TestSubscribeErrors. A subscriber of
  any message refused a topic of one type:
  TestASubscriberOfAnyMessageTakesATopicOfOneType. The name looked up once:
  TestARelayLooksUpANameAgainWhenItsHolderEnds. No new relay for a
  subscriber whose relay ended:
  TestSubscribersQueuedOnAFailedRelayStartAnother. A remote concrete
  dynamic mailbox accepted: TestDynamicEventsAcrossNodes. A relay told to
  exit subscribing what was queued: TestARelayToldToExitTakesNoSubscribe. One
  answering with its own end:
  TestARelayToldToExitAsItSubscribesLeavesItToAnother. One subscribing the
  call its topic has just answered:
  TestARelayToldToExitAsItsTopicAnswersTakesNoSubscribe.

## I07 A Subscribe that fails leaves nothing behind

A `Subscribe` that fails leaves no `Down` in the mailbox, and no event
unless it gave up, its ctx done.

- **Enforced by:** `subscribe` takes its monitor back when the call fails
  (`Demonitor`), with any `Down` it left; a topic refuses another type
  before it adds the subscriber; a relay whose topic ends first answers
  the subscribers it handed events to (`answerWaiting`)
- **Builds on:** proc's I37 (no `Down` is received once demonitored)
- **Guards:** TestARelayAnswersItsSubscribersWhenItsTopicEndsFirst,
  TestATopicOfAnotherTypeSendsNothing, FuzzTopics
- **FuzzTopics:** DownLast (a `Down` of no subscription), Strays (an event
  of none)
- **Broken on purpose:** `failKeepsMonitor`:
  TestATopicOfAnotherTypeSendsNothing; FuzzTopics (DownLast, 1 s). The type
  checked after the subscriber is added and sent the kept events:
  TestATopicOfAnotherTypeSendsNothing. `relayLeavesWaiters`:
  TestARelayAnswersItsSubscribersWhenItsTopicEndsFirst; FuzzTopics (Strays,
  4 s).

## I08 A topic's subscribers are its live subscriptions

Once quiet, a topic's and a relay's subscribers are the subscriptions that
live: one that `Cancel` ended, whose process exited, or whose `Subscribe`
gave up is gone, and a `Subscribe` that gave up takes nothing else.

- **Enforced by:** `Cancel` and a `Subscribe` that gives up send a
  matching `Unsubscribe` to an unbounded mailbox: `Cancel` names the
  attempt returned by `Subscribed`, a timeout its own. The topic monitors
  its subscribers (`drop`)
- **Builds on:** proc's I21 (a monitor fires once, when it is due), I38 (a
  watch that cannot go cuts the peer's link)
- **Guards:** TestARelayItsTopicCannotReachEnds,
  TestARelayThatNoSubscribeReachedEnds,
  TestASecondSubscribeIsTheSameSubscription,
  TestASecondSubscribeThatGivesUpLeavesTheFirst,
  TestASubscribeThatGivesUpLeavesTheTopicNone,
  TestNotifyTellsWhenTheFirstSubscriberComesAndTheLastLeaves,
  TestOldCancelLeavesNewSubscription, TestRelayEndsWhenItsNodeRefusesTheMonitor,
  TestRemoteSubscribersShareARelay, TestSubscribeThatGivesUpUnsubscribes,
  TestTopicLabelAndInspection, FuzzTopics
- **FuzzTopics:** Subscribers
- **Broken on purpose:** `staysAfterTimeout`:
  TestARelayThatNoSubscribeReachedEnds,
  TestASubscribeThatGivesUpLeavesTheTopicNone,
  TestSubscribeThatGivesUpUnsubscribes; FuzzTopics (Subscribers, 3 s).
  `anyAttempt`: TestASecondSubscribeThatGivesUpLeavesTheFirst; FuzzTopics
  (DownLast, 6 s: the relay, left with no subscriber, ends normally). An
  attempt matching none: TestASubscribeThatGivesUpLeavesTheTopicNone.
  `cancelStays`: TestASecondSubscribeIsTheSameSubscription,
  TestNotifyTellsWhenTheFirstSubscriberComesAndTheLastLeaves,
  TestRemoteSubscribersShareARelay; FuzzTopics (Subscribers, 1 s).
  proc v0.1.0, whose watch that gets no link cuts nothing:
  TestARelayItsTopicCannotReachEnds; FuzzTopics (Subscribers, from 1 to
  27 minutes on 4 CPUs of linux/amd64: a topic monitoring a relay joins a
  dial begun in a partition, which fails after the heal, while the relay's
  own link to the topic's node is up). An old cancellation removing a new
  subscription: TestOldCancelLeavesNewSubscription, FuzzTopics (Subscribers).
  A refused monitor leaving the relay alive:
  TestRelayEndsWhenItsNodeRefusesTheMonitor.
  A bound on the topic's mailbox: TestTopicLabelAndInspection.

## I09 One relay per node and address, subscribed once, gone with its last subscriber

Once quiet, a node has at most one relay for each address of a topic, and
none without a subscriber. A relay subscribes to its topic once, for its
first subscriber.

- **Enforced by:** `relayFor` names the relay by a digest of the address
  fields, not its display string; a relay subscribes upstream while it has no
  subscription (`t.up.sub.From.IsZero()`); it ends when its last
  subscriber leaves (`drop`), and when an `Unsubscribe` reaches it with
  none
- **Builds on:** proc's registry: a name is held by one process
- **Guards:** TestARelayAnswersOnItsOwnNoteAlone,
  TestARelaySubscribesToItsTopicOnce,
  TestASecondSubscribeIsTheSameSubscription, TestRelayNamesDistinguishAddresses,
  TestRemoteSubscribersShareARelay,
  TestSubscribersQueuedOnAFailedRelayStartAnother, FuzzTopics
- **FuzzTopics:** Subscribers
- **Broken on purpose:** `relayOutlives`:
  TestASecondSubscribeIsTheSameSubscription,
  TestRemoteSubscribersShareARelay; FuzzTopics (Subscribers, 3 s). The relay
  spawned with no name: TestARelayAnswersOnItsOwnNoteAlone,
  TestARelaySubscribesToItsTopicOnce,
  TestASecondSubscribeIsTheSameSubscription,
  TestRemoteSubscribersShareARelay,
  TestSubscribersQueuedOnAFailedRelayStartAnother. A relay subscribing
  upstream for each subscriber: TestARelaySubscribesToItsTopicOnce.
  A relay keyed by the address's display string:
  TestRelayNamesDistinguishAddresses.

## I10 Demand alternates, true first, with no metadata

`Config.Notify` is told `Subscribed` true when the first subscriber comes
and false when the last one leaves, no two alike in a row, and each with
no metadata.

- **Enforced by:** `demand(true)` when `subscribe` adds the first
  subscriber, `demand(false)` when `drop` removes the last; sent with
  `proc.WithOnlyMetadata` and none
- **Guards:** TestNotifyTellsWhenTheFirstSubscriberComesAndTheLastLeaves,
  FuzzTopics
- **FuzzTopics:** Demand
- **Broken on purpose:** `demandEach`, a `Demand` for every subscriber:
  TestNotifyTellsWhenTheFirstSubscriberComesAndTheLastLeaves; FuzzTopics
  (Demand, 2 s). `demandInherits`:
  TestNotifyTellsWhenTheFirstSubscriberComesAndTheLastLeaves; FuzzTopics
  (Demand, 1 s). `noDemandOff`:
  TestNotifyTellsWhenTheFirstSubscriberComesAndTheLastLeaves; FuzzTopics
  (Demand, 3 s). A subscriber that unsubscribed still monitored, or an
  `Unsubscribe` taken from a process that never subscribed, each a second
  false: nothing failed, and
  TestNotifyTellsWhenTheFirstSubscriberComesAndTheLastLeaves, given both,
  fails.

## I11 No Down is received once Cancel returns

Once `Cancel` returns, no `Down` with the subscription's `Ref` is
received, not even one already in the mailbox.

- **Enforced by:** `Cancel` demonitors before it tells the topic
- **Builds on:** proc's I37 (no `Down` is received once demonitored)
- **Guards:** TestASecondSubscribeIsTheSameSubscription,
  TestCancelLeavesTheEventsButNotTheDown
- **Broken on purpose:** `Cancel` not demonitoring:
  TestASecondSubscribeIsTheSameSubscription,
  TestCancelLeavesTheEventsButNotTheDown.

## I12 A topic takes only its events, and a relay only its topic's

A topic publishes only messages of its type, whatever that type is, and
never one of `braid.pubsub.v1`, pubsub's own, though its type is
`proto.Message`; a relay hands on only what its topic sent it.

- **Enforced by:** `isEvent`: a topic's is a type assertion to `E` that
  refuses `braid.pubsub.v1`'s messages, a relay's compares the sender
  with its topic; a relay's note is a
  `Subscribed` from itself; `typeName` gives no type to check for a
  message whose type only a value knows
- **Guards:** TestARelayAnswersOnItsOwnNoteAlone,
  TestARelayHandsOnOnlyItsTopicsEvents,
  TestASubscriberOfAnyMessageTakesATopicOfOneType, TestDynamicEventsAcrossNodes,
  TestTopicIgnoresStrayRequests, TestTopicOfAnyMessage,
  TestTopicOfDynamicMessages, TestTopicTakesOnlyItsEvents
- **Broken on purpose:** A topic taking any message:
  TestTopicIgnoresStrayRequests, TestTopicOfAnyMessage,
  TestTopicTakesOnlyItsEvents. A topic of `proto.Message` taking pubsub's
  own: TestTopicOfAnyMessage. A relay taking any message:
  TestARelayHandsOnOnlyItsTopicsEvents. A relay taking any `Subscribed` as
  its note: TestARelayAnswersOnItsOwnNoteAlone. `typeName` without its
  `recover`: TestASubscriberOfAnyMessageTakesATopicOfOneType,
  TestTopicOfAnyMessage, TestTopicOfDynamicMessages, each of which, run
  alone, panics. An unanswered `Unsubscribe` call:
  TestTopicIgnoresStrayRequests. A `Subscribe` that is not a call taken as
  one: nothing failed, as the stray `Unsubscribe` after it came from the same
  sender; TestTopicIgnoresStrayRequests sends each from its own. A relay accepting a stranger's `Dropped`:
  TestARelayHandsOnOnlyItsTopicsEvents. A remote concrete dynamic mailbox
  accepted: TestDynamicEventsAcrossNodes.

## I13 A topic ends only when told to, a relay with its topic or its last subscriber

A topic ends when it is asked to exit, or with its owner; a relay when it is
asked to, when its topic ends, when its topic tells it the monitor was
refused, or when its last subscriber leaves. A subscriber that leaves
while others stay, or an `Unsubscribe` of a subscription already gone,
ends neither.

- **Enforced by:** a relay ends on the `Down` of its topic's monitor
  (`m.Down.Ref == t.up.sub.Ref`) or `Dropped` from that topic alone.
  A subscriber's `Down` removes that subscriber (`drop`); an `Unsubscribe`
  that removes no one ends only a relay with no subscriber
- **Builds on:** proc's I21 (a monitor fires once, when it is due)
- **Guards:** TestARelayOutlivesTheSubscribersThatLeave,
  TestCancelUnderBothRefsLeavesTheTopic,
  TestRelayEndsWhenItsNodeRefusesTheMonitor
- **Broken on purpose:** A relay ending on any `Down`:
  TestARelayOutlivesTheSubscribersThatLeave. An `Unsubscribe` that removes
  no one ending a topic with no subscriber:
  TestCancelUnderBothRefsLeavesTheTopic. An `Unsubscribe` that removes no
  one ending a relay that has some:
  TestARelayOutlivesTheSubscribersThatLeave. The topic omitting `Dropped`:
  TestRelayEndsWhenItsNodeRefusesTheMonitor.

## What this map leaves open

- A relay whose first subscriber exits between starting it and calling it,
  or that only a `Subscribe` sent, not called, reached, waits, idle, for
  the next subscriber of that address: I09's "none without a subscriber"
  holds of relays some `Subscribe` call reached.
- A bound may refuse an event with no `Down`: I04 holds where none does,
  and FuzzTopics checks it only in runs with no bound.
