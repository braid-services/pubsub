# Plan: braid.services/pubsub

The pubsub package of floatdrop/grpcproc, ported to braid.services/proc:
topics a process publishes to and any node subscribes to, the last few
events kept for whoever comes late, and each event sent once to each node,
through a relay there. The source is grpcproc v0.17.0's `pubsub`, which
holds its last change: 450 lines and 780 of tests, on grpcproc's public
API alone. Unlike leader, the code carries over, adapted to proc's API.
What reading it found is fixed on the way (D6, D7, Q1). grpcproc is
frozen: no fixes land there.

This file lives at the repository's root until v0.1.0 is tagged, then is
deleted; git keeps it.

## Status

Drafted 2026-12-07. Phase 0 is next.

## Decisions

| # | Decision | Consequence |
|---|---|---|
| D1 | Module `braid.services/pubsub`, package `pubsub` at its root. The repository is github.com/braid-services/pubsub, and braid.services serves the import path | The site's `src/modules.ts` lists the module, as a prerelease until v0.1.0, and `src/content/strands.ts` no longer does |
| D2 | v0.1.0 is v0.17.0's pubsub, changed only by D6, D7 and Q1: `Spawn` and `SpawnOwned`, `Topic[E]` (`Named`, `TopicOf`, `Addr`, `Publish`), `Subscribe`, `Subscription` and `Cancel`, `Config` (`Buffer`, `Notify`), `Demand`, a relay per node and topic address, and the inspect maps | Little to decide anew: v0.17.0's README is Phase 1's spec, and what goes beyond it waits (After) |
| D3 | Ported, not rewritten: `topic.go` and `pubsub.go` carry over with grpcproc's calls made proc's (`p.CallTo` becomes `Addr.Call`, `Node().Name()` becomes `Node().ID().Name`). The history is fresh, with no import commit. v0.17.0's 18 tests carry over as Phase 1's first | The design keeps its fixes: the relay answers once the kept events are handed on (a19187f); it waits within the deadline its first subscriber's call carries (20245ac); it monitors its topic before calling it. `CHANGES.md` says how to move from grpcproc's pubsub |
| D4 | Dependencies: the standard library, braid.services/proc and protobuf; for the tests, proc's `proctest`. Not actor: a topic is one process, and a supervisor that restarts a named topic is the application's. The wire is `braid.pubsub.v1` (`Subscribe`, `Subscribed`, `Unsubscribe`, `Demand`). It imports `braid.proc.v1` for the PID, from a copy under `third_party`, as leader's does | What pubsub needs of proc is changed there, not worked around here (D6, D7) |
| D5 | Verified on its own, without a model. proc's checks cover each hop, so per-topic order, at most once, and a `Down` that ends the stream are proc's: per-sender order (I01), the last message before its `Down` (I02), at most once (I15), a monitor that fires once (I21). The rest pubsub's handling must keep: <br>• the kept events are in the mailbox when `Subscribe` returns, through a relay too, with no gap or duplicate before what follows; <br>• the `Down`'s reason is the topic's; <br>• one relay per node, gone with its last subscriber, and a subscriber queued on a relay that ended starts another; <br>• `Demand` comes on the first subscriber and after the last. <br>grpcproc's one pubsub bug fix (a19187f) was in this handling, which no proc check could see. Each topic and each relay is one process taking one message at a time, and every promise shows from outside. So a fuzzed simulation checks them on every run (Phase 2). A model would check again what the simulation sees; the ordering underneath is proc's, and proc's model checks it. Then, as leader: `docs/INVARIANTS.md`, each promise with its **Guards** and the proc invariants it **Builds on**; coverage at 100%; mutation testing in two passes | No `spec/`, no pure core, no conformance replay. A model comes if a bug put back (Phase 2) escapes the fuzzer, or the relay grows state of its own (After) |
| D6 | The proc promises pubsub builds on are named in proc's `docs/INVARIANTS.md` and guarded there. Two are not yet: a reply comes after what its callee sent the caller before it, on one node and across a link, which the replay rests on; a call its callee never answered fails with `ErrNoProc`, not a `RemoteError`, by which a subscriber tells a relay that ended from one that answered for its topic | Phase 1 adds both to proc first; pubsub's map cites them by ID |
| D7 | A replayed event carries the metadata it was published with, and nothing else. A process's send merges its metadata over that of the message it is handling (proc's `outgoing`). So in v0.17.0 a kept event goes out with any key of the `Subscribe` call that it lacks, a subscriber's tenant or baggage. proc gets a way to send with ctx's metadata alone, and the topic replays with it | A proc minor release before pubsub v0.1.0 (D8). A test subscribes with a key that the kept event lacks |
| D8 | The first tag is v0.1.0, and requires the proc release with D6 and D7 | Never tag a version not meant to exist, as the proxy keeps it |

## Open questions

A question goes here with its default until decided and the phase that
settles it, and moves to the decisions once settled.

| # | Question | Default | Settled in |
|---|---|---|---|
| Q1 | What does a subscriber learn of an event that a bound refused? A subscriber's mailbox limit makes the topic's send a dead letter, of which the topic is not told. A full link to a relay's node fails the send with `ErrLinkBusy`, which the topic ignores. Either way events go missing with no `Down`: v0.17.0's "nothing is missed" holds only without bounds | v0.1.0 says so, and the simulation checks for gaps only in runs without bounds. Later, events are numbered, so a subscriber sees a gap (After). The alternative for a full link: the topic ends the relay it could not send to, with a reason its subscribers see | Phase 1 |

## Phase 0: bootstrap

1. `git init` here, and the public GitHub repository
   `braid-services/pubsub`.
2. `go.mod`: `module braid.services/pubsub`, `go 1.27.1`, no requirements
   until code needs them; `doc.go`, the package clause and its doc.
3. `LICENSE` (MIT), leader's `.golangci.yml`, a README that points here.
4. `CLAUDE.md`: leader's working rules, without the core's and the
   model's, and with D5's.
5. CI: gofmt, vet, lint and tests.
6. braid.services serves `braid.services/pubsub` (D1).

Done when: CI runs on the empty module, and
`GOPROXY=direct go list -m braid.services/pubsub@main` resolves from a
module outside the repository.

## Phase 1: the port

In proc first: D6's two invariants with a guard each, and D7's send, in a
proc release. Then here:
- the wire, the topic, the relay and the API (D2);
- v0.17.0's tests, carried over, and a test for each behaviour its README
  gives;
- a test for D7;
- a test that a topic's node whose `Policy` refuses the topic's name fails
  a remote `Subscribe` with `ErrNoProc`;
- grpcproc's `examples/pubsub`, as a godoc example.

Done when: each behaviour of v0.17.0's README within D2 has a test,
coverage is 100% in CI, and Q1 is settled.

## Phase 2: the simulation

`FuzzTopics`: bytes read as operations on a `proctest` cluster of three
nodes in a synctest bubble:
- topics spawned, by a node or owned;
- events numbered by each topic's one publisher;
- local and remote subscribes, with deadlines that may run out midway;
- cancels, subscriber and topic exits, partitions, kills and restarts;
- in some runs, mailbox limits and `MaxQueued`.

A checker reads what the subscribers received, and the topics' and relays'
inspect maps once quiet:
- after a `Subscribe` that returned, the events start with what the topic
  kept, then follow each later one, in order and none twice; in runs
  without bounds, none is missed until the `Down`;
- the `Down` with the subscription's `Ref` is the last message from `From`,
  and its reason is the topic's, or `noconnection`;
- `Subscribe` fails with `ErrNoProc` for a topic that does not exist, and
  `ErrNoConnection` for a node it cannot reach; one that failed leaves the
  topic no subscriber;
- once quiet, a node has at most one relay per topic address and none
  without a subscriber, and each topic's subscribers are the live
  subscriptions;
- `Demand` alternates, true first, and the last says whether the topic has
  subscribers;
- nothing runs once the cluster stops.

The corpus runs in CI; `.github/workflows/nightly.yml` fuzzes, and has a
job per bug. `scripts/bugs.sh` puts each bug back in turn, and the fuzzer
must find it, from the tracked corpus first, as leader's does:
- `answerBeforeKept`: a relay answers before it hands on the kept events
  (a19187f);
- `replayAfterAnswer`: a topic answers, then sends what it kept;
- `monitorAfterCall`: a relay monitors its topic after calling it;
- `relayOutlives`: a relay outlives its last subscriber;
- `relayKeepsNone`: a relay keeps none of its topic's events;
- `wrappedRelayError`: a relay answers with its call's error, not the
  sentinel;
- `replayTwice`: a second `Subscribe` replays the kept events again;
- `staysAfterTimeout`: a `Subscribe` that gives up does not unsubscribe;
- `demandEach`: `Demand` comes with every subscriber.

Done when: the fuzzer runs a night clean in CI and finds each bug within
the nightly run.

## Phase 3: the map

`docs/INVARIANTS.md`: every promise, with the code that keeps it, its
**Guards**, and the proc invariants it **Builds on**.
`scripts/invariants.sh` checks it. Breaks on purpose confirm each guard.
Mutation testing runs weekly, in gremlins' pass and go-mutesting's.

Done when: every promise has a guard, every break is caught, and neither
mutation pass leaves a survivor unexplained.

## Phase 4: documentation

- The README: topics, subscriptions, demand, across nodes, inspecting,
  limits. v0.17.0's pointer to `node.Subscribe` goes, since proc has none:
  its `Hooks` are the node's tap.
- The package doc.
- `docs/DESIGN.md`: the relay, where the monitor goes, and why there is no
  model (D5).
- The site's page for the module.

Done when: each claim of the README, the package doc and `docs/DESIGN.md`
has been checked against the code.

## Phase 5: release

`RELEASING.md`, as leader's, with the nightly fuzz and the bugs put back
among the slow checks. `CHANGES.md` for v0.1.0: how to move from
grpcproc's `pubsub` at v0.17.0. v0.1.0 is tagged when:
- no question is left open;
- every check passes on the commit tagged;
- what cites this file stands without it, since it is deleted at the tag.

The site's prerelease note goes.

## After

Numbered events, so a subscriber sees a gap and resubscribes from what the
topic kept (Q1). Each later feature comes with its tests and its release.
