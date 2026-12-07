# CLAUDE.md

Guidance for Claude Code (claude.ai/code) working in this repository.

`braid.services/pubsub`, package `pubsub`, is publish/subscribe on
braid.services/proc processes: topics a process publishes to and any node
subscribes to, the last few events kept for whoever comes late, and each
event sent once to each node, through a relay there.

It is ported from floatdrop/grpcproc v0.17.0's pubsub package; grpcproc
is frozen: nothing is fixed there. `PLAN.md` says what comes and in what
order, until v0.1.0.

The package: `doc.go` (the package doc), `pubsub.go` (`Config`,
`Topic`, `Subscribe` and `Subscription`, the call and monitor a
subscription makes, `subscribe`), `topic.go` (`Spawn`, `SpawnOwned`,
`relayFor`, and the process of a topic or a relay: `topic`, `handle`,
its `subscribe`, `drop`, `publish`, `inspect`). `proto/braid/pubsub/v1`
is the wire, and `third_party/braid/proc/v1/proc.proto` a copy of the
proc it imports for the PID. Tests are grouped by behaviour, in files
named for it, with the helpers in `helpers_test.go`; events in tests are
`*wrapperspb.Int64Value`, and a `*wrapperspb.StringValue` is of another
type.

## Working rules

- **Every promise is checked from outside.** What the package promises
  shows in what subscribers receive, so each promise has a test, and the
  simulation's checker checks it on every run. One that rests on proc
  names the proc invariant it builds on. There is no model: proc's model
  checks the ordering underneath.
- **Target modern Go.** Invoke the `modern-go-guidelines:use-modern-go` skill
  before writing Go here, and follow it: prefer `slices`, `maps`, `cmp`,
  range-over-func, and the rest of what Go 1.27 offers over legacy patterns.
  (If the skill is not listed, install it:
  `/plugin install modern-go-guidelines@goland-claude-marketplace`.)
- **Never reimplement the standard library.** No hand-rolled `max`/`min`,
  `slices.Contains`, `slices.SortFunc`, `maps.Keys`, `cmp.Or`, `errors.Join`,
  `sync.OnceValue`. If a builtin or stdlib function does it, call it.
- **Dependencies are the standard library, braid.services/proc and
  protobuf**; for the tests, proc's `proctest`, and gRPC's `bufconn` for
  the godoc example's nodes, which cannot use `proctest` without a
  `testing.T`. What pubsub needs of proc is changed there, in
  github.com/braid-services, not worked around here.
- **Names on the wire say `braid`, names seen from Go say `pubsub`:** the
  proto package `braid.pubsub.v1`; error prefixes `pubsub: `.
- **Comments are short.** State what the code does or which invariant it
  carries, in one line where possible. Do not narrate the change, justify the
  edit, compare with the previous version, or record history: the deep
  rationale belongs in `docs/DESIGN.md` and in commit messages.
- **Review every change before committing it.** Run the gate below, then run
  the `code-review` skill over the diff, uncommitted changes included, and act
  on its findings; re-run it after a large follow-up change. A change is not
  finished, and not committed, until both pass. Only a trivial edit to prose
  or a test may skip the review.
- **Check behaviour claims against the code.** A README, godoc or DESIGN
  sentence about what the package does is a claim a reviewer verifies line by
  line; write it as one.
- **Before 1.0, prefer the cleaner API and the cleaner wire.** A minor
  release may break either; the release notes say how to move.
- **Before pushing:** fetch `origin/main` and rebase on it, then run the
  gate.

## Commands

```sh
go test -race -count=1 ./...                         # the suite; always with -race
go vet ./... && golangci-lint run ./...              # lint (config in .golangci.yml)
test -z "$(gofmt -l .)"                              # formatting gate
buf lint && buf generate                             # after editing a .proto
```

`buf generate` needs `protoc-gen-go` v1.36.12, the version CI regenerates
with.

The gate, as CI runs it. Run it before committing:

```sh
test -z "$(gofmt -l .)" && go vet ./... && golangci-lint run ./... \
  && scripts/invariants.sh && go test -race -count=1 ./...
```

CI also checks, and so does a change that touches them before it is
committed: that `buf lint` passes and `buf generate` changes no
`.pb.go`, and that `third_party`'s `proc.proto` is that of the proc
`go.mod` requires; coverage at 100%, which prints nothing when no
statement is left unrun; and that each bug of `scripts/bugs.sh`, put
back, fails a test:

```sh
go test -count=1 -coverprofile=cover.out . >/dev/null \
  && awk 'NR > 1 && $2 > 0 { runs[$1] += $NF } END { for (b in runs) if (runs[b] == 0) print b }' cover.out
scripts/bugs.sh
```

To work on pubsub with proc, a `go.work` (ignored by git) in this
directory with `use . ../proc` builds against the checkout beside it.

## Tooling caveats

- **golangci-lint v2** (CI pins v2.15.0) with `revive`'s `unused-receiver`
  and `unused-parameter` only, and `revive` excluded for `_test.go`.
