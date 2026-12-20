#!/usr/bin/env bash
# Puts each bug listed below back, one at a time, with go test -overlay, and
# checks that it is caught. The tree is not touched. It
# exits 0 only when every bug is caught.
#
#   scripts/bugs.sh             each bug: the package's tests fail, and
#                               which did
#   scripts/bugs.sh fuzz [time] each bug: FuzzTopics breaks the promise the
#                               bug must break, in one of 20 replays of the
#                               tracked corpus, or else, when they all pass,
#                               by fuzzing within time (default 10m), in a
#                               copy of the tree whose corpus passes 20
#                               replays, each bug from the tracked corpus
#                               alone
#   scripts/bugs.sh list        the names of the bugs
#
# BUGS, a comma-separated list of names, puts only those back.
set -uo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
mode=${1:-tests}
fuzztime=${2:-10m}
case $mode in
tests | fuzz | list) ;;
*)
  echo "usage: scripts/bugs.sh [tests | fuzz [time] | list]" >&2
  exit 2
  ;;
esac
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
failures=0

fail() {
  echo "FAIL $*"
  failures=$((failures + 1))
}

# corpus resets the copy's fuzz corpus to the files git tracks.
corpus() {
  rm -rf "$tree/testdata/fuzz" "$GOCACHE/fuzz"
  git -C "$root" ls-files -z testdata/fuzz | (cd "$root" && xargs -0 -I{} rsync -R {} "$tree/")
}

tree=$root
if [ "$mode" = fuzz ]; then
  tree=$tmp/tree
  rsync -a --exclude .git --exclude .claude --exclude 'go.work*' --exclude testdata/fuzz "$root/" "$tree/"
  export GOWORK=off GOCACHE=$tmp/gocache
  corpus
  if ! (cd "$tree" && go test -count=20 -run '^FuzzTopics$' .) >"$tmp/clean.txt" 2>&1; then
    echo "FAIL the corpus fails with no bug put back"
    tail -20 "$tmp/clean.txt"
    exit 1
  fi
fi

ran=,
# bug <name> <promises> <file> <perl substitution>: the file with the
# substitution made must build, and be caught: by a test that fails, or
# with fuzz, by FuzzTopics breaking one of promises, a |-separated list.
bug() {
  local name=$1 promises=$2 file=$tree/$3 expr=$4
  if [ "$mode" = list ]; then
    echo "$name"
    return 0
  fi
  [[ -z ${BUGS:-} || ,$BUGS, == *,$name,* ]] || return 0
  ran=$ran$name,
  perl -0pe "$expr" "$file" >"$tmp/$name.go"
  if cmp -s "$file" "$tmp/$name.go"; then
    fail "$name: the substitution matched nothing"
    return
  fi
  printf '{"Replace": {"%s": "%s"}}' "$file" "$tmp/$name.go" >"$tmp/overlay.json"
  # FuzzTopics fails with the promises it saw broken, as a quoted list of
  # "Name: how"; any other failure is not a catch.
  local caught='--- FAIL'
  [ "$mode" != fuzz ] || caught="\"($promises): "
  local start=$SECONDS
  if [ "$mode" = fuzz ]; then
    corpus # nothing the last bug's fuzzing found
    # The corpus 20 times, every replay run, so that any one may break the
    # bug's promise; then the fuzzer if they all passed, as it stops at the
    # first input that fails.
    (cd "$tree" && go test -count=20 -run '^FuzzTopics$' -overlay "$tmp/overlay.json" .) >"$tmp/$name.txt" 2>&1
    if ! grep -q -- '--- FAIL\|build failed\|setup failed' "$tmp/$name.txt"; then
      (cd "$tree" && go test -run '^$' -fuzz '^FuzzTopics$' -fuzztime "$fuzztime" -overlay "$tmp/overlay.json" .) >>"$tmp/$name.txt" 2>&1
    fi
  else
    (cd "$tree" && go test -race -count=1 -overlay "$tmp/overlay.json" .) >"$tmp/$name.txt" 2>&1
  fi
  if grep -qE -- "$caught" "$tmp/$name.txt"; then
    echo "ok   $name ($((SECONDS - start)) s)"
    if [ "$mode" = fuzz ]; then
      grep -m1 -oE "\"($promises): ([^\"\\\\]|\\\\.)*\"" "$tmp/$name.txt" | sed -E 's/^"/       /; s/"$//'
    else
      sed -n 's/^--- FAIL: \([A-Za-z0-9_]*\).*/\1/p' "$tmp/$name.txt" | sort -u | paste -sd ' ' - | sed 's/^/       /'
    fi
  elif grep -q 'build failed\|setup failed' "$tmp/$name.txt"; then
    fail "$name: does not build"
    cat "$tmp/$name.txt"
  elif grep -q -- '--- FAIL' "$tmp/$name.txt"; then
    fail "$name: failed otherwise"
    grep -m5 -- 'panic\|--- FAIL\|_test.go' "$tmp/$name.txt"
  else
    fail "$name: not caught"
    tail -3 "$tmp/$name.txt"
  fi
}

topic=topic.go
pubsub=pubsub.go
# A relay answers before it hands on the kept events.
bug answerBeforeKept KeptFirst $topic 's/\tif t\.up != nil && !t\.up\.caughtUp \{/\tif false && t.up != nil && !t.up.caughtUp {/'
# A topic answers, then sends what it kept.
bug replayAfterAnswer KeptFirst $topic 's/\t\tfor i := range t\.kept \{\n(.*?)\n\t\t\}\n/\t\tdefer func() {\n\t\tfor i := range t.kept {\n$1\n\t\t}\n\t\t}()\n/s'
# Monitor only after the call. A self-monitor supplies a unique attempt
# so that a stale Cancel still cannot undo a later subscription.
bug monitorAfterCall DownLast $pubsub 's/\t\tref := p\.Monitor\(to\)\n\t\tr, err := to\.Call\[\*pubsubv1\.Subscribed\]\(ctx, p, &pubsubv1\.Subscribe\{Type: typ, Attempt: ref\.ID\}\)\n\t\tif err == nil \{\n/\t\tref := p.Monitor(p.PID())\n\t\tp.Demonitor(ref)\n\t\tr, err := to.Call[*pubsubv1.Subscribed](ctx, p, &pubsubv1.Subscribe{Type: typ, Attempt: ref.ID})\n\t\tif err == nil {\n\t\t\tref = p.Monitor(to)\n/'
# A relay outlives its last subscriber.
bug relayOutlives Subscribers $topic 's/\tif t\.up != nil \{\n\t\treturn &proc\.ExitError\{Reason: proc\.ReasonNormal\}\n\t\}\n\treturn nil\n\}/\treturn nil\n}/'
# A relay keeps none of its topic's events.
bug relayKeepsNone 'KeptFirst|NoneMissed' $topic 's/\tif t\.cfg\.Buffer > 0 \{/\tif t.up == nil && t.cfg.Buffer > 0 {/'
# A relay answers with its call's error, not the sentinel.
bug wrappedRelayError SubscribeFails $topic 's/_ = m\.Reply\(nil, toRelay\(err\)\)/_ = m.Reply(nil, err)/'
# A second Subscribe replays the kept events again.
bug replayTwice 'InOrder|Demand' $topic 's/if _, ok := t\.subs\[m\.From\]; !ok \{/if _, ok := t.subs[m.From]; true || !ok {/'
# A Subscribe that gives up does not unsubscribe.
bug staysAfterTimeout Subscribers $pubsub 's/\t\tif ctx\.Err\(\) != nil \{\n\t\t\t_ = p\.SendTo\(to, &pubsubv1\.Unsubscribe/\t\tif false && ctx.Err() != nil {\n\t\t\t_ = p.SendTo(to, &pubsubv1.Unsubscribe/'
# Demand comes with every subscriber.
bug demandEach Demand $topic 's/\t\tif len\(t\.subs\) == 1 \{\n\t\t\tt\.demand\(true\)/\t\t{\n\t\t\tt.demand(true)/'
# A replayed event carries the subscriber's metadata too.
bug replayInherits InOrder $topic 's/proc\.WithOnlyMetadata\(t\.p\.Context\(\), k\.md\)/proc.WithMetadata(t.p.Context(), k.md)/'
# A Demand carries the metadata of the subscriber's message.
bug demandInherits Demand $topic 's/proc\.WithOnlyMetadata\(t\.p\.Context\(\), nil\)/t.p.Context()/'
# A relay whose topic ends first leaves its waiting subscribers unanswered,
# with the events it handed on.
bug relayLeavesWaiters 'Strays|InOrder' $topic 's/\t\t\tt\.answerWaiting\(\)\n\t\t\treturn &proc\.ExitError/\t\t\treturn &proc.ExitError/'
# An Unsubscribe that names an attempt removes the subscriber all the same.
bug anyAttempt 'Subscribers|NoneMissed|DownLast' $topic 's/ok && body\.GetAttempt\(\) == s\.attempt/ok \&\& (true || body.GetAttempt() == s.attempt)/'
# A relay monitors the name before looking it up: its call may reach
# another process.
bug nameMonitor DownLast $pubsub 's/\t\tdefault:\n(\t\t\tf, err := to\.Call[^\n]*\n\t\t\tif err != nil \{\n)(.*?\n\t\t\}\n)(\t\tref := p\.Monitor\(to\)\n)/\t\t}\n$3\t\tif to.Name() != "" {\n$1\t\t\t\tp.Demonitor(ref)\n$2/s'
# A topic sends each event to one subscriber only.
bug sendsToOne 'KeptFirst|InOrder|NoneMissed' $topic 's/(\t\t_ = t\.p\.SendTo\(pid, m\.Body\)\n)/$1\t\tbreak\n/'
# A relay whose topic ends ends normally, not with the topic's reason.
bug relayEndsNormal DownLast $topic 's/\t\t\treturn &proc\.ExitError\{Reason: m\.Down\.Reason\}/\t\t\treturn &proc.ExitError{Reason: proc.ReasonNormal}/'
# A Subscribe that fails keeps its monitor, whose Down comes.
bug failKeepsMonitor DownLast $pubsub 's/\t\tp\.Demonitor\(ref\)\n\t\tif ctx\.Err/\t\tif ctx.Err/'
# Cancel does not tell the topic.
bug cancelStays 'Subscribers|Demand' $pubsub 's/\t_ = p\.SendTo\(s\.From, &pubsubv1\.Unsubscribe\{Attempt: s\.attempt\}\)\n//'
# A topic told to exit ends with what was queued unsent.
bug noDrain NoneMissed $topic 's/\t\t\tt\.drain\(\)\n//'
# The last subscriber leaves with no Demand.
bug noDemandOff Demand $topic 's/\tt\.demand\(false\)\n//'

[ "$mode" != list ] || exit 0
bugs=${BUGS:-}
for name in ${bugs//,/ }; do
  [[ $ran == *,$name,* ]] || fail "$name: no such bug"
done
[ "$failures" -eq 0 ] && echo "ok: every bug caught" || echo "$failures failed"
[ "$failures" -eq 0 ]
