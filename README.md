# pubsub

Publish/subscribe for [braid.services/proc](https://github.com/braid-services/proc),
package `pubsub`: topics a process publishes to and any node subscribes
to, the last few events kept for whoever comes late, and each event sent
once to each node.

It is being ported from
[floatdrop/grpcproc](https://github.com/floatdrop/grpcproc)'s pubsub
package. Nothing here is usable yet; [PLAN.md](PLAN.md) says what comes
and in what order.
