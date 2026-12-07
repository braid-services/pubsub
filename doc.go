// Package pubsub is publish/subscribe on braid.services/proc processes:
// topics a process publishes to and any node subscribes to, the last few
// events kept for whoever comes late, and each event sent once to each
// node.
//
// It is being ported from floatdrop/grpcproc's pubsub package, and nothing
// is usable yet.
package pubsub
