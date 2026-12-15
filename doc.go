// Package pubsub is publish/subscribe on braid.services/proc processes. A
// topic is a process: it keeps its subscribers and the last few events, and
// sends each event it is given to every subscriber, on any node. It uses
// only proc's public API.
//
// A topic owned by the process that publishes to it ends when that process
// does, and its subscribers receive the reason in a Down:
//
//	placed, err := pubsub.SpawnOwned[*orderspb.Placed](p, pubsub.Config{Name: "placed", Buffer: 100})
//	…
//	err = placed.Publish(ctx, p, &orderspb.Placed{Id: id})
//
// A process on any node subscribes by the topic's name:
//
//	placed := pubsub.Named[*orderspb.Placed]("orders", "placed")
//	sub, err := placed.Subscribe(ctx, p)
//	for {
//		m, err := p.Receive()
//		…	// an event is a message from sub.From; a Down with sub.Ref, the end of them
//	}
//
// A process subscribes to a topic of another node through a relay on its own
// node, which the first such subscriber starts and the last one's leaving
// ends. The topic sends each event once to each node, however many
// subscribers the node has, for each way they address it: its name, or its
// PID, each has a relay.
//
// The subscribers of one node receive each event itself, as proc hands a
// process of the sender's node the message sent, so none may change it: on
// the topic's node they share it with each other, the topic, and a
// publisher there; on another, with each other and the relay, which keeps
// it for later subscribers.
//
// A relay replays its own buffer to later subscribers. Events still on the
// way from its topic follow in order. Across nodes, allow monitors both
// ways, calls to the topic and sends to the relay. The receiving node's
// protobuf registry determines the Go type of a remote event.
//
// Events are delivered as proc delivers any message: at most once, and in
// order from one sender, so in the order the topic received them. A bound
// on a subscriber's mailbox or on a link may refuse an event, which is then
// missed with no Down.
package pubsub
