package pubsub_test

import (
	"context"
	"fmt"
	"log"
	"log/slog"
	"net"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/proc"
	"braid.services/pubsub"
)

// inventory takes reservations, and publishes the stock left after each to
// a topic it owns. The topic keeps the last two levels for whoever
// subscribes later, and ends when inventory does.
func inventory(p *proc.Process[*wrapperspb.Int64Value]) error {
	stock, err := pubsub.SpawnOwned[*wrapperspb.Int64Value](p, pubsub.Config{Name: "stock", Buffer: 2})
	if err != nil {
		return err
	}
	left := int64(10)
	for {
		m, err := p.Receive()
		if err != nil {
			return err
		}
		left -= m.Body.GetValue()
		_ = stock.Publish(p.Context(), p, wrapperspb.Int64(left))
		_ = m.Reply(wrapperspb.Int64(left), nil)
	}
}

// dashboard subscribes to the stock topic of another node, telling
// subscribed how that went, and prints each level until the topic ends,
// telling seen of each. Its mailbox takes the topic's events, so they are
// plain messages to it.
func dashboard(subscribed chan<- error, done chan<- struct{}, seen chan<- int64) func(*proc.Process[*wrapperspb.Int64Value]) error {
	return func(p *proc.Process[*wrapperspb.Int64Value]) error {
		defer close(done)
		ctx, cancel := context.WithTimeout(p.Context(), 5*time.Second)
		defer cancel()
		sub, err := pubsub.Named[*wrapperspb.Int64Value]("warehouse", "stock").Subscribe(ctx, p)
		subscribed <- err
		if err != nil {
			return err
		}
		for {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			if m.Down != nil && m.Down.Ref == sub.Ref {
				fmt.Println("stock ended:", m.Down.Reason)
				return nil
			}
			fmt.Println("left:", m.Body.GetValue())
			seen <- m.Body.GetValue()
		}
	}
}

// A topic on one node, a subscriber on another: the subscriber gets what
// the topic kept, then each event as it is published, then the topic's end.
func Example() {
	nodes, stop := startNodes("warehouse", "shop")
	defer stop()
	warehouse, shop := nodes[0], nodes[1]
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	inv, err := warehouse.Spawn(inventory, proc.WithName("inventory"))
	if err != nil {
		log.Fatal(err)
	}
	reserve := proc.Named[*wrapperspb.Int64Value]("warehouse", "inventory")

	// Three reservations before anyone listens: the topic keeps the last two.
	for range 3 {
		if _, err := reserve.Call[*wrapperspb.Int64Value](ctx, shop, wrapperspb.Int64(1)); err != nil {
			log.Fatal(err)
		}
	}

	// The dashboard subscribes from the other node, and gets those two first.
	subscribed, done, seen := make(chan error, 1), make(chan struct{}), make(chan int64, 8)
	if _, err := shop.Spawn(dashboard(subscribed, done, seen)); err != nil {
		log.Fatal(err)
	}
	if err := <-subscribed; err != nil {
		log.Fatal(err)
	}

	// What is published from now on reaches it as it happens.
	if _, err := reserve.Call[*wrapperspb.Int64Value](ctx, shop, wrapperspb.Int64(2)); err != nil {
		log.Fatal(err)
	}

	// The topic is inventory's: when inventory exits, the dashboard learns
	// that the topic ended, and why. An event the topic has not taken yet
	// when it ends is lost, so the example waits for the last to be seen.
	for last := false; !last; {
		select {
		case n := <-seen:
			last = n == 5
		case <-done:
			log.Fatal("the dashboard ended before the last event")
		case <-ctx.Done():
			log.Fatal(ctx.Err())
		}
	}
	if err := warehouse.Exit(ctx, inv, "closing"); err != nil {
		log.Fatal(err)
	}
	<-done
	// Output:
	// left: 8
	// left: 7
	// left: 5
	// stock ended: closing
}

// startNodes runs a node for each name, linked over in-memory connections,
// and returns them with a func that stops them.
func startNodes(names ...string) (nodes []*proc.Node, stop func()) {
	listeners, addrs := map[string]*bufconn.Listener{}, proc.StaticResolver{}
	for _, name := range names {
		listeners[name], addrs[name] = bufconn.Listen(1<<20), "passthrough:///"+name
	}
	dial := grpc.WithContextDialer(func(ctx context.Context, name string) (net.Conn, error) {
		return listeners[name].DialContext(ctx)
	})
	var servers []*grpc.Server
	var serving sync.WaitGroup
	for _, name := range names {
		node, err := proc.NewNode(proc.Config{
			Name:     name,
			Resolver: addrs,
			Admit:    proc.AdmitAll,
			DialOptions: func(string) []grpc.DialOption {
				return []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials()), dial}
			},
			Logger: slog.New(slog.DiscardHandler),
		})
		if err != nil {
			panic(err)
		}
		srv := grpc.NewServer()
		node.Register(srv)
		serving.Go(func() { _ = srv.Serve(listeners[name]) })
		if err := node.Start(context.Background()); err != nil {
			panic(err)
		}
		nodes, servers = append(nodes, node), append(servers, srv)
	}
	return nodes, func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for i, node := range nodes {
			if err := node.Stop(ctx); err != nil {
				panic(err)
			}
			servers[i].Stop()
		}
		serving.Wait()
	}
}
