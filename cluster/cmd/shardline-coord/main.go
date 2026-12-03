// shardline-coord is the client-facing coordinator.
//
//	shardline-coord -listen :7100 -meta meta:7000
package main

import (
	"context"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/Srihari87/shardline/cluster/coordinator"
	"github.com/Srihari87/shardline/cluster/kvpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	listen := flag.String("listen", ":7100", "address to listen on")
	metaAddr := flag.String("meta", "localhost:7000", "metadata service")
	flag.Parse()
	conn, err := grpc.NewClient(*metaAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	c := coordinator.New(coordinator.Config{}, kvpb.NewMetaClient(conn))
	defer c.Close()
	l, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Fatal(err)
	}
	g := grpc.NewServer()
	kvpb.RegisterCoordinatorServer(g, c)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		g.GracefulStop()
	}()
	log.Printf("coordinator: listening on %s", *listen)
	if err := g.Serve(l); err != nil {
		log.Print(err)
	}
}
