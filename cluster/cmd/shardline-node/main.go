// shardline-node serves the shards the metadata service assigns to -advertise.
//
//	shardline-node -listen :7001 -advertise node1:7001 -dir /data -meta meta:7000
package main

import (
	"context"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Srihari87/shardline/cluster/kvpb"
	"github.com/Srihari87/shardline/cluster/node"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	listen := flag.String("listen", ":7001", "address to listen on")
	advertise := flag.String("advertise", "", "this node's address in the shard map")
	dir := flag.String("dir", "/data", "data directory")
	metaAddr := flag.String("meta", "localhost:7000", "metadata service")
	backend := flag.String("backend", "pread", "engine I/O backend")
	sync := flag.Bool("sync", true, "fsync every write")
	memtableKB := flag.Int("memtable-kb", 0, "engine memtable size in KiB (0 = engine default, 4 MiB)")
	flag.Parse()

	conn, err := grpc.NewClient(*metaAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	n, err := node.New(node.Config{Addr: *advertise, Dir: *dir, Backend: *backend, Sync: *sync, Memtable: *memtableKB << 10},
		kvpb.NewMetaClient(conn))
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	for { // wait for the metadata service
		if err = n.Refresh(ctx); err == nil || ctx.Err() != nil {
			break
		}
		log.Printf("node: waiting for meta: %v", err)
		time.Sleep(time.Second)
	}
	go n.RefreshLoop(ctx, 2*time.Second)

	l, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Fatal(err)
	}
	g := grpc.NewServer(grpc.MaxRecvMsgSize(32 << 20))
	kvpb.RegisterNodeServer(g, n)
	go func() {
		<-ctx.Done()
		g.GracefulStop()
	}()
	log.Printf("node %s: listening on %s, data in %s", *advertise, *listen, *dir)
	if err := g.Serve(l); err != nil {
		log.Print(err)
	}
	n.Close()
}
