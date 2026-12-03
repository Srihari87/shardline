// shardline-coord is the client-facing coordinator.
//
//	shardline-coord -listen :7100 -meta meta:7000
package main

import (
	"context"
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Srihari87/shardline/cluster/coordinator"
	"github.com/Srihari87/shardline/cluster/kvpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	listen := flag.String("listen", ":7100", "address to listen on")
	metaAddr := flag.String("meta", "localhost:7000", "metadata service")
	httpAddr := flag.String("http", "", "dashboard and /metrics address, e.g. 127.0.0.1:8080 (off if empty)")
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
	g := grpc.NewServer(grpc.UnaryInterceptor(c.UnaryInterceptor()))
	kvpb.RegisterCoordinatorServer(g, c)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		g.GracefulStop()
	}()
	if *httpAddr != "" {
		hs := &http.Server{Addr: *httpAddr, Handler: c.HTTPHandler(), ReadHeaderTimeout: 5 * time.Second}
		go func() {
			log.Printf("coordinator: dashboard on http://%s", *httpAddr)
			if err := hs.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				log.Print(err)
			}
		}()
		defer hs.Close()
	}
	log.Printf("coordinator: listening on %s", *listen)
	if err := g.Serve(l); err != nil {
		log.Print(err)
	}
}
