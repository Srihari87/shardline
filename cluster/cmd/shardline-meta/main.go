// shardline-meta serves the shard map.
//
//	shardline-meta -listen :7000 -nodes node1:7001,node2:7001,node3:7001 -splits g,n,t
package main

import (
	"flag"
	"log"
	"net"
	"strings"

	"github.com/Srihari87/shardline/cluster/kvpb"
	"github.com/Srihari87/shardline/cluster/meta"
	"github.com/Srihari87/shardline/cluster/shardmap"
	"google.golang.org/grpc"
)

func main() {
	listen := flag.String("listen", ":7000", "address to listen on")
	nodes := flag.String("nodes", "", "comma-separated node addresses (as nodes advertise them)")
	splits := flag.String("splits", "g,n,t", "comma-separated split keys; shard i starts at split i-1")
	flag.Parse()
	var sp [][]byte
	for _, s := range strings.Split(*splits, ",") {
		if s != "" {
			sp = append(sp, []byte(s))
		}
	}
	m, err := shardmap.New(1, strings.Split(*nodes, ","), sp)
	if err != nil {
		log.Fatal(err)
	}
	srv, err := meta.New(m)
	if err != nil {
		log.Fatal(err)
	}
	l, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Fatal(err)
	}
	g := grpc.NewServer()
	kvpb.RegisterMetaServer(g, srv)
	log.Printf("meta: %d shards on %d nodes, listening on %s", len(m.Shards), len(strings.Split(*nodes, ",")), *listen)
	log.Fatal(g.Serve(l))
}
