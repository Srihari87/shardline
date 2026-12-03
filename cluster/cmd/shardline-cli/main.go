// shardline-cli talks to the coordinator.
//
//	shardline-cli [-addr localhost:7100] put KEY VALUE | get KEY | del KEY
//	shardline-cli scan [START [END [LIMIT]]]
//	shardline-cli query count|sum|min|max [-start S] [-end E] [-prefix P] [-no-pushdown]
//	shardline-cli submit count|sum|min|max [...same flags]  |  status ID  |  cancel ID
//	shardline-cli load N        write N demo keys with numeric values
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/Srihari87/shardline/cluster/kvpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func die(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	os.Exit(1)
}

func query(args []string) *kvpb.Query {
	if len(args) == 0 {
		die("missing operation: count|sum|min|max")
	}
	op, ok := kvpb.AggOp_value[strings.ToUpper(args[0])]
	if !ok {
		die("unknown operation %q", args[0])
	}
	fs := flag.NewFlagSet("query", flag.ExitOnError)
	start := fs.String("start", "", "range start")
	end := fs.String("end", "", "range end (exclusive)")
	prefix := fs.String("prefix", "", "key prefix")
	noPush := fs.Bool("no-pushdown", false, "ship every row to the coordinator")
	fs.Parse(args[1:])
	return &kvpb.Query{Op: kvpb.AggOp(op), Start: []byte(*start), End: []byte(*end), Prefix: []byte(*prefix), Pushdown: !*noPush}
}

func main() {
	addr := flag.String("addr", "localhost:7100", "coordinator address")
	flag.Parse()
	args := flag.Args()
	if len(args) == 0 {
		die("usage: shardline-cli put|get|del|scan|query|submit|status|cancel|load ...")
	}
	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		die("%v", err)
	}
	c := kvpb.NewCoordinatorClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	need := func(n int) {
		if len(args) < n {
			die("not enough arguments for %s", args[0])
		}
	}
	switch args[0] {
	case "put":
		need(3)
		_, err = c.Put(ctx, &kvpb.ClientPut{Key: []byte(args[1]), Value: []byte(args[2])})
	case "get":
		need(2)
		var r *kvpb.GetResponse
		if r, err = c.Get(ctx, &kvpb.ClientKey{Key: []byte(args[1])}); err == nil {
			if !r.Found {
				die("not found")
			}
			fmt.Println(string(r.Value))
		}
	case "del":
		need(2)
		_, err = c.Delete(ctx, &kvpb.ClientKey{Key: []byte(args[1])})
	case "scan":
		req := &kvpb.ClientScan{Limit: 100}
		if len(args) > 1 {
			req.Start = []byte(args[1])
		}
		if len(args) > 2 {
			req.End = []byte(args[2])
		}
		if len(args) > 3 {
			n, _ := strconv.Atoi(args[3])
			req.Limit = uint32(n)
		}
		var r *kvpb.ClientScanResponse
		if r, err = c.Scan(ctx, req); err == nil {
			for _, p := range r.Pairs {
				fmt.Printf("%s\t%s\n", p.Key, p.Value)
			}
		}
	case "query":
		var r *kvpb.QueryResult
		if r, err = c.Run(ctx, query(args[1:])); err == nil {
			fmt.Printf("%s = %d (has_value=%v) count=%d shards=%d bytes_moved=%d retries=%d\n",
				r.Op, r.Value, r.HasValue, r.Count, r.Shards, r.BytesMoved, r.Retries)
		}
	case "submit":
		var id *kvpb.JobId
		if id, err = c.Submit(ctx, query(args[1:])); err == nil {
			fmt.Println(id.Id)
		}
	case "status", "cancel":
		need(2)
		var st *kvpb.JobStatus
		if args[0] == "status" {
			st, err = c.Status(ctx, &kvpb.JobId{Id: args[1]})
		} else {
			st, err = c.Cancel(ctx, &kvpb.JobId{Id: args[1]})
		}
		if err == nil {
			fmt.Printf("%s %s %d/%d shards", st.Id, st.State, st.ShardsDone, st.ShardsTotal)
			if st.Result != nil {
				fmt.Printf(" result=%d", st.Result.Value)
			}
			if st.Error != "" {
				fmt.Printf(" error=%q", st.Error)
			}
			fmt.Println()
		}
	case "load":
		need(2)
		n, _ := strconv.Atoi(args[1])
		for i := 0; i < n && err == nil; i++ {
			k := fmt.Sprintf("%c%07d", 'a'+rune(i%26), i)
			_, err = c.Put(ctx, &kvpb.ClientPut{Key: []byte(k), Value: []byte(strconv.Itoa(i % 1000))})
		}
		if err == nil {
			fmt.Printf("loaded %d keys\n", n)
		}
	default:
		die("unknown command %q", args[0])
	}
	if err != nil {
		die("%v", err)
	}
}
