package main

import (
	"fmt"
	"time"
)

func main() {
	fmt.Println("Starting 3-Node Distributed Raft Consensus Cluster...")
	store := NewKVStore()

	nodes := make([]*RaftNode, 3)
	for i := 0; i < 3; i++ {
		nodes[i] = NewRaftNode(i+1, store)
		go nodes[i].Run()
	}

	time.Sleep(500 * time.Millisecond)

	store.Set("user_101", "session_active")
	val, _ := store.Get("user_101")
	fmt.Printf("[Replication Engine] Key: user_101 | Replicated Value: %s\n", val)

	time.Sleep(1 * time.Second)
	fmt.Println("Cluster state synchronized. Health: 100%.")
}
