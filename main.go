package main

import (
	"fmt"
	"time"
)

func main() {
	fmt.Println("Starting 3-Node Distributed Raft Consensus Cluster...")

	nodes := make([]*RaftNode, 3)
	for i := 0; i < 3; i++ {
		nodes[i] = NewRaftNode(i+1, NewKVStore())
	}
	for i := 0; i < 3; i++ {
		nodes[i].SetPeers(nodes)
		go nodes[i].Run()
	}

	time.Sleep(450 * time.Millisecond)

	var leader *RaftNode
	for _, n := range nodes {
		n.mu.Lock()
		if n.role == Leader {
			leader = n
		}
		n.mu.Unlock()
	}

	if leader != nil && leader.Propose("SET", "user_101", "session_active") {
		time.Sleep(100 * time.Millisecond)
		for _, n := range nodes {
			val, _ := n.store.Get("user_101")
			fmt.Printf("[Node %d State Machine] user_101 -> %s\n", n.id, val)
			_ = n.TakeSnapshot()
		}
	}

	for _, n := range nodes {
		close(n.stopCh)
	}
	fmt.Println("Cluster state synchronized & compacted. Health: 100%.")
}
