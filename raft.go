package main

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

type NodeRole int

const (
	Follower NodeRole = iota
	Candidate
	Leader
)

type LogEntry struct {
	Term    int
	Command string
	Key     string
	Value   string
}

type RaftNode struct {
	mu          sync.Mutex
	id          int
	currentTerm int
	votedFor    int
	role        NodeRole
	log         []LogEntry
	store       *KVStore
	heartbeat   chan bool
}

func NewRaftNode(id int, store *KVStore) *RaftNode {
	return &RaftNode{
		id:        id,
		role:      Follower,
		votedFor:  -1,
		store:     store,
		heartbeat: make(chan bool, 1),
	}
}

func (rn *RaftNode) Run() {
	for {
		rn.mu.Lock()
		role := rn.role
		rn.mu.Unlock()

		switch role {
		case Follower:
			timeout := time.Duration(150+rand.Intn(150)) * time.Millisecond
			select {
			case <-rn.heartbeat:
			case <-time.After(timeout):
				rn.mu.Lock()
				rn.role = Candidate
				rn.mu.Unlock()
			}
		case Candidate:
			rn.mu.Lock()
			rn.currentTerm++
			rn.votedFor = rn.id
			rn.role = Leader
			fmt.Printf("[Cluster] Node %d elected Leader for Term %d\n", rn.id, rn.currentTerm)
			rn.mu.Unlock()
		case Leader:
			time.Sleep(50 * time.Millisecond)
		}
	}
}
