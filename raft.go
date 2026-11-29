package main

import (
	"encoding/json"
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
	Index   int
	Term    int
	Command string
	Key     string
	Value   string
}

type RequestVoteArgs struct {
	Term         int
	CandidateID  int
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term         int
	LeaderID     int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term    int
	Success bool
}

type RaftNode struct {
	mu                sync.Mutex
	id                int
	peers             []*RaftNode
	currentTerm       int
	votedFor          int
	role              NodeRole
	log               []LogEntry
	commitIndex       int
	lastApplied       int
	lastIncludedIndex int
	lastIncludedTerm  int
	snapshot          []byte
	store             *KVStore
	heartbeat         chan bool
	stopCh            chan struct{}
}

func NewRaftNode(id int, store *KVStore) *RaftNode {
	return &RaftNode{
		id:        id,
		role:      Follower,
		votedFor:  -1,
		store:     store,
		heartbeat: make(chan bool, 1),
		stopCh:    make(chan struct{}),
	}
}

func (rn *RaftNode) SetPeers(peers []*RaftNode) {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	rn.peers = peers
}

func (rn *RaftNode) lastLogInfo() (int, int) {
	if len(rn.log) == 0 {
		return rn.lastIncludedIndex, rn.lastIncludedTerm
	}
	last := rn.log[len(rn.log)-1]
	return last.Index, last.Term
}

func (rn *RaftNode) RequestVote(args RequestVoteArgs) RequestVoteReply {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	if args.Term > rn.currentTerm {
		rn.currentTerm = args.Term
		rn.role = Follower
		rn.votedFor = -1
	}

	reply := RequestVoteReply{Term: rn.currentTerm, VoteGranted: false}
	if args.Term < rn.currentTerm {
		return reply
	}

	lastIdx, lastTerm := rn.lastLogInfo()
	upToDate := args.LastLogTerm > lastTerm ||
		(args.LastLogTerm == lastTerm && args.LastLogIndex >= lastIdx)

	if (rn.votedFor == -1 || rn.votedFor == args.CandidateID) && upToDate {
		rn.votedFor = args.CandidateID
		reply.VoteGranted = true
		select {
		case rn.heartbeat <- true:
		default:
		}
	}
	return reply
}

func (rn *RaftNode) AppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	if args.Term < rn.currentTerm {
		return AppendEntriesReply{Term: rn.currentTerm, Success: false}
	}

	if args.Term > rn.currentTerm || rn.role != Follower {
		rn.currentTerm = args.Term
		rn.role = Follower
		rn.votedFor = -1
	}

	select {
	case rn.heartbeat <- true:
	default:
	}

	for _, entry := range args.Entries {
		if entry.Index > rn.lastIncludedIndex+len(rn.log) {
			rn.log = append(rn.log, entry)
		}
	}

	if args.LeaderCommit > rn.commitIndex {
		lastIdx, _ := rn.lastLogInfo()
		if args.LeaderCommit < lastIdx {
			rn.commitIndex = args.LeaderCommit
		} else {
			rn.commitIndex = lastIdx
		}
		rn.applyCommittedLocked()
	}

	return AppendEntriesReply{Term: rn.currentTerm, Success: true}
}

func (rn *RaftNode) applyCommittedLocked() {
	for rn.lastApplied < rn.commitIndex {
		rn.lastApplied++
		sliceIdx := rn.lastApplied - rn.lastIncludedIndex - 1
		if sliceIdx >= 0 && sliceIdx < len(rn.log) {
			entry := rn.log[sliceIdx]
			if entry.Command == "SET" {
				rn.store.Set(entry.Key, entry.Value)
			}
		}
	}
}

// Propose replicates a command through the active leader to a majority quorum.
func (rn *RaftNode) Propose(command, key, value string) bool {
	rn.mu.Lock()
	if rn.role != Leader {
		rn.mu.Unlock()
		return false
	}

	lastIdx, _ := rn.lastLogInfo()
	entry := LogEntry{
		Index:   lastIdx + 1,
		Term:    rn.currentTerm,
		Command: command,
		Key:     key,
		Value:   value,
	}
	rn.log = append(rn.log, entry)
	term := rn.currentTerm
	leaderID := rn.id
	peers := append([]*RaftNode{}, rn.peers...)
	rn.mu.Unlock()

	acks := 1 // Leader counts itself
	for _, peer := range peers {
		if peer.id == leaderID {
			continue
		}
		res := peer.AppendEntries(AppendEntriesArgs{
			Term:         term,
			LeaderID:     leaderID,
			Entries:      []LogEntry{entry},
			LeaderCommit: entry.Index,
		})
		if res.Success {
			acks++
		}
	}

	if acks > len(peers)/2 {
		rn.mu.Lock()
		rn.commitIndex = entry.Index
		rn.applyCommittedLocked()
		rn.mu.Unlock()
		return true
	}
	return false
}

// TakeSnapshot serializes the KV state and compacts log entries up to lastApplied.
func (rn *RaftNode) TakeSnapshot() error {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	if rn.lastApplied <= rn.lastIncludedIndex {
		return nil
	}

	rn.store.mu.RLock()
	data, err := json.Marshal(rn.store.data)
	rn.store.mu.RUnlock()
	if err != nil {
		return err
	}

	cut := rn.lastApplied - rn.lastIncludedIndex
	if cut <= len(rn.log) {
		rn.lastIncludedTerm = rn.log[cut-1].Term
		rn.log = append([]LogEntry{}, rn.log[cut:]...)
		rn.lastIncludedIndex = rn.lastApplied
		rn.snapshot = data
	}
	return nil
}

func (rn *RaftNode) Run() {
	for {
		select {
		case <-rn.stopCh:
			return
		default:
		}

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
			case <-rn.stopCh:
				return
			}

		case Candidate:
			rn.mu.Lock()
			rn.currentTerm++
			rn.votedFor = rn.id
			term := rn.currentTerm
			id := rn.id
			lastIdx, lastTerm := rn.lastLogInfo()
			peers := append([]*RaftNode{}, rn.peers...)
			rn.mu.Unlock()

			votes := 1
			for _, peer := range peers {
				if peer.id == id {
					continue
				}
				reply := peer.RequestVote(RequestVoteArgs{
					Term:         term,
					CandidateID:  id,
					LastLogIndex: lastIdx,
					LastLogTerm:  lastTerm,
				})
				if reply.VoteGranted {
					votes++
				}
			}

			rn.mu.Lock()
			if rn.role == Candidate && rn.currentTerm == term && votes > len(peers)/2 {
				rn.role = Leader
				fmt.Printf("[Cluster] Node %d elected Leader for Term %d (votes: %d/%d)\n", id, term, votes, len(peers))
			} else if rn.role == Candidate {
				rn.role = Follower
			}
			rn.mu.Unlock()

		case Leader:
			rn.mu.Lock()
			term := rn.currentTerm
			id := rn.id
			commitIdx := rn.commitIndex
			peers := append([]*RaftNode{}, rn.peers...)
			rn.mu.Unlock()

			for _, peer := range peers {
				if peer.id == id {
					continue
				}
				peer.AppendEntries(AppendEntriesArgs{
					Term:         term,
					LeaderID:     id,
					LeaderCommit: commitIdx,
				})
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
}
