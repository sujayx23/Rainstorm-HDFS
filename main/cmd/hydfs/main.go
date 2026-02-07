package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"math/rand"
	"net"
	"net/rpc"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

var CLUSTER_NODES = []string{
	"172.22.158.235:8000",
	"172.22.95.165:8001",
	"172.22.154.236:8002",
	"172.22.158.236:8003",
	"172.22.95.166:8004",
	"172.22.154.237:8005",
	"172.22.158.237:8006",
	"172.22.95.167:8007",
	"172.22.154.238:8008",
	"172.22.158.238:8009",
	// "127.0.0.1:8000",
    // "127.0.0.1:8001",
    // "127.0.0.1:8002",
}

type TriggerAppendRequest struct {
	HyDFSFileName string // File to append to
	LocalData     []byte // Data to append
	ClientId      string
	ClientSeqNum  int64
	RequestId     string
}
const (
	REPLICATION_FACTOR = 3 // To tolerate 2 failures
	WRITE_QUORUM       = 2 // Majority quorum for writes
	READ_QUORUM        = 2 // Majority quorum for reads
)

type RingId uint64
type Member struct {
	Addr    string
	IsAlive bool
}

type MembershipList struct {
	Nodes      map[RingId]Member // Ring ID -> Node info
	SortedRing []RingId          // Sorted ring IDs for efficient successor lookup
	mu         sync.RWMutex
}

// FileUpdate represents a single append operation
type FileUpdate struct {
	UpdateId        string // "clientId:seqNum" for deduplication
	ClientId        string
	ClientSeqNum    int64 // Client's sequence number
	Data            []byte
	Size            int64
	GlobalTimestamp int64
}

// FileMetadata tracks file state and versioning
type FileMetadata struct {
	FileName    string
	FileId      RingId
	CreateTime  time.Time
	TotalSize   int64
	NumUpdates  int64
	LastMerged  time.Time
	VersionHash string // Hash of all updates for consistency checking
}

type FileLog struct {
	Metadata  FileMetadata
	Updates   map[string]*FileUpdate
	ClientSeq map[string]int64
	mu        sync.RWMutex
}

// FileSystem manages all files on this node
type FileSystem struct {
	Files         map[RingId]*FileLog // FileId -> FileLog
	PendingMerges map[RingId]bool     // Files currently being merged
	mu            sync.RWMutex
}

// HyDFSNode represents a single node in the system
type HyDFSNode struct {
	NodeId     RingId
	Addr       string
	Port       int
	Membership *MembershipList
	FileSystem *FileSystem

	// Client state tracking for read-my-writes
	ClientStates  map[string]*ClientState
	clientStateMu sync.RWMutex

	// Re-replication tracking
	ReplicationQueue chan RingId // Files needing re-replication
	RebalanceQueue   chan RingId // Files needing rebalancing

	// Failure detection
	HeartbeatInterval time.Duration
	FailureTimeout    time.Duration
	LastHeartbeat     map[RingId]time.Time
	heartbeatMu       sync.RWMutex

	FileReplicaMap map[RingId][]RingId // FileId -> list of replica nodeIds
	replicaMapMu   sync.RWMutex

	// Pending operations for consistency
	PendingOps   map[string]*PendingOperation // RequestId -> operation
	pendingOpsMu sync.RWMutex

	fd *Node
	isOrchestrator bool
}

// ClientState tracks per-client information for consistency
type ClientState struct {
	ClientId string

	LastSeqNum          map[RingId]int64
	LastGlobalTimestamp map[RingId]int64

	PendingWrites map[string]bool
	mu            sync.RWMutex
}
type PendingOperation struct {
	Type      string // "append", "create", "merge"
	FileId    RingId
	ClientId  string
	StartTime time.Time
	Responses int // Count of responses received
}

type CreateFileDTO struct {
	Metadata FileMetadata
	Updates  map[string]*FileUpdate
}

type CreateRequest struct {
	FileName    string
	FileContent []byte
	ClientId    string
	RequestId   string
}

type CreateResponse struct {
	Success  bool
	Error    string
	Replicas []RingId // Which nodes have the file
}
type AppendRequest struct {
	FileName string
	FileId   RingId
	Update   *FileUpdate // Send the update object

	// Client includes its last-known timestamp for this file
	LastKnownGlobalTimestamp int64
	RequestId                string
	IsOwnerAssignment        bool
}

type AppendResponse struct {
	Success  bool
	Error    string
	Replicas []RingId

	// Coordinator returns the timestamp it assigned
	AssignedGlobalTimestamp int64
}

type GetRequest struct {
	FileName  string
	FileId    RingId
	ClientId  string
	RequestId string
}

type GetResponse struct {
	Success     bool
	Error       string
	FileContent []byte
	Metadata    FileMetadata
	NumUpdates  int64
}

type MergeRequest struct {
	FileName  string
	FileId    RingId
	RequestId string
}

type MergeResponse struct {
	Success bool
	Error   string
}

// UpdatesDTO is used to transfer the set of updates for a file between replicas during merge.
type UpdatesDTO struct {
	FileId   RingId
	FileName string
	Updates  map[string]*FileUpdate
}

// InstallMergedDTO carries the fully merged state to be installed on a replica.
type InstallMergedDTO struct {
	Metadata FileMetadata
	Updates  map[string]*FileUpdate
}

func (n *HyDFSNode) init() {
	if n.FileSystem == nil {
		n.FileSystem = &FileSystem{
			Files:         make(map[RingId]*FileLog),
			PendingMerges: make(map[RingId]bool),
		}
	}
	if n.FileReplicaMap == nil {
		n.FileReplicaMap = make(map[RingId][]RingId)
	}
	if n.ClientStates == nil {
		n.ClientStates = make(map[string]*ClientState)
	}
	if n.Membership == nil {
		n.Membership = &MembershipList{
			Nodes:      make(map[RingId]Member),
			SortedRing: []RingId{},
		}
	}
	// TODO: You will need to populate n.Membership
	// from your MP2 failure detector.
	host, port, _ := strings.Cut(CLUSTER_NODES[0], ":")
	n.isOrchestrator = (n.NodeId == HashToRing(normalizeHost(host)+":"+port))
}

// Hash function for consistent hashing
func HashToRing(filename string) RingId {
	h := sha256.Sum256([]byte(filename))
	return RingId(binary.BigEndian.Uint64(h[:8]))
}

// ============================================================================
// LOGGING INFRASTRUCTURE - ADD THIS SECTION
// ============================================================================

type RSLogger struct {
	file      *os.File
	mu        sync.Mutex
	filename  string
}

func NewRSLogger(baseFilename string) (*RSLogger, error) {
	if err := os.MkdirAll("rs_logs", 0755); err != nil {
		log.Printf("[RSLogger] Failed to create dir: %v", err)
		return nil, err
	}
	timestamp := time.Now().Format("20060102_150405_000")
	filename := strings.TrimSuffix(baseFilename, ".log") + "_" + timestamp + ".log"
	
	f, err := os.OpenFile(filename, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return nil, err
	}
	l := &RSLogger{file: f, filename: filename}
	l.Log("LOG_CREATED")
	return l, nil
}

func (l *RSLogger) Log(format string, args ...interface{}) {
	if l == nil || l.file == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	ts := time.Now().Format("2006-01-02T15:04:05.000Z07:00")
	fmt.Fprintf(l.file, "[%s] %s\n", ts, fmt.Sprintf(format, args...))
	l.file.Sync()
}

func (l *RSLogger) Close() {
	if l == nil || l.file == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.file.Close()
}

func (l *RSLogger) Filename() string {
	if l == nil {
		return ""
	}
	return l.filename
}

// "ip-port-version" -> "ip:port"
// "ip-port-version" -> "ip:port"
func addrFromNodeID(id string) (string, bool) {
    parts := strings.Split(id, "-") // "127.0.0.1-8001-1"
    if len(parts) < 2 { 
        return "", false 
    }
    // This correctly joins parts[0] ("127.0.0.1") and parts[1] ("8001")
    return net.JoinHostPort(parts[0], parts[1]), true 
}

// Treat Suspect as not-alive for placement (safer for writes).
func isAliveFromFD(rec *MemberRecord, suspicionEnabled bool) bool {
    switch rec.State {
    case Alive:
        return true
    case Suspect:
        return false
    default:
        return false
    }
}

// Rebuild the DFS membership from the FD view (atomic swap).
func (n *HyDFSNode) SyncFromFD(fd *Node) bool { 
    fd.Membership.Mutex.RLock()
    snapshot := make([]*MemberRecord, 0, len(fd.Membership.Records))
    for _, rec := range fd.Membership.Records {
        snapshot = append(snapshot, rec)
    }
    susp := fd.SuspicionEnabled
    fd.Membership.Mutex.RUnlock()

    tmpNodes := make(map[RingId]Member, len(snapshot))
    tmpRing  := make([]RingId, 0, len(snapshot))

    for _, rec := range snapshot {
        addr, ok := addrFromNodeID(rec.NodeID)
        if !ok { continue }
        rid := HashToRing(addr)
        tmpNodes[rid] = Member{Addr: addr, IsAlive: isAliveFromFD(rec, susp)}
        tmpRing = append(tmpRing, rid)
    }
    sort.Slice(tmpRing, func(i, j int) bool { return tmpRing[i] < tmpRing[j] })

    n.Membership.mu.Lock()
	changed := false
	if len(tmpRing) != len(n.Membership.SortedRing) {
		changed = true
	} else {
		for i := range tmpRing {
			if tmpRing[i] != n.Membership.SortedRing[i] {
				changed = true
				break
			}
		}
	}
    n.Membership.Nodes = tmpNodes
    n.Membership.SortedRing = tmpRing
    n.Membership.mu.Unlock()
	return changed
}

// Poll FD periodically and keep DFS membership fresh.
// Also trigger best-effort replication check after each sync.
func (n *HyDFSNode) StartFDPoller(fd *Node, interval time.Duration) {
	n.fd = fd
    go func() {
        t := time.NewTicker(interval)
        defer t.Stop()
		for range t.C {
			membershipChanged := n.SyncFromFD(fd) 
			if membershipChanged {
				log.Println("[Poller] Membership changed, triggering full re-replication...")
				n.EnsureReplicationAll()
			}
	}
    }()
}

// Ensure the file is present on current desired successors (owner only).
func (n *HyDFSNode) EnsureReplicationAll() {
	n.FileSystem.mu.RLock()
    fileIds := make([]RingId, 0, len(n.FileSystem.Files))
    for fid := range n.FileSystem.Files { fileIds = append(fileIds, fid) }
    n.FileSystem.mu.RUnlock()

    for _, fid := range fileIds {
        desired := n.FindNSuccessors(fid, REPLICATION_FACTOR)
        if len(desired) == 0 { continue }

        dto := n.buildInstallDTO(fid)
        if dto == nil { continue }

        // Ensure each desired replica has the latest (overwrite = repair)
        for _, rid := range desired {
            if rid == n.NodeId {
                var _resp MergeResponse
                // local fast-path: install into ourselves to keep metadata fresh
                _ = n.RPC_InstallMerged(dto, &_resp)
                continue
            }
            _ = n.sendInstallMergedRPC(rid, dto)
        }

        // Optional: prune extra replicas that are no longer desired
        n.PruneExtraReplicas(fid, desired)
    }
}


// Best-effort: if we tracked previous placements, remove from nodes not in 'desired'.
func (n *HyDFSNode) PruneExtraReplicas(fid RingId, desired []RingId) {
    desiredSet := make(map[RingId]bool, len(desired))
    for _, r := range desired { desiredSet[r] = true }
    n.replicaMapMu.Lock()
    current := n.FileReplicaMap[fid]
    n.replicaMapMu.Unlock()
    for _, r := range current {
        if !desiredSet[r] && r != n.NodeId {
            // send a tiny RPC to delete if you have one (optional)
            // _ = n.sendDeleteRPC(r, fid)
        }
    }
    // refresh tracking to desired only
    n.replicaMapMu.Lock()
    n.FileReplicaMap[fid] = append([]RingId(nil), desired...)
    n.replicaMapMu.Unlock()
}

// Find n successor nodes on the ring
func (n *HyDFSNode) FindNSuccessors(fileId RingId, count int) []RingId {
	n.Membership.mu.RLock()
	defer n.Membership.mu.RUnlock()

	successors := make([]RingId, 0, count)
	ringSize := len(n.Membership.SortedRing)
	if ringSize == 0 {
		return successors
	}

	// Binary search for starting position
	idx := sort.Search(ringSize, func(i int) bool {
		return n.Membership.SortedRing[i] >= fileId
	})

	// Wrap around if necessary
	for i := 0; i < ringSize && len(successors) < count; i++ {
		pos := (idx + i) % ringSize
		id := n.Membership.SortedRing[pos]

		// Check if node is in map and is alive
		node, exists := n.Membership.Nodes[id]
		if !exists || !node.IsAlive {
			continue // Skip dead or non-existent nodes
		}
		successors = append(successors, id)
	}

	return successors
}

// ReconstructFile now takes the map, converts to slice, sorts, and builds.
func ReconstructFile(updateMap map[string]*FileUpdate) []byte {
	// 1. Convert map to slice
	updates := make([]*FileUpdate, 0, len(updateMap))
	for _, update := range updateMap {
		updates = append(updates, update)
	}

	// 2. Run the definitive sort
	SortUpdatesForMerge(updates)

	// 3. Reconstruct
	var result []byte
	for _, update := range updates {
		result = append(result, update.Data...)
	}
	return result
}

// SortUpdatesForMerge provides the definitive, global ordering for eventual consistency.
func SortUpdatesForMerge(updates []*FileUpdate) {
	sort.Slice(updates, func(i, j int) bool {
		// 1. Primary Sort Key: Global Timestamp
		if updates[i].GlobalTimestamp != updates[j].GlobalTimestamp {
			return updates[i].GlobalTimestamp < updates[j].GlobalTimestamp
		}
		// 2. Tie-Breaker: UpdateId (or ClientId)
		return updates[i].UpdateId < updates[j].UpdateId
	})
}

// CREATE Operation - Create a new file in HyDFS
func (n *HyDFSNode) Create(localFilename string, hyDFSFilename string) error {
	n.init()
	// Step 1: Hash filename to get ring position
	fileId := HashToRing(hyDFSFilename)

	// Step 2: Find the 3 successor nodes for this file
	replicas := n.FindNSuccessors(fileId, REPLICATION_FACTOR)
	if len(replicas) < WRITE_QUORUM {
		return fmt.Errorf("insufficient nodes for quorum: need %d for quorum, found %d",
			WRITE_QUORUM, len(replicas))
	}

	// Optional: Log warning if we don't have full replication
	if len(replicas) < REPLICATION_FACTOR {
		log.Printf("[Node %d] WARNING: Creating file with reduced replication: %d/%d replicas available",
			n.NodeId, len(replicas), REPLICATION_FACTOR)
	}

	fileContent, err := os.ReadFile(localFilename)
	if err != nil {
		return fmt.Errorf("failed to read local file '%s': %w", localFilename, err)
	}

	// Step 4: Create initial FileLog
	fileLog := &FileLog{
		Metadata: FileMetadata{
			FileName:   hyDFSFilename,
			FileId:     fileId,
			CreateTime: time.Now(),
			TotalSize:  int64(len(fileContent)),
			NumUpdates: 0, // Will be set to 1 if there's initial content
		},
		Updates:   make(map[string]*FileUpdate),
		ClientSeq: make(map[string]int64),
	}

	// If there's initial content, treat it as the first update
	if len(fileContent) > 0 {
		initialUpdate := &FileUpdate{
			UpdateId:     fmt.Sprintf("%s:0", n.Addr), // Node creating acts as client
			ClientId:     n.Addr,
			ClientSeqNum: 0,
			Data:         fileContent,
			Size:         int64(len(fileContent)),
			// The create operation also gets a global timestamp
			GlobalTimestamp: time.Now().UnixNano(),
		}

		// Add the initial update to the new 'Updates' map
		fileLog.Updates[initialUpdate.UpdateId] = initialUpdate
		fileLog.ClientSeq[n.Addr] = 0
		fileLog.Metadata.NumUpdates = 1
	}

	// createDTO := &CreateFileDTO{
	// 	Metadata: fileLog.Metadata,
	// 	Updates:  fileLog.Updates,
	// }

	// Step 5: Send create requests to all replicas in parallel
	var wg sync.WaitGroup
	successCount := 0
	var successMu sync.Mutex
	successfulNodes := []RingId{}

	for _, replicaId := range replicas {
		wg.Add(1)
		go func(nodeId RingId) {
			defer wg.Done()

			if nodeId == n.NodeId {
				// Local store
				n.FileSystem.mu.Lock()
				if _, exists := n.FileSystem.Files[fileId]; exists {
					n.FileSystem.mu.Unlock()
					successMu.Lock()
					successfulNodes = append(successfulNodes, nodeId) // It has the file
					successMu.Unlock()
					return
				}
				log.Printf("[Node %d] Storing file %s (ID: %d) LOCALLY",
					n.NodeId, fileLog.Metadata.FileName, fileId)
				n.FileSystem.Files[fileId] = fileLog
				n.FileSystem.mu.Unlock()

				successMu.Lock()
				successCount++
				successfulNodes = append(successfulNodes, nodeId)
				successMu.Unlock()
			} else {
				createDTO := &CreateFileDTO{
					Metadata: fileLog.Metadata,
					Updates:  fileLog.Updates, 
				}

				response := n.sendCreateRPC(nodeId, createDTO) 
				if response.Success {
                    successMu.Lock()
                    successCount++
                    successfulNodes = append(successfulNodes, nodeId)
                    successMu.Unlock()
                } else {
    				log.Printf("[Node %d] Remote create to %d failed: %s", n.NodeId, nodeId, response.Error)
				}
            }

		}(replicaId)
	}

	wg.Wait()

	// Step 6: Check quorum
	if successCount >= WRITE_QUORUM {
		n.replicaMapMu.Lock()
		n.FileReplicaMap[fileId] = successfulNodes
		n.replicaMapMu.Unlock()
		log.Printf("[Node %d] Create %s SUCCEEDED. Replicas: %v", n.NodeId, hyDFSFilename, successfulNodes)
		return nil
	}

	// Step 7: Quorum failed, rollback/cleanup.
	for _, id := range successfulNodes {
		if id == n.NodeId {
			// Delete local copy
			n.FileSystem.mu.Lock()
			delete(n.FileSystem.Files, fileId)
			n.FileSystem.mu.Unlock()
		} else {
			// TODO: Send an RPC to delete the file from the remote node
			// n.sendDeleteRPC(id, fileId)
		}
	}

	return fmt.Errorf("failed to achieve write quorum for create: only %d/%d replicas succeeded",
		successCount, WRITE_QUORUM)
}

func (n *HyDFSNode) sendCreateRPC(nodeId RingId, dto *CreateFileDTO) CreateResponse {
	// 1. Find the remote node's network address from the new Member struct
	n.Membership.mu.RLock()
	// Use the 'Member' struct, not '*HyDFSNode'
	remoteMember, exists := n.Membership.Nodes[nodeId]
	n.Membership.mu.RUnlock()

	if !exists {
		return CreateResponse{Success: false, Error: "node not in membership list"}
	}
	if !remoteMember.IsAlive {
		return CreateResponse{Success: false, Error: "node is marked as dead"}
	}
	remoteAddr := remoteMember.Addr

	// 2. Dial the remote RPC server
	client, err := rpc.Dial("tcp", remoteAddr)
	if err != nil {
		return CreateResponse{Success: false, Error: fmt.Sprintf("failed to dial: %s", err)}
	}
	defer client.Close()

	// 3. Call the remote procedure
	var response CreateResponse
	// Send the DTO
	err = client.Call("HyDFSNode.RPC_CreateFile", dto, &response)
	if err != nil {
		return CreateResponse{Success: false, Error: fmt.Sprintf("rpc call failed: %s", err)}
	}

	// 4. Return the server's response
	return response
}

// RPC_CreateFile is the server-side RPC handler for the Create operation
func (n *HyDFSNode) RPC_CreateFile(dto *CreateFileDTO, response *CreateResponse) error {
	n.init()
	log.Printf("[Node %d] CREATE request received for file %s", n.NodeId, dto.Metadata.FileName)
	fileId := dto.Metadata.FileId

	// Verify that this node is actually a replica for this file.
	// replicas := n.FindNSuccessors(fileId, REPLICATION_FACTOR)
	// isReplica := false
	// for _, r := range replicas {
	// 	if r == n.NodeId {
	// 		isReplica = true
	// 		break
	// 	}
	// }
	// if !isReplica {
	// 	response.Success = false
	// 	response.Error = fmt.Sprintf("node %d is not a replica for file %d", n.NodeId, fileId)
	// 	return nil // Not a system error, a business logic failure
	// }

	    // Soft-check only; accept appends even if ring just moved under us.
    // replicas := n.FindNSuccessors(fileId, REPLICATION_FACTOR)
	n.FileSystem.mu.Lock()
	defer n.FileSystem.mu.Unlock()

	// Spec: "only the first create should succeed"
	if _, exists := n.FileSystem.Files[fileId]; exists {
		response.Success = false
		response.Error = fmt.Sprintf("file %s already exists", dto.Metadata.FileName)
		return nil
	}

	// Rebuild the FileLog from the DTO, giving it a new mutex
	newLog := &FileLog{
		Metadata:  dto.Metadata,
		Updates:   dto.Updates,
		ClientSeq: make(map[string]int64), // Rebuild ClientSeq map
		// mu is correctly initialized to its zero-value
	}
	// Repopulate ClientSeq from the updates
	for _, update := range dto.Updates {
		if update.ClientSeqNum > newLog.ClientSeq[update.ClientId] {
			newLog.ClientSeq[update.ClientId] = update.ClientSeqNum
		}
	}

	log.Printf("[Node %d] Storing file %s (ID: %d) via RPC",
		n.NodeId, newLog.Metadata.FileName, fileId)
	// Store the new FileLog
	n.FileSystem.Files[fileId] = newLog

	response.Success = true
	response.Replicas = []RingId{n.NodeId}
	return nil
}

func (n *HyDFSNode) populateMembership(allAddrs []string) {
	n.Membership.mu.Lock()
	defer n.Membership.mu.Unlock()

	for _, addr := range allAddrs {
		id := HashToRing(addr)
		n.Membership.Nodes[id] = Member{
			Addr:    addr,
			IsAlive: true, // Hardcoded to true
		}
		n.Membership.SortedRing = append(n.Membership.SortedRing, id)
	}
	// Sort the ring so FindNSuccessors works
	sort.Slice(n.Membership.SortedRing, func(i, j int) bool {
		return n.Membership.SortedRing[i] < n.Membership.SortedRing[j]
	})

	log.Printf("[Node %d] Membership list populated with %d nodes.",
		HashToRing(n.Addr), len(n.Membership.Nodes))
}

// startRPCServer registers the node and listens for connections
func (n *HyDFSNode) startRPCServer() {
	rpc.Register(n) // Register all "RPC_..." methods

	l, err := net.Listen("tcp", n.Addr)
	if err != nil {
		log.Fatalf("RPC listen error on %s: %v", n.Addr, err)
	}
	log.Printf("[Node %d] RPC server listening on %s", n.NodeId, n.Addr)

	// http.Serve is blocking, which is why we run this in a goroutine
	for {
		conn, err := l.Accept()
		if err != nil {
			log.Printf("RPC accept error: %v", err)
			continue // Don't crash the server, just log and continue
		}
		// Handle each connection in a new goroutine
		go rpc.ServeConn(conn)
	}
}

// Append orchestrates a client append with automatic failover for owner assignment
func (n *HyDFSNode) Append(localFilename string, hyDFSFilename string, clientId string, clientSeq int64, requestId string) (int64, []RingId, error) {
	n.init()

	fileId := HashToRing(hyDFSFilename)
	replicas := n.FindNSuccessors(fileId, REPLICATION_FACTOR)

	// We need at least WRITE_QUORUM nodes to proceed
	if len(replicas) < WRITE_QUORUM {
		return 0, nil, fmt.Errorf("insufficient nodes for quorum: need %d, found %d", WRITE_QUORUM, len(replicas))
	}

	data, err := os.ReadFile(localFilename)
	if err != nil {
		return 0, nil, fmt.Errorf("failed to read local file '%s': %w", localFilename, err)
	}

	updateId := fmt.Sprintf("%s:%d", clientId, clientSeq)
	upd := &FileUpdate{
		UpdateId:        updateId,
		ClientId:        clientId,
		ClientSeqNum:    clientSeq,
		Data:            data,
		Size:            int64(len(data)),
		GlobalTimestamp: 0,
	}

	// Phase 1: Try each replica as potential timestamp owner until one succeeds
	var assignResp AppendResponse
	var assignedOwner RingId
	assignSuccess := false

	for _, potentialOwner := range replicas {
		assignReq := &AppendRequest{
			FileName:                 hyDFSFilename,
			FileId:                   fileId,
			Update:                   upd,
			LastKnownGlobalTimestamp: 0,
			RequestId:                requestId,
			IsOwnerAssignment:        true, // New field to indicate this is for timestamp assignment
		}

		if potentialOwner == n.NodeId {
			err := n.RPC_Append(assignReq, &assignResp)
			if err == nil && assignResp.Success {
				assignedOwner = potentialOwner
				assignSuccess = true
				break
			}
		} else {
			assignResp = n.sendAppendRPC(potentialOwner, assignReq)
			if assignResp.Success {
				assignedOwner = potentialOwner
				assignSuccess = true
				break
			}
		}
		// If this replica failed, try the next one
		log.Printf("[Node %d] Failed to get timestamp from replica %d, trying next...", n.NodeId, potentialOwner)
	}

	if !assignSuccess {
		return 0, nil, fmt.Errorf("no replica could assign timestamp - all %d replicas failed", len(replicas))
	}

	log.Printf("[Node %d] Got timestamp %d from owner %d for update %s",
		n.NodeId, assignResp.AssignedGlobalTimestamp, assignedOwner, updateId)

	// Phase 2: Replicate to all replicas with the assigned timestamp
	upd.GlobalTimestamp = assignResp.AssignedGlobalTimestamp

	successCount := 0
	var successMu sync.Mutex
	successfulNodes := []RingId{}

	var wg sync.WaitGroup
	for _, rid := range replicas {
		wg.Add(1)
		go func(nodeId RingId) {
			defer wg.Done()

			// Skip if this was already the assigning owner (already has the update)
			if nodeId == assignedOwner {
				successMu.Lock()
				successCount++
				successfulNodes = append(successfulNodes, nodeId)
				successMu.Unlock()
				return
			}

			req := &AppendRequest{
				FileName:                 hyDFSFilename,
				FileId:                   fileId,
				Update:                   upd,
				LastKnownGlobalTimestamp: 0,
				RequestId:                requestId,
				IsOwnerAssignment:        false, // Regular replication
			}

			var resp AppendResponse
			if nodeId == n.NodeId {
				if err := n.RPC_Append(req, &resp); err != nil {
					log.Printf("[Node %d] Local append failed: %v", n.NodeId, err)
					return
				}
			} else {
				resp = n.sendAppendRPC(nodeId, req)
			}

			if resp.Success {
				successMu.Lock()
				successCount++
				successfulNodes = append(successfulNodes, nodeId)
				successMu.Unlock()
			} else {
				log.Printf("[Node %d] Append to replica %d failed: %s", n.NodeId, nodeId, resp.Error)
			}
		}(rid)
	}
	wg.Wait()

	if successCount >= WRITE_QUORUM {
		n.replicaMapMu.Lock()
		cur := n.FileReplicaMap[fileId]
		have := make(map[RingId]bool, len(cur)+len(successfulNodes))
		for _, r := range cur { have[r] = true }
		for _, r := range successfulNodes { have[r] = true }
		merged := make([]RingId, 0, len(have))
		for r := range have { merged = append(merged, r) }
		n.FileReplicaMap[fileId] = merged
		n.replicaMapMu.Unlock()

		log.Printf("[Node %d] Append succeeded with quorum %d/%d", n.NodeId, successCount, len(replicas))
		return upd.GlobalTimestamp, successfulNodes, nil
	}

	return 0, successfulNodes, fmt.Errorf("failed to achieve write quorum for append: only %d/%d replicas succeeded", successCount, WRITE_QUORUM)
}

// sendAppendRPC sends an append request to a remote node via net/rpc.
func (n *HyDFSNode) sendAppendRPC(nodeId RingId, req *AppendRequest) AppendResponse {
	n.Membership.mu.RLock()
	remoteMember, exists := n.Membership.Nodes[nodeId]
	n.Membership.mu.RUnlock()
	if !exists {
		return AppendResponse{Success: false, Error: "node not in membership list"}
	}
	if !remoteMember.IsAlive {
		return AppendResponse{Success: false, Error: "node is marked as dead"}
	}

	client, err := rpc.Dial("tcp", remoteMember.Addr)
	if err != nil {
		return AppendResponse{Success: false, Error: fmt.Sprintf("failed to dial: %s", err)}
	}
	defer client.Close()

	var response AppendResponse
	if err := client.Call("HyDFSNode.RPC_Append", req, &response); err != nil {
		return AppendResponse{Success: false, Error: fmt.Sprintf("rpc call failed: %s", err)}
	}
	return response
}

// Updated RPC_Append to handle dynamic ownership
func (n *HyDFSNode) RPC_Append(req *AppendRequest, resp *AppendResponse) error {
	n.init()
	log.Printf("[Node %d] APPEND request received for file %s (Update: %s)", n.NodeId, req.FileName, req.Update.UpdateId)
	fileId := req.FileId

	// Verify this node is a replica
	replicas := n.FindNSuccessors(fileId, REPLICATION_FACTOR)
    myReplicaIndex := -1
    for i, r := range replicas {
        if r == n.NodeId { myReplicaIndex = i; break }
    }


	n.FileSystem.mu.Lock()
	defer n.FileSystem.mu.Unlock()

	flog, exists := n.FileSystem.Files[fileId]
	if !exists {
		resp.Success = false
		resp.Error = "file does not exist"
		return nil
	}

	// Handle timestamp assignment if needed
	if req.Update.GlobalTimestamp == 0 {
		if !req.IsOwnerAssignment {
			resp.Success = false
			resp.Error = "timestamp not set and not an owner assignment request"
			return nil
		}

		// Any replica can assign timestamp when asked (failover support)
		req.Update.GlobalTimestamp = time.Now().UnixNano()
		resp.AssignedGlobalTimestamp = req.Update.GlobalTimestamp
		log.Printf("[Node %d] Assigned timestamp %d as replica #%d",
			n.NodeId, req.Update.GlobalTimestamp, myReplicaIndex)
	} else {
		resp.AssignedGlobalTimestamp = req.Update.GlobalTimestamp
	}

	// Check for duplicate (idempotent)
	if existing, exists := flog.Updates[req.Update.UpdateId]; exists {
		if existing.GlobalTimestamp == req.Update.GlobalTimestamp {
			// Exact duplicate, success
			resp.Success = true
			return nil
		}
		// Same UpdateId but different timestamp is an error
		resp.Success = false
		resp.Error = fmt.Sprintf("update %s already exists with different timestamp", req.Update.UpdateId)
		return nil
	}

	// Per-client ordering validation
	lastSeq := flog.ClientSeq[req.Update.ClientId]
	if req.Update.ClientSeqNum <= lastSeq {
		// Check if it's the *exact* update (idempotent retry)
		// This check is already done earlier, but we can be safe
		if req.Update.ClientSeqNum == lastSeq {
			if _, exists := flog.Updates[req.Update.UpdateId]; exists {
				resp.Success = true
				return nil
			}
		}
		resp.Success = false
		resp.Error = fmt.Sprintf("out-of-order: have seq %d, got %d", lastSeq, req.Update.ClientSeqNum)
		return nil
	}

	// Apply the update
	if flog.Updates == nil {
		flog.Updates = make(map[string]*FileUpdate)
	}
	flog.Updates[req.Update.UpdateId] = req.Update
	flog.ClientSeq[req.Update.ClientId] = req.Update.ClientSeqNum
	flog.Metadata.TotalSize += req.Update.Size
	flog.Metadata.NumUpdates++

	log.Printf("[Node %d] Applied update %s with timestamp %d",
		n.NodeId, req.Update.UpdateId, req.Update.GlobalTimestamp)

	resp.Success = true
	return nil
}

// Get fetches the entire file from HyDFS to a local file using quorum reads.
// Per MP requirements: queries READ_QUORUM replicas and selects the most recent version.
func (n *HyDFSNode) Get(hyDFSFilename string, localFilename string, clientId string, requestId string) error {
	n.init()

	fileId := HashToRing(hyDFSFilename)
	replicas := n.FindNSuccessors(fileId, REPLICATION_FACTOR)

	// We need at least READ_QUORUM nodes to proceed
	if len(replicas) < READ_QUORUM {
		return fmt.Errorf("insufficient nodes for read quorum: need %d, found %d", READ_QUORUM, len(replicas))
	}

	log.Printf("[Node %d] GET request: fetching file '%s' (ID: %d) from %d replicas",
		n.NodeId, hyDFSFilename, fileId, len(replicas))

	// Query replicas in parallel to get READ_QUORUM responses
	// var wg sync.WaitGroup
	// responses := make([]GetResponse, 0, len(replicas))
	// var responsesMu sync.Mutex

	// // Query up to REPLICATION_FACTOR replicas, but we need at least READ_QUORUM successful responses
	// for _, replicaId := range replicas {
	// 	wg.Add(1)
	// 	go func(nodeId RingId) {
	// 		defer wg.Done()

	// 		req := &GetRequest{
	// 			FileName:  hyDFSFilename,
	// 			FileId:    fileId,
	// 			ClientId:  clientId,
	// 			RequestId: requestId,
	// 		}

	// 		var resp GetResponse
	// 		if nodeId == n.NodeId {
	// 			// Local call
	// 			if err := n.RPC_Get(req, &resp); err != nil {
	// 				log.Printf("[Node %d] Local GET failed: %v", n.NodeId, err)
	// 				return
	// 			}
	// 		} else {
	// 			// Remote RPC call
	// 			resp = n.sendGetRPC(nodeId, req)
	// 		}

	// 		if resp.Success {
	// 			responsesMu.Lock()
	// 			responses = append(responses, resp)
	// 			responsesMu.Unlock()
	// 		} else {
	// 			log.Printf("[Node %d] GET from replica %d failed: %s", n.NodeId, nodeId, resp.Error)
	// 		}
	// 	}(replicaId)
	// }

	// wg.Wait()

	// // Check if we have quorum
	// if len(responses) < READ_QUORUM {
	// 	return fmt.Errorf("failed to achieve read quorum: only %d/%d replicas responded", len(responses), READ_QUORUM)
	// }

	// // Select the most recent version based on NumUpdates (global update number)
	// // Per MP comment: "take the most recent one from the two OKs that responded (recency based on global update num)"
	// var mostRecent GetResponse
	// maxUpdates := int64(-1)

	// for _, resp := range responses {
	// 	if resp.NumUpdates > maxUpdates {
	// 		maxUpdates = resp.NumUpdates
	// 		mostRecent = resp
	// 	}
	// }

	// log.Printf("[Node %d] Selected most recent version with %d updates from quorum responses",
	// 	n.NodeId, mostRecent.NumUpdates)

	// // Write the file content to local file
	// if err := os.WriteFile(localFilename, mostRecent.FileContent, 0644); err != nil {
	// 	return fmt.Errorf("failed to write local file '%s': %w", localFilename, err)
	// }

	type updResp struct {
        ok  bool
        rid RingId
        dto UpdatesDTO
    }
    var wg sync.WaitGroup
    var mu sync.Mutex
    got := make([]updResp, 0, len(replicas))
    for _, rid := range replicas {
        wg.Add(1)
        go func(r RingId) {
            defer wg.Done()
            dto, err := n.sendFetchUpdatesRPC(r, &MergeRequest{
                FileName: hyDFSFilename, FileId: fileId, RequestId: requestId,
            })
            mu.Lock()
            got = append(got, updResp{ok: err == nil, rid: r, dto: dto})
            mu.Unlock()
        }(rid)
    }
    wg.Wait()
    // Count successes
    okCnt := 0
    for _, g := range got { if g.ok { okCnt++ } }
    if okCnt < READ_QUORUM {
        return fmt.Errorf("failed to achieve read quorum: only %d/%d replicas responded", okCnt, READ_QUORUM)
    }
    // Merge all successful updates into a single map
    merged := make(map[string]*FileUpdate, 1024)
    for _, g := range got {
        if !g.ok || g.dto.Updates == nil { continue }
        for k, v := range g.dto.Updates {
            if _, seen := merged[k]; !seen { merged[k] = v }
        }
    }
    // Deterministically order then reconstruct
    ups := make([]*FileUpdate, 0, len(merged))
    for _, u := range merged { ups = append(ups, u) }
    SortUpdatesForMerge(ups)
    var content []byte
    for _, u := range ups { content = append(content, u.Data...) }
    if err := os.WriteFile(localFilename, content, 0644); err != nil {
        return fmt.Errorf("failed to write local file '%s': %w", localFilename, err)
    }
	finalNumUpdates := int64(len(ups))
    // Opportunistic read-repair: push the merged state back to desired replicas
    dto := &InstallMergedDTO{
        Metadata: FileMetadata{
            FileName: hyDFSFilename, FileId: fileId,
            CreateTime: time.Now(), TotalSize: int64(len(content)),
            NumUpdates: int64(len(ups)), LastMerged: time.Now(),
        },
        Updates: merged,
    }

	for _, resp := range got {
		if !resp.ok {
			continue
		} // Can't repair failed node

		if int64(len(resp.dto.Updates)) < finalNumUpdates {
			// This replica was stale. Repair it.
			log.Printf("[Get/ReadRepair] Repairing stale replica %d (had %d updates, need %d)", resp.rid, len(resp.dto.Updates), finalNumUpdates)
			if resp.rid == n.NodeId {
				var _r MergeResponse
				_ = n.RPC_InstallMerged(dto, &_r)
			} else {
				_ = n.sendInstallMergedRPC(resp.rid, dto)
			}
		}
	}
	// log.Printf("[Node %d] GET completed: wrote %d bytes to '%s'",
	// 	n.NodeId, len(mostRecent.FileContent), localFilename)

	return nil
}

// sendGetRPC sends a get request to a remote node via net/rpc.
func (n *HyDFSNode) sendGetRPC(nodeId RingId, req *GetRequest) GetResponse {
	n.Membership.mu.RLock()
	remoteMember, exists := n.Membership.Nodes[nodeId]
	n.Membership.mu.RUnlock()

	if !exists {
		return GetResponse{Success: false, Error: "node not in membership list"}
	}
	if !remoteMember.IsAlive {
		return GetResponse{Success: false, Error: "node is marked as dead"}
	}

	client, err := rpc.Dial("tcp", remoteMember.Addr)
	if err != nil {
		return GetResponse{Success: false, Error: fmt.Sprintf("failed to dial: %s", err)}
	}
	defer client.Close()

	var response GetResponse
	if err := client.Call("HyDFSNode.RPC_Get", req, &response); err != nil {
		return GetResponse{Success: false, Error: fmt.Sprintf("rpc call failed: %s", err)}
	}

	return response
}

// RPC_Get is the server-side handler for the Get operation.
// Per MP requirements: prints when replica receives request and when it completes.
func (n *HyDFSNode) RPC_Get(req *GetRequest, resp *GetResponse) error {
	n.init()

	fileId := req.FileId

	log.Printf("[Node %d] GET request received for file '%s' (ID: %d) from client %s",
		n.NodeId, req.FileName, fileId, req.ClientId)

	// Verify this node is a replica
// 	replicas := n.FindNSuccessors(fileId, REPLICATION_FACTOR)
// 	isReplica := false
// 	for _, r := range replicas {
// 		if r == n.NodeId {
// 			isReplica = true
// 			break
// 		}
// 	}

// 	if !isReplica {
//        // Serve anyway—rebalance will prune if needed.
//        log.Printf("[Node %d] GET served even though not in current replica set (ring moved).", n.NodeId)
//    }

	n.FileSystem.mu.RLock()
	fileLog, exists := n.FileSystem.Files[fileId]
	if !exists {
		n.FileSystem.mu.RUnlock()
		resp.Success = false
		resp.Error = "file does not exist"
		log.Printf("[Node %d] GET request FAILED: file does not exist", n.NodeId)
		return nil
	}

	// Reconstruct file content from updates
	fileContent := ReconstructFile(fileLog.Updates)
	metadata := fileLog.Metadata

	n.FileSystem.mu.RUnlock()

	// Populate response
	resp.Success = true
	resp.FileContent = fileContent
	resp.Metadata = metadata
	resp.NumUpdates = metadata.NumUpdates

	log.Printf("[Node %d] GET request COMPLETED: returning %d bytes (%d updates) for file '%s'",
		n.NodeId, len(fileContent), metadata.NumUpdates, req.FileName)

	return nil
}

// Merge coordinates a full-file merge to make all replicas identical for a given HyDFS filename.
// Assumes no concurrent appends or failures during the merge as per MP requirements.
func (n *HyDFSNode) Merge(hyDFSFilename string, requestId string) error {
	n.init()

	fileId := HashToRing(hyDFSFilename)
	replicas := n.FindNSuccessors(fileId, REPLICATION_FACTOR)
	if len(replicas) < REPLICATION_FACTOR {
		return fmt.Errorf("insufficient replicas to perform merge: need %d, found %d", REPLICATION_FACTOR, len(replicas))
	}

	owner := replicas[0]

	req := &MergeRequest{
		FileName:  hyDFSFilename,
		FileId:    fileId,
		RequestId: requestId,
	}

	if owner == n.NodeId {
		var resp MergeResponse
		if err := n.RPC_Merge(req, &resp); err != nil {
			return err
		}
		if !resp.Success {
			return fmt.Errorf("merge failed: %s", resp.Error)
		}
		return nil
	}

	resp := n.sendMergeRPC(owner, req)
	if !resp.Success {
		return fmt.Errorf("merge failed on owner: %s", resp.Error)
	}
	return nil
}

// sendMergeRPC sends a merge request to the owner node.
func (n *HyDFSNode) sendMergeRPC(nodeId RingId, req *MergeRequest) MergeResponse {
	n.Membership.mu.RLock()
	remoteMember, exists := n.Membership.Nodes[nodeId]
	n.Membership.mu.RUnlock()
	if !exists {
		return MergeResponse{Success: false, Error: "node not in membership list"}
	}
	if !remoteMember.IsAlive {
		return MergeResponse{Success: false, Error: "node is marked as dead"}
	}

	client, err := rpc.Dial("tcp", remoteMember.Addr)
	if err != nil {
		return MergeResponse{Success: false, Error: fmt.Sprintf("failed to dial: %s", err)}
	}
	defer client.Close()

	var response MergeResponse
	if err := client.Call("HyDFSNode.RPC_Merge", req, &response); err != nil {
		return MergeResponse{Success: false, Error: fmt.Sprintf("rpc call failed: %s", err)}
	}
	return response
}

// RPC_Merge is invoked on the owner to perform the merge across replicas.
// It collects updates from all replicas, computes a union with deterministic ordering,
// recomputes metadata, and installs the merged state on all replicas.
func (n *HyDFSNode) RPC_Merge(req *MergeRequest, resp *MergeResponse) error {
	n.init()

	fileId := req.FileId
	replicas := n.FindNSuccessors(fileId, REPLICATION_FACTOR)
	if len(replicas) < REPLICATION_FACTOR {
		resp.Success = false
		resp.Error = fmt.Sprintf("insufficient replicas for merge: have %d", len(replicas))
		return nil
	}

	// Ensure this node is the owner (first successor)
	if replicas[0] != n.NodeId {
		resp.Success = false
		resp.Error = "merge must be invoked on owner"
		return nil
	}

	// Mark merge in-progress (best-effort; append path does not check this, but MP assumes no concurrent updates)
	n.FileSystem.mu.Lock()
	if n.FileSystem.PendingMerges[fileId] {
		n.FileSystem.mu.Unlock()
		resp.Success = false
		resp.Error = "merge already in progress"
		return nil
	}
	n.FileSystem.PendingMerges[fileId] = true
	n.FileSystem.mu.Unlock()
	defer func() {
		n.FileSystem.mu.Lock()
		delete(n.FileSystem.PendingMerges, fileId)
		n.FileSystem.mu.Unlock()
	}()

	log.Printf("[Node %d] MERGE started for file '%s' (ID: %d) across %d replicas", n.NodeId, req.FileName, fileId, len(replicas))

	// 1) Fetch updates from all replicas
	mergedUpdates := make(map[string]*FileUpdate)

	// Always include owner's current updates if present
	n.FileSystem.mu.RLock()
	if flog, ok := n.FileSystem.Files[fileId]; ok {
		for k, v := range flog.Updates {
			mergedUpdates[k] = v
		}
	}
	n.FileSystem.mu.RUnlock()

	for _, rid := range replicas {
		// Fetch from each replica via RPC
		dto, err := n.sendFetchUpdatesRPC(rid, req)
		if err != nil {
			resp.Success = false
			resp.Error = fmt.Sprintf("fetch updates failed from %d: %v", rid, err)
			return nil
		}
		for k, v := range dto.Updates {
			if _, exists := mergedUpdates[k]; !exists {
				mergedUpdates[k] = v
			}
		}
	}

	// 2) Deterministically order for metadata/hash computations
	ordered := make([]*FileUpdate, 0, len(mergedUpdates))
	for _, u := range mergedUpdates {
		ordered = append(ordered, u)
	}
	SortUpdatesForMerge(ordered)

	// 3) Recompute metadata
	var totalSize int64
	for _, u := range ordered {
		totalSize += u.Size
	}

	// Build VersionHash as sha256 over ordered UpdateIds (simple, deterministic)
	// concatenate UpdateIds into a single string for hashing
	concat := ""
	for _, u := range ordered {
		concat += u.UpdateId + "|"
	}
	vh := sha256.Sum256([]byte(concat))

	mergedMeta := FileMetadata{
		FileName:    req.FileName,
		FileId:      fileId,
		CreateTime:  time.Now(), // not strictly original create, but not used elsewhere
		TotalSize:   totalSize,
		NumUpdates:  int64(len(ordered)),
		LastMerged:  time.Now(),
		VersionHash: fmt.Sprintf("%x", vh[:]),
	}

	// 4) Install merged state on all replicas
	install := &InstallMergedDTO{
		Metadata: mergedMeta,
		Updates:  mergedUpdates,
	}

	for _, rid := range replicas {
		rresp := n.sendInstallMergedRPC(rid, install)
		if !rresp.Success {
			resp.Success = false
			resp.Error = fmt.Sprintf("failed to install merged state on %d: %s", rid, rresp.Error)
			return nil
		}
	}

	log.Printf("[Node %d] MERGE completed for file '%s' (ID: %d). Replicas synchronized.", n.NodeId, req.FileName, fileId)
	resp.Success = true
	return nil
}

// RPC_FetchUpdates returns the current updates map for a file from a replica.
func (n *HyDFSNode) RPC_FetchUpdates(req *MergeRequest, resp *UpdatesDTO) error {
	n.init()
	fileId := req.FileId

	n.FileSystem.mu.RLock()
	flog, exists := n.FileSystem.Files[fileId]
	if !exists {
		n.FileSystem.mu.RUnlock()
		resp.FileId = fileId
		resp.FileName = req.FileName
		resp.Updates = make(map[string]*FileUpdate) // empty
		return nil
	}
	// Make a shallow copy of the updates map entries (updates are pointers; acceptable here)
	copyMap := make(map[string]*FileUpdate, len(flog.Updates))
	for k, v := range flog.Updates {
		copyMap[k] = v
	}
	n.FileSystem.mu.RUnlock()

	resp.FileId = fileId
	resp.FileName = req.FileName
	resp.Updates = copyMap
	return nil
}

func (n *HyDFSNode) sendFetchUpdatesRPC(nodeId RingId, req *MergeRequest) (UpdatesDTO, error) {
	n.Membership.mu.RLock()
	remoteMember, exists := n.Membership.Nodes[nodeId]
	n.Membership.mu.RUnlock()
	if !exists || !remoteMember.IsAlive {
		return UpdatesDTO{}, fmt.Errorf("node %d unavailable", nodeId)
	}
	client, err := rpc.Dial("tcp", remoteMember.Addr)
	if err != nil {
		return UpdatesDTO{}, fmt.Errorf("dial failed: %v", err)
	}
	defer client.Close()
	var dto UpdatesDTO
	if err := client.Call("HyDFSNode.RPC_FetchUpdates", req, &dto); err != nil {
		return UpdatesDTO{}, fmt.Errorf("rpc call failed: %v", err)
	}
	return dto, nil
}

// RPC_InstallMerged installs the merged metadata and updates on a replica, replacing existing state.
func (n *HyDFSNode) RPC_InstallMerged(dto *InstallMergedDTO, resp *MergeResponse) error {
	n.init()
	log.Printf("[Node %d] INSTALL_MERGED request received for file %s", n.NodeId, dto.Metadata.FileName)
	fileId := dto.Metadata.FileId

	// Validate that this node is within the replica set for the file
	// replicas := n.FindNSuccessors(fileId, REPLICATION_FACTOR)
	// isReplica := false
	// for _, r := range replicas {
	// 	if r == n.NodeId {
	// 		isReplica = true
	// 		break
	// 	}
	// }
	// if !isReplica {
	// 	resp.Success = false
	// 	resp.Error = fmt.Sprintf("node %d is not a replica for file %d", n.NodeId, fileId)
	// 	return nil
	// }

	n.FileSystem.mu.Lock()
	// Replace or create the FileLog with merged state
	n.FileSystem.Files[fileId] = &FileLog{
		Metadata:  dto.Metadata,
		Updates:   dto.Updates,
		ClientSeq: make(map[string]int64),
	}
	// Rebuild ClientSeq from merged updates
	for _, u := range dto.Updates {
		if u.ClientSeqNum > n.FileSystem.Files[fileId].ClientSeq[u.ClientId] {
			n.FileSystem.Files[fileId].ClientSeq[u.ClientId] = u.ClientSeqNum
		}
	}
	n.FileSystem.mu.Unlock()

	resp.Success = true
	return nil
}

func (n *HyDFSNode) sendInstallMergedRPC(nodeId RingId, dto *InstallMergedDTO) MergeResponse {
	n.Membership.mu.RLock()
	remoteMember, exists := n.Membership.Nodes[nodeId]
	n.Membership.mu.RUnlock()
	if !exists {
		return MergeResponse{Success: false, Error: "node not in membership list"}
	}
	if !remoteMember.IsAlive {
		return MergeResponse{Success: false, Error: "node is marked as dead"}
	}
	client, err := rpc.Dial("tcp", remoteMember.Addr)
	if err != nil {
		return MergeResponse{Success: false, Error: fmt.Sprintf("failed to dial: %s", err)}
	}
	defer client.Close()

	var response MergeResponse
	if err := client.Call("HyDFSNode.RPC_InstallMerged", dto, &response); err != nil {
		return MergeResponse{Success: false, Error: fmt.Sprintf("rpc call failed: %s", err)}
	}
	return response
}

// StartFailureDetector launches the FD node with loops and returns it.
// Use the same ip/port that your DFS RPC will listen on.
func StartFailureDetector(
    ip, port, version, nodesFile, mode string,
    suspicion bool,
    tFail, tSuspect, tCleanup, hb time.Duration,
    introducer string,) *Node {

    m := PingAck
    if strings.ToLower(mode) == "gossip" { m = Gossip }

    _, n := initializeMembership(nodesFile, ip, port, version, tFail, tCleanup, tSuspect, m)
    n.SuspicionEnabled = suspicion
    if introducer != "" { n.Introducer = introducer }

    go n.receiveLoop()
    go func() { ticker := time.NewTicker(hb); defer ticker.Stop(); for range ticker.C { n.sendHeartbeats() } }()
    go func() { ticker := time.NewTicker(250 * time.Millisecond); defer ticker.Stop(); for range ticker.C { n.checkFailures() } }()

    return n
}


// Put anywhere near your merge helpers
func (n *HyDFSNode) buildInstallDTO(fid RingId) *InstallMergedDTO {
    n.FileSystem.mu.RLock()
    flog := n.FileSystem.Files[fid]
    if flog == nil {
        n.FileSystem.mu.RUnlock()
        return nil
    }
    // shallow copy of updates
    ups := make(map[string]*FileUpdate, len(flog.Updates))
    for k, v := range flog.Updates { ups[k] = v }
    meta := flog.Metadata
    n.FileSystem.mu.RUnlock()
    return &InstallMergedDTO{Metadata: meta, Updates: ups}
}
// --- helpers: keep IPv4, read version, wait for cluster ---
func normalizeHost(h string) string {
    if h == "localhost" { return "127.0.0.1" }
    return h
}

func loadVersion(csvPath, ip, port string) string {
    f, err := os.Open(csvPath)
    if err != nil { return "1" }
    defer f.Close()
    s := bufio.NewScanner(f)
    for s.Scan() {
        line := strings.TrimSpace(s.Text())
        if line == "" || strings.HasPrefix(line, "#") { continue }
        parts := strings.Split(line, ",")
        if len(parts) != 3 { continue }
        cip := strings.TrimSpace(parts[0])
        cport := strings.TrimSpace(parts[1])
        cver := strings.TrimSpace(parts[2])
        if cip == ip && cport == port { return cver }
    }
    return "1"
}

func waitForFDAlive(fd *Node, want int, max time.Duration) bool {
    deadline := time.Now().Add(max)
    for {
        fd.Membership.Mutex.RLock()
        total := 0
        alive := 0
        for _, rec := range fd.Membership.Records {
            total++
            if rec.State == Alive { alive++ }
        }
        fd.Membership.Mutex.RUnlock()

        log.Printf("[FD] view: %d total, %d alive (want=%d)", total, alive, want)
        if alive >= want { return true }
        if time.Now().After(deadline) { return false }
        time.Sleep(500 * time.Millisecond)
    }
}

func nudgeJoin(fd *Node) {
    // If you have an explicit join method, call it here.
    // Otherwise, briefly force a few heartbeats early to kick discovery.
    go func() {
        for i := 0; i < 6; i++ {
            fd.sendHeartbeats()
            time.Sleep(250 * time.Millisecond)
        }
    }()
}

// RPC_TriggerAppend is called by the orchestrator (Node 0) on other nodes
// to make THEM act as a client and initiate an append.
func (n *HyDFSNode) RPC_TriggerAppend(req *TriggerAppendRequest, resp *AppendResponse) error {
	log.Printf("[Node %d] Received RPC_TriggerAppend for %s", n.NodeId, req.HyDFSFileName)

	// 1. Write the data to a temporary local file
	tmpFile := fmt.Sprintf("temp_append_%s.txt", req.ClientId)
	err := os.WriteFile(tmpFile, req.LocalData, 0644)
	if err != nil {
		resp.Success = false
		resp.Error = "failed to create temp file"
		return nil
	}
	defer os.Remove(tmpFile)

	// 2. Call the node's own Append method, acting as a client
	ts, replicas, err := n.Append(tmpFile, req.HyDFSFileName, req.ClientId, req.ClientSeqNum, req.RequestId)
	if err != nil {
		resp.Success = false
		resp.Error = err.Error()
		return nil
	}

	// 3. Populate the response
	resp.Success = true
	resp.AssignedGlobalTimestamp = ts
	resp.Replicas = replicas
	log.Printf("[Node %d] RPC_TriggerAppend for %s completed successfully", n.NodeId, req.HyDFSFileName)
	return nil
}

// sendTriggerAppendRPC is the client-side stub for the orchestrator
func (n *HyDFSNode) sendTriggerAppendRPC(nodeId RingId, req *TriggerAppendRequest) AppendResponse {
	n.Membership.mu.RLock()
	remoteMember, exists := n.Membership.Nodes[nodeId]
	n.Membership.mu.RUnlock()
	if !exists {
		return AppendResponse{Success: false, Error: "node not in membership list"}
	}
	if !remoteMember.IsAlive {
		return AppendResponse{Success: false, Error: "node is marked as dead"}
	}

	client, err := rpc.Dial("tcp", remoteMember.Addr)
	if err != nil {
		return AppendResponse{Success: false, Error: fmt.Sprintf("failed to dial: %s", err)}
	}
	defer client.Close()

	var response AppendResponse
	if err := client.Call("HyDFSNode.RPC_TriggerAppend", req, &response); err != nil {
		return AppendResponse{Success: false, Error: fmt.Sprintf("rpc call failed: %s", err)}
	}
	return response
}


// Helper to run local 'diff' command
func diffFiles(file1, file2 string) (string, error) {
	cmd := exec.Command("diff", file1, file2)
	out, err := cmd.CombinedOutput()
	if err != nil {
		if _, ok := err.(*exec.ExitError); ok {
			// diff returns non-zero exit code if files differ
			return string(out), nil
		}
		return "", err
	}
	return string(out), nil
}

// Helper to create dummy files for tests
func (n *HyDFSNode) createDummyFiles() {
	_ = os.WriteFile("dataset_file_1.txt", []byte("This is the first test file."), 0644)
	_ = os.WriteFile("dataset_file_2.txt", []byte("This is the second test file, with different content."), 0644)
	_ = os.WriteFile("dataset_file_3.txt", []byte("Third file for replication test."), 0644)
	_ = os.WriteFile("dataset_file_4.txt", []byte("Fourth file, just for variety."), 0644)
	_ = os.WriteFile("dataset_file_5.txt", []byte("The fifth and final initial file."), 0644)

	// For Test 4
	_ = os.WriteFile("foo1.txt", []byte("...First append (foo1)..."), 0644)
	_ = os.WriteFile("foo2.txt", []byte("...Second append (foo2)..."), 0644)

	// For Test 5
	_ = os.WriteFile("concur_1.txt", []byte("...Concurrent append from node 1..."), 0644)
	_ = os.WriteFile("concur_2.txt", []byte("...Concurrent append from node 2..."), 0644)
	_ = os.WriteFile("concur_3.txt", []byte("...Concurrent append from node 3..."), 0644)
	log.Println("Dummy dataset files created.")
}

// cmdListMemIDs implements the `list_mem_ids` command
func (n *HyDFSNode) cmdListMemIDs() {
	n.Membership.mu.RLock()
	defer n.Membership.mu.RUnlock()
	fmt.Println("--- Alive Membership Ring (Sorted) ---")
	for _, rid := range n.Membership.SortedRing {
		member := n.Membership.Nodes[rid]
		fmt.Printf("%d (%s)\n", rid, member.Addr)
	}
	fmt.Println("--------------------------------------")
}

// cmdListStore implements the `liststore` command
func (n *HyDFSNode) cmdListStore() {
	n.FileSystem.mu.RLock()
	defer n.FileSystem.mu.RUnlock()
	fmt.Printf("--- Local File Store (Node %d) ---\n", n.NodeId)
	if len(n.FileSystem.Files) == 0 {
		fmt.Println("(empty)")
	}
	for _, flog := range n.FileSystem.Files {
		fmt.Printf("- %s (ID: %d, Updates: %d)\n", flog.Metadata.FileName, flog.Metadata.FileId, flog.Metadata.NumUpdates)
	}
	fmt.Println("------------------------------------")
}

// cmdLs implements the `ls <filename>` command
func (n *HyDFSNode) cmdLs(filename string) {
	fileID := HashToRing(filename)
	replicas := n.FindNSuccessors(fileID, REPLICATION_FACTOR)
	fmt.Printf("--- File Info: %s ---\n", filename)
	fmt.Printf("FileID (Hash): %d\n", fileID)
	fmt.Printf("Replication Factor (n): %d\n", REPLICATION_FACTOR)
	fmt.Printf("Desired Replicas (Top %d successors):\n", REPLICATION_FACTOR)
	for i, rid := range replicas {
		n.Membership.mu.RLock()
		addr := n.Membership.Nodes[rid].Addr
		n.Membership.mu.RUnlock()
		fmt.Printf("  %d. %d (%s)\n", i+1, rid, addr)
	}
	fmt.Println("-------------------------")
}

// cmdGetFromReplicas implements the Test 5 check
func (n *HyDFSNode) cmdGetFromReplicas(filename string) {
	fmt.Println("--- Test 5: Checking Replica Consistency ---")
	fileID := HashToRing(filename)
	replicas := n.FindNSuccessors(fileID, REPLICATION_FACTOR)
	if len(replicas) < 2 {
		fmt.Println("Error: Not enough replicas to compare.")
		return
	}

	// Pick first two replicas
	r1_id, r2_id := replicas[0], replicas[1]
	req := &MergeRequest{FileName: filename, FileId: fileID, RequestId: "test5-check"}

	// Fetch from replica 1
	dto1, err1 := n.sendFetchUpdatesRPC(r1_id, req)
	if err1 != nil {
		fmt.Printf("Error fetching from replica %d: %v\n", r1_id, err1)
		return
	}
	file1_content := ReconstructFile(dto1.Updates)
	_ = os.WriteFile("test5_replica1.txt", file1_content, 0644)
	fmt.Printf("Fetched %d bytes (%d updates) from replica %d (%s)\n", len(file1_content), len(dto1.Updates), r1_id, n.Membership.Nodes[r1_id].Addr)

	// Fetch from replica 2
	dto2, err2 := n.sendFetchUpdatesRPC(r2_id, req)
	if err2 != nil {
		fmt.Printf("Error fetching from replica %d: %v\n", r2_id, err2)
		return
	}
	file2_content := ReconstructFile(dto2.Updates)
	_ = os.WriteFile("test5_replica2.txt", file2_content, 0644)
	fmt.Printf("Fetched %d bytes (%d updates) from replica %d (%s)\n", len(file2_content), len(dto2.Updates), r2_id, n.Membership.Nodes[r2_id].Addr)

	// Diff the results
	diffOutput, _ := diffFiles("test5_replica1.txt", "test5_replica2.txt")
	if diffOutput == "" {
		fmt.Println("SUCCESS: Replicas are identical.")
	} else {
		fmt.Println("FAILURE: Replicas differ:")
		fmt.Println(diffOutput)
	}

	// Check for all appends
	fmt.Println("Checking for lost appends...")
	s_content := string(file1_content)
	checks := []string{"concur_1", "concur_2", "concur_3"}
	lost := false
	for _, check := range checks {
		if !strings.Contains(s_content, check) {
			fmt.Printf("FAILURE: File is missing content from '%s'\n", check)
			lost = true
		}
	}
	if !lost {
		fmt.Println("SUCCESS: All concurrent appends are present.")
	}
	os.Remove("test5_replica1.txt")
	os.Remove("test5_replica2.txt")
}

// ======================================================================
//
// NEW MAIN CLI LOOP
//
// ======================================================================

func (n *HyDFSNode) cliLoop() {
	// Only Node 0 creates the dummy files
	if n.isOrchestrator {
		n.createDummyFiles()
		fmt.Println("--- Orchestrator Node 0 Active ---")
		fmt.Println("Type 'help' for test commands.")
	} else {
		fmt.Printf("--- Cluster Node %d Active ---\n", n.NodeId)
		fmt.Println("Available commands: list_mem_ids, liststore, ls, die, list_mem (fd)")
	}

	scanner := bufio.NewScanner(os.Stdin)
	fmt.Print("> ")
	for scanner.Scan() {
		line := scanner.Text()
		parts := strings.Fields(line)
		if len(parts) == 0 {
			fmt.Print("> ")
			continue
		}
		cmd := parts[0]
		args := parts[1:]

		// Commands available to ALL nodes
		switch cmd {
			case "create": // [cite: 37]
				if len(args) != 2 {
					fmt.Println("Usage: create <localfilename> <HyDFSfilename>")
					break
				}
				if err := n.Create(args[0], args[1]); err != nil {
					fmt.Printf("Create FAILED: %v\n", err)
				}
				// Success log is now printed from within n.Create()

			case "get": // [cite: 38]
				if len(args) != 2 {
					fmt.Println("Usage: get <HyDFSfilename> <localfilename>")
					break
				}
				if err := n.Get(args[0], args[1], n.Addr, "cli-get"); err != nil {
					fmt.Printf("Get FAILED: %v\n", err)
				} else {
					fmt.Printf("Get SUCCEEDED. Wrote to %s.\n", args[1])
				}

				
			case "getfromreplica": // [cite: 68]
				if len(args) != 3 {
					fmt.Println("Usage: getfromreplica <VM_address> <hdfs_file> <local_file>")
					fmt.Println("Example: getfromreplica 127.0.0.1:8002 file1.txt replica2_copy.txt")
					break
				}
				vmAddr, hdfsFile, localFile := args[0], args[1], args[2]
				n.cmdGetFromReplica(vmAddr, hdfsFile, localFile)

			case "multiappend": // 
				if len(args) < 3 {
					fmt.Println("Usage: multiappend <HyDFSfilename> <VM1_addr> <localfile1> [<VM2_addr> <localfile2> ...]")
					break
				}
				n.cmdMultiAppend(args) // Pass all arguments to the new function

			case "append": // [cite: 39]
				if len(args) != 2 {
					fmt.Println("Usage: append <localfilename> <HyDFSfilename>")
					break
				}
				// Generate a unique client seq num for this test append
				clientSeq := time.Now().UnixNano()
				_, _, err := n.Append(args[0], args[1], n.Addr, clientSeq, "cli-append")
				if err != nil {
					fmt.Printf("Append FAILED: %v\n", err)
				}
				// Success log is printed from within n.Append()

			case "merge": // [cite: 53]
				if len(args) != 1 {
					fmt.Println("Usage: merge <HyDFSfilename>")
					break
				}
				if err := n.Merge(args[0], "cli-merge"); err != nil {
					fmt.Printf("Merge FAILED: %v\n", err)
				} else {
					fmt.Println("Merge SUCCEEDED.")
				}
		case "die":
			log.Println("Received 'die' command. Simulating hard crash.")
			os.Exit(1)
		case "list_mem_ids":
			n.cmdListMemIDs()
		case "liststore":
			n.cmdListStore()
		case "ls":
			if len(args) != 1 {
				fmt.Println("Usage: ls <hydfs_filename>")
			} else {
				n.cmdLs(args[0])
			}
		case "list_mem": // From original FD
			n.fd.cmdListMem()

		case "rainstorm":
			n.cmdRainStorm(args)
		case "rs_worker":
			n.cmdRSWorker(args)
		case "rs_status":
    		n.cmdRSStatus()
		case "list_tasks":
			n.cmdListTasks()
		case "kill_task":
			n.cmdKillTask(args)
		case "help":
			fmt.Println("--- Common Commands ---")
			fmt.Println("list_mem_ids      : Show sorted, alive DFS ring IDs and addresses.")
			fmt.Println("liststore         : List files stored on this specific node.")
			fmt.Println("ls <filename>     : Show where a file *should* be replicated on the ring.")
			fmt.Println("list_mem          : Show raw Failure Detector membership list.")
			fmt.Println("die               : Simulate a hard crash (kill -9) of this node.")
			fmt.Println("list_tasks            : List all running RainStorm tasks")
			fmt.Println("kill_task <addr> <id> : Kill a specific task (e.g., kill_task 127.0.0.1:9001 S0_T0)")
			if n.isOrchestrator {
				fmt.Println("\n--- Node 0: Test Orchestrator Commands ---")
				fmt.Println("test1_create                             : (Test 1) Create 5 files.")
				fmt.Println("test2_check <hdfs_file> <local_file>   : (Test 2) Get file, diff, and check replicas.")
				fmt.Println("test3_setup                            : (Test 3) Print instructions to kill nodes.")
				fmt.Println("test3_check <hdfs_file>                : (Test 3) Check that re-replication occurred.")
				fmt.Println("test4_run <hdfs_file>                  : (Test 4) Run sequential append test.")
				fmt.Println("getfromreplica <addr> <file> <local> : (Test 5) Get file from a specific replica[cite: 68].")
				fmt.Println("multiappend <hdfs_file>                : (Test 5) Trigger concurrent appends from all nodes[cite: 73].")
				fmt.Println("test5_merge_check <hdfs_file>          : (Test 5) Merge and check replica consistency.")			}
		default:
			if !n.isOrchestrator {
				fmt.Println("Unknown command. Type 'help'.")
				fmt.Print("> ")
				continue
			}
		}

		// Orchestrator-ONLY commands
		if n.isOrchestrator {
			switch cmd {
			case "test1_create":
				fmt.Println("--- Running Test 1: Create ---")
				files := []string{"file1.txt", "file2.txt", "file3.txt", "file4.txt", "file5.txt"}
				localFiles := []string{"dataset_file_1.txt", "dataset_file_2.txt", "dataset_file_3.txt", "dataset_file_4.txt", "dataset_file_5.txt"}
				for i, f := range files {
					if err := n.Create(localFiles[i], f); err != nil {
						fmt.Printf("Create %s FAILED: %v\n", f, err)
					}
				}
				fmt.Println("Waiting 2s for background ops...")
				time.Sleep(2 * time.Second)

			case "test2_check":
				if len(args) != 2 {
					fmt.Println("Usage: test2_check <hydfs_filename> <local_dataset_file>")
					break
				}
				hdfsFile, localFile := args[0], args[1]
				fmt.Printf("--- Running Test 2: Get + LS (%s) ---\n", hdfsFile)
				// Check 1: Get
				fetchedFile := "fetched_" + hdfsFile
				if err := n.Get(hdfsFile, fetchedFile, "test2-client", "req-t2"); err != nil {
					fmt.Printf("Get FAILED: %v\n", err)
					break
				}
				fmt.Printf("Get SUCCEEDED. Wrote to %s.\n", fetchedFile)
				diffOut, _ := diffFiles(localFile, fetchedFile)
				if diffOut == "" {
					fmt.Println("SUCCESS: Diff check passed. Files are identical.")
				} else {
					fmt.Println("FAILURE: Files differ:")
					fmt.Println(diffOut)
				}
				os.Remove(fetchedFile)
				
				// Check 2: Correct replicas
				fmt.Println("\nChecking replicas...")
				n.cmdLs(hdfsFile)
				n.cmdListMemIDs()
				fmt.Println("-> Compare 'Desired Replicas' from 'ls' with the 'list_mem_ids'.")
				fmt.Println("-> Now, go to the replica terminals and run 'liststore' to verify.")

			case "test3_setup":
				fmt.Println("--- Running Test 3: Re-replication Setup ---")
				fmt.Println("!!! ACTION REQUIRED !!!")
				fmt.Println("1. Pick a file (e.g., 'file1.txt') and run 'ls file1.txt'.")
				fmt.Println("2. Identify its 3 replicas (e.g., Nodes 1, 2, 3).")
				fmt.Println("3. Go to the terminals for TWO of those replicas (e.g., Node 1 and Node 2).")
				fmt.Println("4. Type 'die' and press Enter.")
				fmt.Println("5. Wait ~10 seconds for the FD to detect the failures and re-replicate.")
				fmt.Println("6. Run 'test3_check file1.txt' to verify.")

			case "test3_check":
				if len(args) != 1 {
					fmt.Println("Usage: test3_check <hydfs_filename>")
					break
				}
				fmt.Println("--- Running Test 3: Re-replication Check ---")
				fmt.Println("Checking new ring and replica locations...")
				n.cmdListMemIDs()
				n.cmdLs(args[0])
				fmt.Println("-> 'list_mem_ids' should show only 2 nodes.")
				fmt.Println("-> 'ls' should show the file is now replicated on the 2 surviving nodes.")
				fmt.Println("-> Go to the surviving node terminals and run 'liststore' to verify.")

			case "test4_run":
				if len(args) != 1 {
					fmt.Println("Usage: test4_run <hydfs_filename>")
					break
				}
				hdfsFile := args[0]
				fmt.Printf("--- Running Test 4: Read-My-Writes (%s) ---\n", hdfsFile)
				// Use Create to ensure the file exists and is empty (or has initial content)
				_ = os.WriteFile("foo_init.txt", []byte("Initial-"), 0644)
				n.Create("foo_init.txt", hdfsFile)
				time.Sleep(500 * time.Millisecond)

				// 1. First Append
				fmt.Println("Appending foo1.txt...")
				_, _, err1 := n.Append("foo1.txt", hdfsFile, n.Addr, 1, "req-t4-1")
				if err1 != nil { fmt.Printf("Append 1 FAILED: %v\n", err1) }
				
				// 2. Second Append (immediately after)
				fmt.Println("Appending foo2.txt...")
				_, _, err2 := n.Append("foo2.txt", hdfsFile, n.Addr, 2, "req-t4-2")
				if err2 != nil { fmt.Printf("Append 2 FAILED: %v\n", err2) }

				// 3. Get and check
				fmt.Println("Getting file to check content...")
				fetchedFile := "fetched_test4.txt"
				if err := n.Get(hdfsFile, fetchedFile, n.Addr, "req-t4-3"); err != nil {
					fmt.Printf("Get FAILED: %v\n", err)
					break
				}
				
				content, _ := os.ReadFile(fetchedFile)
				s_content := string(content)
				fmt.Printf("Got content: %q\n", s_content)
				
				// Check 1: Content exists
				check1 := strings.Contains(s_content, "foo1")
				check2 := strings.Contains(s_content, "foo2")
				if check1 && check2 {
					fmt.Println("SUCCESS: Both appends are present (Read-My-Writes OK).")
				} else {
					fmt.Println("FAILURE: Missing append data.")
				}
				
				// Check 2: Ordering
				idx1 := strings.Index(s_content, "foo1")
				idx2 := strings.Index(s_content, "foo2")
				if idx1 != -1 && idx2 != -1 && idx1 < idx2 {
					fmt.Println("SUCCESS: Appends are in the correct order (foo1 before foo2).")
				} else {
					fmt.Println("FAILURE: Appends are in the wrong order.")
				}
				os.Remove(fetchedFile)
				os.Remove("foo_init.txt")
			case "test5_merge_check":
				if len(args) != 1 {
					fmt.Println("Usage: test5_check <hydfs_filename>")
					break
				}
				fmt.Printf("--- Running Test 5: Merge and Check (%s) ---\n", args[0])
				// 1. Run Merge
				if err := n.Merge(args[0], "req-t5-merge"); err != nil {
					fmt.Printf("Merge FAILED: %v\n", err)
					break
				}
				fmt.Println("Merge SUCCEEDED.")
				// 2. Run consistency check
				n.cmdGetFromReplicas(args[0])
			}
		}
		fmt.Print("> ")
	}
}

// func (n *HyDFSNode) cmdListTasks() {
//     if rsLeader == nil {
//         fmt.Println("Leader not running on this node")
//         return
//     }
    
//     fmt.Println("=== RainStorm Tasks ===")
//     fmt.Printf("%-12s %-20s %-15s %-20s %-30s\n", "TASK_ID", "WORKER_VM", "OP_EXE", "OP_ARGS", "LOG_FILE")
//     fmt.Println(strings.Repeat("-", 100))
    
//     rsLeader.mu.RLock()
//     for id, workerAddr := range rsLeader.TaskMap {
//         op := rsLeader.Config.Operators[id.Stage]
//         logFile := fmt.Sprintf("rs_logs/task_%s.log", id.String())
//         fmt.Printf("%-12s %-20s %-15s %-20s %-30s\n", 
//             id.String(), workerAddr, op.Executable, op.Args, logFile)
//     }
//     rsLeader.mu.RUnlock()
// }
func main() {
    // 1) pick node index
    if len(os.Args) < 2 {
        log.Fatalf("Usage: go run . <node-index 0-3>")
    }
    nodeIndex, err := strconv.Atoi(os.Args[1])
    if err != nil || nodeIndex < 0 || nodeIndex >= len(CLUSTER_NODES) {
        log.Fatalf("Invalid node index. Must be 0-%d", len(CLUSTER_NODES)-1)
    }

    // 2) force IPv4 for stability on Windows
    host, portStr, _ := strings.Cut(CLUSTER_NODES[nodeIndex], ":")
    myAddr := host + ":" + portStr

    myId := HashToRing(myAddr)
    log.Printf("[Node %d] Starting... My Addr: %s, My RingId: %d", nodeIndex, myAddr, myId)

    portNum, _ := strconv.Atoi(portStr)

	n := &HyDFSNode{
		NodeId: myId,
		Addr:   myAddr,
		Port:   portNum,
	}
    n.init()

    // 3) start FD (ipv4 addresses + version from CSV)
    nodesFile := "nodes.csv"
    version := loadVersion(nodesFile, host, portStr)
    mode := "gossip"
    suspicion := true
    tFail, tSuspect, tCleanup, hb := 2*time.Second, 2*time.Second, 5*time.Second, 500*time.Millisecond

	introducer := ""
	if nodeIndex != 0 {
		// Derive from CLUSTER_NODES[0] dynamically
		rootHost, rootPort, _ := strings.Cut(CLUSTER_NODES[0], ":")
		introducer = fmt.Sprintf("%s-%s-%s", rootHost, rootPort, version)
	}
    fd := StartFailureDetector(host, portStr, version, nodesFile, mode,
        suspicion, tFail, tSuspect, tCleanup, hb, introducer)

    // kick join on non-introducers (safe no-op on introducer)
// --- This is the FIX ---
// Kick the non-introducers to formally join node 0
	if nodeIndex != 0 {
		go func() {
			// Wait a tiny bit for the receiveLoop to start
			time.Sleep(250 * time.Millisecond)
			log.Printf("[Node %d] Attempting to JOIN introducer: %s", nodeIndex, introducer)
			
			// This is the function call that was missing
			fd.Join() 
		}()
	}
	// --- End of FIX ---
    // keep DFS membership in sync with FD
    n.StartFDPoller(fd, 750*time.Millisecond)

    // 4) start DFS RPC
    go n.startRPCServer()

    // 5) only node 0 runs tests — but WAIT until we actually see 4 alive
    // if nodeIndex == 0 {
    //     log.Println("[Node 0] Waiting for full cluster (4 alive) before tests...")
    //     ready := waitForFDAlive(fd, 4, 15*time.Second)
    //     if !ready {
    //         log.Printf("[Node 0] WARNING: cluster not fully alive after timeout; proceeding anyway")
    //     } else {
    //         log.Printf("[Node 0] Cluster ready; starting tests.")
    //     }

    //     // small grace to let DFS poller pull the fresh FD view
    //     time.Sleep(1 * time.Second)

    //     // ===== Tests =====
    //     log.Println("\n========== TEST 1: CREATE OPERATION ==========")
    //     testFile := "local_test.txt"
    //     _ = os.WriteFile(testFile, []byte("Initial content of the file."), 0644)
    //     hydfsFile := "test-file.txt"
    //     if err := n.Create(testFile, hydfsFile); err != nil {
    //         log.Printf("[Node 0] Create FAILED: %v", err)
    //     } else {
    //         log.Printf("[Node 0] Create SUCCEEDED")
    //     }

    //     time.Sleep(1 * time.Second)

    //     log.Println("\n========== TEST 2: APPEND OPERATIONS ==========")
    //     _ = os.WriteFile("append1.txt", []byte("\nFirst append from client."), 0644)
    //     _ = os.WriteFile("append2.txt", []byte("\nSecond append from same client."), 0644)
    //     ts1, r1, err := n.Append("append1.txt", hydfsFile, "client-node0", 1, "req-1")
    //     if err != nil { log.Printf("[Node 0] Append1 FAILED: %v", err) } else { log.Printf("[Node 0] Append1 OK ts=%d replicas=%v", ts1, r1) }
    //     ts2, r2, err := n.Append("append2.txt", hydfsFile, "client-node0", 2, "req-2")
    //     if err != nil { log.Printf("[Node 0] Append2 FAILED: %v", err) } else { log.Printf("[Node 0] Append2 OK ts=%d replicas=%v", ts2, r2) }
    //     if ts2 > ts1 { log.Printf("[Node 0] timestamps ordered: %d < %d", ts1, ts2) }

    //     time.Sleep(1 * time.Second)
    //     testGetOperation(n, hydfsFile, "client-node0")

    //     time.Sleep(1 * time.Second)
    //     log.Println("\n========== TEST 4: VERIFY FILE STATE ==========")
    //     verifyFileState(n, hydfsFile)

    //     time.Sleep(1 * time.Second)
    //     log.Println("\n========== TEST 5: MERGE OPERATION ==========")
    //     testMergeOperation(n, hydfsFile)
    // } else if nodeIndex == 1 {
    //     time.Sleep(7 * time.Second)
    //     hydfsFile := "test-file.txt"
    //     _ = os.WriteFile("node1_append.txt", []byte("\nConcurrent append from Node 1."), 0644)
    //     ts, reps, err := n.Append("node1_append.txt", hydfsFile, "client-node1", 1, "req-node1-1")
    //     if err != nil { log.Printf("[Node 1] Concurrent append FAILED: %v", err) } else { log.Printf("[Node 1] Concurrent append OK ts=%d reps=%v", ts, reps) }
    //     verifyFileState(n, hydfsFile)
    // }

    // select {}
	n.cliLoop()
}


// --- Helpers: put these anywhere below main() ---

// aliveRingIDs returns the alive node RingIds (ordered as in SortedRing).
func (n *HyDFSNode) aliveRingIDs() []RingId {
	n.Membership.mu.RLock()
	defer n.Membership.mu.RUnlock()
	ids := make([]RingId, 0, len(n.Membership.SortedRing))
	for _, rid := range n.Membership.SortedRing {
		if m, ok := n.Membership.Nodes[rid]; ok && m.IsAlive {
			ids = append(ids, rid)
		}
	}
	return ids
}

// waitForCluster polls membership until at least `want` nodes are alive or `maxWait` elapses.
func waitForCluster(n *HyDFSNode, want int, maxWait time.Duration) bool {
	deadline := time.Now().Add(maxWait)
	for {
		alive := n.aliveRingIDs()
		log.Printf("[Node %d] Membership: %d/%d alive %v", n.NodeId, len(alive), want, alive)
		if len(alive) >= want {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(300 * time.Millisecond)
	}
}


// testGetOperation is a dedicated test function for GET operations.
// Per MP requirements: tests fetching file from HyDFS to local file.
func testGetOperation(n *HyDFSNode, hyDFSFilename string, clientId string) {
	log.Println("\n========== TEST: GET OPERATION ==========")

	outputFile := "retrieved_file.txt"
	requestId := fmt.Sprintf("req-get-%d", time.Now().UnixNano())

	log.Printf("[Node %d] GET request: fetching '%s' from HyDFS -> '%s'",
		n.NodeId, hyDFSFilename, outputFile)

	startTime := time.Now()
	err := n.Get(hyDFSFilename, outputFile, clientId, requestId)
	duration := time.Since(startTime)

	if err != nil {
		log.Printf("[Node %d] GET FAILED: %v", n.NodeId, err)
		return
	}

	log.Printf("[Node %d] GET COMPLETED in %v", n.NodeId, duration)

	// Verify the retrieved content
	retrievedContent, readErr := os.ReadFile(outputFile)
	if readErr != nil {
		log.Printf("[Node %d] Failed to read retrieved file: %v", n.NodeId, readErr)
		return
	}

	log.Printf("[Node %d] Retrieved file verification:", n.NodeId)
	log.Printf("  - File size: %d bytes", len(retrievedContent))

	// Display content if small enough
	if len(retrievedContent) < 500 {
		log.Printf("  - Content: %q", string(retrievedContent))
	} else {
		log.Printf("  - Content preview (first 200 chars): %q",
			string(retrievedContent[:min(200, len(retrievedContent))]))
	}

	// Verify file integrity: check if we can reconstruct it from updates
	fileId := HashToRing(hyDFSFilename)
	n.FileSystem.mu.RLock()
	fileLog, exists := n.FileSystem.Files[fileId]
	n.FileSystem.mu.RUnlock()

	if exists {
		expectedContent := ReconstructFile(fileLog.Updates)
		if len(retrievedContent) == len(expectedContent) {
			log.Printf("[Node %d] File size matches expected: %d bytes", n.NodeId, len(retrievedContent))
		} else {
			log.Printf("[Node %d] File size mismatch: retrieved=%d, expected=%d",
				n.NodeId, len(retrievedContent), len(expectedContent))
		}
	}

	log.Println("GET TEST COMPLETED\n")
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// Helper function to verify file state
func verifyFileState(n *HyDFSNode, hydfsFile string) {
	fileId := HashToRing(hydfsFile)

	n.FileSystem.mu.RLock()
	fileLog, exists := n.FileSystem.Files[fileId]
	n.FileSystem.mu.RUnlock()

	if !exists {
		log.Printf("[Node %d] File not found locally", n.NodeId)
		return
	}

	log.Printf("[Node %d] File State:", n.NodeId)
	log.Printf("  - File Name: %s", fileLog.Metadata.FileName)
	log.Printf("  - Total Size: %d bytes", fileLog.Metadata.TotalSize)
	log.Printf("  - Number of Updates: %d", fileLog.Metadata.NumUpdates)
	log.Printf("  - Updates in file:")

	// Convert map to slice and sort for display
	updates := make([]*FileUpdate, 0, len(fileLog.Updates))
	for _, update := range fileLog.Updates {
		updates = append(updates, update)
	}
	SortUpdatesForMerge(updates)

	for i, update := range updates {
		log.Printf("    %d. UpdateId: %s, Timestamp: %d, Size: %d bytes",
			i+1, update.UpdateId, update.GlobalTimestamp, update.Size)
	}

	// Show reconstructed content
	content := ReconstructFile(fileLog.Updates)
	log.Printf("  - Reconstructed content (%d bytes):", len(content))
	if len(content) < 500 { // Only show if not too large
		log.Printf("    %q", string(content))
	}
}

// testMergeOperation performs a merge and validates that all replicas end up with identical content and NumUpdates.
func testMergeOperation(n *HyDFSNode, hyDFSFilename string) {
	fileId := HashToRing(hyDFSFilename)
	replicas := n.FindNSuccessors(fileId, REPLICATION_FACTOR)
	if len(replicas) == 0 {
		log.Printf("[Node %d] MERGE TEST: No replicas found", n.NodeId)
		return
	}

	// Helper to fetch content from a specific replica
	fetchFromReplica := func(rid RingId) (content []byte, numUpdates int64, err error) {
		req := &GetRequest{FileName: hyDFSFilename, FileId: fileId, ClientId: "merge-tester", RequestId: "req-merge-get"}
		var resp GetResponse
		if rid == n.NodeId {
			if e := n.RPC_Get(req, &resp); e != nil {
				return nil, 0, e
			}
		} else {
			resp = n.sendGetRPC(rid, req)
		}
		if !resp.Success {
			return nil, 0, fmt.Errorf(resp.Error)
		}
		return resp.FileContent, resp.Metadata.NumUpdates, nil
	}

	// Observe pre-merge state
	preContents := make(map[RingId][]byte)
	preUpdates := make(map[RingId]int64)
	for _, rid := range replicas {
		b, u, err := fetchFromReplica(rid)
		if err != nil {
			log.Printf("[Node %d] MERGE TEST: pre-merge fetch from %d failed: %v", n.NodeId, rid, err)
			continue
		}
		preContents[rid] = b
		preUpdates[rid] = u
	}

	// Trigger merge on owner
	log.Printf("[Node %d] MERGE TEST: invoking merge on '%s'", n.NodeId, hyDFSFilename)
	if err := n.Merge(hyDFSFilename, fmt.Sprintf("req-merge-%d", time.Now().UnixNano())); err != nil {
		log.Printf("[Node %d] MERGE TEST: merge failed: %v", n.NodeId, err)
		return
	}

	// Fetch post-merge state and verify consistency
	type post struct {
		c []byte
		u int64
	}
	postStates := make(map[RingId]post)
	for _, rid := range replicas {
		b, u, err := fetchFromReplica(rid)
		if err != nil {
			log.Printf("[Node %d] MERGE TEST: post-merge fetch from %d failed: %v", n.NodeId, rid, err)
			continue
		}
		postStates[rid] = post{c: b, u: u}
	}

	// Compare all post-merge contents to the first one's hash
	if len(postStates) == 0 {
		log.Printf("[Node %d] MERGE TEST: no post-merge states to compare", n.NodeId)
		return
	}
	var refRid RingId
	for rid := range postStates {
		refRid = rid
		break
	}
	ref := postStates[refRid]

	// Compute simple equality checks
	allEqual := true
	for rid, st := range postStates {
		if st.u != ref.u || len(st.c) != len(ref.c) {
			allEqual = false
			log.Printf("[Node %d] MERGE TEST: mismatch with replica %d (updates %d vs %d, size %d vs %d)", n.NodeId, rid, st.u, ref.u, len(st.c), len(ref.c))
		} else if string(st.c) != string(ref.c) {
			allEqual = false
			log.Printf("[Node %d] MERGE TEST: content differs on replica %d", n.NodeId, rid)
		}
	}

	if allEqual {
		log.Printf("[Node %d] MERGE TEST: all replicas identical (NumUpdates=%d, Size=%d)", n.NodeId, ref.u, len(ref.c))
	} else {
		log.Printf("[Node %d] MERGE TEST: replicas not identical after merge", n.NodeId)
	}
}

//every node keeps a list of client appends to each file it holds
//for get: return the file with the higest cleint seq num

//create:
//given a file create a file log

//merge:
//sort by client
//sort by seq num
//apply in that order

//failure detection:
//heartbeat between neighbors (common file holders)
//if no heartbeat for some time consider failed
//replicate files to next neighbor

//append: quroruym
//ask all three successors to append the log
//once two acknowledge the append the client gets OK

//mega edge case:
//if two fail the client gets fail
//in the background re-repliation should ensure that a file has three copies
//tune heartbeat timeouts and re-replication speed to minimize chance of this happening
//block append request until re-replication is done

//get: qurorum
//ask all 3 successors and take the most recent one from the two OKs that responded (recency based on global update num)

//merge:
//sum all log updates from all three nodes
//sort by global update num
//apply updates in that order to get the final file state


type State uint64

const (
	Alive State = iota
	Suspect
	Dead
)

type Mode uint64
const (
	Gossip Mode = iota
	PingAck 
)

type MsgKind uint8
const (
    MsgHeartbeat MsgKind = iota
    MsgJoinReq
    MsgSnapshot
    MsgLeave
)

type SnapshotEntry struct {
    NodeID         string
    HeartbeatCount uint64
    Incarnation    uint64
    State          State
    LastUpdated    time.Time
    FailAt         time.Time
    CleanupAt      time.Time
}

type Message struct {
    Kind      MsgKind
    From      string
    SentAt    time.Time
    Mode      Mode
    IsPing    bool
    Piggyback Piggyback
    Snapshot  []SnapshotEntry
}


type PiggybackEntry struct { //easy to convert to/from JSON
	Node string // "ip-port-version
	HeartbeatCount uint64
	Incarnation uint64
	State State
}

type Piggyback struct {
	Message []PiggybackEntry
}

type RecentUpdate struct {
	NodeId string
	TimeStamp time.Time
	Type UpdateType
}

type UpdateType int
const (
    StateChange UpdateType = iota  
    Refute                     
    NewNode          
	RemoveNode              
)

type Node struct{
	SelfId string //"ip-port-version"
	Ip string
	Port string
	Version string
	Conn *net.UDPConn 
	Mode Mode
	Membership *Membership
	Peers []string //list of "ip-port-version of everyone except self"
	Introducer       string
	SuspicionEnabled bool
	DropRate         float64
	joinOnce         sync.Once
	joinCh           chan struct{}
	bytesTx          uint64
	bytesRx          uint64

	RecentUpdates []RecentUpdate
	UpdateMutex   sync.Mutex //need to protect node.RecentUpdates
}

type Heartbeat struct {
	From string 
	SentAt time.Time
	IsPing bool
	Mode Mode
	Piggyback Piggyback
}

type MemberRecord struct {
	NodeID string
	HeartbeatCount uint64
	LastUpdated time.Time
	FailAt time.Time
	CleanupAt time.Time
	State State
	Incarnation uint64
}

type Membership struct {
	Records map[string]*MemberRecord //key is "ip-port-version"
	T_fail time.Duration
	T_cleanup time.Duration
	T_suspect time.Duration
	Mutex sync.RWMutex //need to protect read/write
}

func (s State) String() string {
	switch s {
	case Alive:
		return "Alive"
	case Suspect:
		return "Suspect"
	case Dead:
		return "Dead"
	default:
		return fmt.Sprintf("State(%d)", uint64(s))
	}
}


func createUDPConn(ip string, port string) *net.UDPConn {
	addr, err := net.ResolveUDPAddr("udp", net.JoinHostPort(ip, port))
	if err != nil {
		log.Fatalf("Failed to resolve UDP address: %v", err)
	}

	conn, err := net.ListenUDP("udp", addr)
	if err != nil {
		log.Fatalf("Failed to listen on UDP: %v", err)
	}

	return conn
}

func initializeMembership(filepath string, selfIp string, selfPort string, selfVersion string,
    T_fail time.Duration, T_cleanup time.Duration, T_suspect time.Duration, mode Mode) (*Membership, *Node) {

    file, err := os.Open(filepath)
    if err != nil {
        fmt.Println("Error opening file:", err)
        os.Exit(1)
    }
    defer file.Close()

    now := time.Now()
    selfID := fmt.Sprintf("%s-%s-%s", selfIp, selfPort, selfVersion)

	//only start with self in membership list
    members := make(map[string]*MemberRecord)
    members[selfID] = &MemberRecord{
        NodeID:         selfID,
        HeartbeatCount: 0,
        LastUpdated:    now,
        FailAt:         now.Add(T_fail),
        CleanupAt:      time.Time{},
        State:          Alive,
        Incarnation:    0,
    }

    peers := []string{}
    introducer := "" 

	//first node in the file is introducer unless overridden by flag
    scanner := bufio.NewScanner(file)
    for scanner.Scan() {
        line := strings.TrimSpace(scanner.Text())
        if line == "" || strings.HasPrefix(line, "#") {
            continue
        }
        parts := strings.Split(line, ",")
        if len(parts) != 3 {
            log.Fatalf("Invalid line: %q", line)
        }
        ip := strings.TrimSpace(parts[0])
        port := strings.TrimSpace(parts[1])
        ver := strings.TrimSpace(parts[2])
        nodeID := fmt.Sprintf("%s-%s-%s", ip, port, ver)
        if nodeID == selfID {
            continue
        }
        peers = append(peers, nodeID)
        if introducer == "" {
            introducer = nodeID
        }
    }

    membership := &Membership{
        Records:   members,
        T_fail:    T_fail,
        T_suspect: T_suspect,
        T_cleanup: T_cleanup,
    }

    node := &Node{
        SelfId:           selfID,
        Ip:               selfIp,
        Port:             selfPort,
        Version:          selfVersion,
        Conn:             createUDPConn(selfIp, selfPort),
        Mode:             mode,
        Membership:       membership,
        Peers:            peers,
        Introducer:       introducer,
        SuspicionEnabled: false, 
        DropRate:         0.0,
        joinCh:           make(chan struct{}),
    }

    return membership, node
}

func (node *Node) sendMessage(targetNodeID string, m Message) {
    parts := strings.Split(targetNodeID, "-")
    if len(parts) < 2 {
        log.Printf("Invalid target node ID: %s", targetNodeID)
        return
    }
    addr, err := net.ResolveUDPAddr("udp", net.JoinHostPort(parts[0], parts[1]))
    if err != nil {
        log.Printf("Failed to resolve target address %s:%s - %v", parts[0], parts[1], err)
        return
    }
    data, err := json.Marshal(m)
    if err != nil {
        log.Printf("Failed to marshal message: %v", err)
        return
    }
    n, err := node.Conn.WriteToUDP(data, addr)
    if err != nil {
        log.Printf("Failed to send to %s: %v", targetNodeID, err)
        return
    }
    atomic.AddUint64(&node.bytesTx, uint64(n))
}

//shuffle members and return a slice
func randomizeMembers(membership *Membership, selfId string) []*MemberRecord {
    membership.Mutex.RLock()
    memberList := make([]*MemberRecord, 0, len(membership.Records))
    for nodeId, member := range membership.Records {
        if nodeId != selfId {
            memberList = append(memberList, member)
        }
    }
    membership.Mutex.RUnlock()

    if len(memberList) == 0 {
        return memberList
    }
    for i := range memberList {
        j := rand.Intn(i + 1)
        memberList[i], memberList[j] = memberList[j], memberList[i]
    }
    return memberList
}

func (node *Node) sendHeartbeat(h Heartbeat, targetNodeID string) {
    m := Message{
        Kind:      MsgHeartbeat,
        From:      h.From,
        SentAt:    h.SentAt,
        Mode:      h.Mode,
        IsPing:    h.IsPing,
        Piggyback: h.Piggyback,
    }
    node.sendMessage(targetNodeID, m)
}

//important updates to be added to list per node
func (node *Node) addRecentUpdate(nodeId string, updateType UpdateType) {
	node.UpdateMutex.Lock()
	defer node.UpdateMutex.Unlock()

	//create new update
	update := RecentUpdate{
		NodeId: nodeId,
		TimeStamp: time.Now(),
		Type: updateType,
	}

	//add to recent updates list
	node.RecentUpdates = append(node.RecentUpdates, update)
	if len(node.RecentUpdates) > 30 { //max length is 30 for recent updates for each node
	    node.RecentUpdates = node.RecentUpdates[1:] 
	}

}

//select up to max entries for piggyback
func (node *Node) selectPiggybackEntries(max int) Piggyback {
    piggyback := Piggyback{Message: []PiggybackEntry{}}
    used := make(map[string]bool)
    timeLimit := time.Now().Add(-3 * time.Second)

    node.UpdateMutex.Lock()
    updates := make([]RecentUpdate, len(node.RecentUpdates))
    copy(updates, node.RecentUpdates)
    node.UpdateMutex.Unlock()

    node.Membership.Mutex.RLock()

    for i := len(updates) - 1; i >= 0 && len(piggyback.Message) < max; i-- {
        u := updates[i]
        if u.TimeStamp.Before(timeLimit) { break }
        if m, ok := node.Membership.Records[u.NodeId]; ok && !used[u.NodeId] {

            piggyback.Message = append(piggyback.Message, PiggybackEntry{
                Node:           m.NodeID,
                HeartbeatCount: m.HeartbeatCount,
                Incarnation:    m.Incarnation,
                State:          m.State,
            })
            used[u.NodeId] = true
        }
    }

    if !used[node.SelfId] {
        if self, ok := node.Membership.Records[node.SelfId]; ok && self.LastUpdated.After(timeLimit) {
            piggyback.Message = append(piggyback.Message, PiggybackEntry{
                Node:           self.NodeID,
                HeartbeatCount: self.HeartbeatCount,
                Incarnation:    self.Incarnation,
                State:          self.State,
            })
            used[node.SelfId] = true
        }
    }

    node.Membership.Mutex.RUnlock()

    if len(piggyback.Message) < max {
        members := randomizeMembers(node.Membership, node.SelfId)
        for _, m := range members {
            if len(piggyback.Message) >= max { break }
			if m.State == Dead { continue }
            if !used[m.NodeID] {
                piggyback.Message = append(piggyback.Message, PiggybackEntry{
                    Node:           m.NodeID,
                    HeartbeatCount: m.HeartbeatCount,
                    Incarnation:    m.Incarnation,
                    State:          m.State,
                })
                used[m.NodeID] = true
            }
        }
    }
    return piggyback
}


func (node *Node) processPiggyback(piggyback Piggyback) {
    node.Membership.Mutex.Lock()
    defer node.Membership.Mutex.Unlock()

    for _, entry := range piggyback.Message {
        st := entry.State
        if !node.SuspicionEnabled && st == Suspect {
            st = Alive
        }

        if node.SelfId == entry.Node {
            self := node.Membership.Records[node.SelfId]
            if st == Suspect || st == Dead {
                if self.Incarnation <= entry.Incarnation {
                    self.Incarnation = entry.Incarnation + 1
                    node.addRecentUpdate(node.SelfId, Refute)
                    self.State = Alive
                }
            }
            continue
        }

        member, exists := node.Membership.Records[entry.Node]
        if !exists {
			if st == Dead {
				continue
			}

            node.Membership.Records[entry.Node] = &MemberRecord{
                NodeID:         entry.Node,
                HeartbeatCount: entry.HeartbeatCount,
                LastUpdated:    time.Now(),
                FailAt:         time.Now().Add(node.Membership.T_fail),
                State:          st,
                Incarnation:    entry.Incarnation,
            }
            node.addRecentUpdate(entry.Node, NewNode)
            continue
        }

        if entry.Incarnation > member.Incarnation {
            oldState := member.State
            member.Incarnation = entry.Incarnation
            member.State = st
            member.HeartbeatCount = entry.HeartbeatCount
            member.LastUpdated = time.Now()

            if oldState != member.State {
                node.addRecentUpdate(entry.Node, StateChange)
				switch st {
				case Suspect:
					node.logf("SUSPECT %s (remote)", entry.Node)
				case Dead:
					node.logf("FAIL %s (remote)", entry.Node) 
				}
            }

			switch st {
            case Alive:
                member.FailAt = time.Now().Add(node.Membership.T_fail)
                member.CleanupAt = time.Time{}
            case Suspect:
                member.FailAt = time.Now().Add(node.Membership.T_suspect)
                member.CleanupAt = time.Time{}
            case Dead:
                member.FailAt = time.Time{}
                member.CleanupAt = time.Now().Add(node.Membership.T_cleanup)
            }
            continue
        }

        if entry.Incarnation == member.Incarnation {
            oldState := member.State
            if st > member.State {
                member.State = st
                switch st {
                case Suspect:
                    member.FailAt = time.Now().Add(node.Membership.T_suspect)
                    member.CleanupAt = time.Time{}
                case Dead:
                    member.FailAt = time.Time{}
                    member.CleanupAt = time.Now().Add(node.Membership.T_cleanup)
                }
                if oldState != member.State {
                    node.addRecentUpdate(entry.Node, StateChange)
					switch st {
					case Suspect:
						node.logf("SUSPECT %s (remote)", entry.Node)
					case Dead:
						node.logf("FAIL %s (remote)", entry.Node)    
					}
                }
            }
            if entry.HeartbeatCount > member.HeartbeatCount {
                member.HeartbeatCount = entry.HeartbeatCount
                member.LastUpdated = time.Now()
                if member.State == Alive {
                    member.FailAt = time.Now().Add(node.Membership.T_fail)
                }
            }
        }
    }
}


func (node *Node) Join() {
    if node.Introducer == "" || node.Introducer == node.SelfId {
        fmt.Println("I am the introducer (or no introducer set); nothing to join.")
        return
    }
    req := Message{Kind: MsgJoinReq, From: node.SelfId, SentAt: time.Now(), Mode: node.Mode}
    node.sendMessage(node.Introducer, req)

    if node.joinCh != nil {
        select {
        case <-node.joinCh:
            fmt.Println("Joined (snapshot applied).")
        case <-time.After(4 * time.Second):
            fmt.Println("Join timed out (no snapshot received).")
        }
    }
}

func (node *Node) Leave() {
    node.Membership.Mutex.Lock()
    if self, ok := node.Membership.Records[node.SelfId]; ok {
        self.State = Dead
        self.FailAt = time.Time{}
        self.CleanupAt = time.Now().Add(node.Membership.T_cleanup)
        node.addRecentUpdate(node.SelfId, StateChange)
    }
    peers := append([]string(nil), node.Peers...)
    node.Membership.Mutex.Unlock()

    msg := Message{Kind: MsgLeave, From: node.SelfId, SentAt: time.Now()}
    for _, p := range peers {
        node.sendMessage(p, msg)
    }
    os.Exit(0)
}

func (node *Node) handleJoinReq(joiner string) {
    node.Membership.Mutex.Lock()
    if _, exists := node.Membership.Records[joiner]; !exists {
        node.Membership.Records[joiner] = &MemberRecord{
            NodeID:      joiner,
            State:       Alive,
            LastUpdated: time.Now(),
            FailAt:      time.Now().Add(node.Membership.T_fail),
        }
        node.Peers = append(node.Peers, joiner)
        node.addRecentUpdate(joiner, NewNode)
		node.logf("JOIN %s", joiner)
    }

    snap := make([]SnapshotEntry, 0, len(node.Membership.Records))
    for _, m := range node.Membership.Records {
        snap = append(snap, SnapshotEntry{
            NodeID:         m.NodeID,
            HeartbeatCount: m.HeartbeatCount,
            Incarnation:    m.Incarnation,
            State:          m.State,
            LastUpdated:    m.LastUpdated,
            FailAt:         m.FailAt,
            CleanupAt:      m.CleanupAt,
        })
    }
    node.Membership.Mutex.Unlock()

    resp := Message{Kind: MsgSnapshot, From: node.SelfId, SentAt: time.Now(), Snapshot: snap}
    node.sendMessage(joiner, resp)
}

func (node *Node) applySnapshot(ss []SnapshotEntry) {
    node.Membership.Mutex.Lock()
    defer node.Membership.Mutex.Unlock()

    now := time.Now()
    for _, e := range ss {
        if e.State == Dead { continue } 

        m, ok := node.Membership.Records[e.NodeID]
        if !ok {
            m = &MemberRecord{NodeID: e.NodeID}
            node.Membership.Records[e.NodeID] = m
            if e.NodeID != node.SelfId {
                node.Peers = append(node.Peers, e.NodeID)
            }
            node.logf("JOIN %s (via snapshot)", e.NodeID)
        }
        m.HeartbeatCount = e.HeartbeatCount
        m.Incarnation    = e.Incarnation
        m.State          = e.State
        m.LastUpdated    = now
		
        switch e.State {
        case Alive:
            m.FailAt    = now.Add(node.Membership.T_fail)
            m.CleanupAt = time.Time{}
        case Suspect:
            m.FailAt    = now.Add(node.Membership.T_suspect)
            m.CleanupAt = time.Time{}
        }
    }
}


func (node *Node) handleHeartbeatMsg(m Message) {
    node.processPiggyback(m.Piggyback)

    node.Membership.Mutex.Lock()
    member, exists := node.Membership.Records[m.From]
    if exists {
        if member.State == Alive || member.State == Suspect {
            if member.State == Suspect {
                node.addRecentUpdate(m.From, Refute)
				node.logf("REFUTE %s (alive again)", m.From)
            }
            member.State = Alive
            member.LastUpdated = time.Now()
            member.FailAt = time.Now().Add(node.Membership.T_fail)
            member.CleanupAt = time.Time{}
        }
    } else {
        node.Membership.Records[m.From] = &MemberRecord{
            NodeID:         m.From,
            HeartbeatCount: 1,
            LastUpdated:    time.Now(),
            FailAt:         time.Now().Add(node.Membership.T_fail),
            State:          Alive,
            Incarnation:    0,
        }
        node.Peers = append(node.Peers, m.From)
        node.addRecentUpdate(m.From, NewNode)
		node.logf("JOIN %s (via heartbeat)", m.From)
    }
    node.Membership.Mutex.Unlock()

    if node.Mode == PingAck && m.IsPing {
        pig := node.selectPiggybackEntries(10)
        ack := Message{
            Kind:      MsgHeartbeat,
            From:      node.SelfId,
            SentAt:    time.Now(),
            Mode:      PingAck,
            IsPing:    false,
            Piggyback: pig,
        }
        node.sendMessage(m.From, ack)
    }
}


func (node *Node) handleLeave(leaver string) {
    node.Membership.Mutex.Lock()
    if m, ok := node.Membership.Records[leaver]; ok && m.State != Dead {
        m.State = Dead
        m.FailAt = time.Time{}
        m.CleanupAt = time.Now().Add(node.Membership.T_cleanup)
        node.addRecentUpdate(leaver, StateChange)
    }
    node.Membership.Mutex.Unlock()
	node.logf("LEAVE %s", leaver)
}

func (node *Node) receiveLoop() {
    buf := make([]byte, 8192)
    for {
        n, _, err := node.Conn.ReadFromUDP(buf)
        if err != nil {
            log.Printf("Error reading UDP: %v", err)
            continue
        }
        atomic.AddUint64(&node.bytesRx, uint64(n))

        if node.DropRate > 0 && rand.Float64() < node.DropRate {
            continue
        }

        var m Message
        if err := json.Unmarshal(buf[:n], &m); err != nil {
            log.Printf("Failed to parse message: %v", err)
            continue
        }

        switch m.Kind {
        case MsgHeartbeat:
            node.handleHeartbeatMsg(m)
        case MsgJoinReq:
            node.handleJoinReq(m.From)
        case MsgSnapshot:
            node.applySnapshot(m.Snapshot)
            if node.joinCh != nil {
                node.joinOnce.Do(func() { close(node.joinCh) })
            }
        case MsgLeave:
            node.handleLeave(m.From)
        default:
			log.Printf("Unknown message kind: %v", m.Kind)}
    }
}


func (node *Node) senderLoop() {
	//send heartbeats every 500ms
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for {
		select{
		case <-ticker.C:
			node.sendHeartbeats()
		}
	}
}

func (node *Node) failureDetectorLoop() {
	//check for failures every 250ms
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()

	for {
		select{
		case <-ticker.C:
			node.checkFailures()
		}
	}
}

func (node *Node) sendHeartbeats() {

	//increment self heartbeat count and update last updated time under lock
	node.Membership.Mutex.Lock()
    self := node.Membership.Records[node.SelfId]
    self.HeartbeatCount++
    self.LastUpdated = time.Now()
    self.FailAt = time.Now().Add(node.Membership.T_fail)
    node.Membership.Mutex.Unlock()

	//select piggyback entries and create heartbeat
    piggyback := node.selectPiggybackEntries(10)
    heartbeat := Heartbeat{
        From:      node.SelfId,
        SentAt:    time.Now(),
        Mode:      node.Mode,
        Piggyback: piggyback,
    }

	//based on mode send heartbeats
    if node.Mode == Gossip {
        peers := randomizeMembers(node.Membership, node.SelfId)
        count := 0
        for _, peer := range peers {
            if count >= 3 { break }
            node.sendHeartbeat(heartbeat, peer.NodeID)
            count++
        }
    } else {
        heartbeat.IsPing = true
        peers := randomizeMembers(node.Membership, node.SelfId)
        if len(peers) > 0 {
            target := peers[0]
            node.sendHeartbeat(heartbeat, target.NodeID)
        }
    }
}

//check for failures and update states accordingly
func (node *Node) checkFailures() {
    node.Membership.Mutex.Lock()
    defer node.Membership.Mutex.Unlock()

    now := time.Now()
    failed := []string{}

    for _, m := range node.Membership.Records {
        if m.NodeID == node.SelfId { continue }

        if node.SuspicionEnabled {
            if m.State == Alive && now.After(m.FailAt) {
                m.State = Suspect
                m.FailAt = time.Now().Add(node.Membership.T_suspect)
                node.addRecentUpdate(m.NodeID, StateChange)
				node.logf("SUSPECT %s (local)", m.NodeID)
                continue
            }
            if m.State == Suspect && now.After(m.FailAt) {
                m.State = Dead
                m.FailAt = time.Time{}
                m.CleanupAt = time.Now().Add(node.Membership.T_cleanup)
                node.addRecentUpdate(m.NodeID, StateChange)
				node.logf("FAIL %s (local)", m.NodeID)
                continue
            }
        } else { //nosuspect: Alive/Suspect -> Dead directly when FailAt passes
            if (m.State == Alive || m.State == Suspect) && now.After(m.FailAt) {
                m.State = Dead
                m.FailAt = time.Time{}
                m.CleanupAt = time.Now().Add(node.Membership.T_cleanup)
                node.addRecentUpdate(m.NodeID, StateChange)
				node.logf("FAIL %s (local, nosuspect)", m.NodeID)
                continue
            }
        }

		if m.State == Dead && !m.CleanupAt.IsZero() && now.After(m.CleanupAt) {
			failed = append(failed, m.NodeID)
			node.addRecentUpdate(m.NodeID, RemoveNode)
			node.logf("REMOVE %s", m.NodeID) 
		}
    }

    for _, id := range failed {
		
        delete(node.Membership.Records, id)
        for i, p := range node.Peers {
            if p == id {
                node.Peers = append(node.Peers[:i], node.Peers[i+1:]...)
                break
            }
        }
    }
}

//CLI commands
func (node *Node) cmdListMem() {
    node.Membership.Mutex.RLock()
    defer node.Membership.Mutex.RUnlock()
    fmt.Printf("Members (%d):\n", len(node.Membership.Records))
    for _, m := range node.Membership.Records {
        fmt.Printf("%s  state=%v hb=%d inc=%d last=%s\n",
            m.NodeID, m.State, m.HeartbeatCount, m.Incarnation, m.LastUpdated.Format(time.RFC3339))
    }
}

func (node *Node) cmdDisplaySuspects() {
    node.Membership.Mutex.RLock(); defer node.Membership.Mutex.RUnlock()
    for _, m := range node.Membership.Records {
        if m.State == Suspect {
            fmt.Println(m.NodeID)
        }
    }
}

const (
    colorReset = "\x1b[0m"
    colorCyan  = "\x1b[36m"
)

func (node *Node) logf(format string, args ...interface{}) {
    mode := "ping"
    if node.Mode == Gossip { mode = "gossip" }
    susp := "nosuspect"
    if node.SuspicionEnabled { susp = "suspect" }
    prefix := fmt.Sprintf("[%s %s %s]", node.SelfId, mode, susp)
    fmt.Printf("%s%s %s%s\n", colorCyan, prefix, fmt.Sprintf(format, args...), colorReset)
}

func (node *Node) cmdSwitch(proto, susp string) {
    switch strings.ToLower(proto) {
    case "gossip": node.Mode = Gossip
    case "ping":   node.Mode = PingAck
    default: fmt.Println("usage: switch gossip|ping suspect|nosuspect"); return
    }
    switch strings.ToLower(susp) {
    case "suspect":   node.SuspicionEnabled = true
    case "nosuspect": node.SuspicionEnabled = false
    default: fmt.Println("usage: switch gossip|ping suspect|nosuspect"); return
    }
    fmt.Println("ok")
}
// findRingIdByAddr translates a "127.0.0.1:8001" address to a RingId
func (n *HyDFSNode) findRingIdByAddr(addr string) (RingId, bool) {
	n.Membership.mu.RLock()
	defer n.Membership.mu.RUnlock()
	// We hash the addr to get the ID, as that's our key
	rid := HashToRing(addr)
	if _, ok := n.Membership.Nodes[rid]; ok {
		return rid, true
	}
	// Fallback: iterate just in case of hash collision or mismatch (unlikely)
	for id, member := range n.Membership.Nodes {
		if member.Addr == addr {
			return id, true
		}
	}
	return 0, false
}

// cmdGetFromReplica implements the `getfromreplica` command [cite: 68]
func (n *HyDFSNode) cmdGetFromReplica(vmAddr, hdfsFile, localFile string) {
	fmt.Printf("--- Get From Replica: %s ---\n", vmAddr)
	rid, ok := n.findRingIdByAddr(vmAddr)
	if !ok {
		fmt.Printf("Error: Could not find node with address %s in membership list.\n", vmAddr)
		return
	}
	
	fileID := HashToRing(hdfsFile)
	req := &MergeRequest{FileName: hdfsFile, FileId: fileID, RequestId: "getfromreplica"}

	// Fetch from the specific replica
	dto, err := n.sendFetchUpdatesRPC(rid, req)
	if err != nil {
		fmt.Printf("Error fetching from replica %d (%s): %v\n", rid, vmAddr, err)
		return
	}
	
	file_content := ReconstructFile(dto.Updates)
	err = os.WriteFile(localFile, file_content, 0644)
	if err != nil {
		fmt.Printf("Error writing to local file %s: %v\n", localFile, err)
		return
	}
	
	fmt.Printf("SUCCESS: Fetched %d bytes (%d updates) from %s and saved to %s.\n", len(file_content), len(dto.Updates), vmAddr, localFile)
}
// cmdMultiAppend implements the customizable multiappend command 
func (n *HyDFSNode) cmdMultiAppend(args []string) {
	if len(args) < 3 || len(args)%2 == 0 {
		fmt.Println("Usage: multiappend <HyDFSfilename> <VM1_addr> <localfile1> [<VM2_addr> <localfile2> ...]")
		fmt.Println("Example: multiappend my_file.txt 172.22.95.165:8001 file_a.txt 172.22.154.236:8002 file_b.txt")
		return
	}

	hdfsFile := args[0]
	pairs := args[1:]

	fmt.Printf("--- Running Multi-Append on %s ---\n", hdfsFile)
	var wg sync.WaitGroup

	// Loop over the (VM_addr, localfile) pairs
	for i := 0; i < len(pairs); i += 2 {
		vmAddr := pairs[i]
		localFile := pairs[i+1]

		// Find the RingId for the given VM address
		rid, ok := n.findRingIdByAddr(vmAddr)
		if !ok {
			fmt.Printf("Error: Could not find node with address %s in membership list. Skipping.\n", vmAddr)
			continue
		}
		
		wg.Add(1)
		go func(nodeId RingId, nodeAddr, local string, clientIdx int) {
			defer wg.Done()
			
			// Read the local file content
			data, err := os.ReadFile(local)
			if err != nil {
				fmt.Printf("Error reading local file %s: %v. Skipping append from %s.\n", local, err, nodeAddr)
				return
			}

			// Each VM acts as its own client
			clientId := fmt.Sprintf("client-%s", nodeAddr)
			req := &TriggerAppendRequest{
				HyDFSFileName: hdfsFile,
				LocalData:     data,
				ClientId:      clientId,
				ClientSeqNum:  time.Now().UnixNano(), // Use a unique seq num for this test
				RequestId:     fmt.Sprintf("req-ma-%d", clientIdx),
			}

			fmt.Printf("Telling %s (Node %d) to append %s...\n", nodeAddr, nodeId, local)
			resp := n.sendTriggerAppendRPC(nodeId, req)
			if !resp.Success {
				fmt.Printf("Append from %s FAILED: %s\n", nodeAddr, resp.Error)
			} else {
				fmt.Printf("Append from %s SUCCEEDED.\n", nodeAddr)
			}
		}(rid, vmAddr, localFile, i/2)
	}

	wg.Wait()
	fmt.Println("Concurrent appends finished. Run 'test5_merge_check' to verify.")
}

func (node *Node) cliLoop() {
    in := bufio.NewScanner(os.Stdin)
    for {
        if !in.Scan() { return }
        fields := strings.Fields(in.Text())
        if len(fields) == 0 { continue }
        switch fields[0] {
        case "list_mem":
            node.cmdListMem()
        case "list_self":
            fmt.Println(node.SelfId)
        case "join":
            node.Join()
        case "leave":
            node.Leave()
        case "display_suspects":
            node.cmdDisplaySuspects()
        case "switch":
            if len(fields) != 3 { fmt.Println("usage: switch gossip|ping suspect|nosuspect"); continue }
            node.cmdSwitch(fields[1], fields[2])
        case "display_protocol":
            s := "nosuspect"; if node.SuspicionEnabled { s = "suspect" }
            m := "gossip"; if node.Mode == PingAck { m = "ping" }
            fmt.Printf("<%s,%s>\n", m, s)
        case "set_drop":
            if len(fields) != 2 { fmt.Println("usage: set_drop 0.0..1.0"); continue }
            v, err := strconv.ParseFloat(fields[1], 64)
            if err != nil || v < 0 || v > 1 { fmt.Println("bad value"); continue }
            node.DropRate = v
            fmt.Printf("drop=%.2f\n", v)
        default:
            fmt.Println("unknown cmd")
        }
    }
}

// func main() {
// 	rand.Seed(time.Now().UnixNano())
//     ip := flag.String("ip", "127.0.0.1", "bind IP")
//     port := flag.String("port", "8000", "bind port")
//     ver := flag.String("version", fmt.Sprintf("%d", time.Now().Unix()), "node version")
//     nodesFile := flag.String("nodes", "nodes.csv", "file with ip,port,version per line")
//     modeFlag := flag.String("mode", "ping", "ping|gossip")
//     suspectFlag := flag.Bool("suspect", false, "start with suspicion enabled")
//     introducerFlag := flag.String("introducer", "", "override introducer NodeID (ip-port-version); empty means I am introducer")
//     tFail := flag.Duration("tfail", 2500*time.Millisecond, "T_fail")
//     tSus := flag.Duration("tsus", 1500*time.Millisecond, "T_suspect")
//     tClean := flag.Duration("tclean", 1500*time.Millisecond, "T_cleanup")
//     hb := flag.Duration("hb", 500*time.Millisecond, "heartbeat period")
//     flag.Parse()

//     mode := PingAck
//     if strings.ToLower(*modeFlag) == "gossip" { mode = Gossip }

//     _, node := initializeMembership(*nodesFile, *ip, *port, *ver, *tFail, *tClean, *tSus, mode)
//     node.SuspicionEnabled = *suspectFlag
//     if *introducerFlag != "" {
//         node.Introducer = *introducerFlag
//     }

// 	//main loops
//     go node.receiveLoop()
//     go func() {
//         ticker := time.NewTicker(*hb)
//         defer ticker.Stop()
//         for range ticker.C { node.sendHeartbeats() }
//     }()
//     go func() {
//         ticker := time.NewTicker(250 * time.Millisecond)
//         defer ticker.Stop()
//         for range ticker.C { node.checkFailures() }
//     }()

//     fmt.Printf("Node %s up. Protocol <%s,%s>. Introducer=%q. Type commands...\n",
//         node.SelfId,
//         map[Mode]string{Gossip: "gossip", PingAck: "ping"}[node.Mode],
//         map[bool]string{true: "suspect", false: "nosuspect"}[node.SuspicionEnabled],
//         node.Introducer)

//     node.cliLoop()
// }// ============================================================================
// MP4: RAINSTORM STREAM PROCESSING (FIXED VERSION)
// ============================================================================
// 
// Add this code to your existing MP3/MP2 file (after all the HyDFS and FD code).
// 
// Spec-compliant CLI:
//   rainstorm <Nstages> <Ntasks_per_stage> <op1_exe> <op1_args> ... <opN_exe> <opN_args>
//             <hydfs_src_directory> <hydfs_dest_filename> <exactly_once>
//             <autoscale_enabled> <INPUT_RATE> <LW> <HW>
//
// Example (2 stages):
//   rainstorm 2 3 ./grep CS425 ./transform "CS425 GREAT" input_dir output.txt true false 10.0 5.0 20.0
//
// ============================================================================

// NOTE: Add this import to your existing imports if not present:
//   "hash/fnv"

// ============================================================================
// RAINSTORM CONFIGURATION
// ============================================================================

type RSConfig struct {
	NumStages        int
	TasksPerStage    int
	Operators        []RSOperator
	HyDFSSrcDir      string   // Source DIRECTORY in HyDFS
	HyDFSDestFile    string
	ExactlyOnce      bool
	AutoscaleEnabled bool
	InputRate        float64
	LowWatermark     float64
	HighWatermark    float64
}

type RSOperator struct {
	Executable string
	Args       string
	IsStateful bool // True for AggregateByKey operators
}

// ============================================================================
// RAINSTORM MESSAGE TYPES
// ============================================================================

const (
	RSMsgAssignTask    = "RS_ASSIGN_TASK"
	RSMsgTuple         = "RS_TUPLE"
	RSMsgACK           = "RS_ACK"
	RSMsgHeartbeat     = "RS_HEARTBEAT"
	RSMsgStopTask      = "RS_STOP_TASK"
	RSMsgRateReport    = "RS_RATE_REPORT"
	RSMsgTaskReady     = "RS_TASK_READY"
	RSMsgWorkerJoin    = "RS_WORKER_JOIN"
	RSMsgUpdateRouting = "RS_UPDATE_ROUTING"
	RSMsgJobDone       = "RS_JOB_DONE"
)

type RSMessage struct {
	Type      string                 `json:"type"`
	From      string                 `json:"from"`
	Timestamp int64                  `json:"timestamp"`
	Data      map[string]interface{} `json:"data"`
}

// ============================================================================
// TASK IDENTITY
// ============================================================================

type RSTaskID struct {
	Stage   int `json:"stage"`
	TaskNum int `json:"task_num"`
}

func (t RSTaskID) String() string {
	return fmt.Sprintf("S%d_T%d", t.Stage, t.TaskNum)
}

func (t RSTaskID) LogFileName() string {
	return fmt.Sprintf("rs_log_%s.json", t.String())
}

// ============================================================================
// TUPLE
// ============================================================================

type RSTuple struct {
	ID    string `json:"id"`
	Key   string `json:"key"`
	Value string `json:"value"`
}

// ============================================================================
// EXACTLY-ONCE TRACKER (FIXED PERSISTENCE)
// ============================================================================

type RSTrackerState struct {
	ProcessedIDs  map[string]int64           `json:"processed"`
	PendingACKs   map[string]*RSPendingTuple `json:"pending"`
	OutputSeq     int64                      `json:"output_seq"`
	Version       int64                      `json:"version"`
	AggState      map[string]int64           `json:"agg_state"`
	OutputWritten map[string]bool            `json:"output_written"` // NEW
}

type RSPendingTuple struct {
	TupleID    string `json:"tuple_id"`
	Key        string `json:"key"`
	Value      string `json:"value"`
	DestStage  int    `json:"dest_stage"`
	DestTask   int    `json:"dest_task"`
	DestWorker string `json:"dest_worker"`
	SentAt     int64  `json:"sent_at"`
	Retries    int    `json:"retries"`
}
type RSAckRequest struct {
	TupleID  string
	SrcStage int
	SrcTask  int
}
type RSTracker struct {
	taskID    RSTaskID
	state     RSTrackerState
	hydfsNode *HyDFSNode
	mu        sync.RWMutex
	dirty     bool
	pendingConfirms []RSAckRequest

}

func NewRSTracker(taskID RSTaskID, hydfs *HyDFSNode) *RSTracker {
	t := &RSTracker{
		taskID:    taskID,
		hydfsNode: hydfs,
		state: RSTrackerState{
			ProcessedIDs:  make(map[string]int64),
			PendingACKs:   make(map[string]*RSPendingTuple),
			AggState:      make(map[string]int64),
			OutputWritten: make(map[string]bool),
			OutputSeq:     0,
			Version:       0,
		},
	}
	t.loadState()
	return t
}



func (t *RSTracker) IsDuplicate(tupleID string) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	_, exists := t.state.ProcessedIDs[tupleID]
	return exists
}

func (t *RSTracker) MarkProcessed(tupleID string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.state.ProcessedIDs[tupleID] = time.Now().UnixNano()
	t.dirty = true
}

func (t *RSTracker) AddPending(tupleID, key, value string, destStage, destTask int, destWorker string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.state.PendingACKs[tupleID] = &RSPendingTuple{
		TupleID:    tupleID,
		Key:        key,
		Value:      value,
		DestStage:  destStage,
		DestTask:   destTask,
		DestWorker: destWorker,
		SentAt:     time.Now().UnixNano(),
		Retries:    0,
	}
	t.dirty = true
}

func (t *RSTracker) MarkACKed(tupleID string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.state.PendingACKs, tupleID)
	t.dirty = true
}

func (t *RSTracker) QueueACK(tupleID string, srcStage, srcTask int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.pendingConfirms = append(t.pendingConfirms, RSAckRequest{
		TupleID:  tupleID,
		SrcStage: srcStage,
		SrcTask:  srcTask,
	})
}

func (t *RSTracker) NextOutputSeq() int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.state.OutputSeq++
	t.dirty = true
	return t.state.OutputSeq
}

func (t *RSTracker) GetPendingForRetry(timeoutNs int64) []*RSPendingTuple {
	t.mu.Lock()
	defer t.mu.Unlock()
	
	var result []*RSPendingTuple
	now := time.Now().UnixNano()
	
	for _, p := range t.state.PendingACKs {
		if now-p.SentAt > timeoutNs {
			p.Retries++
			p.SentAt = now
			cp := *p
			result = append(result, &cp)
		}
	}
	return result
}
func (t *RSTracker) saveState() error {
	t.mu.Lock()
	pendingVersion := t.state.Version + 1
	stateCopy := t.state
	stateCopy.Version = pendingVersion
	data, err := json.Marshal(stateCopy)
	t.mu.Unlock()
	
	if err != nil {
		return err
	}
	
	tmpFile := fmt.Sprintf("rs_tracker_%s_%d.json", t.taskID.String(), pendingVersion)
	if err := os.WriteFile(tmpFile, data, 0644); err != nil {
		return err
	}
	defer os.Remove(tmpFile)
	
	logFile := fmt.Sprintf("rs_log_%s_v%d.json", t.taskID.String(), pendingVersion)
	err = t.hydfsNode.Create(tmpFile, logFile)
	if err != nil {
		logFile = fmt.Sprintf("rs_log_%s_v%d_%d.json", t.taskID.String(), pendingVersion, time.Now().UnixNano())
		err = t.hydfsNode.Create(tmpFile, logFile)
		if err != nil {
			return err
		}
	}
	
	// SUCCESS - now commit version
	t.mu.Lock()
	t.state.Version = pendingVersion
	t.dirty = false
	t.mu.Unlock()
	
	log.Printf("[RSTracker %s] Saved v%d", t.taskID, pendingVersion)
	return nil
}



func (t *RSTracker) loadState() error {
	// Try to find the latest versioned snapshot
	var latestVersion int64
	consecutiveMisses := 0
	var latestData []byte
	for v := int64(1); v <= 1000; v++ {
		logFile := fmt.Sprintf("rs_log_%s_v%d.json", t.taskID.String(), v)
		tmpFile := fmt.Sprintf("rs_load_%s_v%d_%d.json", t.taskID.String(), v, time.Now().UnixNano())
		
		err := t.hydfsNode.Get(logFile, tmpFile, "tracker", "load")
		if err != nil {
			os.Remove(tmpFile)
			consecutiveMisses++
			if consecutiveMisses > 500 {
				break // Stop after 50 consecutive missing files
			}
			continue // Don't break - keep scanning for gaps
		}
		consecutiveMisses = 0 // Reset on success
		
		data, err := os.ReadFile(tmpFile)
		os.Remove(tmpFile)
		if err != nil {
			continue
		}
		
		// Validate JSON before accepting - prevents corrupt file from resetting state
		var probe RSTrackerState
		if json.Unmarshal(data, &probe) == nil {
			if probe.Version > latestVersion {
				latestData = data
				latestVersion = probe.Version
			}
		}
	}

	if latestData != nil {
        if err := json.Unmarshal(latestData, &t.state); err != nil {
            // This shouldn't happen due to validation above, but be safe:
            fmt.Printf("[RSTracker] Critical error unmarshaling: %v\n", err)
            t.state = RSTrackerState{
                ProcessedIDs: make(map[string]int64),
                PendingACKs:  make(map[string]*RSPendingTuple),
                AggState:     make(map[string]int64),
            }
        } else {
            // Ensure maps are initialized (prevent nil pointer panic)
            if t.state.ProcessedIDs == nil { t.state.ProcessedIDs = make(map[string]int64) }
            if t.state.PendingACKs == nil { t.state.PendingACKs = make(map[string]*RSPendingTuple) }
            if t.state.AggState == nil { t.state.AggState = make(map[string]int64) }
			if t.state.OutputWritten == nil { t.state.OutputWritten = make(map[string]bool) }
            fmt.Printf("[RSTracker] Successfully restored state v%d\n", t.state.Version)
        }
    } else {
        // No valid state found, start fresh
        fmt.Println("[RSTracker] No valid state found, starting fresh.")
        t.state = RSTrackerState{
            ProcessedIDs: make(map[string]int64),
            PendingACKs:  make(map[string]*RSPendingTuple),
            AggState:     make(map[string]int64),
            Version:      0,
            OutputSeq:    0,
        }
    }

    return nil
}

func (t *RSTracker) PersistIfDirty() []RSAckRequest {
	t.mu.RLock()
	dirty := t.dirty
	t.mu.RUnlock()
	
	if dirty {
		if err := t.saveState(); err != nil {
			log.Printf("[RSTracker %s] Failed to persist: %v", t.taskID, err)
			return nil
		}
		
		// Save succeeded - return and clear pending ACKs
		t.mu.Lock()
		acksToSend := t.pendingConfirms
		t.pendingConfirms = nil
		t.mu.Unlock()
		
		return acksToSend
	}
	return nil
}

// ============================================================================
// TASK (WITH LONG-LIVED OPERATOR SUPPORT)
// ============================================================================

type RSTask struct {
	ID            RSTaskID
	OpExe         string
	OpArgs        string
	ExactlyOnce   bool
	IsFinalStage  bool
	IsStateful    bool // For aggregate operators
	NumStages     int
	HyDFSDestFile string

	NextStageStateful     bool
	NextStagePartitionCol int
	
	Tracker       *RSTracker
	HyDFSNode     *HyDFSNode
	
	NextWorkers   map[int]string
	
	// Long-lived operator process (for stateful operators)
	opCmd         *exec.Cmd
	opStdin       io.WriteCloser
	opStdout      *bufio.Scanner
	opMu          sync.Mutex
	
	// In-memory aggregation state (alternative to long-lived process)
	aggState      map[string]int64
	aggMu         sync.Mutex
	
	// Metrics
	tupleCount    int64
	lastRateTime  time.Time
	lastRateCount int64

	Logger    *RSLogger
    startTime time.Time

	
	mu sync.RWMutex
}

func NewRSTask(id RSTaskID, opExe, opArgs string, exactlyOnce bool, isStateful bool, hydfs *HyDFSNode) *RSTask {
	logFilename := fmt.Sprintf("rs_logs/task_%s.log", id.String())
    logger, _ := NewRSLogger(logFilename)

	t := &RSTask{
		ID:           id,
		OpExe:        opExe,
		OpArgs:       opArgs,
		ExactlyOnce:  exactlyOnce,
		IsStateful:   isStateful,
		HyDFSNode:    hydfs,
		NextWorkers:  make(map[int]string),
		Logger:       logger,              // ADD
        startTime:    time.Now(),          // ADD
		aggState:     make(map[string]int64),
		lastRateTime: time.Now(),
	}
	
	if logger != nil {
        logger.Log("TASK_START: %s op=%s args=%s exactly_once=%v", id, opExe, opArgs, exactlyOnce)
    }

	if exactlyOnce {
		t.Tracker = NewRSTracker(id, hydfs)
	}
	
	// Start long-lived operator if stateful
	if isStateful && opExe != "" && opExe != "passthrough" && opExe != "builtin:count" {
		t.startLongLivedOperator()
	}
	
	return t
}

func (t *RSTask) startLongLivedOperator() error {
	t.opMu.Lock()
	defer t.opMu.Unlock()
	
	var args []string
	if t.OpArgs != "" {
		args = strings.Fields(t.OpArgs)
	}
	
	t.opCmd = exec.Command(t.OpExe, args...)
	
	stdin, err := t.opCmd.StdinPipe()
	if err != nil {
		return err
	}
	t.opStdin = stdin
	
	stdout, err := t.opCmd.StdoutPipe()
	if err != nil {
		return err
	}
	t.opStdout = bufio.NewScanner(stdout)
	
	if err := t.opCmd.Start(); err != nil {
		return err
	}
	
	log.Printf("[RSTask %s] Started long-lived operator: %s %s", t.ID, t.OpExe, t.OpArgs)
	return nil
}

func (t *RSTask) stopLongLivedOperator() {
	t.opMu.Lock()
	defer t.opMu.Unlock()
	
	if t.opStdin != nil {
		t.opStdin.Close()
	}
	if t.opCmd != nil && t.opCmd.Process != nil {
		t.opCmd.Process.Kill()
		t.opCmd.Wait()
	}
}

func (t *RSTask) ProcessTuple(tupleID, key, value string) ([]RSTuple, error) {
	// Check duplicate
	if t.ExactlyOnce && t.Tracker != nil && t.Tracker.IsDuplicate(tupleID) {
		if t.Logger != nil {
			t.Logger.Log("DUPLICATE_REJECTED: tuple_id=%s key=%s", tupleID, key)
		}

		log.Printf("[RSTask %s] Duplicate tuple %s, skipping", t.ID, tupleID)
		return nil, nil
	}
	
	// Run operator
	var results []RSTuple
	var err error
	
	if t.OpExe == "builtin:count" {
		// Built-in count aggregator
		results = t.builtinCount(key, value)
	} else if t.IsStateful && t.opCmd != nil {
		// Long-lived operator
		results, err = t.runLongLivedOperator(key, value)
	} else {
		// Stateless operator (spawn per tuple)
		results, err = t.runOperator(key, value)
	}
	
	if err != nil {
		return nil, err
	}
	
	// Mark processed
	if t.ExactlyOnce && t.Tracker != nil {
		t.Tracker.MarkProcessed(tupleID)
	}
	
	atomic.AddInt64(&t.tupleCount, 1)

	if t.IsFinalStage && t.Logger != nil && len(results) > 0 {
        t.Logger.Log("OUTPUT_TUPLE: key=%s value=%s", results[0].Key, results[0].Value)
    }

	
	return results, nil
}

// Built-in count aggregator
// Built-in count aggregator
func (t *RSTask) builtinCount(key, value string) []RSTuple {
	groupKey := value
	
	// Use tracker's persisted state when exactly-once is enabled
	if t.ExactlyOnce && t.Tracker != nil {
		t.Tracker.mu.Lock()
		defer t.Tracker.mu.Unlock()
		t.Tracker.state.AggState[groupKey]++
		t.Tracker.dirty = true
		return []RSTuple{{Key: groupKey, Value: fmt.Sprintf("%d", t.Tracker.state.AggState[groupKey])}}
	}
	
	// Fallback for non-exactly-once mode
	t.aggMu.Lock()
	defer t.aggMu.Unlock()
	t.aggState[groupKey]++
	return []RSTuple{{Key: groupKey, Value: fmt.Sprintf("%d", t.aggState[groupKey])}}
}

// Long-lived operator (keeps process running across tuples)
func (t *RSTask) runLongLivedOperator(key, value string) ([]RSTuple, error) {
	t.opMu.Lock()
	defer t.opMu.Unlock()
	
	if t.opStdin == nil || t.opStdout == nil {
		return nil, fmt.Errorf("operator not running")
	}
	
	// Write input
	fmt.Fprintf(t.opStdin, "%s\t%s\n", key, value)
	
	// Read output (one line per input for now)
	var results []RSTuple
	if t.opStdout.Scan() {
		line := strings.TrimSpace(t.opStdout.Text())
		if line != "" {
			parts := strings.SplitN(line, "\t", 2)
			if len(parts) == 2 {
				results = append(results, RSTuple{Key: parts[0], Value: parts[1]})
			} else if len(parts) == 1 {
				results = append(results, RSTuple{Key: parts[0], Value: parts[0]})
			}
		}
	}
	
	return results, nil
}
func (t *RSTask) runOperator(key, value string) ([]RSTuple, error) {
    if t.OpExe == "" || t.OpExe == "passthrough" {
        return []RSTuple{{Key: key, Value: value}}, nil
    }
    
    if strings.HasPrefix(t.OpExe, "builtin:") {
        return t.runBuiltinOperator(key, value)
    }
    
    // Use long-lived operator if available
    t.opMu.Lock()
    if t.opCmd == nil {
        // Start the operator process once
        if err := t.startOperatorProcess(); err != nil {
            t.opMu.Unlock()
            return nil, err
        }
    }
    t.opMu.Unlock()
    
    // Send tuple to running process
    return t.sendToOperator(key, value)
}
func (t *RSTask) startOperatorProcess() error {
    var args []string
    if t.OpArgs != "" {
        args = strings.Fields(t.OpArgs)
    }
    
    opPath := t.OpExe
    if !strings.HasPrefix(opPath, "/") && !strings.HasPrefix(opPath, ".") {
        opPath = "./" + opPath
    }
    
    t.opCmd = exec.Command(opPath, args...)
    
    stdin, err := t.opCmd.StdinPipe()
    if err != nil {
        return err
    }
    t.opStdin = stdin
    
    stdout, err := t.opCmd.StdoutPipe()
    if err != nil {
        return err
    }
    t.opStdout = bufio.NewScanner(stdout)
    
    // Increase scanner buffer for long lines
    buf := make([]byte, 1024*1024)
    t.opStdout.Buffer(buf, len(buf))
    
    if err := t.opCmd.Start(); err != nil {
        return err
    }
    
    log.Printf("[RSTask %s] Started long-lived operator: %s %v", t.ID, opPath, args)
    
    // SEND INITIAL STATE FOR STATEFUL OPERATORS
    if t.ExactlyOnce && t.Tracker != nil && t.IsStateful {
        t.Tracker.mu.RLock()
        if len(t.Tracker.state.AggState) > 0 {
            stateJSON, _ := json.Marshal(t.Tracker.state.AggState)
            log.Printf("[RSTask %s] Sending initial state to operator: %d keys", t.ID, len(t.Tracker.state.AggState))
            fmt.Fprintf(t.opStdin, "__STATE__:%s\n", string(stateJSON))
            
            // Wait for ACK
            if t.opStdout.Scan() {
                ack := t.opStdout.Text()
                if ack == "__STATE_ACK__" {
                    log.Printf("[RSTask %s] Operator acknowledged state", t.ID)
                }
            }
        }
        t.Tracker.mu.RUnlock()
    }
    
    return nil
}
func (t *RSTask) sendToOperator(key, value string) ([]RSTuple, error) {
    t.opMu.Lock()
    defer t.opMu.Unlock()
    
    if t.opStdin == nil {
        return nil, fmt.Errorf("operator stdin not available")
    }
    
    // Write input
    _, err := fmt.Fprintf(t.opStdin, "%s\t%s\n", key, value)
    if err != nil {
        return nil, err
    }
    
    // Read output with timeout
    resultCh := make(chan string, 1)
    go func() {
        if t.opStdout.Scan() {
            resultCh <- t.opStdout.Text()
        } else {
            resultCh <- ""
        }
    }()
    
    select {
    case line := <-resultCh:
        if line == "" {
            return nil, nil // Filtered out
        }
        line = strings.TrimSpace(line)
        parts := strings.SplitN(line, "\t", 2)
        if len(parts) == 2 {
            // SYNC STATE BACK TO TRACKER for stateful operators
            if t.ExactlyOnce && t.Tracker != nil && t.IsStateful {
                if count, err := strconv.ParseInt(parts[1], 10, 64); err == nil {
                    t.Tracker.mu.Lock()
                    t.Tracker.state.AggState[parts[0]] = count
                    t.Tracker.dirty = true
                    t.Tracker.mu.Unlock()
                }
            }
            return []RSTuple{{Key: parts[0], Value: parts[1]}}, nil
        }
        return []RSTuple{{Key: line, Value: line}}, nil
        
    case <-time.After(5 * time.Second):
        return nil, fmt.Errorf("operator timeout")
    }
}

func (t *RSTask) runOperatorProcess(key, value string) ([]RSTuple, error) {
    var args []string
    if t.OpArgs != "" {
        args = strings.Fields(t.OpArgs)
    }
    
    opPath := t.OpExe
    if !strings.HasPrefix(opPath, "/") && !strings.HasPrefix(opPath, ".") {
        opPath = "./" + opPath
    }
    
    ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer cancel()
    
    cmd := exec.CommandContext(ctx, opPath, args...)
    cmd.Stdin = strings.NewReader(fmt.Sprintf("%s\t%s\n", key, value))
    
    output, err := cmd.Output()
    if err != nil {
        if ctx.Err() == context.DeadlineExceeded {
            return nil, fmt.Errorf("operator timeout")
        }
        // Filter returned no match (exit code 1 for grep)
        return nil, nil
    }
    
    var results []RSTuple
    for _, line := range strings.Split(string(output), "\n") {
        line = strings.TrimSpace(line)
        if line == "" {
            continue
        }
        parts := strings.SplitN(line, "\t", 2)
        if len(parts) == 2 {
            results = append(results, RSTuple{Key: parts[0], Value: parts[1]})
        } else {
            results = append(results, RSTuple{Key: line, Value: line})
        }
    }
    
    return results, nil
}

func (t *RSTask) runBuiltinOperator(key, value string) ([]RSTuple, error) {
    switch t.OpExe {
    case "builtin:count":
        return t.builtinCount(key, value), nil
        
    case "builtin:passthrough", "passthrough", "":
        return []RSTuple{{Key: key, Value: value}}, nil
        
    case "builtin:grep":
        // In-process grep - FAST
        if strings.Contains(value, t.OpArgs) {
            return []RSTuple{{Key: key, Value: value}}, nil
        }
        return nil, nil
        
    case "builtin:transform":
        // In-process transform - FAST
        parts := strings.SplitN(t.OpArgs, " ", 2)
        if len(parts) == 2 {
            newValue := strings.ReplaceAll(value, parts[0], parts[1])
            return []RSTuple{{Key: key, Value: newValue}}, nil
        }
        return []RSTuple{{Key: key, Value: value}}, nil
        
    case "builtin:filter":
        if strings.TrimSpace(value) != "" {
            return []RSTuple{{Key: key, Value: value}}, nil
        }
        return nil, nil
        
    default:
        log.Printf("[RSTask %s] Unknown builtin: %s, using passthrough", t.ID, t.OpExe)
        return []RSTuple{{Key: key, Value: value}}, nil
    }
}


func (t *RSTask) GetRate() float64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	
	now := time.Now()
	elapsed := now.Sub(t.lastRateTime).Seconds()
	if elapsed < 0.1 {
		return 0
	}
	
	count := atomic.LoadInt64(&t.tupleCount)
	rate := float64(count-t.lastRateCount) / elapsed
	
	t.lastRateTime = now
	t.lastRateCount = count
	
	return rate
}

func (t *RSTask) SetNextWorkers(workers map[int]string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.NextWorkers = workers
}

func (t *RSTask) GetNextWorkers() map[int]string {
	t.mu.RLock()
	defer t.mu.RUnlock()
	
	result := make(map[int]string)
	for k, v := range t.NextWorkers {
		result[k] = v
	}
	return result
}

// ============================================================================
// RAINSTORM WORKER (WITH RATE REPORTING)
// ============================================================================

type RSWorker struct {
	ID         string
	Addr       string
	RSPort     int
	LeaderAddr string
	
	Tasks      map[RSTaskID]*RSTask
	HyDFSNode  *HyDFSNode
	
	listener   net.Listener
	running    bool
	
	mu sync.RWMutex
}

func NewRSWorker(id, addr string, rsPort int, leaderAddr string, hydfs *HyDFSNode) *RSWorker {
	return &RSWorker{
		ID:         id,
		Addr:       addr,
		RSPort:     rsPort,
		LeaderAddr: leaderAddr,
		Tasks:      make(map[RSTaskID]*RSTask),
		HyDFSNode:  hydfs,
	}
}

func (w *RSWorker) Start() error {
	addr := fmt.Sprintf(":%d", w.RSPort)
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", addr, err)
	}
	w.listener = listener
	w.running = true
	
	log.Printf("[RSWorker %s] Started on port %d, leader: %s", w.ID, w.RSPort, w.LeaderAddr)
	
	go w.register()
	go w.heartbeatLoop()
	go w.ackRetryLoop()
	go w.persistLoop()
	go w.rateReportLoop() // ADDED: Rate reporting for autoscaling
	
	for w.running {
		conn, err := listener.Accept()
		if err != nil {
			if w.running {
				log.Printf("[RSWorker %s] Accept error: %v", w.ID, err)
			}
			continue
		}
		go w.handleConn(conn)
	}
	
	return nil
}

func (w *RSWorker) Stop() {
	w.running = false
	if w.listener != nil {
		w.listener.Close()
	}
	
	w.mu.RLock()
	for _, task := range w.Tasks {
		if task.Tracker != nil {
			task.Tracker.saveState()
		}
		task.stopLongLivedOperator()
	}
	w.mu.RUnlock()
}

func (w *RSWorker) register() {
	msg := RSMessage{
		Type:      RSMsgWorkerJoin,
		From:      fmt.Sprintf("%s:%d", w.Addr, w.RSPort),
		Timestamp: time.Now().UnixNano(),
		Data: map[string]interface{}{
			"worker_id": w.ID,
		},
	}
	
	for i := 0; i < 60; i++ {
		if err := sendRSMessage(msg, w.LeaderAddr); err == nil {
			log.Printf("[RSWorker %s] Registered with leader", w.ID)
			return
		}
		time.Sleep(time.Second)
	}
	log.Printf("[RSWorker %s] Failed to register with leader after retries", w.ID)
}

func (w *RSWorker) heartbeatLoop() {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	
	for w.running {
		<-ticker.C
		
		w.mu.RLock()
		var taskIDs []string
		for id := range w.Tasks {
			taskIDs = append(taskIDs, id.String())
		}
		w.mu.RUnlock()
		
		msg := RSMessage{
			Type:      RSMsgHeartbeat,
			From:      fmt.Sprintf("%s:%d", w.Addr, w.RSPort),
			Timestamp: time.Now().UnixNano(),
			Data: map[string]interface{}{
				"worker_id": w.ID,
				"tasks":     taskIDs,
			},
		}
		
		sendRSMessage(msg, w.LeaderAddr)
	}
}

// ADDED: Rate reporting loop for autoscaling
func (w *RSWorker) rateReportLoop() {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	
	for w.running {
		<-ticker.C
		
		w.mu.RLock()
		tasks := make([]*RSTask, 0, len(w.Tasks))
		for _, t := range w.Tasks {
			tasks = append(tasks, t)
		}
		w.mu.RUnlock()
		
		for _, task := range tasks {
			rate := task.GetRate()
			
			msg := RSMessage{
				Type:      RSMsgRateReport,
				From:      fmt.Sprintf("%s:%d", w.Addr, w.RSPort),
				Timestamp: time.Now().UnixNano(),
				Data: map[string]interface{}{
					"stage":    task.ID.Stage,
					"task_num": task.ID.TaskNum,
					"rate":     rate,
				},
			}
			
			go sendRSMessage(msg, w.LeaderAddr)
		}
	}
}

func (w *RSWorker) ackRetryLoop() {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	
	for w.running {
		<-ticker.C
		
		w.mu.RLock()
		tasks := make([]*RSTask, 0, len(w.Tasks))
		for _, t := range w.Tasks {
			tasks = append(tasks, t)
		}
		w.mu.RUnlock()
		
		for _, task := range tasks {
			if task.Tracker == nil {
				continue
			}
			
			pending := task.Tracker.GetPendingForRetry(3 * int64(time.Second))
			for _, p := range pending {
				if p.Retries > 5 {
					log.Printf("[RSWorker %s] Tuple %s exceeded retries", w.ID, p.TupleID)
					task.Tracker.MarkACKed(p.TupleID)
					continue
				}
				
				w.sendTuple(p.TupleID, p.Key, p.Value, task.ID.Stage, task.ID.TaskNum, p.DestStage, p.DestTask, p.DestWorker)
			}
		}
	}
}

func (w *RSWorker) persistLoop() {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	
	for w.running {
		<-ticker.C
		
		w.mu.RLock()
		tasks := make([]*RSTask, 0, len(w.Tasks))
		for _, t := range w.Tasks {
			tasks = append(tasks, t)
		}
		w.mu.RUnlock()
		
		for _, task := range tasks {
			if task.Tracker != nil {
				acks := task.Tracker.PersistIfDirty()
				
				// Send ACKs only after state is safely on disk
				// Throttle to prevent network saturation
				for _, ack := range acks {
					ackMsg := RSMessage{
						Type:      RSMsgACK,
						From:      fmt.Sprintf("%s:%d", w.Addr, w.RSPort),
						Timestamp: time.Now().UnixNano(),
						Data: map[string]interface{}{
							"tuple_id":  ack.TupleID,
							"src_stage": ack.SrcStage,
							"src_task":  ack.SrcTask,
						},
					}
					go sendRSMessage(ackMsg, w.LeaderAddr)
					time.Sleep(5 * time.Millisecond) // Prevent ACK flood
				}
			}
		}	
	}
}

func (w *RSWorker) handleConn(conn net.Conn) {
	defer conn.Close()
	defer func() {
		if r := recover(); r != nil {
			log.Printf("[RSWorker %s] PANIC in handleConn: %v", w.ID, r)
		}
	}()

	// Set read deadline to prevent hanging on malformed connections
	conn.SetReadDeadline(time.Now().Add(30 * time.Second))
	
	decoder := json.NewDecoder(conn)
	encoder := json.NewEncoder(conn)
	
	var msg RSMessage
	if err := decoder.Decode(&msg); err != nil {
		log.Printf("[RSWorker %s] Failed to decode message: %v", w.ID, err)
		// Send error response so sender doesn't timeout
		encoder.Encode(RSMessage{Type: "ERROR", Data: map[string]interface{}{"error": "decode failed"}})
		return
	}
	
	// Reset deadline for processing
	conn.SetDeadline(time.Now().Add(90 * time.Second))
	
	resp := w.handleMessage(msg)
	if err := encoder.Encode(resp); err != nil {
		log.Printf("[RSWorker %s] Failed to send response: %v", w.ID, err)
	}
}

func (w *RSWorker) handleMessage(msg RSMessage) RSMessage {
	switch msg.Type {
	case RSMsgAssignTask:
		return w.handleAssignTask(msg)
	case RSMsgTuple:
		return w.handleTuple(msg)
	case RSMsgACK:
		return w.handleACK(msg)
	case RSMsgStopTask:
		return w.handleStopTask(msg)
	case RSMsgUpdateRouting:
		return w.handleUpdateRouting(msg)
	case "RS_KILL_TASK":           // ADD THIS
        return w.handleKillTask(msg)

	default:
		return RSMessage{Type: "OK"}
	}
}
func (w *RSWorker) handleKillTask(msg RSMessage) RSMessage {
    data := msg.Data
    stage := int(data["stage"].(float64))
    taskNum := int(data["task_num"].(float64))
    
    id := RSTaskID{Stage: stage, TaskNum: taskNum}
    
    w.mu.Lock()
    task, exists := w.Tasks[id]
    if exists {
        // NO graceful shutdown - just kill!
        if task.opCmd != nil && task.opCmd.Process != nil {
            task.opCmd.Process.Kill()  // SIGKILL - immediate death
            log.Printf("[RSWorker %s] KILLED task %s (PID: %d) - NO GRACEFUL SHUTDOWN", 
                w.ID, id, task.opCmd.Process.Pid)
        }
        
        // Log before deletion
        if task.Logger != nil {
            task.Logger.Log("TASK_KILLED: abrupt termination (kill -9 equivalent)")
            task.Logger.Close()
        }
        
        // Remove from tasks WITHOUT saving state
        delete(w.Tasks, id)
    }
    w.mu.Unlock()
    
    log.Printf("[RSWorker %s] Task %s killed (no state saved)", w.ID, id)
    
    return RSMessage{Type: "OK"}
}
func (w *RSWorker) handleAssignTask(msg RSMessage) RSMessage {
	data := msg.Data
	
	stage := int(data["stage"].(float64))
	taskNum := int(data["task_num"].(float64))
	opExe := data["op_exe"].(string)
	opArgs := data["op_args"].(string)
	exactlyOnce := data["exactly_once"].(bool)
	isFinal := data["is_final"].(bool)
	numStages := int(data["num_stages"].(float64))
	destFile := data["dest_file"].(string)
	isStateful := false
	if v, ok := data["is_stateful"].(bool); ok {
		isStateful = v
	}
	
	// NEW: Parse next stage partition info
	nextStageStateful := false
	if v, ok := data["next_stage_stateful"].(bool); ok {
		nextStageStateful = v
	}
	nextStagePartitionCol := 0
	if v, ok := data["next_stage_partition_col"].(float64); ok {
		nextStagePartitionCol = int(v)
	}
	
	id := RSTaskID{Stage: stage, TaskNum: taskNum}
	
	task := NewRSTask(id, opExe, opArgs, exactlyOnce, isStateful, w.HyDFSNode)
	task.NextStageStateful = nextStageStateful
	task.NextStagePartitionCol = nextStagePartitionCol
	os.MkdirAll("rs_logs", 0755)
	logFilename := fmt.Sprintf("rs_logs/task_%s", id.String())
	if logger, err := NewRSLogger(logFilename); err == nil {
		task.Logger = logger
		logger.Log("TASK_START: id=%s op=%s args=%s exactly_once=%v vm=%s pid=%d",
			id, opExe, opArgs, exactlyOnce, w.Addr, os.Getpid())
	}

	task.IsFinalStage = isFinal
	task.NumStages = numStages
	task.HyDFSDestFile = destFile
	
	if nw, ok := data["next_workers"].(map[string]interface{}); ok {
		workers := make(map[int]string)
		for k, v := range nw {
			idx, _ := strconv.Atoi(k)
			workers[idx] = v.(string)
		}
		task.SetNextWorkers(workers)
	}
	
	w.mu.Lock()
	w.Tasks[id] = task
	w.mu.Unlock()
	
	log.Printf("[RSWorker %s] Assigned task %s (op: %s %s, final: %v, stateful: %v)", 
		w.ID, id, opExe, opArgs, isFinal, isStateful)
	
	readyMsg := RSMessage{
		Type:      RSMsgTaskReady,
		From:      fmt.Sprintf("%s:%d", w.Addr, w.RSPort),
		Timestamp: time.Now().UnixNano(),
		Data: map[string]interface{}{
			"stage":    stage,
			"task_num": taskNum,
		},
	}
	go sendRSMessage(readyMsg, w.LeaderAddr)
	
	return RSMessage{Type: "OK"}
}
func (w *RSWorker) handleTuple(msg RSMessage) RSMessage {
	data := msg.Data
	
	tupleID, _ := data["tuple_id"].(string)
	key, _ := data["key"].(string)
	value, _ := data["value"].(string)
	srcStage := int(data["src_stage"].(float64))
	srcTask := int(data["src_task"].(float64))
	destStage := int(data["dest_stage"].(float64))
	destTask := int(data["dest_task"].(float64))
	
	id := RSTaskID{Stage: destStage, TaskNum: destTask}
	
	w.mu.RLock()
	task, exists := w.Tasks[id]
	w.mu.RUnlock()
	
	if !exists {
		log.Printf("[RSWorker %s] Task %s not found for tuple %s", w.ID, id, tupleID)
		return RSMessage{Type: "OK", Data: map[string]interface{}{"warning": "task not found"}}
	}
	
	results, err := task.ProcessTuple(tupleID, key, value)
	if err != nil {
		log.Printf("[RSWorker %s] Error processing tuple %s: %v", w.ID, tupleID, err)
		return RSMessage{Type: "OK", Data: map[string]interface{}{"error": err.Error()}}
	}
	
	// Forward/output results FIRST - before ACKing
	allOutputsSucceeded := true
	for _, result := range results {
		if task.IsFinalStage {
			// Pass tupleID for unique output IDs
			if !w.outputResultWithStatus(task, tupleID, result) {
				allOutputsSucceeded = false
			}
		} else {
			w.forwardResult(task, tupleID, result)
		}
	}
	
	// Queue ACK only after outputs succeed
	if task.ExactlyOnce && task.Tracker != nil {
		if task.IsFinalStage && !allOutputsSucceeded {
			// Output failed - DON'T ACK so upstream will retry
			log.Printf("[RSWorker %s] Output failed for tuple %s, not sending ACK", w.ID, tupleID)
			return RSMessage{Type: "OK", Data: map[string]interface{}{"output_failed": true}}
		}
		task.Tracker.QueueACK(tupleID, srcStage, srcTask)
	}
	
	return RSMessage{Type: "OK"}
}
func (w *RSWorker) outputResultWithStatus(task *RSTask, srcTupleID string, result RSTuple) bool {
	// Include srcTupleID to prevent collision when same key/value from different inputs
	outputID := fmt.Sprintf("output_%s_%s_%s", srcTupleID, result.Key, result.Value)
	
	// Check if already written
	if task.ExactlyOnce && task.Tracker != nil {
		task.Tracker.mu.RLock()
		var written bool
		if task.Tracker.state.OutputWritten != nil {
			written = task.Tracker.state.OutputWritten[outputID]
		}
		task.Tracker.mu.RUnlock()
		if written {
			if task.Logger != nil {
				task.Logger.Log("DUPLICATE_OUTPUT_SKIPPED: id=%s", outputID)
			}
			return true // Already written = success
		}
	}
	
	fmt.Printf("[OUTPUT] %s\t%s\n", result.Key, result.Value)
	
	if task.Logger != nil {
		task.Logger.Log("OUTPUT_TUPLE: key=%s value=%s", result.Key, result.Value)
	}
	
	line := fmt.Sprintf("%s\t%s\n", result.Key, result.Value)
	tmpFile := fmt.Sprintf("rs_out_%s_%d.txt", task.ID.String(), time.Now().UnixNano())
	if err := os.WriteFile(tmpFile, []byte(line), 0644); err != nil {
		log.Printf("[RSWorker] Failed to write temp file: %v", err)
		return false
	}
	defer os.Remove(tmpFile)
	
	clientID := fmt.Sprintf("rsworker_%s", w.ID)
	seq := time.Now().UnixNano()
	
	_, _, err := w.HyDFSNode.Append(tmpFile, task.HyDFSDestFile, clientID, seq, "output")
	if err != nil {
		errStr := err.Error()
		if strings.Contains(errStr, "not found") || strings.Contains(errStr, "does not exist") {
			if createErr := w.HyDFSNode.Create(tmpFile, task.HyDFSDestFile); createErr != nil {
				log.Printf("[RSWorker] Create failed: %v", createErr)
				return false // FAILED
			}
			// Create succeeded
		} else {
			log.Printf("[RSWorker] Append failed: %v", err)
			return false // FAILED - will retry
		}
	}
	
	// Only mark AFTER successful write
	if task.ExactlyOnce && task.Tracker != nil {
		task.Tracker.mu.Lock()
		if task.Tracker.state.OutputWritten == nil {
			task.Tracker.state.OutputWritten = make(map[string]bool)
		}
		task.Tracker.state.OutputWritten[outputID] = true
		task.Tracker.dirty = true
		task.Tracker.mu.Unlock()
	}
	
	return true // SUCCESS
}

func (w *RSWorker) forwardResult(task *RSTask, srcTupleID string, result RSTuple) {
	nextWorkers := task.GetNextWorkers()
	if len(nextWorkers) == 0 {
		log.Printf("[RSWorker %s] No next workers for task %s", w.ID, task.ID)
		return
	}
	
	taskNums := make([]int, 0, len(nextWorkers))
	for taskNum := range nextWorkers {
		taskNums = append(taskNums, taskNum)
	}
	sort.Ints(taskNums)
	
	// FIX: Partition by the GROUP KEY for aggregation stages
	partitionKey := result.Key
	if task.NextStageStateful && task.NextStagePartitionCol > 0 {
		// Extract the column that the next stage will group by
		partitionKey = extractCSVColumn(result.Value, task.NextStagePartitionCol)
		// log.Printf("[RSWorker] Partition key extracted: col=%d -> '%s'", task.NextStagePartitionCol, partitionKey)
	}
	
	idx := rsHashPartition(partitionKey, len(taskNums))
	destTaskNum := taskNums[idx]
	destWorker := nextWorkers[destTaskNum]
	// DETERMINISTIC tuple ID based on source tuple
	newTupleID := fmt.Sprintf("%s_out_%s", task.ID.String(), srcTupleID)
	
	if task.ExactlyOnce && task.Tracker != nil {
		task.Tracker.AddPending(newTupleID, result.Key, result.Value, task.ID.Stage+1, destTaskNum, destWorker)
	}
	
	w.sendTuple(newTupleID, result.Key, result.Value, task.ID.Stage, task.ID.TaskNum, task.ID.Stage+1, destTaskNum, destWorker)
}

func (w *RSWorker) sendTuple(tupleID, key, value string, srcStage, srcTask, destStage, destTask int, destWorker string) {
	msg := RSMessage{
		Type:      RSMsgTuple,
		From:      fmt.Sprintf("%s:%d", w.Addr, w.RSPort),
		Timestamp: time.Now().UnixNano(),
		Data: map[string]interface{}{
			"tuple_id":   tupleID,
			"key":        key,
			"value":      value,
			"src_stage":  srcStage,
			"src_task":   srcTask,
			"dest_stage": destStage,
			"dest_task":  destTask,
		},
	}
	
	if err := sendRSMessage(msg, destWorker); err != nil {
		log.Printf("[RSWorker %s] Failed to send tuple to %s: %v", w.ID, destWorker, err)
	}
}

func (w *RSWorker) handleACK(msg RSMessage) RSMessage {
	data := msg.Data
	tupleID := data["tuple_id"].(string)
	srcStage := int(data["src_stage"].(float64))
	srcTask := int(data["src_task"].(float64))
	
	id := RSTaskID{Stage: srcStage, TaskNum: srcTask}
	
	w.mu.RLock()
	task, exists := w.Tasks[id]
	w.mu.RUnlock()
	
	if exists && task.Tracker != nil {
		task.Tracker.MarkACKed(tupleID)
	}
	
	return RSMessage{Type: "OK"}
}

func (w *RSWorker) handleStopTask(msg RSMessage) RSMessage {
	data := msg.Data
	stage := int(data["stage"].(float64))
	taskNum := int(data["task_num"].(float64))
	
	id := RSTaskID{Stage: stage, TaskNum: taskNum}
	
	w.mu.Lock()
	if task, exists := w.Tasks[id]; exists {
		if task.Tracker != nil {
			task.Tracker.saveState()
		}
		task.stopLongLivedOperator()
		delete(w.Tasks, id)
	}
	w.mu.Unlock()
	
	log.Printf("[RSWorker %s] Stopped task %s", w.ID, id)
	
	return RSMessage{Type: "OK"}
}

func (w *RSWorker) handleUpdateRouting(msg RSMessage) RSMessage {
	data := msg.Data
	stage := int(data["stage"].(float64))
	taskNum := int(data["task_num"].(float64))
	
	id := RSTaskID{Stage: stage, TaskNum: taskNum}
	
	w.mu.RLock()
	task, exists := w.Tasks[id]
	w.mu.RUnlock()
	
	if !exists {
		return RSMessage{Type: "ERROR"}
	}
	
	if nw, ok := data["next_workers"].(map[string]interface{}); ok {
		workers := make(map[int]string)
		for k, v := range nw {
			idx, _ := strconv.Atoi(k)
			workers[idx] = v.(string)
		}
		task.SetNextWorkers(workers)
		log.Printf("[RSWorker %s] Updated routing for task %s", w.ID, id)
	}
	
	return RSMessage{Type: "OK"}
}

// ============================================================================
// RAINSTORM LEADER
// ============================================================================
type RSTaskInfo struct {
    TaskID    RSTaskID
    WorkerVM  string
    OpExe     string
    OpArgs    string
    LogFile   string
    StartTime time.Time
}

type RSLeader struct {
	Config     *RSConfig
	Addr       string
	RSPort     int
	
	Workers    map[string]int64
	TaskMap    map[RSTaskID]string
	StageTasks map[int]int
	
	HyDFSNode  *HyDFSNode
	
	srcPending     map[string]*RSPendingTuple
	srcACKed       map[string]bool
	srcMu          sync.RWMutex
	srcDone        bool
	
	taskRates      map[RSTaskID]float64
	ratesMu        sync.RWMutex
	
	listener       net.Listener
	running        bool
	tasksReady     int32
	allReady       chan struct{}
	Logger     *RSLogger
    taskInfos  map[RSTaskID]RSTaskInfo  // For list_tasks
    taskInfoMu sync.RWMutex

	mu sync.RWMutex
}

func (n *HyDFSNode) cmdListTasks() {
	if rsLeader == nil {
		fmt.Println("Error: RainStorm leader not running")
		return
	}
	
	rsLeader.mu.RLock()
	defer rsLeader.mu.RUnlock()
	
	fmt.Println("=== RainStorm Tasks ===")
	fmt.Printf("%-10s %-25s %-20s %-10s\n", "Task", "Worker", "Operator", "Rate")
	fmt.Println(strings.Repeat("-", 70))
	
	for id, addr := range rsLeader.TaskMap {
		op := rsLeader.Config.Operators[id.Stage]
		rsLeader.ratesMu.RLock()
		rate := rsLeader.taskRates[id]
		rsLeader.ratesMu.RUnlock()
		
		fmt.Printf("%-10s %-25s %-20s %.2f/s\n",
			id.String(), addr, op.Executable+" "+op.Args, rate)
	}
}

func (n *HyDFSNode) cmdKillTask(args []string) {
    if len(args) < 2 {
        fmt.Println("Usage: kill_task <stage> <task_num>")
        return
    }
    
    stage, err1 := strconv.Atoi(args[0])
    taskNum, err2 := strconv.Atoi(args[1])
    if err1 != nil || err2 != nil {
        fmt.Println("Error: stage and task_num must be integers")
        return
    }
    
    id := RSTaskID{Stage: stage, TaskNum: taskNum}
    
    if rsLeader != nil {
        rsLeader.mu.Lock()
        workerAddr, exists := rsLeader.TaskMap[id]
        
        if !exists {
            rsLeader.mu.Unlock()
            fmt.Printf("Task %s not found\n", id)
            return
        }
        
        // Send KILL to worker
        msg := RSMessage{
            Type:      "RS_KILL_TASK",
            From:      fmt.Sprintf("%s:%d", rsLeader.Addr, rsLeader.RSPort),
            Timestamp: time.Now().UnixNano(),
            Data: map[string]interface{}{
                "stage":    stage,
                "task_num": taskNum,
            },
        }
        go sendRSMessage(msg, workerAddr)
        
        if rsLeader.Logger != nil {
            rsLeader.Logger.Log("TASK_KILLED: task=%s worker=%s", id, workerAddr)
        }
        
        fmt.Printf("Killed task %s on %s, restarting...\n", id, workerAddr)
        
        // CRITICAL: Restart on a different worker
        rsLeader.restartTaskLocked(id)
        
        rsLeader.mu.Unlock()
        
    } else if rsWorker != nil {
        rsWorker.mu.Lock()
        task, exists := rsWorker.Tasks[id]
        if exists {
            if task.opCmd != nil && task.opCmd.Process != nil {
                task.opCmd.Process.Kill()
            }
            delete(rsWorker.Tasks, id)
        }
        rsWorker.mu.Unlock()
    } else {
        fmt.Println("Error: Neither leader nor worker running")
    }
}

func (l *RSLeader) rateLoggingLoop() {
    ticker := time.NewTicker(1 * time.Second)
    defer ticker.Stop()
    
    for l.running {
        <-ticker.C
        
        l.ratesMu.RLock()
        if l.Logger != nil {
            for id, rate := range l.taskRates {
                l.Logger.Log("RATE: task=%s rate=%.2f tuples/sec", id, rate)
            }
        }
        l.ratesMu.RUnlock()
    }
}


func NewRSLeader(cfg *RSConfig, addr string, rsPort int, hydfs *HyDFSNode) *RSLeader {
	logger, _ := NewRSLogger("rs_logs/leader.log")

	l := &RSLeader{
		Config:     cfg,
		Addr:       addr,
		RSPort:     rsPort,
		Workers:    make(map[string]int64),
		TaskMap:    make(map[RSTaskID]string),
		StageTasks: make(map[int]int),
		HyDFSNode:  hydfs,
		srcPending: make(map[string]*RSPendingTuple),
		srcACKed:   make(map[string]bool),
		taskRates:  make(map[RSTaskID]float64),
		allReady:   make(chan struct{}),
		Logger:    logger,  // ADD
        taskInfos: make(map[RSTaskID]RSTaskInfo),  // ADD

	}
	if logger != nil {
        logger.Log("LEADER_START: stages=%d tasks_per_stage=%d exactly_once=%v autoscale=%v",
            cfg.NumStages, cfg.TasksPerStage, cfg.ExactlyOnce, cfg.AutoscaleEnabled)
    }

	
	for i := 0; i < cfg.NumStages; i++ {
		l.StageTasks[i] = cfg.TasksPerStage
	}
	
	return l
}

func (l *RSLeader) Run() error {
    addr := fmt.Sprintf(":%d", l.RSPort)
    lc := net.ListenConfig{
        Control: func(network, address string, c syscall.RawConn) error {
            var opErr error
            err := c.Control(func(fd uintptr) {
                opErr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1)
            })
            if err != nil {
                return err
            }
            return opErr
        },
    }
    listener, err := lc.Listen(context.Background(), "tcp", addr)
    if err != nil {
        return fmt.Errorf("listen: %w", err)
    }

	l.listener = listener
	l.running = true
	
	log.Printf("[RSLeader] Started on port %d", l.RSPort)
	log.Printf("[RSLeader] Config: %d stages, %d tasks/stage, exactlyOnce=%v, autoscale=%v",
		l.Config.NumStages, l.Config.TasksPerStage, l.Config.ExactlyOnce, l.Config.AutoscaleEnabled)
	
	go l.acceptLoop()
	
	log.Printf("[RSLeader] Waiting for workers to join...")
	time.Sleep(30 * time.Second)
	
	l.mu.RLock()
	numWorkers := len(l.Workers)
	l.mu.RUnlock()
	
	if numWorkers == 0 {
		return fmt.Errorf("no workers joined")
	}
	
	log.Printf("[RSLeader] %d workers joined", numWorkers)
	
	l.createSchedule()
	
	if err := l.sendAssignments(); err != nil {
		return err
	}
	
	totalTasks := l.Config.NumStages * l.Config.TasksPerStage
	log.Printf("[RSLeader] Waiting for %d tasks to be ready...", totalTasks)
	
	select {
	case <-l.allReady:
		log.Printf("[RSLeader] All tasks ready!")
	case <-time.After(30 * time.Second):
		log.Printf("[RSLeader] Timeout waiting for tasks, proceeding anyway")
	}
	
	go l.failureMonitor()
	
	if l.Config.AutoscaleEnabled {
		go l.autoscaleLoop()
	}
	
	go l.runSourceStream()
	go l.rateLoggingLoop()  // ADD THIS LINE

	select {}
}

func (l *RSLeader) acceptLoop() {
	for l.running {
		conn, err := l.listener.Accept()
		if err != nil {
			continue
		}
		go l.handleConn(conn)
	}
}

func (l *RSLeader) handleConn(conn net.Conn) {
	defer conn.Close()
	
	decoder := json.NewDecoder(conn)
	encoder := json.NewEncoder(conn)
	
	var msg RSMessage
	if err := decoder.Decode(&msg); err != nil {
		return
	}
	
	resp := l.handleMessage(msg)
	encoder.Encode(resp)
}

func (l *RSLeader) handleMessage(msg RSMessage) RSMessage {
	switch msg.Type {
	case RSMsgWorkerJoin:
		return l.handleWorkerJoin(msg)
	case RSMsgHeartbeat:
		return l.handleHeartbeat(msg)
	case RSMsgACK:
		return l.handleACK(msg)
	case RSMsgRateReport:
		return l.handleRateReport(msg)
	case RSMsgTaskReady:
		return l.handleTaskReady(msg)
	default:
		return RSMessage{Type: "OK"}
	}
}

func (l *RSLeader) handleWorkerJoin(msg RSMessage) RSMessage {
	addr := msg.From
	
	l.mu.Lock()
	l.Workers[addr] = time.Now().UnixNano()
	l.mu.Unlock()
	
	log.Printf("[RSLeader] Worker joined: %s", addr)
	
	return RSMessage{Type: "OK"}
}

func (l *RSLeader) handleHeartbeat(msg RSMessage) RSMessage {
	l.mu.Lock()
	l.Workers[msg.From] = time.Now().UnixNano()
	l.mu.Unlock()
	
	return RSMessage{Type: "OK"}
}

func (l *RSLeader) handleACK(msg RSMessage) RSMessage {
	data := msg.Data
	tupleID := data["tuple_id"].(string)
	srcStage := int(data["src_stage"].(float64))
	
	if srcStage == -1 {
		l.srcMu.Lock()
		l.srcACKed[tupleID] = true
		delete(l.srcPending, tupleID)
		l.srcMu.Unlock()
	} else {
		srcTask := int(data["src_task"].(float64))
		id := RSTaskID{Stage: srcStage, TaskNum: srcTask}
		
		l.mu.RLock()
		workerAddr, exists := l.TaskMap[id]
		l.mu.RUnlock()
		
		if exists {
			go sendRSMessage(msg, workerAddr)
		}
	}
	
	return RSMessage{Type: "OK"}
}

func (l *RSLeader) handleRateReport(msg RSMessage) RSMessage {
	data := msg.Data
	stage := int(data["stage"].(float64))
	taskNum := int(data["task_num"].(float64))
	rate := data["rate"].(float64)
	
	l.ratesMu.Lock()
	l.taskRates[RSTaskID{Stage: stage, TaskNum: taskNum}] = rate
	l.ratesMu.Unlock()
	
	return RSMessage{Type: "OK"}
}

func (l *RSLeader) handleTaskReady(msg RSMessage) RSMessage {
	count := atomic.AddInt32(&l.tasksReady, 1)
	total := int32(l.Config.NumStages * l.Config.TasksPerStage)
	
	if count >= total {
		select {
		case <-l.allReady:
		default:
			close(l.allReady)
		}
	}
	
	return RSMessage{Type: "OK"}
}

func (l *RSLeader) createSchedule() {
	l.mu.Lock()
	defer l.mu.Unlock()
	
	workers := make([]string, 0, len(l.Workers))
	for addr := range l.Workers {
		workers = append(workers, addr)
	}
	sort.Strings(workers)
	
	idx := 0
	for stage := 0; stage < l.Config.NumStages; stage++ {
		for taskNum := 0; taskNum < l.Config.TasksPerStage; taskNum++ {
			id := RSTaskID{Stage: stage, TaskNum: taskNum}
			l.TaskMap[id] = workers[idx%len(workers)]
			idx++
		}
	}
	
	log.Printf("[RSLeader] Schedule created: %d tasks across %d workers", len(l.TaskMap), len(workers))
}

func (l *RSLeader) sendAssignments() error {
	l.mu.RLock()
	defer l.mu.RUnlock()
	for id, workerAddr := range l.TaskMap {
		op := l.Config.Operators[id.Stage]
		nextWorkers := l.getNextStageWorkers(id.Stage)
		isFinal := id.Stage == l.Config.NumStages-1
		
		// Determine next stage's partition requirements
		nextStageStateful := false
		nextStagePartitionCol := 0
		if id.Stage+1 < l.Config.NumStages {
			nextOp := l.Config.Operators[id.Stage+1]
			nextStageStateful = nextOp.IsStateful
			if nextStageStateful && nextOp.Args != "" {
				fields := strings.Fields(nextOp.Args)
				if len(fields) > 0 {
					if col, err := strconv.Atoi(fields[0]); err == nil {
						nextStagePartitionCol = col
					}
				}
			}
		}
		
		msg := RSMessage{
			Type:      RSMsgAssignTask,
			From:      fmt.Sprintf("%s:%d", l.Addr, l.RSPort),
			Timestamp: time.Now().UnixNano(),
			Data: map[string]interface{}{
				"stage":                   id.Stage,
				"task_num":                id.TaskNum,
				"op_exe":                  op.Executable,
				"op_args":                 op.Args,
				"exactly_once":            l.Config.ExactlyOnce,
				"is_final":                isFinal,
				"is_stateful":             op.IsStateful,
				"num_stages":              l.Config.NumStages,
				"dest_file":               l.Config.HyDFSDestFile,
				"next_workers":            nextWorkers,
				"next_stage_stateful":     nextStageStateful,
				"next_stage_partition_col": nextStagePartitionCol,
			},
		}
		
		if err := sendRSMessage(msg, workerAddr); err != nil {
			log.Printf("[RSLeader] Failed to assign task %s to %s: %v", id, workerAddr, err)
		} else {
			log.Printf("[RSLeader] Assigned task %s to %s", id, workerAddr)
		}
	}
	
	return nil
}

func (l *RSLeader) getNextStageWorkers(stage int) map[string]string {
	result := make(map[string]string)
	nextStage := stage + 1
	
	if nextStage >= l.Config.NumStages {
		return result
	}
	
	for id, addr := range l.TaskMap {
		if id.Stage == nextStage {
			result[strconv.Itoa(id.TaskNum)] = addr
		}
	}
	
	return result
}

func (l *RSLeader) failureMonitor() {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	
	for l.running {
		<-ticker.C
		
		l.mu.Lock()
		now := time.Now().UnixNano()
		timeout := int64(10 * time.Second)
		
		failed := []string{}
		for addr, lastHB := range l.Workers {
			if now-lastHB > timeout {
				failed = append(failed, addr)
			}
		}
		
		for _, addr := range failed {
			log.Printf("[RSLeader] Worker %s failed!", addr)
			delete(l.Workers, addr)
			
			for id, taskAddr := range l.TaskMap {
				if taskAddr == addr {
					l.restartTaskLocked(id)
				}
			}
		}
		l.mu.Unlock()
	}
}
func (l *RSLeader) restartTaskLocked(id RSTaskID) {
    oldWorker := l.TaskMap[id]  // Remember the failed worker
    var newWorker string
    now := time.Now().UnixNano()
    timeout := int64(10 * time.Second)
    
    // First try: pick a DIFFERENT healthy worker
    for addr, lastHB := range l.Workers {
        if now-lastHB < timeout && addr != oldWorker {
            newWorker = addr
            break
        }
    }
    
    // Fallback: if only one worker, use it anyway
    if newWorker == "" {
        for addr, lastHB := range l.Workers {
            if now-lastHB < timeout {
                newWorker = addr
                break
            }
        }
    }
    
    if newWorker == "" {
        log.Printf("[RSLeader] No healthy workers to restart task %s", id)
        return
    }
    
    l.TaskMap[id] = newWorker
    
    op := l.Config.Operators[id.Stage]
    nextWorkers := l.getNextStageWorkers(id.Stage)
    isFinal := id.Stage == l.Config.NumStages-1
    
    // Determine next stage partition info (FIXED parsing)
    nextStageStateful := false
    nextStagePartitionCol := 0
    if id.Stage+1 < l.Config.NumStages {
        nextOp := l.Config.Operators[id.Stage+1]
        nextStageStateful = nextOp.IsStateful
        if nextStageStateful && nextOp.Args != "" {
            fields := strings.Fields(nextOp.Args)  // FIXED
            if len(fields) > 0 {
                if col, err := strconv.Atoi(fields[0]); err == nil {
                    nextStagePartitionCol = col
                }
            }
        }
    }
    
    msg := RSMessage{
        Type:      RSMsgAssignTask,
        From:      fmt.Sprintf("%s:%d", l.Addr, l.RSPort),
        Timestamp: time.Now().UnixNano(),
        Data: map[string]interface{}{
            "stage":                    id.Stage,
            "task_num":                 id.TaskNum,
            "op_exe":                   op.Executable,
            "op_args":                  op.Args,
            "exactly_once":             l.Config.ExactlyOnce,
            "is_final":                 isFinal,
            "is_stateful":              op.IsStateful,
            "num_stages":               l.Config.NumStages,
            "dest_file":                l.Config.HyDFSDestFile,
            "next_workers":             nextWorkers,
            "next_stage_stateful":      nextStageStateful,
            "next_stage_partition_col": nextStagePartitionCol,
        },
    }
    
    go sendRSMessage(msg, newWorker)
    
    if l.Logger != nil {
        l.Logger.Log("TASK_RESTART: task=%s old_worker=%s new_worker=%s", id, oldWorker, newWorker)
    }
    log.Printf("[RSLeader] Restarted task %s on %s (was on %s)", id, newWorker, oldWorker)
    
    // Update routing for previous stage
    l.updateRoutingForStageLocked(id.Stage)
}

func (l *RSLeader) updateRoutingForStageLocked(stage int) {
	if stage == 0 {
		return
	}
	
	prevStage := stage - 1
	nextWorkers := l.getNextStageWorkers(prevStage)
	
	for id, addr := range l.TaskMap {
		if id.Stage == prevStage {
			msg := RSMessage{
				Type:      RSMsgUpdateRouting,
				From:      fmt.Sprintf("%s:%d", l.Addr, l.RSPort),
				Timestamp: time.Now().UnixNano(),
				Data: map[string]interface{}{
					"stage":        id.Stage,
					"task_num":     id.TaskNum,
					"next_workers": nextWorkers,
				},
			}
			go sendRSMessage(msg, addr)
		}
	}
}

func (l *RSLeader) autoscaleLoop() {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	
	for l.running {
		<-ticker.C
		
		l.ratesMu.RLock()
		stageRates := make(map[int][]float64)
		for id, rate := range l.taskRates {
			stageRates[id.Stage] = append(stageRates[id.Stage], rate)
		}
		l.ratesMu.RUnlock()
		
		l.mu.Lock()
		for stage, rates := range stageRates {
			if len(rates) == 0 {
				continue
			}
			
			// Skip stateful stages (aggregation)
			if stage < len(l.Config.Operators) && l.Config.Operators[stage].IsStateful {
				continue
			}
			
			var sum float64
			for _, r := range rates {
				sum += r
			}
			avgRate := sum / float64(len(rates))
			
			curTasks := l.StageTasks[stage]
			
			log.Printf("[RSLeader Autoscale] Stage %d: avg=%.2f tuples/sec/task, tasks=%d, LW=%.2f, HW=%.2f",
				stage, avgRate, curTasks, l.Config.LowWatermark, l.Config.HighWatermark)
			
			if avgRate < l.Config.LowWatermark && curTasks > 1 {
				l.scaleDownLocked(stage)
			} else if avgRate > l.Config.HighWatermark {
				l.scaleUpLocked(stage)
			}
		}
		l.mu.Unlock()
	}
}

func (l *RSLeader) scaleUpLocked(stage int) {
	newTaskNum := l.StageTasks[stage]
	
	workerLoad := make(map[string]int)
	for addr := range l.Workers {
		workerLoad[addr] = 0
	}
	for _, addr := range l.TaskMap {
		workerLoad[addr]++
	}
	
	var minWorker string
	minLoad := int(^uint(0) >> 1)
	for addr, load := range workerLoad {
		if load < minLoad {
			minLoad = load
			minWorker = addr
		}
	}
	
	if minWorker == "" {
		return
	}
	
	id := RSTaskID{Stage: stage, TaskNum: newTaskNum}
	l.TaskMap[id] = minWorker
	l.StageTasks[stage]++
	
	op := l.Config.Operators[stage]
	nextWorkers := l.getNextStageWorkers(stage)
	isFinal := stage == l.Config.NumStages-1
	
	msg := RSMessage{
		Type:      RSMsgAssignTask,
		From:      fmt.Sprintf("%s:%d", l.Addr, l.RSPort),
		Timestamp: time.Now().UnixNano(),
		Data: map[string]interface{}{
			"stage":        stage,
			"task_num":     newTaskNum,
			"op_exe":       op.Executable,
			"op_args":      op.Args,
			"exactly_once": false,
			"is_final":     isFinal,
			"is_stateful":  op.IsStateful,
			"num_stages":   l.Config.NumStages,
			"dest_file":    l.Config.HyDFSDestFile,
			"next_workers": nextWorkers,
		},
	}
	
	go sendRSMessage(msg, minWorker)
	log.Printf("[RSLeader Autoscale] SCALE UP: Added task %s on %s", id, minWorker)
	
	l.updateRoutingForStageLocked(stage)
}

func (l *RSLeader) scaleDownLocked(stage int) {
	curTasks := l.StageTasks[stage]
	if curTasks <= 1 {
		return
	}
	
	removeTaskNum := curTasks - 1
	id := RSTaskID{Stage: stage, TaskNum: removeTaskNum}
	
	workerAddr, exists := l.TaskMap[id]
	if !exists {
		return
	}
	
	msg := RSMessage{
		Type:      RSMsgStopTask,
		From:      fmt.Sprintf("%s:%d", l.Addr, l.RSPort),
		Timestamp: time.Now().UnixNano(),
		Data: map[string]interface{}{
			"stage":    stage,
			"task_num": removeTaskNum,
		},
	}
	
	go sendRSMessage(msg, workerAddr)
	
	delete(l.TaskMap, id)
	l.StageTasks[stage]--
	
	log.Printf("[RSLeader Autoscale] SCALE DOWN: Removed task %s", id)
	
	l.updateRoutingForStageLocked(stage)
}

// FIXED: Read from HyDFS DIRECTORY (enumerate all files)
func (l *RSLeader) runSourceStream() {
	log.Printf("[RSLeader SourceStream] Reading from directory %s at %.1f tuples/sec", 
		l.Config.HyDFSSrcDir, l.Config.InputRate)
	
	if l.Config.ExactlyOnce {
		go l.srcACKMonitor()
	}
	
	// Get list of files in source directory
	files := l.listHyDFSDirectory(l.Config.HyDFSSrcDir)
	
	if len(files) == 0 {
		// Fallback: treat as single file
		files = []string{l.Config.HyDFSSrcDir}
	}
	
	sleepDur := time.Duration(float64(time.Second) / l.Config.InputRate)
	totalTuples := 0
	
	for _, filename := range files {
		log.Printf("[RSLeader SourceStream] Processing file: %s", filename)
		
		tmpFile := fmt.Sprintf("rs_src_%d.txt", time.Now().UnixNano())
		err := l.HyDFSNode.Get(filename, tmpFile, "source", "src")
		if err != nil {
			// Try as local file
			if _, ferr := os.Stat(filename); ferr != nil {
				log.Printf("[RSLeader SourceStream] Cannot read file %s: %v", filename, err)
				continue
			}
			tmpFile = filename
		}
		
		content, err := os.ReadFile(tmpFile)
		if tmpFile != filename {
			os.Remove(tmpFile)
		}
		if err != nil {
			log.Printf("[RSLeader SourceStream] Failed to read file %s: %v", filename, err)
			continue
		}
		
		lines := strings.Split(string(content), "\n")
		baseFilename := filename
		if idx := strings.LastIndex(filename, "/"); idx >= 0 {
			baseFilename = filename[idx+1:]
		}
		
		for lineNum, line := range lines {
			line = strings.TrimSpace(line)
			if line == "" {
				continue
			}
			
			// Key format: "filename:linenum"
			key := fmt.Sprintf("%s:%d", baseFilename, lineNum+1)
			value := line
			
			l.sendSourceTuple(key, value)
			totalTuples++
			
			time.Sleep(sleepDur)
		}
	}
	
	l.srcDone = true
	log.Printf("[RSLeader SourceStream] Finished processing %d tuples from %d files", totalTuples, len(files))
}

// List files in HyDFS directory (simplified - assumes flat structure)
func (l *RSLeader) listHyDFSDirectory(dirPath string) []string {
	// Try to list directory from HyDFS
	// This is a simplified implementation - your MP3 may have a proper ListDir
	
	// For now, just check if it looks like a directory (no extension)
	// and return it as a single file if it has an extension
	if strings.Contains(dirPath, ".") {
		return []string{dirPath}
	}
	
	// Try common patterns: dir/file1.txt, dir/file2.txt, etc.
	var files []string
	for i := 1; i <= 100; i++ {
		// Try numbered files
		testFile := fmt.Sprintf("%s/file%d.txt", dirPath, i)
		tmpFile := fmt.Sprintf("rs_test_%d.txt", time.Now().UnixNano())
		if err := l.HyDFSNode.Get(testFile, tmpFile, "test", "list"); err == nil {
			files = append(files, testFile)
			os.Remove(tmpFile)
		} else {
			os.Remove(tmpFile)
			if i > 1 {
				break
			}
		}
	}
	
	// Also try input1.txt, input2.txt pattern
	for i := 1; i <= 100; i++ {
		testFile := fmt.Sprintf("%s/input%d.txt", dirPath, i)
		tmpFile := fmt.Sprintf("rs_test_%d.txt", time.Now().UnixNano())
		if err := l.HyDFSNode.Get(testFile, tmpFile, "test", "list"); err == nil {
			files = append(files, testFile)
			os.Remove(tmpFile)
		} else {
			os.Remove(tmpFile)
			if i > 1 {
				break
			}
		}
	}
	
	if len(files) == 0 {
		// Last resort: treat dirPath as a single file
		return []string{dirPath}
	}
	
	return files
}

func (l *RSLeader) sendSourceTuple(key, value string) {
	l.mu.RLock()
	var stage0Workers []struct {
		taskNum int
		addr    string
	}
	for id, addr := range l.TaskMap {
		if id.Stage == 0 {
			stage0Workers = append(stage0Workers, struct {
				taskNum int
				addr    string
			}{id.TaskNum, addr})
		}
	}
	l.mu.RUnlock()
	
	if len(stage0Workers) == 0 {
		log.Printf("[RSLeader SourceStream] No stage 0 workers!")
		return
	}
	
	sort.Slice(stage0Workers, func(i, j int) bool {
		return stage0Workers[i].taskNum < stage0Workers[j].taskNum
	})
	
	destIdx := rsHashPartition(key, len(stage0Workers))
	dest := stage0Workers[destIdx]
	
	tupleID := fmt.Sprintf("src_%s", key)
	
	if l.Config.ExactlyOnce {
		l.srcMu.Lock()
		l.srcPending[tupleID] = &RSPendingTuple{
			TupleID:    tupleID,
			Key:        key,
			Value:      value,
			DestStage:  0,
			DestTask:   dest.taskNum,
			DestWorker: dest.addr,
			SentAt:     time.Now().UnixNano(),
			Retries:    0,
		}
		l.srcMu.Unlock()
	}
	
	msg := RSMessage{
		Type:      RSMsgTuple,
		From:      fmt.Sprintf("%s:%d", l.Addr, l.RSPort),
		Timestamp: time.Now().UnixNano(),
		Data: map[string]interface{}{
			"tuple_id":   tupleID,
			"key":        key,
			"value":      value,
			"src_stage":  -1,
			"src_task":   -1,
			"dest_stage": 0,
			"dest_task":  dest.taskNum,
		},
	}
	
	sendRSMessage(msg, dest.addr)
}

func (l *RSLeader) srcACKMonitor() {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	
	for l.running {
		<-ticker.C
		
		l.srcMu.Lock()
		now := time.Now().UnixNano()
		timeout := int64(3 * time.Second)
		
		for tupleID, p := range l.srcPending {
			if l.srcACKed[tupleID] {
				delete(l.srcPending, tupleID)
				delete(l.srcACKed, tupleID)
				continue
			}
			
			if now-p.SentAt > timeout {
				if p.Retries > 5 {
					log.Printf("[RSLeader SourceStream] Tuple %s exceeded retries", tupleID)
					delete(l.srcPending, tupleID)
					continue
				}
				
				p.Retries++
				p.SentAt = now
				
				msg := RSMessage{
					Type:      RSMsgTuple,
					From:      fmt.Sprintf("%s:%d", l.Addr, l.RSPort),
					Timestamp: time.Now().UnixNano(),
					Data: map[string]interface{}{
						"tuple_id":   tupleID,
						"key":        p.Key,
						"value":      p.Value,
						"src_stage":  -1,
						"src_task":   -1,
						"dest_stage": p.DestStage,
						"dest_task":  p.DestTask,
					},
				}
				
				go sendRSMessage(msg, p.DestWorker)
			}
		}
		l.srcMu.Unlock()
	}
}

// ============================================================================
// UTILITY FUNCTIONS
// ============================================================================


func extractCSVColumn(line string, colIdx int) string {
	if colIdx <= 0 {
		return line
	}
	
	// Handle quoted CSV properly
	reader := csv.NewReader(strings.NewReader(line))
	reader.FieldsPerRecord = -1 // Allow variable fields
	fields, err := reader.Read()
	if err != nil || colIdx > len(fields) {
		// Fallback: simple comma split
		parts := strings.Split(line, ",")
		if colIdx <= len(parts) {
			return strings.TrimSpace(strings.Trim(parts[colIdx-1], "\""))
		}
		return line
	}
	return strings.TrimSpace(fields[colIdx-1])
}


func rsHashPartition(key string, numTasks int) int {
	if numTasks <= 0 {
		return 0
	}
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() % uint32(numTasks))
}

func sendRSMessage(msg RSMessage, addr string) error {
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return err
	}
	defer conn.Close()
	
	conn.SetDeadline(time.Now().Add(90* time.Second))
	
	encoder := json.NewEncoder(conn)
	if err := encoder.Encode(msg); err != nil {
		return err
	}
	
	decoder := json.NewDecoder(conn)
	var resp RSMessage
	if err := decoder.Decode(&resp); err != nil {
		return err
	}
	
	if resp.Type == "ERROR" {
		if errStr, ok := resp.Data["error"].(string); ok {
			return fmt.Errorf(errStr)
		}
	}
	
	return nil
}

// ============================================================================
// CLI INTEGRATION (SPEC-COMPLIANT)
// ============================================================================

var rsWorker *RSWorker
var rsLeader *RSLeader

// FIXED: Spec-compliant CLI parsing
func (n *HyDFSNode) cmdRainStorm(args []string) {
	// Spec format:
	// rainstorm <Nstages> <Ntasks_per_stage> <op1_exe> <op1_args> ... <opN_exe> <opN_args>
	//           <hydfs_src_directory> <hydfs_dest_filename> <exactly_once>
	//           <autoscale_enabled> <INPUT_RATE> <LW> <HW>
	
	if len(args) < 9 {
		fmt.Println("Usage: rainstorm <Nstages> <Ntasks> <op1_exe> <op1_args> [<op2_exe> <op2_args> ...] <src_dir> <dest_file> <exactly_once> <autoscale> <INPUT_RATE> <LW> <HW>")
		fmt.Println("")
		fmt.Println("Example (2 stages):")
		fmt.Println("  rainstorm 2 3 ./grep CS425 ./transform \"CS425 GREAT\" input_dir output.txt true false 10.0 5.0 20.0")
		fmt.Println("")
		fmt.Println("Example (1 stage, simple grep):")
		fmt.Println("  rainstorm 1 2 ./grep pattern input_dir output.txt false false 10.0 5.0 20.0")
		fmt.Println("")
		fmt.Println("Built-in operators: passthrough, builtin:count")
		return
	}
	
	// Parse Nstages and Ntasks
	numStages, err := strconv.Atoi(args[0])
	if err != nil || numStages < 1 || numStages > 3 {
		fmt.Println("Error: Nstages must be 1-3")
		return
	}
	
	numTasks, err := strconv.Atoi(args[1])
	if err != nil || numTasks < 1 {
		fmt.Println("Error: Ntasks_per_stage must be >= 1")
		return
	}
	
	// Calculate expected arg count: 2 + (2*Nstages) + 2 + 5 = 9 + 2*Nstages
	expectedArgs := 2 + (2 * numStages) + 2 + 5
	if len(args) < expectedArgs {
		fmt.Printf("Error: Expected %d arguments for %d stages, got %d\n", expectedArgs, numStages, len(args))
		fmt.Println("Format: <Nstages> <Ntasks> [op_exe op_args × Nstages] <src_dir> <dest_file> <exactly_once> <autoscale> <INPUT_RATE> <LW> <HW>")
		return
	}
	
	// Parse operators
	operators := make([]RSOperator, numStages)
	opStart := 2
	for i := 0; i < numStages; i++ {
		exe := args[opStart+i*2]
		opArgs := args[opStart+i*2+1]
		
		// Check if operator is stateful (aggregate)
		isStateful := strings.Contains(exe, "count") || strings.Contains(exe, "sum") || 
		              strings.Contains(exe, "agg") || exe == "builtin:count"
		
		operators[i] = RSOperator{
			Executable: exe,
			Args:       opArgs,
			IsStateful: isStateful,
		}
	}
	
	// Parse remaining arguments
	tailStart := opStart + (numStages * 2)
	srcDir := args[tailStart]
	destFile := args[tailStart+1]
	exactlyOnce := strings.ToLower(args[tailStart+2]) == "true"
	autoscaleEnabled := strings.ToLower(args[tailStart+3]) == "true"
	inputRate, _ := strconv.ParseFloat(args[tailStart+4], 64)
	lowWatermark, _ := strconv.ParseFloat(args[tailStart+5], 64)
	highWatermark, _ := strconv.ParseFloat(args[tailStart+6], 64)
	
	if inputRate <= 0 {
		inputRate = 10.0
	}
	if lowWatermark <= 0 {
		lowWatermark = 5.0
	}
	if highWatermark <= 0 {
		highWatermark = 20.0
	}
	
	cfg := &RSConfig{
		NumStages:        numStages,
		TasksPerStage:    numTasks,
		Operators:        operators,
		HyDFSSrcDir:      srcDir,
		HyDFSDestFile:    destFile,
		ExactlyOnce:      exactlyOnce,
		AutoscaleEnabled: autoscaleEnabled,
		InputRate:        inputRate,
		LowWatermark:     lowWatermark,
		HighWatermark:    highWatermark,
	}
	
	host := strings.Split(n.Addr, ":")[0]
	rsPort := n.Port + 1000
	
	rsLeader = NewRSLeader(cfg, host, rsPort, n)
	
	fmt.Printf("Starting RainStorm Leader on port %d\n", rsPort)
	fmt.Printf("Config: %d stages, %d tasks/stage\n", numStages, numTasks)
	fmt.Printf("Exactly-once: %v, Autoscale: %v\n", exactlyOnce, autoscaleEnabled)
	fmt.Printf("Rate: %.1f tuples/sec, Watermarks: LW=%.1f, HW=%.1f\n", inputRate, lowWatermark, highWatermark)
	fmt.Println("Operators:")
	for i, op := range operators {
		fmt.Printf("  Stage %d: %s %s (stateful: %v)\n", i, op.Executable, op.Args, op.IsStateful)
	}
	fmt.Printf("Source: %s -> Dest: %s\n", srcDir, destFile)
	fmt.Printf("\nWorkers should run: rs_worker %s:%d\n", host, rsPort)
	
	go func() {
		if err := rsLeader.Run(); err != nil {
			log.Printf("[RainStorm] Leader error: %v", err)
		}
	}()
}

func (n *HyDFSNode) cmdRSWorker(args []string) {
	if len(args) < 1 {
		fmt.Println("Usage: rs_worker <leader_addr:port>")
		fmt.Println("Example: rs_worker 172.22.158.235:9000")
		return
	}
	
	leaderAddr := args[0]
	
	host := strings.Split(n.Addr, ":")[0]
	rsPort := n.Port + 1000
	workerID := fmt.Sprintf("worker_%s_%d", host, rsPort)
	
	rsWorker = NewRSWorker(workerID, host, rsPort, leaderAddr, n)
	
	fmt.Printf("Starting RainStorm Worker on port %d, connecting to leader at %s\n", rsPort, leaderAddr)
	
	go func() {
		if err := rsWorker.Start(); err != nil {
			log.Printf("[RainStorm] Worker error: %v", err)
		}
	}()
}

func (n *HyDFSNode) cmdRSStatus() {
	fmt.Println("=== RainStorm Status ===")
	
	if rsLeader != nil {
		rsLeader.mu.RLock()
		fmt.Printf("Leader running on port %d\n", rsLeader.RSPort)
		fmt.Printf("Config: %d stages, %d tasks/stage, exactlyOnce=%v, autoscale=%v\n",
			rsLeader.Config.NumStages, rsLeader.Config.TasksPerStage,
			rsLeader.Config.ExactlyOnce, rsLeader.Config.AutoscaleEnabled)
		fmt.Printf("Workers: %d\n", len(rsLeader.Workers))
		for addr := range rsLeader.Workers {
			fmt.Printf("  - %s\n", addr)
		}
		fmt.Printf("Tasks: %d\n", len(rsLeader.TaskMap))
		for id, addr := range rsLeader.TaskMap {
			fmt.Printf("  - %s -> %s\n", id, addr)
		}
		fmt.Printf("Source done: %v, Pending: %d\n", rsLeader.srcDone, len(rsLeader.srcPending))
		
		// Print rates
		rsLeader.ratesMu.RLock()
		if len(rsLeader.taskRates) > 0 {
			fmt.Println("Task rates:")
			for id, rate := range rsLeader.taskRates {
				fmt.Printf("  - %s: %.2f tuples/sec\n", id, rate)
			}
		}
		rsLeader.ratesMu.RUnlock()
		rsLeader.mu.RUnlock()
	} else {
		fmt.Println("Leader: not running")
	}
	
	if rsWorker != nil {
		rsWorker.mu.RLock()
		fmt.Printf("Worker %s running on port %d\n", rsWorker.ID, rsWorker.RSPort)
		fmt.Printf("Tasks: %d\n", len(rsWorker.Tasks))
		for id, task := range rsWorker.Tasks {
			fmt.Printf("  - %s: %s %s (processed: %d, final: %v, stateful: %v)\n", 
				id, task.OpExe, task.OpArgs, atomic.LoadInt64(&task.tupleCount), task.IsFinalStage, task.IsStateful)
		}
		rsWorker.mu.RUnlock()
	} else {
		fmt.Println("Worker: not running")
	}
}

// ============================================================================
// INTEGRATION GUIDE
// ============================================================================
//
// STEP 1: Add import to your existing imports:
//   "hash/fnv"
//   "io"  (if not present)
//
// STEP 2: Copy all code above and paste at END of your MP3 file
//
// STEP 3: Add these cases to your cliLoop() switch:
//
//   case "rainstorm":
//       n.cmdRainStorm(args)
//   case "rs_worker":
//       n.cmdRSWorker(args)
//   case "rs_status":
//       n.cmdRSStatus()
//
// ============================================================================
// USAGE EXAMPLES (SPEC-COMPLIANT)
// ============================================================================
//
// Example 1: Simple 1-stage grep
//   rainstorm 1 2 ./grep CS425 input_dir output.txt false false 10.0 5.0 20.0
//
// Example 2: 2-stage grep + transform
//   rainstorm 2 3 ./grep CS425 ./transform "CS425 GREAT" input_dir output.txt true false 10.0 5.0 20.0
//
// Example 3: 3-stage with count aggregation
//   rainstorm 3 2 ./grep pattern ./transform "a b" builtin:count "" input_dir output.txt true false 10.0 5.0 20.0
//
// Example 4: Autoscaling enabled
//   rainstorm 2 2 ./grep test passthrough "" input_dir output.txt false true 50.0 10.0 30.0
//
// ============================================================================
// OPERATORS
// ============================================================================
//
// Build operators as separate binaries:
//   go build -o grep grep.go
//   go build -o transform transform.go
//
// Built-in operators (no binary needed):
//   - passthrough: passes tuples unchanged
//   - builtin:count: aggregates count by key
//
// ============================================================================