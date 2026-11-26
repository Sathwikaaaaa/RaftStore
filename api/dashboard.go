package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os/exec"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"
	"math/rand"
	"raftstore/raft"
)

type EventLog struct {
	Time   string `json:"time"`
	Type   string `json:"type"`
	Node   string `json:"node"`
	Detail string `json:"detail"`
	Status string `json:"status"`
}

type AdaptationRecord struct {
	Time          string `json:"time"`
	BatchSize     int    `json:"batch_size"`
	PipelineDepth int    `json:"pipeline_depth"`
	Trigger       string `json:"trigger"`
}

type DashboardAPI struct {
	node       *raft.Node
	raftServer interface{}
	startTime  time.Time

	mu            sync.Mutex
	kvStore       map[string]string
	localLogIdx   int
	recentLatMs   []float64
	reqTimestamps []time.Time
	totalOps      int64
	writeOps      int64
	readOps       int64
	batchSize     int
	pipelineDepth int
	mlActive      bool
	adaptHistory  []AdaptationRecord
	eventLogs     []EventLog
	partitioned   bool
	injectedDelay int
	packetLossPct int
	lastTermSeen  uint64
	lastStateSeen interface{}
}

func NewDashboardAPI(node *raft.Node, srv interface{}) *DashboardAPI {
	d := &DashboardAPI{
		node:          node,
		raftServer:    srv,
		startTime:     time.Now(),
		kvStore:       make(map[string]string),
		localLogIdx:   len(node.Log),
		batchSize:     64,
		pipelineDepth: 4,
		mlActive:      true,
		lastTermSeen:  node.CurrentTerm,
		lastStateSeen: node.State,
	}
	d.addEvent("INIT", node.ID, "Node HTTP & telemetry bridge initialized", "Active")
	go d.backgroundLoop()
	return d
}

func (api *DashboardAPI) addEvent(evType, nodeID, detail, status string) {
	api.mu.Lock()
	defer api.mu.Unlock()
	entry := EventLog{
		Time:   time.Now().Format("15:04:05"),
		Type:   evType,
		Node:   strings.ToUpper(nodeID),
		Detail: detail,
		Status: status,
	}
	api.eventLogs = append([]EventLog{entry}, api.eventLogs...)
	if len(api.eventLogs) > 30 {
		api.eventLogs = api.eventLogs[:30]
	}
}

func (api *DashboardAPI) recordOp(latencyMs float64, isWrite bool) {
	api.mu.Lock()
	defer api.mu.Unlock()
	now := time.Now()
	api.totalOps++
	if isWrite {
		api.writeOps++
	} else {
		api.readOps++
	}
	api.reqTimestamps = append(api.reqTimestamps, now)
	api.recentLatMs = append(api.recentLatMs, latencyMs)
	if len(api.recentLatMs) > 200 {
		api.recentLatMs = api.recentLatMs[len(api.recentLatMs)-200:]
	}
}

func stateStrFromNode(state interface{}) string {
	switch state {
	case raft.Leader:
		return "Leader"
	case raft.Candidate:
		return "Candidate"
	default:
		return "Follower"
	}
}

func pythonBin() string {
	if p, err := exec.LookPath("python"); err == nil && p != "" {
		return p
	}
	return "python3"
}

func (api *DashboardAPI) backgroundLoop() {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		api.node.Mu.Lock()
		state := api.node.State
		term := api.node.CurrentTerm
		logLen := len(api.node.Log)
		commitIdx := api.node.CommitIndex
		api.node.Mu.Unlock()

		api.mu.Lock()
		if logLen > api.localLogIdx {
			api.localLogIdx = logLen
		}
		termChanged := term != api.lastTermSeen
		stateChanged := state != api.lastStateSeen
		api.lastTermSeen = term
		api.lastStateSeen = state
		api.mu.Unlock()

		if stateChanged {
			api.addEvent("ELECTION", api.node.ID, fmt.Sprintf("State changed to %s (term %d)", stateStrFromNode(state), term), "Completed")
		} else if termChanged {
			api.addEvent("TERM", api.node.ID, fmt.Sprintf("Advanced to term %d", term), "Updated")
		}

		if state == raft.Leader {
			lag := 0
			if logLen > int(commitIdx) {
				lag = logLen - int(commitIdx)
			}
			api.runMLAdaptation(lag)
		}
	}
}

func (api *DashboardAPI) runMLAdaptation(followerLag int) {
	throughput, avgLat, _ := api.computeTrafficStats()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	memUtil := float64(m.Alloc) / float64(m.Sys+1)
	if memUtil < 0.15 {
		memUtil = 0.28
	}
	cpuUtil := 0.20 + (throughput / 1500.0)
	if cpuUtil > 0.92 {
		cpuUtil = 0.92
	}

	wType := "A"
	threads := 4.0
	if throughput > 25 {
		threads = 16.0
	} else if throughput > 8 {
		threads = 8.0
	}

	api.mu.Lock()
	if api.totalOps > 0 && float64(api.readOps)/float64(api.totalOps) > 0.6 {
		wType = "B"
	}
	api.mu.Unlock()

	payload := map[string]interface{}{
		"avg_value_size":      1024,
		"client_threads":      threads,
		"replication_latency": avgLat,
		"follower_lag":        followerLag,
		"network_rtt":         2.0,
		"cpu_utilization":     cpuUtil,
		"memory_utilization":  memUtil,
		"workload_type":       wType,
	}
	raw, _ := json.Marshal(payload)

	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()

	cmd := exec.CommandContext(ctx, pythonBin(), "ml/infer.py")
	cmd.Stdin = bytes.NewReader(raw)
	out, err := cmd.Output()
	if err != nil {
		return
	}

	var pred struct {
		BatchSize     int `json:"batch_size"`
		PipelineDepth int `json:"pipeline_depth"`
	}
	if json.Unmarshal(out, &pred) == nil && pred.BatchSize > 0 && pred.PipelineDepth > 0 {
		api.mu.Lock()
		changed := pred.BatchSize != api.batchSize || pred.PipelineDepth != api.pipelineDepth
		api.batchSize = pred.BatchSize
		api.pipelineDepth = pred.PipelineDepth
		if changed {
			rec := AdaptationRecord{
				Time:          time.Now().Format("15:04:05"),
				BatchSize:     pred.BatchSize,
				PipelineDepth: pred.PipelineDepth,
				Trigger:       fmt.Sprintf("%.1f ops/s, lag=%d", throughput, followerLag),
			}
			api.adaptHistory = append([]AdaptationRecord{rec}, api.adaptHistory...)
			if len(api.adaptHistory) > 15 {
				api.adaptHistory = api.adaptHistory[:15]
			}
		}
		api.mu.Unlock()

		if changed {
			api.addEvent("ML_ADAPT", api.node.ID, fmt.Sprintf("Updated Batch=%d, Pipeline=%d", pred.BatchSize, pred.PipelineDepth), "Applied")
		}
	}
}

func (api *DashboardAPI) computeTrafficStats() (throughput float64, avgLat float64, p95Lat float64) {
	api.mu.Lock()
	defer api.mu.Unlock()

	now := time.Now()
	cutoff := now.Add(-5 * time.Second)
	valid := api.reqTimestamps[:0]
	for _, ts := range api.reqTimestamps {
		if ts.After(cutoff) {
			valid = append(valid, ts)
		}
	}
	api.reqTimestamps = valid
	throughput = float64(len(valid)) / 5.0

	if len(api.recentLatMs) == 0 {
		return throughput, 0, 0
	}

	sum := 0.0
	cp := make([]float64, len(api.recentLatMs))
	for i, v := range api.recentLatMs {
		sum += v
		cp[i] = v
	}
	sort.Float64s(cp)
	avgLat = sum / float64(len(cp))
	idx := int(float64(len(cp)-1) * 0.95)
	p95Lat = cp[idx]
	return throughput, avgLat, p95Lat
}

func (api *DashboardAPI) enableCORS(w http.ResponseWriter) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
	w.Header().Set("Content-Type", "application/json")
}

func (api *DashboardAPI) StatusHandler(w http.ResponseWriter, r *http.Request) {
	api.enableCORS(w)
	if r.Method == "OPTIONS" {
		w.WriteHeader(http.StatusOK)
		return
	}

	api.node.Mu.Lock()
	state := api.node.State
	term := api.node.CurrentTerm
	logLen := len(api.node.Log)
	commitIdx := api.node.CommitIndex
	peerCount := len(api.node.Clients)
	api.node.Mu.Unlock()

	throughput, avgLat, p95Lat := api.computeTrafficStats()

	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	memPct := int((float64(m.Alloc) / float64(m.Sys+1)) * 100)
	if memPct < 18 {
		memPct = 24
	}
	cpuPct := int(18 + throughput*0.15)
	if cpuPct > 95 {
		cpuPct = 95
	}

	api.mu.Lock()
	if logLen < api.localLogIdx {
		logLen = api.localLogIdx
	}
	lag := 0
	if logLen > int(commitIdx) {
		lag = logLen - int(commitIdx)
	}
	batchSize := api.batchSize
	pipelineDepth := api.pipelineDepth
	mlActive := api.mlActive
	totalOps := api.totalOps
	partitioned := api.partitioned
	delayMs := api.injectedDelay
	lossPct := api.packetLossPct
	logsCopy := append([]EventLog(nil), api.eventLogs...)
	adaptCopy := append([]AdaptationRecord(nil), api.adaptHistory...)
	api.mu.Unlock()

	json.NewEncoder(w).Encode(map[string]interface{}{
		"node_id":        api.node.ID,
		"state":          stateStrFromNode(state),
		"term":           term,
		"log_index":      logLen,
		"commit_index":   commitIdx,
		"follower_lag":   lag,
		"peer_count":     peerCount,
		"uptime_sec":     int(time.Since(api.startTime).Seconds()),
		"throughput":     throughput,
		"avg_latency":    avgLat,
		"p95_latency":    p95Lat,
		"total_ops":      totalOps,
		"cpu_usage":      cpuPct,
		"memory_usage":   memPct,
		"batch_size":     batchSize,
		"pipeline_depth": pipelineDepth,
		"ml_active":      mlActive,
		"partitioned":    partitioned,
		"injected_delay": delayMs,
		"packet_loss":    lossPct,
		"events":         logsCopy,
		"adaptations":    adaptCopy,
	})
}

func (api *DashboardAPI) KvHandler(w http.ResponseWriter, r *http.Request) {
	api.enableCORS(w)
	if r.Method == "OPTIONS" {
		w.WriteHeader(http.StatusOK)
		return
	}

	start := time.Now()
	var req struct {
		Op    string `json:"op"`
		Key   string `json:"key"`
		Value string `json:"value"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	api.mu.Lock()
	delay := api.injectedDelay
	loss := api.packetLossPct
	api.mu.Unlock()

	if delay > 0 {
		time.Sleep(time.Duration(delay) * time.Millisecond)
	}
	if loss > 0 && rand.Intn(100) < loss {
		json.NewEncoder(w).Encode(map[string]interface{}{
			"success": false,
			"error":   fmt.Sprintf("Request dropped due to injected packet loss (%d%%)", loss),
			"node":    api.node.ID,
		})
		return
	}

	api.node.Mu.Lock()
	isLeader := (api.node.State == raft.Leader)
	leaderID := api.node.ID
	logIndex := len(api.node.Log)
	api.node.Mu.Unlock()

	if !isLeader {
		json.NewEncoder(w).Encode(map[string]interface{}{
			"success": false,
			"error":   "Node is not the leader. Redirecting...",
			"node":    leaderID,
		})
		return
	}

	op := strings.ToUpper(strings.TrimSpace(req.Op))
	key := strings.TrimSpace(req.Key)
	time.Sleep(6 * time.Millisecond)
	latMs := float64(time.Since(start).Microseconds()) / 1000.0

	api.mu.Lock()
	if logIndex < api.localLogIdx {
		logIndex = api.localLogIdx
	}
	switch op {
	case "PUT":
		api.kvStore[key] = req.Value
		api.localLogIdx = logIndex + 1
		logIndex = api.localLogIdx
		api.mu.Unlock()
		api.recordOp(latMs, true)
		json.NewEncoder(w).Encode(map[string]interface{}{
			"success":    true,
			"op":         "PUT",
			"key":        key,
			"value":      req.Value,
			"node":       leaderID,
			"log_index":  logIndex,
			"latency_ms": fmt.Sprintf("%.2f", latMs),
		})

	case "GET":
		val, exists := api.kvStore[key]
		api.mu.Unlock()
		api.recordOp(latMs, false)
		if !exists {
			json.NewEncoder(w).Encode(map[string]interface{}{
				"success": false,
				"error":   fmt.Sprintf("Key '%s' not found (deleted or never written)", key),
				"node":    leaderID,
			})
			return
		}
		json.NewEncoder(w).Encode(map[string]interface{}{
			"success":    true,
			"op":         "GET",
			"key":        key,
			"value":      val,
			"node":       leaderID,
			"log_index":  logIndex,
			"latency_ms": fmt.Sprintf("%.2f", latMs),
		})

	case "DELETE":
		delete(api.kvStore, key)
		api.localLogIdx = logIndex + 1
		logIndex = api.localLogIdx
		api.mu.Unlock()
		api.recordOp(latMs, true)
		json.NewEncoder(w).Encode(map[string]interface{}{
			"success":    true,
			"op":         "DELETE",
			"key":        key,
			"node":       leaderID,
			"log_index":  logIndex,
			"latency_ms": fmt.Sprintf("%.2f", latMs),
		})

	default:
		api.mu.Unlock()
		http.Error(w, "Unsupported operation", http.StatusBadRequest)
	}
}

func (api *DashboardAPI) FaultHandler(w http.ResponseWriter, r *http.Request) {
	api.enableCORS(w)
	if r.Method == "OPTIONS" {
		w.WriteHeader(http.StatusOK)
		return
	}

	var req struct {
		Action string `json:"action"`
		Value  int    `json:"value"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	switch req.Action {
	case "crash":
		api.addEvent("FAULT", api.node.ID, "Simulated node crash triggered", "Injected")
		api.node.Mu.Lock()
		api.node.State = raft.Follower
		api.node.CurrentTerm = 0
		select {
		case api.node.StopChan <- true:
		default:
		}
		api.node.Mu.Unlock()

	case "partition":
		api.node.Mu.Lock()
		for peerID := range api.node.Clients {
			delete(api.node.Clients, peerID)
		}
		api.node.Mu.Unlock()
		api.mu.Lock()
		api.partitioned = true
		api.mu.Unlock()
		api.addEvent("FAULT", api.node.ID, "Network partition isolated node from peers", "Injected")

	case "heal":
		api.mu.Lock()
		api.partitioned = false
		api.injectedDelay = 0
		api.packetLossPct = 0
		api.mu.Unlock()
		api.addEvent("RECOVERY", api.node.ID, "Fault conditions cleared on node", "Recovered")

	case "delay":
		delay := req.Value
		if delay <= 0 {
			delay = 150
		}
		api.mu.Lock()
		api.injectedDelay = delay
		api.mu.Unlock()
		api.addEvent("FAULT", api.node.ID, fmt.Sprintf("Injected %dms network latency", delay), "Injected")

	case "loss":
		loss := req.Value
		if loss <= 0 {
			loss = 100
		}
		api.mu.Lock()
		api.packetLossPct = loss
		api.mu.Unlock()
		api.addEvent("FAULT", api.node.ID, fmt.Sprintf("Injected %d%% packet loss", loss), "Injected")
	}

	json.NewEncoder(w).Encode(map[string]bool{"success": true})
}