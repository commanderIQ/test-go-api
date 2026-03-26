package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"runtime"
	"sync"
	"time"
)

// ---------- state (guarded by mu) ----------

var (
	mu           sync.RWMutex
	activeFault  string // "", "crash", "oom", "probe", "error"
	logLevel     string = "info"
	memBallast   [][]byte
	errorTicker  *time.Ticker
	errorStop    chan struct{}
)

func main() {
	mux := http.NewServeMux()

	// Health probes — K8s liveness & readiness
	mux.HandleFunc("GET /healthz", handleHealth)
	mux.HandleFunc("GET /readyz", handleHealth)

	// Dummy business logic
	mux.HandleFunc("GET /api/orders", handleListOrders)
	mux.HandleFunc("POST /api/orders", handleCreateOrder)

	// Fault injection control
	mux.HandleFunc("POST /fault/inject", handleFaultInject)
	mux.HandleFunc("POST /fault/clear", handleFaultClear)

	// Logging control
	mux.HandleFunc("POST /logging", handleLogging)

	// Status
	mux.HandleFunc("GET /status", handleStatus)

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	logJSON("info", "server starting", map[string]any{"port": port})
	if err := http.ListenAndServe(":"+port, mux); err != nil {
		log.Fatalf("server failed: %v", err)
	}
}

// ──────────────────────────────────────────────
// Health
// ──────────────────────────────────────────────

func handleHealth(w http.ResponseWriter, r *http.Request) {
	mu.RLock()
	fault := activeFault
	mu.RUnlock()

	if fault == "probe" {
		logJSON("error", "health check failing — probe fault active", nil)
		http.Error(w, `{"status":"unhealthy","reason":"probe_fault_active"}`, http.StatusServiceUnavailable)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// ──────────────────────────────────────────────
// Business logic (intentionally simple)
// ──────────────────────────────────────────────

var sampleOrders = []map[string]any{
	{"id": 1, "item": "widget-a", "qty": 10, "status": "shipped"},
	{"id": 2, "item": "widget-b", "qty": 5, "status": "pending"},
	{"id": 3, "item": "gadget-x", "qty": 2, "status": "processing"},
}

func handleListOrders(w http.ResponseWriter, r *http.Request) {
	maybeCrash()
	logJSON("info", "listing orders", map[string]any{"count": len(sampleOrders)})
	writeJSON(w, http.StatusOK, sampleOrders)
}

func handleCreateOrder(w http.ResponseWriter, r *http.Request) {
	maybeCrash()

	var body map[string]any
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		logJSON("warn", "invalid request body", map[string]any{"error": err.Error()})
		http.Error(w, `{"error":"invalid json"}`, http.StatusBadRequest)
		return
	}
	body["id"] = len(sampleOrders) + 1
	body["status"] = "pending"
	logJSON("info", "order created", map[string]any{"order": body})
	writeJSON(w, http.StatusCreated, body)
}

// maybeCrash panics if the crash fault is active — simulates a nil-map
// access bug that a developer might accidentally introduce.
func maybeCrash() {
	mu.RLock()
	fault := activeFault
	mu.RUnlock()

	if fault == "crash" {
		logJSON("error", "unexpected nil pointer in order processing pipeline", map[string]any{
			"component": "order_handler",
			"hint":      "orderCache was not initialised before use",
		})
		// Simulate a real nil-map panic — this is the "bug" the AI agent should find
		var m map[string]string
		_ = m["key"] // nil map read won't panic, but assignment will:
		m["key"] = "boom"
	}
}

// ──────────────────────────────────────────────
// Fault injection
// ──────────────────────────────────────────────

func handleFaultInject(w http.ResponseWriter, r *http.Request) {
	faultType := r.URL.Query().Get("type")

	mu.Lock()
	defer mu.Unlock()

	// Clear previous fault side-effects
	clearFaultLocked()

	switch faultType {
	case "crash":
		activeFault = "crash"
		logJSON("warn", "fault injected: crash — next business request will panic", nil)

	case "oom":
		activeFault = "oom"
		logJSON("warn", "fault injected: oom — allocating memory until killed", nil)
		go allocateUntilOOM()

	case "probe":
		activeFault = "probe"
		logJSON("warn", "fault injected: probe — health endpoints will return 503", nil)

	case "error":
		activeFault = "error"
		errorStop = make(chan struct{})
		errorTicker = time.NewTicker(500 * time.Millisecond)
		logJSON("warn", "fault injected: error — continuous error logging started", nil)
		go emitErrors()

	default:
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error":   "unknown fault type",
			"allowed": "crash, oom, probe, error",
		})
		return
	}

	writeJSON(w, http.StatusOK, map[string]string{"fault": faultType, "status": "active"})
}

func handleFaultClear(w http.ResponseWriter, r *http.Request) {
	mu.Lock()
	clearFaultLocked()
	activeFault = ""
	mu.Unlock()

	logJSON("info", "all faults cleared", nil)
	writeJSON(w, http.StatusOK, map[string]string{"status": "cleared"})
}

func clearFaultLocked() {
	if errorTicker != nil {
		errorTicker.Stop()
		close(errorStop)
		errorTicker = nil
		errorStop = nil
	}
	memBallast = nil
	runtime.GC()
}

// allocateUntilOOM grows memory in 10MB chunks until the pod is OOMKilled.
func allocateUntilOOM() {
	for i := 0; ; i++ {
		chunk := make([]byte, 10*1024*1024) // 10 MB
		for j := range chunk {
			chunk[j] = byte(i)
		}
		mu.Lock()
		memBallast = append(memBallast, chunk)
		mu.Unlock()
		logJSON("error", "memory pressure increasing", map[string]any{
			"allocated_mb": (i + 1) * 10,
			"component":    "memory_manager",
		})
		time.Sleep(200 * time.Millisecond)
	}
}

// emitErrors logs continuous errors to exercise the log pipeline.
func emitErrors() {
	mu.RLock()
	stop := errorStop
	ticker := errorTicker
	mu.RUnlock()

	if stop == nil || ticker == nil {
		return
	}

	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			logJSON("error", "connection refused to downstream payment-service", map[string]any{
				"component":  "order_handler",
				"downstream": "payment-service:443",
				"retry":      3,
			})
		}
	}
}

// ──────────────────────────────────────────────
// Logging control
// ──────────────────────────────────────────────

func handleLogging(w http.ResponseWriter, r *http.Request) {
	level := r.URL.Query().Get("level")
	switch level {
	case "debug", "info", "error", "off":
		mu.Lock()
		logLevel = level
		mu.Unlock()
		logJSON("info", "log level changed", map[string]any{"level": level})
		writeJSON(w, http.StatusOK, map[string]string{"log_level": level})
	default:
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error":   "invalid level",
			"allowed": "debug, info, error, off",
		})
	}
}

// ──────────────────────────────────────────────
// Status
// ──────────────────────────────────────────────

func handleStatus(w http.ResponseWriter, r *http.Request) {
	mu.RLock()
	defer mu.RUnlock()

	var memStats runtime.MemStats
	runtime.ReadMemStats(&memStats)

	writeJSON(w, http.StatusOK, map[string]any{
		"active_fault":   activeFault,
		"log_level":      logLevel,
		"alloc_mb":       memStats.Alloc / 1024 / 1024,
		"goroutines":     runtime.NumGoroutine(),
	})
}

// ──────────────────────────────────────────────
// Helpers
// ──────────────────────────────────────────────

func logJSON(level, msg string, fields map[string]any) {
	mu.RLock()
	current := logLevel
	mu.RUnlock()

	if current == "off" {
		return
	}
	// Respect level hierarchy: debug < info < error
	if current == "error" && level != "error" {
		return
	}
	if current == "info" && level == "debug" {
		return
	}

	entry := map[string]any{
		"ts":      time.Now().UTC().Format(time.RFC3339Nano),
		"level":   level,
		"msg":     msg,
		"service": "test-go-api",
	}
	for k, v := range fields {
		entry[k] = v
	}
	data, _ := json.Marshal(entry)
	fmt.Fprintln(os.Stdout, string(data))
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}
