package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

func main() {
	targetsSpec := flag.String("targets", "http://127.0.0.1:8081,http://127.0.0.1:8082,http://127.0.0.1:8083", "Comma-separated node HTTP base URLs")
	duration := flag.Duration("duration", 30*time.Minute, "Benchmark duration (e.g. 30m, 15s)")
	interval := flag.Duration("interval", 0, "Optional periodic checkpoint interval (e.g. 5m)")
	concurrency := flag.Int("concurrency", 8, "Number of concurrent worker goroutines")
	writePct := flag.Int("write-pct", 70, "Percentage of PUT writes (remainder are linearizable GET reads)")
	keySpace := flag.Int("keys", 200, "Key space size")
	dataDir := flag.String("data-dir", "data", "Cluster data directory for PID/disk measurements")
	flag.Parse()

	targets := strings.Split(*targetsSpec, ",")
	for i := range targets {
		targets[i] = strings.TrimRight(strings.TrimSpace(targets[i]), "/")
	}

	client := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        *concurrency * 2,
			MaxIdleConnsPerHost: *concurrency * 2,
		},
	}

	// Pre-populate baseline keys so read-heavy runs hit existing keys.
	for i := 0; i < *keySpace; i++ {
		body, _ := json.Marshal(map[string]string{"value": fmt.Sprintf("init-%d", i)})
		req, _ := http.NewRequest(http.MethodPut, fmt.Sprintf("%s/kv/bench:%d", targets[i%len(targets)], i), bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if resp, err := client.Do(req); err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
	}

	var (
		totalOps  atomic.Uint64
		writeOps  atomic.Uint64
		readOps   atomic.Uint64
		errOps    atomic.Uint64
		latMu     sync.Mutex
		latencies = make([]time.Duration, 0, 4096)
		intLat    = make([]time.Duration, 0, 4096)
	)

	stopAt := time.Now().Add(*duration)
	start := time.Now()
	doneCh := make(chan struct{})

	if *interval > 0 {
		go func() {
			ticker := time.NewTicker(*interval)
			defer ticker.Stop()
			var prevOps, prevErr uint64
			for {
				select {
				case <-doneCh:
					return
				case now := <-ticker.C:
					curOps := totalOps.Load()
					curErr := errOps.Load()
					deltaOps := (curOps - prevOps) - (curErr - prevErr)
					prevOps = curOps
					prevErr = curErr

					latMu.Lock()
					sample := intLat
					intLat = make([]time.Duration, 0, 4096)
					latMu.Unlock()

					avg, p95, p99, _ := computeStats(sample)
					fmt.Printf("[checkpoint %s] interval_throughput=%.2f ops/s, total_ops=%d, errors=%d, avg=%s, p95=%s, p99=%s\n",
						now.Sub(start).Round(time.Second),
						float64(deltaOps)/interval.Seconds(),
						curOps, curErr,
						avg.Round(100*time.Microsecond),
						p95.Round(100*time.Microsecond),
						p99.Round(100*time.Microsecond),
					)
					printResourceUsage(*dataDir)
				}
			}
		}()
	}

	var wg sync.WaitGroup
	for w := 0; w < *concurrency; w++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			localLat := make([]time.Duration, 0, 1024)
			i := 0
			for time.Now().Before(stopAt) {
				target := targets[(wid+i)%len(targets)]
				key := fmt.Sprintf("bench:%d", (wid*1000+i)%*keySpace)
				opStart := time.Now()
				var err error
				var status int

				if ((i*37 + wid*13) % 100) < *writePct {
					body, _ := json.Marshal(map[string]string{"value": fmt.Sprintf("v-%d-%d", wid, i)})
					req, _ := http.NewRequest(http.MethodPut, fmt.Sprintf("%s/kv/%s", target, key), bytes.NewReader(body))
					req.Header.Set("Content-Type", "application/json")
					resp, reqErr := client.Do(req)
					if reqErr != nil {
						err = reqErr
					} else {
						_, _ = io.Copy(io.Discard, resp.Body)
						_ = resp.Body.Close()
						status = resp.StatusCode
					}
					writeOps.Add(1)
				} else {
					resp, reqErr := client.Get(fmt.Sprintf("%s/kv/%s", target, key))
					if reqErr != nil {
						err = reqErr
					} else {
						_, _ = io.Copy(io.Discard, resp.Body)
						_ = resp.Body.Close()
						status = resp.StatusCode
					}
					readOps.Add(1)
				}

				elapsed := time.Since(opStart)
				totalOps.Add(1)
				if err != nil || (status != http.StatusOK && status != http.StatusNotFound) {
					errOps.Add(1)
				} else {
					localLat = append(localLat, elapsed)
					if *interval > 0 {
						latMu.Lock()
						intLat = append(intLat, elapsed)
						latMu.Unlock()
					}
				}
				i++
			}
			latMu.Lock()
			latencies = append(latencies, localLat...)
			latMu.Unlock()
		}(w)
	}

	wg.Wait()
	close(doneCh)
	elapsed := time.Since(start)

	avg, p95, p99, maxLat := computeStats(latencies)
	okOps := totalOps.Load() - errOps.Load()
	throughput := float64(okOps) / elapsed.Seconds()

	fmt.Printf("\n=== RaftKV Benchmark Results ===\n")
	fmt.Printf("Duration:       %s\n", elapsed.Round(time.Millisecond))
	fmt.Printf("Concurrency:    %d workers (%d%% writes / %d%% reads)\n", *concurrency, *writePct, 100-*writePct)
	fmt.Printf("Total Ops:      %d (writes=%d, reads=%d, errors=%d)\n", totalOps.Load(), writeOps.Load(), readOps.Load(), errOps.Load())
	fmt.Printf("Throughput:     %.2f ops/sec\n", throughput)
	fmt.Printf("Latency Avg:    %s\n", avg.Round(100*time.Microsecond))
	fmt.Printf("Latency P95:    %s\n", p95.Round(100*time.Microsecond))
	fmt.Printf("Latency P99:    %s\n", p99.Round(100*time.Microsecond))
	fmt.Printf("Latency Max:    %s\n", maxLat.Round(100*time.Microsecond))

	printResourceUsage(*dataDir)
}

func computeStats(latencies []time.Duration) (avg, p95, p99, maxLat time.Duration) {
	n := len(latencies)
	if n == 0 {
		return 0, 0, 0, 0
	}
	cp := make([]time.Duration, n)
	copy(cp, latencies)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	var sum time.Duration
	for _, d := range cp {
		sum += d
	}
	return sum / time.Duration(n), cp[int(float64(n-1)*0.95)], cp[int(float64(n-1)*0.99)], cp[n-1]
}

func printResourceUsage(dataDir string) {
	pidFiles, _ := filepath.Glob(filepath.Join(dataDir, "pids", "*.pid"))
	if len(pidFiles) == 0 {
		return
	}
	sort.Strings(pidFiles)
	fmt.Printf("=== Node Resource Usage ===\n")
	for _, pf := range pidFiles {
		node := strings.TrimSuffix(filepath.Base(pf), ".pid")
		raw, err := os.ReadFile(pf)
		if err != nil {
			continue
		}
		pid := strings.TrimSpace(string(raw))
		out, err := exec.Command("ps", "-p", pid, "-o", "%cpu=,rss=").Output()
		cpuStr, rssStr := "n/a", "n/a"
		if err == nil {
			fields := strings.Fields(string(out))
			if len(fields) == 2 {
				cpuStr = fields[0] + "%"
				if kb, convErr := strconv.ParseFloat(fields[1], 64); convErr == nil {
					rssStr = fmt.Sprintf("%.2f MB", kb/1024.0)
				}
			}
		}
		dbPath := filepath.Join(dataDir, node, "raftkv.db")
		dbSize := "n/a"
		if st, err := os.Stat(dbPath); err == nil {
			dbSize = fmt.Sprintf("%.2f MB", float64(st.Size())/(1024.0*1024.0))
		}
		fmt.Printf("%s (PID %s): CPU=%s, RSS=%s, BoltDB=%s\n", node, pid, cpuStr, rssStr, dbSize)
	}
}
