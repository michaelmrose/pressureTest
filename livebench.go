package main

import (
	"bufio"
	"context"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var verbose bool

func debugf(format string, args ...any) {
	if verbose {
		fmt.Fprintf(os.Stderr, format, args...)
	}
}

type Config struct {
	BaseURL                    string
	Token                      string
	Mode                       string
	Stores                     int
	HelpersPerStore            int
	MaxActiveCustomersPerStore int
	MaxOpenTasksPerStore       int
	CustomerDisposeRetentionMS int
	FragmentTTLMS              int
	CacheEnabled               bool
	SingleflightEnabled        bool
	Seed                       int64

	Warmup                    time.Duration
	Duration                  time.Duration
	Drain                     time.Duration
	CustomerArrivalEvery      time.Duration
	CustomerRequestDelay      time.Duration
	HelperTakeEvery           time.Duration
	HelperDispositionEvery    time.Duration
	FragmentJitter            time.Duration
	HTTPTimeout               time.Duration
	CustomerStreamTTL         time.Duration
	CustomerStreamOpenTimeout time.Duration
	FetchFragments            bool
	DeliveryGate              string
	OutputRoot                string
}

type ClientConfigJSON struct {
	BaseURL                    string `json:"base_url"`
	TokenSupplied              bool   `json:"token_supplied"`
	Mode                       string `json:"mode"`
	Stores                     int    `json:"stores"`
	HelpersPerStore            int    `json:"helpers_per_store"`
	MaxActiveCustomersPerStore int    `json:"max_active_customers_per_store"`
	MaxOpenTasksPerStore       int    `json:"max_open_tasks_per_store"`
	CustomerDisposeRetentionMS int    `json:"customer_dispose_retention_ms"`
	FragmentTTLMS              int    `json:"fragment_ttl_ms"`
	CacheEnabled               bool   `json:"cache_enabled"`
	SingleflightEnabled        bool   `json:"singleflight_enabled"`
	Seed                       int64  `json:"seed"`

	Warmup                    string `json:"warmup"`
	Duration                  string `json:"duration"`
	Drain                     string `json:"drain"`
	CustomerArrivalEvery      string `json:"customer_arrival_every"`
	CustomerRequestDelay      string `json:"customer_request_delay"`
	HelperTakeEvery           string `json:"helper_take_every"`
	HelperDispositionEvery    string `json:"helper_disposition_every"`
	FragmentJitter            string `json:"fragment_jitter"`
	HTTPTimeout               string `json:"http_timeout"`
	CustomerStreamTTL         string `json:"customer_stream_ttl"`
	CustomerStreamOpenTimeout string `json:"customer_stream_open_timeout"`
	FetchFragments            bool   `json:"fetch_fragments"`
	DeliveryGate              string `json:"delivery_gate"`
	OutputRoot                string `json:"output_root"`
}

func (cfg Config) JSON() ClientConfigJSON {
	return ClientConfigJSON{
		BaseURL:                    cfg.BaseURL,
		TokenSupplied:              cfg.Token != "",
		Mode:                       cfg.Mode,
		Stores:                     cfg.Stores,
		HelpersPerStore:            cfg.HelpersPerStore,
		MaxActiveCustomersPerStore: cfg.MaxActiveCustomersPerStore,
		MaxOpenTasksPerStore:       cfg.MaxOpenTasksPerStore,
		CustomerDisposeRetentionMS: cfg.CustomerDisposeRetentionMS,
		FragmentTTLMS:              cfg.FragmentTTLMS,
		CacheEnabled:               cfg.CacheEnabled,
		SingleflightEnabled:        cfg.SingleflightEnabled,
		Seed:                       cfg.Seed,
		Warmup:                     cfg.Warmup.String(),
		Duration:                   cfg.Duration.String(),
		Drain:                      cfg.Drain.String(),
		CustomerArrivalEvery:       cfg.CustomerArrivalEvery.String(),
		CustomerRequestDelay:       cfg.CustomerRequestDelay.String(),
		HelperTakeEvery:            cfg.HelperTakeEvery.String(),
		HelperDispositionEvery:     cfg.HelperDispositionEvery.String(),
		FragmentJitter:             cfg.FragmentJitter.String(),
		HTTPTimeout:                cfg.HTTPTimeout.String(),
		CustomerStreamTTL:          cfg.CustomerStreamTTL.String(),
		FetchFragments:             cfg.FetchFragments,
		OutputRoot:                 cfg.OutputRoot,
	}
}

type ActionResponse struct {
	Status         string `json:"status"`
	Action         string `json:"action"`
	Reason         string `json:"reason"`
	Message        string `json:"message"`
	StoreID        string `json:"store-id"`
	CustomerID     string `json:"customer-id"`
	HelperID       string `json:"helper-id"`
	TaskID         string `json:"task-id"`
	ExpectedEvents int64  `json:"expected-events"`
}

type ActionStats struct {
	attempts   atomic.Int64
	successes  atomic.Int64
	rejections atomic.Int64
	httpErrors atomic.Int64
	netErrors  atomic.Int64
	decodeErrs atomic.Int64

	mu  sync.Mutex
	lat []time.Duration
}

func (s *ActionStats) addLatency(d time.Duration) {
	s.mu.Lock()
	s.lat = append(s.lat, d)
	s.mu.Unlock()
}

func (s *ActionStats) snapshot() ActionSnapshot {
	s.mu.Lock()
	lat := append([]time.Duration(nil), s.lat...)
	s.mu.Unlock()

	attempts := s.attempts.Load()
	bad := s.httpErrors.Load() + s.netErrors.Load() + s.decodeErrs.Load()

	return ActionSnapshot{
		Attempts:   attempts,
		Successes:  s.successes.Load(),
		Rejections: s.rejections.Load(),
		HTTPErrors: s.httpErrors.Load(),
		NetErrors:  s.netErrors.Load(),
		DecodeErrs: s.decodeErrs.Load(),
		ErrorRate:  rate(bad, attempts),
		AvgMS:      ms(avg(lat)),
		P50MS:      ms(percentile(lat, 0.50)),
		P95MS:      ms(percentile(lat, 0.95)),
		P99MS:      ms(percentile(lat, 0.99)),
	}
}

type ActionSnapshot struct {
	Attempts   int64   `json:"attempts"`
	Successes  int64   `json:"successes"`
	Rejections int64   `json:"rejections"`
	HTTPErrors int64   `json:"http_errors"`
	NetErrors  int64   `json:"network_errors"`
	DecodeErrs int64   `json:"decode_errors"`
	ErrorRate  float64 `json:"error_rate"`
	AvgMS      float64 `json:"avg_ms"`
	P50MS      float64 `json:"p50_ms"`
	P95MS      float64 `json:"p95_ms"`
	P99MS      float64 `json:"p99_ms"`
}

type RunStats struct {
	connectionsAttempted atomic.Int64
	connectionsOpen      atomic.Int64
	connectionErrors     atomic.Int64
	sseEvents            atomic.Int64
	expectedEvents       atomic.Int64

	arrivals     ActionStats
	requests     ActionStats
	takes        ActionStats
	dispositions ActionStats
	fragments    ActionStats
}

type Summary struct {
	Mode                       string `json:"mode"`
	Stores                     int    `json:"stores"`
	HelpersPerStore            int    `json:"helpers_per_store"`
	MaxActiveCustomersPerStore int    `json:"max_active_customers_per_store"`
	DeliveryGate               string `json:"delivery_gate"`

	ConnectionsAttempted int64 `json:"connections_attempted"`
	ConnectionsOpen      int64 `json:"connections_open"`
	ConnectionErrors     int64 `json:"connection_errors"`

	ExpectedSSEEvents         int64   `json:"expected_sse_events"`
	ActualSSEEvents           int64   `json:"actual_sse_events"`
	CoalescedOrRelievedEvents int64   `json:"coalesced_or_relieved_events"`
	EventDeliveryRatio        float64 `json:"event_delivery_ratio"`

	Arrivals     ActionSnapshot `json:"arrivals"`
	Requests     ActionSnapshot `json:"requests"`
	Takes        ActionSnapshot `json:"takes"`
	Dispositions ActionSnapshot `json:"dispositions"`
	Fragments    ActionSnapshot `json:"fragments"`

	Status        string   `json:"status"`
	FailureKind   string   `json:"failure_kind,omitempty"`
	FailureReason string   `json:"failure_reason,omitempty"`
	Observations  []string `json:"observations,omitempty"`
	ResultDir     string   `json:"result_dir"`
}

type StreamSpec struct {
	Role       string
	StoreID    string
	HelperID   string
	CustomerID string
	WatchQueue bool
}

func validDeliveryGate(value string) string {
	switch value {
	case "operational", "exact", "none":
		return value
	case "":
		return "operational"
	default:
		return "operational"
	}
}

func storeID(i int) string {
	return fmt.Sprintf("store-%d", i)
}

func helperID(store string, i int) string {
	return fmt.Sprintf("helper-%s-%d", store, i)
}

func fullURL(base, path string) string {
	if !strings.HasPrefix(base, "http://") && !strings.HasPrefix(base, "https://") {
		base = "http://" + base
	}
	return strings.TrimRight(base, "/") + "/" + strings.TrimLeft(path, "/")
}

func addHeaders(req *http.Request, cfg Config) {
	req.Header.Set("User-Agent", "gesso-livebench/0.2")
	if cfg.Token != "" {
		req.Header.Set("Authorization", "Bearer "+cfg.Token)
	}
}

func httpClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout: timeout,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
		Transport: &http.Transport{
			MaxIdleConns:        100000,
			MaxIdleConnsPerHost: 100000,
		},
	}
}

func sseHTTPClient() *http.Client {
	return &http.Client{
		Timeout: 0,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
		Transport: &http.Transport{
			MaxIdleConns:        100000,
			MaxIdleConnsPerHost: 100000,
			DisableCompression:  true,
		},
	}
}

func formPost(ctx context.Context, c *http.Client, cfg Config, path string, vals url.Values, out any) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, fullURL(cfg.BaseURL, path), strings.NewReader(vals.Encode()))
	if err != nil {
		return 0, nil, err
	}
	addHeaders(req, cfg)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	res, err := c.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer res.Body.Close()

	body, _ := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	if out != nil && res.StatusCode >= 200 && res.StatusCode < 300 {
		if err := json.Unmarshal(body, out); err != nil {
			return res.StatusCode, body, err
		}
	}
	return res.StatusCode, body, nil
}

func getJSON(ctx context.Context, c *http.Client, cfg Config, path string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fullURL(cfg.BaseURL, path), nil)
	if err != nil {
		return err
	}
	addHeaders(req, cfg)

	res, err := c.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()

	body, _ := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return fmt.Errorf("GET %s failed status=%d body=%q", path, res.StatusCode, string(body))
	}
	return json.Unmarshal(body, out)
}

func resetBackend(ctx context.Context, c *http.Client, cfg Config) (map[string]any, error) {
	vals := url.Values{}
	vals.Set("mode", cfg.Mode)
	vals.Set("stores", strconv.Itoa(cfg.Stores))
	vals.Set("helpers-per-store", strconv.Itoa(cfg.HelpersPerStore))
	vals.Set("max-active-customers-per-store", strconv.Itoa(cfg.MaxActiveCustomersPerStore))
	vals.Set("max-open-tasks-per-store", strconv.Itoa(cfg.MaxOpenTasksPerStore))
	vals.Set("customer-dispose-retention-ms", strconv.Itoa(cfg.CustomerDisposeRetentionMS))
	vals.Set("fragment-ttl-ms", strconv.Itoa(cfg.FragmentTTLMS))
	vals.Set("cache-enabled", strconv.FormatBool(cfg.CacheEnabled))
	vals.Set("singleflight-enabled", strconv.FormatBool(cfg.SingleflightEnabled))
	vals.Set("seed", strconv.FormatInt(cfg.Seed, 10))

	var out map[string]any
	status, body, err := formPost(ctx, c, cfg, "/api/livebench/reset", vals, &out)
	if err != nil {
		return nil, err
	}
	if status < 200 || status >= 300 {
		return nil, fmt.Errorf("reset failed status=%d body=%q", status, string(body))
	}
	return out, nil
}

func staticStreamSpecs(cfg Config) []StreamSpec {
	var specs []StreamSpec

	for s := 0; s < cfg.Stores; s++ {
		sid := storeID(s)

		switch cfg.Mode {
		case "helper-personal":
			for h := 0; h < cfg.HelpersPerStore; h++ {
				specs = append(specs, StreamSpec{
					Role:     "helper",
					StoreID:  sid,
					HelperID: helperID(sid, h),
				})
			}

		case "helper-queue":
			for h := 0; h < cfg.HelpersPerStore; h++ {
				specs = append(specs, StreamSpec{
					Role:       "helper",
					StoreID:    sid,
					HelperID:   helperID(sid, h),
					WatchQueue: true,
				})
			}

		case "mixed":
			for h := 0; h < cfg.HelpersPerStore; h++ {
				specs = append(specs, StreamSpec{
					Role:       "helper",
					StoreID:    sid,
					HelperID:   helperID(sid, h),
					WatchQueue: true,
				})
				specs = append(specs, StreamSpec{
					Role:     "helper",
					StoreID:  sid,
					HelperID: helperID(sid, h),
				})
			}
		}
	}

	return specs
}

func streamPath(spec StreamSpec) string {
	q := url.Values{}

	switch spec.Role {
	case "helper":
		q.Set("helper-id", spec.HelperID)
		if spec.WatchQueue {
			q.Set("watch-queue", "true")
		}
		return "/api/livebench/stream/helper?" + q.Encode()

	case "customer":
		q.Set("customer-id", spec.CustomerID)
		return "/api/livebench/stream/customer?" + q.Encode()

	default:
		return ""
	}
}

func fragmentPath(spec StreamSpec) string {
	q := url.Values{}

	switch spec.Role {
	case "helper":
		q.Set("helper-id", spec.HelperID)
		if spec.WatchQueue {
			q.Set("watch-queue", "true")
		}
		return "/api/livebench/fragment/helper?" + q.Encode()

	case "customer":
		q.Set("customer-id", spec.CustomerID)
		return "/api/livebench/fragment/customer?" + q.Encode()

	default:
		return ""
	}
}

func newRand(seed int64, salt int64) *rand.Rand {
	return rand.New(rand.NewSource(seed + salt*7919))
}

func sleepRandom(ctx context.Context, r *rand.Rand, max time.Duration) bool {
	if max <= 0 {
		return true
	}
	d := time.Duration(r.Int63n(int64(max)))
	t := time.NewTimer(d)
	defer t.Stop()

	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

func sleepDuration(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return true
	}
	t := time.NewTimer(d)
	defer t.Stop()

	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

func pacedLoop(ctx context.Context, r *rand.Rand, every time.Duration, fn func()) {
	if every <= 0 {
		return
	}

	if !sleepRandom(ctx, r, every) {
		return
	}

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		fn()

		jitter := every / 2
		sleepFor := every
		if jitter > 0 {
			sleepFor = every - jitter + time.Duration(r.Int63n(int64(jitter*2)))
			if sleepFor < time.Millisecond {
				sleepFor = time.Millisecond
			}
		}

		if !sleepDuration(ctx, sleepFor) {
			return
		}
	}
}

func previewBody(body []byte) string {
	const limit = 512
	if len(body) <= limit {
		return string(body)
	}
	return string(body[:limit]) + "..."
}

func fetchFragment(ctx context.Context, c *http.Client, cfg Config, stats *RunStats, spec StreamSpec, r *rand.Rand) {
	if !cfg.FetchFragments {
		return
	}

	if !sleepRandom(ctx, r, cfg.FragmentJitter) {
		return
	}

	path := fragmentPath(spec)
	if path == "" {
		return
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fullURL(cfg.BaseURL, path), nil)
	if err != nil {
		stats.fragments.netErrors.Add(1)
		return
	}
	addHeaders(req, cfg)

	start := time.Now()
	res, err := c.Do(req)
	elapsed := time.Since(start)

	stats.fragments.attempts.Add(1)
	stats.fragments.addLatency(elapsed)

	if err != nil {
		stats.fragments.netErrors.Add(1)
		debugf("fragment request error path=%s err=%v\n", path, err)
		return
	}
	defer res.Body.Close()

	body, readErr := io.ReadAll(io.LimitReader(res.Body, 64*1024))
	if readErr != nil {
		stats.fragments.netErrors.Add(1)
		debugf("fragment read error path=%s status=%d err=%v\n", path, res.StatusCode, readErr)
		return
	}

	if res.StatusCode < 200 || res.StatusCode >= 300 {
		stats.fragments.httpErrors.Add(1)
		debugf("fragment failed path=%s status=%d bytes=%d body=%q\n", path, res.StatusCode, len(body), previewBody(body))
		return
	}

	if len(body) == 0 {
		stats.fragments.decodeErrs.Add(1)
		debugf("fragment empty body path=%s status=%d\n", path, res.StatusCode)
		return
	}

	stats.fragments.successes.Add(1)
}

func readSSE(ctx context.Context, normal *http.Client, cfg Config, stats *RunStats, spec StreamSpec, body io.Reader, fragWG *sync.WaitGroup, r *rand.Rand) {
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)

	hadEvent := false

	for scanner.Scan() {
		select {
		case <-ctx.Done():
			return
		default:
		}

		line := scanner.Text()

		if line == "" {
			if hadEvent {
				stats.sseEvents.Add(1)

				fragWG.Add(1)
				go func(spec StreamSpec) {
					defer fragWG.Done()
					fetchFragment(ctx, normal, cfg, stats, spec, r)
				}(spec)

				hadEvent = false
			}
			continue
		}

		if strings.HasPrefix(line, ":") {
			continue
		}

		if strings.HasPrefix(line, "event:") || strings.HasPrefix(line, "data:") {
			hadEvent = true
		}
	}

	if err := scanner.Err(); err != nil && ctx.Err() == nil {
		debugf("sse scanner error: %v\n", err)
	}
}

func signalOpened(opened chan<- bool, ok bool) {
	if opened == nil {
		return
	}
	select {
	case opened <- ok:
	default:
	}
}

func openStream(ctx context.Context, streamClient *http.Client, normal *http.Client, cfg Config, stats *RunStats, spec StreamSpec, wg *sync.WaitGroup, fragWG *sync.WaitGroup, salt int64, opened chan<- bool) {
	defer wg.Done()

	stats.connectionsAttempted.Add(1)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fullURL(cfg.BaseURL, streamPath(spec)), nil)
	if err != nil {
		stats.connectionErrors.Add(1)
		signalOpened(opened, false)
		return
	}
	addHeaders(req, cfg)
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Cache-Control", "no-cache")

	res, err := streamClient.Do(req)
	if err != nil {
		stats.connectionErrors.Add(1)
		signalOpened(opened, false)
		debugf("sse connect error: %v\n", err)
		return
	}

	if res.StatusCode != 200 {
		stats.connectionErrors.Add(1)
		msg, _ := io.ReadAll(io.LimitReader(res.Body, 512))
		res.Body.Close()
		signalOpened(opened, false)
		debugf("sse connect failed status=%d body=%q\n", res.StatusCode, string(msg))
		return
	}

	stats.connectionsOpen.Add(1)
	signalOpened(opened, true)

	r := newRand(cfg.Seed, salt)
	readSSE(ctx, normal, cfg, stats, spec, res.Body, fragWG, r)
	res.Body.Close()
}

func postAction(ctx context.Context, c *http.Client, cfg Config, path string, vals url.Values, stat *ActionStats, run *RunStats) (ActionResponse, bool) {
	var out ActionResponse

	start := time.Now()
	status, body, err := formPost(ctx, c, cfg, path, vals, &out)
	elapsed := time.Since(start)

	stat.attempts.Add(1)
	stat.addLatency(elapsed)

	if err != nil {
		stat.netErrors.Add(1)
		debugf("action net error path=%s err=%v\n", path, err)
		return out, false
	}

	if status < 200 || status >= 300 {
		stat.httpErrors.Add(1)
		debugf("action http error path=%s status=%d body=%q\n", path, status, string(body))
		return out, false
	}

	if out.Status == "" {
		stat.decodeErrs.Add(1)
		debugf("action decode/empty response path=%s body=%q\n", path, string(body))
		return out, false
	}

	run.expectedEvents.Add(out.ExpectedEvents)

	switch out.Status {
	case "ok":
		stat.successes.Add(1)
		return out, true

	case "rejected":
		stat.rejections.Add(1)
		return out, false

	default:
		stat.rejections.Add(1)
		return out, false
	}
}

func openCustomerStream(parent context.Context, cfg Config, stats *RunStats, streamClient *http.Client, normal *http.Client, spec StreamSpec, wg *sync.WaitGroup, fragWG *sync.WaitGroup, salt int64) <-chan bool {
	ctx := parent
	cancel := func() {}

	if cfg.CustomerStreamTTL > 0 {
		ctx, cancel = context.WithTimeout(parent, cfg.CustomerStreamTTL)
	}

	opened := make(chan bool, 1)

	wg.Add(1)
	go func() {
		defer cancel()
		openStream(ctx, streamClient, normal, cfg, stats, spec, wg, fragWG, salt, opened)
	}()

	return opened
}

func modeUsesCustomerStreams(mode string) bool {
	return mode == "customer-lifecycle" || mode == "mixed"
}

func arrivalLoop(ctx context.Context, cfg Config, stats *RunStats, normal *http.Client, streamClient *http.Client, wg *sync.WaitGroup, fragWG *sync.WaitGroup, storeIdx int) {
	r := newRand(cfg.Seed, int64(1000+storeIdx))
	sid := storeID(storeIdx)

	pacedLoop(ctx, r, cfg.CustomerArrivalEvery, func() {
		vals := url.Values{}
		vals.Set("store-id", sid)

		arrival, ok := postAction(ctx, normal, cfg, "/api/livebench/customer/arrive", vals, &stats.arrivals, stats)
		if !ok || arrival.CustomerID == "" {
			return
		}

		if modeUsesCustomerStreams(cfg.Mode) {
			opened := openCustomerStream(
				ctx,
				cfg,
				stats,
				streamClient,
				normal,
				StreamSpec{
					Role:       "customer",
					StoreID:    sid,
					CustomerID: arrival.CustomerID,
				},
				wg,
				fragWG,
				int64(200000+storeIdx),
			)

			if cfg.CustomerStreamOpenTimeout > 0 {
				openCtx, cancel := context.WithTimeout(ctx, cfg.CustomerStreamOpenTimeout)
				select {
				case ok := <-opened:
					if !ok {
						cancel()
						return
					}
				case <-openCtx.Done():
					debugf("customer stream open timeout customer=%s\n", arrival.CustomerID)
					cancel()
					return
				}
				cancel()
			}
		}

		if !sleepDuration(ctx, cfg.CustomerRequestDelay) {
			return
		}

		reqVals := url.Values{}
		reqVals.Set("store-id", sid)
		reqVals.Set("customer-id", arrival.CustomerID)

		postAction(ctx, normal, cfg, "/api/livebench/request", reqVals, &stats.requests, stats)
	})
}

func takeLoop(ctx context.Context, cfg Config, stats *RunStats, normal *http.Client, storeIdx int) {
	r := newRand(cfg.Seed, int64(3000+storeIdx))
	sid := storeID(storeIdx)

	pacedLoop(ctx, r, cfg.HelperTakeEvery, func() {
		vals := url.Values{}
		vals.Set("store-id", sid)

		postAction(ctx, normal, cfg, "/api/livebench/take", vals, &stats.takes, stats)
	})
}

func dispositionLoop(ctx context.Context, cfg Config, stats *RunStats, normal *http.Client, storeIdx int) {
	r := newRand(cfg.Seed, int64(4000+storeIdx))
	sid := storeID(storeIdx)

	pacedLoop(ctx, r, cfg.HelperDispositionEvery, func() {
		vals := url.Values{}
		vals.Set("store-id", sid)
		vals.Set("status", "completed")

		postAction(ctx, normal, cfg, "/api/livebench/disposition", vals, &stats.dispositions, stats)
	})
}

func run(cfg Config) Summary {
	stats := &RunStats{}
	normal := httpClient(cfg.HTTPTimeout)
	streamClient := sseHTTPClient()

	total := cfg.Warmup + cfg.Duration + cfg.Drain
	ctx, cancel := context.WithTimeout(context.Background(), total)
	defer cancel()

	var wg sync.WaitGroup
	var fragWG sync.WaitGroup

	for i, spec := range staticStreamSpecs(cfg) {
		wg.Add(1)
		go openStream(ctx, streamClient, normal, cfg, stats, spec, &wg, &fragWG, int64(i+1), nil)
	}

	time.Sleep(cfg.Warmup)

	actionCtx, actionCancel := context.WithTimeout(ctx, cfg.Duration)

	for s := 0; s < cfg.Stores; s++ {
		storeIdx := s

		wg.Add(1)
		go func() {
			defer wg.Done()
			arrivalLoop(actionCtx, cfg, stats, normal, streamClient, &wg, &fragWG, storeIdx)
		}()

		wg.Add(1)
		go func() {
			defer wg.Done()
			takeLoop(actionCtx, cfg, stats, normal, storeIdx)
		}()

		wg.Add(1)
		go func() {
			defer wg.Done()
			dispositionLoop(actionCtx, cfg, stats, normal, storeIdx)
		}()
	}

	<-actionCtx.Done()
	actionCancel()

	time.Sleep(cfg.Drain)
	cancel()

	wg.Wait()
	fragWG.Wait()

	expected := stats.expectedEvents.Load()
	actual := stats.sseEvents.Load()

	coalescedOrRelieved := expected - actual
	if coalescedOrRelieved < 0 {
		coalescedOrRelieved = 0
	}

	summary := Summary{
		Mode:                       cfg.Mode,
		Stores:                     cfg.Stores,
		HelpersPerStore:            cfg.HelpersPerStore,
		MaxActiveCustomersPerStore: cfg.MaxActiveCustomersPerStore,
		DeliveryGate:               cfg.DeliveryGate,

		ConnectionsAttempted: stats.connectionsAttempted.Load(),
		ConnectionsOpen:      stats.connectionsOpen.Load(),
		ConnectionErrors:     stats.connectionErrors.Load(),

		ExpectedSSEEvents:         expected,
		ActualSSEEvents:           actual,
		CoalescedOrRelievedEvents: coalescedOrRelieved,
		EventDeliveryRatio:        ratio(actual, expected),

		Arrivals:     stats.arrivals.snapshot(),
		Requests:     stats.requests.snapshot(),
		Takes:        stats.takes.snapshot(),
		Dispositions: stats.dispositions.snapshot(),
		Fragments:    stats.fragments.snapshot(),

		Status: "OK",
	}

	var reasons []string
	var observations []string

	if summary.ConnectionsOpen == 0 {
		reasons = append(reasons, "zero SSE connections")
	}

	if expected > 0 && actual == 0 && cfg.DeliveryGate != "none" {
		reasons = append(reasons, "zero SSE events despite expected events")
	}

	if expected > 0 && summary.EventDeliveryRatio < 0.90 {
		msg := fmt.Sprintf("event delivery ratio %.2f < 0.90; physical wakeups may have been coalesced or relieved", summary.EventDeliveryRatio)
		if cfg.DeliveryGate == "exact" {
			reasons = append(reasons, msg)
		} else {
			observations = append(observations, msg)
		}
	}

	if coalescedOrRelieved > 0 {
		observations = append(observations, fmt.Sprintf("%d expected logical wakeups were not observed as separate physical SSE events", coalescedOrRelieved))
	}

	for name, snap := range map[string]ActionSnapshot{
		"arrival":     summary.Arrivals,
		"request":     summary.Requests,
		"take":        summary.Takes,
		"disposition": summary.Dispositions,
		"fragment":    summary.Fragments,
	} {
		if snap.ErrorRate > 0.10 {
			reasons = append(reasons, fmt.Sprintf("%s error rate %.2f > 0.10", name, snap.ErrorRate))
		}
	}

	if len(observations) > 0 {
		summary.Observations = observations
	}

	if len(reasons) > 0 {
		summary.Status = "FAIL"
		summary.FailureKind = "run-validity"
		summary.FailureReason = strings.Join(reasons, "; ")
	}

	return summary
}

func avg(xs []time.Duration) time.Duration {
	if len(xs) == 0 {
		return 0
	}
	var total time.Duration
	for _, x := range xs {
		total += x
	}
	return total / time.Duration(len(xs))
}

func percentile(xs []time.Duration, p float64) time.Duration {
	if len(xs) == 0 {
		return 0
	}
	ys := append([]time.Duration(nil), xs...)
	sort.Slice(ys, func(i, j int) bool { return ys[i] < ys[j] })

	idx := int(math.Ceil(p*float64(len(ys)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(ys) {
		idx = len(ys) - 1
	}
	return ys[idx]
}

func ms(d time.Duration) float64 {
	return float64(d.Microseconds()) / 1000.0
}

func rate(n, d int64) float64 {
	if d == 0 {
		return 0
	}
	return float64(n) / float64(d)
}

func ratio(n, d int64) float64 {
	if d == 0 {
		return 1
	}
	return float64(n) / float64(d)
}

func writeJSON(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, b, 0644)
}

func writeCSV(path string, s Summary) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()

	w := csv.NewWriter(f)
	defer w.Flush()

	w.Write([]string{
		"mode",
		"delivery_gate",
		"stores",
		"helpers_per_store",
		"max_active_customers_per_store",
		"connections_attempted",
		"connections_open",
		"connection_errors",
		"expected_sse_events",
		"actual_sse_events",
		"coalesced_or_relieved_events",
		"event_delivery_ratio",
		"arrival_attempts",
		"arrival_successes",
		"arrival_rejections",
		"request_attempts",
		"request_successes",
		"request_rejections",
		"take_attempts",
		"take_successes",
		"take_rejections",
		"disposition_attempts",
		"disposition_successes",
		"disposition_rejections",
		"fragment_attempts",
		"fragment_successes",
		"fragment_errors",
		"request_p95_ms",
		"fragment_p95_ms",
		"status",
		"failure_kind",
		"failure_reason",
		"observations",
	})

	w.Write([]string{
		s.Mode,
		s.DeliveryGate,
		strconv.Itoa(s.Stores),
		strconv.Itoa(s.HelpersPerStore),
		strconv.Itoa(s.MaxActiveCustomersPerStore),
		strconv.FormatInt(s.ConnectionsAttempted, 10),
		strconv.FormatInt(s.ConnectionsOpen, 10),
		strconv.FormatInt(s.ConnectionErrors, 10),
		strconv.FormatInt(s.ExpectedSSEEvents, 10),
		strconv.FormatInt(s.ActualSSEEvents, 10),
		strconv.FormatInt(s.CoalescedOrRelievedEvents, 10),
		fmt.Sprintf("%.6f", s.EventDeliveryRatio),

		strconv.FormatInt(s.Arrivals.Attempts, 10),
		strconv.FormatInt(s.Arrivals.Successes, 10),
		strconv.FormatInt(s.Arrivals.Rejections, 10),

		strconv.FormatInt(s.Requests.Attempts, 10),
		strconv.FormatInt(s.Requests.Successes, 10),
		strconv.FormatInt(s.Requests.Rejections, 10),

		strconv.FormatInt(s.Takes.Attempts, 10),
		strconv.FormatInt(s.Takes.Successes, 10),
		strconv.FormatInt(s.Takes.Rejections, 10),

		strconv.FormatInt(s.Dispositions.Attempts, 10),
		strconv.FormatInt(s.Dispositions.Successes, 10),
		strconv.FormatInt(s.Dispositions.Rejections, 10),

		strconv.FormatInt(s.Fragments.Attempts, 10),
		strconv.FormatInt(s.Fragments.Successes, 10),
		strconv.FormatInt(s.Fragments.HTTPErrors+s.Fragments.NetErrors+s.Fragments.DecodeErrs, 10),

		fmt.Sprintf("%.2f", s.Requests.P95MS),
		fmt.Sprintf("%.2f", s.Fragments.P95MS),

		s.Status,
		s.FailureKind,
		s.FailureReason,
		strings.Join(s.Observations, " | "),
	})

	return w.Error()
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()

	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	defer out.Close()

	if _, err := io.Copy(out, in); err != nil {
		return err
	}
	return out.Sync()
}

func copyLatest(root, outDir string) error {
	latest := filepath.Join(root, "latest")

	if err := os.RemoveAll(latest); err != nil {
		return err
	}
	if err := os.MkdirAll(latest, 0755); err != nil {
		return err
	}

	for _, name := range []string{
		"config.json",
		"summary.json",
		"summary.csv",
		"server-stats-before.json",
		"server-stats-after.json",
	} {
		if err := copyFile(filepath.Join(outDir, name), filepath.Join(latest, name)); err != nil {
			return err
		}
	}

	return nil
}

func printSummary(s Summary) {
	fmt.Println()
	fmt.Println("Livebench Summary")
	fmt.Println("-----------------")
	fmt.Printf("%-34s %s\n", "Mode", s.Mode)
	fmt.Printf("%-34s %s\n", "Delivery gate", s.DeliveryGate)
	fmt.Printf("%-34s %d\n", "Stores", s.Stores)
	fmt.Printf("%-34s %d\n", "Helpers/store", s.HelpersPerStore)
	fmt.Printf("%-34s %d\n", "Max active customers/store", s.MaxActiveCustomersPerStore)

	fmt.Printf("%-34s %d\n", "SSE connections attempted", s.ConnectionsAttempted)
	fmt.Printf("%-34s %d\n", "SSE connections open", s.ConnectionsOpen)
	fmt.Printf("%-34s %d\n", "Connection errors", s.ConnectionErrors)

	fmt.Printf("%-34s %d\n", "Expected SSE events", s.ExpectedSSEEvents)
	fmt.Printf("%-34s %d\n", "Actual SSE events", s.ActualSSEEvents)
	fmt.Printf("%-34s %.2f\n", "Event delivery ratio", s.EventDeliveryRatio)
	fmt.Printf("%-34s %d\n", "Coalesced/relieved events", s.CoalescedOrRelievedEvents)

	fmt.Printf("%-34s %d / %d / %d\n", "Arrivals ok/rejected/errors",
		s.Arrivals.Successes,
		s.Arrivals.Rejections,
		s.Arrivals.HTTPErrors+s.Arrivals.NetErrors+s.Arrivals.DecodeErrs)

	fmt.Printf("%-34s %d / %d / %d\n", "Requests ok/rejected/errors",
		s.Requests.Successes,
		s.Requests.Rejections,
		s.Requests.HTTPErrors+s.Requests.NetErrors+s.Requests.DecodeErrs)

	fmt.Printf("%-34s %d / %d / %d\n", "Takes ok/rejected/errors",
		s.Takes.Successes,
		s.Takes.Rejections,
		s.Takes.HTTPErrors+s.Takes.NetErrors+s.Takes.DecodeErrs)

	fmt.Printf("%-34s %d / %d / %d\n", "Dispositions ok/rejected/errors",
		s.Dispositions.Successes,
		s.Dispositions.Rejections,
		s.Dispositions.HTTPErrors+s.Dispositions.NetErrors+s.Dispositions.DecodeErrs)

	fmt.Printf("%-34s %d / %d / %d\n", "Fragments ok/attempts/errors",
		s.Fragments.Successes,
		s.Fragments.Attempts,
		s.Fragments.HTTPErrors+s.Fragments.NetErrors+s.Fragments.DecodeErrs)

	fmt.Printf("%-34s %.2f ms\n", "Request p95", s.Requests.P95MS)
	fmt.Printf("%-34s %.2f ms\n", "Take p95", s.Takes.P95MS)
	fmt.Printf("%-34s %.2f ms\n", "Disposition p95", s.Dispositions.P95MS)
	fmt.Printf("%-34s %.2f ms\n", "Fragment p95", s.Fragments.P95MS)

	fmt.Printf("%-34s %s\n", "Status", s.Status)
	if s.FailureKind != "" {
		fmt.Printf("%-34s %s\n", "Failure kind", s.FailureKind)
	}
	if s.FailureReason != "" {
		fmt.Printf("%-34s %s\n", "Failure reason", s.FailureReason)
	}
	for _, obs := range s.Observations {
		fmt.Printf("%-34s %s\n", "Observation", obs)
	}
}

func writeRunOutputs(outDir string, cfg Config, serverConfig map[string]any, before map[string]any, after map[string]any, summary Summary) error {
	configFile := map[string]any{
		"client": cfg.JSON(),
		"server": serverConfig,
	}

	if err := writeJSON(filepath.Join(outDir, "config.json"), configFile); err != nil {
		return fmt.Errorf("write config failed: %w", err)
	}
	if err := writeJSON(filepath.Join(outDir, "server-stats-before.json"), before); err != nil {
		return fmt.Errorf("write stats before failed: %w", err)
	}
	if err := writeJSON(filepath.Join(outDir, "server-stats-after.json"), after); err != nil {
		return fmt.Errorf("write stats after failed: %w", err)
	}
	if err := writeJSON(filepath.Join(outDir, "summary.json"), summary); err != nil {
		return fmt.Errorf("write summary failed: %w", err)
	}
	if err := writeCSV(filepath.Join(outDir, "summary.csv"), summary); err != nil {
		return fmt.Errorf("write summary csv failed: %w", err)
	}
	return nil
}

func main() {
	var cfg Config

	flag.StringVar(&cfg.BaseURL, "base-url", "http://localhost:8080", "base URL")
	flag.StringVar(&cfg.Token, "token", os.Getenv("GESSOTEST_LOAD_TOKEN"), "dev token; defaults to GESSOTEST_LOAD_TOKEN")

	flag.StringVar(&cfg.Mode, "mode", "mixed", "customer-lifecycle|helper-personal|helper-queue|mixed")
	flag.IntVar(&cfg.Stores, "stores", 1, "number of stores")
	flag.IntVar(&cfg.HelpersPerStore, "helpers-per-store", 10, "helpers per store")
	flag.IntVar(&cfg.MaxActiveCustomersPerStore, "max-active-customers-per-store", 100, "max active customers per store")
	flag.IntVar(&cfg.MaxOpenTasksPerStore, "max-open-tasks-per-store", 1000, "max open tasks per store")
	flag.IntVar(&cfg.CustomerDisposeRetentionMS, "customer-dispose-retention-ms", 5000, "server customer tombstone retention in ms")
	flag.IntVar(&cfg.FragmentTTLMS, "fragment-ttl-ms", 750, "server fragment cache ttl in ms")
	flag.BoolVar(&cfg.CacheEnabled, "cache-enabled", true, "server fragment cache enabled")
	flag.BoolVar(&cfg.SingleflightEnabled, "singleflight-enabled", true, "server fragment singleflight enabled")
	flag.Int64Var(&cfg.Seed, "seed", 1, "random seed")

	flag.DurationVar(&cfg.Warmup, "warmup", 3*time.Second, "warmup duration")
	flag.DurationVar(&cfg.Duration, "duration", 15*time.Second, "run duration")
	flag.DurationVar(&cfg.Drain, "drain", 3*time.Second, "drain duration")

	flag.DurationVar(&cfg.CustomerArrivalEvery, "customer-arrival-every", 1*time.Second, "per-store customer arrival interval; 0 disables")
	flag.DurationVar(&cfg.CustomerRequestDelay, "customer-request-delay", 100*time.Millisecond, "delay between arrival and request; 0 means immediate")
	flag.DurationVar(&cfg.HelperTakeEvery, "helper-take-every", 1*time.Second, "per-store helper take interval; 0 disables")
	flag.DurationVar(&cfg.HelperDispositionEvery, "helper-disposition-every", 2*time.Second, "per-store helper disposition interval; 0 disables")

	flag.BoolVar(&cfg.FetchFragments, "fetch-fragments", true, "fetch fragments after SSE events")
	flag.DurationVar(&cfg.FragmentJitter, "fragment-jitter", 250*time.Millisecond, "random fragment fetch jitter")
	flag.DurationVar(&cfg.HTTPTimeout, "http-timeout", 20*time.Second, "HTTP timeout")
	flag.DurationVar(&cfg.CustomerStreamTTL, "customer-stream-ttl", 0, "optional customer stream TTL; 0 keeps streams until run end")
	flag.DurationVar(&cfg.CustomerStreamOpenTimeout, "customer-stream-open-timeout", 2*time.Second, "how long mixed/customer modes wait for a dynamic customer SSE stream before posting the request; 0 disables waiting")

	flag.StringVar(&cfg.DeliveryGate, "delivery-gate", "operational", "delivery gate: operational|exact|none; operational records low delivery ratio as an observation")
	flag.StringVar(&cfg.OutputRoot, "output-root", "load-results", "output root")
	flag.BoolVar(&verbose, "verbose", false, "print debug output to stderr")

	flag.Parse()
	cfg.DeliveryGate = validDeliveryGate(cfg.DeliveryGate)

	if cfg.Token == "" {
		fmt.Fprintln(os.Stderr, "missing token: set GESSOTEST_LOAD_TOKEN or pass -token")
		os.Exit(2)
	}

	outDir := filepath.Join(cfg.OutputRoot, time.Now().Format("20060102-150405"))
	if err := os.MkdirAll(outDir, 0755); err != nil {
		fmt.Fprintln(os.Stderr, "failed to create output dir:", err)
		os.Exit(2)
	}

	setupClient := httpClient(cfg.HTTPTimeout)
	withControlCtx := func(fn func(context.Context) error) error {
		ctx, cancel := context.WithTimeout(context.Background(), cfg.HTTPTimeout)
		defer cancel()
		return fn(ctx)
	}

	if err := withControlCtx(func(ctx context.Context) error {
		_, err := resetBackend(ctx, setupClient, cfg)
		return err
	}); err != nil {
		fmt.Fprintln(os.Stderr, "reset failed:", err)
		os.Exit(2)
	}

	var serverConfig map[string]any
	if err := withControlCtx(func(ctx context.Context) error {
		return getJSON(ctx, setupClient, cfg, "/api/livebench/config", &serverConfig)
	}); err != nil {
		fmt.Fprintln(os.Stderr, "config failed:", err)
		os.Exit(2)
	}

	var before map[string]any
	if err := withControlCtx(func(ctx context.Context) error {
		return getJSON(ctx, setupClient, cfg, "/api/livebench/stats", &before)
	}); err != nil {
		fmt.Fprintln(os.Stderr, "stats before failed:", err)
		os.Exit(2)
	}

	summary := run(cfg)
	summary.ResultDir = outDir

	var after map[string]any
	if err := withControlCtx(func(ctx context.Context) error {
		return getJSON(ctx, setupClient, cfg, "/api/livebench/stats", &after)
	}); err != nil {
		summary.Status = "FAIL"
		summary.FailureKind = "invalid-run"
		summary.FailureReason = "stats after failed: " + err.Error()
		after = map[string]any{
			"available": false,
			"error":     err.Error(),
		}

		if writeErr := writeRunOutputs(outDir, cfg, serverConfig, before, after, summary); writeErr != nil {
			fmt.Fprintln(os.Stderr, writeErr)
		}
		_ = copyLatest(cfg.OutputRoot, outDir)
		printSummary(summary)
		fmt.Println()
		fmt.Println("Wrote partial results to:", outDir)
		fmt.Println("Latest results at:", filepath.Join(cfg.OutputRoot, "latest"))
		fmt.Fprintln(os.Stderr, "stats after failed:", err)
		os.Exit(1)
	}

	if err := writeRunOutputs(outDir, cfg, serverConfig, before, after, summary); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if err := copyLatest(cfg.OutputRoot, outDir); err != nil {
		fmt.Fprintln(os.Stderr, "copy latest failed:", err)
		os.Exit(2)
	}

	printSummary(summary)
	fmt.Println()
	fmt.Println("Wrote results to:", outDir)
	fmt.Println("Latest results at:", filepath.Join(cfg.OutputRoot, "latest"))

	if summary.Status != "OK" {
		os.Exit(1)
	}
}
