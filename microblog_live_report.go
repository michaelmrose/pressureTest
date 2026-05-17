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

type Duration time.Duration

func (d Duration) MarshalJSON() ([]byte, error) {
    return json.Marshal(time.Duration(d).String())
}

type Config struct {
    BaseURL             string   `json:"base_url"`
    TokenSupplied       bool     `json:"token_supplied"`
    UsersCSV            string   `json:"users"`
    Duration            Duration `json:"duration"`
    Writers             int      `json:"writers"`
    WriteEvery          Duration `json:"write_every"`
    Warmup              Duration `json:"warmup"`
    HTTPTimeout         Duration `json:"http_timeout"`
    OutputRoot          string   `json:"output_root"`
    SSEPath             string   `json:"sse_path"`
    HighFragmentPath    string   `json:"high_fragment_path"`
    LowFragmentPath     string   `json:"low_fragment_path"`
    WritePath           string   `json:"write_path"`
    BodyField           string   `json:"body_field"`
    UserParam           string   `json:"user_param"`
    ModeParam           string   `json:"mode_param"`
    FailWriteErrorRate  float64  `json:"fail_write_error_rate"`
    FailFragErrorRate   float64  `json:"fail_fragment_error_rate"`
    RequireSSEEvents    bool     `json:"require_sse_events"`
    RequireFragments    bool     `json:"require_fragments"`
}

type RuntimeConfig struct {
    Config
    Token string `json:"-"`
}

type Result struct {
    Mode              string  `json:"mode"`
    Users             int     `json:"users"`
    Writes            int64   `json:"writes"`
    WriteErrors       int64   `json:"write_errors"`
    WriteErrorRate    float64 `json:"write_error_rate"`
    SSEConnects       int64   `json:"sse_connects"`
    SSEErrors         int64   `json:"sse_errors"`
    SSEEvents         int64   `json:"sse_events"`
    Fragments         int64   `json:"fragments"`
    FragmentErrors    int64   `json:"fragment_errors"`
    FragmentErrorRate float64 `json:"fragment_error_rate"`
    WriteAvgMS        float64 `json:"write_avg_ms"`
    WriteP95MS        float64 `json:"write_p95_ms"`
    FragmentAvgMS     float64 `json:"fragment_avg_ms"`
    FragmentP95MS     float64 `json:"fragment_p95_ms"`
    Status            string  `json:"status"`
    FailureReason     string  `json:"failure_reason,omitempty"`
}

type RoundStats struct {
    mode  string
    users int

    writes         atomic.Int64
    writeErrors    atomic.Int64
    sseConnects    atomic.Int64
    sseErrors      atomic.Int64
    sseEvents      atomic.Int64
    fragments      atomic.Int64
    fragmentErrors atomic.Int64

    mu       sync.Mutex
    writeLat []time.Duration
    fragLat  []time.Duration
}

func (s *RoundStats) addWriteLatency(d time.Duration) {
    s.mu.Lock()
    s.writeLat = append(s.writeLat, d)
    s.mu.Unlock()
}

func (s *RoundStats) addFragmentLatency(d time.Duration) {
    s.mu.Lock()
    s.fragLat = append(s.fragLat, d)
    s.mu.Unlock()
}

func (s *RoundStats) result(cfg RuntimeConfig) Result {
    s.mu.Lock()
    writeLat := append([]time.Duration(nil), s.writeLat...)
    fragLat := append([]time.Duration(nil), s.fragLat...)
    s.mu.Unlock()

    writes := s.writes.Load()
    writeErrors := s.writeErrors.Load()
    frags := s.fragments.Load()
    fragErrors := s.fragmentErrors.Load()

    writeErrRate := rate(writeErrors, writes)
    fragErrRate := rate(fragErrors, frags)

    r := Result{
        Mode:              s.mode,
        Users:             s.users,
        Writes:            writes,
        WriteErrors:       writeErrors,
        WriteErrorRate:    writeErrRate,
        SSEConnects:       s.sseConnects.Load(),
        SSEErrors:         s.sseErrors.Load(),
        SSEEvents:         s.sseEvents.Load(),
        Fragments:         frags,
        FragmentErrors:    fragErrors,
        FragmentErrorRate: fragErrRate,
        WriteAvgMS:        ms(avg(writeLat)),
        WriteP95MS:        ms(percentile(writeLat, 0.95)),
        FragmentAvgMS:     ms(avg(fragLat)),
        FragmentP95MS:     ms(percentile(fragLat, 0.95)),
        Status:            "OK",
    }

    var reasons []string
    if r.SSEConnects == 0 {
        reasons = append(reasons, "zero SSE connections")
    }
    if writes == 0 {
        reasons = append(reasons, "zero writes")
    }
    if cfg.RequireSSEEvents && writes > 0 && r.SSEEvents == 0 {
        reasons = append(reasons, "zero SSE events after writes")
    }
    if cfg.RequireFragments && r.SSEEvents > 0 && frags == 0 {
        reasons = append(reasons, "zero fragment fetches after SSE events")
    }
    if writeErrRate > cfg.FailWriteErrorRate {
        reasons = append(reasons, fmt.Sprintf("write error rate %.2f > %.2f", writeErrRate, cfg.FailWriteErrorRate))
    }
    if frags > 0 && fragErrRate > cfg.FailFragErrorRate {
        reasons = append(reasons, fmt.Sprintf("fragment error rate %.2f > %.2f", fragErrRate, cfg.FailFragErrorRate))
    }

    if len(reasons) > 0 {
        r.Status = "FAIL"
        r.FailureReason = strings.Join(reasons, "; ")
    }

    return r
}

func rate(n, d int64) float64 {
    if d == 0 {
        return 0
    }
    return float64(n) / float64(d)
}

func parseUsers(csv string) ([]int, error) {
    var users []int
    for _, part := range strings.Split(csv, ",") {
        part = strings.TrimSpace(part)
        if part == "" {
            continue
        }
        n, err := strconv.Atoi(part)
        if err != nil {
            return nil, err
        }
        if n <= 0 {
            return nil, fmt.Errorf("user count must be positive: %d", n)
        }
        users = append(users, n)
    }
    if len(users) == 0 {
        return nil, fmt.Errorf("no user counts supplied")
    }
    return users, nil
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

func fullURL(base, path string) string {
    return strings.TrimRight(base, "/") + "/" + strings.TrimLeft(path, "/")
}

func loadUserID(user int) string {
    return fmt.Sprintf("load-user-%d", user)
}

func expandPath(raw string, mode string, user int) string {
    s := strings.ReplaceAll(raw, "{mode}", url.QueryEscape(mode))
    s = strings.ReplaceAll(s, "{user}", url.QueryEscape(loadUserID(user)))
    return s
}

func addQueryParam(path, k, v string) string {
    if k == "" {
        return path
    }
    sep := "?"
    if strings.Contains(path, "?") {
        sep = "&"
    }
    return path + sep + url.QueryEscape(k) + "=" + url.QueryEscape(v)
}

func addHeaders(req *http.Request, cfg RuntimeConfig, user int, mode string) {
    req.Header.Set("User-Agent", "gesso-microblog-live-report/0.3")
    req.Header.Set("Accept", "text/html, application/xhtml+xml")
    req.Header.Set("HX-Request", "true")
    req.Header.Set("X-Load-User", loadUserID(user))
    req.Header.Set("X-Load-Mode", mode)

    if cfg.Token != "" {
        req.Header.Set("Authorization", "Bearer "+cfg.Token)
    }
}

func normalHTTPClient(timeout time.Duration) *http.Client {
    return &http.Client{
        Timeout: timeout,
        Transport: &http.Transport{
            MaxIdleConns:        30000,
            MaxIdleConnsPerHost: 30000,
            DisableCompression:  false,
        },
    }
}

func sseHTTPClient() *http.Client {
    return &http.Client{
        Timeout: 0,
        Transport: &http.Transport{
            MaxIdleConns:        30000,
            MaxIdleConnsPerHost: 30000,
            DisableCompression:  true,
        },
    }
}

func writeTweet(ctx context.Context, cfg RuntimeConfig, client *http.Client, st *RoundStats, writer int) {
    user := writer % max(st.users, 1)
    body := fmt.Sprintf("loadtest-%s-users-%d-writer-%d-%d", st.mode, st.users, writer, time.Now().UnixNano())

    form := url.Values{}
    form.Set(cfg.BodyField, body)
    if cfg.UserParam != "" {
        form.Set(cfg.UserParam, loadUserID(user))
    }
    if cfg.ModeParam != "" {
        form.Set(cfg.ModeParam, st.mode)
    }

    req, err := http.NewRequestWithContext(ctx, http.MethodPost, fullURL(cfg.BaseURL, cfg.WritePath), strings.NewReader(form.Encode()))
    if err != nil {
        st.writeErrors.Add(1)
        return
    }

    addHeaders(req, cfg, user, st.mode)
    req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

    start := time.Now()
    res, err := client.Do(req)
    elapsed := time.Since(start)

    st.writes.Add(1)
    st.addWriteLatency(elapsed)

    if err != nil {
        st.writeErrors.Add(1)
        return
    }
    defer res.Body.Close()

    bodyBytes, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
    if res.StatusCode < 200 || res.StatusCode >= 300 {
        st.writeErrors.Add(1)
        fmt.Fprintf(os.Stderr, "write failed: status=%d body=%q\n", res.StatusCode, string(bodyBytes))
    }
}

func writerLoop(ctx context.Context, cfg RuntimeConfig, client *http.Client, st *RoundStats, writer int) {
    ticker := time.NewTicker(time.Duration(cfg.WriteEvery))
    defer ticker.Stop()

    for {
        select {
        case <-ctx.Done():
            return
        case <-ticker.C:
            writeTweet(ctx, cfg, client, st, writer)
        }
    }
}

func fragmentPath(cfg RuntimeConfig, mode string) string {
    if mode == "high" {
        return cfg.HighFragmentPath
    }
    return cfg.LowFragmentPath
}

func fetchFragment(ctx context.Context, cfg RuntimeConfig, client *http.Client, st *RoundStats, user int) {
    path := expandPath(fragmentPath(cfg, st.mode), st.mode, user)
    path = addQueryParam(path, cfg.UserParam, loadUserID(user))
    path = addQueryParam(path, cfg.ModeParam, st.mode)

    req, err := http.NewRequestWithContext(ctx, http.MethodGet, fullURL(cfg.BaseURL, path), nil)
    if err != nil {
        st.fragmentErrors.Add(1)
        return
    }

    addHeaders(req, cfg, user, st.mode)

    start := time.Now()
    res, err := client.Do(req)
    elapsed := time.Since(start)

    st.fragments.Add(1)
    st.addFragmentLatency(elapsed)

    if err != nil {
        st.fragmentErrors.Add(1)
        return
    }
    defer res.Body.Close()

    n, _ := io.Copy(io.Discard, res.Body)
    if res.StatusCode < 200 || res.StatusCode >= 300 || n == 0 {
        st.fragmentErrors.Add(1)
    }
}

func readSSE(ctx context.Context, cfg RuntimeConfig, normalClient *http.Client, st *RoundStats, user int, body io.Reader) {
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
                st.sseEvents.Add(1)
                fetchFragment(ctx, cfg, normalClient, st, user)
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
        st.sseErrors.Add(1)
    }
}

func sseLoop(ctx context.Context, cfg RuntimeConfig, streamClient, normalClient *http.Client, st *RoundStats, user int) {
    for {
        select {
        case <-ctx.Done():
            return
        default:
        }

        path := expandPath(cfg.SSEPath, st.mode, user)
        path = addQueryParam(path, cfg.UserParam, loadUserID(user))
        path = addQueryParam(path, cfg.ModeParam, st.mode)

        req, err := http.NewRequestWithContext(ctx, http.MethodGet, fullURL(cfg.BaseURL, path), nil)
        if err != nil {
            st.sseErrors.Add(1)
            return
        }

        addHeaders(req, cfg, user, st.mode)
        req.Header.Set("Accept", "text/event-stream")
        req.Header.Set("Cache-Control", "no-cache")

        res, err := streamClient.Do(req)
        if err != nil {
            if ctx.Err() == nil {
                st.sseErrors.Add(1)
                time.Sleep(250 * time.Millisecond)
                continue
            }
            return
        }

        if res.StatusCode != 200 {
            st.sseErrors.Add(1)
            msg, _ := io.ReadAll(io.LimitReader(res.Body, 512))
            res.Body.Close()
            fmt.Fprintf(os.Stderr, "sse connect failed: status=%d body=%q\n", res.StatusCode, string(msg))
            time.Sleep(250 * time.Millisecond)
            continue
        }

        ct := res.Header.Get("content-type")
        if !strings.Contains(strings.ToLower(ct), "text/event-stream") {
            st.sseErrors.Add(1)
            fmt.Fprintf(os.Stderr, "sse suspicious content-type: %q\n", ct)
        }

        st.sseConnects.Add(1)
        readSSE(ctx, cfg, normalClient, st, user, res.Body)
        res.Body.Close()

        if ctx.Err() != nil {
            return
        }

        st.sseErrors.Add(1)
        time.Sleep(250 * time.Millisecond)
    }
}

func runRound(cfg RuntimeConfig, mode string, users int) Result {
    st := &RoundStats{mode: mode, users: users}

    ctx, cancel := context.WithTimeout(context.Background(), time.Duration(cfg.Duration))
    defer cancel()

    normalClient := normalHTTPClient(time.Duration(cfg.HTTPTimeout))
    streamClient := sseHTTPClient()

    var wg sync.WaitGroup

    for i := 0; i < users; i++ {
        wg.Add(1)
        go func(user int) {
            defer wg.Done()
            sseLoop(ctx, cfg, streamClient, normalClient, st, user)
        }(i)
    }

    time.Sleep(time.Duration(cfg.Warmup))

    for i := 0; i < cfg.Writers; i++ {
        wg.Add(1)
        go func(writer int) {
            defer wg.Done()
            writerLoop(ctx, cfg, normalClient, st, writer)
        }(i)
    }

    <-ctx.Done()
    wg.Wait()

    return st.result(cfg)
}

func printConfig(cfg RuntimeConfig, outDir string) {
    fmt.Println("Gesso Microblog Live Load Report")
    fmt.Println("================================")
    fmt.Printf("Base URL:              %s\n", cfg.BaseURL)
    fmt.Printf("Users:                 %s\n", cfg.UsersCSV)
    fmt.Printf("Duration/round:        %s\n", time.Duration(cfg.Duration))
    fmt.Printf("Writers:               %d\n", cfg.Writers)
    fmt.Printf("Write every:           %s\n", time.Duration(cfg.WriteEvery))
    fmt.Printf("Warmup:                %s\n", time.Duration(cfg.Warmup))
    fmt.Printf("SSE path:              %s\n", cfg.SSEPath)
    fmt.Printf("High fragment:         %s\n", cfg.HighFragmentPath)
    fmt.Printf("Low fragment:          %s\n", cfg.LowFragmentPath)
    fmt.Printf("Write path:            %s\n", cfg.WritePath)
    fmt.Printf("Body field:            %s\n", cfg.BodyField)
    fmt.Printf("User param:            %s\n", cfg.UserParam)
    fmt.Printf("Mode param:            %s\n", cfg.ModeParam)
    fmt.Printf("Require SSE events:    %t\n", cfg.RequireSSEEvents)
    fmt.Printf("Require fragments:     %t\n", cfg.RequireFragments)
    fmt.Printf("Output dir:            %s\n", outDir)
    fmt.Printf("Token supplied:        %t\n", cfg.Token != "")
    fmt.Println()
}

func printRound(r Result) {
    fmt.Printf("\nRound: %s fanout, %d users\n", r.Mode, r.Users)
    fmt.Println("--------------------------------")
    fmt.Printf("%-22s %d\n", "Writes", r.Writes)
    fmt.Printf("%-22s %d\n", "Write errors", r.WriteErrors)
    fmt.Printf("%-22s %.2f%%\n", "Write error rate", r.WriteErrorRate*100)
    fmt.Printf("%-22s %d\n", "SSE connects", r.SSEConnects)
    fmt.Printf("%-22s %d\n", "SSE errors", r.SSEErrors)
    fmt.Printf("%-22s %d\n", "SSE events", r.SSEEvents)
    fmt.Printf("%-22s %d\n", "Fragments", r.Fragments)
    fmt.Printf("%-22s %d\n", "Fragment errors", r.FragmentErrors)
    fmt.Printf("%-22s %.2f%%\n", "Fragment error rate", r.FragmentErrorRate*100)
    fmt.Printf("%-22s %.2f ms\n", "Write avg", r.WriteAvgMS)
    fmt.Printf("%-22s %.2f ms\n", "Write p95", r.WriteP95MS)
    fmt.Printf("%-22s %.2f ms\n", "Fragment avg", r.FragmentAvgMS)
    fmt.Printf("%-22s %.2f ms\n", "Fragment p95", r.FragmentP95MS)
    fmt.Printf("%-22s %s\n", "Status", r.Status)
    if r.FailureReason != "" {
        fmt.Printf("%-22s %s\n", "Failure reason", r.FailureReason)
    }
}

func printSummary(results []Result) {
    fmt.Println("\nSummary")
    fmt.Println("-------")
    fmt.Printf("%-6s %-7s %-7s %-7s %-9s %-8s %-8s %-8s %-8s %-10s %-10s %-10s %-10s %-6s\n",
        "Mode", "Users", "Writes", "WErr", "WErr%", "SSEConn", "SSEEvts", "Frags", "FErr", "WriteAvg", "WriteP95", "FragAvg", "FragP95", "Status")

    for _, r := range results {
        fmt.Printf("%-6s %-7d %-7d %-7d %-9.2f %-8d %-8d %-8d %-8d %-10.2f %-10.2f %-10.2f %-10.2f %-6s\n",
            r.Mode,
            r.Users,
            r.Writes,
            r.WriteErrors,
            r.WriteErrorRate*100,
            r.SSEConnects,
            r.SSEEvents,
            r.Fragments,
            r.FragmentErrors,
            r.WriteAvgMS,
            r.WriteP95MS,
            r.FragmentAvgMS,
            r.FragmentP95MS,
            r.Status)
    }
}

func writeResults(outDir string, cfg RuntimeConfig, results []Result) error {
    if err := os.MkdirAll(outDir, 0755); err != nil {
        return err
    }

    cfgForFile := cfg.Config
    cfgForFile.TokenSupplied = cfg.Token != ""

    configJSON, err := json.MarshalIndent(cfgForFile, "", "  ")
    if err != nil {
        return err
    }
    if err := os.WriteFile(filepath.Join(outDir, "config.json"), configJSON, 0644); err != nil {
        return err
    }

    summaryJSON, err := json.MarshalIndent(results, "", "  ")
    if err != nil {
        return err
    }
    if err := os.WriteFile(filepath.Join(outDir, "summary.json"), summaryJSON, 0644); err != nil {
        return err
    }

    f, err := os.Create(filepath.Join(outDir, "summary.csv"))
    if err != nil {
        return err
    }
    defer f.Close()

    w := csv.NewWriter(f)
    defer w.Flush()

    w.Write([]string{
        "mode", "users", "writes", "write_errors", "write_error_rate",
        "sse_connects", "sse_errors", "sse_events",
        "fragments", "fragment_errors", "fragment_error_rate",
        "write_avg_ms", "write_p95_ms", "fragment_avg_ms", "fragment_p95_ms",
        "status", "failure_reason",
    })

    for _, r := range results {
        w.Write([]string{
            r.Mode,
            strconv.Itoa(r.Users),
            strconv.FormatInt(r.Writes, 10),
            strconv.FormatInt(r.WriteErrors, 10),
            fmt.Sprintf("%.6f", r.WriteErrorRate),
            strconv.FormatInt(r.SSEConnects, 10),
            strconv.FormatInt(r.SSEErrors, 10),
            strconv.FormatInt(r.SSEEvents, 10),
            strconv.FormatInt(r.Fragments, 10),
            strconv.FormatInt(r.FragmentErrors, 10),
            fmt.Sprintf("%.6f", r.FragmentErrorRate),
            fmt.Sprintf("%.2f", r.WriteAvgMS),
            fmt.Sprintf("%.2f", r.WriteP95MS),
            fmt.Sprintf("%.2f", r.FragmentAvgMS),
            fmt.Sprintf("%.2f", r.FragmentP95MS),
            r.Status,
            r.FailureReason,
        })
    }

    return w.Error()
}

func max(a, b int) int {
    if a > b {
        return a
    }
    return b
}

func main() {
    var cfg RuntimeConfig

    flag.StringVar(&cfg.BaseURL, "base-url", "http://localhost:8080", "base URL")
    flag.StringVar(&cfg.Token, "token", os.Getenv("GESSOTEST_LOAD_TOKEN"), "dev load token; defaults to GESSOTEST_LOAD_TOKEN")
    flag.StringVar(&cfg.UsersCSV, "users", "10,50,100", "comma-separated user counts")
    flag.DurationVar((*time.Duration)(&cfg.Duration), "duration", 30*time.Second, "duration per round")
    flag.IntVar(&cfg.Writers, "writers", 1, "writer goroutines")
    flag.DurationVar((*time.Duration)(&cfg.WriteEvery), "write-every", time.Second, "write interval per writer")
    flag.DurationVar((*time.Duration)(&cfg.Warmup), "warmup", 2*time.Second, "SSE warmup before writes")
    flag.DurationVar((*time.Duration)(&cfg.HTTPTimeout), "http-timeout", 20*time.Second, "HTTP timeout for writes/fragments")
    flag.StringVar(&cfg.OutputRoot, "output-root", "load-results", "output root")

    flag.StringVar(&cfg.SSEPath, "sse-path", "/api/microblog/dev/load/stream", "SSE route")
    flag.StringVar(&cfg.HighFragmentPath, "high-fragment-path", "/api/microblog/dev/load/fragments/global", "high fanout fragment route")
    flag.StringVar(&cfg.LowFragmentPath, "low-fragment-path", "/api/microblog/dev/load/fragments/timeline", "low fanout fragment route")
    flag.StringVar(&cfg.WritePath, "write-path", "/api/microblog/dev/load/tweet", "tweet write route")
    flag.StringVar(&cfg.BodyField, "body-field", "body", "tweet body form field")
    flag.StringVar(&cfg.UserParam, "user-param", "user-id", "query/form param for simulated user")
    flag.StringVar(&cfg.ModeParam, "mode-param", "mode", "query/form param for high/low mode")
    flag.Float64Var(&cfg.FailWriteErrorRate, "fail-write-error-rate", 0.10, "fail a round when write error rate exceeds this")
    flag.Float64Var(&cfg.FailFragErrorRate, "fail-fragment-error-rate", 0.10, "fail a round when fragment error rate exceeds this")
    flag.BoolVar(&cfg.RequireSSEEvents, "require-sse-events", true, "fail if writes happen but no SSE events are observed")
    flag.BoolVar(&cfg.RequireFragments, "require-fragments", true, "fail if SSE events happen but no fragments are fetched")

    flag.Parse()

    users, err := parseUsers(cfg.UsersCSV)
    if err != nil {
        fmt.Fprintln(os.Stderr, "invalid -users:", err)
        os.Exit(2)
    }

    outDir := filepath.Join(cfg.OutputRoot, time.Now().Format("20060102-150405"))
    printConfig(cfg, outDir)

    var results []Result
    anyFail := false

    for _, n := range users {
        for _, mode := range []string{"high", "low"} {
            result := runRound(cfg, mode, n)
            printRound(result)
            results = append(results, result)
            if result.Status != "OK" {
                anyFail = true
            }
            time.Sleep(2 * time.Second)
        }
    }

    printSummary(results)

    if err := writeResults(outDir, cfg, results); err != nil {
        fmt.Fprintln(os.Stderr, "failed writing results:", err)
        os.Exit(2)
    }

    fmt.Println("\nWrote results to:", outDir)

    if anyFail {
        os.Exit(1)
    }
}