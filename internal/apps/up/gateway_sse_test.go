package up

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func newHTTP2TestClient(pool *x509.CertPool) *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			ForceAttemptHTTP2: true,
			TLSClientConfig: &tls.Config{
				RootCAs:    pool,
				MinVersion: tls.VersionTLS12,
			},
		},
	}
}

func startTestTLSGateway(t *testing.T, upstreamURL string, tlsCfg *tls.Config, upstreamRootCAs *x509.CertPool) (string, func() error) {
	t.Helper()
	gw, err := NewGateway(GatewayConfig{
		ServerUpstream:  upstreamURL,
		AuthHandler:     http.NotFoundHandler(),
		UpstreamRootCAs: upstreamRootCAs,
	})
	if err != nil {
		t.Fatalf("NewGateway: %v", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- gw.ServeTLS(ctx, ln, tlsCfg)
	}()
	var (
		stopOnce sync.Once
		stopErr  error
	)
	stop := func() error {
		stopOnce.Do(func() {
			cancel()
			select {
			case stopErr = <-done:
			case <-time.After(3 * time.Second):
				stopErr = fmt.Errorf("Gateway.ServeTLS did not exit promptly after cancellation")
			}
		})
		return stopErr
	}
	t.Cleanup(func() {
		if err := stop(); err != nil {
			t.Errorf("%v", err)
		}
	})
	return "https://" + ln.Addr().String(), stop
}

func readSSEBlock(t *testing.T, reader *bufio.Reader, timeout time.Duration) string {
	t.Helper()
	type result struct {
		block string
		err   error
	}
	ch := make(chan result, 1)
	go func() {
		var lines []string
		for {
			line, err := reader.ReadString('\n')
			if err != nil {
				ch <- result{err: err}
				return
			}
			trimmed := strings.TrimRight(line, "\r\n")
			if trimmed == "" {
				ch <- result{block: strings.Join(lines, "\n")}
				return
			}
			lines = append(lines, trimmed)
		}
	}()
	select {
	case res := <-ch:
		if res.err != nil {
			t.Fatalf("read SSE block: %v", res.err)
		}
		return res.block
	case <-time.After(timeout):
		t.Fatalf("timed out after %s waiting for SSE frame", timeout)
		return ""
	}
}

func TestGatewayHTTP2MultiplexingUnbufferedSSEAndHeaders(t *testing.T) {
	tlsBundle, err := EnsureTLS(TLSConfig{Dir: filepath.Join(t.TempDir(), "tls")})
	if err != nil {
		t.Fatalf("EnsureTLS: %v", err)
	}
	tlsCfg, err := tlsBundle.ServerTLSConfig()
	if err != nil {
		t.Fatalf("ServerTLSConfig: %v", err)
	}
	if !slices.Contains(tlsCfg.NextProtos, "h2") || !slices.Contains(tlsCfg.NextProtos, "http/1.1") {
		t.Fatalf("ServerTLSConfig().NextProtos = %v; want h2 and http/1.1", tlsCfg.NextProtos)
	}
	pool, err := tlsBundle.CertPool()
	if err != nil {
		t.Fatalf("CertPool: %v", err)
	}

	const (
		wantAuth        = "Bearer browser-session-token"
		wantLastEventID = "cursor-00041"
		wantCursorHdr   = "cursor-00041"
	)

	var (
		mu             sync.Mutex
		gotAuth        string
		gotLastEventID string
		gotUpstreamH2  bool
		gotPostCount   int
		gotGetCount    int
	)
	releaseChunk2 := make(chan struct{})
	releaseClose := make(chan struct{})

	// Serve upstream over HTTPS with HTTP/2 enabled so both hops (client ->
	// gateway and gateway -> server) exercise real TLS + HTTP/2 streaming.
	upstreamMux := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/projects/proj-1/events/stream":
			mu.Lock()
			gotAuth = r.Header.Get("Authorization")
			gotLastEventID = r.Header.Get("Last-Event-ID")
			gotUpstreamH2 = r.ProtoMajor == 2
			mu.Unlock()

			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			w.Header().Set("Cache-Control", "no-cache, no-transform")
			w.Header().Set("X-Content-Type-Options", "nosniff")
			w.Header().Set("X-Accel-Buffering", "no")
			w.Header().Set("X-Kodema-Event-Cursor", wantCursorHdr)
			w.WriteHeader(http.StatusOK)

			rc := http.NewResponseController(w)
			_, _ = io.WriteString(w, "id: cursor-00042\nevent: thread.created\ndata: {\"seq\":42}\n\n")
			_ = rc.Flush()

			select {
			case <-releaseChunk2:
			case <-r.Context().Done():
				return
			}
			_, _ = io.WriteString(w, "id: cursor-00043\nevent: task.updated\ndata: {\"seq\":43}\n\n")
			_ = rc.Flush()

			select {
			case <-releaseClose:
			case <-r.Context().Done():
				return
			}
		case "/api/v1/projects/proj-1/threads":
			if r.Method == http.MethodPost {
				mu.Lock()
				gotPostCount++
				mu.Unlock()
			} else {
				mu.Lock()
				gotGetCount++
				mu.Unlock()
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"method":%q,"proto":%d}`, r.Method, r.ProtoMajor)
		default:
			http.NotFound(w, r)
		}
	})

	upstream := httptest.NewUnstartedServer(upstreamMux)
	upstream.EnableHTTP2 = true
	upstream.TLS = tlsCfg.Clone()
	upstream.StartTLS()
	defer upstream.Close()

	baseURL, _ := startTestTLSGateway(t, upstream.URL, tlsCfg, pool)
	client := newHTTP2TestClient(pool)
	defer client.CloseIdleConnections()

	// 1. Open SSE stream over HTTP/2 and verify headers and unbuffered chunk 1 delivery.
	sseCtx, sseCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer sseCancel()
	sseReq, err := http.NewRequestWithContext(sseCtx, http.MethodGet, baseURL+"/api/v1/projects/proj-1/events/stream", nil)
	if err != nil {
		t.Fatalf("new SSE request: %v", err)
	}
	sseReq.Header.Set("Authorization", wantAuth)
	sseReq.Header.Set("Last-Event-ID", wantLastEventID)
	sseReq.Header.Set("Accept", "text/event-stream")

	sseResp, err := client.Do(sseReq)
	if err != nil {
		t.Fatalf("SSE request failed: %v", err)
	}
	defer sseResp.Body.Close()

	if sseResp.StatusCode != http.StatusOK {
		t.Fatalf("SSE status = %d; want 200", sseResp.StatusCode)
	}
	if sseResp.ProtoMajor != 2 {
		t.Fatalf("SSE response ProtoMajor = %d (Proto=%s); want HTTP/2", sseResp.ProtoMajor, sseResp.Proto)
	}
	if sseResp.TLS == nil || sseResp.TLS.NegotiatedProtocol != "h2" {
		t.Fatalf("SSE negotiated ALPN = %+v; want h2", sseResp.TLS)
	}

	// Verify response headers preserved end-to-end and no wildcard CORS added.
	for header, want := range map[string]string{
		"Content-Type":          "text/event-stream; charset=utf-8",
		"Cache-Control":         "no-cache, no-transform",
		"X-Accel-Buffering":     "no",
		"X-Kodema-Event-Cursor": wantCursorHdr,
	} {
		if got := sseResp.Header.Get(header); got != want {
			t.Fatalf("response header %s = %q; want %q", header, got, want)
		}
	}
	if got := sseResp.Header.Get("Access-Control-Allow-Origin"); got != "" {
		t.Fatalf("unexpected Access-Control-Allow-Origin header = %q; gateway must stay single-origin", got)
	}

	// Chunk 1 must arrive immediately while the upstream handler is still blocked on releaseChunk2.
	reader := bufio.NewReader(sseResp.Body)
	chunk1 := readSSEBlock(t, reader, 2*time.Second)
	wantChunk1 := "id: cursor-00042\nevent: thread.created\ndata: {\"seq\":42}"
	if chunk1 != wantChunk1 {
		t.Fatalf("chunk 1 = %q; want %q", chunk1, wantChunk1)
	}

	// 2. While the SSE stream remains open, multiplex concurrent POST and GET calls over HTTP/2.
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for i := range 4 {
		wg.Add(2)
		go func(idx int) {
			defer wg.Done()
			req, reqErr := http.NewRequestWithContext(sseCtx, http.MethodPost, baseURL+"/api/v1/projects/proj-1/threads", strings.NewReader(fmt.Sprintf(`{"n":%d}`, idx)))
			if reqErr != nil {
				errCh <- reqErr
				return
			}
			req.Header.Set("Authorization", wantAuth)
			req.Header.Set("Content-Type", "application/json")
			resp, doErr := client.Do(req)
			if doErr != nil {
				errCh <- fmt.Errorf("concurrent POST %d: %w", idx, doErr)
				return
			}
			defer resp.Body.Close()
			_, _ = io.Copy(io.Discard, resp.Body)
			if resp.StatusCode != http.StatusOK || resp.ProtoMajor != 2 {
				errCh <- fmt.Errorf("concurrent POST %d: status=%d proto=%s", idx, resp.StatusCode, resp.Proto)
			}
		}(i)
		go func(idx int) {
			defer wg.Done()
			req, reqErr := http.NewRequestWithContext(sseCtx, http.MethodGet, baseURL+"/api/v1/projects/proj-1/threads", nil)
			if reqErr != nil {
				errCh <- reqErr
				return
			}
			req.Header.Set("Authorization", wantAuth)
			resp, doErr := client.Do(req)
			if doErr != nil {
				errCh <- fmt.Errorf("concurrent GET %d: %w", idx, doErr)
				return
			}
			defer resp.Body.Close()
			_, _ = io.Copy(io.Discard, resp.Body)
			if resp.StatusCode != http.StatusOK || resp.ProtoMajor != 2 {
				errCh <- fmt.Errorf("concurrent GET %d: status=%d proto=%s", idx, resp.StatusCode, resp.Proto)
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for reqErr := range errCh {
		t.Fatal(reqErr)
	}

	// 3. Release chunk 2 and verify immediate delivery while upstream still remains open.
	close(releaseChunk2)
	chunk2 := readSSEBlock(t, reader, 2*time.Second)
	wantChunk2 := "id: cursor-00043\nevent: task.updated\ndata: {\"seq\":43}"
	if chunk2 != wantChunk2 {
		t.Fatalf("chunk 2 = %q; want %q", chunk2, wantChunk2)
	}
	close(releaseClose)
	_, _ = io.Copy(io.Discard, reader)

	// Verify upstream observations.
	mu.Lock()
	defer mu.Unlock()
	if gotAuth != wantAuth {
		t.Fatalf("upstream Authorization = %q; want %q", gotAuth, wantAuth)
	}
	if gotLastEventID != wantLastEventID {
		t.Fatalf("upstream Last-Event-ID = %q; want %q", gotLastEventID, wantLastEventID)
	}
	if !gotUpstreamH2 {
		t.Fatal("gateway did not negotiate HTTP/2 with TLS upstream")
	}
	if gotPostCount != 4 || gotGetCount != 4 {
		t.Fatalf("concurrent counts: POST=%d GET=%d; want 4 each", gotPostCount, gotGetCount)
	}
}

func TestGatewayServeTLSNegotiatesHTTP2WithBareTLSConfigAndSupportsHTTP11Fallback(t *testing.T) {
	tlsBundle, err := EnsureTLS(TLSConfig{Dir: filepath.Join(t.TempDir(), "tls")})
	if err != nil {
		t.Fatalf("EnsureTLS: %v", err)
	}
	cert, err := tls.LoadX509KeyPair(tlsBundle.LeafCertPath, tlsBundle.LeafKeyPath)
	if err != nil {
		t.Fatalf("LoadX509KeyPair: %v", err)
	}
	pool, err := tlsBundle.CertPool()
	if err != nil {
		t.Fatalf("CertPool: %v", err)
	}

	// Pass a bare tls.Config with empty NextProtos to verify Gateway.ServeTLS
	// clones it and enables HTTP/2 without mutating the caller's struct.
	bareTLS := &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
	}

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok")
	}))
	defer upstream.Close()

	baseURL, _ := startTestTLSGateway(t, upstream.URL, bareTLS, nil)

	h2Client := newHTTP2TestClient(pool)
	defer h2Client.CloseIdleConnections()
	resp, err := h2Client.Get(baseURL + "/healthz")
	if err != nil {
		t.Fatalf("HTTP/2 GET failed: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.ProtoMajor != 2 {
		t.Fatalf("ProtoMajor = %d (Proto=%s); want 2", resp.ProtoMajor, resp.Proto)
	}
	if len(bareTLS.NextProtos) != 0 {
		t.Fatalf("Gateway.ServeTLS mutated caller TLS config NextProtos: %v", bareTLS.NextProtos)
	}

	// HTTP/1.1-only clients must continue to negotiate HTTP/1.1 cleanly.
	h1Client := &http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12},
			TLSNextProto:    make(map[string]func(string, *tls.Conn) http.RoundTripper),
		},
	}
	defer h1Client.CloseIdleConnections()
	h1Resp, err := h1Client.Get(baseURL + "/healthz")
	if err != nil {
		t.Fatalf("HTTP/1.1 GET failed: %v", err)
	}
	_, _ = io.Copy(io.Discard, h1Resp.Body)
	_ = h1Resp.Body.Close()
	if h1Resp.ProtoMajor != 1 {
		t.Fatalf("HTTP/1.1 fallback ProtoMajor = %d; want 1", h1Resp.ProtoMajor)
	}
}

func TestGatewaySSEClientDisconnectAndShutdownTeardown(t *testing.T) {
	tlsBundle, err := EnsureTLS(TLSConfig{Dir: filepath.Join(t.TempDir(), "tls")})
	if err != nil {
		t.Fatalf("EnsureTLS: %v", err)
	}
	tlsCfg, err := tlsBundle.ServerTLSConfig()
	if err != nil {
		t.Fatalf("ServerTLSConfig: %v", err)
	}
	pool, err := tlsBundle.CertPool()
	if err != nil {
		t.Fatalf("CertPool: %v", err)
	}

	t.Run("client disconnect cancels upstream promptly", func(t *testing.T) {
		upstreamCanceled := make(chan struct{})
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			rc := http.NewResponseController(w)
			_, _ = io.WriteString(w, "data: connected\n\n")
			_ = rc.Flush()
			<-r.Context().Done()
			close(upstreamCanceled)
		}))
		defer upstream.Close()

		baseURL, _ := startTestTLSGateway(t, upstream.URL, tlsCfg, nil)
		client := newHTTP2TestClient(pool)
		defer client.CloseIdleConnections()

		reqCtx, reqCancel := context.WithCancel(context.Background())
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, baseURL+"/api/v1/projects/proj-1/events/stream", nil)
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("SSE GET failed: %v", err)
		}
		if resp.ProtoMajor != 2 {
			t.Fatalf("ProtoMajor = %d; want 2", resp.ProtoMajor)
		}
		reader := bufio.NewReader(resp.Body)
		if got := readSSEBlock(t, reader, 2*time.Second); got != "data: connected" {
			t.Fatalf("first SSE block = %q; want data: connected", got)
		}

		// Disconnect mid-stream.
		reqCancel()
		_ = resp.Body.Close()

		select {
		case <-upstreamCanceled:
		case <-time.After(2 * time.Second):
			t.Fatal("upstream SSE handler did not observe context cancellation after client disconnect")
		}
	})

	t.Run("gateway shutdown tears down active SSE streams promptly", func(t *testing.T) {
		upstreamCanceled := make(chan struct{})
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			rc := http.NewResponseController(w)
			_, _ = io.WriteString(w, "data: open\n\n")
			_ = rc.Flush()
			<-r.Context().Done()
			close(upstreamCanceled)
		}))
		defer upstream.Close()

		baseURL, stopGW := startTestTLSGateway(t, upstream.URL, tlsCfg, nil)
		client := newHTTP2TestClient(pool)
		defer client.CloseIdleConnections()

		resp, err := client.Get(baseURL + "/api/v1/projects/proj-1/events/stream")
		if err != nil {
			t.Fatalf("SSE GET failed: %v", err)
		}
		defer resp.Body.Close()
		reader := bufio.NewReader(resp.Body)
		if got := readSSEBlock(t, reader, 2*time.Second); got != "data: open" {
			t.Fatalf("first SSE block = %q; want data: open", got)
		}

		// Cancel gateway context while the SSE client is still connected.
		// Shutdown must complete promptly instead of waiting gatewayShutdownTimeout (10s).
		start := time.Now()
		if err := stopGW(); err != nil {
			t.Fatalf("Gateway.ServeTLS shutdown error: %v", err)
		}
		if elapsed := time.Since(start); elapsed >= 2*time.Second {
			t.Fatalf("Gateway.ServeTLS took %s to shut down with open SSE stream; want < 2s", elapsed)
		}
		select {
		case <-upstreamCanceled:
		case <-time.After(2 * time.Second):
			t.Fatal("upstream SSE handler was not canceled on gateway shutdown")
		}
	})
}
