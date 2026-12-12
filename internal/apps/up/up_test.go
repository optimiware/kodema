package up

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/asn1"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/fault"
)

func TestDetectRuntimeDeterministicOrderAndOverrides(t *testing.T) {
	t.Run("explicit --socket wins over env and candidates", func(t *testing.T) {
		home := "/Users/alice"
		got, err := DetectRuntime(context.Background(), DetectOptions{
			ExplicitSocket: "unix:///custom/orb.sock",
			GOOS:           "darwin",
			HomeDir:        home,
			Getenv: func(k string) string {
				if k == "DOCKER_HOST" {
					return "unix:///env/docker.sock"
				}
				return ""
			},
			StatSocket: func(p string) bool { return p == "/custom/orb.sock" },
			PingSocket: func(_ context.Context, p string) (RuntimeKind, error) {
				if p == "/custom/orb.sock" {
					return KindDocker, nil
				}
				return "", fmt.Errorf("unexpected %s", p)
			},
		})
		if err != nil {
			t.Fatalf("DetectRuntime failed: %v", err)
		}
		if got.SocketPath != "/custom/orb.sock" || got.Kind != KindDocker || got.HostAlias != "host.docker.internal" {
			t.Fatalf("unexpected runtime: %+v", got)
		}
	})

	t.Run("CONTAINER_HOST and DOCKER_HOST precedence", func(t *testing.T) {
		got, err := DetectRuntime(context.Background(), DetectOptions{
			GOOS:    "linux",
			HomeDir: "/home/dev",
			Getenv: func(k string) string {
				switch k {
				case "CONTAINER_HOST":
					return "unix:///run/user/1000/podman/podman.sock"
				case "DOCKER_HOST":
					return "unix:///var/run/docker.sock"
				default:
					return ""
				}
			},
			StatSocket: func(string) bool { return true },
			PingSocket: func(_ context.Context, p string) (RuntimeKind, error) {
				if strings.Contains(p, "podman") {
					return KindPodman, nil
				}
				return KindDocker, nil
			},
		})
		if err != nil {
			t.Fatalf("DetectRuntime failed: %v", err)
		}
		if got.SocketPath != "/run/user/1000/podman/podman.sock" || got.Kind != KindPodman || got.HostAlias != "host.containers.internal" {
			t.Fatalf("unexpected runtime: %+v", got)
		}
	})

	t.Run("macOS candidate order covers Podman Machine subdirs, OrbStack, Docker Desktop, Colima", func(t *testing.T) {
		home := t.TempDir()
		machineDir := filepath.Join(home, ".local", "share", "containers", "podman", "machine")
		if err := os.MkdirAll(filepath.Join(machineDir, "applehv"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(machineDir, "libkrun", "podman-machine-default"), 0o755); err != nil {
			t.Fatal(err)
		}

		paths := CandidateSocketPaths(DetectOptions{
			GOOS:        "darwin",
			HomeDir:     home,
			Getenv:      func(string) string { return "" },
			UserTempDir: func() string { return "" },
			ReadDir:     onlyUnder(home),
		})
		wantOrder := []string{
			filepath.Join(machineDir, "podman.sock"),
			filepath.Join(machineDir, "applehv", "podman.sock"),
			filepath.Join(machineDir, "libkrun", "podman.sock"),
			filepath.Join(machineDir, "libkrun", "podman-machine-default", "podman.sock"),
			filepath.Join(home, ".orbstack", "run", "docker.sock"),
			filepath.Join(home, ".docker", "run", "docker.sock"),
			filepath.Join(home, ".colima", "default", "docker.sock"),
			"/run/podman/podman.sock",
			"/var/run/docker.sock",
		}
		if len(paths) != len(wantOrder) {
			t.Fatalf("candidate count = %d, want %d\ngot:  %v\nwant: %v", len(paths), len(wantOrder), paths, wantOrder)
		}
		for i := range wantOrder {
			if paths[i] != wantOrder[i] {
				t.Fatalf("candidate[%d] = %q, want %q", i, paths[i], wantOrder[i])
			}
		}

		// When only OrbStack is running, OrbStack is selected.
		orbSock := filepath.Join(home, ".orbstack", "run", "docker.sock")
		got, err := DetectRuntime(context.Background(), DetectOptions{
			GOOS:        "darwin",
			HomeDir:     home,
			Getenv:      func(string) string { return "" },
			UserTempDir: func() string { return "" },
			ReadDir:     onlyUnder(home),
			StatSocket:  func(p string) bool { return p == orbSock || p == "/var/run/docker.sock" },
			PingSocket: func(_ context.Context, p string) (RuntimeKind, error) {
				if p == orbSock {
					return KindDocker, nil
				}
				return "", fmt.Errorf("not running")
			},
		})
		if err != nil {
			t.Fatalf("DetectRuntime OrbStack failed: %v", err)
		}
		if got.Provider != "orbstack" || got.SocketPath != orbSock || got.Kind != KindDocker {
			t.Fatalf("got %+v, want orbstack", got)
		}
	})

	t.Run("Podman Machine API sockets under the temporary directories follow the machine directory", func(t *testing.T) {
		home := t.TempDir()
		// The user's TMPDIR, and a stand-in for /tmp/podman, where Podman puts
		// the socket when it runs without TMPDIR.
		tmp := t.TempDir()
		podmanDir := filepath.Join(tmp, "podman")
		slashTmpPodman := t.TempDir()
		for dir, names := range map[string][]string{
			podmanDir:      {"podman-machine-default-api.sock", "podman-machine-default-gvproxy.sock", "other-api.sock", "gvproxy.log"},
			slashTmpPodman: {"podman-machine-default-api.sock"},
		} {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				t.Fatal(err)
			}
			for _, name := range names {
				if err := os.WriteFile(filepath.Join(dir, name), nil, 0o600); err != nil {
					t.Fatal(err)
				}
			}
		}
		readDir := func(dir string) ([]os.DirEntry, error) {
			if dir == "/tmp/podman" {
				return os.ReadDir(slashTmpPodman)
			}
			return os.ReadDir(dir)
		}
		candidates := func(goos, tmpDir string) []string {
			return CandidateSocketPaths(DetectOptions{
				GOOS:        goos,
				HomeDir:     home,
				ReadDir:     readDir,
				UserTempDir: func() string { return tmp + "/" },
				Getenv: func(k string) string {
					if k == "TMPDIR" {
						return tmpDir
					}
					return ""
				},
			})
		}
		machineSocket := filepath.Join(home, ".local", "share", "containers", "podman", "machine", "podman.sock")
		orbStack := filepath.Join(home, ".orbstack", "run", "docker.sock")
		for _, tc := range []struct {
			name, goos, tmpDir string
			want               []string
		}{
			{"with TMPDIR", "darwin", tmp + "/", []string{
				machineSocket,
				filepath.Join(podmanDir, "other-api.sock"),
				filepath.Join(podmanDir, "podman-machine-default-api.sock"),
				"/tmp/podman/podman-machine-default-api.sock",
				orbStack,
			}},
			{"without TMPDIR, from the per-user temporary directory", "darwin", "", []string{
				machineSocket,
				filepath.Join(podmanDir, "other-api.sock"),
				filepath.Join(podmanDir, "podman-machine-default-api.sock"),
				"/tmp/podman/podman-machine-default-api.sock",
				orbStack,
			}},
			{"on Linux, where a machine socket is not there", "linux", tmp, []string{
				machineSocket,
				orbStack,
			}},
		} {
			if got := candidates(tc.goos, tc.tmpDir); len(got) < len(tc.want) || !slices.Equal(got[:len(tc.want)], tc.want) {
				t.Errorf("%s: candidates = %v, want them to start with %v", tc.name, got, tc.want)
			}
		}
	})

	t.Run("the recorded socket follows the explicit overrides and precedes the candidates", func(t *testing.T) {
		recorded := DetectedRuntime{Kind: KindPodman, Provider: "--socket", SocketPath: "/recorded/podman.sock"}
		detect := func(explicit string, reachable ...string) (DetectedRuntime, error) {
			return DetectRuntime(context.Background(), DetectOptions{
				ExplicitSocket: explicit,
				Recorded:       recorded,
				GOOS:           "linux",
				HomeDir:        "/home/dev",
				Getenv: func(k string) string {
					if k == "XDG_RUNTIME_DIR" {
						return "/run/user/1000"
					}
					return ""
				},
				ReadDir:    func(string) ([]os.DirEntry, error) { return nil, os.ErrNotExist },
				StatSocket: func(p string) bool { return slices.Contains(reachable, p) },
				PingSocket: func(context.Context, string) (RuntimeKind, error) { return KindPodman, nil },
			})
		}
		candidate := "/run/user/1000/podman/podman.sock"

		got, err := detect("", recorded.SocketPath, candidate)
		if err != nil || got != (DetectedRuntime{Kind: KindPodman, Provider: "--socket", SocketPath: recorded.SocketPath, HostAlias: "host.containers.internal"}) {
			t.Fatalf("with a reachable recorded socket: %+v, %v", got, err)
		}
		got, err = detect("/explicit/podman.sock", "/explicit/podman.sock", recorded.SocketPath)
		if err != nil || got.SocketPath != "/explicit/podman.sock" {
			t.Fatalf("with --socket: %+v, %v", got, err)
		}
		got, err = detect("", candidate)
		if err != nil || got.SocketPath != candidate || got.Provider != "podman-rootless" {
			t.Fatalf("with a recorded socket that is gone: %+v, %v", got, err)
		}
	})

	t.Run("Linux XDG_RUNTIME_DIR rootless Podman precedes system sockets", func(t *testing.T) {
		paths := CandidateSocketPaths(DetectOptions{
			GOOS:    "linux",
			HomeDir: "/home/dev",
			Getenv: func(k string) string {
				if k == "XDG_RUNTIME_DIR" {
					return "/run/user/1001"
				}
				return ""
			},
			ReadDir: func(string) ([]os.DirEntry, error) { return nil, os.ErrNotExist },
		})
		if len(paths) == 0 || paths[0] != "/run/user/1001/podman/podman.sock" {
			t.Fatalf("first candidate = %v, want /run/user/1001/podman/podman.sock", paths)
		}
	})

	t.Run("live Unix socket ping distinguishes Podman vs Docker", func(t *testing.T) {
		// Short path under /tmp so macOS/Linux sun_path stays well under 104 bytes.
		sockDir, err := os.MkdirTemp("/tmp", "kdm-sock-*")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.RemoveAll(sockDir) })

		podmanSock := filepath.Join(sockDir, "podman.sock")
		ln, err := net.Listen("unix", podmanSock)
		if err != nil {
			t.Fatalf("listen unix: %v", err)
		}
		srv := &http.Server{
			Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/_ping" {
					w.Header().Set("Libpod-Api-Version", "5.4.0")
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte("OK"))
					return
				}
				http.NotFound(w, r)
			}),
		}
		go func() { _ = srv.Serve(ln) }()
		t.Cleanup(func() { _ = srv.Close() })

		got, err := DetectRuntime(context.Background(), DetectOptions{
			ExplicitSocket: podmanSock,
			GOOS:           "linux",
		})
		if err != nil {
			t.Fatalf("live unix DetectRuntime failed: %v", err)
		}
		if got.Kind != KindPodman || got.HostAlias != "host.containers.internal" {
			t.Fatalf("expected Podman from Libpod-Api-Version header, got %+v", got)
		}
	})

	t.Run("platform-specific actionable remediation when no socket is reachable", func(t *testing.T) {
		_, darwinErr := DetectRuntime(context.Background(), DetectOptions{
			GOOS:       "darwin",
			HomeDir:    "/Users/alice",
			Getenv:     func(string) string { return "" },
			ReadDir:    func(string) ([]os.DirEntry, error) { return nil, os.ErrNotExist },
			StatSocket: func(string) bool { return false },
		})
		if darwinErr == nil || !strings.Contains(darwinErr.Error(), "orb start") || !strings.Contains(darwinErr.Error(), "podman machine start") {
			t.Fatalf("darwin error missing macOS remediation: %v", darwinErr)
		}

		_, linuxErr := DetectRuntime(context.Background(), DetectOptions{
			GOOS:       "linux",
			HomeDir:    "/home/alice",
			Getenv:     func(string) string { return "" },
			ReadDir:    func(string) ([]os.DirEntry, error) { return nil, os.ErrNotExist },
			StatSocket: func(string) bool { return false },
		})
		if linuxErr == nil || !strings.Contains(linuxErr.Error(), "systemctl --user enable --now podman.socket") {
			t.Fatalf("linux error missing systemd remediation: %v", linuxErr)
		}
	})
}

func TestResolveStateDirAndPurgeSafety(t *testing.T) {
	home := filepath.Join(t.TempDir(), "Users", "alice")
	if err := os.MkdirAll(home, 0o755); err != nil {
		t.Fatal(err)
	}

	gotDefault, err := ResolveStateDir(StateDirOptions{
		GOOS:         "darwin",
		HomeDir:      home,
		InstanceName: "dev-stack",
	})
	if err != nil {
		t.Fatalf("ResolveStateDir default failed: %v", err)
	}
	wantDefault := filepath.Join(evalExistingAncestors(home), ".kodema", "instances", "dev-stack")
	if gotDefault != wantDefault {
		t.Fatalf("default state dir = %q, want %q", gotDefault, wantDefault)
	}

	// Refuse /tmp, /var/tmp, and non-$HOME paths on darwin unless AllowUnsharedStateDir is set.
	for _, unshared := range []string{"/tmp/kodema-test", "/var/tmp/kodema-test", "/opt/kodema"} {
		_, err := ResolveStateDir(StateDirOptions{
			GOOS:             "darwin",
			HomeDir:          home,
			InstanceName:     "default",
			ExplicitStateDir: unshared,
		})
		if err == nil || !strings.Contains(err.Error(), "--allow-unshared-state-dir") {
			t.Fatalf("expected darwin virtiofs refusal for %q, got %v", unshared, err)
		}

		allowed, err := ResolveStateDir(StateDirOptions{
			GOOS:                  "darwin",
			HomeDir:               home,
			InstanceName:          "default",
			ExplicitStateDir:      unshared,
			AllowUnsharedStateDir: true,
		})
		if err != nil || allowed == "" {
			t.Fatalf("expected --allow-unshared-state-dir to permit %q, got %v", unshared, err)
		}
	}

	// Refuse degenerate paths on all platforms.
	for _, bad := range []string{"/", "relative/path", home, filepath.Dir(home)} {
		if _, err := ResolveStateDir(StateDirOptions{
			GOOS:             "linux",
			HomeDir:          home,
			InstanceName:     "default",
			ExplicitStateDir: bad,
		}); err == nil {
			t.Fatalf("expected degenerate state dir %q to be refused", bad)
		}
	}

	// Marker and safe purge behavior: unknown files keep marker intact so a retry works.
	stateDir := filepath.Join(home, ".kodema", "instances", "alpha")
	if err := EnsureInstanceStateDir(stateDir, "alpha"); err != nil {
		t.Fatalf("EnsureInstanceStateDir: %v", err)
	}
	if err := EnsureInstanceStateDir(stateDir, "beta"); err == nil {
		t.Fatal("expected foreign instance marker refusal")
	}
	userFile := filepath.Join(stateDir, "notes.txt")
	if err := os.WriteFile(userFile, []byte("keep me"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := PurgeInstanceStateDir(stateDir, "alpha"); err == nil {
		t.Fatal("PurgeInstanceStateDir must refuse unknown user files")
	}
	if err := os.Remove(userFile); err != nil {
		t.Fatal(err)
	}
	// The quickstart has the reader store a Git credential in the instance.
	if err := os.WriteFile(filepath.Join(stateDir, "git-credentials"), []byte("https://kodema:token@127.0.0.1%3a8443\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := PurgeInstanceStateDir(stateDir, "alpha"); err != nil {
		t.Fatalf("second PurgeInstanceStateDir after removing unknown file failed: %v", err)
	}
	if _, err := os.Stat(stateDir); !os.IsNotExist(err) {
		t.Fatalf("stateDir still exists after purge: %v", err)
	}
}

func TestEnsureTLSStrictRFC5280AndReuse(t *testing.T) {
	tlsDir := filepath.Join(t.TempDir(), "tls")
	first, err := EnsureTLS(TLSConfig{
		Dir:   tlsDir,
		Hosts: []string{"127.0.0.1:8443", "kodema.local"},
	})
	if err != nil {
		t.Fatalf("EnsureTLS first call failed: %v", err)
	}
	if first.ReusedCA || first.ReusedLeaf {
		t.Fatalf("first generation reported reuse: %+v", first)
	}

	// Verify 0600 private key permissions.
	for _, keyPath := range []string{first.CAKeyPath, first.LeafKeyPath} {
		info, statErr := os.Stat(keyPath)
		if statErr != nil {
			t.Fatal(statErr)
		}
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("%s mode = %04o, want 0600", keyPath, info.Mode().Perm())
		}
	}

	// Parse CA and check strict RFC 5280 extensions: BasicConstraints CA:TRUE + critical KeyUsage(keyCertSign|cRLSign).
	caBlock, _ := pem.Decode(first.CACertPEM)
	if caBlock == nil {
		t.Fatal("CA PEM failed to decode")
	}
	caCert, err := x509.ParseCertificate(caBlock.Bytes)
	if err != nil {
		t.Fatalf("parse CA cert: %v", err)
	}
	if !caCert.IsCA || !caCert.BasicConstraintsValid {
		t.Fatal("CA certificate missing BasicConstraints CA:TRUE")
	}
	wantUsage := x509.KeyUsageCertSign | x509.KeyUsageCRLSign
	if caCert.KeyUsage&wantUsage != wantUsage {
		t.Fatalf("CA KeyUsage = %v, want keyCertSign|cRLSign", caCert.KeyUsage)
	}
	keyUsageOID := asn1.ObjectIdentifier{2, 5, 29, 15}
	foundCriticalKU := false
	for _, ext := range caCert.Extensions {
		if ext.Id.Equal(keyUsageOID) && ext.Critical {
			foundCriticalKU = true
		}
	}
	if !foundCriticalKU {
		t.Fatal("CA KeyUsage extension is not marked critical (required by strict RFC 5280 verifiers)")
	}
	if len(caCert.SubjectKeyId) == 0 {
		t.Fatal("CA certificate has no SubjectKeyIdentifier")
	}

	// Verify leaf chain and SANs.
	leafBytes, err := os.ReadFile(first.LeafCertPath)
	if err != nil {
		t.Fatal(err)
	}
	leafBlock, _ := pem.Decode(leafBytes)
	leafCert, err := x509.ParseCertificate(leafBlock.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	pool, err := first.CertPool()
	if err != nil {
		t.Fatal(err)
	}
	for _, host := range []string{"localhost", "127.0.0.1", "::1", "host.containers.internal", "host.docker.internal", "kodema.local"} {
		if _, err := leafCert.Verify(x509.VerifyOptions{
			DNSName:   host,
			Roots:     pool,
			KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		}); err != nil {
			t.Fatalf("leaf failed verification for %q: %v", host, err)
		}
	}

	// Second call with identical SANs must reuse both CA and leaf.
	second, err := EnsureTLS(TLSConfig{
		Dir:   tlsDir,
		Hosts: []string{"127.0.0.1:8443", "kodema.local"},
	})
	if err != nil {
		t.Fatalf("EnsureTLS second call failed: %v", err)
	}
	if !second.ReusedCA || !second.ReusedLeaf {
		t.Fatalf("expected CA and leaf reuse on restart, got %+v", second)
	}
}

func TestSingleOriginGatewayRoutingHeadersAndSSE(t *testing.T) {
	type observedReq struct {
		upstream string
		method   string
		path     string
		rawQuery string
		auth     string
		ctype    string
		xff      string
		xfh      string
		xfp      string
		xfPrefix string
	}
	var (
		mu       sync.Mutex
		observed []observedReq
	)
	record := func(name string, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		observed = append(observed, observedReq{
			upstream: name,
			method:   r.Method,
			path:     r.URL.Path,
			rawQuery: r.URL.RawQuery,
			auth:     r.Header.Get("Authorization"),
			ctype:    r.Header.Get("Content-Type"),
			xff:      r.Header.Get("X-Forwarded-For"),
			xfh:      r.Header.Get("X-Forwarded-Host"),
			xfp:      r.Header.Get("X-Forwarded-Proto"),
			xfPrefix: r.Header.Get("X-Forwarded-Prefix"),
		})
	}

	sseChunkSent := make(chan struct{})
	releaseSSE := make(chan struct{})

	serverUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		record("server", r)
		if r.URL.Path == "/api/v1/events/stream" {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			flusher := w.(http.Flusher)
			_, _ = io.WriteString(w, "data: first-event\n\n")
			flusher.Flush()
			close(sseChunkSent)
			<-releaseSSE
			_, _ = io.WriteString(w, "data: second-event\n\n")
			flusher.Flush()
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"upstream":"server","path":%q}`, r.URL.Path)
	}))
	defer serverUpstream.Close()

	authUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		record("auth", r)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"upstream":"auth","path":%q}`, r.URL.Path)
	}))
	defer authUpstream.Close()

	gitUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		record("git", r)
		w.Header().Set("Content-Type", "application/x-git-upload-pack-advertisement")
		_, _ = fmt.Fprintf(w, "git:%s?%s", r.URL.Path, r.URL.RawQuery)
	}))
	defer gitUpstream.Close()

	tlsBundle, err := EnsureTLS(TLSConfig{Dir: filepath.Join(t.TempDir(), "tls")})
	if err != nil {
		t.Fatal(err)
	}
	tlsCfg, err := tlsBundle.ServerTLSConfig()
	if err != nil {
		t.Fatal(err)
	}
	pool, err := tlsBundle.CertPool()
	if err != nil {
		t.Fatal(err)
	}

	gw, err := NewGateway(GatewayConfig{
		ServerUpstream: serverUpstream.URL,
		AuthHandler:    authUpstream.Config.Handler,
		GitUpstream:    gitUpstream.URL,
	})
	if err != nil {
		t.Fatalf("NewGateway: %v", err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- gw.ServeTLS(ctx, ln, tlsCfg)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	baseURL := "https://" + ln.Addr().String()
	client := &http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12},
		},
		Timeout: 10 * time.Second,
	}

	// 1. Route /git/* -> git upstream with /git stripped and Authorization preserved.
	// The gateway is the edge: X-Forwarded-* sent by the client is dropped.
	gitReq, _ := http.NewRequest(http.MethodGet, baseURL+"/git/demo.git/info/refs?service=git-upload-pack", nil)
	gitReq.Header.Set("Authorization", "Basic Z2l0OnRva2Vu")
	gitReq.Header.Set("X-Forwarded-For", "203.0.113.9")
	gitReq.Header.Set("X-Forwarded-Host", "spoofed.example")
	gitReq.Header.Set("X-Forwarded-Proto", "http")
	gitReq.Header.Set("X-Forwarded-Prefix", "/spoofed")
	gitResp, err := client.Do(gitReq)
	if err != nil {
		t.Fatalf("GET /git/... failed: %v", err)
	}
	gitBody, _ := io.ReadAll(gitResp.Body)
	_ = gitResp.Body.Close()
	if string(gitBody) != "git:/demo.git/info/refs?service=git-upload-pack" {
		t.Fatalf("unexpected git response: %q", string(gitBody))
	}

	// 2. Route /auth/* -> auth upstream.
	authResp, err := client.Get(baseURL + "/auth/.well-known/openid-configuration")
	if err != nil {
		t.Fatalf("GET /auth/... failed: %v", err)
	}
	_ = authResp.Body.Close()
	if authResp.StatusCode != http.StatusOK {
		t.Fatalf("auth status = %d", authResp.StatusCode)
	}

	// 3. Route /api/v1/*, /mcp, /llm/*, /.well-known/*, /healthz, /readyz -> server upstream.
	for _, p := range []string{
		"/api/v1/projects/p1/executions",
		"/mcp",
		"/llm/v1/chat/completions",
		"/.well-known/kodema-configuration",
		"/healthz",
		"/readyz",
	} {
		req, _ := http.NewRequest(http.MethodPost, baseURL+p, strings.NewReader(`{"ok":true}`))
		req.Header.Set("Authorization", "Bearer test-jwt")
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("request %s failed: %v", p, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("request %s status = %d", p, resp.StatusCode)
		}
	}

	// 4. Verify immediate SSE streaming before upstream closes the response.
	sseResp, err := client.Get(baseURL + "/api/v1/events/stream")
	if err != nil {
		t.Fatalf("SSE GET failed: %v", err)
	}
	<-sseChunkSent
	reader := bufio.NewReader(sseResp.Body)
	line, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("read first SSE line while stream still open: %v", err)
	}
	if strings.TrimSpace(line) != "data: first-event" {
		t.Fatalf("first streamed SSE line = %q, want data: first-event", line)
	}
	close(releaseSSE)
	_, _ = io.ReadAll(reader)
	_ = sseResp.Body.Close()

	// 5. A path that is not clean is refused; a trailing slash is fine.
	for p, want := range map[string]int{
		"/git/../auth/token": http.StatusBadRequest,
		"/auth//token":       http.StatusBadRequest,
		"/git/":              http.StatusOK,
	} {
		resp, err := client.Get(baseURL + p)
		if err != nil {
			t.Fatalf("GET %s failed: %v", p, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != want {
			t.Fatalf("GET %s status = %d, want %d", p, resp.StatusCode, want)
		}
	}

	// Verify recorded upstream headers.
	mu.Lock()
	defer mu.Unlock()
	if len(observed) < 8 {
		t.Fatalf("expected >= 8 upstream requests, got %d", len(observed))
	}
	firstGit := observed[0]
	if firstGit.upstream != "git" || firstGit.path != "/demo.git/info/refs" || firstGit.xfPrefix != "/git" {
		t.Fatalf("unexpected git upstream observation: %+v", firstGit)
	}
	if firstGit.auth != "Basic Z2l0OnRva2Vu" || firstGit.xff != "127.0.0.1" || firstGit.xfh != ln.Addr().String() || firstGit.xfp != "https" {
		t.Fatalf("git forwarded headers are not the gateway's own: %+v", firstGit)
	}
	if observed[1].upstream != "auth" || observed[1].path != "/auth/.well-known/openid-configuration" {
		t.Fatalf("unexpected auth upstream observation: %+v", observed[1])
	}
	if observed[2].upstream != "server" || observed[2].auth != "Bearer test-jwt" || observed[2].ctype != "application/json" {
		t.Fatalf("unexpected server upstream observation: %+v", observed[2])
	}
}

func TestDevIssuerPKCEAndDeviceFlow(t *testing.T) {
	var srv *httptest.Server
	var issuer *DevIssuer
	srv = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		issuer.ServeHTTP(w, r)
	}))
	defer srv.Close()

	keyPath := filepath.Join(t.TempDir(), "oidc.key")
	var err error
	issuer, err = NewDevIssuer(DevIssuerConfig{
		Issuer:    srv.URL + "/auth",
		Audience:  srv.URL,
		APIURL:    srv.URL,
		ClientID:  "kodactl",
		KeyPath:   keyPath,
		TenantID:  "tenant-local",
		ProjectID: "project-local",
	})
	if err != nil {
		t.Fatalf("NewDevIssuer: %v", err)
	}

	noRedirectClient := &http.Client{
		Transport: srv.Client().Transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	// PKCE S256 + dynamic loopback port (e.g. 127.0.0.1:59123/callback).
	verifier := "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"
	sum := sha256.Sum256([]byte(verifier))
	challenge := base64.RawURLEncoding.EncodeToString(sum[:])
	redirectURI := "http://127.0.0.1:59123/callback"

	authURL, _ := url.Parse(srv.URL + "/auth/authorize")
	q := authURL.Query()
	q.Set("response_type", "code")
	q.Set("client_id", "kodactl")
	q.Set("redirect_uri", redirectURI)
	q.Set("code_challenge", challenge)
	q.Set("code_challenge_method", "S256")
	q.Set("state", "xyz-state")
	q.Set("nonce", "abc-nonce")
	authURL.RawQuery = q.Encode()

	authResp, err := noRedirectClient.Get(authURL.String())
	if err != nil {
		t.Fatalf("authorize GET: %v", err)
	}
	_ = authResp.Body.Close()
	if authResp.StatusCode != http.StatusFound {
		t.Fatalf("authorize status = %d, want 302", authResp.StatusCode)
	}
	loc, err := url.Parse(authResp.Header.Get("Location"))
	if err != nil {
		t.Fatal(err)
	}
	if loc.Query().Get("state") != "xyz-state" || loc.Query().Get("code") == "" {
		t.Fatalf("unexpected callback location: %s", loc)
	}
	code := loc.Query().Get("code")

	tokenResp, err := srv.Client().PostForm(srv.URL+"/auth/token", url.Values{
		"grant_type":    {"authorization_code"},
		"client_id":     {"kodactl"},
		"code":          {code},
		"redirect_uri":  {redirectURI},
		"code_verifier": {verifier},
	})
	if err != nil {
		t.Fatalf("token POST: %v", err)
	}
	var tokPayload struct {
		AccessToken  string `json:"access_token"`
		IDToken      string `json:"id_token"`
		RefreshToken string `json:"refresh_token"`
	}
	if err := json.NewDecoder(tokenResp.Body).Decode(&tokPayload); err != nil {
		t.Fatal(err)
	}
	_ = tokenResp.Body.Close()
	if tokenResp.StatusCode != http.StatusOK || tokPayload.AccessToken == "" || tokPayload.IDToken == "" || tokPayload.RefreshToken == "" {
		t.Fatalf("token exchange failed: status=%d payload=%+v", tokenResp.StatusCode, tokPayload)
	}

	// An oversized authorize form is refused, not truncated and accepted.
	oversized := q.Encode() + "&pad=" + strings.Repeat("a", maxOIDCFormBytes)
	bigResp, err := noRedirectClient.Post(srv.URL+"/auth/authorize", "application/x-www-form-urlencoded", strings.NewReader(oversized))
	if err != nil {
		t.Fatal(err)
	}
	_ = bigResp.Body.Close()
	if bigResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("oversized authorize POST status = %d, want 400", bigResp.StatusCode)
	}

	// Replaying the single-use authorization code must fail.
	replayResp, err := srv.Client().PostForm(srv.URL+"/auth/token", url.Values{
		"grant_type":    {"authorization_code"},
		"client_id":     {"kodactl"},
		"code":          {code},
		"redirect_uri":  {redirectURI},
		"code_verifier": {verifier},
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = replayResp.Body.Close()
	if replayResp.StatusCode == http.StatusOK {
		t.Fatal("replayed authorization code was accepted")
	}

	// Device flow: pending -> approve -> token issued.
	devResp, err := srv.Client().PostForm(srv.URL+"/auth/device", url.Values{
		"client_id": {"kodactl"},
		"scope":     {"openid profile"},
	})
	if err != nil {
		t.Fatal(err)
	}
	var devStart struct {
		DeviceCode string `json:"device_code"`
		UserCode   string `json:"user_code"`
	}
	_ = json.NewDecoder(devResp.Body).Decode(&devStart)
	_ = devResp.Body.Close()
	if devStart.DeviceCode == "" || devStart.UserCode == "" {
		t.Fatalf("device start incomplete: %+v", devStart)
	}

	pendingResp, err := srv.Client().PostForm(srv.URL+"/auth/token", url.Values{
		"grant_type":  {"urn:ietf:params:oauth:grant-type:device_code"},
		"client_id":   {"kodactl"},
		"device_code": {devStart.DeviceCode},
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = pendingResp.Body.Close()
	if pendingResp.StatusCode == http.StatusOK {
		t.Fatal("unapproved device_code returned a token")
	}

	approveResp, err := srv.Client().PostForm(srv.URL+"/auth/device", url.Values{
		"user_code": {devStart.UserCode},
		"persona":   {"engineer"},
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = approveResp.Body.Close()
	if approveResp.StatusCode != http.StatusOK {
		t.Fatalf("device approve failed: %d", approveResp.StatusCode)
	}

	approvedTokResp, err := srv.Client().PostForm(srv.URL+"/auth/token", url.Values{
		"grant_type":  {"urn:ietf:params:oauth:grant-type:device_code"},
		"client_id":   {"kodactl"},
		"device_code": {devStart.DeviceCode},
	})
	if err != nil {
		t.Fatal(err)
	}
	var deviceTok struct {
		AccessToken string `json:"access_token"`
	}
	if err := json.NewDecoder(approvedTokResp.Body).Decode(&deviceTok); err != nil {
		t.Fatal(err)
	}
	_ = approvedTokResp.Body.Close()
	if approvedTokResp.StatusCode != http.StatusOK || deviceTok.AccessToken == "" {
		t.Fatalf("approved device token exchange failed: %d", approvedTokResp.StatusCode)
	}

	// Issue #80: human OIDC login tokens (PKCE and device flows) must be
	// tenant-scoped (carrying org_id without a project_id claim) so logged-in
	// personas can operate on any project in the tenant, not only project-local.
	decodeClaims := func(jwt string) map[string]any {
		t.Helper()
		parts := strings.Split(jwt, ".")
		if len(parts) != 3 {
			t.Fatalf("malformed JWT: %d parts", len(parts))
		}
		raw, err := base64.RawURLEncoding.DecodeString(parts[1])
		if err != nil {
			t.Fatalf("decode JWT payload: %v", err)
		}
		var claims map[string]any
		if err := json.Unmarshal(raw, &claims); err != nil {
			t.Fatalf("unmarshal JWT claims: %v", err)
		}
		return claims
	}
	for name, tok := range map[string]string{
		"pkce":   tokPayload.AccessToken,
		"device": deviceTok.AccessToken,
	} {
		claims := decodeClaims(tok)
		if claims["org_id"] != "tenant-local" {
			t.Fatalf("%s token org_id = %v; want tenant-local", name, claims["org_id"])
		}
		if _, hasProject := claims["project_id"]; hasProject {
			t.Fatalf("%s token unexpectedly carries project_id claim: %v", name, claims["project_id"])
		}
	}
	if claims := decodeClaims(deviceTok.AccessToken); claims["sub"] != "engineer" {
		t.Fatalf("device token sub = %v; want engineer", claims["sub"])
	}

	// Project-scoped MintAccessToken keeps project_id, while MintTenantAdminToken omits it.
	projAdminJWT, err := issuer.MintAccessToken("admin", time.Hour)
	if err != nil {
		t.Fatalf("MintAccessToken: %v", err)
	}
	if claims := decodeClaims(projAdminJWT); claims["project_id"] != "project-local" {
		t.Fatalf("MintAccessToken project_id = %v; want project-local", claims["project_id"])
	}
	tenantAdminJWT, err := issuer.MintTenantAdminToken(time.Hour)
	if err != nil {
		t.Fatalf("MintTenantAdminToken: %v", err)
	}
	if claims := decodeClaims(tenantAdminJWT); claims["org_id"] != "tenant-local" || claims["project_id"] != nil {
		t.Fatalf("MintTenantAdminToken claims = %v; want org_id=tenant-local without project_id", claims)
	}
}

func TestStackUpStatusAndDownWithMockEngine(t *testing.T) {
	home := t.TempDir()
	// Pre-seed a user `kodema use` context.json to verify `kodema up` never mutates it.
	userContextPath := filepath.Join(home, ".config", "kodema", "context.json")
	if err := os.MkdirAll(filepath.Dir(userContextPath), 0o700); err != nil {
		t.Fatal(err)
	}
	const wantUserContext = "{\"project\":\"pomodoro\"}\n"
	if err := os.WriteFile(userContextPath, []byte(wantUserContext), 0o600); err != nil {
		t.Fatal(err)
	}
	engine := newMockEngine(t)
	rewritingClient := engine.client

	detectOpts := &DetectOptions{
		ExplicitSocket: "/mock/podman.sock",
		GOOS:           "darwin",
		HomeDir:        home,
		StatSocket:     func(string) bool { return true },
		PingSocket:     func(context.Context, string) (RuntimeKind, error) { return KindPodman, nil },
	}

	testPort, err := allocateLoopbackPort()
	if err != nil {
		t.Fatal(err)
	}
	testListen := fmt.Sprintf("127.0.0.1:%d", testPort)
	var out, errOut strings.Builder
	gatewayCtx, stopGateway := context.WithCancel(context.Background())
	defer stopGateway()
	desc, err := Up(context.Background(), UpConfig{
		Instance:   "test",
		ListenAddr: testListen,
		GOOS:       "darwin",
		HomeDir:    home,
		DetectOpts: detectOpts,
		EngineHTTP: rewritingClient,
		Stderr:     &errOut,
		// Up waits for the gateway it spawned, so the test runs a real one.
		SpawnGateway: func(stateDir string) (int, error) {
			go func() { _ = ServeStackGateway(gatewayCtx, stateDir) }()
			return os.Getpid(), nil
		},
		// No server runs behind the mock engine.
		Provision: func(context.Context, provisionConfig) (string, error) { return "kodsvc.test", nil },
	}, &out)
	if err != nil {
		t.Fatalf("Up failed: %v", err)
	}
	for _, want := range []string{
		"using podman",
		"checking container images...",
		"starting postgres (kodema-test-postgres)...",
		"waiting for postgres readiness...",
		"starting nats (kodema-test-nats)...",
		"running database migrations...",
		"starting TLS gateway on " + testListen + "...",
		"bootstrapping tenant tenant-local...",
		"starting kodema server (kodema-test-server)...",
		"waiting for kodema server readiness (https://" + testListen + "/readyz)...",
		"starting git service (kodema-test-git)...",
	} {
		if !strings.Contains(errOut.String(), want) {
			t.Fatalf("Up stderr missing %q:\n%s", want, errOut.String())
		}
	}
	if strings.Contains(out.String(), "starting postgres") || strings.Contains(out.String(), "checking container images") {
		t.Fatalf("Up progress leaked onto stdout:\n%s", out.String())
	}
	if desc.PublicURL != "https://"+testListen {
		t.Fatalf("PublicURL = %q", desc.PublicURL)
	}
	envSh, err := os.ReadFile(filepath.Join(desc.StateDir, "env.sh"))
	if err != nil {
		t.Fatalf("read env.sh: %v", err)
	}
	tenantTokenPath := filepath.Join(desc.StateDir, "tenant-admin-token")
	adminTokenPath := filepath.Join(desc.StateDir, "admin-token")
	tenantTokenBytes, err := os.ReadFile(tenantTokenPath)
	if err != nil {
		t.Fatalf("read tenant-admin-token: %v", err)
	}
	tenantToken := strings.TrimSpace(string(tenantTokenBytes))
	adminTokenBytes, err := os.ReadFile(adminTokenPath)
	if err != nil {
		t.Fatalf("read admin-token: %v", err)
	}
	adminToken := strings.TrimSpace(string(adminTokenBytes))

	for _, want := range []string{
		"KODEMA_URL=",
		"KODEMA_CA_FILE=",
		fmt.Sprintf("export KODEMA_CREDENTIAL_FILE=%s\n", shellSingleQuote(tenantTokenPath)),
		fmt.Sprintf("export KODEMA_TENANT_ADMIN_CREDENTIAL_FILE=%s\n", shellSingleQuote(tenantTokenPath)),
		fmt.Sprintf("export KODEMA_DEFAULT_PROJECT=%s\n", shellSingleQuote(DefaultProjectID)),
	} {
		if !strings.Contains(string(envSh), want) {
			t.Fatalf("env.sh missing %q:\n%s", want, envSh)
		}
	}
	if strings.Contains(string(envSh), "KODEMA_TOKEN=") {
		t.Fatalf("env.sh must not export KODEMA_TOKEN alongside KODEMA_CREDENTIAL_FILE:\n%s", envSh)
	}
	if strings.Contains(string(envSh), "KODEMA_PROJECT=") {
		t.Fatalf("env.sh must not export KODEMA_PROJECT (would override kodema init / kodema use):\n%s", envSh)
	}
	if strings.Contains(string(envSh), "GIT_SSL_CAINFO") {
		t.Fatalf("env.sh must not export global GIT_SSL_CAINFO (would break non-Kodema HTTPS remotes):\n%s", envSh)
	}
	if !strings.Contains(string(envSh), `kodema git configure --origin "$KODEMA_SERVER" --credential-file "$KODEMA_CREDENTIAL_FILE" --global`) {
		t.Fatalf("env.sh missing host-scoped git configure hint:\n%s", envSh)
	}
	if gotContext, readErr := os.ReadFile(userContextPath); readErr != nil || string(gotContext) != wantUserContext {
		t.Fatalf("Up mutated user context.json: got=%q err=%v; want %q", string(gotContext), readErr, wantUserContext)
	}
	// Verify tenant-admin-token is tenant-scoped (no project_id claim), while
	// the legacy admin-token file remains on disk with project_id=project-local.
	decodeJWTClaims := func(raw string) map[string]any {
		t.Helper()
		parts := strings.Split(raw, ".")
		if len(parts) != 3 {
			t.Fatalf("token is not a 3-part JWT")
		}
		payload, decErr := base64.RawURLEncoding.DecodeString(parts[1])
		if decErr != nil {
			t.Fatalf("decode JWT payload: %v", decErr)
		}
		var claims map[string]any
		if decErr := json.Unmarshal(payload, &claims); decErr != nil {
			t.Fatalf("unmarshal JWT claims: %v", decErr)
		}
		return claims
	}
	tenantClaims := decodeJWTClaims(tenantToken)
	if tenantClaims["org_id"] != DefaultTenantID {
		t.Fatalf("tenant-admin-token org_id = %v; want %q", tenantClaims["org_id"], DefaultTenantID)
	}
	if _, hasProject := tenantClaims["project_id"]; hasProject {
		t.Fatalf("tenant-admin-token unexpectedly carries project_id claim: %v", tenantClaims["project_id"])
	}
	adminClaims := decodeJWTClaims(adminToken)
	if adminClaims["project_id"] != DefaultProjectID {
		t.Fatalf("admin-token project_id = %v; want %q", adminClaims["project_id"], DefaultProjectID)
	}
	wantLoginHint := fmt.Sprintf("CLI login:  kodema --server %s --ca-file %s login",
		shellSingleQuote(desc.PublicURL), shellSingleQuote(desc.CACertPath))
	if !strings.Contains(out.String(), wantLoginHint) {
		t.Fatalf("Up stdout missing %q:\n%s", wantLoginHint, out.String())
	}
	wantEnvSource := fmt.Sprintf("source %s", shellSingleQuote(filepath.Join(desc.StateDir, "env.sh")))
	for _, want := range []string{
		"Shell env:  " + wantEnvSource,
		"Docs:       kodema docs quickstart  ('kodema docs' lists all topics)",
		"Next steps:",
		"1. Load local admin env:     " + wantEnvSource,
		"2. Create a project + repo:  kodema init <project>",
		"3. Read version-locked docs: kodema docs quickstart",
		"4. Optional harness setup:   kodema mcp install <claude|opencode|codex|cursor>",
		"kodema docs install --target <agents|claude|opencode|all>",
		`5. Optional Git HTTPS setup: kodema git configure --origin "$KODEMA_SERVER" --credential-file "$KODEMA_CREDENTIAL_FILE" --global`,
	} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("Up stdout missing %q:\n%s", want, out.String())
		}
	}

	// The server container receives the practical workload resource defaults.
	serverEnvText := fmt.Sprint(engine.env(t, "kodema-test-server"))
	for _, want := range []string{"KODEMA_WORKLOAD_MEMORY_LIMIT=2Gi", "KODEMA_WORKLOAD_CPU_LIMIT=2"} {
		if !strings.Contains(serverEnvText, want) {
			t.Fatalf("server env = %s, want %q", serverEnvText, want)
		}
	}

	// The server mounts the socket Podman reports for itself, which on a
	// rootless Podman machine is not /run/podman/podman.sock.
	serverBinds := fmt.Sprint(engine.hostConfig(t, "kodema-test-server")["Binds"])
	if !strings.Contains(serverBinds, "/run/user/501/podman/podman.sock:/var/run/kodema-container.sock") {
		t.Fatalf("server binds = %s, want the engine's own socket", serverBinds)
	}
	// A fresh `kodema up` configures tenant-scoped workload secret rules so
	// project secrets written via secret.write can materialize in workloads
	// across projects in the local tenant.
	secretRulesPath := filepath.Join(desc.StateDir, secretRulesFileName)
	serverEnv := engine.containerEnv(t, "kodema-test-server")
	if !slices.Contains(serverEnv, "KODEMA_SECRET_RULES_FILE="+secretRulesPath) {
		t.Fatalf("server env missing KODEMA_SECRET_RULES_FILE=%s: %v", secretRulesPath, serverEnv)
	}
	rulesData, err := os.ReadFile(secretRulesPath)
	if err != nil {
		t.Fatalf("read secret-rules.json: %v", err)
	}
	var parsedRules localSecretRulesFile
	if err := json.Unmarshal(rulesData, &parsedRules); err != nil {
		t.Fatalf("decode secret-rules.json: %v", err)
	}
	if len(parsedRules.SecretRules) != 1 ||
		parsedRules.SecretRules[0].TenantID != DefaultTenantID ||
		parsedRules.SecretRules[0].ProjectID != "" ||
		!parsedRules.SecretRules[0].AllowAll ||
		len(parsedRules.SecretRules[0].Names) != 0 {
		t.Fatalf("default secret-rules.json = %+v; want tenant-scoped allow_all", parsedRules)
	}
	if strings.Contains(string(rulesData), `"project_id"`) {
		t.Fatalf("default secret-rules.json unexpectedly serialized project_id:\n%s", rulesData)
	}
	// Every container that mounts a host path runs unconfined by SELinux; the
	// broker mounts a named volume only and stays confined.
	for _, name := range []string{"kodema-test-postgres", "kodema-test-bootstrap", "kodema-test-server", "kodema-test-git-init", "kodema-test-git"} {
		if got := fmt.Sprint(engine.hostConfig(t, name)["SecurityOpt"]); got != "[label=disable]" {
			t.Errorf("container %s SecurityOpt = %s, want [label=disable]", name, got)
		}
	}
	if got, set := engine.hostConfig(t, "kodema-test-nats")["SecurityOpt"]; set {
		t.Errorf("container kodema-test-nats SecurityOpt = %v, want none", got)
	}

	// Without --socket, the other commands find the engine the stack recorded.
	recordedOpts := &DetectOptions{
		GOOS:       "darwin",
		HomeDir:    home,
		Getenv:     func(string) string { return "" },
		ReadDir:    func(string) ([]os.DirEntry, error) { return nil, os.ErrNotExist },
		StatSocket: func(path string) bool { return path == "/mock/podman.sock" },
		PingSocket: func(context.Context, string) (RuntimeKind, error) { return KindPodman, nil },
	}
	if recorded, err := Status(context.Background(), StatusConfig{
		Instance:   "test",
		GOOS:       "darwin",
		HomeDir:    home,
		DetectOpts: recordedOpts,
		EngineHTTP: rewritingClient,
	}); err != nil || recorded.Runtime.SocketPath != "/mock/podman.sock" {
		t.Fatalf("Status without --socket = %+v, %v; want the recorded socket", recorded.Runtime, err)
	}

	report, err := Status(context.Background(), StatusConfig{
		Instance:   "test",
		GOOS:       "darwin",
		HomeDir:    home,
		DetectOpts: detectOpts,
		EngineHTTP: rewritingClient,
	})
	if err != nil {
		t.Fatalf("Status failed: %v", err)
	}
	for _, comp := range []string{"postgres", "nats", "server", "git"} {
		if !report.Containers[comp].Running {
			t.Fatalf("container %s not running in Status: %+v", comp, report.Containers[comp])
		}
	}

	// A stale gateway.pid that now names another process is not signaled.
	bystander := exec.Command("sleep", "60")
	if err := bystander.Start(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(desc.StateDir, "gateway.pid"), []byte(strconv.Itoa(bystander.Process.Pid)), 0o600); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = bystander.Process.Kill()
		_ = bystander.Wait()
		if bystander.ProcessState.Sys().(syscall.WaitStatus).Signal() == syscall.SIGTERM {
			t.Error("Down signaled a process that is not the gateway")
		}
	}()

	if err := Down(context.Background(), DownConfig{
		Instance:   "test",
		Purge:      true,
		GOOS:       "darwin",
		HomeDir:    home,
		DetectOpts: detectOpts,
		EngineHTTP: rewritingClient,
	}, &out); err != nil {
		t.Fatalf("Down --purge failed: %v", err)
	}
	if _, err := os.Stat(desc.StateDir); !os.IsNotExist(err) {
		t.Fatalf("state dir still exists after Down --purge: %v", err)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return fn(r)
}

// TestStackServesItsOwnMachineOnly pins the two peer rules: the gateway
// answers this machine and its containers, and the built-in sign-in, which
// asks for no credential, answers loopback only.
func TestStackServesItsOwnMachineOnly(t *testing.T) {
	gw, err := NewGateway(GatewayConfig{
		ServerUpstream: "http://127.0.0.1:1",
		AuthHandler:    http.NotFoundHandler(),
	})
	if err != nil {
		t.Fatal(err)
	}
	issuer, err := NewDevIssuer(DevIssuerConfig{
		Issuer:   "https://127.0.0.1:8443/auth",
		Audience: "https://127.0.0.1:8443",
		APIURL:   "https://127.0.0.1:8443",
		ClientID: "kodactl",
		KeyPath:  filepath.Join(t.TempDir(), "oidc-signing.key"),
		TenantID: "tenant-local",
	})
	if err != nil {
		t.Fatal(err)
	}
	status := func(handler http.Handler, method, path, remoteAddr string) int {
		request := httptest.NewRequest(method, path, strings.NewReader("grant_type=client_credentials&client_id=kodactl"))
		request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		request.RemoteAddr = remoteAddr
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, request)
		return recorder.Code
	}
	if got := status(gw, http.MethodGet, "/auth/jwks.json", "192.0.2.1:4000"); got != http.StatusForbidden {
		t.Fatalf("gateway answered another machine with %d, want 403", got)
	}
	if got := status(gw, http.MethodGet, "/auth/jwks.json", "127.0.0.1:4000"); got != http.StatusNotFound {
		t.Fatalf("gateway answered loopback with %d, want the upstream's 404", got)
	}
	// A container's connection arrives from one of the host's own addresses.
	for _, remoteAddr := range []string{"192.0.2.1:4000", "10.88.0.2:4000"} {
		if got := status(issuer, http.MethodPost, "/auth/token", remoteAddr); got != http.StatusForbidden {
			t.Fatalf("sign-in answered %s with %d, want 403", remoteAddr, got)
		}
		if got := status(issuer, http.MethodGet, "/auth/jwks.json", remoteAddr); got != http.StatusOK {
			t.Fatalf("keys answered %s with %d, want 200", remoteAddr, got)
		}
	}
	if got := status(issuer, http.MethodPost, "/auth/token", "127.0.0.1:4000"); got != http.StatusOK {
		t.Fatalf("sign-in answered loopback with %d, want 200", got)
	}
}

func TestUpNeedsPodman(t *testing.T) {
	_, err := Up(context.Background(), UpConfig{
		HomeDir: t.TempDir(),
		DetectOpts: &DetectOptions{
			ExplicitSocket: "/mock/docker.sock",
			StatSocket:     func(string) bool { return true },
			PingSocket:     func(context.Context, string) (RuntimeKind, error) { return KindDocker, nil },
		},
	}, nil)
	if err == nil || !strings.Contains(err.Error(), "needs Podman") {
		t.Fatalf("Up on a Docker socket = %v, want a refusal that names Podman", err)
	}
}

func TestUpSecretRulesConfiguration(t *testing.T) {
	runMockUp := func(t *testing.T, home string, cfg UpConfig) (StackDescriptor, *mockEngine, error) {
		t.Helper()
		engine := newMockEngine(t)
		port, err := allocateLoopbackPort()
		if err != nil {
			t.Fatal(err)
		}
		gwCtx, stopGW := context.WithCancel(context.Background())
		t.Cleanup(stopGW)
		cfg.Instance = "sec"
		cfg.ListenAddr = fmt.Sprintf("127.0.0.1:%d", port)
		cfg.GOOS = "darwin"
		cfg.HomeDir = home
		cfg.DetectOpts = &DetectOptions{
			ExplicitSocket: "/mock/podman.sock",
			GOOS:           "darwin",
			HomeDir:        home,
			StatSocket:     func(string) bool { return true },
			PingSocket:     func(context.Context, string) (RuntimeKind, error) { return KindPodman, nil },
		}
		cfg.EngineHTTP = engine.client
		cfg.SpawnGateway = func(stateDir string) (int, error) {
			go func() { _ = ServeStackGateway(gwCtx, stateDir) }()
			return os.Getpid(), nil
		}
		cfg.Provision = func(context.Context, provisionConfig) (string, error) { return "kodsvc.test", nil }
		desc, err := Up(context.Background(), cfg, io.Discard)
		return desc, engine, err
	}

	t.Run("exact AllowSecrets writes names list and deduplicates", func(t *testing.T) {
		home := t.TempDir()
		desc, engine, err := runMockUp(t, home, UpConfig{
			TenantID:     "tenant-dev",
			ProjectID:    "project-dev",
			AllowSecrets: []string{"MY_SECRET", "API_KEY", "MY_SECRET"},
		})
		if err != nil {
			t.Fatalf("Up: %v", err)
		}
		path := filepath.Join(desc.StateDir, secretRulesFileName)
		if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0o600 {
			t.Fatalf("secret-rules.json stat/mode = %v, %v; want 0600", info, err)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var parsed localSecretRulesFile
		if err := json.Unmarshal(data, &parsed); err != nil {
			t.Fatal(err)
		}
		if len(parsed.SecretRules) != 1 || parsed.SecretRules[0].AllowAll ||
			parsed.SecretRules[0].TenantID != "tenant-dev" || parsed.SecretRules[0].ProjectID != "project-dev" ||
			!slices.Equal(parsed.SecretRules[0].Names, []string{"MY_SECRET", "API_KEY"}) {
			t.Fatalf("parsed secret-rules.json = %+v", parsed)
		}
		env := engine.containerEnv(t, "kodema-sec-server")
		if !slices.Contains(env, "KODEMA_SECRET_RULES_FILE="+path) {
			t.Fatalf("server env missing KODEMA_SECRET_RULES_FILE=%s", path)
		}

		// Re-running with DenyProjectSecrets removes the stale file and omits the env var.
		_, denyEngine, err := runMockUp(t, home, UpConfig{
			TenantID:           "tenant-dev",
			ProjectID:          "project-dev",
			DenyProjectSecrets: true,
		})
		if err != nil {
			t.Fatalf("Up(DenyProjectSecrets): %v", err)
		}
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("stale secret-rules.json still present: %v", err)
		}
		for _, entry := range denyEngine.containerEnv(t, "kodema-sec-server") {
			if strings.HasPrefix(entry, "KODEMA_SECRET_RULES_FILE=") {
				t.Fatalf("DenyProjectSecrets server env unexpectedly set %s", entry)
			}
		}
	})

	t.Run("rejects reserved KODEMA_TOKEN, invalid names and conflicting options", func(t *testing.T) {
		for _, cfg := range []UpConfig{
			{AllowSecrets: []string{"KODEMA_TOKEN"}},
			{AllowSecrets: []string{"bad_lowercase"}},
			{DenyProjectSecrets: true, AllowSecrets: []string{"MY_SECRET"}},
		} {
			if _, _, err := runMockUp(t, t.TempDir(), cfg); err == nil {
				t.Fatalf("Up(%+v) succeeded; want error", cfg)
			}
		}
	})
}

func TestWorkloadResourceEnv(t *testing.T) {
	if got := workloadResourceEnv(UpConfig{}); !slices.Equal(got, []string{
		"KODEMA_WORKLOAD_MEMORY_LIMIT=" + DefaultWorkloadMemory,
		"KODEMA_WORKLOAD_CPU_LIMIT=" + DefaultWorkloadCPUs,
	}) {
		t.Fatalf("default env = %v", got)
	}
	// Setting only max limits below defaults omits the default limit vars so the
	// runtime's normalizeResourcePolicy clamps the default down cleanly.
	if got := workloadResourceEnv(UpConfig{
		WorkloadMaxMemory: "1Gi",
		WorkloadMaxCPUs:   "1",
	}); !slices.Equal(got, []string{
		"KODEMA_WORKLOAD_MAX_MEMORY_LIMIT=1Gi",
		"KODEMA_WORKLOAD_MAX_CPU_LIMIT=1",
	}) {
		t.Fatalf("max-only env = %v", got)
	}
	if got := workloadResourceEnv(UpConfig{
		WorkloadMemory:    "4Gi",
		WorkloadCPUs:      "3",
		WorkloadMaxMemory: "8Gi",
		WorkloadMaxCPUs:   "6",
	}); !slices.Equal(got, []string{
		"KODEMA_WORKLOAD_MEMORY_LIMIT=4Gi",
		"KODEMA_WORKLOAD_CPU_LIMIT=3",
		"KODEMA_WORKLOAD_MAX_MEMORY_LIMIT=8Gi",
		"KODEMA_WORKLOAD_MAX_CPU_LIMIT=6",
	}) {
		t.Fatalf("explicit env = %v", got)
	}
}

// TestProvisionCreatesWhatIsMissingAndRenewsTheGitCredential drives provision
// against a public API that already holds the project (a repeated `kodema up`)
// and has no Git credential yet.
func TestProvisionCreatesWhatIsMissingAndRenewsTheGitCredential(t *testing.T) {
	var (
		mu    sync.Mutex
		calls []string
	)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/readyz" {
			return
		}
		route, _, ok := api.Match(api.Method(r.Method), r.URL.Path)
		if !ok {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		mu.Lock()
		calls = append(calls, route.Operation+" "+strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
		mu.Unlock()
		if route.Operation == "service.create" || route.Operation == "service.list" {
			if r.URL.Path != "/api/v1/services" {
				t.Errorf("%s hit path %q; want tenant-scoped /api/v1/services", route.Operation, r.URL.Path)
			}
		}
		w.Header().Set("Content-Type", api.MediaType)
		body := `{}`
		switch route.Operation {
		case "project.create":
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"code":"version_conflict","message":"project exists"}`))
			return
		case "service.list":
			body = `{"services":[{"service_id":"git","state":"enabled","roles":["viewer"],"version":3}]}`
		case "service.credential.rotate":
			var env api.Request
			if err := json.NewDecoder(r.Body).Decode(&env); err != nil {
				t.Errorf("decode service.credential.rotate envelope: %v", err)
			}
			var req api.ServiceCredentialRotateRequest
			if err := json.Unmarshal(env.Input, &req); err != nil {
				t.Errorf("decode service.credential.rotate input: %v", err)
			}
			if want := int(gitCredentialTTL / time.Second); req.TTLSeconds != want || req.TTLSeconds <= int((8*time.Hour)/time.Second) {
				t.Errorf("service.credential.rotate ttl_seconds = %d; want %d (> 8h)", req.TTLSeconds, want)
			}
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"code":"unauthenticated","message":"no current service credential to rotate"}`))
			return
		case "service.credential.issue":
			var env api.Request
			if err := json.NewDecoder(r.Body).Decode(&env); err != nil {
				t.Errorf("decode service.credential.issue envelope: %v", err)
			}
			var req api.ServiceCredentialIssueRequest
			if err := json.Unmarshal(env.Input, &req); err != nil {
				t.Errorf("decode service.credential.issue input: %v", err)
			}
			if want := int(gitCredentialTTL / time.Second); req.TTLSeconds != want || req.TTLSeconds <= int((8*time.Hour)/time.Second) {
				t.Errorf("service.credential.issue ttl_seconds = %d; want %d (> 8h)", req.TTLSeconds, want)
			}
			body = `{"state":"current","version":4,"token":"kodsvc.issued"}`
		}
		_, _ = fmt.Fprintf(w, `{"operation":%q,"body":%s}`, route.Operation, body)
	}))
	defer server.Close()
	pool := x509.NewCertPool()
	pool.AddCert(server.Certificate())

	token, err := provision(context.Background(), provisionConfig{
		PublicURL:    server.URL,
		RootCAs:      pool,
		Issuer:       "https://127.0.0.1:8443/auth",
		TenantID:     "tenant-local",
		ProjectID:    "project-local",
		TenantToken:  "tenant-token",
		ProjectToken: "project-token",
		GitOrigins:   []string{"https://127.0.0.1:8443"},
	})
	if err != nil {
		t.Fatalf("provision: %v", err)
	}
	if token != "kodsvc.issued" {
		t.Fatalf("Git credential = %q", token)
	}
	slices.Sort(calls)
	want := []string{
		"membership.grant tenant-token", "membership.grant tenant-token",
		"membership.grant tenant-token", "membership.grant tenant-token",
		"project.create tenant-token",
		"resource.binding.register project-token",
		"service.create tenant-token",
		"service.credential.issue tenant-token",
		"service.credential.rotate tenant-token",
		"service.list tenant-token",
	}
	if !slices.Equal(calls, want) {
		t.Fatalf("operations = %q, want %q", calls, want)
	}
}

// TestProvisionFallsBackToLegacyProjectScopedGitService verifies that an
// existing state directory whose service/git was provisioned under
// project-local before tenant-scoped services still starts cleanly with a
// warning instead of failing.
func TestProvisionFallsBackToLegacyProjectScopedGitService(t *testing.T) {
	var (
		mu    sync.Mutex
		calls []string
	)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/readyz" {
			return
		}
		route, _, ok := api.Match(api.Method(r.Method), r.URL.Path)
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		tok := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		mu.Lock()
		calls = append(calls, route.Operation+" "+r.URL.Path+" "+tok)
		mu.Unlock()
		w.Header().Set("Content-Type", api.MediaType)
		body := `{}`
		switch route.Operation {
		case "project.create", "service.create", "resource.binding.register", "membership.grant":
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"code":"version_conflict","message":"already exists"}`))
			return
		case "service.list":
			if r.URL.Path == "/api/v1/services" {
				body = `{"services":[]}`
			} else {
				body = `{"services":[{"service_id":"git","state":"enabled","roles":["viewer"],"version":7}]}`
			}
		case "service.credential.rotate":
			body = `{"state":"current","version":8,"token":"kodsvc.legacy-rotated"}`
		}
		_, _ = fmt.Fprintf(w, `{"operation":%q,"body":%s}`, route.Operation, body)
	}))
	defer server.Close()
	pool := x509.NewCertPool()
	pool.AddCert(server.Certificate())

	var warnBuf bytes.Buffer
	token, err := provision(context.Background(), provisionConfig{
		PublicURL:    server.URL,
		RootCAs:      pool,
		Issuer:       "https://127.0.0.1:8443/auth",
		TenantID:     "tenant-local",
		ProjectID:    "project-local",
		TenantToken:  "tenant-token",
		ProjectToken: "project-token",
		GitOrigins:   []string{"https://127.0.0.1:8443"},
		Stderr:       &warnBuf,
	})
	if err != nil {
		t.Fatalf("legacy provision: %v", err)
	}
	if token != "kodsvc.legacy-rotated" {
		t.Fatalf("token = %q; want kodsvc.legacy-rotated", token)
	}
	if !strings.Contains(warnBuf.String(), "legacy project-scoped git service") {
		t.Fatalf("warning = %q; want legacy project-scoped git service warning", warnBuf.String())
	}
	foundTenantList := slices.Contains(calls, "service.list /api/v1/services tenant-token")
	foundProjectList := slices.Contains(calls, "service.list /api/v1/projects/project-local/services project-token")
	foundRotate := slices.Contains(calls, "service.credential.rotate /api/v1/services/git/credentials/rotate project-token")
	if !foundTenantList || !foundProjectList || !foundRotate {
		t.Fatalf("unexpected legacy fallback calls: %v", calls)
	}
}

// mockEngine is an engine API that accepts every request `kodema up` makes
// and keeps what each container was created with.
type mockEngine struct {
	mu      sync.Mutex
	created map[string]map[string]any
	// missingImages reports every GET /images/<ref>/json as 404 until pulled.
	missingImages bool
	pulledImages  []string
	// logs is the output every container reports.
	logs   string
	client *http.Client
}

// env returns the Env slice the named container was created with.
func (engine *mockEngine) env(t *testing.T, name string) any {
	t.Helper()
	engine.mu.Lock()
	defer engine.mu.Unlock()
	return engine.created[name]["Env"]
}

// hostConfig returns the HostConfig the named container was created with.
func (engine *mockEngine) hostConfig(t *testing.T, name string) map[string]any {
	t.Helper()
	engine.mu.Lock()
	defer engine.mu.Unlock()
	hostConfig, ok := engine.created[name]["HostConfig"].(map[string]any)
	if !ok {
		t.Fatalf("container %q was not created with a HostConfig: %v", name, engine.created[name])
	}
	return hostConfig
}

// containerEnv returns the Env slice the named container was created with.
func (engine *mockEngine) containerEnv(t *testing.T, name string) []string {
	t.Helper()
	engine.mu.Lock()
	defer engine.mu.Unlock()
	raw, ok := engine.created[name]["Env"].([]any)
	if !ok {
		t.Fatalf("container %q was not created with an Env slice: %v", name, engine.created[name])
	}
	env := make([]string, 0, len(raw))
	for _, entry := range raw {
		if s, ok := entry.(string); ok {
			env = append(env, s)
		}
	}
	return env
}

func newMockEngine(t *testing.T) *mockEngine {
	t.Helper()
	engine := &mockEngine{created: map[string]map[string]any{}}
	containers := map[string]bool{}
	engineSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		engine.mu.Lock()
		defer engine.mu.Unlock()
		path := r.URL.Path
		switch {
		case path == "/_ping":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("OK"))
		case path == "/v4.0.0/libpod/info":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"host":{"remoteSocket":{"path":"unix:///run/user/501/podman/podman.sock","exists":true}}}`))
		case strings.HasPrefix(path, "/v1.41/networks/"):
			if path == "/v1.41/networks/create" {
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(`{"Id":"net-1"}`))
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"Name":"net"}`))
		case strings.HasPrefix(path, "/v1.41/volumes/"):
			if path == "/v1.41/volumes/create" {
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(`{"Name":"vol"}`))
				return
			}
			w.WriteHeader(http.StatusNotFound)
		case path == "/v1.41/images/create" && r.Method == http.MethodPost:
			engine.pulledImages = append(engine.pulledImages, r.URL.Query().Get("fromImage"))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"Status: Downloaded newer image"}` + "\n"))
		case strings.HasPrefix(path, "/v1.41/images/"):
			if engine.missingImages {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"message":"no such image"}`))
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"Id":"sha256:abc"}`))
		case path == "/v1.41/containers/create":
			name := r.URL.Query().Get("name")
			containers[name] = true
			var created map[string]any
			_ = json.NewDecoder(r.Body).Decode(&created)
			engine.created[name] = created
			w.WriteHeader(http.StatusCreated)
			_, _ = fmt.Fprintf(w, `{"Id":%q}`, name)
		case strings.HasSuffix(path, "/start"):
			w.WriteHeader(http.StatusNoContent)
		case strings.HasSuffix(path, "/wait"):
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"StatusCode":0}`))
		case strings.HasSuffix(path, "/logs"):
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(engine.logs))
		case strings.HasSuffix(path, "/exec"):
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"Id":"exec-1"}`))
		case path == "/v1.41/exec/exec-1/start":
			w.WriteHeader(http.StatusOK)
		case path == "/v1.41/exec/exec-1/json":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ExitCode":0}`))
		case path == "/v1.41/containers/json":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`[]`))
		case r.Method == http.MethodDelete && strings.HasPrefix(path, "/v1.41/containers/"):
			name := strings.TrimPrefix(path, "/v1.41/containers/")
			delete(containers, name)
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodGet && strings.HasPrefix(path, "/v1.41/containers/") && strings.HasSuffix(path, "/json"):
			name := strings.TrimSuffix(strings.TrimPrefix(path, "/v1.41/containers/"), "/json")
			if !containers[name] {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = fmt.Fprintf(w, `{
				"Id": %q,
				"Name": "/%s",
				"State": {"Status": "running", "Running": true, "ExitCode": 0},
				"Config": {"Labels": {"kodema.up.instance": "test"}},
				"NetworkSettings": {"Ports": {"8443/tcp": [{"HostIp":"127.0.0.1","HostPort":"28443"}], "8081/tcp": [{"HostIp":"127.0.0.1","HostPort":"28081"}]}}
			}`, name, name)
		default:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	t.Cleanup(engineSrv.Close)
	// Rewrite http://d/... requests to the httptest engine server.
	baseTransport := engineSrv.Client().Transport
	engine.client = &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			u, _ := url.Parse(engineSrv.URL)
			cloned := req.Clone(req.Context())
			cloned.URL.Scheme = u.Scheme
			cloned.URL.Host = u.Host
			return baseTransport.RoundTrip(cloned)
		}),
	}
	return engine
}

// TestUpThatFailsStopsItsGatewayAndShowsTheServerLog pins what a failed
// `kodema up` leaves: no gateway on the listen port, and an error that carries
// the end of the server's log.
func TestUpThatFailsStopsItsGatewayAndShowsTheServerLog(t *testing.T) {
	home := t.TempDir()
	engine := newMockEngine(t)
	engine.logs = "2026/01/02 03:04:05 WARN readiness check failed check=runtime\n" +
		"2026/01/02 03:04:06 WARN readiness check failed check=runtime\n"

	// A process `ps` shows with --gateway-only, as the real gateway is.
	gateway := exec.Command("sh", "-c", "while :; do sleep 1; done", "--gateway-only")
	testPort, err := allocateLoopbackPort()
	if err != nil {
		t.Fatal(err)
	}
	gwCtx, stopGW := context.WithCancel(context.Background())
	defer stopGW()
	_, err = Up(context.Background(), UpConfig{
		Instance:   "test",
		ListenAddr: fmt.Sprintf("127.0.0.1:%d", testPort),
		GOOS:       "darwin",
		HomeDir:    home,
		DetectOpts: &DetectOptions{
			ExplicitSocket: "/mock/podman.sock",
			StatSocket:     func(string) bool { return true },
			PingSocket:     func(context.Context, string) (RuntimeKind, error) { return KindPodman, nil },
		},
		EngineHTTP: engine.client,
		SpawnGateway: func(stateDir string) (int, error) {
			if err := gateway.Start(); err != nil {
				return 0, err
			}
			go func() { _ = ServeStackGateway(gwCtx, stateDir) }()
			return gateway.Process.Pid, nil
		},
		Provision: func(context.Context, provisionConfig) (string, error) {
			return "", fmt.Errorf("the server was not ready within 90s")
		},
	}, nil)
	if gateway.Process == nil {
		t.Fatalf("Up did not start the gateway: %v", err)
	}
	defer func() { _ = gateway.Process.Kill() }()
	if err == nil {
		t.Fatal("Up succeeded although provisioning failed")
	}
	want := "the server was not ready within 90s; the log of container kodema-test-server ends with:\n" +
		"2026/01/02 03:04:06 WARN readiness check failed check=runtime"
	if err.Error() != want {
		t.Fatalf("Up error = %q, want %q", err, want)
	}

	exited := make(chan error, 1)
	go func() { exited <- gateway.Wait() }()
	select {
	case <-exited:
		if gateway.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGTERM {
			t.Fatalf("gateway ended with %v, want SIGTERM from Up", gateway.ProcessState)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the gateway of a failed Up is still running")
	}
	if _, err := os.Stat(filepath.Join(home, ".kodema", "instances", "test", "gateway.pid")); !os.IsNotExist(err) {
		t.Fatalf("gateway.pid after a failed Up: %v", err)
	}
}

func TestContainerSocketMountSource(t *testing.T) {
	podman := DetectedRuntime{Kind: KindPodman, SocketPath: "/host/podman.sock"}
	for _, tc := range []struct {
		name, goos, remote, want string
		detected                 DetectedRuntime
	}{
		{"rootless Podman machine", "darwin", "/run/user/501/podman/podman.sock", "/run/user/501/podman/podman.sock", podman},
		{"rootful Podman machine", "darwin", "/run/podman/podman.sock", "/run/podman/podman.sock", podman},
		{"Podman machine that does not say", "darwin", "", "/run/podman/podman.sock", podman},
		{"Linux mounts the socket it detected", "linux", "/run/podman/podman.sock", "/host/podman.sock", podman},
	} {
		if got := containerSocketMountSource(tc.goos, tc.detected, tc.remote); got != tc.want {
			t.Errorf("%s: mount source = %q, want %q", tc.name, got, tc.want)
		}
	}
}

func TestLastDistinctLines(t *testing.T) {
	text := "2026/01/02 03:04:01 WARN test profile\n" +
		"2026/01/02 03:04:02 WARN readiness check failed check=runtime\n" +
		"\n" +
		"2026/01/02 03:04:03 WARN readiness check failed check=broker\n" +
		"2026/01/02 03:04:04 WARN readiness check failed check=runtime\n"
	want := "2026/01/02 03:04:03 WARN readiness check failed check=broker\n" +
		"2026/01/02 03:04:04 WARN readiness check failed check=runtime"
	if got := lastDistinctLines(text, 2); got != want {
		t.Fatalf("lastDistinctLines = %q, want %q", got, want)
	}
	if got := lastDistinctLines("", 5); got != "" {
		t.Fatalf("lastDistinctLines of no output = %q", got)
	}
}

// TestUpReportsImagePullProgressOnStderr verifies that a cold image cache emits
// per-image pull progress on stderr while keeping stdout limited to the final
// summary.
func TestUpReportsImagePullProgressOnStderr(t *testing.T) {
	home := t.TempDir()
	engine := newMockEngine(t)
	engine.missingImages = true

	testPort, err := allocateLoopbackPort()
	if err != nil {
		t.Fatal(err)
	}
	testListen := fmt.Sprintf("127.0.0.1:%d", testPort)
	var out, errOut strings.Builder
	gatewayCtx, stopGateway := context.WithCancel(context.Background())
	defer stopGateway()
	_, err = Up(context.Background(), UpConfig{
		Instance:      "cold",
		ListenAddr:    testListen,
		KodemaImage:   "ghcr.io/optimiware/kodema/kodema:v0.4.0",
		PostgresImage: "docker.io/library/postgres:18-alpine",
		NATSImage:     "docker.io/library/nats:2.15-alpine",
		GOOS:          "darwin",
		HomeDir:       home,
		Stderr:        &errOut,
		DetectOpts: &DetectOptions{
			ExplicitSocket: "/mock/podman.sock",
			GOOS:           "darwin",
			HomeDir:        home,
			StatSocket:     func(string) bool { return true },
			PingSocket:     func(context.Context, string) (RuntimeKind, error) { return KindPodman, nil },
		},
		EngineHTTP: engine.client,
		SpawnGateway: func(stateDir string) (int, error) {
			go func() { _ = ServeStackGateway(gatewayCtx, stateDir) }()
			return os.Getpid(), nil
		},
		Provision: func(context.Context, provisionConfig) (string, error) { return "kodsvc.cold", nil },
	}, &out)
	if err != nil {
		t.Fatalf("Up failed: %v", err)
	}
	wantImages := []string{
		"docker.io/library/postgres:18-alpine",
		"docker.io/library/nats:2.15-alpine",
		"ghcr.io/optimiware/kodema/kodema:v0.4.0",
	}
	engine.mu.Lock()
	pulled := slices.Clone(engine.pulledImages)
	engine.mu.Unlock()
	if !slices.Equal(pulled, wantImages) {
		t.Fatalf("pulled images = %v, want %v", pulled, wantImages)
	}
	for _, img := range wantImages {
		for _, want := range []string{"pulling image " + img + "...\n", "pulled image " + img + "\n"} {
			if !strings.Contains(errOut.String(), want) {
				t.Fatalf("stderr missing %q:\n%s", want, errOut.String())
			}
		}
	}
	if strings.Contains(out.String(), "pulling image") {
		t.Fatalf("pull progress leaked onto stdout:\n%s", out.String())
	}
}

// onlyUnder reads directories under root and reports every other one absent,
// so socket discovery does not see the machine the test runs on.
func onlyUnder(root string) func(string) ([]os.DirEntry, error) {
	return func(dir string) ([]os.DirEntry, error) {
		if dir != root && !strings.HasPrefix(dir, root+string(filepath.Separator)) {
			return nil, os.ErrNotExist
		}
		return os.ReadDir(dir)
	}
}

// TestDiscoverDefaultInstance pins local default-instance discovery:
// alive via gateway.pid, alive via foreground loopback listener, and absent
// when stopped or missing.
func TestDiscoverDefaultInstance(t *testing.T) {
	t.Run("missing state returns false", func(t *testing.T) {
		if _, ok := DiscoverDefaultInstance(t.TempDir()); ok {
			t.Fatal("DiscoverDefaultInstance succeeded without stack.json")
		}
	})

	t.Run("alive via gateway.pid returns descriptor", func(t *testing.T) {
		home := t.TempDir()
		stateDir, err := DefaultStateDir(home, DefaultInstanceName)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(stateDir, 0o700); err != nil {
			t.Fatal(err)
		}
		want := StackDescriptor{
			Instance:   DefaultInstanceName,
			StateDir:   stateDir,
			PublicURL:  "https://127.0.0.1:8443",
			TenantID:   DefaultTenantID,
			ProjectID:  DefaultProjectID,
			CACertPath: filepath.Join(stateDir, "tls", "ca.crt"),
			GatewayPID: os.Getpid(),
		}
		if err := saveStackDescriptor(stateDir, want); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(stateDir, "gateway.pid"), []byte(strconv.Itoa(os.Getpid())+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		got, ok := DiscoverDefaultInstance(home)
		if !ok {
			t.Fatal("DiscoverDefaultInstance returned false for live gateway.pid")
		}
		if got.PublicURL != want.PublicURL || got.CACertPath != want.CACertPath || got.ProjectID != want.ProjectID {
			t.Fatalf("discovered = %+v; want %+v", got, want)
		}
	})

	t.Run("alive via foreground loopback listener without gateway.pid", func(t *testing.T) {
		home := t.TempDir()
		stateDir, err := DefaultStateDir(home, DefaultInstanceName)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(stateDir, 0o700); err != nil {
			t.Fatal(err)
		}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer ln.Close()

		want := StackDescriptor{
			Instance:   DefaultInstanceName,
			StateDir:   stateDir,
			PublicURL:  "https://" + ln.Addr().String(),
			ProjectID:  "proj-fg",
			CACertPath: filepath.Join(stateDir, "tls", "ca.crt"),
		}
		if err := saveStackDescriptor(stateDir, want); err != nil {
			t.Fatal(err)
		}
		got, ok := DiscoverDefaultInstance(home)
		if !ok || got.PublicURL != want.PublicURL || got.ProjectID != want.ProjectID {
			t.Fatalf("DiscoverDefaultInstance(foreground) = %+v, %v; want %+v, true", got, ok, want)
		}
	})

	t.Run("stopped instance without gateway.pid or listener returns false", func(t *testing.T) {
		home := t.TempDir()
		stateDir, err := DefaultStateDir(home, DefaultInstanceName)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(stateDir, 0o700); err != nil {
			t.Fatal(err)
		}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		closedAddr := ln.Addr().String()
		_ = ln.Close()

		if err := saveStackDescriptor(stateDir, StackDescriptor{
			Instance:  DefaultInstanceName,
			StateDir:  stateDir,
			PublicURL: "https://" + closedAddr,
			ProjectID: DefaultProjectID,
		}); err != nil {
			t.Fatal(err)
		}
		if _, ok := DiscoverDefaultInstance(home); ok {
			t.Fatal("DiscoverDefaultInstance returned true for stopped instance")
		}
	})
}

func TestUpPreflightRefusesIdentityMismatchWithoutSideEffects(t *testing.T) {
	home := t.TempDir()
	engine := newMockEngine(t)
	port, err := allocateLoopbackPort()
	if err != nil {
		t.Fatal(err)
	}
	listenAddr := fmt.Sprintf("127.0.0.1:%d", port)
	detectOpts := &DetectOptions{
		ExplicitSocket: "/mock/podman.sock",
		GOOS:           "darwin",
		HomeDir:        home,
		StatSocket:     func(string) bool { return true },
		PingSocket:     func(context.Context, string) (RuntimeKind, error) { return KindPodman, nil },
	}

	// Bootstrap an initial instance with custom tenant and project.
	gwCtx, stopGW := context.WithCancel(context.Background())
	defer stopGW()
	desc, err := Up(context.Background(), UpConfig{
		Instance:   "multi",
		TenantID:   "tenant-alpha",
		ProjectID:  "project-alpha",
		ListenAddr: listenAddr,
		GOOS:       "darwin",
		HomeDir:    home,
		DetectOpts: detectOpts,
		EngineHTTP: engine.client,
		SpawnGateway: func(stateDir string) (int, error) {
			go func() { _ = ServeStackGateway(gwCtx, stateDir) }()
			return os.Getpid(), nil
		},
		Provision: func(context.Context, provisionConfig) (string, error) { return "kodsvc.alpha", nil },
	}, io.Discard)
	if err != nil {
		t.Fatalf("initial Up failed: %v", err)
	}

	// Attach a live dummy gateway process matching --gateway-only so we can
	// prove mismatch refusal never signals it or removes gateway.pid.
	gateway := exec.Command("sh", "-c", "while :; do sleep 1; done", "--gateway-only")
	if err := gateway.Start(); err != nil {
		t.Fatal(err)
	}
	var stopDummyOnce sync.Once
	stopDummyGateway := func() {
		stopDummyOnce.Do(func() {
			_ = gateway.Process.Kill()
			_ = gateway.Wait()
		})
	}
	defer stopDummyGateway()
	gatewayPIDPath := filepath.Join(desc.StateDir, "gateway.pid")
	if err := os.WriteFile(gatewayPIDPath, []byte(strconv.Itoa(gateway.Process.Pid)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	desc.GatewayPID = gateway.Process.Pid
	if err := saveStackDescriptor(desc.StateDir, desc); err != nil {
		t.Fatal(err)
	}

	stackJSONPath := filepath.Join(desc.StateDir, "stack.json")
	envShPath := filepath.Join(desc.StateDir, "env.sh")
	wantStackJSON, err := os.ReadFile(stackJSONPath)
	if err != nil {
		t.Fatal(err)
	}
	wantEnvSh, err := os.ReadFile(envShPath)
	if err != nil {
		t.Fatal(err)
	}

	engineTouched := false
	failIfEngineTouched := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			engineTouched = true
			return nil, fmt.Errorf("unexpected engine request %s %s", req.Method, req.URL.Path)
		}),
	}
	spawnCalled := false
	provisionCalled := false

	for _, tc := range []struct {
		name      string
		tenantID  string
		projectID string
		wantSubs  []string
	}{
		{
			name:      "project mismatch",
			projectID: "project-beta",
			wantSubs:  []string{`instance "multi"`, `tenant "tenant-alpha"`, `project "project-alpha"`, `project "project-beta"`, "--name", "create another project"},
		},
		{
			name:      "explicit default project mismatches custom project",
			projectID: DefaultProjectID,
			wantSubs:  []string{`instance "multi"`, `project "project-alpha"`, DefaultProjectID, "--name"},
		},
		{
			name:     "tenant mismatch",
			tenantID: "tenant-beta",
			wantSubs: []string{`instance "multi"`, `tenant "tenant-alpha"`, `tenant "tenant-beta"`, "--name"},
		},
		{
			name:      "both tenant and project mismatch",
			tenantID:  "tenant-beta",
			projectID: "project-beta",
			wantSubs:  []string{`instance "multi"`, `tenant "tenant-alpha"`, `project "project-alpha"`, `tenant "tenant-beta"`, `project "project-beta"`},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engineTouched = false
			spawnCalled = false
			provisionCalled = false
			_, err := Up(context.Background(), UpConfig{
				Instance:   "multi",
				TenantID:   tc.tenantID,
				ProjectID:  tc.projectID,
				ListenAddr: listenAddr,
				GOOS:       "darwin",
				HomeDir:    home,
				DetectOpts: detectOpts,
				EngineHTTP: failIfEngineTouched,
				SpawnGateway: func(string) (int, error) {
					spawnCalled = true
					return 0, fmt.Errorf("SpawnGateway should not run")
				},
				Provision: func(context.Context, provisionConfig) (string, error) {
					provisionCalled = true
					return "", fmt.Errorf("Provision should not run")
				},
			}, io.Discard)
			if err == nil {
				t.Fatalf("Up(%s) succeeded; want identity mismatch error", tc.name)
			}
			for _, sub := range tc.wantSubs {
				if !strings.Contains(err.Error(), sub) {
					t.Errorf("error = %q; want substring %q", err.Error(), sub)
				}
			}
			if engineTouched {
				t.Error("container engine was contacted despite preflight identity mismatch")
			}
			if spawnCalled {
				t.Error("SpawnGateway was called despite preflight identity mismatch")
			}
			if provisionCalled {
				t.Error("Provision was called despite preflight identity mismatch")
			}
			if !processAlive(gateway.Process.Pid) {
				t.Fatal("existing gateway process was stopped on preflight mismatch")
			}
			if pid := readPIDFile(gatewayPIDPath); pid != gateway.Process.Pid {
				t.Fatalf("gateway.pid = %d; want untouched %d", pid, gateway.Process.Pid)
			}
			gotStackJSON, readErr := os.ReadFile(stackJSONPath)
			if readErr != nil || string(gotStackJSON) != string(wantStackJSON) {
				t.Fatalf("stack.json was modified on preflight mismatch (err=%v)", readErr)
			}
			gotEnvSh, readErr := os.ReadFile(envShPath)
			if readErr != nil || string(gotEnvSh) != string(wantEnvSh) {
				t.Fatalf("env.sh was modified on preflight mismatch (err=%v)", readErr)
			}
		})
	}

	// Re-running bare Up (empty TenantID / ProjectID) preserves the stored
	// custom identity instead of refusing or reverting to defaults.
	t.Run("bare restart preserves stored custom tenant and project", func(t *testing.T) {
		// Stop the dummy shell gateway before the valid restart binds the port.
		stopDummyGateway()
		_ = os.Remove(gatewayPIDPath)
		stopGW()

		restartCtx, stopRestartGW := context.WithCancel(context.Background())
		defer stopRestartGW()
		var provisioned provisionConfig
		restarted, err := Up(context.Background(), UpConfig{
			Instance:   "multi",
			ListenAddr: listenAddr,
			GOOS:       "darwin",
			HomeDir:    home,
			DetectOpts: detectOpts,
			EngineHTTP: engine.client,
			SpawnGateway: func(stateDir string) (int, error) {
				go func() { _ = ServeStackGateway(restartCtx, stateDir) }()
				return os.Getpid(), nil
			},
			Provision: func(_ context.Context, cfg provisionConfig) (string, error) {
				provisioned = cfg
				return "kodsvc.alpha.renewed", nil
			},
		}, io.Discard)
		if err != nil {
			t.Fatalf("bare Up restart failed: %v", err)
		}
		if restarted.TenantID != "tenant-alpha" || restarted.ProjectID != "project-alpha" {
			t.Fatalf("restarted descriptor = %s/%s; want tenant-alpha/project-alpha", restarted.TenantID, restarted.ProjectID)
		}
		if provisioned.TenantID != "tenant-alpha" || provisioned.ProjectID != "project-alpha" {
			t.Fatalf("provisioned = %s/%s; want tenant-alpha/project-alpha", provisioned.TenantID, provisioned.ProjectID)
		}
	})
}

func TestUpProvisionErrorLogTailFormatting(t *testing.T) {
	const containerLog = "2026/01/02 03:04:05 WARN test profile\n" +
		"2026/01/02 03:04:06 INFO server listening\n"

	runWithProvisionErr := func(t *testing.T, provErr error) error {
		t.Helper()
		home := t.TempDir()
		engine := newMockEngine(t)
		engine.logs = containerLog
		port, err := allocateLoopbackPort()
		if err != nil {
			t.Fatal(err)
		}
		gwCtx, stopGW := context.WithCancel(context.Background())
		defer stopGW()
		_, upErr := Up(context.Background(), UpConfig{
			Instance:   "errfmt",
			ListenAddr: fmt.Sprintf("127.0.0.1:%d", port),
			GOOS:       "darwin",
			HomeDir:    home,
			DetectOpts: &DetectOptions{
				ExplicitSocket: "/mock/podman.sock",
				GOOS:           "darwin",
				HomeDir:        home,
				StatSocket:     func(string) bool { return true },
				PingSocket:     func(context.Context, string) (RuntimeKind, error) { return KindPodman, nil },
			},
			EngineHTTP: engine.client,
			SpawnGateway: func(stateDir string) (int, error) {
				go func() { _ = ServeStackGateway(gwCtx, stateDir) }()
				return os.Getpid(), nil
			},
			Provision: func(context.Context, provisionConfig) (string, error) { return "", provErr },
		}, io.Discard)
		return upErr
	}

	t.Run("structured api.Error omits container startup logs", func(t *testing.T) {
		provErr := fmt.Errorf("project.create: %w", api.Error{
			Code:    api.CodeChangedIdempotencyContent,
			Message: "idempotency key reused with different content",
		})
		err := runWithProvisionErr(t, provErr)
		if err == nil {
			t.Fatal("Up succeeded; want error")
		}
		if strings.Contains(err.Error(), "the log of container") || strings.Contains(err.Error(), "see the logs of container") || strings.Contains(err.Error(), "server listening") {
			t.Fatalf("structured api.Error unexpectedly attached container logs: %q", err.Error())
		}
		if !strings.Contains(err.Error(), "idempotency key reused") {
			t.Fatalf("error = %q; want original api.Error message", err.Error())
		}
		if shouldAttachServerLogTail(&api.Error{Code: api.CodeChangedIdempotencyContent, Message: "changed"}) {
			t.Fatal("shouldAttachServerLogTail(*api.Error) = true; want false")
		}
	})

	t.Run("client API fault refusal omits container startup logs", func(t *testing.T) {
		provErr := fmt.Errorf("project.create: %w", fault.New(fault.ChangedIdempotencyContent, "idempotency content changed"))
		err := runWithProvisionErr(t, provErr)
		if err == nil {
			t.Fatal("Up succeeded; want error")
		}
		if strings.Contains(err.Error(), "the log of container") || strings.Contains(err.Error(), "see the logs of container") || strings.Contains(err.Error(), "server listening") {
			t.Fatalf("structured client API fault unexpectedly attached container logs: %q", err.Error())
		}
		if !strings.Contains(err.Error(), "idempotency content changed") {
			t.Fatalf("error = %q; want original fault message", err.Error())
		}
	})

	t.Run("transport and readiness failures still append container logs", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			err  error
		}{
			{"readiness timeout", fmt.Errorf("the server was not ready within 90s")},
			{"transport unavailable", fmt.Errorf("project.create: %w", fault.New(fault.DependencyUnavailable, "the public endpoint is unavailable"))},
		} {
			t.Run(tc.name, func(t *testing.T) {
				err := runWithProvisionErr(t, tc.err)
				if err == nil {
					t.Fatal("Up succeeded; want error")
				}
				if !strings.Contains(err.Error(), "the log of container kodema-errfmt-server ends with:\n") {
					t.Fatalf("error = %q; want server container log tail", err.Error())
				}
				if !strings.Contains(err.Error(), "server listening") {
					t.Fatalf("error = %q; want container log content", err.Error())
				}
			})
		}
	})
}

func TestReconcileSecretRulesFileScopes(t *testing.T) {
	t.Run("default writes tenant-scoped allow_all without project_id", func(t *testing.T) {
		dir := t.TempDir()
		path, err := reconcileSecretRulesFile(dir, "tenant-local", "project-local", false, nil)
		if err != nil {
			t.Fatalf("reconcileSecretRulesFile: %v", err)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(data), `"project_id"`) {
			t.Fatalf("default rule serialized project_id:\n%s", data)
		}
		var parsed localSecretRulesFile
		if err := json.Unmarshal(data, &parsed); err != nil {
			t.Fatal(err)
		}
		if len(parsed.SecretRules) != 1 ||
			parsed.SecretRules[0].TenantID != "tenant-local" ||
			parsed.SecretRules[0].ProjectID != "" ||
			!parsed.SecretRules[0].AllowAll ||
			len(parsed.SecretRules[0].Names) != 0 {
			t.Fatalf("parsed = %+v; want tenant-scoped allow_all", parsed)
		}
	})

	t.Run("explicit allowSecrets restricts to project exact names", func(t *testing.T) {
		dir := t.TempDir()
		path, err := reconcileSecretRulesFile(dir, "tenant-local", "project-local", false, []string{"API_KEY"})
		if err != nil {
			t.Fatalf("reconcileSecretRulesFile: %v", err)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var parsed localSecretRulesFile
		if err := json.Unmarshal(data, &parsed); err != nil {
			t.Fatal(err)
		}
		if len(parsed.SecretRules) != 1 ||
			parsed.SecretRules[0].TenantID != "tenant-local" ||
			parsed.SecretRules[0].ProjectID != "project-local" ||
			parsed.SecretRules[0].AllowAll ||
			!slices.Equal(parsed.SecretRules[0].Names, []string{"API_KEY"}) {
			t.Fatalf("parsed = %+v; want project-scoped exact names", parsed)
		}
	})

	t.Run("denyAll removes stale file and returns empty path", func(t *testing.T) {
		dir := t.TempDir()
		existing, err := reconcileSecretRulesFile(dir, "tenant-local", "project-local", false, nil)
		if err != nil {
			t.Fatal(err)
		}
		path, err := reconcileSecretRulesFile(dir, "tenant-local", "project-local", true, nil)
		if err != nil {
			t.Fatalf("reconcileSecretRulesFile(denyAll): %v", err)
		}
		if path != "" {
			t.Fatalf("path = %q; want empty", path)
		}
		if _, err := os.Stat(existing); !os.IsNotExist(err) {
			t.Fatalf("stale secret-rules.json still present: %v", err)
		}
	})
}

func TestProvisionIdempotencyKeysAreProjectScopedAndBounded(t *testing.T) {
	var (
		mu   sync.Mutex
		keys = map[string]string{}
	)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/readyz" {
			return
		}
		route, _, ok := api.Match(api.Method(r.Method), r.URL.Path)
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		var req api.Request
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.IdempotencyKey != "" {
			mu.Lock()
			keys[route.Operation+":"+req.IdempotencyKey] = req.IdempotencyKey
			mu.Unlock()
		}
		w.Header().Set("Content-Type", api.MediaType)
		body := `{}`
		switch route.Operation {
		case "service.list":
			body = `{"services":[{"service_id":"git","state":"enabled","roles":["viewer"],"version":1}]}`
		case "service.credential.rotate":
			body = `{"state":"current","version":2,"token":"kodsvc.rotated"}`
		}
		_, _ = fmt.Fprintf(w, `{"operation":%q,"body":%s}`, route.Operation, body)
	}))
	defer server.Close()
	pool := x509.NewCertPool()
	pool.AddCert(server.Certificate())

	for _, projectID := range []string{"project-a", "project-b"} {
		if _, err := provision(context.Background(), provisionConfig{
			PublicURL:    server.URL,
			RootCAs:      pool,
			Issuer:       "https://127.0.0.1:8443/auth",
			TenantID:     "tenant-local",
			ProjectID:    projectID,
			TenantToken:  "tenant-token",
			ProjectToken: "project-token",
			GitOrigins:   []string{"https://127.0.0.1:8443"},
		}); err != nil {
			t.Fatalf("provision(%s): %v", projectID, err)
		}
	}

	for _, want := range []string{
		"project.create:kodema-up-project-project-a",
		"project.create:kodema-up-project-project-b",
		"membership.grant:kodema-up-member-admin-project-a",
		"membership.grant:kodema-up-member-admin-project-b",
		"service.create:kodema-up-service-git-tenant-local",
		"resource.binding.register:kodema-up-binding-git-admin-project-a",
		"resource.binding.register:kodema-up-binding-git-admin-project-b",
	} {
		if _, ok := keys[want]; !ok {
			t.Errorf("missing project-scoped idempotency key %q (got %v)", want, keys)
		}
	}

	longProject := strings.Repeat("p", 128)
	key := provisionIdempotencyKey("kodema-up-binding-git-admin", longProject)
	if len(key) > api.MaxIdempotencyKeyBytes {
		t.Fatalf("long project key length = %d; max %d", len(key), api.MaxIdempotencyKeyBytes)
	}
	if key != provisionIdempotencyKey("kodema-up-binding-git-admin", longProject) {
		t.Fatal("provisionIdempotencyKey is not deterministic for long project IDs")
	}
}

func TestUpLLMProxyConfiguration(t *testing.T) {
	runMockUp := func(t *testing.T, home string, cfg UpConfig) (StackDescriptor, *mockEngine, string, error) {
		t.Helper()
		engine := newMockEngine(t)
		port, err := allocateLoopbackPort()
		if err != nil {
			t.Fatal(err)
		}
		gwCtx, stopGW := context.WithCancel(context.Background())
		t.Cleanup(stopGW)
		cfg.Instance = "llm"
		cfg.ListenAddr = fmt.Sprintf("127.0.0.1:%d", port)
		cfg.GOOS = "darwin"
		cfg.HomeDir = home
		cfg.DetectOpts = &DetectOptions{
			ExplicitSocket: "/mock/podman.sock",
			GOOS:           "darwin",
			HomeDir:        home,
			StatSocket:     func(string) bool { return true },
			PingSocket:     func(context.Context, string) (RuntimeKind, error) { return KindPodman, nil },
		}
		cfg.EngineHTTP = engine.client
		cfg.SpawnGateway = func(stateDir string) (int, error) {
			go func() { _ = ServeStackGateway(gwCtx, stateDir) }()
			return os.Getpid(), nil
		}
		cfg.Provision = func(context.Context, provisionConfig) (string, error) { return "kodsvc.llm", nil }
		var out strings.Builder
		desc, err := Up(context.Background(), cfg, &out)
		return desc, engine, out.String(), err
	}

	t.Run("default writes built-in openai anthropic opencode models.json and sets KODEMA_MODELS_FILE", func(t *testing.T) {
		home := t.TempDir()
		desc, engine, stdout, err := runMockUp(t, home, UpConfig{})
		if err != nil {
			t.Fatalf("Up: %v", err)
		}
		modelsPath := filepath.Join(desc.StateDir, modelsFileName)
		if info, err := os.Stat(modelsPath); err != nil || info.Mode().Perm() != 0o600 {
			t.Fatalf("models.json stat/mode = %v, %v; want 0600", info, err)
		}
		env := engine.containerEnv(t, "kodema-llm-server")
		if !slices.Contains(env, "KODEMA_MODELS_FILE="+modelsPath) {
			t.Fatalf("server env missing KODEMA_MODELS_FILE=%s: %v", modelsPath, env)
		}
		if !strings.Contains(stdout, "LLM Proxy:") || !strings.Contains(stdout, "/llm/{openai,anthropic,opencode}/*") {
			t.Fatalf("stdout missing LLM Proxy summary:\n%s", stdout)
		}
		data, err := os.ReadFile(modelsPath)
		if err != nil {
			t.Fatal(err)
		}
		var parsed localModelsFile
		if err := json.Unmarshal(data, &parsed); err != nil {
			t.Fatalf("decode models.json: %v", err)
		}
		if len(parsed.Providers) != 3 {
			t.Fatalf("providers = %+v; want 3 built-in providers", parsed.Providers)
		}
		byName := make(map[string]localModelProvider, len(parsed.Providers))
		for _, p := range parsed.Providers {
			byName[p.Name] = p
		}
		if p := byName["openai"]; p.BaseURL != DefaultOpenAIBaseURL || p.SecretName != "OPENAI_API_KEY" || p.TenantID != DefaultTenantID {
			t.Fatalf("openai provider = %+v", p)
		}
		if p := byName["anthropic"]; p.BaseURL != DefaultAnthropicBaseURL || p.SecretName != "ANTHROPIC_API_KEY" || p.AuthHeader != "x-api-key" {
			t.Fatalf("anthropic provider = %+v", p)
		}
		if DefaultOpenCodeBaseURL != "https://opencode.ai/zen/v1" {
			t.Fatalf("DefaultOpenCodeBaseURL = %q; want https://opencode.ai/zen/v1", DefaultOpenCodeBaseURL)
		}
		if p := byName["opencode"]; p.BaseURL != "https://opencode.ai/zen/v1" || p.SecretName != "OPENCODE_API_KEY" {
			t.Fatalf("opencode provider = %+v", p)
		}
		if len(parsed.SecretRules) != 1 || parsed.SecretRules[0].TenantID != DefaultTenantID ||
			!slices.Equal(parsed.SecretRules[0].Names, []string{"ANTHROPIC_API_KEY", "OPENAI_API_KEY", "OPENCODE_API_KEY"}) {
			t.Fatalf("secret_rules = %+v", parsed.SecretRules)
		}
		if parsed.Budgets == nil {
			t.Fatalf("default models.json missing budgets.pricing:\n%s", data)
		}
		wantPricing := DefaultLocalModelPricing()
		if !slices.Equal(parsed.Budgets.Pricing, wantPricing) {
			t.Fatalf("budgets.pricing = %+v; want %+v", parsed.Budgets.Pricing, wantPricing)
		}
		pricingByModel := make(map[string]LocalModelPricing, len(parsed.Budgets.Pricing))
		for _, entry := range parsed.Budgets.Pricing {
			pricingByModel[entry.Model] = entry
		}
		for _, pattern := range []string{"openai/*", "anthropic/*", "opencode/*", "*"} {
			rate, ok := pricingByModel[pattern]
			if !ok {
				t.Fatalf("default models.json missing budgets.pricing entry for %q: %+v", pattern, parsed.Budgets.Pricing)
			}
			if rate.InputUSDPerMillionTokens <= 0 || rate.OutputUSDPerMillionTokens <= 0 {
				t.Fatalf("pricing for %q has non-positive rates: %+v", pattern, rate)
			}
		}
		// Mutating DefaultLocalModelPricing() return slice must not affect subsequent calls.
		wantPricing[0].Model = "mutated/*"
		if fresh := DefaultLocalModelPricing(); fresh[0].Model != "openai/*" {
			t.Fatalf("DefaultLocalModelPricing() returned a shared slice: %+v", fresh)
		}
	})

	t.Run("explicit --models-file is preserved verbatim without injecting default pricing", func(t *testing.T) {
		home := t.TempDir()
		customContent := "{\n  \"providers\": [\n    {\n      \"tenant_id\": \"tenant-local\",\n      \"name\": \"custom-gw\",\n      \"base_url\": \"https://gw.example.com/v1\",\n      \"secret_name\": \"CUSTOM_GW_KEY\"\n    }\n  ],\n  \"secret_rules\": [\n    {\"tenant_id\": \"tenant-local\", \"names\": [\"CUSTOM_GW_KEY\"]}\n  ]\n}\n"
		customPath := filepath.Join(t.TempDir(), "custom-models.json")
		if err := os.WriteFile(customPath, []byte(customContent), 0o600); err != nil {
			t.Fatalf("write custom models.json: %v", err)
		}
		desc, engine, _, err := runMockUp(t, home, UpConfig{ModelsFile: customPath})
		if err != nil {
			t.Fatalf("Up with explicit ModelsFile: %v", err)
		}
		modelsPath := filepath.Join(desc.StateDir, modelsFileName)
		if env := engine.containerEnv(t, "kodema-llm-server"); !slices.Contains(env, "KODEMA_MODELS_FILE="+modelsPath) {
			t.Fatalf("server env missing KODEMA_MODELS_FILE=%s: %v", modelsPath, env)
		}
		got, err := os.ReadFile(modelsPath)
		if err != nil {
			t.Fatalf("read copied models.json: %v", err)
		}
		if string(got) != customContent {
			t.Fatalf("explicit --models-file was modified:\ngot:\n%s\nwant:\n%s", got, customContent)
		}
		if strings.Contains(string(got), `"budgets"`) || strings.Contains(string(got), `"pricing"`) {
			t.Fatalf("explicit --models-file unexpectedly had default pricing injected:\n%s", got)
		}
	})

	t.Run("custom LLMProviders adds provider and overrides built-in; DisableLLMProxy removes stale file", func(t *testing.T) {
		home := t.TempDir()
		desc, engine, _, err := runMockUp(t, home, UpConfig{
			LLMProviders: []LLMProviderSpec{
				{Name: "openrouter", BaseURL: "https://openrouter.ai/api/v1", SecretName: "OPENROUTER_API_KEY"},
				{Name: "openai", BaseURL: "https://litellm.internal/v1", SecretName: "LITELLM_KEY"},
			},
		})
		if err != nil {
			t.Fatalf("Up with custom LLMProviders: %v", err)
		}
		modelsPath := filepath.Join(desc.StateDir, modelsFileName)
		data, err := os.ReadFile(modelsPath)
		if err != nil {
			t.Fatal(err)
		}
		var parsed localModelsFile
		if err := json.Unmarshal(data, &parsed); err != nil {
			t.Fatal(err)
		}
		if len(parsed.Providers) != 4 {
			t.Fatalf("providers count = %d (%+v); want 4", len(parsed.Providers), parsed.Providers)
		}
		byName := make(map[string]localModelProvider, len(parsed.Providers))
		for _, p := range parsed.Providers {
			byName[p.Name] = p
		}
		if p := byName["openai"]; p.BaseURL != "https://litellm.internal/v1" || p.SecretName != "LITELLM_KEY" {
			t.Fatalf("overridden openai = %+v", p)
		}
		if p := byName["openrouter"]; p.BaseURL != "https://openrouter.ai/api/v1" || p.SecretName != "OPENROUTER_API_KEY" {
			t.Fatalf("openrouter = %+v", p)
		}
		if parsed.Budgets == nil || !slices.Equal(parsed.Budgets.Pricing, DefaultLocalModelPricing()) {
			t.Fatalf("custom LLMProviders budgets.pricing = %+v; want %+v", parsed.Budgets, DefaultLocalModelPricing())
		}
		if env := engine.containerEnv(t, "kodema-llm-server"); !slices.Contains(env, "KODEMA_MODELS_FILE="+modelsPath) {
			t.Fatalf("server env missing KODEMA_MODELS_FILE: %v", env)
		}

		// Disabling removes stale models.json and omits KODEMA_MODELS_FILE.
		_, disabledEngine, _, err := runMockUp(t, home, UpConfig{DisableLLMProxy: true})
		if err != nil {
			t.Fatalf("Up(DisableLLMProxy): %v", err)
		}
		if _, err := os.Stat(modelsPath); !os.IsNotExist(err) {
			t.Fatalf("stale models.json still exists: %v", err)
		}
		for _, entry := range disabledEngine.containerEnv(t, "kodema-llm-server") {
			if strings.HasPrefix(entry, "KODEMA_MODELS_FILE=") {
				t.Fatalf("DisableLLMProxy unexpectedly set %s", entry)
			}
		}
	})

	t.Run("ParseLLMProviderSpec and conflict refusals", func(t *testing.T) {
		spec, err := ParseLLMProviderSpec("openrouter=https://openrouter.ai/api/v1/")
		if err != nil {
			t.Fatalf("ParseLLMProviderSpec default secret: %v", err)
		}
		if spec.Name != "openrouter" || spec.BaseURL != "https://openrouter.ai/api/v1" || spec.SecretName != "OPENROUTER_API_KEY" || spec.AuthHeader != "" {
			t.Fatalf("parsed spec = %+v", spec)
		}
		spec2, err := ParseLLMProviderSpec("my-claude=https://claude.internal,secret=CLAUDE_KEY,auth=x-api-key")
		if err != nil {
			t.Fatalf("ParseLLMProviderSpec full: %v", err)
		}
		if spec2.Name != "my-claude" || spec2.SecretName != "CLAUDE_KEY" || spec2.AuthHeader != "x-api-key" {
			t.Fatalf("parsed spec2 = %+v", spec2)
		}
		spec3, err := ParseLLMProviderSpec("my-gemini=https://generativelanguage.googleapis.com,secret=GEMINI_API_KEY,auth=x-goog-api-key")
		if err != nil {
			t.Fatalf("ParseLLMProviderSpec x-goog-api-key: %v", err)
		}
		if spec3.Name != "my-gemini" || spec3.SecretName != "GEMINI_API_KEY" || spec3.AuthHeader != "x-goog-api-key" {
			t.Fatalf("parsed spec3 = %+v", spec3)
		}
		for _, bad := range []string{
			"",
			"no-equals",
			"BadUpper=https://example.com",
			"good=ftp://example.com",
			"good=https://example.com?key=1",
			"good=https://example.com,secret=KODEMA_TOKEN",
			"good=https://example.com,auth=Basic",
			"good=https://example.com,unknown=1",
		} {
			if _, err := ParseLLMProviderSpec(bad); err == nil {
				t.Errorf("ParseLLMProviderSpec(%q) succeeded; want error", bad)
			}
		}
		for _, cfg := range []UpConfig{
			{DisableLLMProxy: true, LLMProviders: []LLMProviderSpec{{Name: "openrouter", BaseURL: "https://openrouter.ai/api/v1"}}},
			{DisableLLMProxy: true, ModelsFile: "/tmp/models.json"},
			{ModelsFile: "/tmp/models.json", LLMProviders: []LLMProviderSpec{{Name: "openrouter", BaseURL: "https://openrouter.ai/api/v1"}}},
		} {
			if _, _, _, err := runMockUp(t, t.TempDir(), cfg); err == nil {
				t.Errorf("Up(%+v) succeeded; want error", cfg)
			}
		}
	})
}

func TestEnsureImageWithProgressStreamErrors(t *testing.T) {
	newClient := func(pullStatus int, pullBody string) *EngineClient {
		t.Helper()
		httpCli := &http.Client{
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.Method == http.MethodGet && strings.HasSuffix(req.URL.Path, "/json") {
					return &http.Response{
						StatusCode: http.StatusNotFound,
						Header:     make(http.Header),
						Body:       io.NopCloser(strings.NewReader(`{"message":"no such image"}`)),
					}, nil
				}
				return &http.Response{
					StatusCode: pullStatus,
					Header:     make(http.Header),
					Body:       io.NopCloser(strings.NewReader(pullBody)),
				}, nil
			}),
		}
		eng, err := NewEngineClient("/mock.sock", httpCli)
		if err != nil {
			t.Fatalf("NewEngineClient: %v", err)
		}
		return eng
	}

	t.Run("detects NDJSON error frame", func(t *testing.T) {
		eng := newClient(http.StatusOK, "{\"status\":\"Pulling\"}\n{\"error\":\"pull access denied\"}\n")
		err := eng.EnsureImageWithProgress(context.Background(), "example.com/private:latest", io.Discard)
		if err == nil || !strings.Contains(err.Error(), "pull access denied") {
			t.Fatalf("err = %v; want error containing 'pull access denied'", err)
		}
	})

	t.Run("detects NDJSON errorDetail.message frame", func(t *testing.T) {
		eng := newClient(http.StatusOK, "{\"status\":\"Pulling\"}\n{\"errorDetail\":{\"message\":\"manifest unknown\"}}\n")
		err := eng.EnsureImageWithProgress(context.Background(), "example.com/missing:tag", io.Discard)
		if err == nil || !strings.Contains(err.Error(), "manifest unknown") {
			t.Fatalf("err = %v; want error containing 'manifest unknown'", err)
		}
	})

	t.Run("propagates malformed NDJSON error", func(t *testing.T) {
		eng := newClient(http.StatusOK, "{\"status\":\"Pulling\"}\n{truncated")
		err := eng.EnsureImageWithProgress(context.Background(), "example.com/corrupt:tag", io.Discard)
		if err == nil {
			t.Fatal("expected decode error for malformed pull stream")
		}
	})

	t.Run("succeeds on clean multi-frame NDJSON", func(t *testing.T) {
		var progress strings.Builder
		eng := newClient(http.StatusOK, "{\"status\":\"Pulling\"}\n{\"status\":\"Downloaded\"}\n")
		if err := eng.EnsureImageWithProgress(context.Background(), "example.com/ok:latest", &progress); err != nil {
			t.Fatalf("EnsureImageWithProgress: %v", err)
		}
		if !strings.Contains(progress.String(), "pulled image example.com/ok:latest") {
			t.Fatalf("progress = %q", progress.String())
		}
	})
}

func TestWaitGatewayReadyAndSIGKILLEscalation(t *testing.T) {
	t.Run("fails fast when gateway process exits", func(t *testing.T) {
		// Spawn a short-lived process and reap it so its PID is guaranteed dead.
		short := exec.Command("sh", "-c", "exit 1")
		if err := short.Run(); err != nil {
			// expected exit 1
		}
		deadPID := short.Process.Pid
		probes := 0
		err := waitGatewayReady(context.Background(), deadPID, "https://127.0.0.1:8443/auth/healthz", "/ca.crt", "/state/gateway.log", 20, 50*time.Millisecond, func(context.Context, string, string) bool {
			probes++
			return false
		})
		if err == nil || !strings.Contains(err.Error(), "gateway.log") {
			t.Fatalf("err = %v; want error referencing gateway.log", err)
		}
		if probes != 1 {
			t.Fatalf("probes = %d; want fail-fast after 1 probe", probes)
		}
	})

	t.Run("fails fast when detached daemon crashes without leaving zombie", func(t *testing.T) {
		pid, err := spawnDetachedDaemon(exec.Command("sh", "-c", "exit 1"))
		if err != nil {
			t.Fatalf("spawnDetachedDaemon: %v", err)
		}
		probes := 0
		err = waitGatewayReady(context.Background(), pid, "https://127.0.0.1:8443/auth/healthz", "/ca.crt", "/state/gateway.log", 20, 25*time.Millisecond, func(context.Context, string, string) bool {
			probes++
			return false
		})
		if err == nil || !strings.Contains(err.Error(), "exited before becoming ready") {
			t.Fatalf("err = %v; want crash-detection error", err)
		}
		if probes >= 20 {
			t.Fatalf("probes = %d; expected fail-fast crash detection before exhausting attempts", probes)
		}
	})

	t.Run("gatewayProcessConfirmed refuses SIGKILL when ps is unavailable", func(t *testing.T) {
		t.Setenv("PATH", t.TempDir())
		if gatewayProcessConfirmed(os.Getpid()) {
			t.Fatal("gatewayProcessConfirmed returned true when ps is unavailable")
		}
	})

	t.Run("timeout returns error referencing gateway.log", func(t *testing.T) {
		err := waitGatewayReady(context.Background(), os.Getpid(), "https://127.0.0.1:8443/auth/healthz", "/ca.crt", "/state/gateway.log", 2, 5*time.Millisecond, func(context.Context, string, string) bool {
			return false
		})
		if err == nil || !strings.Contains(err.Error(), "gateway.log") {
			t.Fatalf("err = %v; want timeout error referencing gateway.log", err)
		}
	})

	t.Run("respects context cancellation", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err := waitGatewayReady(ctx, os.Getpid(), "https://127.0.0.1:8443/auth/healthz", "/ca.crt", "/state/gateway.log", 10, time.Second, func(context.Context, string, string) bool {
			return false
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v; want context.Canceled", err)
		}
	})

	t.Run("stopExistingGateway escalates to SIGKILL when SIGTERM is ignored", func(t *testing.T) {
		stateDir := t.TempDir()
		// Ignore SIGTERM so only SIGKILL terminates this process.
		stubborn := exec.Command("sh", "-c", `trap "" TERM; while :; do sleep 1; done`, "--gateway-only")
		if err := stubborn.Start(); err != nil {
			t.Fatalf("start stubborn process: %v", err)
		}
		defer func() { _ = stubborn.Process.Kill() }()
		if err := os.WriteFile(filepath.Join(stateDir, "gateway.pid"), []byte(strconv.Itoa(stubborn.Process.Pid)+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		// Give sh a moment to install its TERM trap before sending SIGTERM.
		time.Sleep(50 * time.Millisecond)

		stopExistingGatewayWithGrace(stateDir, 150*time.Millisecond)

		done := make(chan error, 1)
		go func() { done <- stubborn.Wait() }()
		select {
		case <-done:
			ws, ok := stubborn.ProcessState.Sys().(syscall.WaitStatus)
			if !ok || ws.Signal() != syscall.SIGKILL {
				t.Fatalf("process ended with %v; want SIGKILL escalation", stubborn.ProcessState)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("stubborn gateway survived SIGKILL escalation")
		}
	})
}

func TestNewGatewayNonHTTPDefaultTransportFallback(t *testing.T) {
	orig := http.DefaultTransport
	http.DefaultTransport = roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("custom transport")
	})
	defer func() { http.DefaultTransport = orig }()

	gw, err := NewGateway(GatewayConfig{
		ServerUpstream: "https://127.0.0.1:8443",
		AuthHandler:    http.NewServeMux(),
	})
	if err != nil {
		t.Fatalf("NewGateway with custom http.DefaultTransport failed: %v", err)
	}
	if gw == nil {
		t.Fatal("NewGateway returned nil")
	}
}

func TestWriteEnvFilesTenantAdminAndFallback(t *testing.T) {
	t.Run("prefers tenant-admin-token in env.sh while retaining admin-token and backward-compat exports", func(t *testing.T) {
		dir := t.TempDir()
		envPath := filepath.Join(dir, "env.sh")
		adminPath := filepath.Join(dir, "admin-token")
		tenantPath := filepath.Join(dir, "tenant-admin-token")

		err := WriteEnvFiles(EnvFileSpec{
			EnvFilePath:          envPath,
			AdminTokenPath:       adminPath,
			PublicURL:            "https://127.0.0.1:8443",
			CACertPath:           filepath.Join(dir, "tls", "ca.crt"),
			AdminToken:           "project-scoped-token",
			TenantID:             "tenant-local",
			ProjectID:            "project-local",
			TenantAdminTokenPath: tenantPath,
			TenantAdminToken:     "tenant-scoped-token",
		})
		if err != nil {
			t.Fatalf("WriteEnvFiles: %v", err)
		}

		for _, tc := range []struct {
			path string
			want string
		}{
			{adminPath, "project-scoped-token\n"},
			{tenantPath, "tenant-scoped-token\n"},
		} {
			got, readErr := os.ReadFile(tc.path)
			if readErr != nil {
				t.Fatalf("read %s: %v", tc.path, readErr)
			}
			if string(got) != tc.want {
				t.Fatalf("%s = %q; want %q", tc.path, string(got), tc.want)
			}
			info, statErr := os.Stat(tc.path)
			if statErr != nil {
				t.Fatalf("stat %s: %v", tc.path, statErr)
			}
			if perm := info.Mode().Perm(); perm != 0o600 {
				t.Fatalf("%s perm = %o; want 600", tc.path, perm)
			}
		}

		envBytes, err := os.ReadFile(envPath)
		if err != nil {
			t.Fatalf("read env.sh: %v", err)
		}
		envText := string(envBytes)
		for _, want := range []string{
			fmt.Sprintf("export KODEMA_CREDENTIAL_FILE=%s\n", shellSingleQuote(tenantPath)),
			fmt.Sprintf("export KODEMA_TENANT=%s\n", shellSingleQuote("tenant-local")),
			fmt.Sprintf("export KODEMA_DEFAULT_PROJECT=%s\n", shellSingleQuote("project-local")),
			fmt.Sprintf("export KODEMA_TENANT_ADMIN_CREDENTIAL_FILE=%s\n", shellSingleQuote(tenantPath)),
		} {
			if !strings.Contains(envText, want) {
				t.Fatalf("env.sh missing %q:\n%s", want, envText)
			}
		}
		if strings.Contains(envText, "KODEMA_TOKEN=") {
			t.Fatalf("env.sh must not export KODEMA_TOKEN when KODEMA_CREDENTIAL_FILE is set:\n%s", envText)
		}
		if strings.Contains(envText, "KODEMA_PROJECT=") {
			t.Fatalf("env.sh must not export KODEMA_PROJECT:\n%s", envText)
		}
		if strings.Contains(envText, "project-scoped-token") {
			t.Fatalf("env.sh unexpectedly exported project-scoped token:\n%s", envText)
		}
		if strings.Contains(envText, "GIT_SSL_CAINFO") {
			t.Fatalf("env.sh must not export global GIT_SSL_CAINFO:\n%s", envText)
		}
		if !strings.Contains(envText, `kodema git configure --origin "$KODEMA_SERVER" --credential-file "$KODEMA_CREDENTIAL_FILE" --global`) {
			t.Fatalf("env.sh missing host-scoped git configure hint:\n%s", envText)
		}
	})

	t.Run("falls back to AdminTokenPath when TenantAdminTokenPath is empty", func(t *testing.T) {
		dir := t.TempDir()
		envPath := filepath.Join(dir, "env.sh")
		adminPath := filepath.Join(dir, "admin-token")

		err := WriteEnvFiles(EnvFileSpec{
			EnvFilePath:    envPath,
			AdminTokenPath: adminPath,
			PublicURL:      "https://127.0.0.1:8443",
			CACertPath:     filepath.Join(dir, "tls", "ca.crt"),
			AdminToken:     "fallback-admin-token",
			TenantID:       "tenant-local",
			ProjectID:      "project-local",
		})
		if err != nil {
			t.Fatalf("WriteEnvFiles: %v", err)
		}

		envBytes, err := os.ReadFile(envPath)
		if err != nil {
			t.Fatalf("read env.sh: %v", err)
		}
		envText := string(envBytes)
		for _, want := range []string{
			fmt.Sprintf("export KODEMA_CREDENTIAL_FILE=%s\n", shellSingleQuote(adminPath)),
			fmt.Sprintf("export KODEMA_DEFAULT_PROJECT=%s\n", shellSingleQuote("project-local")),
		} {
			if !strings.Contains(envText, want) {
				t.Fatalf("env.sh missing %q:\n%s", want, envText)
			}
		}
		if strings.Contains(envText, "KODEMA_TOKEN=") {
			t.Fatalf("env.sh must not export KODEMA_TOKEN when KODEMA_CREDENTIAL_FILE is set:\n%s", envText)
		}
		if strings.Contains(envText, "KODEMA_PROJECT=") {
			t.Fatalf("env.sh must not export KODEMA_PROJECT:\n%s", envText)
		}
		if strings.Contains(envText, "KODEMA_TENANT_ADMIN_CREDENTIAL_FILE") {
			t.Fatalf("env.sh unexpectedly exported KODEMA_TENANT_ADMIN_CREDENTIAL_FILE:\n%s", envText)
		}
	})

	t.Run("exports KODEMA_TOKEN only when no credential file path is configured", func(t *testing.T) {
		dir := t.TempDir()
		envPath := filepath.Join(dir, "env.sh")

		err := WriteEnvFiles(EnvFileSpec{
			EnvFilePath: envPath,
			PublicURL:   "https://127.0.0.1:8443",
			CACertPath:  filepath.Join(dir, "tls", "ca.crt"),
			AdminToken:  "inline-only-token",
			TenantID:    "tenant-local",
			ProjectID:   "project-local",
		})
		if err != nil {
			t.Fatalf("WriteEnvFiles: %v", err)
		}
		envBytes, err := os.ReadFile(envPath)
		if err != nil {
			t.Fatalf("read env.sh: %v", err)
		}
		envText := string(envBytes)
		if !strings.Contains(envText, fmt.Sprintf("export KODEMA_TOKEN=%s\n", shellSingleQuote("inline-only-token"))) {
			t.Fatalf("env.sh missing fallback KODEMA_TOKEN:\n%s", envText)
		}
		if strings.Contains(envText, "KODEMA_CREDENTIAL_FILE=") {
			t.Fatalf("env.sh unexpectedly exported KODEMA_CREDENTIAL_FILE:\n%s", envText)
		}
		if strings.Contains(envText, "GIT_SSL_CAINFO") {
			t.Fatalf("env.sh must not export global GIT_SSL_CAINFO:\n%s", envText)
		}
		if !strings.Contains(envText, `kodema git configure --origin "$KODEMA_SERVER" --global`) {
			t.Fatalf("env.sh missing fallback git configure hint:\n%s", envText)
		}
	})
}

func TestUpStartsMergeCoordinatorWhenEnabled(t *testing.T) {
	home := t.TempDir()
	engine := newMockEngine(t)
	port, err := allocateLoopbackPort()
	if err != nil {
		t.Fatal(err)
	}
	gwCtx, stopGW := context.WithCancel(context.Background())
	t.Cleanup(stopGW)

	mergeProvisioned := false
	var out strings.Builder
	desc, err := Up(context.Background(), UpConfig{
		Instance:   "mc",
		ListenAddr: fmt.Sprintf("127.0.0.1:%d", port),
		GOOS:       "darwin",
		HomeDir:    home,
		DetectOpts: &DetectOptions{
			ExplicitSocket: "/mock/podman.sock",
			GOOS:           "darwin",
			HomeDir:        home,
			StatSocket:     func(string) bool { return true },
			PingSocket:     func(context.Context, string) (RuntimeKind, error) { return KindPodman, nil },
		},
		EngineHTTP: engine.client,
		SpawnGateway: func(stateDir string) (int, error) {
			go func() { _ = ServeStackGateway(gwCtx, stateDir) }()
			return os.Getpid(), nil
		},
		Provision: func(context.Context, provisionConfig) (string, error) {
			return "kodsvc.git-local", nil
		},
		MergeCoordinator: true,
		ProvisionMergeCoordinator: func(context.Context, provisionConfig) (string, error) {
			mergeProvisioned = true
			return "kodsvc.merge-local", nil
		},
	}, &out)
	if err != nil {
		t.Fatalf("Up(MergeCoordinator: true): %v", err)
	}
	if !mergeProvisioned {
		t.Fatal("expected ProvisionMergeCoordinator to be called")
	}
	if !desc.MergeCoordinator {
		t.Fatal("StackDescriptor.MergeCoordinator = false; want true")
	}
	if !strings.Contains(out.String(), "service/merge-coordinator") {
		t.Fatalf("stdout missing merge coordinator summary:\n%s", out.String())
	}
	engine.mu.Lock()
	created, ok := engine.created["kodema-mc-merge-coordinator"]
	engine.mu.Unlock()
	if !ok {
		t.Fatalf("merge-coordinator container not created; created=%v", engine.created)
	}
	rawCmd, _ := created["Cmd"].([]any)
	cmdParts := make([]string, 0, len(rawCmd))
	for _, entry := range rawCmd {
		if s, ok := entry.(string); ok {
			cmdParts = append(cmdParts, s)
		}
	}
	joined := strings.Join(cmdParts, " ")
	for _, want := range []string{
		"services",
		"--kind merge_coordinator",
		"--service merge-coordinator",
		"--base-url https://kodema-mc-server:8443",
		"--git-url http://kodema-mc-git:8081",
		"--state-dir",
		"--credential-file",
		"--ca-file",
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("merge-coordinator Cmd = %q; missing %q", joined, want)
		}
	}
	// Healthy() requires merge-coordinator running when MergeCoordinator is true.
	report := StatusReport{
		GatewayAlive:     true,
		Ready:            true,
		MergeCoordinator: true,
		Containers: map[string]ContainerInfo{
			"postgres": {Running: true},
			"nats":     {Running: true},
			"server":   {Running: true},
			"git":      {Running: true},
		},
	}
	if report.Healthy() {
		t.Fatal("StatusReport.Healthy() = true while merge-coordinator is not running")
	}
	report.Containers["merge-coordinator"] = ContainerInfo{Running: true}
	if !report.Healthy() {
		t.Fatal("StatusReport.Healthy() = false while all containers including merge-coordinator are running")
	}

	// Re-running Up without --merge-coordinator removes the stale container.
	var out2 strings.Builder
	desc2, err := Up(context.Background(), UpConfig{
		Instance:   "mc",
		ListenAddr: fmt.Sprintf("127.0.0.1:%d", port),
		GOOS:       "darwin",
		HomeDir:    home,
		DetectOpts: &DetectOptions{
			ExplicitSocket: "/mock/podman.sock",
			GOOS:           "darwin",
			HomeDir:        home,
			StatSocket:     func(string) bool { return true },
			PingSocket:     func(context.Context, string) (RuntimeKind, error) { return KindPodman, nil },
		},
		EngineHTTP: engine.client,
		SpawnGateway: func(stateDir string) (int, error) {
			return os.Getpid(), nil
		},
		Provision: func(context.Context, provisionConfig) (string, error) {
			return "kodsvc.git-local", nil
		},
		MergeCoordinator: false,
	}, &out2)
	if err != nil {
		t.Fatalf("Up(MergeCoordinator: false): %v", err)
	}
	if desc2.MergeCoordinator {
		t.Fatal("StackDescriptor.MergeCoordinator = true after disabling; want false")
	}
	engClient, err := NewEngineClient("/mock/podman.sock", engine.client)
	if err != nil {
		t.Fatalf("NewEngineClient: %v", err)
	}
	info, err := engClient.InspectContainer(context.Background(), "kodema-mc-merge-coordinator")
	if err != nil {
		t.Fatalf("InspectContainer: %v", err)
	}
	if info.Running || info.Status == "running" {
		t.Fatalf("stale merge-coordinator container still present/running after disabling: %+v", info)
	}
}
