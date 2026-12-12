package harness

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

const (
	roMCPProtocolVersion = "2025-03-26"
	roMCPMaxBodyBytes    = 1 << 20
)

// ReadOnlyMCPServer serves strictly confined, allowlisted read-only tools
// (read_file, glob, grep, git_log, git_diff) backed by a pinned
// ReadOnlyWorkspace over an ephemeral loopback-only Streamable HTTP MCP
// endpoint authenticated with a per-turn 256-bit bearer token.
type ReadOnlyMCPServer struct {
	ws     *ReadOnlyWorkspace
	token  string
	url    string
	server *http.Server

	closeOnce sync.Once
}

// StartReadOnlyMCPServer starts an ephemeral loopback-only read-only MCP
// server over ws. Call Close when the turn finishes.
func StartReadOnlyMCPServer(ctx context.Context, ws *ReadOnlyWorkspace) (*ReadOnlyMCPServer, error) {
	if ws == nil || !ws.HasRepository() {
		return nil, errors.New("read-only MCP server requires an attached ReadOnlyWorkspace")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return nil, fmt.Errorf("generate read-only MCP token: %w", err)
	}
	token := "kro." + hex.EncodeToString(raw[:])

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("listen read-only MCP server: %w", err)
	}
	tcpAddr, ok := ln.Addr().(*net.TCPAddr)
	if !ok || tcpAddr.IP == nil || !tcpAddr.IP.IsLoopback() {
		_ = ln.Close()
		return nil, fmt.Errorf("read-only MCP server bound non-loopback address %q", ln.Addr().String())
	}

	s := &ReadOnlyMCPServer{
		ws:    ws,
		token: token,
		url:   "http://" + ln.Addr().String() + "/mcp",
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/mcp", s.handleMCP)
	s.server = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       30 * time.Second,
		BaseContext: func(net.Listener) context.Context {
			return ctx
		},
	}

	go func() {
		_ = s.server.Serve(ln)
	}()
	return s, nil
}

// URL returns the loopback Streamable HTTP MCP endpoint URL.
func (s *ReadOnlyMCPServer) URL() string {
	if s == nil {
		return ""
	}
	return s.url
}

// Token returns the per-turn bearer secret required by this server.
func (s *ReadOnlyMCPServer) Token() string {
	if s == nil {
		return ""
	}
	return s.token
}

// MCPConfig returns the MCPServerConfig wiring for this read-only server.
func (s *ReadOnlyMCPServer) MCPConfig(directory string) MCPServerConfig {
	return MCPServerConfig{
		Name:      ReadOnlyMCPServerName,
		Type:      "remote",
		URL:       s.url,
		Headers:   map[string]string{"Authorization": "Bearer " + s.token},
		Enabled:   true,
		Directory: strings.TrimSpace(directory),
	}
}

// Close shuts down the ephemeral read-only MCP server cleanly.
func (s *ReadOnlyMCPServer) Close(ctx context.Context) error {
	if s == nil || s.server == nil {
		return nil
	}
	var err error
	s.closeOnce.Do(func() {
		if ctx == nil {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
		}
		err = s.server.Shutdown(ctx)
	})
	return err
}

type roMCPRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type roMCPResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Result  any             `json:"result,omitempty"`
	Error   *roMCPError     `json:"error,omitempty"`
}

type roMCPError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (s *ReadOnlyMCPServer) authorize(r *http.Request) bool {
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(auth) < len("Bearer ") || !strings.EqualFold(auth[:len("Bearer ")], "Bearer ") {
		return false
	}
	presented := strings.TrimSpace(auth[len("Bearer "):])
	return subtle.ConstantTimeCompare([]byte(presented), []byte(s.token)) == 1
}

func (s *ReadOnlyMCPServer) handleMCP(w http.ResponseWriter, r *http.Request) {
	if !s.authorize(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, roMCPMaxBodyBytes+1))
	if err != nil {
		writeROMCPJSON(w, http.StatusBadRequest, roMCPResponse{
			JSONRPC: "2.0",
			Error:   &roMCPError{Code: -32700, Message: "failed to read request body"},
		})
		return
	}
	if len(body) > roMCPMaxBodyBytes {
		writeROMCPJSON(w, http.StatusRequestEntityTooLarge, roMCPResponse{
			JSONRPC: "2.0",
			Error:   &roMCPError{Code: -32600, Message: "request body too large"},
		})
		return
	}

	var req roMCPRequest
	if err := json.Unmarshal(body, &req); err != nil || req.Method == "" {
		writeROMCPJSON(w, http.StatusBadRequest, roMCPResponse{
			JSONRPC: "2.0",
			Error:   &roMCPError{Code: -32700, Message: "invalid JSON-RPC request"},
		})
		return
	}

	switch req.Method {
	case "notifications/initialized":
		w.WriteHeader(http.StatusAccepted)
		return
	case "initialize":
		writeROMCPJSON(w, http.StatusOK, roMCPResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"protocolVersion": roMCPProtocolVersion,
				"capabilities": map[string]any{
					"tools": map[string]any{},
				},
				"serverInfo": map[string]string{
					"name":    ReadOnlyMCPServerName,
					"version": "1",
				},
			},
		})
	case "ping":
		writeROMCPJSON(w, http.StatusOK, roMCPResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  map[string]any{},
		})
	case "tools/list":
		writeROMCPJSON(w, http.StatusOK, roMCPResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"tools": s.toolSchemas(),
			},
		})
	case "tools/call":
		s.handleToolCall(w, r, req)
	default:
		writeROMCPJSON(w, http.StatusOK, roMCPResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &roMCPError{Code: -32601, Message: fmt.Sprintf("method %q is not supported", req.Method)},
		})
	}
}

func (s *ReadOnlyMCPServer) toolSchemas() []map[string]any {
	tools := []map[string]any{
		{
			"name":        ReadOnlyToolReadFile,
			"description": "Read a file inside the pinned read-only repository snapshot (secret-redacted, bounded).",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"path":      map[string]any{"type": "string", "description": "Relative path within the pinned repository."},
					"max_bytes": map[string]any{"type": "integer", "description": "Optional byte limit (max 262144)."},
				},
				"required": []string{"path"},
			},
		},
		{
			"name":        ReadOnlyToolGlob,
			"description": "Find files matching a glob pattern inside the pinned read-only repository snapshot.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"pattern": map[string]any{"type": "string", "description": "Glob pattern (e.g. *.go)."},
					"limit":   map[string]any{"type": "integer", "description": "Optional max matches (max 500)."},
				},
				"required": []string{"pattern"},
			},
		},
		{
			"name":        ReadOnlyToolGrep,
			"description": "Search regular files in the pinned read-only repository snapshot with a regex pattern.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"pattern": map[string]any{"type": "string", "description": "Regular expression pattern."},
					"limit":   map[string]any{"type": "integer", "description": "Optional max matches (max 200)."},
				},
				"required": []string{"pattern"},
			},
		},
	}
	if s.ws.HasGitRepo() {
		tools = append(tools,
			map[string]any{
				"name":        ReadOnlyToolGitLog,
				"description": "Inspect commit log up to the pinned read-only commit.",
				"inputSchema": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"limit": map[string]any{"type": "integer", "description": "Optional max commits (max 50)."},
					},
				},
			},
			map[string]any{
				"name":        ReadOnlyToolGitDiff,
				"description": "Inspect git diff confined to the pinned read-only commit and its ancestors.",
				"inputSchema": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"base_rev":   map[string]any{"type": "string", "description": "Optional base commit revision."},
						"target_rev": map[string]any{"type": "string", "description": "Optional target commit revision (defaults to pinned commit)."},
					},
				},
			},
		)
	}
	return tools
}

func (s *ReadOnlyMCPServer) handleToolCall(w http.ResponseWriter, r *http.Request, req roMCPRequest) {
	var params struct {
		Name      string          `json:"name"`
		Arguments json.RawMessage `json:"arguments"`
	}
	if err := json.Unmarshal(req.Params, &params); err != nil || strings.TrimSpace(params.Name) == "" {
		writeROMCPJSON(w, http.StatusOK, roMCPResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &roMCPError{Code: -32602, Message: "invalid tools/call parameters"},
		})
		return
	}

	var text string
	var callErr error
	switch params.Name {
	case ReadOnlyToolReadFile:
		var args struct {
			Path     string `json:"path"`
			MaxBytes int    `json:"max_bytes"`
		}
		if err := json.Unmarshal(params.Arguments, &args); err != nil {
			callErr = fmt.Errorf("invalid read_file arguments: %w", err)
		} else {
			text, callErr = s.ws.ReadFile(args.Path, args.MaxBytes)
		}
	case ReadOnlyToolGlob:
		var args struct {
			Pattern string `json:"pattern"`
			Limit   int    `json:"limit"`
		}
		if err := json.Unmarshal(params.Arguments, &args); err != nil {
			callErr = fmt.Errorf("invalid glob arguments: %w", err)
		} else {
			var matches []string
			matches, callErr = s.ws.Glob(args.Pattern, args.Limit)
			if callErr == nil {
				text = strings.Join(matches, "\n")
			}
		}
	case ReadOnlyToolGrep:
		var args struct {
			Pattern string `json:"pattern"`
			Limit   int    `json:"limit"`
		}
		if err := json.Unmarshal(params.Arguments, &args); err != nil {
			callErr = fmt.Errorf("invalid grep arguments: %w", err)
		} else {
			var hits []string
			hits, callErr = s.ws.Grep(args.Pattern, args.Limit)
			if callErr == nil {
				text = strings.Join(hits, "\n")
			}
		}
	case ReadOnlyToolGitLog:
		var args struct {
			Limit int `json:"limit"`
		}
		if len(params.Arguments) > 0 {
			if err := json.Unmarshal(params.Arguments, &args); err != nil {
				callErr = fmt.Errorf("invalid git_log arguments: %w", err)
			}
		}
		if callErr == nil {
			text, callErr = s.ws.GitLog(r.Context(), args.Limit)
		}
	case ReadOnlyToolGitDiff:
		var args struct {
			BaseRev   string `json:"base_rev"`
			TargetRev string `json:"target_rev"`
		}
		if len(params.Arguments) > 0 {
			if err := json.Unmarshal(params.Arguments, &args); err != nil {
				callErr = fmt.Errorf("invalid git_diff arguments: %w", err)
			}
		}
		if callErr == nil {
			text, callErr = s.ws.GitDiff(r.Context(), args.BaseRev, args.TargetRev)
		}
	default:
		writeROMCPJSON(w, http.StatusOK, roMCPResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &roMCPError{Code: -32601, Message: fmt.Sprintf("tool %q is not allowed in read-only mode", params.Name)},
		})
		return
	}

	if callErr != nil {
		writeROMCPJSON(w, http.StatusOK, roMCPResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"isError": true,
				"content": []map[string]string{{"type": "text", "text": RedactSecrets(callErr.Error())}},
			},
		})
		return
	}
	writeROMCPJSON(w, http.StatusOK, roMCPResponse{
		JSONRPC: "2.0",
		ID:      req.ID,
		Result: map[string]any{
			"content": []map[string]string{{"type": "text", "text": text}},
		},
	})
}

func writeROMCPJSON(w http.ResponseWriter, status int, payload roMCPResponse) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
