// Command tokencap is a Bifrost plugin: it bounds the output of every model call by the caller's
// virtual key, whatever the request says. It fails closed: what it cannot bound, it refuses.
//
// A plugin hook that returns an error is only logged and the request goes on, so every refusal here
// is a response or a short circuit, never an error.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"sync/atomic"

	"github.com/maximhq/bifrost/core/schemas"
)

const (
	name = "tokencap"
	// builtinDefault applies when the configuration names no default.
	builtinDefault = 1024
	// minCap: the OpenAI converters raise a smaller limit to 16, which would exceed a smaller cap.
	minCap = 16
)

type config struct {
	// Default is the cap of a key that is unknown or not listed. No listed cap may be lower.
	Default     int            `json:"default_max_output_tokens"`
	VirtualKeys map[string]int `json:"virtual_keys"` // virtual key name to cap
}

var current atomic.Pointer[config]

// Init reads the plugin configuration. An error here stops the gateway (see the image's patch).
func Init(raw any) error {
	cfg := config{Default: builtinDefault}
	if raw != nil {
		data, err := json.Marshal(raw)
		if err != nil {
			return fmt.Errorf("%s config: %w", name, err)
		}
		decoder := json.NewDecoder(bytes.NewReader(data))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&cfg); err != nil {
			return fmt.Errorf("%s config: %w", name, err)
		}
	}
	if cfg.Default < minCap {
		return fmt.Errorf("%s config: default_max_output_tokens must be at least %d", name, minCap)
	}
	for key, limit := range cfg.VirtualKeys {
		if limit < cfg.Default {
			return fmt.Errorf("%s config: the cap of %q is below default_max_output_tokens", name, key)
		}
	}
	current.Store(&cfg)
	return nil
}

// GetName is the plugin's name in the Bifrost configuration.
func GetName() string { return name }

// Cleanup has nothing to release.
func Cleanup() error { return nil }

// capFor is the cap of the virtual key with this name; "" (no key known) gets the default.
func capFor(key string) (limit, fallback int) {
	cfg := current.Load()
	if cfg == nil {
		return builtinDefault, builtinDefault
	}
	if limit, ok := cfg.VirtualKeys[key]; ok {
		return limit, cfg.Default
	}
	return cfg.Default, cfg.Default
}

// modelRoute reports the routes on which PreLLMHook sees the typed request that is sent.
func modelRoute(method, path string) bool {
	switch method {
	case "POST":
		return path == "/v1/chat/completions" || path == "/v1/responses" || path == "/v1/completions"
	case "GET":
		return path == "/v1/models" || strings.HasPrefix(path, "/v1/models/")
	}
	return false
}

// toolRoute reports MCP and A2A traffic, which makes no model call of its own.
func toolRoute(path string) bool {
	return path == "/mcp" || strings.HasPrefix(path, "/mcp/") || path == "/v1/mcp/tool/execute" ||
		strings.HasPrefix(path, "/agents/a2a/")
}

// refusedHeader names a header that picks another credential or provider key, or changes what
// Bifrost sends upstream (extra parameters and headers, compatibility rewrites); "" if none does.
// A virtual key therefore goes in Authorization.
func refusedHeader(headers map[string]string) string {
	for header := range headers {
		switch header = strings.ToLower(header); {
		case strings.HasPrefix(header, "x-bf-"),
			header == "x-api-key", header == "x-goog-api-key", header == "api-key",
			header == "xi-api-key", header == "ocp-apim-subscription-key":
			return header
		}
	}
	return ""
}

func refusal(message string) *schemas.HTTPResponse {
	body, _ := json.Marshal(map[string]any{"error": map[string]any{"type": name, "message": name + ": " + message}})
	return &schemas.HTTPResponse{
		StatusCode: 403,
		Headers:    map[string]string{"Content-Type": "application/json"},
		Body:       body,
	}
}

// HTTPTransportPreHook serves only the routes on which the cap holds. Every other one (provider
// passthrough and SDK-compatible routes, async, batch, files, realtime and WebSocket) is refused.
func HTTPTransportPreHook(_ *schemas.BifrostContext, req *schemas.HTTPRequest) (*schemas.HTTPResponse, error) {
	if toolRoute(req.Path) {
		return nil, nil
	}
	if !modelRoute(req.Method, req.Path) {
		return refusal(req.Method + " " + req.Path + " is not served: the output cap cannot be enforced on it"), nil
	}
	if header := refusedHeader(req.Headers); header != "" {
		return refusal("header " + header + " is not allowed"), nil
	}
	return nil, nil
}

// PreLLMHook runs on every attempt, so also on each fallback.
func PreLLMHook(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) (*schemas.BifrostRequest, *schemas.LLMPluginShortCircuit, error) {
	if reason := enforce(ctx, req); reason != "" {
		status, kind, fallbacks := 403, name, false
		return req, &schemas.LLMPluginShortCircuit{Error: &schemas.BifrostError{
			IsBifrostError: true,
			StatusCode:     &status,
			Type:           &kind,
			AllowFallbacks: &fallbacks,
			Error:          &schemas.ErrorField{Type: &kind, Message: name + ": " + reason},
		}}, nil
	}
	return req, nil, nil
}

// enforce caps req in place, or says why it must not be sent.
func enforce(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) string {
	// The headers once more: the trailers of a chunked request arrive after HTTPTransportPreHook.
	headers, _ := ctx.Value(schemas.BifrostContextKeyRequestHeaders).(map[string]string)
	if header := refusedHeader(headers); header != "" {
		return "header " + header + " is not allowed"
	}
	// A raw or streamed body goes to the provider as the caller wrote it.
	for _, key := range []schemas.BifrostContextKey{
		schemas.BifrostContextKeyUseRawRequestBody, schemas.BifrostContextKeyLargePayloadMode,
	} {
		if unchanged, _ := ctx.Value(key).(bool); unchanged {
			return "raw request bodies are not allowed"
		}
	}

	key, _ := ctx.Value(schemas.BifrostContextKeyGovernanceVirtualKeyName).(string)
	limit, fallback := capFor(key)
	switch req.RequestType {
	case schemas.ChatCompletionRequest, schemas.ChatCompletionStreamRequest,
		schemas.ResponsesRequest, schemas.ResponsesStreamRequest,
		schemas.TextCompletionRequest, schemas.TextCompletionStreamRequest:
	case schemas.ListModelsRequest, schemas.ModelRetrieveRequest:
		return ""
	default:
		limit = fallback
		if req.ChatRequest == nil && req.ResponsesRequest == nil && req.TextCompletionRequest == nil {
			return fmt.Sprintf("request type %q is not allowed: its output cannot be capped", req.RequestType)
		}
	}

	// Extra parameters are dropped: they are merged into the provider's body over the typed
	// fields, and providers have many names for the output limit.
	if chat := req.ChatRequest; chat != nil {
		if chat.Params == nil {
			chat.Params = &schemas.ChatParameters{}
		}
		for _, tool := range chat.Params.Tools {
			if tool.Type != schemas.ChatToolTypeFunction && tool.Type != schemas.ChatToolTypeCustom {
				return serverTool(string(tool.Type))
			}
		}
		chat.Params.MaxCompletionTokens = atMost(chat.Params.MaxCompletionTokens, limit)
		chat.Params.N = atMostOne(chat.Params.N)
		chat.Params.ExtraParams = nil
	}
	if responses := req.ResponsesRequest; responses != nil {
		if responses.Params == nil {
			responses.Params = &schemas.ResponsesParameters{}
		}
		for _, tool := range responses.Params.Tools {
			if tool.Type != schemas.ResponsesToolTypeFunction && tool.Type != schemas.ResponsesToolTypeCustom {
				return serverTool(string(tool.Type))
			}
		}
		responses.Params.MaxOutputTokens = atMost(responses.Params.MaxOutputTokens, limit)
		responses.Params.ExtraParams = nil
	}
	if text := req.TextCompletionRequest; text != nil {
		if text.Input != nil && len(text.Input.PromptArray) > 1 {
			return "one prompt per request: each prompt would get its own output limit"
		}
		if text.Params == nil {
			text.Params = &schemas.TextCompletionParameters{}
		}
		text.Params.MaxTokens = atMost(text.Params.MaxTokens, limit)
		text.Params.N = atMostOne(text.Params.N)
		text.Params.BestOf = atMostOne(text.Params.BestOf)
		text.Params.ExtraParams = nil
	}
	return ""
}

// serverTool refuses a tool that the provider runs itself: it can generate under its own limit.
func serverTool(kind string) string {
	return fmt.Sprintf("tool type %q is not allowed: only function and custom tools are", kind)
}

// atMost keeps a smaller positive limit; an omitted, larger or non-positive one becomes the cap.
func atMost(asked *int, limit int) *int {
	if asked == nil || *asked <= 0 || *asked > limit {
		return &limit
	}
	return asked
}

// atMostOne drops a request for several outputs, each of which would get the whole limit.
func atMostOne(asked *int) *int {
	if asked != nil && *asked > 1 {
		return nil
	}
	return asked
}

func main() {}
