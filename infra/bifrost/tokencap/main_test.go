package main

import (
	"context"
	"strings"
	"testing"

	"github.com/maximhq/bifrost/core/schemas"
)

const small, large = 1024, 4096

func setup(t *testing.T) {
	t.Helper()
	if err := Init(map[string]any{
		"default_max_output_tokens": small,
		"virtual_keys":              map[string]any{"review": small, "analytics": large},
	}); err != nil {
		t.Fatal(err)
	}
}

// request returns a context for the named virtual key ("" for none) as governance leaves it.
func request(key string, headers map[string]string) *schemas.BifrostContext {
	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	if key != "" {
		ctx.SetValue(schemas.BifrostContextKeyGovernanceVirtualKeyName, key)
	}
	if headers != nil {
		ctx.SetValue(schemas.BifrostContextKeyRequestHeaders, headers)
	}
	return ctx
}

func chat(params *schemas.ChatParameters) *schemas.BifrostRequest {
	return &schemas.BifrostRequest{
		RequestType: schemas.ChatCompletionRequest,
		ChatRequest: &schemas.BifrostChatRequest{Params: params},
	}
}

func responses(kind schemas.RequestType, params *schemas.ResponsesParameters) *schemas.BifrostRequest {
	return &schemas.BifrostRequest{RequestType: kind, ResponsesRequest: &schemas.BifrostResponsesRequest{Params: params}}
}

func text(prompts []string, params *schemas.TextCompletionParameters) *schemas.BifrostRequest {
	return &schemas.BifrostRequest{
		RequestType: schemas.TextCompletionStreamRequest,
		TextCompletionRequest: &schemas.BifrostTextCompletionRequest{
			Input: &schemas.TextCompletionInput{PromptArray: prompts}, Params: params,
		},
	}
}

func send(t *testing.T, ctx *schemas.BifrostContext, req *schemas.BifrostRequest) *schemas.BifrostError {
	t.Helper()
	got, short, err := PreLLMHook(ctx, req)
	if err != nil || got != req {
		t.Fatalf("hook returned %v, %v", got, err)
	}
	if short == nil {
		return nil
	}
	return short.Error
}

func TestLimitIsSetForEveryKindAndKey(t *testing.T) {
	setup(t)
	for _, test := range []struct {
		key   string
		asked *int
		want  int
	}{
		{"review", nil, small},
		{"review", new(99999), small},
		{"review", new(small + 1), small},
		{"review", new(32), 32},
		{"review", new(0), small},
		{"review", new(-1), small},
		{"analytics", nil, large},
		{"analytics", new(99999), large},
		{"analytics", new(2000), 2000},
		{"unlisted", new(99999), small},
		{"", nil, small},
	} {
		asked := func() *int {
			if test.asked == nil {
				return nil
			}
			return new(*test.asked)
		}
		c := chat(&schemas.ChatParameters{MaxCompletionTokens: asked()})
		r := responses(schemas.ResponsesStreamRequest, &schemas.ResponsesParameters{MaxOutputTokens: asked()})
		x := text([]string{"one"}, &schemas.TextCompletionParameters{MaxTokens: asked()})
		for _, req := range []*schemas.BifrostRequest{c, r, x} {
			if refused := send(t, request(test.key, nil), req); refused != nil {
				t.Fatal(refused.Error.Message)
			}
		}
		for kind, got := range map[string]*int{
			"chat":      c.ChatRequest.Params.MaxCompletionTokens,
			"responses": r.ResponsesRequest.Params.MaxOutputTokens,
			"text":      x.TextCompletionRequest.Params.MaxTokens,
		} {
			if got == nil || *got != test.want {
				t.Errorf("%s for key %q asking %v: got %v, want %d", kind, test.key, test.asked, got, test.want)
			}
		}
	}
}

func TestMissingParametersGetTheCap(t *testing.T) {
	setup(t)
	c, r, x := chat(nil), responses(schemas.ResponsesRequest, nil), text([]string{"one"}, nil)
	for _, req := range []*schemas.BifrostRequest{c, r, x} {
		send(t, request("analytics", nil), req)
	}
	if *c.ChatRequest.Params.MaxCompletionTokens != large ||
		*r.ResponsesRequest.Params.MaxOutputTokens != large ||
		*x.TextCompletionRequest.Params.MaxTokens != large {
		t.Fatal("a request without parameters was not capped")
	}
}

func TestExtraParametersAndExtraOutputsAreDropped(t *testing.T) {
	setup(t)
	extra := func() map[string]any { return map[string]any{"max_tokens": 99999, "n": 8, "ignore_eos": true} }
	c := chat(&schemas.ChatParameters{ExtraParams: extra(), N: new(8)})
	r := responses(schemas.ResponsesRequest, &schemas.ResponsesParameters{ExtraParams: extra()})
	x := text([]string{"one"}, &schemas.TextCompletionParameters{ExtraParams: extra(), N: new(8), BestOf: new(8)})
	for _, req := range []*schemas.BifrostRequest{c, r, x} {
		if refused := send(t, request("review", nil), req); refused != nil {
			t.Fatal(refused.Error.Message)
		}
	}
	if c.ChatRequest.Params.ExtraParams != nil || r.ResponsesRequest.Params.ExtraParams != nil ||
		x.TextCompletionRequest.Params.ExtraParams != nil {
		t.Error("extra parameters survived")
	}
	if c.ChatRequest.Params.N != nil || x.TextCompletionRequest.Params.N != nil ||
		x.TextCompletionRequest.Params.BestOf != nil {
		t.Error("several outputs survived")
	}
}

func TestRefused(t *testing.T) {
	setup(t)
	raw := request("review", nil)
	raw.SetValue(schemas.BifrostContextKeyUseRawRequestBody, true)
	streamed := request("review", nil)
	streamed.SetValue(schemas.BifrostContextKeyLargePayloadMode, true)
	for label, test := range map[string]struct {
		ctx *schemas.BifrostContext
		req *schemas.BifrostRequest
	}{
		"raw body":        {raw, chat(nil)},
		"large payload":   {streamed, chat(nil)},
		"trailer header":  {request("review", map[string]string{"x-bf-api-key": "other"}), chat(nil)},
		"two prompts":     {request("review", nil), text([]string{"one", "two"}, nil)},
		"batch":           {request("review", nil), &schemas.BifrostRequest{RequestType: schemas.BatchCreateRequest}},
		"passthrough":     {request("review", nil), &schemas.BifrostRequest{RequestType: schemas.PassthroughRequest}},
		"passthrough sse": {request("review", nil), &schemas.BifrostRequest{RequestType: schemas.PassthroughStreamRequest}},
		"compaction":      {request("review", nil), &schemas.BifrostRequest{RequestType: schemas.CompactionRequest}},
		"realtime":        {request("review", nil), &schemas.BifrostRequest{RequestType: schemas.RealtimeRequest}},
		"no type":         {request("review", nil), &schemas.BifrostRequest{}},
		"chat image tool": {request("review", nil), chat(&schemas.ChatParameters{
			Tools: []schemas.ChatTool{{Type: "web_search_20250305"}},
		})},
		"responses advisor tool": {request("review", nil), responses(schemas.ResponsesRequest,
			&schemas.ResponsesParameters{Tools: []schemas.ResponsesTool{{Type: schemas.ResponsesToolTypeAdvisor}}})},
	} {
		refused := send(t, test.ctx, test.req)
		if refused == nil {
			t.Errorf("%s was let through", label)
		} else if *refused.StatusCode != 403 || *refused.AllowFallbacks {
			t.Errorf("%s: status %d, fallbacks %v", label, *refused.StatusCode, *refused.AllowFallbacks)
		}
	}
}

func TestUnknownRequestTypeGetsTheDefaultCap(t *testing.T) {
	setup(t)
	req := chat(&schemas.ChatParameters{MaxCompletionTokens: new(99999)})
	req.RequestType = "something_new"
	if refused := send(t, request("analytics", nil), req); refused != nil {
		t.Fatal(refused.Error.Message)
	}
	if got := *req.ChatRequest.Params.MaxCompletionTokens; got != small {
		t.Fatalf("got %d, want the default %d", got, small)
	}
}

func TestModelListsPass(t *testing.T) {
	setup(t)
	if refused := send(t, request("", nil), &schemas.BifrostRequest{RequestType: schemas.ListModelsRequest}); refused != nil {
		t.Fatal(refused.Error.Message)
	}
}

func TestTransportRoutesAndHeaders(t *testing.T) {
	setup(t)
	for _, test := range []struct {
		method, path, header string
		served               bool
	}{
		{"POST", "/v1/chat/completions", "Authorization", true},
		{"POST", "/v1/responses", "", true},
		{"POST", "/v1/completions", "", true},
		{"GET", "/v1/models", "", true},
		{"POST", "/mcp", "x-bf-vk", true},
		{"GET", "/mcp/credit", "", true},
		{"POST", "/agents/a2a/risk/v1", "", true},
		{"POST", "/v1/mcp/tool/execute", "", true},
		{"GET", "/v1/responses", "", false}, // the WebSocket upgrade
		{"POST", "/v1/chat/completions/", "", false},
		{"POST", "/openai/v1/chat/completions", "", false},
		{"POST", "/openai_passthrough/v1/chat/completions", "", false},
		{"POST", "/anthropic/v1/messages", "", false},
		{"POST", "/v1/async/chat/completions", "", false},
		{"POST", "/v1/batches", "", false},
		{"POST", "/v1/files", "", false},
		{"POST", "/passthrough/endpoint/path", "", false},
		{"POST", "/v1/realtime/client_secrets", "", false},
		{"POST", "/v1/chat/completions", "X-Bf-Passthrough-Extra-Params", false},
		{"POST", "/v1/chat/completions", "x-bf-eh-anthropic-beta", false},
		{"POST", "/v1/chat/completions", "X-Bf-Api-Key", false},
		{"POST", "/v1/chat/completions", "x-bf-vk", false},
		{"POST", "/v1/chat/completions", "X-Api-Key", false},
		{"POST", "/v1/chat/completions", "x-goog-api-key", false},
		{"POST", "/v1/chat/completions", "Api-Key", false},
		{"POST", "/v1/chat/completions", "xi-api-key", false},
		{"POST", "/v1/chat/completions", "Ocp-Apim-Subscription-Key", false},
	} {
		headers := map[string]string{}
		if test.header != "" {
			headers[test.header] = "value"
		}
		response, err := HTTPTransportPreHook(nil, &schemas.HTTPRequest{
			Method: test.method, Path: test.path, Headers: headers,
		})
		if err != nil || (response == nil) != test.served {
			t.Errorf("%s %s %s: served %v, want %v", test.method, test.path, test.header, response == nil, test.served)
		}
		if response != nil && response.StatusCode != 403 {
			t.Errorf("status %d", response.StatusCode)
		}
	}
}

func TestConfiguration(t *testing.T) {
	for label, raw := range map[string]any{
		"misspelled field":    map[string]any{"virtual_key": map[string]any{}},
		"cap below default":   map[string]any{"virtual_keys": map[string]any{"review": 100}},
		"default below floor": map[string]any{"default_max_output_tokens": 8},
		"zero default":        map[string]any{"default_max_output_tokens": 0},
		"wrong type":          map[string]any{"default_max_output_tokens": "1024"},
		"not an object":       "1024",
	} {
		if err := Init(raw); err == nil || !strings.Contains(err.Error(), "tokencap config") {
			t.Errorf("%s was accepted: %v", label, err)
		}
	}
	if err := Init(nil); err != nil {
		t.Fatal(err)
	}
	if limit, fallback := capFor("review"); limit != builtinDefault || fallback != builtinDefault {
		t.Fatalf("without a configuration: %d, %d", limit, fallback)
	}
}
