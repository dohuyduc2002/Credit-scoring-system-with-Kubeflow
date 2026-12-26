# Bifrost with the output-token cap

## Why we build Bifrost ourselves

Each virtual key has a ceiling on output tokens, and the gateway must apply it whatever a caller
sends or omits. Bifrost's `compat` clamp only lowers a limit that is present, WASM plugins are
deprecated, and the released image's binary is statically linked, so it cannot load a Go plugin.

`infra/docker/bifrost.Dockerfile` therefore builds `bifrost-http` and the `tokencap` plugin from the
pinned release, with one toolchain and one module graph. It leaves out the web console and links
against glibc. It applies one patch, `fatal-plugin-load.patch`: upstream only logs a plugin that
fails to load and then serves without it, which here would mean no cap.

## What the plugin enforces

On chat completions, responses and text completions, streamed or not, and on every fallback attempt,
the provider receives an output limit no higher than the key's cap. An omitted limit is set.

Where it cannot hold the cap it refuses the request or removes the parameter:

- Served routes: `POST /v1/chat/completions`, `/v1/responses`, `/v1/completions`, `GET /v1/models`,
  and MCP and A2A (`/mcp`, `/v1/mcp/tool/execute`, `/agents/a2a/`). Every other inference route is
  refused: provider passthrough and SDK-compatible routes, async, batch, files, embeddings, media,
  realtime and WebSocket.
- Headers refused on model routes, trailers included: `x-bf-*`, `x-api-key`, `x-goog-api-key`,
  `api-key`, `xi-api-key`, `ocp-apim-subscription-key`. **Send the virtual key in `Authorization`.**
- Unknown (extra) parameters are dropped, including ones a self-hosted model would understand.
  Bifrost merges them into the provider's body for vLLM on every request.
- `n` and `best_of` above 1 are dropped, and a list of several prompts is refused.
- Only `function` and `custom` tools pass. Tools the provider runs can set their own limits.

The cap is per model call: a fallback, a retry or an MCP agent-mode loop is another call. `/api/*`
is the administrator's and the plugin does not see it.

It has been checked with vLLM and OpenAI-compatible providers. Before adding another provider
family, check that its converter sends the limit on: Bedrock's, for one, drops it for some model
families at high reasoning effort.

## Configuration

```json
"plugins": [{"enabled": true, "name": "tokencap", "path": "/app/plugins/tokencap.so",
  "config": {"default_max_output_tokens": 1024,
             "virtual_keys": {"credit-review": 1024, "analytics": 4096}}}]
```

Caps are per virtual key name. `default_max_output_tokens` (1024 if unset) applies to any other
key, and no listed cap may be below it. The smallest cap is 16. A wrong configuration stops the
gateway, but **a configuration without this entry runs uncapped**. Leave the plugin's placement at
its default, `post_builtin`: it has to run after governance, which names the key.

## Build and test

```bash
cd infra/bifrost/tokencap && go test ./...   # Go 1.27.4; the image build runs these again
docker build -f infra/docker/bifrost.Dockerfile -t credit-bifrost .   # from the repository root
container=$(docker create credit-bifrost)
docker cp "$container:/app/main" /tmp/bifrost-http
docker cp "$container:/app/plugins/tokencap.so" /tmp/tokencap.so
docker rm "$container"
BIFROST_BIN=/tmp/bifrost-http BIFROST_TOKENCAP_SO=/tmp/tokencap.so pytest tests/llm_gateway
```

A plugin loads only into the binary it was built with, so always copy both.

## Upgrading Bifrost

1. In the Dockerfile, set `BIFROST_VERSION`, `BIFROST_COMMIT` (the commit of the tag
   `transports/vX.Y.Z`) and the Go image (the `go` line of the release's `transports/go.mod`).
2. In `tokencap/`, run `go get github.com/maximhq/bifrost/core@<version in transports/go.mod>`
   and `go mod tidy`.
3. If the patch no longer applies, make it again. Keep a failed plugin load fatal.
4. Read the release for new request types, output-length parameters, header options and routes.
   Routes are an allow-list, so new ones start closed; new typed parameters are not dropped.
5. Build, run both test suites, and update `versions.yaml`.
