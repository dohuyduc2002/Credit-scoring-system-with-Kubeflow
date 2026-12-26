# Agent platform tests

```bash
export AGENTGATEWAY_BIN=/path/to/agentgateway   # 1.8.1 release binary, agentgateway-linux-amd64
export BIFROST_BIN=/path/to/bifrost-http       # 2.9.2, or `infra/jenkins/install-tools.sh <dir> bifrost`
export KAFKA_HOME=/path/to/kafka_2.13-4.3.1     # unpacked from archive.apache.org; needs Java 17+
uv run --project ai_platform/agents pytest -c tests/agents/pytest.ini tests/agents
```

PostgreSQL with pgvector must be installed (the newest under `/usr/lib/postgresql`, or set `PG_BIN`). The binary is at
`https://github.com/agentgateway/agentgateway/releases/download/v1.8.1/agentgateway-linux-amd64`, with its
`.sha256` beside it. Bifrost has no release download: the install script copies it out of the pinned image,
which needs Docker.

Real: PostgreSQL, the MCP servers, agentgateway with the deployed `config.yaml`, Bifrost with the deployed
`config.json` (only the external API's address and model name are replaced), the Kafka broker and the A2A wire
protocol (official `a2a-sdk` server). Stand-ins: the self-hosted and external models, the semantic layer (`evals/scripted.py`, fixed rules),
kagent (`fake_agent.py`), the schema registry, the credit-scorer InferenceService and the Feast server. Scripted
runs test the platform, not the quality of a language model.
