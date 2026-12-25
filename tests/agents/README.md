# Agent platform tests

```bash
export AGENTGATEWAY_BIN=/path/to/agentgateway   # 1.8.1 release binary, agentgateway-linux-amd64
export KAFKA_HOME=/path/to/kafka_2.13-4.3.1     # unpacked from archive.apache.org; needs Java 17+
uv run --project ai_platform/agents pytest -c tests/agents/pytest.ini tests/agents
```

PostgreSQL with pgvector must be installed (`PG_BIN` if not `/usr/lib/postgresql/16/bin`). The binary is at
`https://github.com/agentgateway/agentgateway/releases/download/v1.8.1/agentgateway-linux-amd64`, with its
`.sha256` beside it.

Real: PostgreSQL, the MCP servers, the gateway with the deployed `config.yaml`, the Kafka broker and the
A2A wire protocol (official `a2a-sdk` server). Stand-ins: the model (`evals/scripted.py`, fixed rules),
kagent (`fake_agent.py`), the schema registry and the Credit API. Scripted runs test the platform, not the
quality of a language model.
