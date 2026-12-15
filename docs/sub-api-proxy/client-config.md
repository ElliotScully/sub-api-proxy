# Client configuration

Decided October 22, 2026 from the end-to-end harness (`harness/sap-e2e`) and a mock check of Claude Code 2.1.309. No real model was called.

## Claude Code

| Configuration | Subscription betas (`oauth`, `extended-cache-ttl`) | Request class, agent type, compaction headers | Message threads, shared cache scope |
| --- | --- | --- | --- |
| Direct to `api.anthropic.com` (reference) | yes | yes | yes |
| `ANTHROPIC_BASE_URL` + `ANTHROPIC_AUTH_TOKEN` | no | only with hint headers | no |
| Same, plus `ENABLE_PROMPT_CACHING_1H=1` | no 1-hour beta was sent | only with hint headers | no |
| **`ANTHROPIC_BASE_URL` + subscription login + `CLAUDE_CODE_GATEWAY_HINT_HEADERS=1`** | **yes** | **yes** | no |

The chosen setup is the last row. Claude Code's gateway documentation says that a base URL alone does not replace the subscription login, and that `CLAUDE_CODE_GATEWAY_HINT_HEADERS=1` turns on the request-class, agent-type, compaction and prompt-ID headers for custom endpoints. A credential variable switches Claude Code to key mode, which drops the subscription betas, including the 1-hour cache TTL.

How it works:

- `sap setup claude` sets the base URL and hint headers, and removes credential variables.
- The local router has `client_key_file`. On `/v1/` and `/backend-api/` paths it replaces the client's `Authorization` with the client key and drops `x-api-key`. The coding client's own OAuth token never leaves the machine. Management paths keep their own credentials.
- Message threads and the shared cache scope are reserved for direct connections. Without message threads, every Claude request carries the full history. Moving a thread between accounts or servers therefore needs no forced resend for Claude; only the prompt cache is lost, as the routing rules already allow.
- Compaction is labelled by `x-claude-code-compaction` again, so routing can re-score after compaction without hooks.

## Codex CLI and the Codex app

Changed December 14, 2026, after a live check with Codex CLI 0.177.4.

Codex keeps its built-in `openai` provider and ChatGPT login and changes only its inference endpoint, the way Claude Code does with `ANTHROPIC_BASE_URL`:

```toml
openai_base_url = "http://127.0.0.1:8317/backend-api/codex"
```

`sap setup codex` writes this and removes the `sub-api-proxy` custom provider an earlier setup added. The setting is in `~/.codex/config.toml`, so every Codex process that uses that home reads it, including the Codex app's app-server. The live check used `codex exec`. Codex does not accept a `[model_providers.openai]` table; it rejects built-in provider IDs there.

What goes where:

| Request | Destination |
| --- | --- |
| `GET {base}/models?client_version=...` (model catalog) | router, served from the proxy's Codex catalog |
| `{base}/responses` over WebSocket, with HTTP SSE as Codex's fallback | router |
| `{base}/responses/compact` (remote compaction) | router |
| Plugins, apps and connectors (`/backend-api/ps/...`), `wham` usage and settings, analytics, cloud tasks | `chatgpt.com`, under the client's own login |

The router replaces the client's ChatGPT token with the client key on `/backend-api/` paths, so that token never leaves the machine. The `chatgpt-account-id` header still reaches the server, where the Codex executor replaces it with the selected account's. Requests keep every signal the proxy routes on: prewarm, `thread-id`, `session-id`, `x-codex-turn-metadata`, `x-codex-window-id` and `remote_compaction_v2`.

Because ChatGPT features still use the client's own login, `/status` and the usage panel show that login's limits, not the pool's. Rate limits carried in the response stream (`codex.rate_limits`) are the serving account's.

### Earlier: a custom provider

October 22, 2026: a custom Responses provider (`model_provider = "sub-api-proxy"`, `base_url = ".../v1"`, `env_key = "SAP_CLIENT_KEY"`) kept the routing signals but made Codex treat the endpoint as a third-party provider, which turns off ChatGPT-only features. `chatgpt_base_url` was also tried; it moves every ChatGPT backend call, and the local mock could not answer workspace routing discovery.

After a normal WebSocket close, Codex reconnected through the router in 299 ms and resent its full history without `previous_response_id`. This is the path the proxy uses to move a Codex thread.
