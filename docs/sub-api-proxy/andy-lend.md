# Andy's Claude pool as a backup tier

`sap-router` can send a Claude request to the Andy software factory's Claude pool,
through the factory's official lend edge, once every local server has answered it
as exhausted. Your own accounts always come first. The tier is off unless
`andy_lend.enabled` is true, and it needs a lend block issued by a factory operator.

Status on December 19, 2026: lending is a trial approved by Chris on December 18.
Zach has reportedly paused it until the shared Access bot key changes, and no
block has been issued to Elliot yet. The tier is built and tested against a local
fake of the edge, and is disabled everywhere.

## What it does

- Only `POST /v1/messages` and `POST /v1/messages/count_tokens` take this path,
  matching what the edge accepts. Every other request is routed exactly as
  before, and with the tier off nothing changes at all.
- The router buffers the request body (up to 40 MiB) and sends it to each local
  server in the usual order. A server's answer counts as exhausted when it is a
  429 (the SAP server's "no eligible account", or Anthropic's own) or carries
  `anthropic-ratelimit-unified-status: rejected`. Any other answer goes to the
  client as it always did.
- Only after every reachable local server answered exhausted does the request go
  to `<origin>/claude/v1/...`. The router removes the client's `Authorization`,
  `x-api-key`, cookies and forwarding headers, and sends the `andy_lend_` token as
  `Authorization: Bearer` with the two Cloudflare Access headers. Your own OAuth
  tokens and the proxy's client key never reach the edge. The body, the model,
  `anthropic-beta`, `x-claude-code-session-id` and streaming pass through
  unchanged, and the SSE response is relayed frame by frame.
- Every request tries local first, so the first account to recover takes the
  next request back.
- The edge's answers:
  - 2xx: served by the pool.
  - 429 "Andy's Claude pool is fully parked": the router does not call the edge
    again until its `retry-after` passes (60 seconds without one). The client gets
    the local 429.
  - 401 or 403 (token revoked or expired, or Access refused the bot key): the
    router does not call the edge for 10 minutes, or until the credentials change,
    and logs an error. The client gets the local 429.
  - 404, 405, redirects, 5xx or a connection failure: the client gets the local 429.
  - Other 4xx, such as a 400 for a malformed request: passed to the client.
- At most `max_requests_per_minute` lent requests (default 500) go out in any
  rolling minute, under the edge's limit of 600 per borrower. Past that, the
  client gets the local 429.

## Seeing which tier serves

- Log lines from `sap_router::lend`: `local accounts exhausted` for each local
  429, `Claude now served by Andy's pool` (warn) on the switch, `served by Andy's
  pool` for each lent request, `Claude back on local accounts` (warn) on return,
  and a line for every hold (parked, refused, budget spent).
- `curl -s http://127.0.0.1:8317/sap/router/tier` prints one line, for a status bar:
  `claude: local`, or `claude: andy-lend since 21:30:18 UTC (local accounts exhausted)`,
  plus any hold. It reports the tier that served the last Claude request.
- `GET /sap/router/status` has a `claude` object with `serving`, `since`, and
  `andy_lend` details: whether credentials loaded (never their values), parked and
  refused seconds, requests in the last minute, the limit, and requests served.
- With `notify: true` (the default), a desktop notification appears when Claude
  moves to the pool and when it comes back (`notify-send` on Linux, `osascript` on
  macOS). Failures to notify are ignored.

## Credentials

The block `factoryctl claude-lend issue <email>` prints is stored as is:

```sh
export ANTHROPIC_BASE_URL='https://<factory edge origin>/claude'
export ANTHROPIC_AUTH_TOKEN='andy_lend_…'
export ANTHROPIC_CUSTOM_HEADERS=$'CF-Access-Client-Id: …\nCF-Access-Client-Secret: …'
```

Do not paste it into a shell profile or Claude Code's `settings.json`: the router
supplies it only after your own accounts are spent. It is never committed or
logged. The router re-reads it every minute, so a new block applies without a
restart, and a missing file (an unmounted volume) only leaves the tier unavailable
until it appears. `sap-router lend-check` parses the configured block and prints
only the edge URL.

The token expires 90 days after issue, like the shared bot key. When the operator
re-issues or rotates, replace the stored block the same way.

## Enabling on Scythe-Desktop

Speechify data stays on the encrypted volume (`/home/dark/Speechify`, LUKS).

1. Deploy a router that includes this change (`packaging/sub-api-proxy/update-remote.sh`
   from the Mac once it is on `main`). The older router refuses an `andy_lend` key.
2. Save the block with mode 600. Paste it, then press Ctrl-D:

   ```sh
   install -d -m 700 /home/dark/Speechify/.config/andy-lend
   (umask 077; cat > /home/dark/Speechify/.config/andy-lend/credentials)
   ```

3. Add to `~/.config/sub-api-proxy/router.yaml`:

   ```yaml
   andy_lend:
     enabled: true
     credentials_file: /home/dark/Speechify/.config/andy-lend/credentials
   ```

4. Check and restart:

   ```sh
   ~/.local/bin/sap-router lend-check
   systemctl --user restart sap-router
   curl -s http://127.0.0.1:8317/sap/router/tier
   ```

## Enabling on macOS

1. Update the router (`packaging/sub-api-proxy/update-local.sh --role router`).
2. Copy the block to the clipboard, then store it in the login Keychain. The block
   goes over stdin to `security -i`, never onto a command line:

   ```sh
   pbpaste | ~/.local/bin/sap-router lend-import-keychain && pbcopy < /dev/null
   ```

3. Add to `~/.config/sub-api-proxy/router.yaml`:

   ```yaml
   andy_lend:
     enabled: true
     credentials_keychain: io.sub-api-proxy.andy-lend
   ```

4. Check and restart:

   ```sh
   ~/.local/bin/sap-router lend-check
   launchctl kickstart -k gui/$(id -u)/io.sub-api-proxy.router
   curl -s http://127.0.0.1:8317/sap/router/tier
   ```

## Proving it once

The factory's runbook asks a new holder to prove the path before relying on it.
With the tier enabled and your accounts still available, nothing is lent. To prove
the edge directly without spending your own accounts, run one request with the
block in a throwaway shell, as the runbook describes:

```sh
( . /home/dark/Speechify/.config/andy-lend/credentials; claude -p "Reply with pong" )
```

## Settings

```yaml
andy_lend:
  enabled: false                # default; true turns the tier on
  credentials_file: /path       # the block, mode 600; or, on macOS only:
  credentials_keychain: io.sub-api-proxy.andy-lend
  max_requests_per_minute: 500  # 1 to 600
  notify: true                  # desktop notification on switch and return
```

Exactly one of `credentials_file` and `credentials_keychain` is required when
enabled. A relative `credentials_file` is resolved against `router.yaml`'s directory.

## Turning it off

Set `enabled: false` (or remove the block) and restart the router. To revoke, the
operator runs `factoryctl claude-lend revoke <email>`; then delete the file or run
`security delete-generic-password -s io.sub-api-proxy.andy-lend -a andy-lend`.
