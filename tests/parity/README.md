# dxLink Parity Suite

Scripted WebSocket sessions run against `@dxfeed/dxlink-api` 0.10.0 to record normalized golden traces (`golden/<name>.json`). A Rust runner replays the same `scenarios/<name>.json` files against this crate and compares traces.

## Running

From `tests/parity/` (requires Node 24+):

```bash
npm ci
npm run record            # regenerate golden/*.json from @dxfeed/dxlink-api
npm run check             # run all scenarios in parallel and diff against golden/
node runner.mjs --check connect-with-token  # run one scenario
```

### Rust runner

From the repository root (no Node required):

```bash
cargo test --all-features --test parity
DXLINK_PARITY_SCENARIO=connect-with-token cargo test --all-features --test parity
```

The Rust integration test replays every `scenarios/<name>.json` over a local WebSocket against this crate and compares the normalized trace against `golden/<name>.json` (or `differences.client` / `differences.frames` where declared).

## Scenario format

Each `scenarios/<name>.json` file is pure data:

- `name`: must match filename stem
- `description`: short summary
- `config`: optional `DXLinkWebSocketClient` config (durations in seconds)
- `keepalive`: optional boolean; when `true`, `KEEPALIVE` frames are included in `trace.frames`
- `refuseConnections`: optional integer; number of initial WebSocket upgrade attempts to drop before accepting
- `steps`: ordered list of steps (5 s timeout per step):
  - `{ "client": { "op": "...", ... } }` — invoke a client/service operation (`setAuthToken`, `connect`, `reconnect`, `disconnect`, `state`, `openChannel`, `channelSend`, `channelError`, `channelClose`, `openFeed`, `feedConfigure`, `feedAdd`, `feedRemove`, `feedClear`, `feedClose`, `feedSubscriptions`, `openDom`, `domConfigure`, `domClose`, `openChart`, `chartSetup`, `chartSubscribe`, `chartUpdateParameters`, `chartRemoveIndicators`, `chartClose`, `rpcCall`, `rpcInput`, `rpcInputEnd`, `rpcInputError`, `rpcCancel`, `protobufCall`)
  - `{ "expect": { ... } }` — partial match on the next unconsumed client frame (`KEEPALIVE` skipped unless expected)
  - `{ "send": { ... } }` / `{ "sendRaw": "..." }` — server sends JSON frame or raw text
  - `{ "close": { "code": 1000, "reason": "" } }` / `{ "terminate": true }` — close or abruptly drop the socket
  - `{ "expectConnection": true }` / `{ "expectClosed": true }` — wait for next connection or socket close
  - `{ "settle": ms }` / `{ "idle": ms }` — wait or assert no frame arrives
- `differences`: optional `{ "reason": "...", "client": [...] }` (or `"frames"`) documenting deliberate differences from `docs/official-parity.md` expected from the Rust crate.

## Protobuf scenarios

`protobuf-*.json` scenarios exercise the protobuf RPC binding against the shared `FileDescriptorSet` JSON in `protobuf/descriptors.json` (`parity.v1.EchoService`, `parity.v1.MixedService`, and `parity.v1.Extra` for `options.registry`).

- `protobufCall` accepts `ref`, `service`, `method`, `style` (`unary` | `serverStream` | `bidi`), `request` (protobuf JSON), optional `retry`, and optional `options` (`ignoreUnknown`, `registry`, `keepUnresolvedAny`, `skipUnsupportedMethods`). Bidirectional calls reuse `rpcInput`, `rpcInputEnd`, and `rpcCancel` on the same `ref`.
- Emits `protobufItem` (decoded message serialized back to protobuf JSON with default values), `protobufEnd`, `protobufError`, and `protobufSetupError` (structured error kinds without free-text messages).
- In Rust, protobuf scenarios run when the `protobuf` feature is enabled (`cargo test --all-features --test parity`) and are skipped without it (`cargo test --test parity`).

## Adding a scenario

1. Add `scenarios/<name>.json` with `"name": "<name>"`.
2. Run `npm run record` to generate `golden/<name>.json`.
3. Run `npm run check` several times to confirm determinism.
