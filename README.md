# rennari-go

**Go server and client for the Rennari real-time protocol.** Send named events with JSON-like payloads between servers, Go programs and browsers over a single WebSocket. Includes namespaces, rooms, acknowledgements with retries, session recovery and a project generator. It is wire-compatible with the Perl, Node and Rust implementations.

[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
![Go 1.22+](https://img.shields.io/badge/go-1.22%2B-00ADD8.svg)

## Contents

1. [Overview](#overview)
2. [Install](#install)
3. [Quick start with the generator](#quick-start-with-the-generator)
4. [Server](#server)
5. [Go client](#go-client)
6. [Browsers and JSON](#browsers-and-json)
7. [Authentication](#authentication)
8. [Namespaces and rooms](#namespaces-and-rooms)
9. [Acknowledgements](#acknowledgements)
10. [Session recovery](#session-recovery)
11. [Wire protocol](#wire-protocol)
12. [Reference](#reference)
13. [Security checklist](#security-checklist)
14. [Troubleshooting](#troubleshooting)
15. [Development](#development)

## Overview

Rennari moves **frames** between a server and its clients. A frame has an event name and a payload. The server routes it to the handler registered for that event, optionally replies, and can push events to one client, a room or everybody.

The module has four parts:

| Package | Purpose |
| --- | --- |
| `server` | HTTP handler that upgrades requests to Rennari sockets, plus events, rooms and recovery. |
| `client` | A Go client with acknowledgements, namespaces and session resume. |
| `protocol` | Frame encoding and decoding (MessagePack or JSON) and the validation rules. |
| `generator` and `cmd/rennari` | The `rennari generate` command that creates ready-to-run projects. |

Main behaviors:

- Frames are MessagePack by default, or JSON. A server uses one format for all its connections.
- A frame is limited to 64 KiB by default.
- Every connection must log in before any handler runs. See [Authentication](#authentication).
- Handlers for one connection run one at a time, in the order frames arrive.
- Recovery is optional. When on, a client that drops can resume and receive the frames it missed.

## Install

```sh
go get github.com/thomas666-beast/rennari-go
```

Requires Go 1.22 or newer. Dependencies are `gorilla/websocket` and `vmihailenco/msgpack/v5`. Run `govulncheck ./...` in your project from time to time.

## Quick start with the generator

The fastest way to a working server and client is the generator.

```sh
go install github.com/thomas666-beast/rennari-go/cmd/rennari@latest

rennari generate lite_app my_chat
cd my_chat
go mod tidy
go run ./cmd/server
```

In a second terminal, from the same folder:

```sh
go run ./cmd/client
```

### Generator reference

```sh
rennari generate lite_app [NAME] [--path DIR | --version VERSION]   # alias: lite
rennari generate app      [NAME] [--path DIR | --version VERSION]
rennari --version
rennari help
```

| Kind | What it creates |
| --- | --- |
| `lite_app` (alias `lite`) | One module with readable programs: `cmd/server/main.go`, `cmd/client/main.go`, `internal/config/config.go`, `server.yml` and `client.yml`. Default name `rennari_lite`. |
| `app` | One module split into `server/` and `client/`: `server/main.go`, one file per event in `server/events/`, `client/main.go`, `client/events.go`, `internal/config/config.go`, `server/server.yml` and `client/client.yml`. Default name `rennari_app`. |

Options and rules:

- **`--path DIR`** writes a `replace` directive that points at a local checkout. Use it until you have published a tag, or when you work on the library itself.
- **`--version vX.Y.Z`** pins a released version. With neither option, `go mod tidy` picks the latest tag.
- **Names** start with a lowercase letter and use lowercase letters, digits, `-` and `_`. Names such as `server`, `client`, `config` and `rennari` are reserved.
- **Existing folders** are never overwritten. If a step fails, everything the generator wrote is removed.
- **Tokens:** the generator creates a random 48-character `TOKEN_APP` and writes the same value into both YAML files, so you do not copy anything. The files are readable by you only (mode 0600) and listed in `.gitignore`. A token is never accepted on the command line.

If you build the generator from a checkout, build it once and run it from anywhere:

```sh
go build -o rennari ./cmd/rennari
./rennari generate lite_app my_chat --path .
```

### Generated configuration

`server.yml`:

| Key | Meaning |
| --- | --- |
| `LISTEN` | Address to listen on, default `127.0.0.1:8080`. |
| `TOKEN_APP` | The shared app token. |
| `ALLOWED_ORIGINS` | Browser origins that may connect. Leave empty only when no browser connects. |
| `RECOVERY` | `true` to keep sessions for reconnecting clients. |
| `SERIALIZER` | `msgpack` (default) or `json`. **Browsers need `json`.** |

`client.yml` holds `URL`, `TOKEN_APP` and `SERIALIZER`. The serializer must match the server. The loader refuses a file that other users can read, rejects unknown keys and rejects a missing or malformed token.

## Server

```go
package main

import (
    "log"
    "net/http"

    "github.com/thomas666-beast/rennari-go/server"
)

func main() {
    // Load the token from a private config file. Never put it in the URL,
    // an environment variable or a command-line argument.
    token := loadTokenFromPrivateConfig()

    srv := server.New(server.Options{
        AppToken:       token,
        AllowedOrigins: []string{"https://app.example.com"},
        Recovery:       true,
    })

    srv.On("ping", func(ctx *server.Context, payload interface{}) interface{} {
        return map[string]interface{}{"pong": payload}
    })

    srv.On("chat", func(ctx *server.Context, payload interface{}) interface{} {
        ctx.Broadcast("chat", payload)
        return nil
    })

    mux := http.NewServeMux()
    mux.HandleFunc("/ws", srv.Serve)
    log.Fatal(http.ListenAndServe("127.0.0.1:8080", mux))
}
```

`srv.Serve` is a normal `http.HandlerFunc`, so you can mount it on any path, behind your own middleware or in an existing router.

### Handlers

A handler has the signature `func(ctx *server.Context, payload interface{}) interface{}`.

- **Return a value** to send a `reply` frame back to the sender. Return `nil` to send nothing.
- **Acknowledgement:** when the client asked for one, the server sends it after the handler returns.
- **Panics** are recovered. The connection is closed with code 4004 and the `OnError` callback runs.
- **Unknown events** close the connection with 4003, unless `Mock` is on.
- **Payload types:** the payload is the decoded value. Objects arrive as `map[string]interface{}`. MessagePack integers arrive as sized types such as `int8`, and JSON numbers as `float64`. Use `protocol.ToInt64` to read an integer safely.

### Callbacks

```go
srv.OnConnect(func(ctx *server.Context, identity interface{}) { /* a client logged in */ })
srv.OnDisconnect(func(ctx *server.Context, identity interface{}) { /* the socket closed */ })
srv.OnError(func(ctx *server.Context, kind, detail string) { /* bad_frame, unknown_event, ... */ })
```

Callbacks run outside the server's locks, and panics inside them are recovered. With recovery on, `OnDisconnect` fires when the socket closes, even though the session lives on for the recovery window.

### Context

Every handler receives a `*server.Context` for the connection and namespace that triggered it.

| Method | Purpose |
| --- | --- |
| `ID()` | The numeric connection id. |
| `Nsp()` or `ctx.Namespace` | The namespace of this event. |
| `Identity()` | The identity your auth callback returned. |
| `Join(room)`, `Leave(room)` | Enter or leave a room in this namespace. |
| `Rooms()`, `MembersOf(room)` | List this connection's rooms, or the member ids of a room. |
| `SendToSelf(event, payload)` | Send to the current connection. |
| `SendTo(id, event, payload)` | Send to another connection. |
| `Broadcast(event, payload)` | Send to every member of the namespace. Returns the number of sends. |
| `BroadcastToRoom(room, event, payload)` | Send to one room. |
| `Close(code)` | Close the connection with a WebSocket close code. |

### Server options

| Option | Default | Meaning |
| --- | --- | --- |
| `AppToken` | none | Required unless `Mock` is set. 32 to 256 characters from `A-Za-z0-9._~-`. `New` panics without it. |
| `AllowedOrigins` | empty | Allowed browser origins. A request from another origin gets HTTP 403. |
| `AuthTimeout` | 5 s | How long a browser has to send its first `auth` frame. |
| `AuthCb` | none | Optional user-level check. See [Authentication](#authentication). |
| `Serializer` | `msgpack` | `msgpack` or `json`. |
| `MaxBytes` | 65536 | Largest accepted frame. Larger messages close the connection. |
| `Recovery` | false | Keep sessions for resuming clients. |
| `RecoveryWindow` | 120 s | How long a dropped session is kept. |
| `RecoveryBufferLimit` | 1000 | Frames buffered for an offline client. Overflow discards the session. |
| `PingInterval` | 30 s | Keepalive. A connection that stays silent for 2.5 intervals is closed. |
| `Mock` | false | Skips authentication and ignores unknown events. For local development only. |
| `Logger` | std logger | Where warnings go. |

`srv.Close()` closes every connection with code 1001 and discards all sessions. A client that cannot keep up (its outbox of 256 frames is full) is closed with 1013 so that it cannot stall broadcasts.

## Go client

```go
package main

import (
    "context"
    "fmt"
    "log"

    "github.com/thomas666-beast/rennari-go/client"
)

func main() {
    token := loadTokenFromPrivateConfig()

    c := client.New("ws://127.0.0.1:8080/ws", client.Options{AppToken: token})

    c.On("chat", func(payload interface{}) { fmt.Println("chat:", payload) })
    c.On("reply", func(payload interface{}) { fmt.Println("reply:", payload) })

    if err := c.Connect(context.Background()); err != nil {
        log.Fatal(err)
    }
    defer c.Disconnect()

    _ = c.Emit("chat", map[string]interface{}{"text": "hello"})

    ack, err := c.EmitWithAck("ping", map[string]interface{}{"n": 1})
    fmt.Println(ack, err)

    // Wait returns nil after a normal close, and the close error otherwise.
    if err := c.Wait(); err != nil {
        log.Fatal(err)
    }
}
```

### Client API

| Call | Purpose |
| --- | --- |
| `client.New(url, opts)` | Create a client. |
| `c.On(event, handler)` | Handle an event in the default namespace. |
| `c.Of("/chat")` | Get a namespace handle with its own `On`, `Emit` and `EmitWithAck`. |
| `c.Connect(ctx)` | Dial and log in. Resumes the previous session when the client holds one. |
| `c.Emit(event, payload)` | Send without waiting. |
| `c.EmitWithAck(event, payload)` | Send and wait for the acknowledgement. `EmitWithAckContext` takes a context. |
| `c.Wait()` | Block until the connection ends. Returns the close error, for example code 4001. |
| `c.Disconnect()` | Close normally and wait for the reader to stop. |
| `c.SessionID()`, `c.LastOffset()` | The recovery session id and the highest frame offset seen. |

### Client options

| Option | Default | Meaning |
| --- | --- | --- |
| `Serializer` | `msgpack` | Must match the server. |
| `AppToken` | none | Sent as the `X-Rennari-App-Token` header. |
| `Token` | none | The user token, sent as `Authorization: Bearer <token>`. |
| `Header` | none | Extra handshake headers. |
| `AckTimeout` | 5 s | Wait per attempt for an acknowledgement. |
| `Retries` | 3 | Extra attempts after the first send. Use a negative value for none. |
| `MaxBytes` | 65536 | Largest accepted frame. |
| `Dialer` | default dialer | A custom `*websocket.Dialer`, for example with a TLS config or proxy. |

### What the Go client does not do yet

- **No automatic reconnect.** After `Wait` returns, call `Connect` again. The client then resumes its session automatically.
- **No offline outbox.** `Emit` returns `ErrNotConnected` while disconnected.
- Handlers run on the reader goroutine, so a slow handler delays later frames. A panicking handler is recovered.

## Browsers and JSON

**A browser client must use the JSON serializer.** Set `Serializer: "json"` on the server (or `SERIALIZER: json` in `server.yml`). A server uses one serializer for all of its connections, so a server that serves browsers speaks JSON to every client, and its Go clients must set `Serializer: "json"` as well.

Browsers differ from other clients in four ways:

1. **No custom headers.** A browser cannot set `X-Rennari-App-Token`. It sends the token in a first `auth` frame instead.
2. **Frames are JSON.** Each frame is a JSON object. The server accepts it as a text or a binary message.
3. **The server sends binary messages.** Set `ws.binaryType = "arraybuffer"` and decode each message as UTF-8 JSON.
4. **Origin checks apply.** Set `AllowedOrigins` to your site.

```go
srv := server.New(server.Options{
    AppToken:       token,
    AllowedOrigins: []string{"https://app.example.com"},
    Serializer:     "json",
    AuthCb: func(info *server.AuthInfo) (interface{}, error) {
        user, err := verifySessionToken(info.Token) // your own check
        if err != nil {
            return nil, err // rejects the connection with 4001
        }
        return map[string]interface{}{"id": user.ID}, nil
    },
})
```

### Browser example

```js
const ws = new WebSocket("wss://app.example.com/ws");
ws.binaryType = "arraybuffer";

const decoder = new TextDecoder();
let nextId = 0;

function send(event, data, extra = {}) {
  ws.send(JSON.stringify({ e: event, d: data, ...extra }));
}

ws.onopen = () => {
  // The first message must be the auth frame.
  send("auth", { app_token: APP_TOKEN, token: userToken });
  send("chat", { text: "hello" });
  send("ping", { n: 1 }, { id: ++nextId });          // asks for an acknowledgement
};

ws.onmessage = (message) => {
  const frame = JSON.parse(decoder.decode(message.data));
  switch (frame.e) {
    case "rennari_ack": console.log("acknowledged", frame.d.id); break;
    case "reply":       console.log("reply", frame.d); break;
    case "chat":        console.log("chat", frame.d); break;
  }
};

ws.onclose = (event) => {
  if (event.code === 4001) console.error("login failed");
};
```

Notes for browser code:

- **The app token is visible to anyone who loads your page.** It keeps strangers' scripts and other sites out, together with `AllowedOrigins`, but it cannot identify a user. Put real user authentication in `AuthCb`, using the `token` field, and keep that token short-lived.
- **Serve over TLS.** Use `wss://`, with a proxy that terminates TLS in front of the server.
- **Never put a token in the URL.** URLs end up in logs and browser history.
- **Namespaces and rooms:** send `{"e":"rennari_nsp","d":{"name":"/chat"}}` and wait for `rennari_nsp_ok`, then add `"n":"/chat"` to frames for that namespace.
- **Recovery:** keep `d.id` from the `rennari_session` frame and the highest `o` you have seen. After reconnecting and sending the `auth` frame, send `{"e":"rennari_resume","d":{"session_id":"...","offset":N}}`.
- **Numbers:** JSON numbers decode as `float64` in Go handlers. Ids and offsets may also be decimal strings such as `"7"`.

## Authentication

Every connection passes two layers, in this order, before any handler can run.

### Layer 1: the app token (required)

A shared secret of 32 to 256 characters from `A-Za-z0-9._~-`. It is compared in constant time. `server.New` panics if it is missing or malformed, unless `Mock` is on, so a misconfigured server never starts.

| Client | How it sends the app token |
| --- | --- |
| Go, Rust, Node.js, Perl | The `X-Rennari-App-Token` header during the handshake. It is the raw token, not a Bearer token. |
| Browser | A first message: the frame `{"e":"auth","d":{"app_token":"...","token":"..."}}`. |

If the first frame does not arrive within `AuthTimeout`, or it is not an `auth` frame, or the token is wrong, the server closes the socket with code **4001**. Nothing else runs first.

### Layer 2: your callback (optional)

`Options.AuthCb` runs after the app token is accepted:

```go
AuthCb: func(info *server.AuthInfo) (interface{}, error) {
    // info.Request  the HTTP upgrade request (path, query, headers)
    // info.Token    the bearer token, from "Authorization: Bearer" or the auth frame's "token"
    // info.Auth     the other fields of the auth frame (app_token removed)
    return map[string]interface{}{"id": "user-42"}, nil
},
```

- Return an **identity**. It is available later as `ctx.Identity()`.
- Return `nil` or an error to reject the connection with 4001.
- A panic inside the callback rejects the connection.
- Without a callback, every connection gets an empty identity.

**Recovery and identity:** a session can only be resumed by a connection whose identity equals the session's identity. When you turn recovery on, return a stable, unique identity (such as the user id) from `AuthCb`. With the default empty identity, any client that knows a session id could resume it.

### Origin check

With `AllowedOrigins` set, a request that carries a different `Origin` header gets HTTP 403 before the upgrade. Requests without an `Origin` header, such as Go clients, are not affected. If you leave `AllowedOrigins` empty, the server logs a warning and does not check origins.

## Namespaces and rooms

A **namespace** is a separate event space inside one socket, named like a path (`/chat`). The default namespace is `/`.

```go
srv.Namespace("/chat").On("say", func(ctx *server.Context, payload interface{}) interface{} {
    ctx.Join("lobby")
    ctx.BroadcastToRoom("lobby", "say", payload)
    return nil
})
```

On the client:

```go
chat := c.Of("/chat")
chat.On("say", func(payload interface{}) { fmt.Println(payload) })
_ = chat.Emit("say", map[string]interface{}{"text": "hi"})
```

- A client joins a namespace with the `rennari_nsp` event. `c.Of` does this for you, also after `Connect`.
- Sending an event to a namespace the connection has not joined closes it with 4005. So does joining a namespace that does not exist.
- A **room** is a named group inside a namespace. `Join` and `Leave` change the membership of the current connection. Rooms disappear when empty.
- Names are validated: namespaces look like `/chat` (up to 64 characters from `A-Za-z0-9_.:/-`). Event names use 1 to 64 characters from `A-Za-z0-9_.:-`.

## Acknowledgements

`EmitWithAck` sends the event with a numeric id and waits for a `rennari_ack` frame with that id:

```go
ack, err := c.EmitWithAck("ping", map[string]interface{}{"n": 1})
```

- The server sends the acknowledgement after the handler finishes. If the handler returned a value, the `reply` frame arrives first.
- If no acknowledgement arrives within `AckTimeout`, the client sends the same frame again with the **same id**, up to `Retries` times. After that it returns an error.
- If the connection drops, waiting calls fail immediately.
- Use `EmitWithAckContext` to cancel with a context.
- Delivery is at least once with retries, so make handlers safe to run twice for the same id.

## Session recovery

With `Recovery: true`:

1. The server sends a `rennari_session` frame with a session id when a client connects.
2. Every event frame the server sends carries a growing **offset** (`o`).
3. When the socket drops, the session stays for `RecoveryWindow`. The connection keeps its namespaces and rooms, and everything sent to it is buffered, up to `RecoveryBufferLimit` frames.
4. A new connection logs in again and sends `rennari_resume` with the session id and the last offset it saw. The Go client does this on its own when you call `Connect` again.
5. The server checks that the identity matches, replays every buffered frame with a higher offset, then sends `rennari_resumed`.
6. If the session is unknown, expired or discarded, the server answers `rennari_resume_failed`. The client forgets the session and carries on as a new one.

If the buffer overflows, the session is discarded and the client has to start over. Recovery state lives in memory in one process, so it does not survive a server restart and does not work across several server instances without sticky routing.

## Wire protocol

A frame is a map with these keys:

| Key | Meaning |
| --- | --- |
| `e` | Event name. Required. |
| `d` | Payload. Required, but may be `null`. |
| `id` | Acknowledgement id. Optional, a non-negative integer. |
| `o` | Offset, set by the server when recovery is on. Optional, a non-negative integer. |
| `n` | Namespace. Omitted for `/`. |

```json
{"e":"chat","d":{"text":"hello"},"n":"/chat","id":7}
```

Rules:

- A frame larger than `MaxBytes` (64 KiB by default) is rejected.
- A frame that is not a map, lacks `e` or `d`, or has an invalid event name, id, offset or namespace closes the connection with 4002.
- Ids and offsets may be integers or decimal strings (`"7"`, `"0007"`).
- MessagePack and JSON carry the same structure. The server never mixes them on one connection.

Control events used by the protocol:

| Event | Direction | Meaning |
| --- | --- | --- |
| `auth` | client to server | First message of a browser: `app_token`, optional `token` and other fields. |
| `rennari_session` | server to client | The session id, when recovery is on. |
| `rennari_nsp` | client to server | Join a namespace: `{"name":"/chat"}`. |
| `rennari_nsp_ok` | server to client | The join succeeded. |
| `rennari_resume` | client to server | `{"session_id":"...","offset":N}`. |
| `rennari_resumed` | server to client | Resume succeeded. Buffered frames came before it. |
| `rennari_resume_failed` | server to client | The session cannot be resumed. |
| `rennari_ack` | server to client | `{"id":N}`, the acknowledgement. |
| `reply` | server to client | The value a handler returned. |

## Reference

### Close codes

| Code | Meaning |
| --- | --- |
| 1001 | Server shutting down. |
| 1009 | A message was larger than `MaxBytes`. |
| 1013 | Client too slow: its outbox was full. |
| 4001 | Authentication failed: wrong or missing token, timeout, or the callback rejected it. |
| 4002 | Bad frame. |
| 4003 | Unknown event. |
| 4004 | A handler panicked. |
| 4005 | Unknown or unjoined namespace. |
| 4006 | Recovery is disabled but the client tried to resume. |

In Go, read the code from the error returned by `Wait`: `websocket.IsCloseError(err, server.CloseAuthFailed)`.

### Packages

- `protocol.Encode`, `protocol.Decode` and `protocol.ToInt64` are public. Use them to write tools, tests or other clients.
- `server.ValidTokenFormat` and `server.TokensMatch` check app tokens.

## Security checklist

- Use a random token of at least 32 characters. The generator makes one for you.
- Keep the token in a private file (mode 0600). Do not commit it. Never put it in a URL, an environment variable or a command-line argument.
- Run behind TLS (`wss://`).
- Set `AllowedOrigins` for browser deployments.
- Put real user authentication in `AuthCb`, and return a stable identity if recovery is on.
- Never enable `Mock` in production.
- Keep `MaxBytes` as low as your payloads allow.
- Rotate the token by changing it in the server and client files and restarting both.

## Troubleshooting

| Symptom | Likely cause |
| --- | --- |
| `server.New` panics about `AppToken` | The token is missing, shorter than 32 characters, or has characters outside `A-Za-z0-9._~-`. |
| Connection opens, then closes with 4001 | Wrong token, no `auth` frame within 5 seconds, or `AuthCb` returned nil or an error. |
| Handshake fails with HTTP 403 | The browser's `Origin` is not in `AllowedOrigins`. |
| Browser sees unreadable binary data | Set `ws.binaryType = "arraybuffer"` and decode with `TextDecoder`. |
| Close code 4002 from a browser | The server is on MessagePack. Set the serializer to `json` on the server and the Go clients. |
| Close code 4003 | The event has no handler. Check the name and the namespace. |
| Close code 4005 | The namespace was not joined first, or it is not registered on the server. |
| `EmitWithAck` returns an ack timeout | The server did not answer in time, or the event name is wrong. Raise `AckTimeout` or `Retries`. |
| Resume returns `rennari_resume_failed` | The session expired, was discarded by an overflow, or the identity differs. |
| Client config refused: "must be private" | Run `chmod 600` on the YAML file. |

## Development

```sh
gofmt -l .
go vet ./...
go test -race ./...
govulncheck ./...
```

The tests start real servers with `httptest`, so they need no network. To try the generator from a checkout, run `go run ./cmd/rennari generate lite_app demo --path .` and delete the `demo` folder afterwards.

## License

MIT. See [LICENSE](LICENSE).
