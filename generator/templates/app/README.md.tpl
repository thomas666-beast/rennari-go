# __NAME__

A Rennari app project.

## Run

```sh
go mod tidy
go run ./server
```

In another terminal:

```sh
go run ./client
```

`go mod tidy` downloads the dependencies the first time.

## Configuration

`__SERVER_CONFIG__` and `__CLIENT_CONFIG__` are private YAML files that already hold the same generated `TOKEN_APP`. They are readable by you only and listed in `.gitignore`. Never commit them, put the token in a URL, an environment variable or a command-line argument.

- **Browsers:** Set `SERIALIZER: json` in both files, add your site to `ALLOWED_ORIGINS`, and let browsers send the token in a first `auth` frame instead of a header. Serve the page and the socket over TLS.
- **Recovery:** Set `RECOVERY: true` on the server to let a reconnecting client receive the frames it missed.

## Layout

- `server/main.go`: starts the server
- `server/events/`: one file per server event, registered in `register.go`
- `client/main.go` and `client/events.go`: the client and its handlers
- `internal/config/config.go`: loads the YAML files
