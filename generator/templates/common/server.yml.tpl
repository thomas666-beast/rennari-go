# Private server configuration. Never commit or share this file.
LISTEN: 127.0.0.1:8080

# Shared app token. The client's TOKEN_APP must be identical.
TOKEN_APP: __TOKEN_APP__

# Browser origins allowed to connect, for example ["https://app.example.com"].
# Leave empty only when no browser connects.
ALLOWED_ORIGINS: []

# Keep sessions so reconnecting clients receive the frames they missed.
RECOVERY: false

# msgpack or json. Browsers must use json.
SERIALIZER: msgpack
