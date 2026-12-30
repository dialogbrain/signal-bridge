# signal-bridge

A service that links Signal accounts by QR code, as an additional device, and
lets another program read and send their messages over HTTP.

This is an unofficial project. It is not affiliated with, endorsed by or
supported by Signal Messenger or the Signal Technology Foundation.

It is in early development: so far it creates its database and answers
`GET /live`.

## Build

The image builds everything, including
[libsignal](https://github.com/signalapp/libsignal):

    docker build -t signal-bridge .

## Run

Postgres 16. All tables live in the schema `signal_bridge`, and the database
role needs rights on that schema only, provided the schema already exists.

    docker run --rm -e DATABASE_URL=postgres://... signal-bridge signal-bridge-migrate
    docker run -e DATABASE_URL=postgres://... -e BRIDGE_TOKEN=... -p 8096:8096 signal-bridge

`LISTEN` changes the listen address (default `:8096`), `DEVICE_NAME` the name in
the phone's list of linked devices (default `signal-bridge`).

## Test

The build needs `libsignal_ffi.a` (`cargo build -p libsignal-ffi --release` in a
checkout of libsignal, at the version named in the `Dockerfile`) and the tests
need a Postgres server whose role may create databases and roles:

    export LIBRARY_PATH=/directory/of/libsignal_ffi.a
    export TEST_DATABASE_URL=postgres://postgres:...@localhost:5432/postgres?sslmode=disable
    go test ./...

## License

[GNU AGPL, version 3](LICENSE). It is built on
[mautrix-signal](https://github.com/mautrix/signal).
