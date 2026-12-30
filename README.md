# signal-bridge

A service that links Signal accounts by QR code, as an additional device, and
lets another program read and send their messages over HTTP.

This is an unofficial project. It is not affiliated with, endorsed by or
supported by Signal Messenger or the Signal Technology Foundation.

It is in early development: so far it creates its database, keeps linked accounts
connected and answers `GET /live`.

## Build

The image builds everything, including
[libsignal](https://github.com/signalapp/libsignal):

    docker build -t signal-bridge .

## Run

Postgres 16. All tables live in the schema `signal_bridge`, and the database
role needs rights on that schema only, provided the schema already exists.

    docker run --rm -e DATABASE_URL=postgres://... signal-bridge signal-bridge-migrate
    docker run --env-file bridge.env --stop-timeout 70 -p 8096:8096 signal-bridge

| Variable | |
|---|---|
| `DATABASE_URL` | the database, `postgres://...` |
| `BRIDGE_TOKEN` | the bearer token callers of the bridge must send |
| `EVENTS_URL` | where events are posted |
| `EVENTS_SECRET` | sent with every event in the header `X-Bridge-Secret` |
| `CONTROL_URL` | asked with `GET {CONTROL_URL}/accounts/{id}` whether an account still exists; the answer is `{"exists":true}` or `{"exists":false}` |
| `CONTROL_TOKEN` | the bearer token for `CONTROL_URL` |
| `LISTEN` | the listen address, default `:8096` |
| `DEVICE_NAME` | the name in the phone's list of linked devices, default `signal-bridge` |

All but the last two are required.

Give the process 70 seconds to stop after `SIGTERM` (`--stop-timeout`,
`stop_grace_period`, `terminationGracePeriodSeconds`): up to 65 to finish what it
does for the accounts and end the connections to Signal in order, 1 for requests
that still run, 1 to give the database's lock free and 2 to close the database.
Usually it takes a few seconds.

Only one process at a time works on a database, because two connections with the
same keys break the encryption of an account for good. A process holds a lock in
the database for that. Another one that is started answers `/live` and waits until
the first has ended, so a deployment may start the new one before it stops the
old.

A process that loses its connection to that lock stops within 37 seconds, and
exits with a status that is not 0: let it be started again. It cannot stop at
once, so whoever gets the lock after a process that has not ended in order (it
was killed, or has lost the lock) first waits 40 seconds. This holds as long as
the old process runs at all: one that is frozen for longer than that, with its
machine, and then goes on, is not covered.

The bridge opens up to 71 connections to Postgres.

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
