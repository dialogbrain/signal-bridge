# signal-bridge

A service that links Signal accounts by QR code, as an additional device, and
lets another program read and send their messages over HTTP.

This is an unofficial project. It is not affiliated with, endorsed by or
supported by Signal Messenger or the Signal Technology Foundation.

It is in early development: it links accounts, keeps them connected, posts what they
receive, sends messages and files for them, looks people and groups up, and hands over the
message history of the phone.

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
| `DATABASE_MAX_CONNECTIONS` | the most connections the bridge opens to it, 74 by default and at least 24. With fewer, many busy accounts wait longer for each other |
| `BRIDGE_TOKEN` | the bearer token callers of the bridge must send |
| `EVENTS_URL` | where events are posted |
| `EVENTS_SECRET` | sent with every event in the header `X-Bridge-Secret` |
| `CONTROL_URL` | asked with `GET {CONTROL_URL}/accounts/{id}` whether an account still exists; the answer is `{"exists":true}` or `{"exists":false}` |
| `CONTROL_TOKEN` | the bearer token for `CONTROL_URL` |
| `LISTEN` | the listen address, default `:8096` |
| `DEVICE_NAME` | the name in the phone's list of linked devices, default `signal-bridge` |
| `MEDIA_REF_KEY` | encrypts the references of received files: 32 bytes in base64 (`openssl rand -base64 32`). Keep it: with another key all earlier references are bad |
| `MEDIA_SOURCE_HOSTS` | the servers files to be sent may be fetched from, `host` or `host:port`, separated by commas. They are asked over https, but for one written as `http://host`. Without any, no files are sent |
| `MEDIA_SPOOL_DIR` | a directory for files on their way, default the system's one for temporary files |
| `MAX_INBOUND_MEDIA_BYTES`, `MAX_OUTBOUND_MEDIA_BYTES` | the largest file that is received and sent, both 104857600 by default |

Those without a default are required, but for `MEDIA_SOURCE_HOSTS`.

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

The bridge opens up to 74 connections to Postgres, or `DATABASE_MAX_CONNECTIONS`. While a [history](#history) is stored, one
of them has a transaction that is open and idle, for a minute or more. The bridge lifts
`idle_in_transaction_session_timeout` for it, but not the `transaction_timeout` of Postgres
17: leave that off, as it is by default.

Files need room. At most two at a time are uploaded, and each is in memory up to three
times meanwhile: allow 6 times `MAX_OUTBOUND_MEDIA_BYTES`, which is 600 MB by default,
on top of what the bridge needs without files (two of 100 MB took 520 MB when measured).
Received files are never in memory as a whole. The spool holds at most the two files that
are uploaded and four received ones, one of them larger than 25 MB: 400 MB by default.
Its files are freed by the system when the process ends, in whatever way.

The archive of a [history](#history) is in the spool too while it is read, at most two at a time
of up to 1 GB each, so the spool has to be on a disk with room, not a small `tmpfs`. An archive
has the texts but not the files of the phone.

What accounts receive from outside is checked, and has a limit in memory. What the process
dies of all the same, five times in a row while it works on one and the same message, it goes on
without, and tells of it as `undecryptable`. A message that was only near is not blamed. An end in
order counts for nothing.

## Events

Each event is posted to `EVENTS_URL` as JSON, in order for each account, and again
until the answer is a 2xx:

    {"id":17,"account_id":"...","provider":"signal-bridge","event":"message",
     "ts":"2025-01-01T00:00:00.000Z","source":"","data":{...}}

`event` is `message`, `reaction`, `edit`, `delete`, `receipt`, `read_self`,
`group_changed`, `identity_merged`, `history_available` (see [History](#history)),
`logged_out` or `typing`. A typing notice is posted once, has no `id` and may be missed.
What to know about `data`:

- Signal has no message ids: a message is its author and its time in Unix
  milliseconds. `message_ref` is `signal:<author>:<ms>`, and `chat` is
  `signal:u:<author>` or `signal:g:<group id>`. An author is an ACI, or
  `PNI:<uuid>` for somebody known by phone number only.
- A person can appear under both ids. Join them by `author_aci` and `author_pni`, which are
  empty when they are not known, as is `author_number`. Numbers pass to other people, and their
  PNIs with them, so do not join two ACIs by either, and nobody by the number alone. `identity_merged` tells
  of the same sooner, but not reliably.
- `text` is left as Signal has it. Each of the `mentions` has the `aci` of a person
  and its place, `start` and `length`, in UTF-16 code units. The text has the
  character U+FFFC there, for the receiver to replace with a name.
- An attachment can be fetched by its `ref`: see [Files](#files). `"available": false`
  marks one that cannot, and has no `ref`. The same attachment has another `ref` each time
  it is told of.
- An attachment with `"long_text": true` is the whole of a long text, of which
  `text` is only the beginning.
- `kind` of a `message` is `text`, `media`, `sticker`, `contact` (see `contacts`),
  `view_once` (without the file, which only the phone may show), `system` (see
  `system`), `unsupported` or `undecryptable`.
- `unsupported_type` names what a message has in it that is not passed on. A message
  of another kind can have it too: a text with a poll, for one.
- `contacts` has the `name`, `numbers` and `emails` of each contact, as the sender
  wrote them: at most 20 contacts with 20 of each. `"contacts_cut": true` says that
  there were more.
- `"story_reply": true` marks an answer to a story. The story itself is not passed on.
- `chat` is empty in an `undecryptable` message. When not even its sender is known,
  `message_ref` and all the fields of the author are empty too.
- `group_changed` has the new `revision` of a group but not what has changed: ask for
  the group. That includes its expiration timer: the one the bridge has noted can be
  old until the next message in the group.
- After an `undecryptable` message the message itself may still come, with the same
  `message_ref`, because the sender is asked for it again: replace the first with it.
- An event the receiver refuses for good (422) is set aside, and removed after 30 days. When an
  account is gone, the events that still wait for it are set aside for 7 days. The refused ones,
  and what was noted of its chats, are removed at once.
- `"data_incomplete": true` marks an event that could not be stored whole.

## What real phones do

Seen on 2026-12-31 with two phones and signal-cli:

- A reply that carries the chat's timer and its version, as the bridge sends it, leaves
  the other person's setting as it was.
- One message sent twice with one timestamp shows as one bubble. So repeating a request
  with the same `timestamp` is safe.
- Phones name the latest time of an edited message in reactions, quotes and further
  edits, and take ours when we name the latest. So keep every time of a message, and
  look for any of them.
- An event that was refused comes again on the next connection, before the later ones.

## Routes

Every request but `GET /live` needs `Authorization: Bearer <BRIDGE_TOKEN>`. An error is
`{"error":{"code":"...","message":"..."}}`. A field a route does not have is refused. `{id}`
is any id the caller gives the account, percent-encoded like everything in a path.

| Route | Example |
|---|---|
| `GET /live` | `{"ok":true}`, for as long as the process runs |
| `GET /health` | `{"ok":true,"database":true,"process_lock":"held","restored":true,"library_version":"v0.2612.0"}` |
| `GET /metrics` | numbers for Prometheus, see [Metrics](#metrics) |
| `POST /accounts/{id}/pair` | `{"state":"pending","qr":"sgnl://linkdevice?...","expires_at":"2025-01-01T00:00:45Z"}` |
| `GET /accounts/{id}/pair` | `{"state":"paired","aci":"<aci>","number":"+10000000001","history_offered":true}` |
| `DELETE /accounts/{id}/pair` | `{"state":"failed","code":"cancelled"}` |
| `POST /accounts/{id}/confirm` | `{"ok":true}` |
| `POST /accounts/{id}/connect` | `{"ok":true}` |
| `POST /accounts/{id}/disconnect` | `{"ok":true}` |
| `POST /accounts/{id}/logout` | `{"ok":true}` |
| `POST /accounts/{id}/rebind` | `{"to":"<account id>"}` → `{"ok":true}` |
| `POST /accounts/{id}/suspend` | `{"reason":"moves"}`, or no body → `{"ok":true}` |
| `POST /accounts/{id}/resume` | `{"ok":true}` |
| `GET /accounts/{id}/state` | `{"suspended":false,"connected":true,"confirmed":true,"pending_events":0,"parked_events":0,"last_event_at":"2025-01-01T00:00:00Z"}` |
| `GET /accounts/{id}/health` | `{"connected":true,"aci":"<aci>","number":"+10000000001","last_error":{"code":"network","message":"...","at":"2025-01-01T00:00:00Z"},"library_version":"v0.2612.0"}` |
| `GET /accounts/{id}/resolve` | `?number=%2B10000000001` → `{"chat":"signal:u:<aci>"}` |
| `GET /accounts/{id}/contacts/{aci}` | `{"aci":"<aci>","name":"Ada Example","number":""}` |
| `GET /accounts/{id}/groups/{gid}` | `{"id":"<group id>","revision":7,"title":"Friends","members":["<aci>"],"admins":["<aci>"],"expire_timer":0,"admins_only":false,"ended":false}` |
| `POST /accounts/{id}/groups/{gid}/members` | `{"member":"+10000000001"}` or `{"member":"<aci>"}` → `{"result":"added","revision":8}`, see [Members](#members) |
| `POST /accounts/{id}/send` | `{"chat":"signal:u:<aci>","timestamp":1735689600000,"text":"hi"}`, see [Sending](#sending) |
| `POST /accounts/{id}/send-media` | the same and `"files":[{"url":"https://..."}]`, see [Files](#files) |
| `POST /accounts/{id}/edit` | `{"chat","timestamp","target":{"author","timestamp"},"text":"better"}` |
| `POST /accounts/{id}/delete` | `{"chat","timestamp","target"}` |
| `POST /accounts/{id}/react` | `{"chat","timestamp","target","emoji":"👍"}` |
| `POST /accounts/{id}/read` | `{"chat","target"}` |
| `POST /accounts/{id}/typing` | `{"chat","started":true}` |
| `GET /accounts/{id}/sends/{timestamp}` | `?chat=signal:u:<aci>` → what became of it |
| `GET /accounts/{id}/media/{ref}` | the file |
| `GET /accounts/{id}/history/batches` | `{"batches":[...]}`, see [History](#history) |
| `GET /accounts/{id}/history/batches/{batch}/chats` | `{"chats":[...]}` |
| `GET /accounts/{id}/history/batches/{batch}/events` | `?after=0&limit=200` → `{"events":[...],"next_after":101}` |
| `POST /accounts/{id}/history/batches/{batch}/ack` | `{"through":101}` → the batch |

`GET /health` always answers with 200: look at `ok`. `process_lock` is `waiting` while
another process still works on the database, and `lost` when this one is ending. `restored` is
true, and stays so, once the process has found its accounts, delivers their events and has begun
to connect them: until then `ok` is false, for as long as the database fails.

The routes of an account answer 404 `unknown_account` when it has no link, if nothing else is
said below, and 503 `starting`, `stopping` or `storage` when the request is to be repeated
later. 500 `internal` is everything else.

## Accounts

**Linking.** `POST .../pair` answers with the first code, as the text of a QR code to scan with
the phone. Whoever has it can link a device: show it to nobody else. A code lives 45 seconds.
Ask `GET .../pair` every few seconds for the next one and for the end:

| `state` | |
|---|---|
| `pending` | show `qr`. Without a `qr` the next code is on its way |
| `scanned` | the link is being made |
| `paired` | done: the account connects by itself |
| `expired` | nobody has scanned any of 20 codes |
| `failed` | `code` says why: `already_connected` (another account here has this Signal account; `already_connected_extra_device` when the new device could not be removed from the phone's list yet), `other_account` (this account belongs to another Signal account), `suspended`, `cancelled`, `device_limit`, `code_invalid`, `rate_limited`, `missing_capability` or `link_failed` |

- While a pairing runs, another `POST` answers with the same one. To link an account again,
  pair it with the same Signal account: until the scan the old link works on.
- `POST` is refused with 409 `suspended`, and with 503 `cleaning_up` for some minutes after a
  pairing that had to be undone.
- The end is told for 10 minutes. After that, and after a restart of the bridge, `GET` answers
  404 `unknown_pairing`: `health` tells whether there is a link.
- `DELETE` cancels until somebody has scanned, and answers with where the pairing stands then:
  `scanned` and `paired` mean that it was too late, `none` that there was none.

**Confirming.** The events of an account wait until `confirm` has said that the caller keeps
the account. After a scan in place of an old link nothing has to be confirmed again.

**Changes.** Each of these can be repeated when its answer was lost, and goes on when the caller
hangs up. Most take a moment, but those that end a connection can take 25 seconds, `logout` a
minute and `rebind` two and a half: give them time.

- `connect` does not wait for the connection: `state` tells of it. The bridge connects again by
  itself after a loss, and all accounts when it starts. `disconnect` keeps the link, but lasts
  only until the bridge starts again.
- `suspend` stops the account until `resume`, also over a restart, and it can be neither
  connected nor paired: a pairing that is about to make a link then fails. An account without a
  link can be suspended too. It is at rest when its
  `state` says that it is not `connected` and has no `pending_events`. `resume` succeeds also if
  there is nothing to connect.
- `logout` removes the device from the Signal account and deletes the keys. Events that wait are
  still delivered. It succeeds too when the account has no link, so be sure of the id. A pairing
  that nobody has scanned yet is cancelled. While one that was just scanned makes its link the
  answer is 503 `busy`: repeat the `logout`.
- `rebind` moves the link, the events and the history to the account `to`, which is confirmed
  and connected.

| Status and `code` | |
|---|---|
| 409 `suspended`, `logged_out`, `not_ready` | the account is suspended, needs a new pairing, or is not linked yet |
| 409 `pairing` | an account of a `rebind` is being paired |
| 409 `target_has_live_link`, `other_account` | `to` has a link that works, or an old one to another Signal account |
| 502 `not_unlinked` | Signal has not removed the device, so nothing was deleted: repeat the `logout` |
| 503 `not_stopped` | the connection has not ended in 25 seconds: repeat the request. A `suspend` counts all the same |
| 503 `busy` | the link is being made or removed: nothing was done, try again later |
| 400 `bad_account`, `bad_to`, `bad_reason`, `bad_json` | |

**Health.** `last_error` is the last thing that went wrong with the connection, and may be over:
`network`, `logged_out`, `stuck`, `storage`, `protocol` or `history_unreadable`. It is left out
when there is none, and `number` when it is not known.

**Lookups.** They ask Signal, so the account must be connected, and take at most 18 seconds.

- `resolve` finds the chat of a phone number, a plus and digits only.
  - Numbers pass to other people, so the bridge never answers with whom it remembers. The
    `chat` is by ACI, `signal:u:<aci>`, only when Signal has just confirmed that the number is
    theirs. It does that only for somebody whose profile key the account has, which comes with
    their messages, with a group they are in, or from the phone. Of somebody who is only in the
    address book there is usually none. Without a confirmation the `chat` is
    `signal:u:PNI:<uuid>`, and a message to it reaches whoever has the number now.
  - `"not_confirmed":"<aci>"` comes with such a `PNI` chat when Signal was asked about the
    person the number was linked with so far, and has not confirmed them. Keep the message
    out of the chat with that person: the number may belong to somebody else. It can still be
    them, with a new profile key, which their next message brings. Only one person is named,
    even if several were asked about.
  - A `PNI` chat never confirms somebody you remember, with `not_confirmed` or without. The
    field is not there when there was nobody to ask about, and it can be missing when the same
    lookup is repeated, for one because the first answer was lost: the link is removed by then.
  - The account's own number is answered with its own ACI, without asking.
- A contact is what the user calls the person, or what they call themselves. What is not known
  is empty, and somebody who does not exist is no error.
- A group is asked for by its bare id, the `chat` without `signal:g:`. Escape its `/` as `%2F`.

| Status and `code` | |
|---|---|
| 400 `bad_number`, `bad_aci`, `bad_group` | |
| 404 `not_on_signal`, `unknown_group` | |
| 403 `not_in_group` | Signal does not show the group to the account |
| 409 `not_connected`, `suspended`, `logged_out`, `not_ready` | |
| 429 `rate_limited` | with `retry_after` in seconds in the error, and in the header `Retry-After`, when Signal has told |
| 502 `lookup_failed`, 504 `timeout` | Signal has failed, or not answered in time |

## Members

`POST /accounts/{id}/groups/{gid}/members` adds one person to a group. The `gid` is that of
`GET /accounts/{id}/groups/{gid}`, with its `/` as `%2F`. The `member` is an ACI or a phone
number, which is looked up as by `resolve`: whoever has the number now is added, and nobody else.
The answer takes at most 24 seconds.

| `result` | |
|---|---|
| `added` | the person is in the group |
| `invited` | the person has to accept. So it is when Signal cannot add them without being asked: the account does not know their profile key, or knows them by number only. Also when they were invited before, and then nothing is sent |
| `already` | the person was in the group before, and nothing was changed |

- `revision` is that of the group with this member. No event follows for it: Signal does not send
  an account its own changes. Ask for the group to have its members; those who are only invited
  are not among them. When somebody who was invited accepts, that is a `group_changed`.
- A request can be repeated. Nobody is added or invited twice.
- After an error the group is as it was, but for `unknown`: the change was sent to Signal, and its
  answer was lost or takes too long. Repeat the request, and the `result` tells.
- The bridge tells the new member first, then the others and the account's own phone, whether the
  new one was reached or not. `"not_told":true` says that the new member does not know of it yet.
  The bridge tries on for a quarter of an hour with everybody who was not reached, and not any
  more after a restart. Members, the new one too, then learn of it by the next message in the
  group. Who was invited does not: such an invitation has to be made again, by somebody on a phone.

| Status and `code` | |
|---|---|
| 400 `bad_member`, `bad_number`, `bad_group`, `bad_json` | |
| 404 `not_on_signal`, `unknown_group` | |
| 403 `not_in_group` | the account is not a member, or only invited |
| 403 `admins_only` | only admins may add members, and the account is none |
| 409 `group_ended`, `group_full` | |
| 409 `banned` | an admin has banned the person. Lift that on a phone first |
| 502 `refused` | Signal does not take the change, and does not say why |
| 503 `busy` | others have changed the group at the same time, again and again |
| 502 `unknown` | see above |
| 409 `not_connected`, `suspended`, `logged_out`, `not_ready`, 429 `rate_limited`, 502 `lookup_failed`, 504 `timeout` | as for the lookups |

## Metrics

`GET /metrics` answers in the text format of Prometheus, within 5 seconds, and needs the token
too. There is no id, name or number of any account in it.

| Metric | |
|---|---|
| `signal_bridge_accounts{state}` | how many linked accounts are `connected`, `disconnected` (should be connected and are not, or not yet after a start), `off` (by `disconnect`), `suspended`, `logged_out` or `not_ready` (the link is being made or undone) |
| `signal_bridge_outbox_oldest_seconds` | the age of the oldest event that waits to be delivered, 0 if there is none |
| `signal_bridge_outbox_parked` | the events set aside: the receiver refused them for good (removed after 30 days), or their account is gone (after 7 days) |
| `signal_bridge_sends_total{state}` | a counter of what was sent, by what became of it: `sent`, `failed`, `unknown` or `in_progress` |
| `signal_bridge_library_age_days` | the days since the release of the Signal library in use. `+Inf` when that is not known |
| `signal_bridge_database_up` | 1, or 0 when the database has not answered in time |

- Every `state` is always there, with 0 too. Only while `signal_bridge_database_up` is 0 are the
  numbers left out that only the database knows: `suspended`, `logged_out`, `not_ready` and those
  of the outbox.
- The oldest event is one that may be delivered. Left out are the events that wait on purpose:
  those of an account that is not confirmed yet, and of a suspended one that has no link. The
  events of a suspended account with a link are delivered, so they count.
- A message, edit, deletion or reaction counts once its outcome is final. One that is `unknown`
  because of a `timeout` counts when it is settled, or two minutes later. `in_progress` is
  never final and stays 0. A request that is only answered with what is known does not count
  again, but one that sends again after `failed` or `unknown` does. A request that ends with an
  error does not count, nor do `read` and `typing`.
- The counter starts from 0 with the process, as Prometheus expects. What an earlier process was
  sending when it ended counts as `unknown` in the next one.

What is worth an alert, each when it lasts for 10 minutes:

    signal_bridge_library_age_days > 45
    signal_bridge_database_up == 0
    signal_bridge_outbox_oldest_seconds > 600
    sum(signal_bridge_accounts{state="disconnected"})
      / sum(signal_bridge_accounts{state=~"connected|disconnected"}) > 0.2

## Updates of the Signal library

Signal changes its server often, and an old library stops working after some months. The
workflow `library-update` looks for a new release of mautrix-signal every day. The library is
carried in this repository with [changes of our own](third_party/README.md): the workflow puts
the files of the release in its place and makes our changes in them. It raises libsignal to the
version that release is built for, builds and tests the result, and opens one pull request per
release, also when that has failed: then its title says `[failing]`. When one of our changes does
not apply to the release, the pull request is a failing one too, and names it.
Nothing is merged by itself. The repository has to allow GitHub Actions to create pull requests.
GitHub switches the schedule of a public repository off after 60 days without a commit: the
alert on the age of the library covers that too.

By hand, with the Go toolchain:

    go run ./cmd/libupdate check
    go run ./cmd/libupdate raise v0.2612.0

## Sending

An error means that nothing was sent by this request.

| `POST /accounts/{id}/...` | Body |
|---|---|
| `send` | `{"chat","timestamp","text","mentions":[{"aci","start","length"}],"quote":{"author","timestamp","text"},"resend_unknown":false}` |
| `edit` | the same, and `"target":{"author","timestamp"}` |
| `delete` | `{"chat","timestamp","target","resend_unknown"}` |
| `react` | the same, and `"emoji"`, and `"remove":true` to take it back |
| `read` | `{"chat","target"}` |
| `typing` | `{"chat","started":true}` |

- `timestamp` is the time of the message in Unix milliseconds. Choose it once for each
  message and keep it when a request is repeated: it is the identity of the message.
- An `author` is an ACI, the `author_aci` of an event. `target` is the message that is
  edited, deleted, reacted to or read. Only messages of the account itself can be
  edited or deleted.
- An edit replaces the whole text: send its `mentions` and `quote` again too.
- A text can have 65536 bytes, that of a quote too, and an emoji 64.

The answer, always with the status 200, says what became of it:

    {"state":"sent","message_ref":"signal:<aci>:<ms>","timestamp":1735689600000,
     "delivered":2,"missed":1,"error":""}

| `state` | |
|---|---|
| `sent` | at least one person has got it, or there was nobody else to get it |
| `failed` | nobody has got it, for certain: the same request sends it again |
| `in_progress` | the same request is being worked on, or waits behind [files](#files) |
| `unknown` | somebody may have got it: the same request answers this again, and sends only with `"resend_unknown":true` |

`error` is why: `not_connected`, `unregistered`, `not_in_group`, `admins_only`,
`rate_limited` and `challenge_required` (with `retry_after` in seconds, when Signal has
told), `network`, `storage`, `timeout`, `interrupted` or `refused`, and for
[files](#files) also `source_unreachable`, `source_refused`, `too_large` or
`upload_failed`.

`GET /accounts/{id}/sends/{timestamp}?chat=...` answers the same for a message of the
last 8 days; add `&kind=edit`, `delete` or `reaction` for one of these. That is longer
than a `timestamp` may be old (7 days), so no request can be repeated after it is
forgotten. What became of `read` and `typing` is not kept.

The messages of a chat are sent one after another, in the order of the requests, and a
request takes at most a minute, or 4 with [files](#files). One that is `unknown` because
of a `timeout` may still turn out to be `sent` or `failed` in the next two minutes. The
messages after it do not wait for that, so only then can one of them go out before it.
Before a request is repeated with `resend_unknown`, ask
`GET /accounts/{id}/sends/{timestamp}` first.

## Files

`GET /accounts/{id}/media/{ref}` answers with a received file, decrypted. The account need
not be connected, only linked, and a `ref` stays good when the link moves to another
account id. `Content-Type` is the type the sender has given if it is a common one for
pictures, sound, video, PDF or plain text, and `application/octet-stream` otherwise. The
name of the file is in the event. The answer begins when the whole file is there, so it can
take a while; a caller who takes nothing for 60 seconds is cut off.

| Status and `code` | |
|---|---|
| 400 `bad_ref` | not a `ref` of a file of this account |
| 410 `expired` | Signal no longer has the file: it keeps them for some weeks only |
| 413 `too_large` | larger than `MAX_INBOUND_MEDIA_BYTES`, or larger than 25 MB when its sender has said less |
| 422 `damaged` | the file is not the one its sender has described |
| 502 `cdn` | Signal's file server has failed |
| 503 `busy` | four files, or one larger than 25 MB, were on their way for a minute: they count until the answer has ended |

`POST /accounts/{id}/send-media` sends a message with 1 to 10 files. The body is that of
`send`, where `text` may be empty, and

    "files":[{"url":"https://...","filename":"a.jpg","mime":"image/jpeg","voice":false,"width":640,"height":480}]

- The bridge fetches each `url` itself, from one of `MEDIA_SOURCE_HOSTS` only, within 60
  seconds and without following redirects. Another server is refused with 400
  `media_source_not_allowed`, and with 403 when there is none in the list.
- Only `url` is required. An empty `mime` is found out from the content. `width` and
  `height` are for pictures and videos.
- `voice` makes a voice message. Its `mime` must be exactly `audio/aac`: anything else is
  refused with 400 `voice_format`.
- A repeated request may have other addresses for the same files, because they are not
  compared; `text`, `filename`, `mime`, `voice` and the number of files are. Nothing is
  fetched for a request that is answered with what is known.
- The answer is that of `send`, but can take 4 minutes. The messages after it in the chat
  wait and go out in their turn. After 45 seconds their requests are answered with
  `in_progress`, and `GET /accounts/{id}/sends/{timestamp}` tells later what became of them.
  One whose turn has not come after 5 minutes is `failed` because of a `timeout`.

## History

Whoever links an account can choose on the phone to transfer the message history. The phone
then uploads an archive, for which it has an hour from the pairing on, and the bridge makes
events of it. When all are there it posts the event `history_available` with
`{"batch_id","total"}`. If the user has chosen not to transfer it, or Signal has nothing
after the hour, nothing is posted. An archive can have 1 GB as a file, 2 GB decompressed, 4 MB
in one message or contact, and 3 million of these. Half a million messages take about 300 MB
decompressed. A larger one is not tried again. A time in which Signal or the database cannot be reached
costs no history: it is asked for until there is an answer. If the archive as a whole cannot
be read, which is tried 5 times within two hours, is too large, or Signal still refuses after the
hour to give it, the `last_error` of the account is `history_unreadable`, and the account works all
the same. A try the process has died in counts as one. One message or chat that cannot be read is
left out and counted.

Messages are received and sent meanwhile. The bridge also takes from the archive what it does
not know yet of people, of groups and of the timers of the chats.

| `/accounts/{id}/history/batches...` | |
|---|---|
| `GET` | `{"batches":[{"id","status","total","acked","skipped"}]}` |
| `GET /{batch}/chats` | `{"chats":[{"chat","name","kind","count","oldest","newest"}]}`, to choose from before anything is imported |
| `GET /{batch}/events?after=0&limit=200` | `{"events":[{"id","event","ts","source":"history","data"}],"next_after"}` |
| `POST /{batch}/ack` | `{"through":<event id>}`, answers with the batch |

Read a page, store it, acknowledge the last `id` of it, and ask for the next page with
`next_after`, which is `null` on the last one. `limit` is at most 500. Acknowledged events
are deleted, and after the last one so is the archive, so acknowledge only what is stored.
An `ack` can be repeated, and one past the last `id` ends the whole batch. If there are no
events, `{"through":0}` ends it. A page that was not acknowledged can be read again.

`status` is `ready`, `importing` from the first page on, `done` after the last `ack` (then
the events and chats answer with 409 `batch_done`), or `expired` when nobody has asked for
14 days (410 `batch_expired`). A batch goes along when the link moves to another account
id. It is gone, 404 `unknown_batch`, when the account loses its link.

An event is what it would have been when it was new, with these differences:

- `data` has `"history":true` and `author_name`, which is empty when the phone knows none.
- The chat with the newest message comes first with all its events, then the next. Inside a
  chat the oldest come first, in the order of the times in the archive.
- An edited message comes once, with its newest `text`. `timestamp` and `message_ref` have
  its first time, and `edit_timestamps` every time it has ever had.
- The reactions a message has now come right after it, as events of their own.
- `kind` can also be `deleted`: somebody has deleted the message, and nothing else is known
  of it.
- Many older files are no longer on Signal's servers. They have `"available":false` and no
  `ref`: they are on the phone only. A `ref` can turn out to be `expired`.

In `chats`, `kind` is `person`, `group` or `self`, `count` is the number of messages, and
`oldest` and `newest` are times in Unix milliseconds. `skipped` counts what no event was made
of: `no_chat` (Signal's own notes, for one, or a chat the archive does not name),
`no_author`, `no_date`, `system` (changes of a group, calls), `empty`, `reaction` and
`damaged`. Of calls, changes of a group and answers to stories most are left out before
anything is counted. So is one of two messages that somebody has written to different chats in
the same millisecond, as when forwarding to several: the library keeps only the first.

## Test

The build needs `libsignal_ffi.a` (`cargo build -p libsignal-ffi --release` in a
checkout of libsignal, at the version named in the `Dockerfile`) and the tests
need a Postgres server whose role may create databases and roles:

    export LIBRARY_PATH=/directory/of/libsignal_ffi.a
    export TEST_DATABASE_URL=postgres://postgres:...@localhost:5432/postgres?sslmode=disable
    go test ./...

## License

[GNU AGPL, version 3](LICENSE). It is built on
[mautrix-signal](https://github.com/mautrix/signal), of which `third_party` has a
[changed copy](third_party/README.md) under the same license.
