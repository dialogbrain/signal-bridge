-- The bridge's own tables. Run on every migration, so every statement is
-- idempotent. The search_path is the bridge's schema.

-- One Signal account (aci) belongs to one account of the control server.
CREATE TABLE IF NOT EXISTS bindings (
    account_id    TEXT PRIMARY KEY,
    aci           UUID NOT NULL UNIQUE,
    device_id     INT NOT NULL,
    paired_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    ready_at      TIMESTAMPTZ,
    confirmed_at  TIMESTAMPTZ,
    logged_out_at TIMESTAMPTZ,
    -- the account the link was taken from last, '' for none: a move can be repeated
    moved_from    TEXT NOT NULL DEFAULT ''
);

-- Events waiting to be delivered, in id order per account. A delivered row
-- (delivered_at) loses its payload and stays 24 hours for its dedup key. A
-- parked row (parked_at) is not delivered; park_reason is set when all rows of
-- an account were parked at once. Those are removed after 7 days, the others after 30. A stored payload never contains an account
-- id: rows move between accounts, and the id is added from the row when read.
CREATE TABLE IF NOT EXISTS outbox (
    id           BIGSERIAL PRIMARY KEY,
    account_id   TEXT NOT NULL,
    dedup_key    TEXT NOT NULL,
    payload      JSONB,
    attempts     INT NOT NULL DEFAULT 0,
    next_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_error   TEXT,
    parked_at    TIMESTAMPTZ,
    park_reason  TEXT,
    delivered_at TIMESTAMPTZ,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (account_id, dedup_key)
);
CREATE INDEX IF NOT EXISTS outbox_waiting_idx
    ON outbox (account_id, id) WHERE delivered_at IS NULL AND parked_at IS NULL;
CREATE INDEX IF NOT EXISTS outbox_parked_idx
    ON outbox (account_id) WHERE parked_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS outbox_delivered_idx
    ON outbox (delivered_at) WHERE delivered_at IS NOT NULL;

CREATE TABLE IF NOT EXISTS suspended (
    account_id   TEXT PRIMARY KEY,
    reason       TEXT NOT NULL DEFAULT '',
    suspended_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- History received from a phone, pulled in pages. A batch is 'waiting' until the phone
-- has sent its archive, 'building' while events are made of it, then 'ready', 'importing'
-- from the first page on and 'done' after the last. 'expired': nobody has asked for it
-- for 14 days. 'dropped': the account has lost its link, and the rows are to be removed.
--
-- began_at is since when the phone is waited for, by the bridge's clock, and answered says
-- that it has sent an archive, which may not be received yet. tries counts how often it was
-- tried to receive the archive and, later, to build it, the running try included, but for
-- those that say nothing of the archive. trying: a try is running, or the process has died
-- in one. chat_id, message_id
-- and sender_id are the last item of the library's archive that was worked on. total
-- counts the events, acked those that were acknowledged, up to the id ack_through, and
-- skipped the items that were left out, by reason. used_at is when it became ready, or
-- was last asked for.
CREATE TABLE IF NOT EXISTS history_batches (
    batch_id    BIGSERIAL PRIMARY KEY,
    account_id  TEXT NOT NULL,
    status      TEXT NOT NULL,
    began_at    TIMESTAMPTZ,
    answered    BOOLEAN NOT NULL DEFAULT false,
    tries       INT NOT NULL DEFAULT 0,
    trying      BOOLEAN NOT NULL DEFAULT false,
    chat_id     BIGINT,
    message_id  BIGINT,
    sender_id   BIGINT,
    total       BIGINT NOT NULL DEFAULT 0,
    acked       BIGINT NOT NULL DEFAULT 0,
    ack_through BIGINT NOT NULL DEFAULT 0,
    skipped     JSONB NOT NULL DEFAULT '{}',
    used_at     TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS history_batches_account_idx ON history_batches (account_id);

-- A stored payload never contains an account id (see outbox).
CREATE TABLE IF NOT EXISTS history_events (
    id       BIGSERIAL PRIMARY KEY,
    batch_id BIGINT NOT NULL REFERENCES history_batches (batch_id) ON DELETE CASCADE,
    payload  JSONB NOT NULL
);
CREATE INDEX IF NOT EXISTS history_events_batch_idx ON history_events (batch_id, id);

-- The chats of a batch. count, oldest and newest are of its messages, the times in Unix
-- milliseconds.
CREATE TABLE IF NOT EXISTS history_chats (
    batch_id BIGINT NOT NULL REFERENCES history_batches (batch_id) ON DELETE CASCADE,
    chat     TEXT NOT NULL,
    name     TEXT NOT NULL,
    kind     TEXT NOT NULL,
    count    BIGINT NOT NULL,
    oldest   BIGINT NOT NULL,
    newest   BIGINT NOT NULL,
    PRIMARY KEY (batch_id, chat)
);

-- What became of each message, edit, deletion and reaction we sent (kind), for 8
-- days. ts is its time in Unix milliseconds, content a hash of what was asked for
-- and attempt the last try to send it. state is in_progress, sent, failed (nobody
-- has got it, for certain) or unknown.
CREATE TABLE IF NOT EXISTS sends (
    account_id  TEXT NOT NULL,
    chat        TEXT NOT NULL,
    kind        TEXT NOT NULL,
    ts          BIGINT NOT NULL,
    content     TEXT NOT NULL,
    attempt     UUID NOT NULL,
    state       TEXT NOT NULL,
    delivered   INT NOT NULL DEFAULT 0,
    missed      INT NOT NULL DEFAULT 0,
    error       TEXT NOT NULL DEFAULT '',
    retry_after INT NOT NULL DEFAULT 0,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (account_id, chat, kind, ts)
);
CREATE INDEX IF NOT EXISTS sends_ts_idx ON sends (ts);
CREATE INDEX IF NOT EXISTS sends_created_idx ON sends (created_at);

-- What a message sent to a chat has to carry. Senders choose these numbers, up to
-- 2^32-1.
CREATE TABLE IF NOT EXISTS chats (
    account_id     TEXT NOT NULL,
    chat           TEXT NOT NULL,
    revision       BIGINT NOT NULL DEFAULT 0,
    expire_timer   BIGINT NOT NULL DEFAULT 0,
    expire_version BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (account_id, chat)
);
-- Counts the changes of a row by what messages have told.
ALTER TABLE chats ADD COLUMN IF NOT EXISTS notes BIGINT NOT NULL DEFAULT 0;

-- How often in a row something has panicked on an envelope of Signal, and how often in a row
-- the process has died while it was worked on. A row goes when the envelope was handled well.
CREATE TABLE IF NOT EXISTS envelope_failures (
    aci      UUID NOT NULL,
    envelope TEXT NOT NULL,
    panics   INT NOT NULL DEFAULT 0,
    crashes  INT NOT NULL DEFAULT 0,
    last_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (aci, envelope)
);

-- The envelope each Signal account is working on, NULL for none. What is in it when a process
-- starts was being worked on when the one before died: see DB.CountCrashes.
CREATE TABLE IF NOT EXISTS envelopes_in_work (
    aci      UUID PRIMARY KEY,
    envelope TEXT
);

-- Has a row while the last process that worked on the database is known to have
-- stopped everything.
CREATE TABLE IF NOT EXISTS clean_release (
    only_row    BOOLEAN PRIMARY KEY DEFAULT true CHECK (only_row),
    released_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The library's version table. Created here because the library looks for it by
-- name in every schema: beside another installation's table it would take ours
-- for present and fail on it.
CREATE TABLE IF NOT EXISTS signalmeow_version (version INTEGER, compat INTEGER);
