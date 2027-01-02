# The Signal library

`mautrix-signal/` is a copy of [mautrix-signal](https://github.com/mautrix/signal), at the release
that `release.sum` names: the packages `signalmeow` and `libsignalgo`, which are all the bridge
uses, its `go.mod` and its licenses (`LICENSE`, `LICENSE.exceptions`). `go.mod` of the bridge
takes the library from here.

**The copy is changed.** `patches/` has all of the changes, one patch for each file, made in
December 2026. The released files with these patches are the files in `mautrix-signal/`: a test
of `cmd/libupdate` checks that, with the hashes in `release.sum`.

One process works for many accounts here. So a panic, or memory without a limit, on something
one of them has received would end the connections of all. The changes are:

- **Panics are recovered**, in every goroutine the library starts (`signalmeow/guard.go`, and
  `guarded` in `web/signalwebsocket.go`). A message is not confirmed by one, and the text the
  library has kept of it stays. A panic in a callback of libsignal goes on only when libsignal has
  returned.
- **Hooks** (`Hooks` in `guard.go`): the bridge is asked before each envelope, told of panics, and
  gives the file for a transfer archive.
- **What comes from outside is checked before it is used**: the number of the file server, lengths
  in the list of contacts and in a transfer archive, files that are too short, keys, ids and
  signatures of a wrong size, and fields that are not there.
- **What is read into memory has a limit**: answers of servers, the list of contacts, records of the
  storage service, frames of a transfer archive. A transfer archive has one for the file, for
  what is in it and for the number of its frames too.
- **Waiting ends**: that for an answer of Signal with its context, and after 3 minutes when that has
  no end of its own. A request that was sent just when the connection broke is told so too. The
  download of the list of contacts ends after 2 minutes, a sync of the storage after 10.
- **A lookup of a number can name people** with their access keys (`LookupPhoneOf` in
  `contactdiscovery.go`), and so learns whether the number is theirs.
- **Two people are not made one** (`store/recipient_store.go`): when a PNI comes to another ACI,
  because its number has passed on, it goes over to that row, and the former owner keeps the rest of their own.
- **One member can be added to a group** (`groupadd.go`), with what `UpdateGroup` does not do: it
  sees that somebody else was faster, says whether the person was added or only invited, tells an
  error after which nothing was changed from a lost answer, and can tell the members again. For
  that the answers to a change of a group are all read for what they say (`groups.go`), and so is
  that for somebody's credential (`profile.go`).

## Changing it

Change the files in `mautrix-signal/`, and then write the patches anew:

    go run ./cmd/libupdate patches

A new release is put here by the workflow `library-update`, or by hand with
`go run ./cmd/libupdate raise <version>`. It replaces the files and applies the patches. One that
does not apply any more is left out and named: make its change by hand, and write the patches anew.
