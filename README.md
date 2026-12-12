# astrachat-wa

The WhatsApp helper of AstraChat: a small program that connects to WhatsApp as a linked device (like WhatsApp Web)
and talks to AstraChat over its standard input and output, one JSON object per line. The protocol is described at the
top of `main.go`.

- Licence: GPL-3.0 (`LICENSE`), because it is built with `go.mau.fi/libsignal` (GPL-3.0) and whatsmeow (MPL-2.0).
  AstraChat is a separate, closed program that only starts this one (ADR 0006 in the AstraChat repository).
- The session is kept in an SQLite file encrypted with Adiantum (`ncruces/go-sqlite3`, pure Go, no cgo). The key comes
  from AstraChat over stdin and is never written to disk by the helper.
- The helper writes nothing to logs or stderr: message content never leaves the pipe.
- Unofficial: WhatsApp may block accounts that use unofficial clients. AstraChat marks WhatsApp as beta.

## Build

```powershell
tools/Build-WhatsAppHelper.ps1   # in the AstraChat repository; writes helpers/whatsapp/bin/astrachat-wa.exe
```

or directly, with the Go version named in `go.mod`:

```powershell
go build -trimpath -ldflags "-s -w" -o bin/astrachat-wa.exe .
```

`cmd/probe` is a check of the encrypted store used during development; it is not shipped.
