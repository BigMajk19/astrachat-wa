package main

import (
	"context"
	"crypto/hmac"
	"errors"
	"io"
	"os"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/util/hkdfutil"
)

// sealedFile is what whatsmeow downloads an encrypted file into when AstraChat watches it on the way (stream.go): the
// bytes are decrypted as they come. whatsmeow checks the hash of the encrypted file once all came in and then calls
// Truncate; the rest is checked there and whatsmeow is told to stop, as there is nothing left for it to decrypt.
// The file is the same in helpers/whatsapp and helpers/messenger.
type sealedFile struct {
	*opener
	hash  []byte // SHA-256 of the file itself
	sound bool
}

// fileStop ends a whatsmeow download: it takes a cancelled one as final and does not ask the next server.
type fileStop struct{ why string }

func (e fileStop) Error() string        { return e.why }
func (e fileStop) Is(target error) bool { return target == context.Canceled }

var _ whatsmeow.File = (*sealedFile)(nil)

// watchSealed downloads an encrypted file into g while it is being read. "" when the file is whole and sound.
func watchSealed(g *growing, mediaKey, hash []byte, kind whatsmeow.MediaType, fetch func(whatsmeow.File) error) string {
	if len(mediaKey) != 32 || len(hash) != 32 {
		return "DOWNLOAD_FAILED"
	}
	keys := hkdfutil.SHA256(mediaKey, nil, []byte(kind), 112)
	o, err := newOpener(g, keys[16:48], keys[48:80], keys[:16], 10)
	if err != nil {
		return "DOWNLOAD_FAILED"
	}
	f := &sealedFile{opener: o, hash: hash}
	err = fetch(f)
	switch {
	case f.sound:
		return ""
	case errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith404), errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith410):
		return "GONE"
	default:
		return "DOWNLOAD_FAILED"
	}
}

func (f *sealedFile) Write(b []byte) (int, error) {
	if _, err := f.opener.Write(b); err != nil {
		return 0, fileStop{err.Error()}
	}
	return len(b), nil
}

// Seek: only back to the start, when the download begins again.
func (f *sealedFile) Seek(offset int64, whence int) (int64, error) {
	if offset != 0 || whence != io.SeekStart {
		return 0, fileStop{"only from the start"}
	}
	f.restart()
	return 0, nil
}

// ReadAt gives the signature at the end of the encrypted file, all whatsmeow reads before Truncate.
func (f *sealedFile) ReadAt(b []byte, offset int64) (int, error) {
	if offset != f.at || len(b) != len(f.tail) {
		return 0, fileStop{"only the signature"}
	}
	return copy(b, f.tail), nil
}

func (f *sealedFile) Truncate(int64) error {
	if err := f.check(true); err != nil {
		return fileStop{err.Error()}
	}
	if sum := f.out.sum(); !hmac.Equal(sum[:], f.hash) {
		return fileStop{"the file's hash does not match"}
	}
	f.sound = true
	return fileStop{"done"}
}

func (f *sealedFile) Read([]byte) (int, error)           { return 0, fileStop{"write only"} }
func (f *sealedFile) WriteAt([]byte, int64) (int, error) { return 0, fileStop{"in order only"} }
func (f *sealedFile) Stat() (os.FileInfo, error)         { return nil, fileStop{"not on disk"} }
