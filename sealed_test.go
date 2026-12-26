package main

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"testing"

	"context"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/util/hkdfutil"
)

func sealedFilm(size int) (plain, sealed, key []byte) {
	plain, key = make([]byte, size), make([]byte, 32)
	_, _ = rand.Read(plain)
	_, _ = rand.Read(key)
	keys := hkdfutil.SHA256(key, nil, []byte(whatsmeow.MediaVideo), 112)
	pad := aes.BlockSize - size%aes.BlockSize
	sealed = append(append([]byte(nil), plain...), bytes.Repeat([]byte{byte(pad)}, pad)...)
	block, _ := aes.NewCipher(keys[16:48])
	cipher.NewCBCEncrypter(block, keys[:16]).CryptBlocks(sealed, sealed)
	mac := hmac.New(sha256.New, keys[48:80])
	mac.Write(keys[:16])
	mac.Write(sealed)
	return plain, append(sealed, mac.Sum(nil)[:10]...), key
}

// likeWhatsmeow does with the file what whatsmeow does: a broken first try, then the whole, the signature, the cut.
func likeWhatsmeow(t *testing.T, sealed []byte) func(whatsmeow.File) error {
	return func(f whatsmeow.File) error {
		if _, err := f.Write(sealed[:1000]); err != nil {
			t.Fatal(err)
		}
		if _, err := f.Seek(0, 0); err != nil {
			t.Fatal(err)
		}
		for rest := sealed; len(rest) > 0; {
			n := min(len(rest), 32<<10)
			if _, err := f.Write(rest[:n]); err != nil {
				return err
			}
			rest = rest[n:]
		}
		mac := make([]byte, 10)
		if _, err := f.ReadAt(mac, int64(len(sealed)-10)); err != nil || !bytes.Equal(mac, sealed[len(sealed)-10:]) {
			t.Fatal("signature not given", err)
		}
		return f.Truncate(int64(len(sealed) - 10))
	}
}

func TestSealedFilmIsReadOnTheWay(t *testing.T) {
	plain, sealed, key := sealedFilm(700_001)
	hash := sha256.Sum256(plain)
	g := newGrowing(int64(len(plain)))
	if code := watchSealed(g, key, hash[:], whatsmeow.MediaVideo, likeWhatsmeow(t, sealed)); code != "" {
		t.Fatal(code)
	}
	if !bytes.Equal(g.data, plain) {
		t.Fatal("different film")
	}
}

func TestSealedFilmWithAnotherHashIsRefused(t *testing.T) {
	plain, sealed, key := sealedFilm(50_000)
	g := newGrowing(int64(len(plain)))
	if code := watchSealed(g, key, make([]byte, 32), whatsmeow.MediaVideo, likeWhatsmeow(t, sealed)); code != "DOWNLOAD_FAILED" {
		t.Fatal(code)
	}
	if code := watchSealed(newGrowing(5), key, make([]byte, 32), whatsmeow.MediaVideo, func(whatsmeow.File) error {
		return whatsmeow.ErrMediaDownloadFailedWith404
	}); code != "GONE" {
		t.Fatal(code)
	}
}

func TestSealedFileStopsWhatsmeow(t *testing.T) {
	if !errors.Is(fileStop{"x"}, context.Canceled) {
		t.Fatal("whatsmeow would ask the next server")
	}
}
