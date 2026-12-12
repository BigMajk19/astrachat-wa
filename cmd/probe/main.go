// Probe: whatsmeow's SQL store on an encrypted SQLite file (pure Go, no cgo). Not shipped.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"path/filepath"

	_ "github.com/ncruces/go-sqlite3/driver"
	_ "github.com/ncruces/go-sqlite3/vfs/adiantum"
	"go.mau.fi/whatsmeow/store/sqlstore"
	waLog "go.mau.fi/whatsmeow/util/log"
)

func dsn(path string, key []byte) string {
	q := url.Values{}
	q.Set("vfs", "adiantum")
	q.Set("hexkey", hex.EncodeToString(key))
	q.Add("_pragma", "foreign_keys(1)")
	q.Add("_pragma", "busy_timeout(5000)")
	return "file:" + filepath.ToSlash(path) + "?" + q.Encode()
}

func main() {
	ctx := context.Background()
	dir, _ := os.MkdirTemp("", "wa-probe")
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "session.db")
	key := make([]byte, 32)
	_, _ = rand.Read(key)

	for round := 1; round <= 2; round++ {
		c, err := sqlstore.New(ctx, "sqlite3", dsn(path, key), waLog.Noop)
		if err != nil {
			fmt.Println("open failed:", err)
			os.Exit(1)
		}
		dev, err := c.GetFirstDevice(ctx)
		if err != nil {
			fmt.Println("device failed:", err)
			os.Exit(1)
		}
		fmt.Printf("round %d: store ok, new device=%v\n", round, dev.ID == nil)
		_ = c.Close()
	}

	raw, _ := os.ReadFile(path)
	fmt.Printf("file %d bytes, plain SQLite header: %v, table name visible: %v\n",
		len(raw), bytes.HasPrefix(raw, []byte("SQLite format 3")), bytes.Contains(raw, []byte("whatsmeow_device")))

	wrong := make([]byte, 32)
	if c, err := sqlstore.New(ctx, "sqlite3", dsn(path, wrong), waLog.Noop); err != nil {
		fmt.Println("wrong key rejected:", err != nil)
	} else {
		_, err = c.GetFirstDevice(ctx)
		fmt.Println("wrong key rejected:", err != nil)
		_ = c.Close()
	}
}
