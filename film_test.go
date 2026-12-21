package main

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"image"
	"image/jpeg"
	"image/png"
	"testing"
)

func box(kind string, payload ...[]byte) []byte {
	body := bytes.Join(payload, nil)
	out := binary.BigEndian.AppendUint32(nil, uint32(8+len(body)))
	return append(append(out, kind...), body...)
}

func mvhd(scale, length uint32) []byte {
	p := make([]byte, 100)
	binary.BigEndian.PutUint32(p[12:], scale)
	binary.BigEndian.PutUint32(p[16:], length)
	return box("mvhd", p)
}

func tkhd(width, height int, turned bool) []byte {
	p := make([]byte, 4+20+16+36+8)
	m := p[40:76]
	if turned { // 90°: a=0, b=1, c=-1, d=0
		binary.BigEndian.PutUint32(m[4:], 0x00010000)
		binary.BigEndian.PutUint32(m[12:], 0xFFFF0000)
	} else {
		binary.BigEndian.PutUint32(m[0:], 0x00010000)
		binary.BigEndian.PutUint32(m[16:], 0x00010000)
	}
	binary.BigEndian.PutUint32(m[32:], 0x40000000)
	binary.BigEndian.PutUint32(p[76:], uint32(width)<<16)
	binary.BigEndian.PutUint32(p[80:], uint32(height)<<16)
	return box("tkhd", p)
}

func trak(handler string, header []byte) []byte {
	hdlr := append(make([]byte, 8), handler...)
	hdlr = append(hdlr, make([]byte, 13)...)
	return box("trak", header, box("mdia", box("hdlr", hdlr)))
}

func film(turned bool) []byte {
	return append(box("ftyp", []byte("isom\x00\x00\x02\x00")),
		append(box("moov", mvhd(1000, 12_400), trak("soun", tkhd(0, 0, false)), trak("vide", tkhd(1080, 2400, turned))),
			box("mdat", make([]byte, 64))...)...)
}

func TestReadFilm(t *testing.T) {
	got := readFilm(film(false))
	if !got.ok || got.width != 1080 || got.height != 2400 || got.seconds != 13 {
		t.Fatalf("film: %+v", got)
	}
	got = readFilm(film(true))
	if !got.ok || got.width != 2400 || got.height != 1080 {
		t.Fatalf("turned film: %+v", got)
	}
}

func TestReadFilmRejectsOddFiles(t *testing.T) {
	broken := film(false)
	binary.BigEndian.PutUint32(broken[16+4:], 1<<30) // moov claims more than the file has
	for name, data := range map[string][]byte{
		"empty":      nil,
		"not a film": []byte("%PDF-1.7 hello"),
		"too large":  broken,
		"only sound": box("moov", mvhd(1000, 5000), trak("soun", tkhd(0, 0, false))),
		"no size":    box("moov", mvhd(1000, 5000), trak("vide", tkhd(0, 0, false))),
	} {
		if got := readFilm(data); got.ok {
			t.Errorf("%s: %+v", name, got)
		}
	}
}

func TestPosterJPEG(t *testing.T) {
	img := image.NewRGBA(image.Rect(0, 0, 36, 80))
	var j, p bytes.Buffer
	_ = jpeg.Encode(&j, img, nil)
	_ = png.Encode(&p, img)
	if data, w, h := posterJPEG(base64.StdEncoding.EncodeToString(j.Bytes())); data == nil || w != 36 || h != 80 {
		t.Fatalf("jpeg: %v %d %d", data == nil, w, h)
	}
	for name, encoded := range map[string]string{
		"png":        base64.StdEncoding.EncodeToString(p.Bytes()),
		"not base64": "***",
		"empty":      "",
	} {
		if data, _, _ := posterJPEG(encoded); data != nil {
			t.Errorf("%s accepted", name)
		}
	}
}

func TestInlinePoster(t *testing.T) {
	img := image.NewRGBA(image.Rect(0, 0, 324, 720))
	for y := 0; y < 720; y++ {
		for x := 0; x < 324; x++ {
			img.Pix[(y*324+x)*4], img.Pix[(y*324+x)*4+3] = uint8(x), 0xFF
		}
	}
	var j bytes.Buffer
	_ = jpeg.Encode(&j, img, &jpeg.Options{Quality: 85})
	small := inlinePoster(j.Bytes())
	if small == nil || len(small) > maxInline {
		t.Fatalf("no small picture: %d bytes", len(small))
	}
	cfg, format, err := image.DecodeConfig(bytes.NewReader(small))
	if err != nil || format != "jpeg" || cfg.Width != 57 || cfg.Height != 128 {
		t.Fatalf("small picture: %v %s %dx%d", err, format, cfg.Width, cfg.Height)
	}
	tiny := image.NewRGBA(image.Rect(0, 0, 20, 10))
	j.Reset()
	_ = jpeg.Encode(&j, tiny, nil)
	if cfg, _, _ := image.DecodeConfig(bytes.NewReader(inlinePoster(j.Bytes()))); cfg.Width != 20 || cfg.Height != 10 {
		t.Fatalf("a small picture is not enlarged: %dx%d", cfg.Width, cfg.Height)
	}
	if inlinePoster([]byte("not a picture")) != nil {
		t.Fatal("not a picture gave one")
	}
}

func TestFilmOfOnlyMP4(t *testing.T) {
	if !filmOf("video/mp4", film(false)).ok {
		t.Fatal("an MP4 film is not a film")
	}
	if filmOf("video/quicktime", film(false)).ok || filmOf("application/pdf", film(false)).ok {
		t.Fatal("not an MP4 went as a film")
	}
}
