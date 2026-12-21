package main

import (
	"bytes"
	"encoding/binary"
	"testing"
)

// track: a trak with a handler and a first sample entry of a kind, laid out as a recorder writes it.
func track(handler, kind string, header []byte) []byte {
	hdlr := append(make([]byte, 8), handler...)
	hdlr = append(hdlr, make([]byte, 13)...)
	stsd := binary.BigEndian.AppendUint32(make([]byte, 4), 1)
	stsd = append(stsd, box(kind, make([]byte, 24))...)
	return box("trak", header, box("mdia", box("hdlr", hdlr), box("minf", box("stbl", box("stsd", stsd)))))
}

// iphoneFilm: a QuickTime film as an iPhone records it: ftyp "qt  ", a filler, the film's data, then its boxes, with
// a place-notes track beside picture and sound.
func iphoneFilm(picture, sound string) []byte {
	return bytes.Join([][]byte{
		box("ftyp", []byte("qt  \x00\x00\x00\x00qt  ")),
		box("wide"),
		box("mdat", bytes.Repeat([]byte{7}, 64)),
		box("moov", mvhd(600, 7_500),
			track("vide", picture, tkhd(1920, 1080, true)),
			track("soun", sound, tkhd(0, 0, false)),
			track("meta", "mebx", tkhd(0, 0, false))),
	}, nil)
}

func TestMovAsMP4(t *testing.T) {
	for _, picture := range []string{"hvc1", "avc1"} {
		data := iphoneFilm(picture, "mp4a")
		before := bytes.Clone(data)
		if !movAsMP4(data) {
			t.Fatalf("%s: not turned into MP4", picture)
		}
		if len(data) != len(before) || string(data[4:20]) != "ftypmp42\x00\x00\x00\x00isom" {
			t.Fatalf("%s: ftyp %q", picture, data[:20])
		}
		if !bytes.Equal(data[20:], before[20:]) {
			t.Fatalf("%s: more than ftyp changed", picture)
		}
		if got := readFilm(data); !got.ok || got.width != 1080 || got.height != 1920 || got.seconds != 13 {
			t.Fatalf("%s: the MP4 is not read as a film: %+v", picture, got)
		}
	}
}

func TestMovAsMP4LeavesOtherFilms(t *testing.T) {
	noFtyp := iphoneFilm("hvc1", "mp4a")[20:]
	for name, data := range map[string][]byte{
		"ProRes":      iphoneFilm("apcn", "mp4a"),
		"PCM sound":   iphoneFilm("avc1", "lpcm"),
		"no ftyp":     noFtyp,
		"only sound":  append(box("ftyp", []byte("qt  \x00\x00\x00\x00qt  ")), box("moov", track("soun", "mp4a", nil))...),
		"not a film":  []byte("%PDF-1.7 hello hello hello"),
		"broken moov": append(box("ftyp", []byte("qt  \x00\x00\x00\x00qt  ")), 0, 0, 1, 0, 'm', 'o', 'o', 'v'),
		"no sample":   append(box("ftyp", []byte("qt  \x00\x00\x00\x00qt  ")), box("moov", trak("vide", tkhd(10, 10, false)))...),
	} {
		before := bytes.Clone(data)
		if movAsMP4(data) || !bytes.Equal(data, before) {
			t.Errorf("%s: changed", name)
		}
	}
}

func TestMP4Name(t *testing.T) {
	for in, want := range map[string]string{"IMG_0042.MOV": "IMG_0042.mp4", "film.qt": "film.mp4", "film": "film.mp4", ".mov": ".mov.mp4"} {
		if got := mp4Name(in); got != want {
			t.Errorf("%s: %s", in, got)
		}
	}
}
