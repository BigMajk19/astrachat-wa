// astrachat-wa: the WhatsApp helper of AstraChat. Licensed under the GNU Affero General Public License v3.0 (see LICENSE).

package main

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"image"
	"image/color"
	"image/jpeg"
)

// filmInfo: what a video message needs to say about a film. ok is false when the film's boxes could not be read; the
// film then goes as a file.
type filmInfo struct {
	ok            bool
	width, height int // as it is shown (a film turned by 90° has them swapped)
	seconds       int // rounded up, at least 1
}

// maxPoster: a film's first picture; AstraChat makes it at most 720 px, far below this.
const maxPoster = 1 << 20

// readFilm reads an MP4 or QuickTime film's length (moov/mvhd) and the size of its picture track (moov/trak with a
// "vide" handler: tkhd's size, turned by its matrix). It only reads the boxes, never decodes the film; anything odd
// (a box larger than the file, no picture track, a size of 0) gives ok=false.
func readFilm(data []byte) filmInfo {
	moov := findBox(data, "moov")
	if moov == nil {
		return filmInfo{}
	}
	seconds := 0
	if mvhd := findBox(moov, "mvhd"); len(mvhd) >= 4 {
		var scale, length uint64
		if mvhd[0] == 1 && len(mvhd) >= 32 {
			scale, length = uint64(binary.BigEndian.Uint32(mvhd[20:24])), binary.BigEndian.Uint64(mvhd[24:32])
		} else if mvhd[0] == 0 && len(mvhd) >= 20 {
			scale, length = uint64(binary.BigEndian.Uint32(mvhd[12:16])), uint64(binary.BigEndian.Uint32(mvhd[16:20]))
		}
		if scale > 0 && length/scale < 24*3600 {
			seconds = int((length + scale - 1) / scale)
		}
	}
	for rest := moov; ; {
		trak, after := nextBox(rest, "trak")
		if trak == nil {
			break
		}
		rest = after
		hdlr := findBox(findBox(trak, "mdia"), "hdlr")
		if len(hdlr) < 12 || string(hdlr[8:12]) != "vide" {
			continue
		}
		width, height, ok := trackSize(findBox(trak, "tkhd"))
		if !ok {
			continue
		}
		return filmInfo{ok: true, width: width, height: height, seconds: max(1, seconds)}
	}
	return filmInfo{}
}

// trackSize: tkhd's width and height (16.16 fixed point), swapped when its matrix turns the picture by 90° or 270°.
func trackSize(tkhd []byte) (int, int, bool) {
	if len(tkhd) < 4 {
		return 0, 0, false
	}
	at := 4 + 20 // version 0: creation, modification, track id, reserved, duration
	if tkhd[0] == 1 {
		at = 4 + 32
	} else if tkhd[0] != 0 {
		return 0, 0, false
	}
	at += 16 // reserved, layer, alternate group, volume, reserved
	if len(tkhd) < at+36+8 {
		return 0, 0, false
	}
	matrix := tkhd[at : at+36]
	a, d := int32(binary.BigEndian.Uint32(matrix[0:4])), int32(binary.BigEndian.Uint32(matrix[16:20]))
	width := int(binary.BigEndian.Uint32(tkhd[at+36:at+40]) >> 16)
	height := int(binary.BigEndian.Uint32(tkhd[at+40:at+44]) >> 16)
	if width <= 0 || height <= 0 || width > 16384 || height > 16384 {
		return 0, 0, false
	}
	if a == 0 && d == 0 {
		width, height = height, width
	}
	return width, height, true
}

// findBox: the payload of the first box of a type among the boxes in data; nil when there is none.
func findBox(data []byte, kind string) []byte {
	payload, _ := nextBox(data, kind)
	return payload
}

// nextBox: the payload of the first box of a type and the boxes after it.
func nextBox(data []byte, kind string) ([]byte, []byte) {
	for len(data) >= 8 {
		size := uint64(binary.BigEndian.Uint32(data[0:4]))
		header := uint64(8)
		switch size {
		case 0:
			size = uint64(len(data))
		case 1:
			if len(data) < 16 {
				return nil, nil
			}
			size, header = binary.BigEndian.Uint64(data[8:16]), 16
		}
		if size < header || size > uint64(len(data)) {
			return nil, nil
		}
		if string(data[4:8]) == kind {
			return data[header:size], data[size:]
		}
		data = data[size:]
	}
	return nil, nil
}

// posterJPEG: AstraChat's first picture of a film, only when it is a JPEG of a sensible size; nil otherwise.
func posterJPEG(encoded string) ([]byte, int, int) {
	if encoded == "" || len(encoded) > maxPoster/3*4+4 {
		return nil, 0, 0
	}
	data, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || len(data) == 0 || len(data) > maxPoster {
		return nil, 0, 0
	}
	cfg, format, err := image.DecodeConfig(bytes.NewReader(data))
	if err != nil || format != "jpeg" || cfg.Width <= 0 || cfg.Height <= 0 || cfg.Width > 4096 || cfg.Height > 4096 {
		return nil, 0, 0
	}
	return data, cfg.Width, cfg.Height
}

// inlineSide and maxInline: the small picture carried inside the message itself (as WhatsApp does), shown at once while
// the large first picture is still being fetched; kept to a few kilobytes so the message stays small.
const (
	inlineSide = 128
	maxInline  = 24 << 10
)

// inlinePoster: the first picture shrunk to fit in inlineSide px (each pixel the average of the ones it covers) as a
// JPEG; nil when it cannot be read or comes out too large.
func inlinePoster(poster []byte) []byte {
	src, err := jpeg.Decode(bytes.NewReader(poster))
	if err != nil {
		return nil
	}
	b := src.Bounds()
	sw, sh := b.Dx(), b.Dy()
	if sw <= 0 || sh <= 0 {
		return nil
	}
	w, h := fitIn(sw, sh, inlineSide)
	w, h = max(1, min(w, sw)), max(1, min(h, sh))
	dst := image.NewRGBA(image.Rect(0, 0, w, h))
	for y := 0; y < h; y++ {
		y0, y1 := y*sh/h, max((y+1)*sh/h, y*sh/h+1)
		for x := 0; x < w; x++ {
			x0, x1 := x*sw/w, max((x+1)*sw/w, x*sw/w+1)
			var r, g, bl, n uint64
			for sy := y0; sy < y1; sy++ {
				for sx := x0; sx < x1; sx++ {
					pr, pg, pb, _ := src.At(b.Min.X+sx, b.Min.Y+sy).RGBA()
					r, g, bl, n = r+uint64(pr), g+uint64(pg), bl+uint64(pb), n+1
				}
			}
			dst.SetRGBA(x, y, color.RGBA{uint8(r / n >> 8), uint8(g / n >> 8), uint8(bl / n >> 8), 0xFF})
		}
	}
	var out bytes.Buffer
	if err := jpeg.Encode(&out, dst, &jpeg.Options{Quality: 60}); err != nil || out.Len() > maxInline {
		return nil
	}
	return out.Bytes()
}

// fitIn: a size scaled down to fit in a square of side px, keeping its shape (never enlarged).
func fitIn(width, height, side int) (int, int) {
	if width <= 0 || height <= 0 {
		return side, side
	}
	if width <= side && height <= side {
		return width, height
	}
	if width >= height {
		return side, max(1, height*side/width)
	}
	return max(1, width*side/height), side
}

// filmOf: an MP4 film's facts for a video message; ok is false for anything else (a QuickTime film comes here already
// turned into an MP4 by movAsMP4 when it can be; one that cannot still goes as a file).
func filmOf(mime string, data []byte) filmInfo {
	if mime != "video/mp4" {
		return filmInfo{}
	}
	return readFilm(data)
}
