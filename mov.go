// astrachat-wa: the WhatsApp helper of AstraChat. Licensed under the GNU Affero General Public License v3.0 (see LICENSE).

package main

import (
	"encoding/binary"
	"strings"
)

// A QuickTime film (.mov, as an iPhone records it) and an MP4 share one layout of boxes; an iPhone film also carries the
// picture and sound MP4 uses (H.264 or HEVC, AAC). Such a film becomes an MP4 by saying so in its first box (ftyp):
// nothing is decoded or re-encoded, the film keeps its quality, and since ftyp keeps its size every offset inside the
// film stays right. A film with anything MP4 players may not know (ProRes, PCM sound, no ftyp at the start) is left
// alone and goes as before.

// mp4Pictures and mp4Sounds: the sample kinds (stsd's first entry) that MP4 players of the messaging apps play.
var (
	mp4Pictures = map[string]bool{"avc1": true, "avc3": true, "hvc1": true, "hev1": true}
	mp4Sounds   = map[string]bool{"mp4a": true}
)

// movAsMP4 turns a QuickTime film into an MP4 in place (see above) and reports whether it did; data is unchanged when
// it did not.
func movAsMP4(data []byte) bool {
	if len(data) < 20 || string(data[4:8]) != "ftyp" {
		return false
	}
	size := int(binary.BigEndian.Uint32(data[0:4]))
	if size < 20 || size > len(data) || size%4 != 0 || size > 256 {
		return false
	}
	if !playableAsMP4(data) {
		return false
	}
	copy(data[8:12], "mp42")
	binary.BigEndian.PutUint32(data[12:16], 0)
	brands := []string{"isom", "mp42"}
	for at, i := 16, 0; at < size; at, i = at+4, i+1 {
		copy(data[at:at+4], brands[min(i, len(brands)-1)])
	}
	return true
}

// playableAsMP4: the film has a picture track and every picture and sound track is of a kind MP4 players know.
func playableAsMP4(data []byte) bool {
	moov := findBox(data, "moov")
	if moov == nil {
		return false
	}
	pictures := 0
	for rest := moov; ; {
		trak, after := nextBox(rest, "trak")
		if trak == nil {
			break
		}
		rest = after
		mdia := findBox(trak, "mdia")
		hdlr := findBox(mdia, "hdlr")
		if len(hdlr) < 12 {
			return false
		}
		handler := string(hdlr[8:12])
		if handler != "vide" && handler != "soun" {
			continue // timecode, place and other notes: players skip them
		}
		kind := sampleKind(findBox(findBox(findBox(mdia, "minf"), "stbl"), "stsd"))
		switch {
		case handler == "vide" && mp4Pictures[kind]:
			pictures++
		case handler == "soun" && mp4Sounds[kind]:
		default:
			return false
		}
	}
	return pictures > 0
}

// sampleKind: the type of stsd's first sample entry (version, flags, count, then the entry as a box); "" when unreadable.
func sampleKind(stsd []byte) string {
	if len(stsd) < 16 || binary.BigEndian.Uint32(stsd[4:8]) == 0 {
		return ""
	}
	return string(stsd[12:16])
}

// mp4Name: a film's name with .mp4 in place of its QuickTime ending.
func mp4Name(name string) string {
	lower := strings.ToLower(name)
	for _, ext := range []string{".mov", ".qt"} {
		if strings.HasSuffix(lower, ext) && len(name) > len(ext) {
			return name[:len(name)-len(ext)] + ".mp4"
		}
	}
	return name + ".mp4"
}
