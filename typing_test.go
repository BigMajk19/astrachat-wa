package main

import (
	"testing"

	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

func TestOnlyWritingATextIsWriting(t *testing.T) {
	for _, c := range []struct {
		state types.ChatPresence
		media types.ChatPresenceMedia
		want  bool
	}{
		{types.ChatPresenceComposing, types.ChatPresenceMediaText, true},
		{types.ChatPresenceComposing, types.ChatPresenceMediaAudio, false},
		{types.ChatPresencePaused, types.ChatPresenceMediaText, false},
	} {
		if got := isWriting(&events.ChatPresence{State: c.state, Media: c.media}); got != c.want {
			t.Errorf("%s/%s: %v", c.state, c.media, got)
		}
	}
}
