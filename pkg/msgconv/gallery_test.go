package msgconv

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/event"

	"go.mau.fi/mautrix-signal/pkg/signalid"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
)

func galleryConverter(failAt int) *MessageConverter {
	mc := testConverter(false)
	n := 0
	mc.convertFile = func(ctx context.Context, evt *event.Event, content *event.MessageEventContent) (*signalpb.AttachmentPointer, error) {
		n++
		if n == failAt {
			return nil, bridgev2.ErrMediaDownloadFailed
		}
		return &signalpb.AttachmentPointer{FileName: proto.String(content.FileName), ContentType: proto.String(content.GetInfo().MimeType)}, nil
	}
	return mc
}

func galleryPortal() *bridgev2.Portal {
	return &bridgev2.Portal{Portal: &database.Portal{Metadata: &signalid.PortalMetadata{}}}
}

func galleryContent(t *testing.T, body string, n int) *event.MessageEventContent {
	t.Helper()
	items := make([]string, n)
	for i := range items {
		items[i] = fmt.Sprintf(`{"itemtype":"m.image","body":"%d.jpg","filename":"%d.jpg","url":"mxc://example.com/%d","info":{"mimetype":"image/jpeg"}}`, i, i, i)
	}
	raw := fmt.Sprintf(`{"msgtype":"dm.filament.gallery","body":%q,"itemtypes":[%s]}`, body, strings.Join(items, ","))
	var content event.MessageEventContent
	if err := json.Unmarshal([]byte(raw), &content); err != nil {
		t.Fatal(err)
	}
	return &content
}

func TestGalleryIsOneMessageWithAllAttachments(t *testing.T) {
	evt := &event.Event{Type: event.EventMessage}
	dm, err := galleryConverter(0).ToSignal(context.Background(), nil, galleryPortal(), evt, galleryContent(t, "look at these", 3), false, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(dm.Attachments) != 3 {
		t.Fatalf("want 3 attachments, got %d", len(dm.Attachments))
	}
	for i, att := range dm.Attachments {
		if att.GetFileName() != fmt.Sprintf("%d.jpg", i) || att.GetContentType() != "image/jpeg" {
			t.Errorf("attachment %d out of order or wrong: %v", i, att)
		}
	}
	if dm.GetBody() != "look at these" {
		t.Errorf("caption lost: %q", dm.GetBody())
	}
	if !ContainsAttachments(dm) {
		t.Error("message not marked as containing attachments")
	}
}

func TestGalleryWithoutCaptionHasNoBody(t *testing.T) {
	dm, err := galleryConverter(0).ToSignal(context.Background(), nil, galleryPortal(), &event.Event{Type: event.EventMessage}, galleryContent(t, "", 2), false, nil)
	if err != nil {
		t.Fatal(err)
	}
	if dm.Body != nil {
		t.Errorf("gallery without caption got body %q", dm.GetBody())
	}
}

func TestGalleryFailures(t *testing.T) {
	_, err := galleryConverter(2).ToSignal(context.Background(), nil, galleryPortal(), &event.Event{Type: event.EventMessage}, galleryContent(t, "", 3), false, nil)
	if !errors.Is(err, bridgev2.ErrMediaDownloadFailed) {
		t.Errorf("failed item didn't fail the gallery: %v", err)
	}
	_, err = galleryConverter(0).ToSignal(context.Background(), nil, galleryPortal(), &event.Event{Type: event.EventMessage}, galleryContent(t, "", MaxGalleryAttachments+1), false, nil)
	if !errors.Is(err, bridgev2.ErrUnsupportedMessageType) {
		t.Errorf("oversized gallery accepted: %v", err)
	}
}
