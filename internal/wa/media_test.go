package wa

import (
	"bytes"
	"image"
	"image/color"
	"image/png"
	"testing"
)

func TestDetectMimeAndKind(t *testing.T) {
	pngData := encodePNG(t, 10, 10)
	cases := []struct {
		name, hint string
		data       []byte
		mime       string
		kind       AttachmentKind
	}{
		{"promo.JPG", "", nil, "image/jpeg", KindImage},
		{"promo", "", pngData, "image/png", KindImage},           // sniffed
		{"promo.bin", "image/png", nil, "image/png", KindImage},  // client hint
		{"harga.xlsx", "application/zip", nil, "", KindDocument}, // extension wins over hint
		{"katalog.pdf", "", nil, "application/pdf", KindDocument},
		{"video.mp4", "", nil, "video/mp4", KindVideo},
		{"stiker.webp", "", nil, "image/webp", KindDocument},
	}
	for _, c := range cases {
		got := detectMime(c.name, c.hint, c.data)
		if c.mime != "" && got != c.mime {
			t.Errorf("detectMime(%q) = %q, want %q", c.name, got, c.mime)
		}
		if k := attachmentKind(got); k != c.kind {
			t.Errorf("kind(%q → %q) = %s, want %s", c.name, got, k, c.kind)
		}
	}
}

func TestMakeThumbnail(t *testing.T) {
	thumb, w, h := makeThumbnail(encodePNG(t, 400, 200))
	if w != 400 || h != 200 {
		t.Fatalf("size = %dx%d", w, h)
	}
	img, _, err := image.Decode(bytes.NewReader(thumb))
	if err != nil {
		t.Fatalf("thumbnail not a valid image: %v", err)
	}
	if b := img.Bounds(); b.Dx() != thumbnailSize || b.Dy() != thumbnailSize/2 {
		t.Errorf("thumbnail = %dx%d", b.Dx(), b.Dy())
	}
	if thumb, _, _ := makeThumbnail([]byte("not an image")); thumb != nil {
		t.Error("expected no thumbnail for invalid data")
	}
}

func TestFileMessageCaption(t *testing.T) {
	doc := &uploadedFile{Attachment: Attachment{Name: "katalog.pdf", MimeType: "application/pdf", Kind: KindDocument}}
	msg := doc.message("Halo Rina")
	if msg.GetDocumentMessage().GetCaption() != "Halo Rina" || msg.GetDocumentMessage().GetFileName() != "katalog.pdf" {
		t.Errorf("document message = %v", msg)
	}
	img := &uploadedFile{Attachment: Attachment{MimeType: "image/png", Kind: KindImage}}
	if img.message("").GetImageMessage().Caption != nil {
		t.Error("empty caption should be omitted")
	}
}

func encodePNG(t *testing.T, w, h int) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	for x := range w {
		img.Set(x, 0, color.RGBA{R: 255, A: 255})
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}
