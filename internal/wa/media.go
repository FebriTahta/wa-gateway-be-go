package wa

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"image"
	"image/jpeg"
	_ "image/png" // register the PNG decoder for thumbnails
	"mime"
	"net/http"
	"path/filepath"
	"strings"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/proto"
)

const (
	MaxAttachmentBytes = 64 << 20
	maxImageBytes      = 16 << 20
	thumbnailSize      = 72 // px, longest side
)

type AttachmentKind string

const (
	KindImage    AttachmentKind = "image"
	KindVideo    AttachmentKind = "video"
	KindAudio    AttachmentKind = "audio"
	KindDocument AttachmentKind = "document"
)

// File is an attachment as received from the client, before it is uploaded.
type File struct {
	Name     string
	MimeType string // hint from the client, may be empty
	Data     []byte
}

// Attachment describes the file sent with a broadcast.
type Attachment struct {
	Name     string         `json:"name"`
	MimeType string         `json:"mimeType"`
	Size     int            `json:"size"`
	Kind     AttachmentKind `json:"kind"`
}

// uploadedFile is an attachment stored on WhatsApp's media servers. The same upload is
// reused for every recipient, so a broadcast uploads the file only once.
type uploadedFile struct {
	Attachment
	upload    whatsmeow.UploadResponse
	thumbnail []byte
	width     uint32
	height    uint32
}

func (m *Manager) uploadFile(ctx context.Context, f *File) (*uploadedFile, error) {
	if len(f.Data) == 0 {
		return nil, errors.New("file kosong")
	}
	if len(f.Data) > MaxAttachmentBytes {
		return nil, fmt.Errorf("ukuran file maksimal %d MB", MaxAttachmentBytes>>20)
	}
	mt := detectMime(f.Name, f.MimeType, f.Data)
	kind := attachmentKind(mt)
	if kind == KindImage && len(f.Data) > maxImageBytes {
		// Too big for an image message; WhatsApp still accepts it as a document.
		kind = KindDocument
	}
	name := filepath.Base(strings.TrimSpace(f.Name))
	if name == "." || name == "/" || name == "" {
		name = "file"
	}
	uf := &uploadedFile{Attachment: Attachment{Name: name, MimeType: mt, Size: len(f.Data), Kind: kind}}
	if kind == KindImage {
		uf.thumbnail, uf.width, uf.height = makeThumbnail(f.Data)
	}

	mediaType := map[AttachmentKind]whatsmeow.MediaType{
		KindImage:    whatsmeow.MediaImage,
		KindVideo:    whatsmeow.MediaVideo,
		KindAudio:    whatsmeow.MediaAudio,
		KindDocument: whatsmeow.MediaDocument,
	}[kind]
	cli := m.getClient()
	if !cli.IsLoggedIn() {
		return nil, ErrNotConnected
	}
	resp, err := cli.Upload(ctx, f.Data, mediaType)
	if err != nil {
		return nil, fmt.Errorf("upload file ke WhatsApp: %w", err)
	}
	uf.upload = resp
	return uf, nil
}

// message builds the WhatsApp message for this file. Audio messages cannot carry a
// caption; the caller sends it separately.
func (f *uploadedFile) message(caption string) *waE2E.Message {
	u := f.upload
	var capt *string
	if caption != "" {
		capt = proto.String(caption)
	}
	switch f.Kind {
	case KindImage:
		msg := &waE2E.ImageMessage{
			URL: proto.String(u.URL), DirectPath: proto.String(u.DirectPath), MediaKey: u.MediaKey,
			FileEncSHA256: u.FileEncSHA256, FileSHA256: u.FileSHA256, FileLength: proto.Uint64(u.FileLength),
			Mimetype: proto.String(f.MimeType), Caption: capt, JPEGThumbnail: f.thumbnail,
		}
		if f.width > 0 {
			msg.Width, msg.Height = proto.Uint32(f.width), proto.Uint32(f.height)
		}
		return &waE2E.Message{ImageMessage: msg}
	case KindVideo:
		return &waE2E.Message{VideoMessage: &waE2E.VideoMessage{
			URL: proto.String(u.URL), DirectPath: proto.String(u.DirectPath), MediaKey: u.MediaKey,
			FileEncSHA256: u.FileEncSHA256, FileSHA256: u.FileSHA256, FileLength: proto.Uint64(u.FileLength),
			Mimetype: proto.String(f.MimeType), Caption: capt,
		}}
	case KindAudio:
		return &waE2E.Message{AudioMessage: &waE2E.AudioMessage{
			URL: proto.String(u.URL), DirectPath: proto.String(u.DirectPath), MediaKey: u.MediaKey,
			FileEncSHA256: u.FileEncSHA256, FileSHA256: u.FileSHA256, FileLength: proto.Uint64(u.FileLength),
			Mimetype: proto.String(f.MimeType),
		}}
	default:
		return &waE2E.Message{DocumentMessage: &waE2E.DocumentMessage{
			URL: proto.String(u.URL), DirectPath: proto.String(u.DirectPath), MediaKey: u.MediaKey,
			FileEncSHA256: u.FileEncSHA256, FileSHA256: u.FileSHA256, FileLength: proto.Uint64(u.FileLength),
			Mimetype: proto.String(f.MimeType), FileName: proto.String(f.Name), Title: proto.String(f.Name),
			Caption: capt,
		}}
	}
}

// sendFile sends an uploaded file with the caption to one recipient. Like sendText with
// record=false, it is not added to the message feed.
func (m *Manager) sendFile(ctx context.Context, to string, f *uploadedFile, caption string) error {
	cli := m.getClient()
	if !cli.IsLoggedIn() {
		return ErrNotConnected
	}
	jid, err := m.resolveJID(ctx, cli, to)
	if err != nil {
		return err
	}
	if _, err := cli.SendMessage(ctx, jid, f.message(caption)); err != nil {
		return fmt.Errorf("kirim file: %w", err)
	}
	if f.Kind == KindAudio && caption != "" {
		if _, err := cli.SendMessage(ctx, jid, &waE2E.Message{Conversation: proto.String(caption)}); err != nil {
			return fmt.Errorf("audio terkirim, teks gagal: %w", err)
		}
	}
	return nil
}

// detectMime prefers the file extension (documents like .xlsx sniff as zip), then the
// client's hint, then content sniffing.
func detectMime(name, hint string, data []byte) string {
	for _, t := range []string{mime.TypeByExtension(strings.ToLower(filepath.Ext(name))), hint} {
		if mt, _, err := mime.ParseMediaType(t); err == nil && mt != "application/octet-stream" {
			return mt
		}
	}
	mt, _, _ := mime.ParseMediaType(http.DetectContentType(data))
	return mt
}

// attachmentKind maps a MIME type to the WhatsApp message type. Formats WhatsApp
// doesn't play inline are sent as documents.
func attachmentKind(mimeType string) AttachmentKind {
	switch mimeType {
	case "image/jpeg", "image/png":
		return KindImage
	case "video/mp4", "video/3gpp":
		return KindVideo
	case "audio/ogg", "audio/mpeg", "audio/mp4", "audio/aac", "audio/amr":
		return KindAudio
	default:
		return KindDocument
	}
}

// makeThumbnail returns a small JPEG preview and the image dimensions, or nil when the
// image can't be decoded (the message is still sent, just without a preview).
func makeThumbnail(data []byte) ([]byte, uint32, uint32) {
	src, _, err := image.Decode(bytes.NewReader(data))
	if err != nil {
		return nil, 0, 0
	}
	b := src.Bounds()
	w, h := b.Dx(), b.Dy()
	if w == 0 || h == 0 {
		return nil, 0, 0
	}
	tw, th := thumbnailSize, h*thumbnailSize/w
	if h > w {
		tw, th = w*thumbnailSize/h, thumbnailSize
	}
	tw, th = max(tw, 1), max(th, 1)
	dst := image.NewRGBA(image.Rect(0, 0, tw, th))
	for y := range th {
		for x := range tw {
			dst.Set(x, y, src.At(b.Min.X+x*w/tw, b.Min.Y+y*h/th))
		}
	}
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, dst, &jpeg.Options{Quality: 60}); err != nil {
		return nil, uint32(w), uint32(h)
	}
	return buf.Bytes(), uint32(w), uint32(h)
}
