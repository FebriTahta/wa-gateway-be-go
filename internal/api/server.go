// Package api exposes the WhatsApp manager over a small JSON + SSE HTTP API.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"whatsapp-whatsmeow/backend/internal/wa"
)

type Server struct {
	wa          *wa.Manager
	corsOrigins []string
}

func NewServer(m *wa.Manager, corsOrigins []string) *Server {
	return &Server{wa: m, corsOrigins: corsOrigins}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /api/status", s.status)
	mux.HandleFunc("POST /api/login", s.login)
	mux.HandleFunc("POST /api/pair-phone", s.pairPhone)
	mux.HandleFunc("POST /api/logout", s.logout)
	mux.HandleFunc("GET /api/messages", s.messages)
	mux.HandleFunc("POST /api/send", s.send)
	mux.HandleFunc("GET /api/events", s.events)
	mux.HandleFunc("GET /api/broadcasts", s.listBroadcasts)
	mux.HandleFunc("POST /api/broadcasts", s.createBroadcast)
	mux.HandleFunc("GET /api/broadcasts/{id}", s.getBroadcast)
	mux.HandleFunc("POST /api/broadcasts/{id}/{action}", s.controlBroadcast)
	return s.cors(mux)
}

func (s *Server) status(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.wa.State())
}

func (s *Server) login(w http.ResponseWriter, r *http.Request) {
	if err := s.wa.Login(); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusAccepted, s.wa.State())
}

func (s *Server) pairPhone(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Phone string `json:"phone"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, errors.New("body JSON tidak valid"))
		return
	}
	code, err := s.wa.PairPhone(body.Phone)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"code": code})
}

func (s *Server) logout(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	if err := s.wa.Logout(ctx); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, s.wa.State())
}

// messages returns the buffered messages. With ?since=<unix ms> only messages at or after
// that moment are returned, so clients can skip history from before they opened.
func (s *Server) messages(w http.ResponseWriter, r *http.Request) {
	var since time.Time
	if v := r.URL.Query().Get("since"); v != "" {
		ms, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			writeError(w, http.StatusBadRequest, errors.New("parameter 'since' harus unix milidetik"))
			return
		}
		since = time.UnixMilli(ms)
	}
	writeJSON(w, http.StatusOK, s.wa.Messages(since))
}

func (s *Server) send(w http.ResponseWriter, r *http.Request) {
	var body struct {
		To      string `json:"to"`
		Message string `json:"message"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, errors.New("body JSON tidak valid"))
		return
	}
	if strings.TrimSpace(body.To) == "" || strings.TrimSpace(body.Message) == "" {
		writeError(w, http.StatusBadRequest, errors.New("field 'to' dan 'message' wajib diisi"))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	msg, err := s.wa.SendText(ctx, body.To, body.Message)
	if err != nil {
		code := http.StatusBadGateway
		if errors.Is(err, wa.ErrNotConnected) {
			code = http.StatusServiceUnavailable
		}
		writeError(w, code, err)
		return
	}
	writeJSON(w, http.StatusOK, msg)
}

func (s *Server) listBroadcasts(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.wa.Broadcasts())
}

func (s *Server) createBroadcast(w http.ResponseWriter, r *http.Request) {
	var body struct {
		// Plain numbers, and/or recipients with personalisation variables.
		To         []string            `json:"to"`
		Recipients []wa.RecipientInput `json:"recipients"`
		Message    string              `json:"message"`
		wa.BroadcastSettings
	}
	// Plain JSON, or multipart/form-data with the same JSON in field "data" plus a "file".
	var file *wa.File
	if strings.HasPrefix(r.Header.Get("Content-Type"), "multipart/form-data") {
		var err error
		if file, err = readMultipartBroadcast(w, r, &body); err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
	} else if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, errors.New("body JSON tidak valid"))
		return
	}
	targets := body.Recipients
	for _, to := range body.To {
		targets = append(targets, wa.RecipientInput{To: to})
	}
	// Uploading the file to WhatsApp happens before the response; stay under a typical
	// reverse proxy's 60 s read timeout.
	ctx, cancel := context.WithTimeout(r.Context(), 50*time.Second)
	defer cancel()
	b, err := s.wa.StartBroadcast(ctx, body.Message, targets, body.BroadcastSettings, file)
	switch {
	case errors.Is(err, wa.ErrNotConnected):
		writeError(w, http.StatusServiceUnavailable, err)
	case errors.Is(err, wa.ErrBroadcastActive):
		writeError(w, http.StatusConflict, err)
	case err != nil:
		writeError(w, http.StatusBadRequest, err)
	default:
		writeJSON(w, http.StatusAccepted, b)
	}
}

// readMultipartBroadcast decodes the "data" JSON field into body and returns the optional
// "file" field.
func readMultipartBroadcast(w http.ResponseWriter, r *http.Request, body any) (*wa.File, error) {
	r.Body = http.MaxBytesReader(w, r.Body, wa.MaxAttachmentBytes+8<<20)
	if err := r.ParseMultipartForm(32 << 20); err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			return nil, fmt.Errorf("ukuran file maksimal %d MB", wa.MaxAttachmentBytes>>20)
		}
		return nil, errors.New("form upload tidak valid")
	}
	defer r.MultipartForm.RemoveAll()
	if err := json.Unmarshal([]byte(r.FormValue("data")), body); err != nil {
		return nil, errors.New("field 'data' harus berisi JSON yang valid")
	}
	f, hdr, err := r.FormFile("file")
	if errors.Is(err, http.ErrMissingFile) {
		return nil, nil
	}
	if err != nil {
		return nil, errors.New("file tidak bisa dibaca")
	}
	defer f.Close()
	if hdr.Size > wa.MaxAttachmentBytes {
		return nil, fmt.Errorf("ukuran file maksimal %d MB", wa.MaxAttachmentBytes>>20)
	}
	data, err := io.ReadAll(f)
	if err != nil {
		return nil, errors.New("file tidak bisa dibaca")
	}
	return &wa.File{Name: hdr.Filename, MimeType: hdr.Header.Get("Content-Type"), Data: data}, nil
}

func (s *Server) getBroadcast(w http.ResponseWriter, r *http.Request) {
	b, ok := s.wa.BroadcastDetail(r.PathValue("id"))
	if !ok {
		writeError(w, http.StatusNotFound, errors.New("broadcast tidak ditemukan"))
		return
	}
	writeJSON(w, http.StatusOK, b)
}

// controlBroadcast handles POST /api/broadcasts/{id}/pause|resume|cancel.
func (s *Server) controlBroadcast(w http.ResponseWriter, r *http.Request) {
	b, err := s.wa.ControlBroadcast(r.PathValue("id"), r.PathValue("action"))
	if err != nil {
		code := http.StatusBadRequest
		if errors.Is(err, wa.ErrNotConnected) {
			code = http.StatusServiceUnavailable
		}
		writeError(w, code, err)
		return
	}
	writeJSON(w, http.StatusOK, b)
}

// events streams state changes and incoming messages as Server-Sent Events.
func (s *Server) events(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, errors.New("streaming tidak didukung"))
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	ch := s.wa.Subscribe()
	defer s.wa.Unsubscribe(ch)

	writeEvent(w, wa.Event{Type: "state", Data: s.wa.State()})
	flusher.Flush()

	ping := time.NewTicker(20 * time.Second)
	defer ping.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case ev := <-ch:
			writeEvent(w, ev)
			flusher.Flush()
		case <-ping.C:
			fmt.Fprint(w, ": ping\n\n")
			flusher.Flush()
		}
	}
}

func (s *Server) cors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		for _, o := range s.corsOrigins {
			if o == "*" || o == origin {
				w.Header().Set("Access-Control-Allow-Origin", origin)
				w.Header().Set("Vary", "Origin")
				w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
				w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
				break
			}
		}
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func writeEvent(w http.ResponseWriter, ev wa.Event) {
	data, _ := json.Marshal(ev.Data)
	fmt.Fprintf(w, "event: %s\ndata: %s\n\n", ev.Type, data)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, err error) {
	writeJSON(w, code, map[string]string{"error": err.Error()})
}
