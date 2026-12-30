package api

import (
	"context"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/dialogbrain/signal-bridge/internal/session"
	"github.com/dialogbrain/signal-bridge/internal/signal"
)

// callerStallsAfter is how long a caller may take nothing of a file.
const callerStallsAfter = time.Minute

// Media fetches the files accounts have received. A *session.Manager does.
type Media interface {
	OpenMedia(ctx context.Context, accountID, ref string) (*signal.MediaFile, error)
}

func (s *server) mediaRoutes() {
	s.mux.HandleFunc("GET /accounts/{id}/media/{ref}", s.serveMedia)
	s.handle("POST /accounts/{id}/send-media", func(w http.ResponseWriter, r *http.Request) (any, error) {
		var body struct {
			envelope
			writing
			Files []session.File `json:"files"`
		}
		if err := read(w, r, &body); err != nil {
			return nil, err
		}
		if len(body.Files) == 0 {
			return nil, &refusal{http.StatusBadRequest, "bad_files", "files is missing: 1 to 10 of them"}
		}
		req := body.addTo(body.request(session.KindMessage))
		req.Files = body.Files
		return s.send(r, req)
	})
}

func (s *server) serveMedia(w http.ResponseWriter, r *http.Request) {
	// Fetching the file can take longer than a request may take to arrive.
	_ = http.NewResponseController(w).SetReadDeadline(time.Time{})
	file, err := s.Media.OpenMedia(r.Context(), r.PathValue("id"), r.PathValue("ref"))
	if err != nil {
		fail(w, err)
		return
	}
	defer file.Close()
	w.Header().Set("Content-Type", file.ContentType)
	w.Header().Set("Content-Length", strconv.FormatInt(file.Size, 10))
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
	if stream(w, file, s.stall) != nil {
		// The error can have addresses in it. The caller sees that bytes are missing.
		s.Log.Warn().Msg("An answer with a file was cut")
	}
}

// stream writes an answer to a caller who may be as slow as they like, but has to take
// something within each time of stall.
func stream(w http.ResponseWriter, from io.Reader, stall time.Duration) error {
	conn := http.NewResponseController(w)
	chunk := make([]byte, 32<<10)
	for {
		n, err := from.Read(chunk)
		if n > 0 {
			_ = conn.SetWriteDeadline(time.Now().Add(stall))
			if _, err := w.Write(chunk[:n]); err != nil {
				return err
			}
		}
		if err == io.EOF {
			return nil // net/http takes the limit off for the next answer
		} else if err != nil {
			return err
		}
	}
}
