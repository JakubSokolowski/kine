package savescum

import (
	"bytes"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

var (
	mu           sync.Mutex
	fd           *os.File
	inited       bool
	bridgeURL    string
	seenCov      = map[string]struct{}{}
	seenExplore  = map[string]struct{}{}
	seenAlwaysOk = map[string]struct{}{}
	httpClient   = &http.Client{Timeout: 2 * time.Second}
)

func initLocked() {
	if inited {
		return
	}
	inited = true
	bridgeURL = strings.TrimRight(os.Getenv("SAVESCUM_BRIDGE_URL"), "/")
	path := os.Getenv("SAVESCUM_CHANNEL_PATH")
	if path == "" {
		path = "/dev/savescum"
	}
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err == nil {
		fd = f
	}
}

func sanitize(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	lastUnderscore := false
	for i := 0; i < len(s) && b.Len() < 120; i++ {
		c := s[i]
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
			c == '_' || c == '.' || c == ':' || c == '/' || c == '-'
		if ok {
			b.WriteByte(c)
			lastUnderscore = false
		} else if !lastUnderscore {
			b.WriteByte('_')
			lastUnderscore = true
		}
	}
	out := strings.Trim(b.String(), "_")
	if out == "" {
		return "unknown"
	}
	return out
}

func writeLine(line string, urgent bool) {
	mu.Lock()
	initLocked()
	bURL := bridgeURL
	f := fd
	mu.Unlock()

	if urgent && bURL != "" {
		req, err := http.NewRequest(http.MethodPost, bURL+"/sdk", bytes.NewBufferString(line+"\n"))
		if err == nil {
			req.Header.Set("Content-Type", "text/plain")
			resp, err := httpClient.Do(req)
			if err == nil {
				_ = resp.Body.Close()
				if resp.StatusCode >= 200 && resp.StatusCode < 300 {
					return
				}
			}
		}
	}
	if f != nil {
		_, _ = f.WriteString(line + "\n")
	}
}

func Cov(edge string) {
	clean := sanitize(edge)
	mu.Lock()
	initLocked()
	if fd == nil && bridgeURL == "" {
		mu.Unlock()
		return
	}
	if _, ok := seenCov[clean]; ok {
		mu.Unlock()
		return
	}
	seenCov[clean] = struct{}{}
	mu.Unlock()
	writeLine("sdk cov edge="+clean, false)
}

func Explore(id, key string) {
	cid := sanitize(id)
	ckey := sanitize(key)
	comp := cid + "=" + ckey
	mu.Lock()
	initLocked()
	if fd == nil && bridgeURL == "" {
		mu.Unlock()
		return
	}
	if _, ok := seenExplore[comp]; ok {
		mu.Unlock()
		return
	}
	seenExplore[comp] = struct{}{}
	mu.Unlock()
	writeLine(fmt.Sprintf("sdk explore id=%s key=%s", cid, ckey), false)
}

func Always(id string, ok bool, detail string) {
	cid := sanitize(id)
	mu.Lock()
	initLocked()
	if fd == nil && bridgeURL == "" {
		mu.Unlock()
		return
	}
	if ok {
		if _, seen := seenAlwaysOk[cid]; seen {
			mu.Unlock()
			return
		}
		seenAlwaysOk[cid] = struct{}{}
		mu.Unlock()
		writeLine("sdk always id="+cid+" ok=true", false)
		return
	}
	mu.Unlock()
	if detail != "" {
		writeLine("sdk always id="+cid+" ok=false detail="+sanitize(detail), true)
	} else {
		writeLine("sdk always id="+cid+" ok=false", true)
	}
}
