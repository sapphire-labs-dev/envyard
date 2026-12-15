package server

import (
	"crypto/rand"
	"crypto/subtle"
	"net/http"
	"strings"
	"sync"
	"time"
)

// auth knows who makes a request: by the token of an API call, or by the cookie of somebody who logged in with it.
type auth struct {
	users  map[string]User
	secure bool // the cookie only goes through HTTPS

	mu       sync.Mutex
	sessions map[string]session
}

type session struct {
	user string
	ends time.Time
}

const (
	cookieName = "envyard_session"
	lasts      = 12 * time.Hour
)

// byToken is the user of a token, or "".
func (a *auth) byToken(token string) string {
	hash, found := []byte(hashOf(token)), ""
	for name, u := range a.users {
		if subtle.ConstantTimeCompare(hash, []byte(u.Token)) == 1 {
			found = name
		}
	}
	return found
}

// user is who makes a request, or "".
func (a *auth) user(r *http.Request) string {
	if token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer "); ok {
		return a.byToken(strings.TrimSpace(token))
	}
	c, err := r.Cookie(cookieName)
	if err != nil {
		return ""
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	s, ok := a.sessions[c.Value]
	if !ok || time.Now().After(s.ends) {
		delete(a.sessions, c.Value)
		return ""
	}
	return s.user
}

func (a *auth) login(w http.ResponseWriter, token string) bool {
	user := a.byToken(strings.TrimSpace(token))
	if user == "" {
		return false
	}
	id := rand.Text()
	a.mu.Lock()
	for old, s := range a.sessions {
		if time.Now().After(s.ends) {
			delete(a.sessions, old)
		}
	}
	a.sessions[id] = session{user, time.Now().Add(lasts)}
	a.mu.Unlock()
	http.SetCookie(w, a.cookie(id, int(lasts.Seconds())))
	return true
}

func (a *auth) logout(w http.ResponseWriter, r *http.Request) {
	if c, err := r.Cookie(cookieName); err == nil {
		a.mu.Lock()
		delete(a.sessions, c.Value)
		a.mu.Unlock()
	}
	http.SetCookie(w, a.cookie("", -1))
}

func (a *auth) cookie(value string, seconds int) *http.Cookie {
	return &http.Cookie{Name: cookieName, Value: value, Path: "/", MaxAge: seconds, HttpOnly: true, Secure: a.secure, SameSite: http.SameSiteStrictMode}
}
