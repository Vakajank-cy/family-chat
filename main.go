// Family Chat: a small private chat server for a home network. Everything stays in one folder on this computer.
package main

import (
	"crypto/rand"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"golang.org/x/crypto/bcrypt"
	"rsc.io/qr"
)

//go:embed web
var web embed.FS

const maxUpload = 40 << 20

type User struct {
	ID    int              `json:"id"`
	Name  string           `json:"name"`
	Color int              `json:"color"`
	Admin bool             `json:"admin"`
	Gone  bool             `json:"gone,omitempty"`
	Hash  []byte           `json:"hash"`
	Read  map[string]int64 `json:"read"`
}

// Room 1 is everyone. A direct chat has DM set and exactly two members.
type Room struct {
	ID      int    `json:"id"`
	Name    string `json:"name"`
	DM      bool   `json:"dm,omitempty"`
	All     bool   `json:"all,omitempty"`
	Members []int  `json:"members"`
}

type File struct {
	ID   string `json:"id"`
	Kind string `json:"kind"` // image, audio, file
	Type string `json:"type"`
	Name string `json:"name"`
	Size int64  `json:"size"`
	W    int    `json:"w,omitempty"`
	H    int    `json:"h,omitempty"`
	by   int
}

type Msg struct {
	ID      int64            `json:"id"`
	Room    int              `json:"room"`
	From    int              `json:"from"`
	At      int64            `json:"at"`
	Text    string           `json:"text,omitempty"`
	Reply   int64            `json:"reply,omitempty"`
	File    *File            `json:"file,omitempty"`
	React   map[string][]int `json:"react,omitempty"`
	Deleted bool             `json:"deleted,omitempty"`
}

type Store struct {
	Code     string         `json:"code"`
	Users    []*User        `json:"users"`
	Rooms    []*Room        `json:"rooms"`
	Sessions map[string]int `json:"sessions"` // sha256 of the cookie -> user
}

type conn struct {
	ws   *websocket.Conn
	user int
	sess string
	out  chan []byte
	once sync.Once
}

func (c *conn) close() { c.once.Do(func() { c.ws.Close() }) }

type Server struct {
	sync.Mutex
	dir   string
	st    Store
	byID  map[int64]*Msg
	rooms map[int][]*Msg
	files map[string]*File // uploaded, not sent yet, or attached to a message
	where map[string]int   // file -> room it was sent to
	next  int64
	log   *os.File
	conns map[*conn]bool
	fails map[string][]time.Time
	url   string
}

func token(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		log.Fatal(err)
	}
	return hex.EncodeToString(b)
}

func newCode() string {
	const abc = "ABCDEFGHJKMNPQRSTUVWXYZ23456789"
	out := make([]byte, 0, 8)
	b := make([]byte, 1)
	for len(out) < 8 {
		if _, err := rand.Read(b); err != nil {
			log.Fatal(err)
		}
		if int(b[0]) < 256-256%len(abc) {
			out = append(out, abc[int(b[0])%len(abc)])
		}
	}
	return string(out)
}

func sum(s string) string { h := sha256.Sum256([]byte(s)); return hex.EncodeToString(h[:]) }

// ---- storage

func (s *Server) save() {
	b, err := json.MarshalIndent(s.st, "", " ")
	if err == nil {
		tmp := filepath.Join(s.dir, "family.tmp")
		if err = os.WriteFile(tmp, b, 0o600); err == nil {
			err = os.Rename(tmp, filepath.Join(s.dir, "family.json"))
		}
	}
	if err != nil {
		log.Println("Could not save:", err)
	}
}

// A changed message is written again; when loading, the last line with an id wins.
func (s *Server) write(m *Msg) error {
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	_, err = s.log.Write(append(b, '\n'))
	return err
}

func (s *Server) load() error {
	if err := os.MkdirAll(filepath.Join(s.dir, "files"), 0o700); err != nil {
		return err
	}
	s.byID, s.rooms, s.files, s.where = map[int64]*Msg{}, map[int][]*Msg{}, map[string]*File{}, map[string]int{}
	s.conns, s.fails = map[*conn]bool{}, map[string][]time.Time{}
	b, err := os.ReadFile(filepath.Join(s.dir, "family.json"))
	if err == nil {
		if err = json.Unmarshal(b, &s.st); err != nil {
			return fmt.Errorf("family.json is damaged: %w", err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if s.st.Sessions == nil {
		s.st.Sessions = map[string]int{}
	}
	if s.st.Code == "" {
		s.st.Code = newCode()
	}
	if len(s.st.Rooms) == 0 {
		s.st.Rooms = []*Room{{ID: 1, All: true, Members: []int{}}}
	}
	path := filepath.Join(s.dir, "messages.jsonl")
	if f, err := os.Open(path); err == nil {
		d := json.NewDecoder(f)
		for {
			m := &Msg{}
			if err := d.Decode(m); err != nil {
				if !errors.Is(err, io.EOF) {
					log.Println("The last message was cut off and is skipped")
				}
				break
			}
			if old := s.byID[m.ID]; old != nil {
				*old = *m
			} else {
				s.byID[m.ID] = m
				s.rooms[m.Room] = append(s.rooms[m.Room], m)
			}
			if m.ID > s.next {
				s.next = m.ID
			}
		}
		f.Close()
	}
	for _, m := range s.byID {
		if m.File != nil {
			s.files[m.File.ID], s.where[m.File.ID] = m.File, m.Room
		}
	}
	// Rewrite the history without the old versions of changed messages.
	all := make([]*Msg, 0, len(s.byID))
	for _, m := range s.byID {
		all = append(all, m)
	}
	sort.Slice(all, func(a, b int) bool { return all[a].ID < all[b].ID })
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	e := json.NewEncoder(f)
	for _, m := range all {
		if err := e.Encode(m); err != nil {
			f.Close()
			return err
		}
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	s.log, err = os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	return err
}

// ---- people and rooms

func (s *Server) user(id int) *User {
	for _, u := range s.st.Users {
		if u.ID == id && !u.Gone {
			return u
		}
	}
	return nil
}

func (s *Server) room(id int) *Room {
	for _, r := range s.st.Rooms {
		if r.ID == id {
			return r
		}
	}
	return nil
}

func (r *Room) has(u int) bool {
	if r == nil {
		return false
	}
	if r.All {
		return true
	}
	for _, m := range r.Members {
		if m == u {
			return true
		}
	}
	return false
}

func (s *Server) who(r *http.Request) (*User, string) {
	c, err := r.Cookie("family")
	if err != nil {
		return nil, ""
	}
	h := sum(c.Value)
	id, ok := s.st.Sessions[h]
	if !ok {
		return nil, ""
	}
	return s.user(id), h
}

type userView struct {
	ID     int    `json:"id"`
	Name   string `json:"name"`
	Color  int    `json:"color"`
	Admin  bool   `json:"admin"`
	Gone   bool   `json:"gone"`
	Online bool   `json:"online"`
}

func (s *Server) people() []userView {
	on := map[int]bool{}
	for c := range s.conns {
		on[c.user] = true
	}
	l := []userView{}
	for _, u := range s.st.Users {
		l = append(l, userView{u.ID, u.Name, u.Color, u.Admin, u.Gone, on[u.ID] && !u.Gone})
	}
	return l
}

type roomView struct {
	Room
	Last   *Msg `json:"last,omitempty"`
	Unread int  `json:"unread"`
}

func (s *Server) view(u *User) map[string]any {
	l := []roomView{}
	for _, r := range s.st.Rooms {
		if !r.has(u.ID) {
			continue
		}
		v := roomView{Room: *r}
		ms, read := s.rooms[r.ID], u.Read[strconv.Itoa(r.ID)]
		if len(ms) > 0 {
			v.Last = ms[len(ms)-1]
		}
		for i := len(ms) - 1; i >= 0 && ms[i].ID > read; i-- {
			if ms[i].From != u.ID && !ms[i].Deleted {
				v.Unread++
			}
		}
		l = append(l, v)
	}
	return map[string]any{"me": u.ID, "users": s.people(), "rooms": l, "code": s.st.Code, "url": s.url}
}

func (s *Server) emit(ok func(user int) bool, v any) {
	b, err := json.Marshal(v)
	if err != nil {
		return
	}
	for c := range s.conns {
		if ok(c.user) {
			select {
			case c.out <- b:
			default:
				c.close()
			}
		}
	}
}

func everyone(int) bool { return true }

// ---- requests

type req struct {
	Name, Password, Code, Text, Emoji, File string
	Room, User                              int
	ID, Reply                               int64
	Members                                 []int
}

type fail struct {
	code int
	msg  string
}

var emojis = map[string]bool{"❤️": true, "😂": true, "👍": true, "😮": true, "😢": true, "🎉": true}

func clean(v string, n int) string {
	r := []rune(strings.Join(strings.Fields(v), " "))
	if len(r) > n {
		r = r[:n]
	}
	return strings.TrimSpace(string(r))
}

func ip(r *http.Request) string {
	h, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return h
}

// slow stops guessing of passwords and codes: 8 wrong tries, then a 5 minute rest.
func (s *Server) slow(key string) bool {
	keep := s.fails[key][:0]
	for _, t := range s.fails[key] {
		if time.Since(t) < 5*time.Minute {
			keep = append(keep, t)
		}
	}
	if len(keep) == 0 {
		delete(s.fails, key)
	} else {
		s.fails[key] = keep
	}
	return len(keep) >= 8
}

func (s *Server) signIn(w http.ResponseWriter, u *User) {
	t := token(32)
	s.st.Sessions[sum(t)] = u.ID
	s.save()
	http.SetCookie(w, &http.Cookie{Name: "family", Value: t, Path: "/", HttpOnly: true, SameSite: http.SameSiteStrictMode, MaxAge: 400 * 24 * 3600})
}

func (s *Server) create(name string, hash []byte, admin bool) (*User, *fail) {
	name = clean(name, 24)
	if name == "" {
		return nil, &fail{400, "name"}
	}
	id := 1
	used := map[int]int{}
	for _, u := range s.st.Users {
		if !u.Gone && strings.EqualFold(u.Name, name) {
			return nil, &fail{409, "taken"}
		}
		if u.ID >= id {
			id = u.ID + 1
		}
		used[u.Color]++
	}
	color := 0
	for c := 1; c < 10; c++ {
		if used[c] < used[color] {
			color = c
		}
	}
	u := &User{ID: id, Name: name, Color: color, Admin: admin, Hash: hash, Read: map[string]int64{"1": s.next}}
	s.st.Users = append(s.st.Users, u)
	return u, nil
}

func (s *Server) enter(w http.ResponseWriter, r *http.Request, how string, q req) *fail {
	if how != "login" && len([]rune(q.Password)) < 6 {
		return &fail{400, "short"}
	}
	if len(q.Password) > 72 {
		return &fail{400, "long"}
	}
	key := ip(r)
	s.Lock()
	if s.slow(key) {
		s.Unlock()
		return &fail{429, "slow"}
	}
	bad := func(msg string) *fail {
		s.Lock()
		s.fails[key] = append(s.fails[key], time.Now())
		s.Unlock()
		return &fail{403, msg}
	}
	if how == "login" {
		var u *User
		for _, x := range s.st.Users {
			if !x.Gone && strings.EqualFold(x.Name, clean(q.Name, 24)) {
				u = x
			}
		}
		hash := []byte("$2a$10$7EqJtq98hPqEX7fNZaFWoOhi5L5xKp9ZQyG2n0t8xk0eYxN5y5v5K") // same work when the name is unknown
		if u != nil {
			hash = u.Hash
		}
		s.Unlock()
		if err := bcrypt.CompareHashAndPassword(hash, []byte(q.Password)); err != nil || u == nil {
			return bad("wrong")
		}
		s.Lock()
		defer s.Unlock()
		s.signIn(w, u)
		return nil
	}
	first := len(s.st.Users) == 0
	code := s.st.Code
	s.Unlock()
	if how == "setup" {
		if !first {
			return &fail{403, "done"}
		}
		if a := net.ParseIP(key); a == nil || !a.IsLoopback() {
			return &fail{403, "here"}
		}
	} else if first || !strings.EqualFold(strings.ReplaceAll(strings.TrimSpace(q.Code), "-", ""), code) {
		return bad("code")
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(q.Password), 11)
	if err != nil {
		return &fail{500, "error"}
	}
	s.Lock()
	defer s.Unlock()
	if how == "setup" && len(s.st.Users) > 0 {
		return &fail{403, "done"}
	}
	u, f := s.create(q.Name, hash, how == "setup")
	if f != nil {
		return f
	}
	s.signIn(w, u)
	s.emit(everyone, map[string]any{"t": "users", "users": s.people()})
	return nil
}

func (s *Server) addRoom(r *Room) *Room {
	for _, x := range s.st.Rooms {
		if x.ID >= r.ID {
			r.ID = x.ID + 1
		}
	}
	s.st.Rooms = append(s.st.Rooms, r)
	s.save()
	s.emit(r.has, map[string]any{"t": "room", "room": r})
	return r
}

func (s *Server) dropFile(id string) {
	delete(s.files, id)
	delete(s.where, id)
	_ = os.Remove(filepath.Join(s.dir, "files", id))
}

// act runs one request of a signed-in user; the server is locked.
func (s *Server) act(u *User, sess, what string, q req) (any, *fail) {
	ok := map[string]bool{"ok": true}
	switch what {
	case "me":
		return s.view(u), nil
	case "logout":
		delete(s.st.Sessions, sess)
		s.save()
		for c := range s.conns {
			if c.sess == sess {
				c.close()
			}
		}
		return ok, nil
	case "messages":
		if !s.room(q.Room).has(u.ID) {
			return nil, &fail{404, "room"}
		}
		ms := s.rooms[q.Room]
		end := len(ms)
		if q.ID > 0 {
			end = sort.Search(len(ms), func(i int) bool { return ms[i].ID >= q.ID })
		}
		start := end - 60
		if start < 0 {
			start = 0
		}
		read := map[int]int64{}
		for _, x := range s.st.Users {
			if !x.Gone && x.ID != u.ID {
				read[x.ID] = x.Read[strconv.Itoa(q.Room)]
			}
		}
		return map[string]any{"list": append([]*Msg{}, ms[start:end]...), "more": start > 0, "read": read}, nil
	case "send":
		r := s.room(q.Room)
		if !r.has(u.ID) {
			return nil, &fail{404, "room"}
		}
		m := &Msg{Room: r.ID, From: u.ID, At: time.Now().UnixMilli(), Text: strings.TrimSpace(q.Text)}
		if len([]rune(m.Text)) > 4000 {
			return nil, &fail{400, "long"}
		}
		if q.File != "" {
			f := s.files[q.File]
			if _, sent := s.where[q.File]; f == nil || f.by != u.ID || sent {
				return nil, &fail{400, "file"}
			}
			m.File = f
		}
		if m.Text == "" && m.File == nil {
			return nil, &fail{400, "empty"}
		}
		if o := s.byID[q.Reply]; o != nil && o.Room == r.ID {
			m.Reply = o.ID
		}
		s.next++
		m.ID = s.next
		if err := s.write(m); err != nil {
			return nil, &fail{500, "disk"}
		}
		if m.File != nil {
			s.where[m.File.ID] = r.ID
		}
		s.byID[m.ID] = m
		s.rooms[r.ID] = append(s.rooms[r.ID], m)
		u.Read[strconv.Itoa(r.ID)] = m.ID
		s.emit(r.has, map[string]any{"t": "msg", "msg": m})
		return m, nil
	case "react", "delete":
		m := s.byID[q.ID]
		if m == nil || m.Deleted || !s.room(m.Room).has(u.ID) {
			return nil, &fail{404, "message"}
		}
		if what == "delete" {
			if m.From != u.ID {
				return nil, &fail{403, "not yours"}
			}
			if m.File != nil {
				s.dropFile(m.File.ID)
			}
			m.Text, m.File, m.React, m.Deleted = "", nil, nil, true
		} else {
			if !emojis[q.Emoji] {
				return nil, &fail{400, "emoji"}
			}
			next, had := []int{}, false
			for _, x := range m.React[q.Emoji] {
				if x == u.ID {
					had = true
				} else {
					next = append(next, x)
				}
			}
			if !had {
				next = append(next, u.ID)
			}
			if m.React == nil {
				m.React = map[string][]int{}
			}
			m.React[q.Emoji] = next
			if len(next) == 0 {
				delete(m.React, q.Emoji)
			}
		}
		if err := s.write(m); err != nil {
			return nil, &fail{500, "disk"}
		}
		s.emit(s.room(m.Room).has, map[string]any{"t": "edit", "msg": m})
		return ok, nil
	case "read":
		r := s.room(q.Room)
		k := strconv.Itoa(q.Room)
		if r.has(u.ID) && q.ID > u.Read[k] && q.ID <= s.next {
			u.Read[k] = q.ID
			s.emit(r.has, map[string]any{"t": "read", "room": r.ID, "user": u.ID, "id": q.ID})
		}
		return ok, nil
	case "dm":
		if s.user(q.User) == nil || q.User == u.ID {
			return nil, &fail{404, "user"}
		}
		for _, r := range s.st.Rooms {
			if r.DM && r.has(u.ID) && r.has(q.User) {
				return r, nil
			}
		}
		return s.addRoom(&Room{DM: true, Members: []int{u.ID, q.User}}), nil
	case "group":
		name, members := clean(q.Name, 40), []int{u.ID}
		for _, x := range q.Members {
			if s.user(x) != nil && !(&Room{Members: members}).has(x) {
				members = append(members, x)
			}
		}
		if name == "" || len(members) < 2 {
			return nil, &fail{400, "group"}
		}
		return s.addRoom(&Room{Name: name, Members: members}), nil
	case "leave":
		r := s.room(q.Room)
		if !r.has(u.ID) || r.All || r.DM {
			return nil, &fail{400, "room"}
		}
		left := []int{}
		for _, x := range r.Members {
			if x != u.ID {
				left = append(left, x)
			}
		}
		r.Members = left
		s.save()
		s.emit(func(x int) bool { return x == u.ID || r.has(x) }, map[string]any{"t": "room", "room": r})
		return ok, nil
	case "remove", "newcode":
		if !u.Admin {
			return nil, &fail{403, "admin"}
		}
		if what == "newcode" {
			s.st.Code = newCode()
			s.save()
			return map[string]string{"code": s.st.Code}, nil
		}
		x := s.user(q.User)
		if x == nil || x.ID == u.ID {
			return nil, &fail{404, "user"}
		}
		x.Gone, x.Hash = true, nil
		for k, id := range s.st.Sessions {
			if id == x.ID {
				delete(s.st.Sessions, k)
			}
		}
		s.save()
		for c := range s.conns {
			if c.user == x.ID {
				c.close()
			}
		}
		s.emit(everyone, map[string]any{"t": "users", "users": s.people()})
		return ok, nil
	}
	return nil, &fail{404, "unknown"}
}

func (s *Server) api(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	reply := func(v any, f *fail) {
		w.Header().Set("Content-Type", "application/json")
		if f != nil {
			w.WriteHeader(f.code)
			v = map[string]string{"error": f.msg}
		}
		_ = json.NewEncoder(w).Encode(v)
	}
	// JSON only: another website cannot send this without asking the browser first.
	if r.Method != http.MethodPost || !strings.HasPrefix(r.Header.Get("Content-Type"), "application/json") {
		reply(nil, &fail{400, "bad request"})
		return
	}
	var q req
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&q); err != nil {
		reply(nil, &fail{400, "bad request"})
		return
	}
	what := strings.TrimPrefix(r.URL.Path, "/api/")
	if what == "setup" || what == "join" || what == "login" {
		if f := s.enter(w, r, what, q); f != nil {
			reply(nil, f)
			return
		}
		reply(map[string]bool{"ok": true}, nil)
		return
	}
	s.Lock()
	defer s.Unlock()
	u, sess := s.who(r)
	if u == nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(401)
		_ = json.NewEncoder(w).Encode(map[string]bool{"setup": len(s.st.Users) == 0})
		return
	}
	reply(s.act(u, sess, what, q))
}

var audioType = regexp.MustCompile(`^(audio/(webm|ogg|mp4|mpeg|aac|wav|x-wav|x-m4a|m4a|3gpp|amr|flac)|video/(webm|mp4|3gpp))$`)

func (s *Server) upload(w http.ResponseWriter, r *http.Request) {
	s.Lock()
	u, _ := s.who(r)
	s.Unlock()
	if u == nil || r.Method != http.MethodPost || r.Header.Get("X-Family") == "" {
		http.Error(w, "no", http.StatusForbidden)
		return
	}
	q := r.URL.Query()
	f := &File{ID: token(16), Kind: "file", Type: "application/octet-stream", Name: clean(filepath.Base(strings.ReplaceAll(q.Get("name"), "\\", "/")), 120), by: u.ID}
	path := filepath.Join(s.dir, "files", f.ID)
	out, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		http.Error(w, "disk", 500)
		return
	}
	body := http.MaxBytesReader(w, r.Body, maxUpload)
	head := make([]byte, 512)
	n, err := io.ReadFull(body, head)
	if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
		err = nil
	}
	if err == nil {
		if _, err = out.Write(head[:n]); err == nil {
			var m int64
			m, err = io.Copy(out, body)
			f.Size = int64(n) + m
		}
	}
	if e := out.Close(); err == nil {
		err = e
	}
	if err != nil || f.Size == 0 {
		_ = os.Remove(path)
		http.Error(w, "upload", 400)
		return
	}
	mime := strings.TrimSpace(strings.Split(r.Header.Get("Content-Type"), ";")[0])
	switch t := http.DetectContentType(head[:n]); {
	case t == "image/jpeg" || t == "image/png" || t == "image/gif" || t == "image/webp":
		f.Kind, f.Type = "image", t
		f.W, _ = strconv.Atoi(q.Get("w"))
		f.H, _ = strconv.Atoi(q.Get("h"))
	case q.Get("kind") == "audio" && audioType.MatchString(mime):
		f.Kind, f.Type = "audio", mime
	}
	s.Lock()
	s.files[f.ID] = f
	s.Unlock()
	time.AfterFunc(time.Hour, func() { // never sent: throw it away
		s.Lock()
		if _, sent := s.where[f.ID]; !sent {
			s.dropFile(f.ID)
		}
		s.Unlock()
	})
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(f)
}

func (s *Server) file(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/file/")
	s.Lock()
	u, _ := s.who(r)
	f := s.files[id]
	rm, sent := s.where[id]
	ok := u != nil && f != nil && ((sent && s.room(rm).has(u.ID)) || (!sent && f.by == u.ID))
	s.Unlock()
	if !ok {
		http.NotFound(w, r)
		return
	}
	fd, err := os.Open(filepath.Join(s.dir, "files", f.ID))
	if err != nil {
		http.NotFound(w, r)
		return
	}
	defer fd.Close()
	h := w.Header()
	h.Set("Content-Type", f.Type)
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Content-Security-Policy", "default-src 'none'; sandbox")
	h.Set("Cache-Control", "private, max-age=31536000, immutable")
	if f.Kind == "file" {
		h.Set("Content-Disposition", "attachment")
	}
	http.ServeContent(w, r, "", time.Time{}, fd)
}

var upgrader = websocket.Upgrader{} // same-origin only by default

func (s *Server) ws(w http.ResponseWriter, r *http.Request) {
	s.Lock()
	u, sess := s.who(r)
	s.Unlock()
	if u == nil {
		http.Error(w, "sign in", http.StatusUnauthorized)
		return
	}
	k, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	c := &conn{ws: k, user: u.ID, sess: sess, out: make(chan []byte, 128)}
	go func() {
		t := time.NewTicker(20 * time.Second)
		defer t.Stop()
		defer c.close()
		for {
			select {
			case b, ok := <-c.out:
				if !ok {
					return
				}
				_ = k.SetWriteDeadline(time.Now().Add(10 * time.Second))
				if k.WriteMessage(websocket.TextMessage, b) != nil {
					return
				}
			case <-t.C:
				if k.WriteControl(websocket.PingMessage, nil, time.Now().Add(5*time.Second)) != nil {
					return
				}
			}
		}
	}()
	s.Lock()
	s.conns[c] = true
	s.emit(everyone, map[string]any{"t": "users", "users": s.people()})
	s.Unlock()
	k.SetReadLimit(1024)
	alive := func() { _ = k.SetReadDeadline(time.Now().Add(50 * time.Second)) }
	alive()
	k.SetPongHandler(func(string) error { alive(); return nil })
	for {
		var m struct {
			Typing int `json:"typing"`
		}
		if err := k.ReadJSON(&m); err != nil {
			break
		}
		alive()
		s.Lock()
		if rm := s.room(m.Typing); rm.has(c.user) {
			s.emit(func(x int) bool { return x != c.user && rm.has(x) }, map[string]any{"t": "typing", "room": rm.ID, "user": c.user})
		}
		s.Unlock()
	}
	c.close()
	s.Lock()
	delete(s.conns, c)
	close(c.out)
	s.emit(everyone, map[string]any{"t": "users", "users": s.people()})
	s.save() // also keeps what has been read
	s.Unlock()
}

func lanIP() string {
	// No packet is sent: this only asks the system which address it would use.
	if c, err := net.Dial("udp", "192.0.2.1:9"); err == nil {
		defer c.Close()
		if a := c.LocalAddr().(*net.UDPAddr).IP; !a.IsLoopback() {
			return a.String()
		}
	}
	return "127.0.0.1"
}

func (s *Server) qr(w http.ResponseWriter, r *http.Request) {
	s.Lock()
	u, _ := s.who(r)
	text := s.url + "/#" + s.st.Code
	s.Unlock()
	code, err := qr.Encode(text, qr.M)
	if u == nil || err != nil {
		http.NotFound(w, r)
		return
	}
	n := code.Size + 6
	w.Header().Set("Content-Type", "image/svg+xml")
	w.Header().Set("Cache-Control", "no-store")
	fmt.Fprintf(w, `<svg xmlns="http://www.w3.org/2000/svg" viewBox="-3 -3 %d %d" shape-rendering="crispEdges"><path fill="#fff" d="M-3-3h%dv%dh-%dz"/><path d="`, n, n, n, n, n)
	for y := 0; y < code.Size; y++ {
		for x := 0; x < code.Size; x++ {
			if code.Black(x, y) {
				fmt.Fprintf(w, "M%d %dh1v1h-1z", x, y)
			}
		}
	}
	fmt.Fprint(w, `"/></svg>`)
}

func dataDir() string {
	if d := os.Getenv("FAMILY_CHAT_DATA"); d != "" {
		return d
	}
	base, err := os.UserConfigDir()
	if err != nil {
		base = "."
	}
	return filepath.Join(base, "Family Chat")
}

func openBrowser(url string) {
	switch runtime.GOOS {
	case "windows":
		_ = exec.Command("rundll32", "url.dll,FileProtocolHandler", url).Start()
	case "darwin":
		_ = exec.Command("open", url).Start()
	default:
		_ = exec.Command("xdg-open", url).Start()
	}
}

func main() {
	const port = 8094 // fixed, so the family's bookmarks keep working
	ln, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	if err != nil {
		fmt.Println("Family Chat is already running, or another program uses port 8094.")
		openBrowser(fmt.Sprintf("http://localhost:%d", port))
		time.Sleep(4 * time.Second)
		return
	}
	s := &Server{dir: dataDir(), url: fmt.Sprintf("http://%s:%d", lanIP(), port)}
	if err := s.load(); err != nil {
		log.Fatal(err)
	}
	s.save()
	mux := http.NewServeMux()
	kinds := map[string]string{".html": "text/html; charset=utf-8", ".js": "text/javascript; charset=utf-8", ".css": "text/css; charset=utf-8"}
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		name := strings.TrimPrefix(r.URL.Path, "/")
		if name == "" {
			name = "index.html"
		}
		b, err := web.ReadFile("web/" + name)
		if err != nil {
			http.Redirect(w, r, "/", http.StatusFound)
			return
		}
		w.Header().Set("Content-Type", kinds[filepath.Ext(name)])
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("X-Frame-Options", "DENY")
		_, _ = w.Write(b)
	})
	mux.HandleFunc("/api/", s.api)
	mux.HandleFunc("/upload", s.upload)
	mux.HandleFunc("/file/", s.file)
	mux.HandleFunc("/qr.svg", s.qr)
	mux.HandleFunc("/ws", s.ws)
	fmt.Printf("\n  FAMILY CHAT\n\n  Phones / telefonai / телефоны: %s\n  Data / duomenys / данные:      %s\n\n  Keep this window open. Neuždaryk šio lango. Не закрывайте это окно.\n\n", s.url, s.dir)
	if os.Getenv("NO_BROWSER") == "" {
		openBrowser(fmt.Sprintf("http://localhost:%d", port))
	}
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	log.Fatal(srv.Serve(ln))
}
