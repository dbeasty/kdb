package control

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/limidus/kdb/go/kdb/auth"
)

// UsersScope is the resource user administration is authorized against: a deployment grants
// "admin:users" to whoever may create users, change roles and issue tokens.
//
// Separate from AdminScope on purpose. "admin:control" is what lets someone read the dashboard,
// and a grant that reads settings should not also be a grant that mints credentials.
const UsersScope = "users"

// UserAdmin is the registry the control plane administers. *auth.RegistryAuthStore implements it;
// nil when the process runs without --rbac, and the endpoints then say there is no registry.
type UserAdmin interface {
	ListUsers() ([]auth.UserRecord, error)
	GetUser(id string) (*auth.UserRecord, error)
	CreateUser(id, password string, roles []string) error
	DeleteUser(id string) error
	SetPassword(id, password string) error
	AssignRole(id, role string) error
	RevokeRole(id, role string) error
	GrantsByRole() (map[string][]string, error)
	CreateRole(name string, grants []string) error
	UpdateGrants(name string, grants []string) error
	DeleteRole(name string) error
	ListTokens() ([]auth.TokenRecord, error)
	CreateToken(user, label string, ttl time.Duration) (string, auth.TokenRecord, error)
	RevokeToken(id string) error
}

// grantKinds are the kinds registryAuthorizer ever checks. A grant of any other kind would be
// stored and never match anything, which reads as access granted and is not.
var grantKinds = map[string]bool{
	"read": true, "write": true, "sync": true, "sync_pull": true, "sync_push": true,
	"resolve": true, "admin": true,
}

const (
	maxNameLen     = 128
	minPasswordLen = 8
	maxPasswordLen = 1024
	maxTokenTTL    = 10 * 365 * 24 * time.Hour
)

type usersHandler func(http.ResponseWriter, *http.Request, auth.Principal, UserAdmin)

// usersScoped wraps a user-administration handler: authenticate, require a registry, refuse a
// change on a read-only control plane, then authorize against UsersScope.
func (s *Server) usersScoped(h usersHandler, write bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		principal, ok := s.authenticate(w, r)
		if !ok {
			return
		}
		if s.opts.Users == nil {
			writeError(w, http.StatusConflict, "rbac_disabled",
				"this server runs without --rbac, so it has no users to administer: every "+
					"credential is accepted. Start it with --rbac to manage users, roles and tokens.")
			return
		}
		if write && !s.opts.AllowWrites {
			writeError(w, http.StatusForbidden, "read_only",
				"this control plane is read-only; start the service with --control-write to "+
					"change users, roles or tokens")
			return
		}
		if !s.authorize(w, r, principal, auth.AdminAction{Scope: UsersScope}) {
			return
		}
		h(w, r, principal, s.opts.Users)
	})
}

func (s *Server) can(r *http.Request, principal auth.Principal, action auth.Action) bool {
	return s.authEngine().Authorizer().Authorize(r.Context(), principal, action) == nil
}

// GET /v1/auth/whoami - who the caller is and which parts of the control plane they may use. Any
// authenticated caller may ask: it reports only their own identity.
func (s *Server) handleWhoami(w http.ResponseWriter, r *http.Request) {
	principal, ok := s.authenticate(w, r)
	if !ok {
		return
	}
	roles := make([]string, 0, len(principal.Roles))
	for role := range principal.Roles {
		roles = append(roles, role)
	}
	sort.Strings(roles)
	writeJSON(w, http.StatusOK, map[string]any{
		"id":            principal.ID,
		"roles":         roles,
		"rbac":          s.opts.Users != nil,
		"writesEnabled": s.opts.AllowWrites,
		"mcpEnabled":    s.opts.ServeMCP,
		"can": map[string]bool{
			"control": s.can(r, principal, auth.AdminAction{Scope: AdminScope}),
			"users":   s.opts.Users != nil && s.can(r, principal, auth.AdminAction{Scope: UsersScope}),
		},
	})
}

func (s *Server) handleListUsers(w http.ResponseWriter, _ *http.Request, _ auth.Principal, reg UserAdmin) {
	users, err := reg.ListUsers()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "registry_failed", err.Error())
		return
	}
	tokens, err := reg.ListTokens()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "registry_failed", err.Error())
		return
	}
	live := map[string]int{}
	now := s.opts.Now()
	for _, t := range tokens {
		if tokenState(t, now) == "active" {
			live[t.User]++
		}
	}
	type user struct {
		ID           string   `json:"id"`
		Roles        []string `json:"roles"`
		ActiveTokens int      `json:"activeTokens"`
	}
	out := make([]user, 0, len(users))
	for _, u := range users {
		roles := append([]string{}, u.Roles...)
		sort.Strings(roles)
		// The hash and salt stay behind: this is the only place a UserRecord is serialized for a
		// client, and it is copied field by field so a field added to the record is not exposed
		// by default.
		out = append(out, user{ID: u.ID, Roles: roles, ActiveTokens: live[u.ID]})
	}
	writeJSON(w, http.StatusOK, map[string]any{"users": out})
}

func (s *Server) handleCreateUser(w http.ResponseWriter, r *http.Request, principal auth.Principal, reg UserAdmin) {
	var req struct {
		ID       string   `json:"id"`
		Password string   `json:"password"`
		Roles    []string `json:"roles"`
	}
	if !readBody(w, r, &req) {
		return
	}
	if msg := validName("user id", req.ID); msg != "" {
		writeError(w, http.StatusBadRequest, "bad_request", msg)
		return
	}
	if msg := validPassword(req.Password); msg != "" {
		writeError(w, http.StatusBadRequest, "bad_request", msg)
		return
	}
	if !s.rolesExist(w, reg, req.Roles) {
		return
	}
	if err := reg.CreateUser(req.ID, req.Password, req.Roles); err != nil {
		writeRegistryError(w, err)
		return
	}
	s.logf("kdb: control: %s created user %q roles=%v", principal.ID, req.ID, req.Roles)
	writeJSON(w, http.StatusCreated, map[string]any{"id": req.ID, "roles": req.Roles})
}

func (s *Server) handleDeleteUser(w http.ResponseWriter, r *http.Request, principal auth.Principal, reg UserAdmin) {
	id := r.PathValue("id")
	if id == principal.ID {
		writeError(w, http.StatusConflict, "self_lockout",
			"you are signed in as this user. Removing your own account would lock you out; "+
				"have another administrator do it.")
		return
	}
	if err := reg.DeleteUser(id); err != nil {
		writeRegistryError(w, err)
		return
	}
	s.logf("kdb: control: %s removed user %q", principal.ID, id)
	writeJSON(w, http.StatusOK, map[string]any{
		"id": id, "removed": true,
		"note": "The user's access tokens were revoked with it. Connections this user already has " +
			"open stay open until they close; every new connection and request is refused.",
	})
}

func (s *Server) handleSetPassword(w http.ResponseWriter, r *http.Request, principal auth.Principal, reg UserAdmin) {
	var req struct {
		Password string `json:"password"`
	}
	if !readBody(w, r, &req) {
		return
	}
	if msg := validPassword(req.Password); msg != "" {
		writeError(w, http.StatusBadRequest, "bad_request", msg)
		return
	}
	id := r.PathValue("id")
	if err := reg.SetPassword(id, req.Password); err != nil {
		writeRegistryError(w, err)
		return
	}
	s.logf("kdb: control: %s set the password of user %q", principal.ID, id)
	writeJSON(w, http.StatusOK, map[string]any{"id": id, "passwordSet": true})
}

func (s *Server) handleAssignRole(w http.ResponseWriter, r *http.Request, principal auth.Principal, reg UserAdmin) {
	id, role := r.PathValue("id"), r.PathValue("role")
	if !s.rolesExist(w, reg, []string{role}) {
		return
	}
	if err := reg.AssignRole(id, role); err != nil {
		writeRegistryError(w, err)
		return
	}
	s.logf("kdb: control: %s assigned role %q to user %q", principal.ID, role, id)
	writeJSON(w, http.StatusOK, map[string]any{"id": id, "role": role, "assigned": true})
}

func (s *Server) handleRevokeRole(w http.ResponseWriter, r *http.Request, principal auth.Principal, reg UserAdmin) {
	id, role := r.PathValue("id"), r.PathValue("role")
	if id == principal.ID {
		if !s.keepsUserAdmin(w, reg, principal, func(roles map[string]struct{}, _ map[string][]string) {
			delete(roles, role)
		}) {
			return
		}
	}
	if err := reg.RevokeRole(id, role); err != nil {
		writeRegistryError(w, err)
		return
	}
	s.logf("kdb: control: %s revoked role %q from user %q", principal.ID, role, id)
	writeJSON(w, http.StatusOK, map[string]any{"id": id, "role": role, "revoked": true})
}

func (s *Server) handleListRoles(w http.ResponseWriter, _ *http.Request, _ auth.Principal, reg UserAdmin) {
	grants, err := reg.GrantsByRole()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "registry_failed", err.Error())
		return
	}
	users, err := reg.ListUsers()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "registry_failed", err.Error())
		return
	}
	holders := map[string][]string{}
	for _, u := range users {
		for _, role := range u.Roles {
			holders[role] = append(holders[role], u.ID)
		}
	}
	type role struct {
		Name   string   `json:"name"`
		Grants []string `json:"grants"`
		Users  []string `json:"users"`
	}
	out := make([]role, 0, len(grants))
	for name, gs := range grants {
		out = append(out, role{Name: name, Grants: append([]string{}, gs...), Users: append([]string{}, holders[name]...)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	kinds := make([]string, 0, len(grantKinds))
	for k := range grantKinds {
		kinds = append(kinds, k)
	}
	sort.Strings(kinds)
	writeJSON(w, http.StatusOK, map[string]any{"roles": out, "grantKinds": kinds})
}

// PUT /v1/auth/roles/{name} - create the role, or replace its grants.
func (s *Server) handlePutRole(w http.ResponseWriter, r *http.Request, principal auth.Principal, reg UserAdmin) {
	var req struct {
		Grants []string `json:"grants"`
	}
	if !readBody(w, r, &req) {
		return
	}
	name := r.PathValue("name")
	if msg := validName("role name", name); msg != "" {
		writeError(w, http.StatusBadRequest, "bad_request", msg)
		return
	}
	grants := make([]string, 0, len(req.Grants))
	for _, g := range req.Grants {
		g = strings.TrimSpace(g)
		kind := auth.PermissionKind(g)
		if !grantKinds[kind] || len(g) == len(kind)+1 {
			writeError(w, http.StatusBadRequest, "bad_grant",
				"malformed grant "+quote(g)+": want kind:pattern, where kind is one of read, write, "+
					"sync, sync_pull, sync_push, resolve or admin - for example read:app/* or admin:control")
			return
		}
		grants = append(grants, g)
	}
	existing, err := reg.GrantsByRole()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "registry_failed", err.Error())
		return
	}
	_, exists := existing[name]
	if exists {
		if !s.keepsUserAdmin(w, reg, principal, func(_ map[string]struct{}, all map[string][]string) {
			all[name] = grants
		}) {
			return
		}
		err = reg.UpdateGrants(name, grants)
	} else {
		err = reg.CreateRole(name, grants)
	}
	if err != nil {
		writeRegistryError(w, err)
		return
	}
	s.logf("kdb: control: %s set role %q grants=%v", principal.ID, name, grants)
	writeJSON(w, http.StatusOK, map[string]any{"name": name, "grants": grants, "created": !exists})
}

func (s *Server) handleDeleteRole(w http.ResponseWriter, r *http.Request, principal auth.Principal, reg UserAdmin) {
	name := r.PathValue("name")
	users, err := reg.ListUsers()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "registry_failed", err.Error())
		return
	}
	var holders []string
	for _, u := range users {
		for _, role := range u.Roles {
			if role == name {
				holders = append(holders, u.ID)
			}
		}
	}
	if len(holders) > 0 {
		// A deleted role stays named on its users and grants nothing; recreating it later would
		// hand those users whatever the new role grants. Revoking first makes that a decision.
		writeErrorWithDetail(w, http.StatusConflict, "role_in_use",
			"this role is still assigned; revoke it from its users first", map[string]any{"users": holders})
		return
	}
	if err := reg.DeleteRole(name); err != nil {
		writeRegistryError(w, err)
		return
	}
	s.logf("kdb: control: %s removed role %q", principal.ID, name)
	writeJSON(w, http.StatusOK, map[string]any{"name": name, "removed": true})
}

type tokenView struct {
	TokenID   string `json:"tokenId"`
	User      string `json:"user"`
	Label     string `json:"label,omitempty"`
	CreatedAt string `json:"createdAt"`
	ExpiresAt string `json:"expiresAt,omitempty"`
	State     string `json:"state"`
}

func tokenState(t auth.TokenRecord, now time.Time) string {
	if t.Revoked {
		return "revoked"
	}
	if t.ExpiresAt != "" {
		if exp, err := time.Parse(time.RFC3339, t.ExpiresAt); err != nil || !now.Before(exp) {
			return "expired"
		}
	}
	return "active"
}

// viewToken leaves the secret digest behind, for the reason handleListUsers leaves the hash.
func viewToken(t auth.TokenRecord, now time.Time) tokenView {
	return tokenView{TokenID: t.TokenID, User: t.User, Label: t.Label, CreatedAt: t.CreatedAt,
		ExpiresAt: t.ExpiresAt, State: tokenState(t, now)}
}

func (s *Server) handleListTokens(w http.ResponseWriter, _ *http.Request, _ auth.Principal, reg UserAdmin) {
	tokens, err := reg.ListTokens()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "registry_failed", err.Error())
		return
	}
	out := make([]tokenView, 0, len(tokens))
	for _, t := range tokens {
		out = append(out, viewToken(t, s.opts.Now()))
	}
	writeJSON(w, http.StatusOK, map[string]any{"tokens": out})
}

func (s *Server) handleCreateToken(w http.ResponseWriter, r *http.Request, principal auth.Principal, reg UserAdmin) {
	var req struct {
		User       string `json:"user"`
		Label      string `json:"label"`
		TTLSeconds int64  `json:"ttlSeconds"`
	}
	if !readBody(w, r, &req) {
		return
	}
	if req.User == "" {
		writeError(w, http.StatusBadRequest, "bad_request", `"user" is required`)
		return
	}
	if len(req.Label) > 200 {
		writeError(w, http.StatusBadRequest, "bad_request", "label must be at most 200 characters")
		return
	}
	ttl := time.Duration(req.TTLSeconds) * time.Second
	if req.TTLSeconds < 0 || ttl > maxTokenTTL {
		writeError(w, http.StatusBadRequest, "bad_request", "ttlSeconds must be between 0 (until revoked) and ten years")
		return
	}
	token, rec, err := reg.CreateToken(req.User, req.Label, ttl)
	if err != nil {
		writeRegistryError(w, err)
		return
	}
	s.logf("kdb: control: %s created token %s for user %q", principal.ID, rec.TokenID, req.User)
	writeJSON(w, http.StatusCreated, map[string]any{
		"token":  token,
		"record": viewToken(rec, s.opts.Now()),
		"note":   "This is the only time the token is shown. The server keeps a digest of it, not the token.",
	})
}

func (s *Server) handleRevokeToken(w http.ResponseWriter, r *http.Request, principal auth.Principal, reg UserAdmin) {
	id := r.PathValue("id")
	if err := reg.RevokeToken(id); err != nil {
		writeRegistryError(w, err)
		return
	}
	s.logf("kdb: control: %s revoked token %s", principal.ID, id)
	writeJSON(w, http.StatusOK, map[string]any{"tokenId": id, "revoked": true})
}

// keepsUserAdmin reports whether the caller would still be able to administer users after edit is
// applied to their roles and to the registry's grants, and answers 409 if not.
//
// The last administrator removing their own access leaves a registry nobody can change without
// stopping the service. Another administrator can still do it to them, which is the intended way
// to take the access away.
func (s *Server) keepsUserAdmin(w http.ResponseWriter, reg UserAdmin, principal auth.Principal,
	edit func(roles map[string]struct{}, grants map[string][]string)) bool {
	grants, err := reg.GrantsByRole()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "registry_failed", err.Error())
		return false
	}
	roles := make(map[string]struct{}, len(principal.Roles))
	for role := range principal.Roles {
		roles[role] = struct{}{}
	}
	edit(roles, grants)
	after := auth.Principal{ID: principal.ID, Roles: roles}
	if auth.PrincipalHasPermission(after, grants, "admin", auth.NewResourcePath(UsersScope, "")) {
		return true
	}
	writeError(w, http.StatusConflict, "self_lockout",
		"this change would take away your own permission to administer users (admin:"+UsersScope+
			"). Have another administrator make it, or grant yourself that permission through another role first.")
	return false
}

func (s *Server) rolesExist(w http.ResponseWriter, reg UserAdmin, roles []string) bool {
	if len(roles) == 0 {
		return true
	}
	grants, err := reg.GrantsByRole()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "registry_failed", err.Error())
		return false
	}
	for _, role := range roles {
		if _, ok := grants[role]; !ok {
			writeError(w, http.StatusNotFound, "unknown_role", "there is no role called "+quote(role)+"; create it first")
			return false
		}
	}
	return true
}

func readBody(w http.ResponseWriter, r *http.Request, into any) bool {
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(into); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "could not read request body: "+err.Error())
		return false
	}
	return true
}

func writeRegistryError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, auth.ErrUserNotFound), errors.Is(err, auth.ErrRoleNotFound), errors.Is(err, auth.ErrTokenNotFound):
		writeError(w, http.StatusNotFound, "not_found", err.Error())
	case errors.Is(err, auth.ErrUserAlreadyExists), errors.Is(err, auth.ErrRoleAlreadyExists):
		writeError(w, http.StatusConflict, "already_exists", err.Error())
	case errors.Is(err, context.Canceled):
		writeError(w, http.StatusServiceUnavailable, "cancelled", err.Error())
	default:
		writeError(w, http.StatusInternalServerError, "registry_failed", err.Error())
	}
}

// validName checks a new user id or role name. The set is narrow on purpose: a ':' would split a
// "user:password" credential in the wrong place, a '/' would not survive a URL path, and anything
// outside printable ASCII invites two names that look the same.
func validName(what, name string) string {
	if name == "" {
		return what + " is required"
	}
	if len(name) > maxNameLen {
		return what + " must be at most 128 characters"
	}
	for _, c := range name {
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9',
			c == '.', c == '_', c == '-', c == '@':
		default:
			return what + " may use letters, digits and . _ - @ only"
		}
	}
	return ""
}

func validPassword(password string) string {
	if len(password) < minPasswordLen {
		return "password must be at least 8 characters"
	}
	if len(password) > maxPasswordLen {
		return "password must be at most 1024 characters"
	}
	if auth.IsAccessToken(password) {
		// The authenticator reads any secret with this prefix as an access token, so such a
		// password could never be used to sign in.
		return "password must not start with " + auth.TokenPrefix
	}
	return ""
}

func quote(s string) string { return `"` + s + `"` }
