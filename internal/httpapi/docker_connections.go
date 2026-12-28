package httpapi

import (
	"encoding/json"
	"net/http"
	"os/exec"
	"strings"

	"github.com/go-chi/chi/v5"
	"github.com/huangchengsir/pipewright/internal/dockerconn"
)

type dockerConnectionAPI struct{ service *dockerconn.Service }

func WithDockerConnections(s *dockerconn.Service) Option {
	return func(o *options) { o.dockerConnections = s }
}

func mountDockerConnections(r chi.Router, service *dockerconn.Service) {
	a := dockerConnectionAPI{service}
	r.Get("/docker", a.list)
	r.Post("/docker", a.save)
	r.Delete("/docker/{id}", a.delete)
	r.Post("/docker/{id}/test", a.test)
}
func (a dockerConnectionAPI) list(w http.ResponseWriter, r *http.Request) {
	if a.service == nil {
		writeError(w, 503, "internal", "Docker 服务未初始化")
		return
	}
	v, e := a.service.List(r.Context())
	if e != nil {
		writeError(w, 500, "internal", "读取 Docker 配置失败")
		return
	}
	writeJSON(w, 200, map[string]any{"items": v})
}
func (a dockerConnectionAPI) save(w http.ResponseWriter, r *http.Request) {
	var v dockerconn.Connection
	if json.NewDecoder(r.Body).Decode(&v) != nil {
		writeError(w, 400, "invalid_docker", "Docker 配置无效")
		return
	}
	out, e := a.service.Save(r.Context(), v)
	if e != nil {
		writeError(w, 400, "invalid_docker", "Docker 配置无效")
		return
	}
	writeJSON(w, 200, out)
}
func (a dockerConnectionAPI) delete(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Revision int64 `json:"revision"`
	}
	if json.NewDecoder(r.Body).Decode(&body) != nil {
		writeError(w, 400, "invalid_docker", "版本号无效")
		return
	}
	if e := a.service.Delete(r.Context(), chi.URLParam(r, "id"), body.Revision); e != nil {
		writeError(w, 409, "docker_conflict", "Docker 配置已变更或不存在")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
func (a dockerConnectionAPI) test(w http.ResponseWriter, r *http.Request) {
	var v dockerconn.Connection
	if json.NewDecoder(r.Body).Decode(&v) != nil || strings.TrimSpace(v.Endpoint) == "" {
		writeError(w, 400, "invalid_docker", "Docker 地址无效")
		return
	}
	out, e := exec.CommandContext(r.Context(), "docker", "--host", v.Endpoint, "version", "--format", "{{.Server.Version}}|{{.Server.Os}}/{{.Server.Arch}}").CombinedOutput()
	if e != nil {
		msg := strings.TrimSpace(string(out))
		if msg == "" {
			msg = e.Error()
		}
		writeJSON(w, 200, map[string]any{"ok": false, "error": msg})
		return
	}
	parts := strings.SplitN(strings.TrimSpace(string(out)), "|", 2)
	platform := ""
	if len(parts) > 1 {
		platform = parts[1]
	}
	writeJSON(w, 200, map[string]any{"ok": true, "version": parts[0], "platform": platform})
}
