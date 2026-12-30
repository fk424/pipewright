package httpapi

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/huangchengsir/pipewright/internal/eciconn"
)

type eciConnectionAPI struct{ service *eciconn.Service }

func WithECIConnections(s *eciconn.Service) Option { return func(o *options) { o.eciConnections = s } }

func mountECIConnections(r chi.Router, service *eciconn.Service) {
	a := eciConnectionAPI{service}
	r.Get("/eci", a.list)
	r.Post("/eci", a.save)
	r.Delete("/eci/{id}", a.delete)
	r.Get("/eci/{id}/nas", a.nasStatus)
	r.Post("/eci/{id}/nas/mount", a.nasMount)
	r.Post("/eci/{id}/nas/unmount", a.nasUnmount)
}

func (a eciConnectionAPI) nasStatus(w http.ResponseWriter, r *http.Request) {
	status, err := a.service.NASStatus(r.Context(), chi.URLParam(r, "id"))
	if err != nil {
		writeECINASMountError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, status)
}

func (a eciConnectionAPI) nasMount(w http.ResponseWriter, r *http.Request) {
	status, err := a.service.MountNAS(r.Context(), chi.URLParam(r, "id"))
	if err != nil {
		writeECINASMountError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, status)
}

func (a eciConnectionAPI) nasUnmount(w http.ResponseWriter, r *http.Request) {
	status, err := a.service.UnmountNAS(r.Context(), chi.URLParam(r, "id"))
	if err != nil {
		writeECINASMountError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, status)
}

func writeECINASMountError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, eciconn.ErrNotFound):
		writeError(w, http.StatusNotFound, "eci_not_found", "ECI 配置不存在")
	case errors.Is(err, eciconn.ErrNASNotConfigured):
		writeError(w, http.StatusBadRequest, "nas_not_configured", "NAS 配置不完整")
	default:
		writeError(w, http.StatusInternalServerError, "nas_mount_failed", err.Error())
	}
}

func (a eciConnectionAPI) list(w http.ResponseWriter, r *http.Request) {
	if a.service == nil {
		writeError(w, 503, "internal", "ECI 服务未初始化")
		return
	}
	v, err := a.service.List(r.Context())
	if err != nil {
		writeError(w, 500, "internal", "读取 ECI 配置失败")
		return
	}
	writeJSON(w, 200, map[string]any{"items": v})
}

func (a eciConnectionAPI) save(w http.ResponseWriter, r *http.Request) {
	var v eciconn.Connection
	if json.NewDecoder(r.Body).Decode(&v) != nil {
		writeError(w, 400, "invalid_eci", "ECI 配置无效")
		return
	}
	out, err := a.service.Save(r.Context(), v)
	if err != nil {
		writeError(w, 400, "invalid_eci", "ECI 配置无效")
		return
	}
	writeJSON(w, 200, out)
}

func (a eciConnectionAPI) delete(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Revision int64 `json:"revision"`
	}
	if json.NewDecoder(r.Body).Decode(&body) != nil {
		writeError(w, 400, "invalid_eci", "版本号无效")
		return
	}
	if err := a.service.Delete(r.Context(), chi.URLParam(r, "id"), body.Revision); err != nil {
		writeError(w, 409, "eci_conflict", "ECI 配置已变更或不存在")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
