package eciconn

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/huangchengsir/pipewright/internal/configstate"
	"github.com/huangchengsir/pipewright/internal/store"
	"github.com/huangchengsir/pipewright/internal/vault"
)

var (
	ErrInvalid  = errors.New("eci connection: invalid input")
	ErrNotFound = errors.New("eci connection: not found")
	ErrConflict = errors.New("eci connection: revision conflict")
)

type Connection struct {
	ID                   string `json:"id"`
	Name                 string `json:"name"`
	Region               string `json:"region"`
	CredentialID         string `json:"credentialId"`
	VPCID                string `json:"vpcId"`
	VSwitchID            string `json:"vswitchId"`
	SecurityGroupID      string `json:"securityGroupId"`
	NASFileSystemID      string `json:"nasFileSystemId"`
	NASMountTargetDomain string `json:"nasMountTargetDomain"`
	NASRootPath          string `json:"nasRootPath"`
	NASMountPath         string `json:"nasMountPath"`
	Revision             int64  `json:"revision"`
	CreatedAt            int64  `json:"createdAt"`
	UpdatedAt            int64  `json:"updatedAt"`
}

type Service struct {
	db    *sql.DB
	vault vault.Vault
}

const internalNASRoot = "/mnt/pipewright-nas"

func InternalNASMountPath(id string) string { return internalNASRoot + "/" + id }

func New(db *sql.DB, credentials ...vault.Vault) *Service {
	var v vault.Vault
	if len(credentials) > 0 {
		v = credentials[0]
	}
	return &Service{db: db, vault: v}
}

func (s *Service) List(ctx context.Context) ([]Connection, error) {
	rows, err := configstate.Queryer(ctx, s.db).QueryContext(ctx, `SELECT id,name,region,credential_id,vpc_id,vswitch_id,security_group_id,nas_file_system_id,nas_mount_target_domain,nas_root_path,nas_mount_path,revision,created_at,updated_at FROM eci_connections ORDER BY name,id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Connection{}
	for rows.Next() {
		var c Connection
		if err := rows.Scan(&c.ID, &c.Name, &c.Region, &c.CredentialID, &c.VPCID, &c.VSwitchID, &c.SecurityGroupID, &c.NASFileSystemID, &c.NASMountTargetDomain, &c.NASRootPath, &c.NASMountPath, &c.Revision, &c.CreatedAt, &c.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func (s *Service) Save(ctx context.Context, c Connection) (Connection, error) {
	c.Name = strings.TrimSpace(c.Name)
	c.Region = strings.TrimSpace(c.Region)
	c.CredentialID = strings.TrimSpace(c.CredentialID)
	c.VPCID = strings.TrimSpace(c.VPCID)
	c.VSwitchID = strings.TrimSpace(c.VSwitchID)
	c.SecurityGroupID = strings.TrimSpace(c.SecurityGroupID)
	c.NASFileSystemID = strings.TrimSpace(c.NASFileSystemID)
	c.NASMountTargetDomain = strings.TrimSpace(c.NASMountTargetDomain)
	c.NASRootPath = strings.TrimSpace(c.NASRootPath)
	c.NASMountPath = strings.TrimSpace(c.NASMountPath)
	if c.NASRootPath == "" {
		c.NASRootPath = "/"
	}
	if c.NASMountPath == "" {
		c.NASMountPath = "/mnt/nas"
	}
	if c.Name == "" || len(c.Name) > 120 || c.Region == "" || len(c.Region) > 120 || c.CredentialID == "" || c.VPCID == "" || c.VSwitchID == "" || c.SecurityGroupID == "" || len(c.NASRootPath) > 512 || len(c.NASMountPath) > 512 {
		return Connection{}, ErrInvalid
	}
	if s.vault == nil {
		return Connection{}, ErrInvalid
	}
	credentials, err := vault.WithContext(ctx, s.vault).List()
	if err != nil {
		return Connection{}, err
	}
	validCredential := false
	for _, credential := range credentials {
		if credential.ID == c.CredentialID && credential.Type == vault.TypeCloud && credential.Provider == vault.ProviderAliyun {
			validCredential = true
			break
		}
	}
	if !validCredential {
		return Connection{}, ErrInvalid
	}
	isNew := c.ID == ""
	if isNew {
		c.ID = "eci_" + uuid.NewString()
		c.Revision = 1
	} else if c.Revision < 1 {
		return Connection{}, ErrInvalid
	}
	now := time.Now().UnixMilli()
	c.UpdatedAt = now
	if c.CreatedAt == 0 {
		c.CreatedAt = now
	}
	q := configstate.Queryer(ctx, s.db)
	if isNew {
		_, err := q.ExecContext(ctx, store.InsertSQL(store.DialectOf(s.db), "eci_connections", []string{"id", "name", "region", "credential_id", "vpc_id", "vswitch_id", "security_group_id", "nas_file_system_id", "nas_mount_target_domain", "nas_root_path", "nas_mount_path", "revision", "created_at", "updated_at"}, []string{"?", "?", "?", "?", "?", "?", "?", "?", "?", "?", "?", "?", "?", "?"}, []string{"id"}, []string{"name", "region", "credential_id", "vpc_id", "vswitch_id", "security_group_id", "nas_file_system_id", "nas_mount_target_domain", "nas_root_path", "nas_mount_path", "revision", "updated_at"}), c.ID, c.Name, c.Region, c.CredentialID, c.VPCID, c.VSwitchID, c.SecurityGroupID, c.NASFileSystemID, c.NASMountTargetDomain, c.NASRootPath, c.NASMountPath, c.Revision, c.CreatedAt, c.UpdatedAt)
		if err != nil {
			return Connection{}, err
		}
	} else {
		result, err := q.ExecContext(ctx, `UPDATE eci_connections SET name=?,region=?,credential_id=?,vpc_id=?,vswitch_id=?,security_group_id=?,nas_file_system_id=?,nas_mount_target_domain=?,nas_root_path=?,nas_mount_path=?,revision=?,updated_at=? WHERE id=? AND revision=?`, c.Name, c.Region, c.CredentialID, c.VPCID, c.VSwitchID, c.SecurityGroupID, c.NASFileSystemID, c.NASMountTargetDomain, c.NASRootPath, c.NASMountPath, c.Revision+1, c.UpdatedAt, c.ID, c.Revision)
		if err != nil {
			return Connection{}, err
		}
		n, _ := result.RowsAffected()
		if n != 1 {
			return Connection{}, ErrConflict
		}
		c.Revision++
	}
	return c, nil
}

func (s *Service) Delete(ctx context.Context, id string, revision int64) error {
	if id == "" || revision < 1 {
		return ErrInvalid
	}
	r, err := configstate.Queryer(ctx, s.db).ExecContext(ctx, `DELETE FROM eci_connections WHERE id=? AND revision=?`, id, revision)
	if err != nil {
		return err
	}
	n, _ := r.RowsAffected()
	if n != 1 {
		return ErrConflict
	}
	return nil
}
