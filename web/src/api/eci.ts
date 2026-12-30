import { http, type HttpOptions } from './http'

export interface ECIConnection {
  id: string
  name: string
  region: string
  credentialId: string
  vpcId: string
  vswitchId: string
  securityGroupId: string
  nasFileSystemId: string
  nasMountTargetDomain: string
  nasRootPath: string
  nasMountPath: string
  revision: number
}

export interface ECIConnectionInput {
  id?: string
  name: string
  region: string
  credentialId: string
  vpcId: string
  vswitchId: string
  securityGroupId: string
  nasFileSystemId: string
  nasMountTargetDomain: string
  nasRootPath: string
  nasMountPath: string
  revision?: number
}

export async function listECIConnections(options: HttpOptions = {}): Promise<ECIConnection[]> {
  const response = await http.get<{ items: ECIConnection[] }>('/api/eci', { ...options, throwOnUnauthorized: true })
  return response.items
}

export function saveECIConnection(input: ECIConnectionInput, options: HttpOptions = {}): Promise<ECIConnection> {
  return http.post<ECIConnection>('/api/eci', input, { ...options, throwOnUnauthorized: true })
}

export function deleteECIConnection(id: string, revision: number, options: HttpOptions = {}): Promise<void> {
  return http.delete<void>(`/api/eci/${id}`, { ...options, body: JSON.stringify({ revision }), throwOnUnauthorized: true })
}

export interface ECINASMountStatus { mounted: boolean; path: string; source?: string }

export function getECINASStatus(id: string, options: HttpOptions = {}): Promise<ECINASMountStatus> {
  return http.get<ECINASMountStatus>(`/api/eci/${id}/nas`, { ...options, throwOnUnauthorized: true })
}

export function mountECINAS(id: string, options: HttpOptions = {}): Promise<ECINASMountStatus> {
  return http.post<ECINASMountStatus>(`/api/eci/${id}/nas/mount`, {}, { ...options, throwOnUnauthorized: true })
}

export function unmountECINAS(id: string, options: HttpOptions = {}): Promise<ECINASMountStatus> {
  return http.post<ECINASMountStatus>(`/api/eci/${id}/nas/unmount`, {}, { ...options, throwOnUnauthorized: true })
}
