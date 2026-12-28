import { http, type HttpOptions } from './http'

export interface DockerConnection {
  id: string
  name: string
  endpoint: string
  enabled: boolean
  default: boolean
  revision: number
  createdAt: number
  updatedAt: number
}

export interface DockerConnectionInput {
  id?: string
  name: string
  endpoint: string
  enabled: boolean
  default: boolean
  revision?: number
}

export interface DockerTestResult {
  ok: boolean
  version?: string
  platform?: string
  error?: string
}

export async function listDockerConnections(options: HttpOptions = {}): Promise<DockerConnection[]> {
  const response = await http.get<{ items: DockerConnection[] }>('/api/docker', {
    ...options,
    throwOnUnauthorized: true,
  })
  return response.items
}

export function saveDockerConnection(input: DockerConnectionInput, options: HttpOptions = {}): Promise<DockerConnection> {
  return http.post<DockerConnection>('/api/docker', input, { ...options, throwOnUnauthorized: true })
}

export function deleteDockerConnection(id: string, revision: number, options: HttpOptions = {}): Promise<void> {
  return http.delete<void>(`/api/docker/${id}`, {
    ...options,
    body: JSON.stringify({ revision }),
    throwOnUnauthorized: true,
  })
}

export function testDockerConnection(id: string, input: DockerConnectionInput, options: HttpOptions = {}): Promise<DockerTestResult> {
  return http.post<DockerTestResult>(`/api/docker/${id}/test`, input, { ...options, throwOnUnauthorized: true })
}
