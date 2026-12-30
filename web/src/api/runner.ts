import {configWriteOptions} from './configRevision'
/**
 * Remote build runner API — 远程构建 runner(FR-8-14 续).
 *
 * GET /api/projects/{id}/runner → { runnerServerId }
 * PUT /api/projects/{id}/runner → 同上(需 CSRF;空串 = 清,回本地构建)。
 *
 * 配了 runner 服务器 → 该项目构建下沉到该远程机执行;空 = 本地构建(默认)。
 */
import { http, type HttpOptions } from './http'


export interface RunnerConfig {
  runnerServerId: string
  resourceType: '' | 'docker' | 'eci' | 'kubernetes'
  resourceId: string
  storageMode: 'empty_dir' | 'nas'
}

export async function getRunner(projectId: string, options:HttpOptions={}): Promise<RunnerConfig> {
  return http.get<RunnerConfig>(`/api/projects/${projectId}/runner`,{...options,throwOnUnauthorized:true})
}

export async function saveRunner(projectId: string, runnerServerId: string, expectedRevision?: string, options:HttpOptions={}, resourceType: RunnerConfig['resourceType'] = '', resourceId = '', storageMode: RunnerConfig['storageMode'] = 'empty_dir'): Promise<RunnerConfig> {
  const body: { runnerServerId: string; resourceType?: RunnerConfig['resourceType']; resourceId?: string; storageMode?: RunnerConfig['storageMode'] } = { runnerServerId }
  if (resourceType || resourceId) {
    body.resourceType = resourceType
    body.resourceId = resourceId
    body.storageMode = storageMode
  }
  return http.put<RunnerConfig>(`/api/projects/${projectId}/runner`, body, configWriteOptions(expectedRevision,{...options,throwOnUnauthorized:true}))
}
