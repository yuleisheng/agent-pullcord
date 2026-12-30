import { randomUUID } from 'node:crypto'
import { parsePublicUrl } from '../config.ts'
import { parseTaskJson } from '../task-json.ts'

export const DEFAULT_URL = 'http://127.0.0.1:7337'

type WriteBody = Record<string, unknown> & { request_id?: string; epoch?: number }

export class CliError extends Error {
  readonly code: string
  readonly status?: number
  readonly requestId?: string
  readonly epoch?: number

  constructor(code: string, message: string, status?: number, write?: WriteBody) {
    super(message)
    this.code = code
    this.status = status
    this.requestId = write?.request_id
    this.epoch = write?.epoch
  }
}

export function invalid(message: string): never {
  throw new CliError('invalid_argument', message)
}

export function hubUrl(value = process.env.PULLCORD_URL ?? DEFAULT_URL): URL {
  try {
    const url = parsePublicUrl(value)
    url.pathname = url.pathname.replace(/\/*$/, '/')
    return url
  } catch (error) {
    invalid(error instanceof Error ? error.message : 'Use a valid hub URL.')
  }
}

export type Claim = { id: number; epoch: number }
export type ClaimSelector = { queue: string; labels?: Record<string, string> } | { id: number }

export class Client {
  readonly #url = hubUrl()
  readonly #key = process.env.PULLCORD_KEY

  async request<T>(path: string, body?: WriteBody, signal?: AbortSignal): Promise<T> {
    if (!this.#key || !/^[0-9a-f]{64}$/i.test(this.#key)) {
      throw new CliError('unauthorized', 'Set PULLCORD_KEY to a valid agent key.')
    }
    const headers = new Headers({ Authorization: `Bearer ${this.#key}` })
    if (body) headers.set('Content-Type', 'application/json')
    const timeout = AbortSignal.timeout(40_000)
    let response: Response | undefined
    let responseBody: string
    try {
      response = await fetch(new URL(path, this.#url), {
        method: body ? 'POST' : 'GET',
        headers,
        body: body && JSON.stringify(body),
        redirect: 'error',
        signal: signal ? AbortSignal.any([signal, timeout]) : timeout,
      })
      responseBody = await response.text()
    } catch {
      signal?.throwIfAborted()
      const message = response
        ? 'The connection to the hub ended before its response was read.'
        : 'No response from the hub. Check PULLCORD_URL.'
      throw new CliError('network_error', message, response?.status, body)
    }
    let data: unknown
    try {
      data = parseTaskJson(responseBody)
    } catch {
      throw new CliError('invalid_response', 'The hub did not return JSON.', response.status)
    }
    if (!response.ok) {
      if (
        data &&
        typeof data === 'object' &&
        'code' in data &&
        'message' in data &&
        typeof data.code === 'string' &&
        typeof data.message === 'string'
      ) {
        throw new CliError(data.code, data.message, response.status, data.code === 'network_error' ? body : undefined)
      }
      throw new CliError('invalid_response', `The hub returned HTTP ${response.status}.`, response.status)
    }
    return data as T
  }

  write<T>(path: string, body: WriteBody, signal?: AbortSignal): Promise<T> {
    const request_id = body.request_id ?? randomUUID()
    if (!request_id.trim()) invalid('Use a non-empty --request-id.')
    return this.request<T>(path, { ...body, request_id }, signal)
  }

  async claim(
    selector: ClaimSelector,
    options: { wait?: number; lease?: number; request_id?: string } = {},
  ): Promise<Claim> {
    const task = await this.write<Claim>('tasks/claim', { ...selector, ...options })
    if (!Number.isSafeInteger(task?.id) || task.id < 1 || !Number.isSafeInteger(task.epoch) || task.epoch < 1) {
      throw new CliError('invalid_response', 'The hub returned no valid task ID and epoch for the claim.')
    }
    return task
  }

  holder<T>(action: string, claim: Claim, body: WriteBody = {}, signal?: AbortSignal): Promise<T> {
    return this.write<T>(`tasks/${claim.id}/${action}`, { ...body, epoch: claim.epoch }, signal)
  }
}
