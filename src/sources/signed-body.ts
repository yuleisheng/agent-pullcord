import type { IngestInput } from '../store.ts'
import { isRawNumber, parseTaskJson } from '../task-json.ts'

export type SourceEvent =
  | { action: 'ignore' }
  | {
      action: 'create'
      task: Pick<IngestInput, 'dedupeKey' | 'kind' | 'title' | 'sourceUrl'> & {
        payload: Record<string, unknown>
        adapter: string
      }
    }
  | { action: 'cancel'; dedupeKey: string; reason: string; requestId: string }

export class SourceError extends Error {
  readonly code: 'invalid_argument' | 'unauthorized'
  readonly status: 400 | 401

  constructor(code: SourceError['code'], message: string) {
    super(message)
    this.name = 'SourceError'
    this.code = code
    this.status = code === 'unauthorized' ? 401 : 400
  }
}

const MAX_SKEW_MS = 5 * 60_000
const ISO_TIME = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})$/
const encoder = new TextEncoder()
const decoder = new TextDecoder('utf-8', { fatal: true })

export async function verifySignature(
  secret: string,
  signatures: string[],
  prefix: string,
  bytes: Uint8Array<ArrayBuffer>,
): Promise<void> {
  const digests = signatures
    .map((value) => value.trim())
    .filter((value) => value.startsWith(prefix))
    .map((value) => value.slice(prefix.length))
    .filter((hex) => /^[a-f\d]{64}$/i.test(hex))
  if (digests.length) {
    const key = await crypto.subtle.importKey('raw', encoder.encode(secret), { name: 'HMAC', hash: 'SHA-256' }, false, [
      'verify',
    ])
    for (const hex of digests) {
      const signature = Uint8Array.from({ length: 32 }, (_, index) =>
        Number.parseInt(hex.slice(index * 2, index * 2 + 2), 16),
      )
      if (await crypto.subtle.verify('HMAC', key, signature, bytes)) return
    }
  }
  throw new SourceError('unauthorized', 'Send a valid signature for this source and request body.')
}

export function decodeSourceBody(bytes: Uint8Array<ArrayBuffer>): Record<string, unknown> {
  let payload: unknown
  try {
    payload = parseTaskJson(decoder.decode(bytes))
  } catch (error) {
    if (error instanceof RangeError) {
      throw new SourceError('invalid_argument', 'Reduce webhook nesting to preserve numbers. Send long IDs as strings.')
    }
    throw new SourceError('invalid_argument', 'Send a valid UTF-8 JSON object as the webhook body.')
  }
  return requiredObject(payload, 'The webhook body')
}

export function requiredObject(value: unknown, field: string): Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value) || isRawNumber(value)) {
    throw new SourceError('invalid_argument', `${field} must be an object.`)
  }
  return value as Record<string, unknown>
}

export function requiredString(value: unknown, field: string): string {
  if (typeof value !== 'string' || !value.trim()) {
    throw new SourceError('invalid_argument', `${field} must be a non-empty string.`)
  }
  return value
}

export function isoTime(value: unknown): number {
  if (typeof value !== 'string' || !ISO_TIME.test(value)) return NaN
  const calendarDate = value.slice(0, 10)
  const date = new Date(calendarDate)
  if (Number.isNaN(date.getTime()) || !date.toISOString().startsWith(calendarDate)) {
    throw new SourceError('invalid_argument', 'Send a valid calendar date in the signed webhook timestamp.')
  }
  return Date.parse(value)
}

export function safeInteger(value: unknown): number | undefined {
  if (isRawNumber(value)) {
    const [mantissa, exponent = '0'] = value.rawJSON.split(/[eE]/)
    const [whole, fraction = ''] = mantissa.split('.')
    const places = fraction.length - Number(exponent)
    if (places > 0 && /[1-9]/.test((whole + fraction).slice(-places))) return undefined
    value = Number(value.rawJSON)
  }
  return typeof value === 'number' && Number.isSafeInteger(value) ? value : undefined
}

export function requireFresh(value: unknown, now: number): void {
  const timestamp = safeInteger(value)
  if (timestamp === undefined) {
    throw new SourceError(
      'invalid_argument',
      'Use integer Unix milliseconds for Generic or an ISO 8601 timestamp with a time zone for GitHub and PagerDuty.',
    )
  }
  if (Math.abs(timestamp - now) > MAX_SKEW_MS) {
    throw new SourceError('unauthorized', 'Send a signed webhook timestamp within five minutes of the hub clock.')
  }
}

export function sourceUrl(value: unknown): string | undefined {
  if (typeof value !== 'string') return undefined
  try {
    const url = new URL(value)
    if ((url.protocol === 'https:' || url.protocol === 'http:') && !url.username && !url.password) return url.href
  } catch {
    return undefined
  }
}
