const json = JSON as JSON & {
  rawJSON(source: string): unknown
  isRawJSON(value: unknown): value is { rawJSON: string }
}
const STRING_OR_NUMBER = /"[^"\\]*(?:\\.[^"\\]*)*"|-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?/g
const MAY_NEED_RAW_NUMBER = /-0|\d{16}|\d[.eE]/

export const isRawNumber = json.isRawJSON

export function parseTaskJson(text: string): unknown {
  const parsed: unknown = JSON.parse(text)
  if (!MAY_NEED_RAW_NUMBER.test(text)) return parsed

  const numbers: string[] = []
  const indexed = text.replace(STRING_OR_NUMBER, (token) => {
    if (token.startsWith('"')) return token
    const index = numbers.length
    numbers.push(token)
    return String(index)
  })

  const root = { value: JSON.parse(indexed) as unknown }
  const pending: Record<string, unknown>[] = [root]
  while (pending.length) {
    const parent = pending.pop()!
    for (const key of Object.keys(parent)) {
      const value = parent[key]
      if (typeof value === 'number') {
        const token = numbers[value]
        const number = Number(token)
        parent[key] = String(number) === token ? number : json.rawJSON(token)
      } else if (value !== null && typeof value === 'object') {
        pending.push(value as Record<string, unknown>)
      }
    }
  }
  return root.value
}

export function stringifyTaskJson(value: unknown, space?: number): string {
  try {
    return JSON.stringify(value, undefined, space)
  } catch (error) {
    if (!(error instanceof RangeError)) throw error
  }

  const output: string[] = []
  const ancestors = new Set<object>()
  const pending: (string | { value: unknown } | { close: object })[] = [{ value }]
  while (pending.length) {
    const next = pending.pop()!
    if (typeof next === 'string') {
      output.push(next)
    } else if ('close' in next) {
      ancestors.delete(next.close)
      output.push(Array.isArray(next.close) ? ']' : '}')
    } else {
      const item = next.value
      if (item === null || typeof item !== 'object' || isRawNumber(item)) {
        output.push(JSON.stringify(item) ?? 'null')
        continue
      }
      if (ancestors.has(item)) throw new TypeError('Cannot serialize a circular task.')
      ancestors.add(item)
      pending.push({ close: item })
      if (Array.isArray(item)) {
        output.push('[')
        for (let i = item.length - 1; i >= 0; i--) {
          pending.push({ value: item[i] })
          if (i) pending.push(',')
        }
      } else {
        output.push('{')
        const entries = Object.entries(item).filter(([, value]) => value !== undefined)
        for (let i = entries.length - 1; i >= 0; i--) {
          const [key, value] = entries[i]
          pending.push({ value }, `${JSON.stringify(key)}:`)
          if (i) pending.push(',')
        }
      }
    }
  }
  return output.join('')
}
