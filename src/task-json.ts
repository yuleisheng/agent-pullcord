const json = JSON as JSON & {
  rawJSON(source: string): unknown
  isRawJSON(value: unknown): value is { rawJSON: string }
}
const STRING_OR_NUMBER = /"[^"\\]*(?:\\.[^"\\]*)*"|-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?/g

export const isRawNumber = json.isRawJSON

export function parseTaskJson(text: string): unknown {
  const parsed: unknown = JSON.parse(text)
  if (JSON.stringify(parsed) === text) return parsed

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
