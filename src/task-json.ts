const json = JSON as JSON & {
  rawJSON(source: string): unknown
  isRawJSON(value: unknown): value is { rawJSON: string }
}

export const isRawNumber = json.isRawJSON

export function parseTaskJson(text: string): unknown {
  const parsed: unknown = JSON.parse(text)
  if (JSON.stringify(parsed) === text) return parsed

  return json.parse(text, (_key, value: unknown, context?: { source: string }) => {
    if (typeof value !== 'number') return value
    const source = context!.source
    return String(value) === source ? value : json.rawJSON(source)
  })
}
