// VITE_API_URL:
// - undefined → dev-фолбэк на http://localhost:8080
// - "" → same-origin (production за Nginx, запросы вида /api/...)
// - иное значение → используется как есть
const API_URL =
  import.meta.env.VITE_API_URL === undefined
    ? 'http://localhost:8080'
    : import.meta.env.VITE_API_URL

const POLL_INTERVAL_MS = 1500
const POLL_MAX_ATTEMPTS = 40

export interface StatusResponse {
  status: string
  data?: string
  error?: string
}

export async function fetchGenerate(prompt: string, apiKey: string): Promise<string> {
  const res = await fetch(`${API_URL}/api/generate`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ prompt, api_key: apiKey }),
  })

  if (!res.ok) {
    let message = `HTTP ${res.status}`
    try {
      const body = await res.json()
      if (body?.error) message = body.error
    } catch {
      // тело не JSON — оставляем HTTP-статус
    }
    throw new Error(message)
  }

  const body = await res.json()
  if (!body?.task_id) {
    throw new Error('invalid response: no task_id')
  }
  return body.task_id as string
}

export async function pollStatus(
  taskId: string,
  onUpdate?: (status: string) => void,
): Promise<StatusResponse> {
  for (let attempt = 0; attempt < POLL_MAX_ATTEMPTS; attempt++) {
    const res = await fetch(`${API_URL}/api/status/${taskId}`)

    if (!res.ok) {
      let message = `HTTP ${res.status}`
      try {
        const body = await res.json()
        if (body?.error) message = body.error
      } catch {
        // тело не JSON
      }
      throw new Error(message)
    }

    const body = (await res.json()) as StatusResponse
    onUpdate?.(body.status)

    if (body.status === 'done' || body.status === 'error') {
      return body
    }

    await new Promise((r) => setTimeout(r, POLL_INTERVAL_MS))
  }

  throw new Error('Polling timeout: task did not complete in time')
}