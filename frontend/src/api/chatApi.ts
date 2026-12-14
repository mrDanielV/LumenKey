const API_URL = import.meta.env.VITE_API_URL || 'http://localhost:8080'

const POLL_INTERVAL_MS = 1500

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

export function pollStatus(
  taskId: string,
  onUpdate?: (status: string) => void,
): Promise<StatusResponse> {
  return new Promise((resolve, reject) => {
    const tick = async () => {
      try {
        const res = await fetch(`${API_URL}/api/status/${taskId}`)
        if (!res.ok) {
          let message = `HTTP ${res.status}`
          try {
            const body = await res.json()
            if (body?.error) message = body.error
          } catch {
            // тело не JSON
          }
          reject(new Error(message))
          return
        }

        const body = (await res.json()) as StatusResponse
        onUpdate?.(body.status)

        if (body.status === 'done' || body.status === 'error') {
          resolve(body)
          return
        }

        setTimeout(tick, POLL_INTERVAL_MS)
      } catch (err) {
        reject(err instanceof Error ? err : new Error(String(err)))
      }
    }

    void tick()
  })
}