import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { fetchGenerate, pollStatus } from './chatApi'

function jsonResponse(body: unknown, status = 200): Response {
  return {
    ok: status >= 200 && status < 300,
    status,
    json: async () => body,
  } as unknown as Response
}

describe('fetchGenerate', () => {
  beforeEach(() => {
    vi.stubGlobal('fetch', vi.fn())
  })

  afterEach(() => {
    vi.unstubAllGlobals()
    vi.useRealTimers()
  })

  it('возвращает task_id при 202', async () => {
    const fetchMock = vi.mocked(fetch)
    fetchMock.mockResolvedValueOnce(jsonResponse({ task_id: 'abc-123' }, 202))

    const taskId = await fetchGenerate('привет', 'sk-test')

    expect(taskId).toBe('abc-123')
    expect(fetchMock).toHaveBeenCalledTimes(1)
    const [url, init] = fetchMock.mock.calls[0]
    expect(url).toBe('http://localhost:8080/api/generate')
    expect(init?.method).toBe('POST')
    expect(init?.headers).toEqual({ 'Content-Type': 'application/json' })
    expect(JSON.parse(init?.body as string)).toEqual({
      prompt: 'привет',
      api_key: 'sk-test',
    })
  })

  it('бросает ошибку с текстом error при 401', async () => {
    const fetchMock = vi.mocked(fetch)
    fetchMock.mockResolvedValueOnce(jsonResponse({ error: 'api_key is required' }, 401))

    await expect(fetchGenerate('привет', 'sk-bad')).rejects.toThrow('api_key is required')
  })

  it('бросает ошибку при сетевом сбое', async () => {
    const fetchMock = vi.mocked(fetch)
    fetchMock.mockRejectedValueOnce(new Error('network down'))

    await expect(fetchGenerate('привет', 'sk-test')).rejects.toThrow('network down')
  })
})

describe('pollStatus', () => {
  beforeEach(() => {
    vi.useFakeTimers()
    vi.stubGlobal('fetch', vi.fn())
  })

  afterEach(() => {
    vi.unstubAllGlobals()
    vi.useRealTimers()
  })

  it('pending → pending → done', async () => {
    const fetchMock = vi.mocked(fetch)
    fetchMock
      .mockResolvedValueOnce(jsonResponse({ status: 'pending' }))
      .mockResolvedValueOnce(jsonResponse({ status: 'pending' }))
      .mockResolvedValueOnce(jsonResponse({ status: 'done', data: 'ответ' }))

    const onUpdate = vi.fn()
    const promise = pollStatus('task-1', onUpdate)

    await vi.advanceTimersByTimeAsync(1500)
    await vi.advanceTimersByTimeAsync(1500)
    const result = await promise

    expect(result).toEqual({ status: 'done', data: 'ответ' })
    expect(fetchMock).toHaveBeenCalledTimes(3)
    expect(onUpdate).toHaveBeenCalledWith('pending')
    expect(onUpdate).toHaveBeenCalledWith('done')
  })

  it('pending → error', async () => {
    const fetchMock = vi.mocked(fetch)
    fetchMock
      .mockResolvedValueOnce(jsonResponse({ status: 'pending' }))
      .mockResolvedValueOnce(jsonResponse({ status: 'error', error: 'DeepSeek API error: 401' }))

    const promise = pollStatus('task-2')
    await vi.advanceTimersByTimeAsync(1500)
    const result = await promise

    expect(result).toEqual({ status: 'error', error: 'DeepSeek API error: 401' })
    expect(fetchMock).toHaveBeenCalledTimes(2)
  })

  it('rejects при 404', async () => {
    const fetchMock = vi.mocked(fetch)
    fetchMock.mockResolvedValueOnce(jsonResponse({ error: 'task not found' }, 404))

    await expect(pollStatus('missing')).rejects.toThrow('task not found')
  })

  it('rejects по таймауту, если задача не завершилась за POLL_MAX_ATTEMPTS', async () => {
    const fetchMock = vi.mocked(fetch)
    fetchMock.mockResolvedValue(jsonResponse({ status: 'pending' }))

    const promise = pollStatus('stuck-task')
    // Подавляем unhandled rejection, пока прокручиваем таймеры.
    const assertion = expect(promise).rejects.toThrow(
      'Polling timeout: task did not complete in time',
    )

    // 40 попыток × 1500 мс = 60 секунд.
    await vi.advanceTimersByTimeAsync(60_000)
    await assertion

    expect(fetchMock).toHaveBeenCalledTimes(40)
  })
})