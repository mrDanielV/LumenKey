import { act, renderHook, waitFor } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { useChat } from './useChat'
import * as chatApi from '../api/chatApi'

vi.mock('../api/chatApi', () => ({
  fetchGenerate: vi.fn(),
  pollStatus: vi.fn(),
}))

const fetchGenerateMock = vi.mocked(chatApi.fetchGenerate)
const pollStatusMock = vi.mocked(chatApi.pollStatus)

describe('useChat', () => {
  beforeEach(() => {
    vi.clearAllMocks()
  })

  afterEach(() => {
    vi.resetAllMocks()
  })

  it('пустой ключ → системное сообщение, fetchGenerate не вызывается', async () => {
    const { result } = renderHook(() => useChat())

    await act(async () => {
      await result.current.sendPrompt('привет')
    })

    expect(fetchGenerateMock).not.toHaveBeenCalled()
    expect(result.current.messages).toHaveLength(1)
    expect(result.current.messages[0].role).toBe('system')
    expect(result.current.messages[0].content).toBe('Введите API-ключ')
    expect(result.current.isLoading).toBe(false)
  })

  it('успешный сценарий → user + assistant, isLoading false', async () => {
    fetchGenerateMock.mockResolvedValueOnce('task-1')
    pollStatusMock.mockResolvedValueOnce({ status: 'done', data: 'Ответ ассистента' })

    const { result } = renderHook(() => useChat())

    act(() => {
      result.current.setApiKey('sk-test')
    })

    await act(async () => {
      await result.current.sendPrompt('привет')
    })

    expect(fetchGenerateMock).toHaveBeenCalledWith('привет', 'sk-test')
    expect(pollStatusMock).toHaveBeenCalledWith('task-1')

    await waitFor(() => {
      expect(result.current.messages).toHaveLength(2)
    })
    expect(result.current.messages[0]).toMatchObject({ role: 'user', content: 'привет' })
    expect(result.current.messages[1]).toMatchObject({
      role: 'assistant',
      content: 'Ответ ассистента',
    })
    expect(result.current.isLoading).toBe(false)
  })

  it('ошибка сети → системное сообщение', async () => {
    fetchGenerateMock.mockRejectedValueOnce(new Error('network down'))

    const { result } = renderHook(() => useChat())

    act(() => {
      result.current.setApiKey('sk-test')
    })

    await act(async () => {
      await result.current.sendPrompt('привет')
    })

    expect(result.current.messages).toHaveLength(2)
    expect(result.current.messages[0].role).toBe('user')
    const systemMsg = result.current.messages[1]
    expect(systemMsg.role).toBe('system')
    expect(systemMsg.content).toContain('network down')
    expect(result.current.isLoading).toBe(false)
  })

  it('таймаут поллинга → системное сообщение без «Ошибка сети:»', async () => {
    fetchGenerateMock.mockResolvedValueOnce('task-stuck')
    pollStatusMock.mockRejectedValueOnce(
      new Error('Polling timeout: task did not complete in time'),
    )

    const { result } = renderHook(() => useChat())

    act(() => {
      result.current.setApiKey('sk-test')
    })

    await act(async () => {
      await result.current.sendPrompt('привет')
    })

    expect(result.current.messages).toHaveLength(2)
    expect(result.current.messages[0].role).toBe('user')
    const systemMsg = result.current.messages[1]
    expect(systemMsg.role).toBe('system')
    expect(systemMsg.content).not.toContain('Ошибка сети:')
    expect(systemMsg.content).toBe('Задача не завершилась за отведенное время')
    expect(result.current.isLoading).toBe(false)
  })
})