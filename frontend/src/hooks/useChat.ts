import { useCallback, useState } from 'react'
import { fetchGenerate, pollStatus } from '../api/chatApi'

export type Role = 'user' | 'assistant' | 'system'

export interface Message {
  id: string
  role: Role
  content: string
}

function createId(): string {
  if (typeof crypto !== 'undefined' && 'randomUUID' in crypto) {
    return crypto.randomUUID()
  }
  return `${Date.now()}-${Math.random().toString(36).slice(2)}`
}

export interface UseChatResult {
  messages: Message[]
  isLoading: boolean
  apiKey: string
  setApiKey: (key: string) => void
  sendPrompt: (prompt: string) => Promise<void>
}

export function useChat(): UseChatResult {
  const [messages, setMessages] = useState<Message[]>([])
  const [isLoading, setIsLoading] = useState(false)
  const [apiKey, setApiKey] = useState('')

  const appendMessage = useCallback((role: Role, content: string) => {
    setMessages((prev) => [...prev, { id: createId(), role, content }])
  }, [])

  const sendPrompt = useCallback(
    async (prompt: string) => {
      const text = prompt.trim()
      if (!text) return

      if (!apiKey.trim()) {
        appendMessage('system', 'Введите API-ключ')
        return
      }

      appendMessage('user', text)
      setIsLoading(true)

      try {
        const taskId = await fetchGenerate(text, apiKey)
        const result = await pollStatus(taskId)

        if (result.status === 'done') {
          appendMessage('assistant', result.data ?? '')
        } else {
          appendMessage('system', result.error || 'Ошибка генерации ответа')
        }
            } catch (err) {
        const msg = err instanceof Error ? err.message : String(err)
        if (msg.includes('Polling timeout')) {
          appendMessage('system', 'Задача не завершилась за отведенное время')
        } else {
          appendMessage('system', `Ошибка сети: ${msg}`)
        }
      } finally {
        setIsLoading(false)
      }
    },
    [apiKey, appendMessage],
  )

  return { messages, isLoading, apiKey, setApiKey, sendPrompt }
}