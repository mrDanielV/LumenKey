import { useRef, useState, useLayoutEffect, type KeyboardEvent } from 'react'
import ApiKeyInput from './ApiKeyInput'

const MAX_HEIGHT = 150

interface InputFormProps {
  apiKey: string
  onApiKeyChange: (value: string) => void
  onSend: (prompt: string) => Promise<void>
  isLoading: boolean
}

export default function InputForm({
  apiKey,
  onApiKeyChange,
  onSend,
  isLoading,
}: InputFormProps) {
  const [value, setValue] = useState('')
  const textareaRef = useRef<HTMLTextAreaElement>(null)

  // Автоподстройка высоты под содержимое (с ограничением MAX_HEIGHT через CSS).
  useLayoutEffect(() => {
    const el = textareaRef.current
    if (!el) return
    el.style.height = 'auto'
    el.style.height = `${Math.min(el.scrollHeight, MAX_HEIGHT)}px`
  }, [value])

  const handleChange = (e: React.ChangeEvent<HTMLTextAreaElement>) => {
    setValue(e.target.value)
  }

  const submit = () => {
    const text = value.trim()
    if (!text || isLoading) return
    setValue('')
    void onSend(text)
  }

  const handleKeyDown = (e: KeyboardEvent<HTMLTextAreaElement>) => {
    if (e.key === 'Enter' && !e.shiftKey) {
      e.preventDefault()
      submit()
    }
  }

  return (
    <div className="p-4 border-t border-gray-200 bg-white">
      <form
        className="max-w-[1000px] mx-auto w-full flex flex-col gap-2"
        onSubmit={(e) => {
          e.preventDefault()
          submit()
        }}
      >
        <ApiKeyInput value={apiKey} onChange={onApiKeyChange} />
        <div className="flex gap-2 items-end">
          <textarea
            ref={textareaRef}
            rows={1}
            value={value}
            onChange={handleChange}
            onKeyDown={handleKeyDown}
            disabled={isLoading}
            className="flex-1 resize-none overflow-y-auto max-h-[150px] p-3 rounded-lg bg-gray-100 text-gray-900 border border-gray-300 focus:outline-none focus:ring-2 focus:ring-blue-500 placeholder-gray-400 leading-6 transition-[height] duration-75 ease-out disabled:opacity-60"
            placeholder="Введите сообщение..."
          />
          <button
            type="submit"
            disabled={isLoading}
            className="px-5 py-3 bg-blue-600 text-white font-medium rounded-lg hover:bg-blue-700 transition-colors disabled:opacity-60 disabled:cursor-not-allowed"
          >
            Отправить
          </button>
        </div>
      </form>
    </div>
  )
}