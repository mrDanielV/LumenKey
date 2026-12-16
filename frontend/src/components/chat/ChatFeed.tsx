import { useEffect, useRef } from 'react'
import Markdown from 'react-markdown'
import remarkGfm from 'remark-gfm'
import rehypeHighlight from 'rehype-highlight'

import type { Message } from '../../hooks/useChat'

interface ChatFeedProps {
  messages: Message[]
  isLoading: boolean
}

export default function ChatFeed({ messages, isLoading }: ChatFeedProps) {
  const bottomRef = useRef<HTMLDivElement>(null)

  // Автоскролл к концу ленты при новых сообщениях или смене статуса загрузки.
  useEffect(() => {
    bottomRef.current?.scrollIntoView({ behavior: 'smooth' })
  }, [messages, isLoading])

  return (
    <div className="flex-1 overflow-y-auto bg-gray-50">
      <div className="max-w-[1000px] mx-auto w-full p-4 flex flex-col gap-4">
        {messages.length === 0 && !isLoading && (
          <p className="text-gray-400 text-center mt-10">Привет, о чем поговорим сегодня?</p>
        )}

        {messages.map((m) => {
          if (m.role === 'system') {
            return (
              <div key={m.id} className="text-center text-sm text-red-500">
                {m.content}
              </div>
            )
          }
          if (m.role === 'user') {
            return (
              <div key={m.id} className="flex justify-end">
                <div className="max-w-[80%] rounded-lg bg-gray-200 px-4 py-2 text-gray-900 whitespace-pre-wrap break-words">
                  {m.content}
                </div>
              </div>
            )
          }
          return (
            <div key={m.id} className="flex justify-start">
              <div className="max-w-[80%] rounded-lg bg-white border border-gray-200 px-4 py-2 text-gray-900 whitespace-pre-wrap break-words">
                <div className="prose prose-sm max-w-none">
                    <Markdown remarkPlugins={[remarkGfm]} rehypePlugins={[rehypeHighlight]}>{m.content}</Markdown>
                </div>
              </div>
            </div>
          )
        })}

        {isLoading && (
          <div className="flex justify-start">
            <div className="flex items-center gap-2 text-gray-500">
              <span className="inline-block w-4 h-4 border-2 border-gray-300 border-t-blue-500 rounded-full animate-spin" />
              Думаю...
            </div>
          </div>
        )}

        <div ref={bottomRef} />
      </div>
    </div>
  )
}