import Sidebar from '../components/chat/Sidebar'
import Header from '../components/chat/Header'
import ChatFeed from '../components/chat/ChatFeed'
import InputForm from '../components/chat/InputForm'
import { useChat } from '../hooks/useChat'

export default function ChatPage() {
  const { messages, isLoading, apiKey, setApiKey, sendPrompt } = useChat()

  return (
    <div className="flex h-screen bg-gray-50 text-gray-900">
      <Sidebar />
      <main className="flex-1 flex flex-col bg-white">
        <Header />
        <ChatFeed messages={messages} isLoading={isLoading} />
        <InputForm
          apiKey={apiKey}
          onApiKeyChange={setApiKey}
          onSend={sendPrompt}
          isLoading={isLoading}
        />
      </main>
    </div>
  )
}