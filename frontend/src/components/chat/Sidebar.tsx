export default function Sidebar() {
  return (
    <aside className="w-64 bg-white border-r border-gray-200 flex-shrink-0 flex flex-col">
      <p className="h-15 p-4 font-semibold text-lg border-b border-gray-200">Чаты</p>
      {/* Список чатов появится позже */}
      <div className="flex-1 overflow-y-auto" />
    </aside>
  )
}
