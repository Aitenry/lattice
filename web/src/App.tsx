import { Navigate, Route, Routes } from 'react-router-dom'
import { Spin } from 'antd'
import { useAuth } from './auth/AuthProvider'
import AppLayout from './layout/AppLayout'
import LoginPage from './pages/LoginPage'
import OverviewPage from './pages/OverviewPage'
import DataOverviewPage from './pages/DataOverviewPage'
import DataAccountsPage from './pages/DataAccountsPage'
import DataAccountDetailPage from './pages/DataAccountDetailPage'
import DataDatasetsPage from './pages/DataDatasetsPage'
import DataDevicesPage from './pages/DataDevicesPage'
import DataForgottenPage from './pages/DataForgottenPage'
import DataBackupsPage from './pages/DataBackupsPage'
import UsersPage from './pages/UsersPage'
import DevicesPage from './pages/DevicesPage'
import ConversationsPage from './pages/ConversationsPage'
import TopicsPage from './pages/TopicsPage'
import NodesPage from './pages/NodesPage'
import RecordingsPage from './pages/RecordingsPage'
import MessagesPage from './pages/MessagesPage'
import DlqPage from './pages/DlqPage'
import QueuePage from './pages/QueuePage'
import AuditPage from './pages/AuditPage'
import PluginsPage from './pages/PluginsPage'
import PluginHubPage from './pages/PluginHubPage'
import HubReviewPage from './pages/HubReviewPage'
import FormatsPage from './pages/FormatsPage'
import ConfigPage from './pages/ConfigPage'
import KeysPage from './pages/KeysPage'

export default function App() {
  const { session, ready, role } = useAuth()
  // Landing page = the data-platform overview for operators/admins (the product is a data
  // platform), the plugin repository for regular accounts (they have no data-platform access).
  const landing = role === 'user' ? '/hub' : '/data'

  if (!ready) {
    return (
      <div className="app-center">
        <Spin size="large" />
      </div>
    )
  }

  if (!session) {
    return (
      <Routes>
        <Route path="/login" element={<LoginPage />} />
        <Route path="*" element={<Navigate to="/login" replace />} />
      </Routes>
    )
  }

  return (
    <Routes>
      <Route path="/login" element={<Navigate to={landing} replace />} />
      {/* `/` and unknown paths land on the role's home; the data overview is the
          operator/admin landing page, the plugin repository is the user home. */}
      <Route path="/" element={<Navigate to={landing} replace />} />
      <Route element={<AppLayout />}>
        {/* Data platform (first-class area; `/data` is the landing page) */}
        <Route path="/data" element={<DataOverviewPage />} />
        <Route path="/data/accounts" element={<DataAccountsPage />} />
        <Route path="/data/accounts/:id" element={<DataAccountDetailPage />} />
        <Route path="/data/datasets" element={<DataDatasetsPage />} />
        <Route path="/data/devices" element={<DataDevicesPage />} />
        <Route path="/data/forgotten" element={<DataForgottenPage />} />
        <Route path="/data/backups" element={<DataBackupsPage />} />
        {/* Operations live status (moved off the root when the data overview became the landing page) */}
        <Route path="/overview" element={<OverviewPage />} />
        <Route path="/users" element={<UsersPage />} />
        <Route path="/devices" element={<DevicesPage />} />
        <Route path="/nodes" element={<NodesPage />} />
        <Route path="/recordings" element={<RecordingsPage />} />
        <Route path="/conversations" element={<ConversationsPage />} />
        <Route path="/topics" element={<TopicsPage />} />
        <Route path="/messages" element={<MessagesPage />} />
        <Route path="/dlq" element={<DlqPage />} />
        <Route path="/queue" element={<QueuePage />} />
        <Route path="/audit" element={<AuditPage />} />
        <Route path="/hub" element={<PluginHubPage />} />
        <Route path="/hub-review" element={<HubReviewPage />} />
        <Route path="/plugins" element={<PluginsPage />} />
        <Route path="/formats" element={<FormatsPage />} />
        <Route path="/config" element={<ConfigPage />} />
        <Route path="/keys" element={<KeysPage />} />
      </Route>
      <Route path="*" element={<Navigate to={landing} replace />} />
    </Routes>
  )
}
