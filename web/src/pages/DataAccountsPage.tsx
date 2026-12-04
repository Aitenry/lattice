import { useCallback, useEffect, useState } from 'react'
import { Alert, Button, Card, Empty, Input, Space, Table, Tooltip, Typography } from 'antd'
import { ReloadOutlined, SearchOutlined } from '@ant-design/icons'
import { useNavigate } from 'react-router-dom'
import { listDataAccounts } from '@/api/endpoints'
import type { DataAccountRow } from '@/api/types'
import { UserAvatar } from '@/components/UserAvatar'
import { useFitRows } from '@/components/useFitRows'
import { useI18n } from '@/i18n'
import { errText } from '@/lib/errors'
import { fmtBytes, fmtRelative, fmtTime } from '@/lib/format'

/**
 * Account data (`/data/accounts`): the paged, searchable footprint of every account.
 *
 * Server-side paging (`page` / `page_size`) and search (`q`) match the data-platform
 * contract; clicking a row opens the per-account detail (datasets, device cursors,
 * key-record status). Only ciphertext sizes are shown.
 */
export default function DataAccountsPage() {
  const { t } = useI18n()
  const nav = useNavigate()

  const [rows, setRows] = useState<DataAccountRow[]>([])
  const [total, setTotal] = useState(0)
  const [page, setPage] = useState(1)
  const [q, setQ] = useState('')
  const [search, setSearch] = useState('')
  const [loading, setLoading] = useState(true)
  const [err, setErr] = useState<string | null>(null)
  const { ref: tableRef, pageSize } = useFitRows()

  const load = useCallback(async () => {
    setLoading(true)
    setErr(null)
    try {
      const r = await listDataAccounts({
        q: search || undefined,
        page,
        page_size: pageSize,
      })
      setRows(r.items ?? [])
      setTotal(r.total ?? 0)
    } catch (e) {
      setErr(errText(e))
    } finally {
      setLoading(false)
    }
  }, [search, page, pageSize])

  // A shorter page on resize would leave the pager beyond the result set; start over.
  useEffect(() => {
    setPage(1)
  }, [pageSize])

  useEffect(() => {
    void load()
  }, [load])

  // Debounce typing so each keystroke does not hit the API
  useEffect(() => {
    const timer = window.setTimeout(() => {
      setSearch(q.trim())
      setPage(1)
    }, 300)
    return () => window.clearTimeout(timer)
  }, [q])

  // Deleting the last row of a page through paging is not possible here, but a filter can
  // shrink the result set; step back instead of stranding the user on an empty page.
  useEffect(() => {
    if (!loading && rows.length === 0 && page > 1) setPage((p) => Math.max(1, p - 1))
  }, [loading, rows.length, page])

  const open = (id: string) => nav(`/data/accounts/${encodeURIComponent(id)}`)

  return (
    <div className="page-fill">
      {err && <Alert type="error" showIcon message={t('Failed to load')} description={err} />}

      <Card className="list-card">
        <div className="toolbar">
          <Input
            allowClear
            prefix={<SearchOutlined />}
            placeholder={t('Search username or display name')}
            value={q}
            onChange={(e) => setQ(e.target.value)}
            style={{ width: 280 }}
          />
          <div className="toolbar-right">
            <Button icon={<ReloadOutlined />} loading={loading} onClick={() => void load()}>
              {t('Refresh')}
            </Button>
          </div>
        </div>

        <div className="table-fit" ref={tableRef}>
        <Table<DataAccountRow>
          size="small"
          rowKey="user_id"
          loading={loading}
          dataSource={rows}
          onRow={(r) => ({
            onClick: () => open(r.user_id),
            style: { cursor: 'pointer' },
          })}
          locale={{
            emptyText: (
              <Empty
                image={Empty.PRESENTED_IMAGE_SIMPLE}
                description={search ? t('No matching accounts') : t('No account data yet')}
              />
            ),
          }}
          pagination={{
            current: page,
            pageSize,
            total,
            showSizeChanger: false,
            onChange: (p) => setPage(p),
            showTotal: (count) => t('{count} accounts', { count }),
          }}
          columns={[
            {
              title: t('Account'),
              render: (_, r) => (
                <span className="account-cell">
                  <UserAvatar
                    name={r.display_name?.trim() || r.username}
                    src={r.avatar}
                    size={26}
                    className="account-cell-avatar"
                  />
                  <Space direction="vertical" size={0}>
                    <span className="cell-title">{r.display_name?.trim() || r.username}</span>
                    <span className="cell-sub" title={r.user_id}>
                      {r.username} · {r.user_id}
                    </span>
                  </Space>
                </span>
              ),
            },
            {
              title: t('Datasets'),
              dataIndex: 'datasets',
              width: 96,
              render: (v: number) => v.toLocaleString(),
            },
            {
              title: t('Entities'),
              dataIndex: 'entities',
              width: 104,
              render: (v: number) => v.toLocaleString(),
            },
            {
              title: t('Ciphertext bytes'),
              dataIndex: 'bytes',
              width: 140,
              render: (v: number) => (
                <Tooltip title={t('{count} bytes (ciphertext only)', { count: v.toLocaleString() })}>
                  <span>{fmtBytes(v)}</span>
                </Tooltip>
              ),
            },
            {
              title: t('Devices'),
              dataIndex: 'devices',
              width: 90,
              render: (v: number) => v.toLocaleString(),
            },
            {
              title: t('Backups'),
              dataIndex: 'backups',
              width: 118,
              render: (v: number, r) => (
                <Space direction="vertical" size={0}>
                  <span className="cell-title">{v.toLocaleString()}</span>
                  <span className="cell-sub">{fmtBytes(r.backup_bytes)}</span>
                </Space>
              ),
            },
            {
              title: t('Last activity'),
              dataIndex: 'last_activity_at',
              width: 130,
              render: (v: string | null) =>
                v ? (
                  <Tooltip title={fmtTime(v)}>
                    <span>{fmtRelative(v)}</span>
                  </Tooltip>
                ) : (
                  <Typography.Text type="secondary">—</Typography.Text>
                ),
            },
            {
              title: t('Actions'),
              width: 86,
              render: (_, r) => (
                <Typography.Link onClick={() => open(r.user_id)}>{t('Details')}</Typography.Link>
              ),
            },
          ]}
        />
        </div>
      </Card>
    </div>
  )
}
