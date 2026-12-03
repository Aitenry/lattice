import { useCallback, useEffect, useState } from 'react'
import { Alert, Button, Card, Empty, Input, Space, Table, Tooltip, Typography } from 'antd'
import { ReloadOutlined, SearchOutlined } from '@ant-design/icons'
import { useNavigate } from 'react-router-dom'
import { listDataAccounts } from '@/api/endpoints'
import type { DataAccountRow } from '@/api/types'
import { HelpTip } from '@/components/HelpTip'
import { LIST_PAGE_SIZE, LIST_SCROLL_Y } from '@/components/listLayout'
import { useI18n } from '@/i18n'
import { errText } from '@/lib/errors'
import { fmtBytes, fmtRelative, fmtTime } from '@/lib/format'

/**
 * Devices & cursors (`/data/devices`).
 *
 * The data-platform contract has **no global device list**, so this page does not
 * invent one: it aggregates `GET /v1/admin/data/accounts` (accounts + device counts)
 * and links each row to the account detail, which is where the real per-device rows
 * live (device_seq, cursor, last activity). The alert on the page says this out loud
 * so nobody wonders why a device cannot be searched for globally.
 */
export default function DataDevicesPage() {
  const { t } = useI18n()
  const nav = useNavigate()

  const [rows, setRows] = useState<DataAccountRow[]>([])
  const [total, setTotal] = useState(0)
  const [page, setPage] = useState(1)
  const [q, setQ] = useState('')
  const [search, setSearch] = useState('')
  const [loading, setLoading] = useState(true)
  const [err, setErr] = useState<string | null>(null)

  const load = useCallback(async () => {
    setLoading(true)
    setErr(null)
    try {
      const r = await listDataAccounts({
        q: search || undefined,
        page,
        page_size: LIST_PAGE_SIZE,
      })
      setRows(r.items ?? [])
      setTotal(r.total ?? 0)
    } catch (e) {
      setErr(errText(e))
    } finally {
      setLoading(false)
    }
  }, [search, page])

  useEffect(() => {
    void load()
  }, [load])

  useEffect(() => {
    const timer = window.setTimeout(() => {
      setSearch(q.trim())
      setPage(1)
    }, 300)
    return () => window.clearTimeout(timer)
  }, [q])

  return (
    <div className="page-fill">
      <Alert
        type="info"
        showIcon
        message={t('Per-device rows live on the account detail page')}
        description={t(
          'The data-platform API has no global device list yet, so this page aggregates device counts per account. Open an account to see its device_seq, cursor and last-activity rows; nothing here invents data the server does not return.',
        )}
      />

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
          <HelpTip
            title={t(
              'A device row appears here as a count. The account detail lists every device of that account with its device sequence and sync cursor.',
            )}
          />
          <div className="toolbar-right">
            <Button icon={<ReloadOutlined />} loading={loading} onClick={() => void load()}>
              {t('Refresh')}
            </Button>
          </div>
        </div>

        <Table<DataAccountRow>
          size="small"
          rowKey="user_id"
          loading={loading}
          dataSource={rows}
          scroll={{ y: LIST_SCROLL_Y }}
          onRow={(r) => ({
            onClick: () => nav(`/data/accounts/${encodeURIComponent(r.user_id)}`),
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
            pageSize: LIST_PAGE_SIZE,
            total,
            showSizeChanger: false,
            onChange: (p) => setPage(p),
            showTotal: (count) => t('{count} accounts', { count }),
          }}
          columns={[
            {
              title: t('Account'),
              render: (_, r) => (
                <Space direction="vertical" size={0}>
                  <span className="cell-title">{r.display_name?.trim() || r.username}</span>
                  <span className="cell-sub" title={r.user_id}>
                    {r.username} · {r.user_id}
                  </span>
                </Space>
              ),
            },
            {
              title: t('Devices'),
              dataIndex: 'devices',
              width: 100,
              render: (v: number) => <strong>{v.toLocaleString()}</strong>,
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
              width: 130,
              render: (v: number) => fmtBytes(v),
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
              width: 110,
              render: (_, r) => (
                <Typography.Link
                  onClick={() => nav(`/data/accounts/${encodeURIComponent(r.user_id)}`)}
                >
                  {t('View devices')}
                </Typography.Link>
              ),
            },
          ]}
        />
      </Card>
    </div>
  )
}
