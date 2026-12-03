import { useCallback, useEffect, useMemo, useState } from 'react'
import {
  Alert,
  Button,
  Card,
  Drawer,
  Empty,
  Input,
  Space,
  Table,
  Tag,
  Tooltip,
  Typography,
} from 'antd'
import { CloudUploadOutlined, ReloadOutlined, SearchOutlined } from '@ant-design/icons'
import { useNavigate, useSearchParams } from 'react-router-dom'
import { getDataOverview, listDataBackups } from '@/api/endpoints'
import type { DataBackupDataset, DataBackupRow, DataOverview } from '@/api/types'
import { HelpTip } from '@/components/HelpTip'
import { LIST_PAGE_SIZE, LIST_SCROLL_Y } from '@/components/listLayout'
import { useI18n } from '@/i18n'
import { datasetSummary, truncateMiddle } from '@/lib/backups'
import { errText } from '@/lib/errors'
import { fmtBytes, fmtRelative, fmtTime } from '@/lib/format'

/**
 * Backup directory (`/data/backups`): the operator view of the registered backup catalog.
 *
 * The desktop client creates backups in its local vault and then registers the **manifest
 * summary** (`PUT /v1/data/backups/{id}`): dataset ids with entity counts and byte sizes,
 * creation time, device and an optional label. The platform never receives the payload, so
 * this page can size and attribute backups but never read or download them.
 *
 * The table is server-paged and server-searched (`q` = username / display name); the page
 * reads `?q=` as its initial search so the account detail can deep-link here. The summary
 * strip uses the exact catalog total and the platform-wide `backup_bytes` aggregate from
 * `/v1/admin/data/overview`; the device figure counts distinct devices on the current page
 * because the catalog API does not expose a global backup-device count (stated in its hint).
 */
export default function DataBackupsPage() {
  const { t } = useI18n()
  const nav = useNavigate()
  const [params] = useSearchParams()
  const initialQ = params.get('q') ?? ''

  const [rows, setRows] = useState<DataBackupRow[]>([])
  const [total, setTotal] = useState(0)
  const [page, setPage] = useState(1)
  const [q, setQ] = useState(initialQ)
  const [search, setSearch] = useState(initialQ.trim())
  const [overview, setOverview] = useState<DataOverview | null>(null)
  const [loading, setLoading] = useState(true)
  const [err, setErr] = useState<string | null>(null)
  const [loadedAt, setLoadedAt] = useState<string | null>(null)
  const [selected, setSelected] = useState<DataBackupRow | null>(null)

  const load = useCallback(async () => {
    setLoading(true)
    setErr(null)
    try {
      // The catalog page needs both: the paged rows and the platform-wide backup totals
      // (the catalog envelope only carries `total`, not the summed manifest bytes).
      const [r, o] = await Promise.all([
        listDataBackups({ q: search || undefined, page, page_size: LIST_PAGE_SIZE }),
        getDataOverview(),
      ])
      setRows(r.items ?? [])
      setTotal(r.total ?? 0)
      setOverview(o)
      setLoadedAt(new Date().toISOString())
    } catch (e) {
      setErr(errText(e))
    } finally {
      setLoading(false)
    }
  }, [search, page])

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

  // A filter can shrink the result set below the current page; step back instead of
  // stranding the user on an empty page.
  useEffect(() => {
    if (!loading && rows.length === 0 && page > 1) setPage((p) => Math.max(1, p - 1))
  }, [loading, rows.length, page])

  const devicesOnPage = useMemo(
    () => new Set(rows.map((r) => r.device_id)).size,
    [rows],
  )

  const openAccount = (userId: string) => nav(`/data/accounts/${encodeURIComponent(userId)}`)

  const emptyState = (
    <Empty
      image={Empty.PRESENTED_IMAGE_SIMPLE}
      description={
        search ? (
          t('No matching backups')
        ) : (
          <Space direction="vertical" size={8} style={{ maxWidth: 640 }}>
            <Typography.Text strong style={{ fontSize: 14 }}>
              {t('No backups registered yet')}
            </Typography.Text>
            <Typography.Text type="secondary" style={{ fontSize: 12, lineHeight: 1.7 }}>
              {t(
                'Backups are created per device and stored in that device’s local vault. A backup appears here only after the device registers its manifest with the platform; no rows are invented.',
              )}
            </Typography.Text>
            <Typography.Text type="secondary" style={{ fontSize: 12, lineHeight: 1.7 }}>
              {t(
                'The platform registers the manifest and its footprint only: dataset summary, entity count, size, device and time — never the backup content.',
              )}
            </Typography.Text>
            <Space size={8} style={{ marginTop: 4 }}>
              <CloudUploadOutlined className="muted" />
              <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                {t('Registered backups will be listed with device, creation time, dataset summary and size')}
              </Typography.Text>
            </Space>
          </Space>
        )
      }
    />
  )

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
          <HelpTip
            title={t(
              'A backup row is a manifest summary the device registered. The backup payload stays encrypted on that device; the platform only knows which datasets it covers, how many entities it holds and how many bytes it occupies.',
            )}
          />
          <div className="toolbar-right">
            {loadedAt && (
              <span className="muted">{t('Updated at {time}', { time: fmtTime(loadedAt) })}</span>
            )}
            <Button icon={<ReloadOutlined />} loading={loading} onClick={() => void load()}>
              {t('Refresh')}
            </Button>
          </div>
        </div>

        <div className="metric-strip" style={{ flexShrink: 0, marginBottom: 14 }}>
          <div className="metric-cell">
            <div className="metric-head">
              <span>{t('Registered backups')}</span>
              <CloudUploadOutlined />
            </div>
            <div className="metric-value">{total.toLocaleString()}</div>
            <div className="metric-hint">
              {search ? t('Matching backups for this search') : t('Backup manifests registered by devices')}
            </div>
          </div>
          <div className="metric-cell">
            <div className="metric-head">
              <span>{t('Backup footprint')}</span>
            </div>
            <div className="metric-value">
              {overview ? (
                <Tooltip
                  title={t('{count} bytes across every registered backup manifest', {
                    count: overview.totals.backup_bytes.toLocaleString(),
                  })}
                >
                  <span>{fmtBytes(overview.totals.backup_bytes)}</span>
                </Tooltip>
              ) : (
                '—'
              )}
            </div>
            <div className="metric-hint">
              {t('Manifest size of all registered backups (metadata only, not content)')}
            </div>
          </div>
          <div className="metric-cell">
            <div className="metric-head">
              <span>{t('Devices contributing')}</span>
            </div>
            <div className="metric-value">{loading ? '—' : devicesOnPage.toLocaleString()}</div>
            <div className="metric-hint">
              {t('Distinct devices on the current page (the catalog API has no global device count)')}
            </div>
          </div>
        </div>

        <Table<DataBackupRow>
          size="small"
          rowKey={(r) => `${r.user_id}:${r.backup_id}`}
          loading={loading}
          dataSource={rows}
          scroll={{ y: LIST_SCROLL_Y }}
          onRow={(r) => ({
            onClick: () => setSelected(r),
            style: { cursor: 'pointer' },
          })}
          locale={{ emptyText: emptyState }}
          pagination={{
            current: page,
            pageSize: LIST_PAGE_SIZE,
            total,
            showSizeChanger: false,
            onChange: (p) => setPage(p),
            showTotal: (count) => t('{count} backups', { count }),
          }}
          columns={[
            {
              title: t('Account'),
              render: (_, r) => (
                <Space direction="vertical" size={0}>
                  <Typography.Link
                    className="cell-title"
                    onClick={(e) => {
                      e.stopPropagation()
                      openAccount(r.user_id)
                    }}
                  >
                    {r.username}
                  </Typography.Link>
                  <span className="cell-sub" title={r.user_id}>
                    {r.user_id}
                  </span>
                </Space>
              ),
            },
            {
              title: t('Device'),
              dataIndex: 'device_id',
              width: 128,
              render: (v: string) => (
                <Tooltip title={v}>
                  <span className="table-id">{truncateMiddle(v)}</span>
                </Tooltip>
              ),
            },
            {
              title: t('Created at'),
              dataIndex: 'created_at',
              width: 104,
              render: (v: string) => (
                <Tooltip title={fmtTime(v)}>
                  <span>{fmtRelative(v)}</span>
                </Tooltip>
              ),
            },
            {
              title: t('Format'),
              dataIndex: 'format_version',
              width: 82,
              render: (v: number) => <Tag style={{ marginInlineEnd: 0 }}>v{v}</Tag>,
            },
            {
              title: t('Datasets'),
              dataIndex: 'datasets',
              width: 276,
              render: (v: DataBackupDataset[]) => (
                <Tooltip title={v.map((d) => `${d.dataset} ×${d.entities.toLocaleString()}`).join(', ')}>
                  <span className="cell-sub">{datasetSummary(v)}</span>
                </Tooltip>
              ),
            },
            {
              title: t('Entities'),
              dataIndex: 'entity_count',
              width: 76,
              render: (v: number) => v.toLocaleString(),
            },
            {
              title: t('Size'),
              dataIndex: 'total_bytes',
              width: 96,
              render: (v: number) => (
                <Tooltip title={t('{count} bytes (ciphertext only)', { count: v.toLocaleString() })}>
                  <span>{fmtBytes(v)}</span>
                </Tooltip>
              ),
            },
            {
              title: t('Label'),
              dataIndex: 'label',
              width: 136,
              render: (v: string | null) =>
                v ? (
                  <Tooltip title={v}>
                    <span className="cell-title">{v}</span>
                  </Tooltip>
                ) : (
                  <Typography.Text type="secondary">—</Typography.Text>
                ),
            },
            {
              title: t('Actions'),
              width: 52,
              render: (_, r) => (
                <Typography.Link
                  onClick={(e) => {
                    e.stopPropagation()
                    setSelected(r)
                  }}
                >
                  {t('Details')}
                </Typography.Link>
              ),
            },
          ]}
        />
      </Card>

      <Drawer
        open={Boolean(selected)}
        width={560}
        title={t('Backup details')}
        onClose={() => setSelected(null)}
        destroyOnClose
      >
        {selected && (
          <Space direction="vertical" size={14} style={{ width: '100%' }}>
            <div className="soft-panel">
              {t(
                'Backup contents are encrypted on the device; the platform only registers the manifest and its footprint.',
              )}
            </div>

            <section className="panel">
              <div className="panel-head">
                <span className="panel-title">{t('Account')}</span>
              </div>
              <div className="kv-row">
                <span className="k">{t('Username')}</span>
                <span className="v mono">{selected.username}</span>
              </div>
              <div className="kv-row">
                <span className="k">{t('User ID')}</span>
                <span className="v mono">{selected.user_id}</span>
              </div>
              <div className="kv-row">
                <span className="k">{t('Backup ID')}</span>
                <span className="v mono">{selected.backup_id}</span>
              </div>
              <div className="kv-row">
                <span className="k">{t('Device')}</span>
                <span className="v mono">{selected.device_id}</span>
              </div>
              <div className="kv-row">
                <span className="k">{t('Created at')}</span>
                <span className="v">{fmtTime(selected.created_at)}</span>
              </div>
              <div className="kv-row">
                <span className="k">{t('Registered at')}</span>
                <span className="v">{fmtTime(selected.registered_at)}</span>
              </div>
              <div className="kv-row">
                <span className="k">{t('Format')}</span>
                <span className="v">{`v${selected.format_version}`}</span>
              </div>
              <div className="kv-row">
                <span className="k">{t('Label')}</span>
                <span className="v">{selected.label || '—'}</span>
              </div>
              <div className="kv-row">
                <span className="k">{t('Entities')}</span>
                <span className="v">{selected.entity_count.toLocaleString()}</span>
              </div>
              <div className="kv-row">
                <span className="k">{t('Size')}</span>
                <span className="v">{fmtBytes(selected.total_bytes)}</span>
              </div>
            </section>

            <section className="panel">
              <div className="panel-head">
                <span className="panel-title">{t('Dataset breakdown')}</span>
                <span className="panel-sub">
                  {t('{count} datasets', { count: selected.datasets.length })}
                </span>
              </div>
              <Table<DataBackupDataset>
                size="small"
                rowKey="dataset"
                dataSource={selected.datasets}
                pagination={false}
                locale={{
                  emptyText: (
                    <Empty description={t('No dataset metadata registered')} image={Empty.PRESENTED_IMAGE_SIMPLE} />
                  ),
                }}
                columns={[
                  {
                    title: t('Dataset'),
                    dataIndex: 'dataset',
                    render: (v: string) => (
                      <Tooltip title={v}>
                        <span className="table-id">{v}</span>
                      </Tooltip>
                    ),
                  },
                  {
                    title: t('Entities'),
                    dataIndex: 'entities',
                    width: 96,
                    render: (v: number) => v.toLocaleString(),
                  },
                  {
                    title: t('Size'),
                    dataIndex: 'bytes',
                    width: 110,
                    render: (v: number) => fmtBytes(v),
                  },
                ]}
              />
            </section>
          </Space>
        )}
      </Drawer>
    </div>
  )
}
