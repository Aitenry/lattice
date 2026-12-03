import { useCallback, useEffect, useState } from 'react'
import { Alert, Button, Card, Empty, Spin, Table, Tooltip, Typography } from 'antd'
import {
  ApiOutlined,
  CloudServerOutlined,
  CloudUploadOutlined,
  DatabaseOutlined,
  FieldTimeOutlined,
  ReloadOutlined,
  TeamOutlined,
} from '@ant-design/icons'
import { useNavigate } from 'react-router-dom'
import { getDataOverview } from '@/api/endpoints'
import type { DataAccountRow, DataOverview, DataOverviewDatasetRow } from '@/api/types'
import { HelpTip } from '@/components/HelpTip'
import { useI18n } from '@/i18n'
import { errText } from '@/lib/errors'
import { fmtBytes, fmtRelative, fmtTime } from '@/lib/format'

/**
 * Data platform overview (`/data`, the landing page of the console).
 *
 * What this page answers first: how much encrypted data the platform holds, which
 * accounts own it and which datasets it is split into. Every number is a ciphertext
 * size or an index count — the server is zero-knowledge and cannot decode any of it,
 * so the console never offers a content view.
 *
 * `GET /v1/admin/data/overview` already returns the top accounts and the dataset
 * breakdown, so one request fills the whole page (no fan-out, no per-card requests).
 */
export default function DataOverviewPage() {
  const { t } = useI18n()
  const nav = useNavigate()
  const [overview, setOverview] = useState<DataOverview | null>(null)
  const [loading, setLoading] = useState(true)
  const [err, setErr] = useState<string | null>(null)
  const [loadedAt, setLoadedAt] = useState<string | null>(null)

  const load = useCallback(async () => {
    setLoading(true)
    setErr(null)
    try {
      const r = await getDataOverview()
      setOverview(r)
      setLoadedAt(new Date().toISOString())
    } catch (e) {
      setErr(errText(e))
    } finally {
      setLoading(false)
    }
  }, [])

  useEffect(() => {
    void load()
  }, [load])

  const totals = overview?.totals
  const accounts = overview?.accounts ?? []
  const datasets = overview?.datasets ?? []

  return (
    <div className="page-fill">
      {err && <Alert type="error" showIcon message={t('Failed to load')} description={err} />}

      <Card className="list-card">
        <div className="toolbar">
          <span className="muted">
            {t('All figures describe ciphertext and index metadata; the server cannot read user data')}
          </span>
          <HelpTip
            title={t(
              'The data platform stores end-to-end encrypted entities. The console can size each account and dataset (entity count, ciphertext bytes, devices, sync changes) but never decodes content; that is a property of the product, not a missing permission.',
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

        <div className="card-scroll">
          <Spin spinning={loading}>
            {/* 7 metrics: a slightly narrower min column keeps them on one row on a desktop viewport */}
            <div className="metric-strip" style={{ gridTemplateColumns: 'repeat(auto-fit, minmax(146px, 1fr))' }}>
              <div className="metric-cell">
                <div className="metric-head">
                  <span>{t('Accounts')}</span>
                  <TeamOutlined />
                </div>
                <div className="metric-value">{totals ? totals.accounts.toLocaleString() : '—'}</div>
                <div className="metric-hint">{t('Accounts that have uploaded encrypted entities')}</div>
              </div>
              <div className="metric-cell">
                <div className="metric-head">
                  <span>{t('Entities')}</span>
                  <DatabaseOutlined />
                </div>
                <div className="metric-value">{totals ? totals.entities.toLocaleString() : '—'}</div>
                <div className="metric-hint">{t('Encrypted records across every dataset')}</div>
              </div>
              <div className="metric-cell">
                <div className="metric-head">
                  <span>{t('Ciphertext bytes')}</span>
                  <CloudServerOutlined />
                </div>
                <div className="metric-value">
                  {totals ? (
                    <Tooltip title={t('{count} bytes (ciphertext only)', { count: totals.bytes.toLocaleString() })}>
                      <span>{fmtBytes(totals.bytes)}</span>
                    </Tooltip>
                  ) : (
                    '—'
                  )}
                </div>
                <div className="metric-hint">{t('Storage used by encrypted records, headers included')}</div>
              </div>
              <div className="metric-cell">
                <div className="metric-head">
                  <span>{t('Devices')}</span>
                  <ApiOutlined />
                </div>
                <div className="metric-value">{totals ? totals.devices.toLocaleString() : '—'}</div>
                <div className="metric-hint">{t('Registered devices that hold a sync cursor')}</div>
              </div>
              <div className="metric-cell">
                <div className="metric-head">
                  <span>{t('Changes')}</span>
                  <FieldTimeOutlined />
                </div>
                <div className="metric-value">{totals ? totals.changes.toLocaleString() : '—'}</div>
                <div className="metric-hint">{t('Sync changes recorded, deletions included')}</div>
              </div>
              <div className="metric-cell">
                <div className="metric-head">
                  <span>{t('Backups')}</span>
                  <CloudUploadOutlined />
                </div>
                <div className="metric-value">{totals ? totals.backups.toLocaleString() : '—'}</div>
                <div className="metric-hint">{t('Backup manifests registered by devices')}</div>
              </div>
              <div className="metric-cell">
                <div className="metric-head">
                  <span>{t('Backup footprint')}</span>
                </div>
                <div className="metric-value">
                  {totals ? (
                    <Tooltip
                      title={t('{count} bytes across every registered backup manifest', {
                        count: totals.backup_bytes.toLocaleString(),
                      })}
                    >
                      <span>{fmtBytes(totals.backup_bytes)}</span>
                    </Tooltip>
                  ) : (
                    '—'
                  )}
                </div>
                <div className="metric-hint">{t('Manifest size of all registered backups (not content)')}</div>
              </div>
            </div>

            <div className="split-2" style={{ marginTop: 16 }}>
              <section className="panel">
                <div className="panel-head">
                  <span className="panel-title">
                    {t('Datasets')}
                    <HelpTip
                      title={t(
                        'A dataset is one logical table/collection inside every account vault (for example notes, files or a plugin ledger). Numbers aggregate all accounts.',
                      )}
                    />
                  </span>
                  <span className="panel-sub">{t('{count} datasets', { count: datasets.length })}</span>
                </div>
                <Table<DataOverviewDatasetRow>
                  size="small"
                  rowKey="dataset"
                  dataSource={datasets}
                  pagination={false}
                  locale={{
                    emptyText: <Empty description={t('No datasets yet')} image={Empty.PRESENTED_IMAGE_SIMPLE} />,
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
                      title: t('Ciphertext bytes'),
                      dataIndex: 'bytes',
                      width: 126,
                      render: (v: number) => fmtBytes(v),
                    },
                    {
                      title: t('Accounts'),
                      dataIndex: 'accounts',
                      width: 88,
                      render: (v: number) => v.toLocaleString(),
                    },
                  ]}
                />
              </section>

              <section className="panel">
                <div className="panel-head">
                  <span className="panel-title">
                    {t('Top accounts')}
                    <HelpTip title={t('The accounts with the largest encrypted footprint on the platform.')} />
                  </span>
                  <span className="panel-sub">{t('{count} accounts', { count: accounts.length })}</span>
                </div>
                <Table<DataAccountRow>
                  size="small"
                  rowKey="user_id"
                  dataSource={accounts}
                  pagination={false}
                  locale={{
                    emptyText: <Empty description={t('No account data yet')} image={Empty.PRESENTED_IMAGE_SIMPLE} />,
                  }}
                  columns={[
                    {
                      title: t('Account'),
                      render: (_, r) => (
                        <span className="cell-sub" title={r.user_id}>
                          {r.display_name?.trim() || r.username}
                        </span>
                      ),
                    },
                    {
                      title: t('Datasets'),
                      dataIndex: 'datasets',
                      width: 88,
                      render: (v: number) => v.toLocaleString(),
                    },
                    {
                      title: t('Entities'),
                      dataIndex: 'entities',
                      width: 92,
                      render: (v: number) => v.toLocaleString(),
                    },
                    {
                      title: t('Ciphertext bytes'),
                      dataIndex: 'bytes',
                      width: 116,
                      render: (v: number) => fmtBytes(v),
                    },
                    {
                      title: t('Backups'),
                      dataIndex: 'backups',
                      width: 86,
                      render: (v: number, r) => (
                        <Tooltip
                          title={t('{count} backups · {size}', {
                            count: v.toLocaleString(),
                            size: fmtBytes(r.backup_bytes),
                          })}
                        >
                          <Typography.Link
                            onClick={() => nav(`/data/accounts/${encodeURIComponent(r.user_id)}`)}
                          >
                            {v.toLocaleString()}
                          </Typography.Link>
                        </Tooltip>
                      ),
                    },
                    {
                      title: t('Last activity'),
                      dataIndex: 'last_activity_at',
                      width: 112,
                      render: (v: string | null) =>
                        v ? (
                          <Tooltip title={fmtTime(v)}>
                            <span>{fmtRelative(v)}</span>
                          </Tooltip>
                        ) : (
                          <Typography.Text type="secondary">—</Typography.Text>
                        ),
                    },
                  ]}
                />
              </section>
            </div>

            {!loading && !err && !overview && (
              <div className="card-empty">
                <Empty description={t('No data-platform metrics yet')} image={Empty.PRESENTED_IMAGE_SIMPLE} />
              </div>
            )}
          </Spin>
        </div>
      </Card>
    </div>
  )
}
