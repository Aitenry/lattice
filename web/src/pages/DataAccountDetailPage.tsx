import { useCallback, useEffect, useState } from 'react'
import { Alert, Button, Card, Empty, Space, Table, Tabs, Tag, Tooltip, Typography } from 'antd'
import { ArrowLeftOutlined, ReloadOutlined } from '@ant-design/icons'
import { useNavigate, useParams } from 'react-router-dom'
import { getDataAccount } from '@/api/endpoints'
import type {
  DataAccountDatasetRow,
  DataAccountDeviceRow,
  DataAccountDetail,
  DataBackupDataset,
  DataBackupItem,
} from '@/api/types'
import { HelpTip } from '@/components/HelpTip'
import { UserAvatar } from '@/components/UserAvatar'
import { useFitRows } from '@/components/useFitRows'
import { useI18n } from '@/i18n'
import { datasetSummary, truncateMiddle } from '@/lib/backups'
import { errText } from '@/lib/errors'
import { fmtBytes, fmtRelative, fmtTime } from '@/lib/format'

/**
 * Account data detail (`/data/accounts/:id`).
 *
 * The per-account view of the data platform. The account identity and the five totals
 * stay pinned; the three row sets (datasets, devices, backups) are tabs, each paged to
 * the rows that fit. That keeps the page one screen tall instead of stacking sections.
 *
 * Everything is metadata: entity counts, ciphertext bytes, cursor watermarks. The
 * console cannot read a single entity, and it never displays key material — only
 * whether a key record is escrowed and when it was updated.
 */
export default function DataAccountDetailPage() {
  const { t } = useI18n()
  const nav = useNavigate()
  const { id } = useParams<{ id: string }>()

  const [detail, setDetail] = useState<DataAccountDetail | null>(null)
  const [loading, setLoading] = useState(true)
  const [err, setErr] = useState<string | null>(null)
  const datasetsFit = useFitRows()
  const devicesFit = useFitRows()
  const backupsFit = useFitRows()

  const load = useCallback(async () => {
    if (!id) return
    setLoading(true)
    setErr(null)
    try {
      setDetail(await getDataAccount(id))
    } catch (e) {
      setErr(errText(e))
    } finally {
      setLoading(false)
    }
  }, [id])

  useEffect(() => {
    void load()
  }, [load])

  const identity = detail?.user
  const username = identity?.username ?? '—'
  const userId = identity?.user_id ?? identity?.id ?? id ?? '—'
  const displayName = identity?.display_name?.trim() || username
  const totals = detail?.totals
  const datasets = detail?.datasets ?? []
  const devices = detail?.devices ?? []
  const backups = detail?.backups
  const backupItems = backups?.items ?? []
  const keyPresent = Boolean(detail?.key_record?.present)
  const keyUpdated = detail?.key_record?.updated_at

  return (
    <div className="page-fill">
      {err && <Alert type="error" showIcon message={t('Failed to load details')} description={err} />}

      <Card className="list-card">
        <div className="toolbar">
          <Button type="text" icon={<ArrowLeftOutlined />} onClick={() => nav('/data/accounts')}>
            {t('Back to accounts')}
          </Button>
          <UserAvatar name={displayName} src={identity?.avatar} size={24} />
          <Typography.Text strong>{displayName}</Typography.Text>
          <span className="muted">{t('Ciphertext and index metadata only')}</span>
          <div className="toolbar-right">
            <Button icon={<ReloadOutlined />} loading={loading} onClick={() => void load()}>
              {t('Refresh')}
            </Button>
          </div>
        </div>

        <div className="account-summary">
          <div className="as-item">
            <span className="as-label">{t('Username')}</span>
            <span className="as-value mono" title={username}>{username}</span>
          </div>
          <div className="as-item">
            <span className="as-label">{t('User ID')}</span>
            <span className="as-value mono" title={userId}>{userId}</span>
          </div>
          <div className="as-item">
            <span className="as-label">
              {t('Key record')}
              <HelpTip
                title={t(
                  'Escrowed means the account vault master key has a server-side record, so a brand-new device can recover the account data. The console shows only whether the record exists and when it changed, never key material.',
                )}
              />
            </span>
            <span className="as-value">
              <Tag color={keyPresent ? 'green' : 'default'} style={{ marginInlineEnd: 6 }}>
                {keyPresent ? t('Escrowed') : t('Not escrowed')}
              </Tag>
              <span className="muted">
                {keyUpdated ? t('updated {time}', { time: fmtTime(keyUpdated) }) : '—'}
              </span>
            </span>
          </div>
        </div>

        <div className="metric-strip account-metrics">
          <div className="metric-cell">
            <div className="metric-head">{t('Entities')}</div>
            <div className="metric-value">{totals ? totals.entities.toLocaleString() : '—'}</div>
            <div className="metric-hint">{t('Encrypted records in this account')}</div>
          </div>
          <div className="metric-cell">
            <div className="metric-head">{t('Ciphertext bytes')}</div>
            <div className="metric-value">{totals ? fmtBytes(totals.bytes) : '—'}</div>
            <div className="metric-hint">{t('Ciphertext storage used by this account')}</div>
          </div>
          <div className="metric-cell">
            <div className="metric-head">{t('Devices')}</div>
            <div className="metric-value">{totals ? totals.devices.toLocaleString() : '—'}</div>
            <div className="metric-hint">{t('Devices holding a sync cursor')}</div>
          </div>
          <div className="metric-cell">
            <div className="metric-head">{t('Changes')}</div>
            <div className="metric-value">{totals ? totals.changes.toLocaleString() : '—'}</div>
            <div className="metric-hint">{t('Recorded sync changes')}</div>
          </div>
          <div className="metric-cell">
            <div className="metric-head">{t('Forgotten')}</div>
            <div className="metric-value">{totals ? totals.forgotten.toLocaleString() : '—'}</div>
            <div className="metric-hint">{t('Entities removed from the sync layer')}</div>
          </div>
        </div>

        <Tabs
          className="page-tabs"
          defaultActiveKey="datasets"
          items={[
            {
              key: 'datasets',
              label: `${t('Datasets')} · ${datasets.length}`,
              children: (
                <div className="table-fit" ref={datasetsFit.ref}>
                  <Table<DataAccountDatasetRow>
                    size="small"
                    rowKey="dataset"
                    loading={loading}
                    dataSource={datasets}
                    pagination={{
                      pageSize: datasetsFit.pageSize,
                      total: datasets.length,
                      showSizeChanger: false,
                      hideOnSinglePage: true,
                    }}
                    locale={{
                      emptyText: (
                        <Empty description={t('This account has no data yet')} image={Empty.PRESENTED_IMAGE_SIMPLE} />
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
                        width: 110,
                        align: 'right',
                        render: (v: number) => v.toLocaleString(),
                      },
                      {
                        title: t('Ciphertext bytes'),
                        dataIndex: 'bytes',
                        width: 130,
                        align: 'right',
                        render: (v: number) => fmtBytes(v),
                      },
                      {
                        title: t('Deleted'),
                        dataIndex: 'deleted',
                        width: 90,
                        align: 'right',
                        render: (v: number) => v.toLocaleString(),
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
                    ]}
                  />
                </div>
              ),
            },
            {
              key: 'devices',
              label: (
                <span>
                  {t('Device cursors')} · {devices.length}
                  <HelpTip
                    title={t(
                      'One row per registered device: the last acknowledged device sequence and its sync cursor. A cursor behind device_seq means that device still has changes to pull.',
                    )}
                  />
                </span>
              ),
              children: (
                <div className="table-fit" ref={devicesFit.ref}>
                  <Table<DataAccountDeviceRow>
                    size="small"
                    rowKey="device_id"
                    loading={loading}
                    dataSource={devices}
                    pagination={{
                      pageSize: devicesFit.pageSize,
                      total: devices.length,
                      showSizeChanger: false,
                      hideOnSinglePage: true,
                    }}
                    locale={{
                      emptyText: (
                        <Empty description={t('No devices have synced yet')} image={Empty.PRESENTED_IMAGE_SIMPLE} />
                      ),
                    }}
                    columns={[
                      {
                        title: t('Device'),
                        dataIndex: 'device_id',
                        render: (v: string) => (
                          <Tooltip title={v}>
                            <span className="table-id">{v}</span>
                          </Tooltip>
                        ),
                      },
                      {
                        title: t('Device sequence'),
                        dataIndex: 'device_seq',
                        width: 130,
                        align: 'right',
                        render: (v: number) => v.toLocaleString(),
                      },
                      {
                        title: t('Cursor'),
                        dataIndex: 'cursor',
                        width: 110,
                        align: 'right',
                        render: (v: number | string | null) =>
                          v == null ? <span className="muted">—</span> : String(v),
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
                    ]}
                  />
                </div>
              ),
            },
            {
              key: 'backups',
              label: `${t('Backups')} · ${backups?.count ?? backupItems.length}`,
              children: (
                <div className="backup-tab">
                  <div className="tab-hint">
                    <span>
                      {backups
                        ? t('{count} backups · {size}', {
                            count: backups.count.toLocaleString(),
                            size: fmtBytes(backups.total_bytes),
                          })
                        : '—'}
                    </span>
                    {identity?.username && (
                      <Typography.Link
                        onClick={() => nav(`/data/backups?q=${encodeURIComponent(identity.username ?? '')}`)}
                      >
                        {t('View all backups')}
                      </Typography.Link>
                    )}
                  </div>
                  <div className="table-fit" ref={backupsFit.ref}>
                    <Table<DataBackupItem>
                      size="small"
                      rowKey="backup_id"
                      loading={loading}
                      dataSource={backupItems}
                      pagination={{
                        pageSize: backupsFit.pageSize,
                        total: backupItems.length,
                        showSizeChanger: false,
                        hideOnSinglePage: true,
                      }}
                      locale={{
                        emptyText: (
                          <Space direction="vertical" size={4} style={{ maxWidth: 520, padding: '8px 0' }}>
                            <Typography.Text strong style={{ fontSize: 13 }}>
                              {t('No backups registered for this account yet')}
                            </Typography.Text>
                            <Typography.Text type="secondary" style={{ fontSize: 12, lineHeight: 1.7 }}>
                              {t(
                                'Backups are created per device and appear here after that device registers its manifest. Backup contents are encrypted on the device; the platform only registers the manifest and its footprint.',
                              )}
                            </Typography.Text>
                          </Space>
                        ),
                      }}
                      columns={[
                        {
                          title: t('Created at'),
                          dataIndex: 'created_at',
                          width: 120,
                          render: (v: string) => (
                            <Tooltip title={fmtTime(v)}>
                              <span>{fmtRelative(v)}</span>
                            </Tooltip>
                          ),
                        },
                        {
                          title: t('Device'),
                          dataIndex: 'device_id',
                          width: 168,
                          render: (v: string) => (
                            <Tooltip title={v}>
                              <span className="table-id">{truncateMiddle(v)}</span>
                            </Tooltip>
                          ),
                        },
                        {
                          title: t('Datasets'),
                          dataIndex: 'datasets',
                          render: (v: DataBackupDataset[]) => (
                            <Tooltip title={v.map((d) => `${d.dataset} ×${d.entities.toLocaleString()}`).join(', ')}>
                              <span className="cell-sub">{datasetSummary(v)}</span>
                            </Tooltip>
                          ),
                        },
                        {
                          title: t('Entities'),
                          dataIndex: 'entity_count',
                          width: 100,
                          align: 'right',
                          render: (v: number) => v.toLocaleString(),
                        },
                        {
                          title: t('Size'),
                          dataIndex: 'total_bytes',
                          width: 100,
                          align: 'right',
                          render: (v: number) => fmtBytes(v),
                        },
                        {
                          title: t('Label'),
                          dataIndex: 'label',
                          width: 140,
                          render: (v: string | null) =>
                            v ? (
                              <Tooltip title={v}>
                                <span className="cell-title">{v}</span>
                              </Tooltip>
                            ) : (
                              <Typography.Text type="secondary">—</Typography.Text>
                            ),
                        },
                      ]}
                    />
                  </div>
                </div>
              ),
            },
          ]}
        />
      </Card>
    </div>
  )
}
