import { useCallback, useEffect, useState } from 'react'
import { Alert, Button, Card, Empty, Space, Table, Tag, Tooltip, Typography } from 'antd'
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
import { useI18n } from '@/i18n'
import { datasetSummary, truncateMiddle } from '@/lib/backups'
import { errText } from '@/lib/errors'
import { fmtBytes, fmtRelative, fmtTime } from '@/lib/format'

/**
 * Account data detail (`/data/accounts/:id`).
 *
 * The per-account view of the data platform: dataset breakdown, device sync cursors and
 * the vault key-record status. This is the **source of truth for per-device rows** —
 * the contract has no global device list, so `/data/devices` aggregates device counts
 * and links back here.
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

  return (
    <div className="page-fill">
      {err && <Alert type="error" showIcon message={t('Failed to load details')} description={err} />}

      <Card className="list-card">
        <div className="toolbar">
          <Button
            type="text"
            icon={<ArrowLeftOutlined />}
            onClick={() => nav('/data/accounts')}
          >
            {t('Back to accounts')}
          </Button>
          <Typography.Text strong>{displayName}</Typography.Text>
          <span className="muted">{t('Ciphertext and index metadata only')}</span>
          <div className="toolbar-right">
            <Button icon={<ReloadOutlined />} loading={loading} onClick={() => void load()}>
              {t('Refresh')}
            </Button>
          </div>
        </div>

        <div className="card-scroll">
          <section className="panel">
            <div className="panel-head">
              <span className="panel-title">
                {t('Account')}
                <HelpTip
                  title={t(
                    'The account this data belongs to. Usernames are the stable login identifier; the user ID is what the data API uses.',
                  )}
                />
              </span>
              <Space size={8}>
                <Tag color={keyPresent ? 'green' : 'default'} style={{ marginInlineEnd: 0 }}>
                  {keyPresent ? t('Escrowed') : t('Not escrowed')}
                </Tag>
                <HelpTip
                  title={t(
                    'Escrowed means the account vault master key has a server-side record, so a brand-new device can recover the account data. The console shows only whether the record exists and when it changed, never key material.',
                  )}
                />
              </Space>
            </div>
            <div className="kv-row">
              <span className="k">{t('Username')}</span>
              <span className="v mono">{username}</span>
            </div>
            <div className="kv-row">
              <span className="k">{t('User ID')}</span>
              <span className="v mono">{userId}</span>
            </div>
            <div className="kv-row">
              <span className="k">{t('Key record')}</span>
              <span className="v">
                {detail?.key_record?.updated_at
                  ? t('{state} · updated {time}', {
                      state: keyPresent ? t('Escrowed') : t('Not escrowed'),
                      time: fmtTime(detail.key_record.updated_at),
                    })
                  : keyPresent
                    ? t('Escrowed')
                    : t('Not escrowed')}
              </span>
            </div>
          </section>

          <div className="metric-strip" style={{ marginTop: 14 }}>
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

          <section className="panel" style={{ marginTop: 16 }}>
            <div className="panel-head">
              <span className="panel-title">
                {t('Backups')}
                <HelpTip
                  title={t(
                    'A backup is created on the account’s own device and stays in that device’s local vault. The platform registers only the manifest summary (datasets, entity counts, bytes, device, time) and the total footprint.',
                  )}
                />
              </span>
              <Space size={12}>
                <span className="panel-sub">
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
              </Space>
            </div>
            <Table<DataBackupItem>
              size="small"
              rowKey="backup_id"
              loading={loading}
              dataSource={backupItems}
              pagination={false}
              locale={{
                emptyText: (
                  <Empty
                    image={Empty.PRESENTED_IMAGE_SIMPLE}
                    description={
                      <Space direction="vertical" size={6} style={{ maxWidth: 520, paddingBottom: 12 }}>
                        <Typography.Text strong style={{ fontSize: 13 }}>
                          {t('No backups registered for this account yet')}
                        </Typography.Text>
                        <Typography.Text type="secondary" style={{ fontSize: 12, lineHeight: 1.7 }}>
                          {t(
                            'Backups are created per device and appear here after that device registers its manifest. Backup contents are encrypted on the device; the platform only registers the manifest and its footprint.',
                          )}
                        </Typography.Text>
                      </Space>
                    }
                  />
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
                  width: 90,
                  render: (v: number) => v.toLocaleString(),
                },
                {
                  title: t('Size'),
                  dataIndex: 'total_bytes',
                  width: 100,
                  render: (v: number) => (
                    <Tooltip title={t('{count} bytes (ciphertext only)', { count: v.toLocaleString() })}>
                      <span>{fmtBytes(v)}</span>
                    </Tooltip>
                  ),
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
          </section>

          <div className="split-2" style={{ marginTop: 16 }}>
            <section className="panel">
              <div className="panel-head">
                <span className="panel-title">{t('Dataset breakdown')}</span>
                <span className="panel-sub">{t('{count} datasets', { count: datasets.length })}</span>
              </div>
              <Table<DataAccountDatasetRow>
                size="small"
                rowKey="dataset"
                loading={loading}
                dataSource={datasets}
                pagination={false}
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
                    width: 82,
                    render: (v: number) => v.toLocaleString(),
                  },
                  {
                    title: t('Ciphertext bytes'),
                    dataIndex: 'bytes',
                    width: 112,
                    render: (v: number) => fmtBytes(v),
                  },
                  {
                    title: t('Deleted'),
                    dataIndex: 'deleted',
                    width: 72,
                    render: (v: number) => v.toLocaleString(),
                  },
                  {
                    title: t('Last activity'),
                    dataIndex: 'last_activity_at',
                    width: 104,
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

            <section className="panel">
              <div className="panel-head">
                <span className="panel-title">
                  {t('Devices & cursors')}
                  <HelpTip
                    title={t(
                      'One row per registered device: the last acknowledged device sequence and its sync cursor. A cursor behind device_seq means that device still has changes to pull.',
                    )}
                  />
                </span>
                <span className="panel-sub">{t('{count} devices', { count: devices.length })}</span>
              </div>
              <Table<DataAccountDeviceRow>
                size="small"
                rowKey="device_id"
                loading={loading}
                dataSource={devices}
                pagination={false}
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
                    width: 118,
                    render: (v: number) => v.toLocaleString(),
                  },
                  {
                    title: t('Cursor'),
                    dataIndex: 'cursor',
                    width: 96,
                    render: (v: number | string | null) =>
                      v == null ? <span className="muted">—</span> : String(v),
                  },
                  {
                    title: t('Last activity'),
                    dataIndex: 'last_activity_at',
                    width: 120,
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
        </div>
      </Card>
    </div>
  )
}
