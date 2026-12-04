import { useCallback, useEffect, useMemo, useState } from 'react'
import { Alert, Button, Empty, Spin, Typography } from 'antd'
import { ReloadOutlined } from '@ant-design/icons'
import { useNavigate } from 'react-router-dom'
import { getDataOverview } from '@/api/endpoints'
import type { DataAccountRow, DataOverview, DataOverviewDatasetRow } from '@/api/types'
import { HelpTip } from '@/components/HelpTip'
import { UserAvatar } from '@/components/UserAvatar'
import { useFitRows } from '@/components/useFitRows'
import { useI18n } from '@/i18n'
import { errText } from '@/lib/errors'
import { fmtBytes, fmtRelative, fmtTime } from '@/lib/format'

interface Slice {
  key: string
  label: string
  bytes: number
  pct: number
  tone: string
}

/** Display aliases for the dataset segments operators see in the data platform. */
const DATASET_PART: Record<string, string> = {
  notes: '笔记',
  files: '文件',
  messages: '消息',
  contacts: '联系人',
  calendar: '日历',
  plugins: '插件',
  plugin: '插件',
  state: '状态',
  documents: '文档',
  ledger: '账本',
  topics: '主题',
  media: '媒体',
}

function datasetSub(id: string): string {
  return id
    .split(/[.:]/)
    .map((part) => DATASET_PART[part])
    .filter(Boolean)
    .join(' · ')
}

/**
 * Data platform overview (`/data`, the landing page of the console).
 *
 * "Signal Board": a storage card with its composition, a six-line running-metrics
 * scoreboard, then two ranking lists (datasets by footprint, accounts by footprint).
 * The page is a summary; full per-account rows live on the account detail page.
 *
 * No page title: the shell breadcrumb is the title, like every other console page.
 * No page scrollbar: each list is cut to the rows that fit, with a link to the full page.
 */
export default function DataOverviewPage() {
  const { t } = useI18n()
  const nav = useNavigate()
  const [overview, setOverview] = useState<DataOverview | null>(null)
  const [loading, setLoading] = useState(true)
  const [err, setErr] = useState<string | null>(null)
  const [loadedAt, setLoadedAt] = useState<string | null>(null)
  const rankFit = useFitRows({ rowHeight: 56, chrome: 0, min: 2 })
  const accountsFit = useFitRows({ rowHeight: 64, chrome: 0, min: 2 })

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
  const totalBytes = totals?.bytes ?? 0
  const totalAccounts = totals?.accounts ?? 0
  const avgPerAccount = totalAccounts > 0 ? totalBytes / totalAccounts : null

  const slices = useMemo<Slice[]>(() => {
    const ranked = [...datasets].sort((a, b) => b.bytes - a.bytes)
    const visible = ranked.slice(0, 5)
    const rest = ranked.slice(5)
    const restBytes = rest.reduce((sum, d) => sum + d.bytes, 0)
    const pct = (bytes: number) => (totalBytes > 0 ? (bytes / totalBytes) * 100 : 0)
    const rows: Slice[] = visible.map((d, i) => ({
      key: d.dataset,
      label: d.dataset,
      bytes: d.bytes,
      pct: pct(d.bytes),
      tone: `chart-c${(i % 5) + 1}`,
    }))
    if (restBytes > 0) {
      rows.push({ key: '__other', label: t('Other'), bytes: restBytes, pct: pct(restBytes), tone: 'chart-c6' })
    }
    return rows
  }, [datasets, t, totalBytes])

  const sortedDatasets = useMemo(
    () => [...datasets].sort((a, b) => b.bytes - a.bytes),
    [datasets],
  )
  const shownDatasets = sortedDatasets.slice(0, rankFit.pageSize)
  const shownAccounts = accounts.slice(0, Math.min(6, accountsFit.pageSize))
  const maxDatasetBytes = Math.max(1, ...sortedDatasets.map((d) => d.bytes))
  const toneOf = (id: string) => slices.find((s) => s.key === id)?.tone ?? 'chart-c6'

  const bytesText = totals ? fmtBytes(totals.bytes) : '—'
  const [bytesValue, bytesUnit] = bytesText === '—' ? ['—', ''] : bytesText.split(' ')
  const backupText = totals ? fmtBytes(totals.backup_bytes) : '—'
  const [backupValue, backupUnit] = backupText === '—' ? ['—', ''] : backupText.split(' ')

  return (
    <div className="page-fill overview-page">
      {err && <Alert type="error" showIcon message={t('Failed to load')} description={err} />}

      <Spin spinning={loading}>
        <div className="ov-top">
          <section className="panel ov-card ov-storage">
            <div className="ov-storage-head">
              <div className="ov-storage-label">
                {t('Ciphertext storage total')}
                <HelpTip
                  title={t(
                    'Ciphertext bytes across every dataset, headers included. The bar below splits the same total by dataset so the number has a shape, not just a size.',
                  )}
                />
              </div>
              <div className="ov-storage-actions">
                {loadedAt && (
                  <span className="ov-updated">{t('Updated at {time}', { time: fmtTime(loadedAt) })}</span>
                )}
                <Button
                  size="small"
                  type="text"
                  icon={<ReloadOutlined />}
                  loading={loading}
                  onClick={() => void load()}
                >
                  {t('Refresh')}
                </Button>
              </div>
            </div>
            <div className="ov-storage-hero">
              <span className="v">{bytesValue}</span>
              <span className="u">{bytesUnit}</span>
            </div>
            <div className="ov-storage-meta">
              <b>{totalAccounts.toLocaleString()}</b> {t('Accounts')} · <b>{datasets.length}</b>{' '}
              {t('Datasets')} · {t('average')} <b>{avgPerAccount != null ? fmtBytes(avgPerAccount) : '—'}</b>{' '}
              {t('per account')}
            </div>
            <div className="ov-stack">
              {slices.map((s) => (
                <i key={s.key} className={s.tone} style={{ flexGrow: Math.max(s.bytes, 1) }} />
              ))}
            </div>
            <div className="ov-legend">
              {slices.map((s) => (
                <div key={s.key} className="ov-legend-item" title={`${s.label} · ${fmtBytes(s.bytes)}`}>
                  <i className={s.tone} />
                  <span className="name">{s.label}</span>
                  <span className="pct">{s.pct.toFixed(1)}%</span>
                  <span className="bytes">{fmtBytes(s.bytes)}</span>
                </div>
              ))}
            </div>
          </section>

          <section className="panel ov-card ov-metrics">
            <div className="panel-head">
              <div className="panel-title">{t('Running metrics')}</div>
              <div className="panel-meta">{t('Current snapshot')}</div>
            </div>
            <div className="ov-metric">
              <span className="label">{t('Ciphertext records')}</span>
              <span className="value">
                {(totals?.entities ?? 0).toLocaleString()}
                <em>{t('records unit')}</em>
              </span>
            </div>
            <div className="ov-metric">
              <span className="label">{t('Covered accounts')}</span>
              <span className="value">
                {totalAccounts.toLocaleString()}
                <em>{t('accounts unit')}</em>
              </span>
            </div>
            <div className="ov-metric">
              <span className="label">{t('Synced devices')}</span>
              <span className="value">
                {(totals?.devices ?? 0).toLocaleString()}
                <em>{t('devices unit')}</em>
              </span>
            </div>
            <div className="ov-metric">
              <span className="label">{t('Recorded sync changes')}</span>
              <span className="value">
                {(totals?.changes ?? 0).toLocaleString()}
                <em>{t('times unit')}</em>
              </span>
            </div>
            <div className="ov-metric">
              <span className="label">{t('Registered backup manifests')}</span>
              <span className="value">
                {(totals?.backups ?? 0).toLocaleString()}
                <em>{t('manifests unit')}</em>
              </span>
            </div>
            <div className="ov-metric">
              <span className="label">{t('Manifest footprint')}</span>
              <span className="value">
                {backupValue}
                <em>{backupUnit}</em>
              </span>
            </div>
          </section>
        </div>

        <div className="ov-bottom">
          <section className="panel ov-card ov-datasets">
            <div className="panel-head">
              <div className="panel-title">
                {t('Datasets')}
                <span className="count">{datasets.length}</span>
              </div>
            </div>
            <div className="ov-rank-list" ref={rankFit.ref}>
              {shownDatasets.map((d: DataOverviewDatasetRow) => (
                <div key={d.dataset} className="ov-rank-row">
                  <div className="ov-rank-name">
                    <i className={toneOf(d.dataset)} />
                    <div>
                      <div className="ov-rank-id" title={d.dataset}>
                        {d.dataset}
                      </div>
                      <div className="ov-rank-sub">{datasetSub(d.dataset)}</div>
                    </div>
                  </div>
                  <div className="ov-rank-track">
                    <i
                      className={toneOf(d.dataset)}
                      style={{ width: `${Math.max(2, (d.bytes / maxDatasetBytes) * 100)}%` }}
                    />
                  </div>
                  <div className="ov-rank-bytes">{fmtBytes(d.bytes)}</div>
                  <div className="ov-rank-pct">
                    {(totalBytes > 0 ? (d.bytes / totalBytes) * 100 : 0).toFixed(1)}%
                  </div>
                </div>
              ))}
              {shownDatasets.length === 0 ? (
                <div className="ov-account-empty">
                  <Empty description={t('No datasets yet')} image={Empty.PRESENTED_IMAGE_SIMPLE} />
                </div>
              ) : shownDatasets.length < rankFit.pageSize ? (
                <div className="ov-rank-note">
                  {t('All {count} datasets are listed', { count: datasets.length })}
                </div>
              ) : null}
            </div>
            <div className="panel-foot">
              <span>
                {t('Total')} <b>{fmtBytes(totalBytes)}</b> ·{' '}
                <b>{(totals?.entities ?? 0).toLocaleString()}</b> {t('records')}
              </span>
              <Typography.Link onClick={() => nav('/data/datasets')}>{t('View datasets')} →</Typography.Link>
            </div>
          </section>

          <section className="panel ov-card ov-accounts">
            <div className="panel-head">
              <div className="panel-title">{t('Account footprint Top 6')}</div>
            </div>
            <div className="ov-account-list" ref={accountsFit.ref}>
              {shownAccounts.map((a: DataAccountRow) => {
                const name = a.display_name?.trim() || a.username
                return (
                  <button
                    key={a.user_id}
                    type="button"
                    className="ov-account"
                    onClick={() => nav(`/data/accounts/${encodeURIComponent(a.user_id)}`)}
                  >
                    <span className="ov-account-main">
                      <UserAvatar
                        name={name}
                        src={a.avatar}
                        size={24}
                        className="ov-account-avatar"
                      />
                      <span className="ov-account-text">
                        <span className="ov-account-line">
                          <span className="ov-account-name">{name}</span>
                          <span className="ov-account-bytes">{fmtBytes(a.bytes)}</span>
                        </span>
                        <span className="ov-account-meta">
                          <span>
                            {t('datasets in account', { count: a.datasets })} ·{' '}
                            {t('backups in account', { count: a.backups })}
                          </span>
                          <span>{a.last_activity_at ? fmtRelative(a.last_activity_at) : '—'}</span>
                        </span>
                      </span>
                    </span>
                  </button>
                )
              })}
              {shownAccounts.length === 0 && (
                <div className="ov-account-empty">
                  <Empty description={t('No account data yet')} image={Empty.PRESENTED_IMAGE_SIMPLE} />
                </div>
              )}
            </div>
            <div className="panel-foot">
              <span>{t('Only the top {count} accounts by ciphertext size', { count: shownAccounts.length })}</span>
              <Typography.Link onClick={() => nav('/data/accounts')}>{t('View all')} →</Typography.Link>
            </div>
          </section>
        </div>
      </Spin>
    </div>
  )
}
