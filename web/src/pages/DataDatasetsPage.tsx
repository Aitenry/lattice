import { useCallback, useEffect, useState } from 'react'
import { useFitRows } from '@/components/useFitRows'
import { Alert, Button, Card, Empty, Table, Tooltip, Typography } from 'antd'
import { ReloadOutlined } from '@ant-design/icons'
import { listDataDatasets } from '@/api/endpoints'
import type { DataDatasetRow } from '@/api/types'
import { HelpTip } from '@/components/HelpTip'
import { useI18n } from '@/i18n'
import { errText } from '@/lib/errors'
import { fmtBytes, fmtRelative, fmtTime } from '@/lib/format'

/**
 * Datasets (`/data/datasets`): one row per logical dataset across the whole platform.
 *
 * A dataset is a table/collection namespace inside each account vault. The table
 * aggregates every account: how many accounts use it, how many encrypted entities it
 * holds, its ciphertext footprint and the latest activity. Names are identifiers, so
 * they render monospace — never as marketing copy.
 */
export default function DataDatasetsPage() {
  const { t } = useI18n()
  const [rows, setRows] = useState<DataDatasetRow[]>([])
  const [page, setPage] = useState(1)
  const [loading, setLoading] = useState(true)
  const [err, setErr] = useState<string | null>(null)
  const { ref: tableRef, pageSize } = useFitRows()

  const load = useCallback(async () => {
    setLoading(true)
    setErr(null)
    try {
      setRows((await listDataDatasets()).items ?? [])
    } catch (e) {
      setErr(errText(e))
    } finally {
      setLoading(false)
    }
  }, [])

  useEffect(() => {
    void load()
  }, [load])

  useEffect(() => {
    setPage(1)
  }, [pageSize])

  return (
    <div className="page-fill">
      {err && <Alert type="error" showIcon message={t('Failed to load')} description={err} />}

      <Card className="list-card">
        <div className="toolbar">
          <span className="muted">{t('{count} datasets', { count: rows.length })}</span>
          <HelpTip
            title={t(
              'A dataset is one logical table inside every account vault (for example notes, files or a plugin ledger). Counts and sizes aggregate all accounts and always describe ciphertext.',
            )}
          />
          <div className="toolbar-right">
            <Button icon={<ReloadOutlined />} loading={loading} onClick={() => void load()}>
              {t('Refresh')}
            </Button>
          </div>
        </div>

        <div className="table-fit" ref={tableRef}>
        <Table<DataDatasetRow>
          size="small"
          rowKey="dataset"
          loading={loading}
          dataSource={rows}
          pagination={{
            current: page,
            pageSize,
            total: rows.length,
            showSizeChanger: false,
            onChange: (p) => setPage(p),
            showTotal: (count) => t('{count} datasets', { count }),
          }}
          locale={{
            emptyText: (
              <Empty description={t('No datasets registered yet')} image={Empty.PRESENTED_IMAGE_SIMPLE} />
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
              title: t('Accounts'),
              dataIndex: 'accounts',
              width: 110,
              render: (v: number) => v.toLocaleString(),
            },
            {
              title: t('Entities'),
              dataIndex: 'entities',
              width: 120,
              render: (v: number) => v.toLocaleString(),
            },
            {
              title: t('Ciphertext bytes'),
              dataIndex: 'bytes',
              width: 150,
              render: (v: number) => (
                <Tooltip title={t('{count} bytes (ciphertext only)', { count: v.toLocaleString() })}>
                  <span>{fmtBytes(v)}</span>
                </Tooltip>
              ),
            },
            {
              title: t('Last activity'),
              dataIndex: 'last_activity_at',
              width: 140,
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
      </Card>
    </div>
  )
}
