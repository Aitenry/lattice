import { useCallback, useEffect, useState } from 'react'
import { Alert, Button, Card, Empty, Space, Table, Tooltip } from 'antd'
import { ReloadOutlined } from '@ant-design/icons'
import { listDataForgotten } from '@/api/endpoints'
import type { DataForgottenRow } from '@/api/types'
import { HelpTip } from '@/components/HelpTip'
import { LIST_PAGE_SIZE, LIST_SCROLL_Y } from '@/components/listLayout'
import { useI18n } from '@/i18n'
import { errText } from '@/lib/errors'
import { fmtRelative, fmtTime } from '@/lib/format'

/**
 * Forgotten records (`/data/forgotten`).
 *
 * When a client removes an entity it becomes a tombstone: the sync layer keeps a
 * record that the entity was forgotten (and when) so other devices stop serving it.
 * This page is the paged audit view of those tombstones. Entity IDs are opaque
 * ciphertext-side identifiers — the console cannot resolve them to content.
 */
export default function DataForgottenPage() {
  const { t } = useI18n()
  const [rows, setRows] = useState<DataForgottenRow[]>([])
  const [total, setTotal] = useState(0)
  const [page, setPage] = useState(1)
  const [loading, setLoading] = useState(true)
  const [err, setErr] = useState<string | null>(null)

  const load = useCallback(async () => {
    setLoading(true)
    setErr(null)
    try {
      const r = await listDataForgotten({ page, page_size: LIST_PAGE_SIZE })
      setRows(r.items ?? [])
      setTotal(r.total ?? 0)
    } catch (e) {
      setErr(errText(e))
    } finally {
      setLoading(false)
    }
  }, [page])

  useEffect(() => {
    void load()
  }, [load])

  return (
    <div className="page-fill">
      {err && <Alert type="error" showIcon message={t('Failed to load')} description={err} />}

      <Card className="list-card">
        <div className="toolbar">
          <span className="muted">{t('{count} forgotten entities', { count: total })}</span>
          <HelpTip
            title={t(
              'Forgetting an entity leaves a tombstone so every device stops serving it. The record keeps the dataset name, the opaque entity ID, the account and the time — never the content.',
            )}
          />
          <div className="toolbar-right">
            <Button icon={<ReloadOutlined />} loading={loading} onClick={() => void load()}>
              {t('Refresh')}
            </Button>
          </div>
        </div>

        <Table<DataForgottenRow>
          size="small"
          rowKey={(r) => `${r.user_id}:${r.dataset}:${r.entity_id}`}
          loading={loading}
          dataSource={rows}
          scroll={{ y: LIST_SCROLL_Y }}
          locale={{
            emptyText: (
              <Empty
                description={t('No forgotten records')}
                image={Empty.PRESENTED_IMAGE_SIMPLE}
              />
            ),
          }}
          pagination={{
            current: page,
            pageSize: LIST_PAGE_SIZE,
            total,
            showSizeChanger: false,
            onChange: (p) => setPage(p),
            showTotal: (count) => t('{count} items', { count }),
          }}
          columns={[
            {
              title: t('Dataset'),
              dataIndex: 'dataset',
              width: 180,
              render: (v: string) => (
                <Tooltip title={v}>
                  <span className="table-id">{v}</span>
                </Tooltip>
              ),
            },
            {
              title: t('Entity ID'),
              dataIndex: 'entity_id',
              render: (v: string) => (
                <Tooltip title={v}>
                  <span className="table-id">{v}</span>
                </Tooltip>
              ),
            },
            {
              title: t('Account'),
              width: 240,
              render: (_, r) => (
                <Space direction="vertical" size={0}>
                  <span className="cell-title">{r.username}</span>
                  <span className="cell-sub" title={r.user_id}>
                    {r.user_id}
                  </span>
                </Space>
              ),
            },
            {
              title: t('Forgotten at'),
              dataIndex: 'forgot_at',
              width: 150,
              render: (v: string) => (
                <Tooltip title={fmtTime(v)}>
                  <span>{fmtRelative(v)}</span>
                </Tooltip>
              ),
            },
          ]}
        />
      </Card>
    </div>
  )
}
