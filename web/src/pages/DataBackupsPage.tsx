import { Button, Card, Empty, Space, Tag, Typography } from 'antd'
import { CloudUploadOutlined, ReloadOutlined } from '@ant-design/icons'
import { HelpTip } from '@/components/HelpTip'
import { useI18n } from '@/i18n'

/**
 * Backups (`/data/backups`) — deliberately an honest empty state.
 *
 * Account-level backup upload is a later phase: backups currently live in each
 * device's local vault, so the server has no registered backup set to list. The page
 * must not fabricate rows; it explains what will appear here once the feature ships.
 * The refresh button only re-renders (there is no endpoint to call yet), and is
 * labelled as such by the copy.
 */
export default function DataBackupsPage() {
  const { t } = useI18n()

  return (
    <div className="page-fill">
      <Card className="list-card">
        <div className="toolbar">
          <Tag style={{ marginInlineEnd: 0 }}>{t('Not enabled yet')}</Tag>
          <HelpTip
            title={t(
              'Account-level backups are a later phase. Until then each device keeps its own local vault; the platform has no backup catalogue to query, so this page stays empty on purpose.',
            )}
          />
          <div className="toolbar-right">
            <Button icon={<ReloadOutlined />} disabled>
              {t('Refresh')}
            </Button>
          </div>
        </div>

        <div className="card-scroll">
          <div className="card-empty">
            <Empty
              image={Empty.PRESENTED_IMAGE_SIMPLE}
              description={
                <Space direction="vertical" size={8} style={{ maxWidth: 620 }}>
                  <Typography.Text strong style={{ fontSize: 14 }}>
                    {t('Account-level backup directory is not enabled yet')}
                  </Typography.Text>
                  <Typography.Text type="secondary" style={{ fontSize: 12, lineHeight: 1.7 }}>
                    {t(
                      "Backups currently live in each device's local vault; this page will list the registered backup set and its footprint once the feature ships. No backup rows are shown because the server does not report any yet.",
                    )}
                  </Typography.Text>
                  <Space size={8} style={{ marginTop: 4 }}>
                    <CloudUploadOutlined className="muted" />
                    <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                      {t('Planned: backup catalogue, ciphertext size and last upload time')}
                    </Typography.Text>
                  </Space>
                </Space>
              }
            />
          </div>
        </div>
      </Card>
    </div>
  )
}
