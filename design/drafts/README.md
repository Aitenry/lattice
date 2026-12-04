# 数据概览 · 设计稿（第一轮）

`web/src/pages/DataOverviewPage.tsx`（`/data`）的改版设计稿，**只改视觉与信息层级，不新增接口**。
所有数字都来自现有的 `GET /v1/admin/data/overview`：`totals` + `datasets` + `accounts`。

- 画布 1600 × 900，2× 导出（3200 × 1800）
- 中文界面（与 `locales.zh.ts` 对齐；英文同结构）
- `00-current-before.png` 是按当前代码样式复刻的对照图，不是登录生产环境后的截图

## 图片

| 文件 | 说明 |
| --- | --- |
| `00-current-before.png` | 现状复刻：7 个等权指标格 + 大卡片 + 底部大片空白 |
| `01-direction-a.png` | 方案 A「Quiet Ledger」（推荐）：语义分组指标带 + 数据集表 + 账户用量列表；石墨黑侧栏 |
| `02-direction-b.png` | 方案 B「Signal Board」：存储主数字 + 运行指标榜 + 数据集排行条 |
| `03-direction-a-dark.png` | 方案 A 的深色主题 |
| `04-sidebar-light.png` | 方案 A · 浅色侧边栏备选 |

侧边栏按这一轮反馈调整：整块删掉底部的版本号/“已登录”信息，版本号移到左上品牌区，做成 `Lattice v0.1.1` 的小 chip；侧栏默认由深蓝改为石墨黑（`#14181F`），并给出一版浅色备选。

源文件：`a.html`、`b.html`、`before.html`、`base.css`。用 Chrome headless 1600×900 @2x 截图可复现。

## 现状为什么显得不专业

1. **7 个指标完全等权。** 38.46 GB、4,624,913、842 都是 22px，眼睛没有落点；主指标（密文体积）和辅助指标（备份清单数）长得一样。
2. **21 个文字块挤在约 100px 高的一条里。** 7 个标签 + 7 个图标 + 7 段 12px 解释；中文解释两行、三行不等，格子高度被撑得不齐。
3. **解释写在格子里。** “已登记并持有同步游标的设备”这类句子重复、字号又小，读起来像说明书，不像仪表盘。解释应该只在需要时出现（tooltip / 帮助）。
4. **1px 分割线的灰格子像表格，但不是表格。** 它既没有表格的列对齐，也没有卡片的呼吸感。
5. **页面没有标题层级。** 一进页面先看到一句免责声明，然后直接是数字；没有 H1、没有“更新时间 + 刷新”的行动区。
6. **两块面板粘在一起。** 左表右表共用一条表头色带，视觉上像一张 10 列的大表；下面还空着 200 多像素。
7. **数字与构成脱节。** 38.46 GB 是七个数字之一，但没有任何东西告诉人“这 38 GB 主要是什么”。

## 参考的设计风格

- **Stripe / Linear / Vercel 这一脉的 SaaS 控制台**：中性色占 90%，品牌色只给操作、选中和链接；13–14px 正文、tabular-nums、1px 边框、紧而向下的阴影；一张页面只有一个主数字层级。
  [SaaS Design System (Stripe / Linear / Vercel lineage)](https://github.com/cloudflare/vibesdk/blob/32c9e429cd2712ea5959a89f65ae434162b89229/worker/agents/think/skills/frontend-design-saas/SKILL.md)
- **Ant Design 数据可视化页规范**：最重要的指标放页面顶部/左上；先概览、再过滤、再详情；指标之间要有优先级，而不是平铺。
  [Ant Design · 数据可视化页](https://ant.design/docs/spec/visualization-page-cn)
- **Cloudflare Analytics**：按“流量 / 安全 / 性能 / DNS”分组给指标，先给区域级 summary，再下钻；合计数字旁边一定有构成。
  [Cloudflare · Account analytics](https://developers.cloudflare.com/analytics/account-and-zone-analytics/account-analytics/)
- **Ant Design Pro 的 StatisticCard**：指标卡可以带趋势、图表、额外指标，但一张卡只讲一件事；不要把所有数字塞进同一张卡。
  [ProComponents · StatisticCard](https://procomponents.ant.design/components/statistic-card)
- **Dribbble 上的浅色数据平台稿**：白底、细边框、低饱和分类色、表格与图表混排，避免“每格一个彩色图标”的模板感。
  [Modulon Labs · Telemetry Platform](https://dribbble.com/shots/27935213-Modulon-Labs-Telemetry-Platform-SaaS-Landing-Page-Design)

## 方案 A · Quiet Ledger（推荐）

把 7 个指标按人的问题重新分成 3 组，而不是按接口字段平铺：

```
存储：38.46 GB（主数字） + 4,624,913 条记录 / 1,284 个账户 + 构成条
同步：3,916 台设备 / 12,847,203 次变更
备份：842 份清单 / 1.20 GB 清单体积
```

要点：

- **一个主角。** 密文体积 42px，其余 24–27px；数字用 tabular-nums，单位降一级。
- **构成条。** 用 `datasets[].bytes / totals.bytes` 画 100% 堆叠条，六段颜色只出现在条和图例里；这样 38.46 GB 立刻有了解释，且不需要新接口。
- **解释降为一行。** 每个数字下面最多一行 10.5px 的短说明；完整定义放 `?` tooltip。
- **数据集表 + 合计行。** 列：数据集 / 占比 / 记录数 / 密文体积 / 账户；占比列带 64px 细条。合计行把分项和总数对上。
- **账户占用用“用量列表”而不是第二张表。** 头像 + 名称 + 数据集/备份 + 相对体积条 + 最近活动；和左边的表形成节奏差，避免两张大表并排。
- **页面头。** H1 + 一句零知识口径 + 更新时间 + 刷新；免责声明从“第一屏正文”变成副标题。
- **颜色。** 中性 slate 打底；6 个分类色只用于数据可视化；蓝色只给主操作、链接、选中导航。
- **深色主题同构。** 背景 `#0B1220`、卡片 `#111A2C`、分类色提亮一档，不反转、不用纯黑。

## 方案 B · Signal Board

- 左上“密文存储总量”做主视觉，右侧 6 行“运行指标”榜单补齐其余 6 个总数；
- 数据集改成排行条（名称 + 相对条 + 体积 + 占比），比表格更强调“谁占得多”；
- 更适合大屏/汇报；信息密度略低于 A，备份两项在榜单末尾，重要度不如 A 的独立“备份”组。

## 侧边栏（本轮反馈）

- **底部整块移除。** 原来的 `v0.1.1 · Admin` + `已登录：admin` 不再放在侧栏底部，底部留空。
- **版本号上移。** `Lattice` 右侧加一个 9px 的 `v0.1.1` chip，和 wordmark 同一行；不占导航空间，也不再和登录信息混在一起。
- **默认石墨黑。** 原本是带蓝调的 `#0E1626`，现在改为中性石墨 `#14181F`，选中态用低饱和蓝 + 2px 左侧条；深色主题同步改成 `#0E1116`。
- **浅色备选。** 白底侧栏、`#E4E8EF` 细边框、淡蓝选中底；更像 Stripe/Vercel 的浅色控制台。两种都在 `a.html` 里，用 `?side=light` 切换。

## 建议

**选 A 落地。** 理由：

1. 它保留了现有控制台的 13px 密度和表格语言，改动集中在 `DataOverviewPage` 一个页面；
2. 7 个总数一个不少，备份不会被挤到角落；
3. 1440 / 1600 两个宽度都成立（A 在 1440 下图例换成两行，高度自适应）；
4. B 的排行条可以作为“数据集”页的列表样式，后续再用。

## 落地映射（不改接口）

- `DataOverviewPage.tsx`
  - 用 `.metric-band`（3 组）替换 `.metric-strip`（7 格）；
  - 主数字取 `totals.bytes`，构成条取 `datasets` 的 `bytes` 占比；
  - 数据集表加“占比”列：`bytes / totals.bytes`；
  - 账户列表的条：`account.bytes / max(accounts[].bytes)`；
  - 页面头新增 H1 / 副标题 / 更新时间 / 刷新，卡片内不再重复免责声明。
- `styles.css`：新增 band / group / stackbar / legend / usage-list 五块样式；旧的 `.metric-strip` 可保留给别的页面，或一并删掉。
- `theme.ts`：分类色加进 `CSS_VAR`（light/dark 各一套），不要在页面里写 hex。
- `locales.zh.ts`：新增短标签与 tooltip 文案；数字格式沿用 `fmtBytes` / `toLocaleString`。
- 不新增接口，不做假 sparkline / 假趋势；当前 API 没有时间序列，设计里也不画时间序列。

## 待确认

- 侧栏要石墨黑还是浅色？如果有品牌色值，直接给 hex，我按品牌色重做选中态。
- “底部的内容”我按侧栏底部的版本号/登录信息理解并移除了；如果指的是页面下方“数据集 / 账户”两块，请说一声，我再出无榜单版。
- 数据集名称用 `notes` / `files` 这类原始 id，还是再加一层中文别名？（稿里是 id + 中文副标签）
- 账户榜要 5 行还是 6 行？现接口返回的 top 数量以实际为准。
- 深色主题是否本轮一起做？（稿里已给出）
