# Wayback Twitter Scraper

从 [Wayback Machine](https://web.archive.org/)（互联网档案馆）打捞任意 Twitter/X 用户的历史存档，还原推文正文、媒体、主页演变，并生成一份自包含的单文件 HTML 报告。

适用场景：账号已注销 / 被封 / 已清空推文，但存档里还留着痕迹；或者只是想给一个账号做一份可离线浏览的时间线快照。

- 单文件脚本，无需安装，零必需依赖（Python 3 标准库即可跑）
- 报告是一个 HTML 文件，双击即开，可直接分享归档
- 支持断点续跑，中断后重跑接着抓
- 内置 CORS 代理回退，在 `web.archive.org` 被墙的网络下也能工作

## 快速开始

```bash
# 可选，但强烈建议：装了 requests 才有连接复用，速度差距明显
pip install requests

python3 wayback_twitter_scraper.py <username>
```

例子：

```bash
python3 wayback_twitter_scraper.py elonmusk
python3 wayback_twitter_scraper.py jack -w 32 -o ./reports
python3 wayback_twitter_scraper.py someuser --proxy https://proxy.cors.sh --no-direct
```

用户名不含 `@`。跑完会打印报告路径。

## 命令行参数

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `username` | 必填 | Twitter/X 用户名，不含 `@` |
| `-o, --output` | `.` | 输出目录，脚本会在其下建 `wayback-<username>/` |
| `-w, --workers` | `12` | 并行抓取数。网络好可以调到 24～32 |
| `--proxy URL` | 内置列表 | 自定义 CORS 代理，可多次指定，按给出顺序作为优先级 |
| `--no-direct` | 关 | 不直连 `web.archive.org`，只走代理。适合被墙的网络 |
| `--no-resume` | 关 | 忽略缓存，全部重新抓 |
| `--cdx-limit N` | `200000` | CDX 查询返回条数上限 |

也识别标准的 `http_proxy` / `https_proxy` 环境变量，会传给底层的 requests / curl。

## 输出产物

```
wayback-<username>/
├── wayback-<username>.html   # 最终报告，自包含单文件
├── _cache_cdx.json           # CDX 查询结果缓存
├── _cache_tweets.json        # 已抓到的推文内容缓存
└── _cache_profiles.json      # 主页快照缓存
```

三个 `_cache_*.json` 是断点续跑用的。重跑同一用户名时默认复用，只抓缺的部分；想从零开始加 `--no-resume`，或直接删掉这几个文件。

报告内容：

- **概览**：推文总数、媒体数、时间跨度、按年份分布的柱状图
- **主页演变**：每年一个代表性主页快照，含头像、简介、粉丝/关注/推文数
- **推文时间线**：按年分组，正文 + 媒体 + 互动数据 + 原始存档链接
- **CDX 明细表**：全部存档记录（时间戳、URL、状态码、MIME）
- **误命中列表**：通配符查询捎带出来的其它账号
- **方法论**：本次运行的参数与统计，便于复核

CSS 全部内联，只有图表库（ECharts）走 CDN。断网打开报告也能读全部文字内容，只是图表不渲染。

## 工作原理

六个步骤，控制台会实时打印进度：

1. **查询 CDX API** — 同时查 `twitter.com/<user>*` 和 `x.com/<user>*` 两个域名模式，合并去重后按时间排序
2. **分析快照类型** — 把记录分成本人推文、本人主页、以及通配符误命中的其它账号
3. **并行抓取推文** — 每条推文按「JSON 快照 → HTTP 200 → 其它状态码」的可靠性排序，拿到正文即停
4. **补抓空文本** — 首个快照常是重定向页，对空结果换后面的快照再试
5. **抓取主页快照** — 每年取一个代表性快照，并行下载
6. **生成 HTML 报告**

解析三类快照格式：

- **HTML 页面** — 从 `<title>` 的 `on Twitter: "…"` 和 `og:description` 里取正文，取更长的那个；`og:image` 收集媒体
- **API v2 JSON** — `data` / `includes` / `public_metrics`（赞、转、回复、引用）、`referenced_tweets`、语言、发布时间
- **API v1.1 JSON** — `text` / `extended_entities.media` / 回复关系 / `retweet_count` / `favorite_count`

推文发布时间不依赖存档时间，而是直接从 Twitter 雪花 ID 解出来的，精确到毫秒。

### 网络层

三级 HTTP 回退，缺什么就降级用什么：`requests`（有连接池）→ `curl` 子进程 → 标准库 `urllib`。

入口（直连 + 各个 CORS 代理）在启动时用一次真实 CDX 查询并行测延迟，按快慢排序；抓取过程中失败会降权重排，连续失败的入口自动靠后。只有一整轮全部入口都失败才指数退避，避免单个代理抽风拖慢整批。

Wayback 返回的限流页、Cloudflare 拦截页、`error code: 5xx` 之类的垃圾响应会被识别为失败并换入口重试，不会当成正文写进报告。

## 代码结构

单文件，四层：

| 层 | 内容 |
| --- | --- |
| HTTP 层 | `Endpoint` / `Fetcher` — 入口探测、评分排序、三级回退请求 |
| 解析层 | `extract_html_content` / `extract_json_v2` / `extract_json_v1` / `extract_profile` |
| 流程层 | `WaybackTwitterScraper` — 六个步骤、缓存、并发调度 |
| 渲染层 | `render_*()` — 各个报告区块，`render_report` 组装 |

## 局限

- **只能拿到存档里有的东西。** 冷门账号可能一条快照都没有；热门账号也常有大段时间空白。报告里的「存档未捕获文本内容」意味着快照存在但正文没被抓下来，不是脚本出错。
- 早期存档多为 HTML 页面，只能拿到截断的正文（`og:description` 有长度限制）；互动数据往往缺失。JSON 快照最完整但数量少。
- CDX 查询用的是通配符，会捎带出前缀相同的其它账号（如查 `jack` 命中 `jackson`）。脚本已把它们单独归到「误命中」区，不混进时间线。
- 转推、引用推的还原度取决于快照格式，HTML 快照下可能只剩一行摘要。
- Wayback Machine 有速率限制。并发开太大反而更慢，`-w 12` 到 `-w 32` 是合理区间。
- 内置的公共 CORS 代理是第三方服务，可用性不受本项目控制。挂了就换 `--proxy` 自己指定。

## 合规提示

本工具只读取 Internet Archive 已公开归档的内容，不接触 Twitter/X 的私有接口，也不需要登录凭证。使用时请遵守 Internet Archive 的服务条款和当地法律，尊重被抓取账号的隐私。抓下来的内容如涉及个人信息，是否二次传播由你自行判断和承担。

## 许可证

[MIT](LICENSE) © AFCaternos

