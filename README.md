# MoviePilot-Plugins

本仓库为 [MoviePilot](https://github.com/jxxghp/MoviePilot) 第三方插件集合，同时提供 v2 与 v3 插件目录结构。

**仓库地址：** [https://github.com/EkkoG/MoviePilot-Plugins](https://github.com/EkkoG/MoviePilot-Plugins)

## 插件列表

| 插件 ID | 说明 |
|---------|------|
| [LibraryGuard v3](plugins.v3/libraryguard/README.md) | 媒体库守护：订阅智能预配与受阻排查、下载前错配/重剪/降级整季包拦截、整理与覆写保护自愈、目录对齐与重复目录监控、综艺专项护栏、整理失败重试与 `.strm` 刷新 |
| [SmartDiscover v3](plugins.v3/smartdiscover/README.md) | 智能淘片：读取媒体库多人观影记录与豆瓣想看信号，结合全量历史去重自动发现并订阅库外高分好片（内置 Emby 适配器，预留其他媒体服务器扩展接口） |
| [AnnualReport v3](plugins.v3/annualreport/README.md) | 年度观影报告：打通 MoviePilot 点片/订阅/站点成长数据与 Emby 多人观影记录，生成全局与成员独立 HTML 年度观影报告，支持成员自助查阅与定向推送 |
| [MatureTagGuard v3](plugins.v3/maturetagguard/README.md) | 限制级标签守护：监听新片入库并每日巡检，结合 TMDB 分级、关键词与大模型自动维护 Emby 限制级标签，仅锁 Tags 单字段并支持白名单防重标 |
| [SeedEvictor v3](plugins.v3/seedevictor/README.md) | 保种空间清理：剩余空间不足时自动清理 qBittorrent / Transmission 里已整理、长期无上传的老种子，自动识别跨下载器辅种、多盘隔离与本地硬链接防误删 |
| [SubscribeQualityLock v3](plugins.v3/subscribequalitylock/README.md) | 电视剧订阅画质锁：使用 v3 规范媒体身份与事务接口写入 4K/HDR/DV 订阅规则 |
| [SubscribeQualityLock v2](plugins.v2/subscribequalitylock/README.md) | 电视剧订阅画质锁：4K 分辨率 + HDR/DV 特效写入订阅规则 |
| TtlDebug v3 | TTL 调试：打印 v3 内存缓存 region 的默认 TTL 与单键剩余时间 |

插件说明见上表及对应目录内已有的 `README.md`。

## 仓库结构

```
LICENSE
package.v2.json              # v2 插件市场清单（插件 ID → 版本、说明等）
package.v3.json              # v3 插件市场清单
plugins.v2/
  subscribequalitylock/
    README.md
    __init__.py
plugins.v3/
  annualreport/
  libraryguard/
  maturetagguard/
  seedevictor/
  smartdiscover/
  subscribequalitylock/
  ttldebug/
```

## 许可证

本仓库代码以 [MIT License](LICENSE) 授权。MoviePilot 主程序、站点资源与媒体内容仍适用其各自许可与法律法规；使用本仓库插件时请遵守所在站点与版权规定。
