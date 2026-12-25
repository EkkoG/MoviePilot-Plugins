# MoviePilot-Plugins

本仓库为 [MoviePilot](https://github.com/jxxghp/MoviePilot) 第三方插件集合，同时提供 v2 与 v3 插件目录结构。

**仓库地址：** [https://github.com/EkkoG/MoviePilot-Plugins](https://github.com/EkkoG/MoviePilot-Plugins)

## 插件列表

| 插件 ID | 说明 |
|---------|------|
| [SmartDiscover v3](plugins.v3/smartdiscover/README.md) | 智能淘片：读取媒体库多人观影记录与豆瓣想看信号，结合全量历史去重自动发现并订阅库外高分好片（内置 Emby 适配器，预留其他媒体服务器扩展接口） |
| [SeedEvictor v3](plugins.v3/seedevictor/README.md) | 保种空间清理：剩余空间不足时自动清理 qBittorrent / Transmission 里已整理、长期无上传的老种子，自动识别跨下载器辅种防误删 |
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
    README.md                  # 本插件说明
    __init__.py                # 插件入口
plugins.v3/
  smartdiscover/
    README.md
    __init__.py
    discovery.py
    providers/
      __init__.py
      base.py
      emby.py
  subscribequalitylock/
    README.md
    __init__.py
  ttldebug/
    __init__.py
```

## 许可证

本仓库代码以 [MIT License](LICENSE) 授权。MoviePilot 主程序、站点资源与媒体内容仍适用其各自许可与法律法规；使用本仓库插件时请遵守所在站点与版权规定。
