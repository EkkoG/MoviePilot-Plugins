# 智能淘片（SmartDiscover）

MoviePilot v3 插件。面向不登录 MoviePilot、平时只在媒体播放器看片或在豆瓣点「想看」的家庭影音库，自动发现库外高分好片并加入订阅。

## 核心能力

- **直接复用 MoviePilot 主程序能力**：自动读取主程序已配置的媒体服务器、AI 大模型（`LLMHelper`）、TMDB / 豆瓣链、订阅规则与通知渠道，插件内无需重复填写任何密钥。
- **双源兴趣画像**：同时融合媒体库多用户已看/收藏/弃剧记录与 MoviePilot 中真人用户的「豆瓣想看」订阅记录（自动排除榜单机器人账号）。
- **五个发现频道**：
  1. **追更已看剧集下一季**：核验本地最高已入库季号，下一季开播后自动补齐。
  2. **补全已看电影系列作品**：对真正看过的电影检查所属 TMDB 系列，优先补齐后续续作。
  3. **猜你喜欢电影**：以多人看过、收藏或豆瓣想看的电影为种子，拉取高分关联电影并按多人重合度排序。
  4. **已完结单季短剧**：只挑选 `Ended`、单季、集数不超过上限（默认 16 集）的短剧，避免入坑长篇连载。
  5. **豆瓣口碑榜 & TMDB 热门**：补充豆瓣热门、Top250、华语/全球口碑剧集榜，兼顾中文与海外口味。
- **全量去重与失败即止（Fail-Closed）**：同时比对媒体库全量库存、MoviePilot 当前订阅、订阅历史、下载历史、插件台账与长期忽略名单；任意库存或查重分页失败立即中止，绝不盲目下单。
- **防僵尸订阅与负反馈**：超过设定天数（默认 7 天）仍无下载进展的淘片订阅自动撤订并忽略；被管理员手动删除的淘片订阅自动记入长期忽略名单，不再反复重订。
- **入库自动打标联动推荐**：监听 MoviePilot `TransferComplete` 整理入库事件（加 15 分钟轻量补偿轮询），淘片入库后自动在 Emby 打上推广标签（默认 `智能淘片`，14 天后自动摘除）。配合 `Emby.DailyPicks`（`v6.0.2+`）的「外部淘片优先标签」规则，自动淘回来的新片会豁免 0–7 天新片避让并直接推上「今日推荐」和口味匹配的「为你推荐」，形成「淘片 → 下载 → 入库 → 推荐曝光」闭环。
- **试跑与远程命令**：详情页提供「试跑预览（不下单）」按钮，也支持在聊天工具发送 `/taopian` 预览或 `/taopian_run` 立即执行一次；新增订阅通知附带海报封面图。

## 适配其他媒体服务器

本插件核心逻辑与具体媒体服务器解耦，目前内置 **Emby** 适配器（`providers/emby.py`）。如需适配 Jellyfin、Plex、飞牛影视等其他媒体服务器，只需三步：

1. 在 `plugins.v3/smartdiscover/providers/` 下新建适配器文件（例如 `jellyfin.py`），继承 `MediaLibraryProvider`：

```python
from .base import MediaLibraryProvider, ProviderScanError, ProviderScanOptions
from ..discovery import MediaLibrarySnapshot, build_library_snapshot


class JellyfinProvider(MediaLibraryProvider):
    server_type = "jellyfin"  # 与 MoviePilot 媒体服务器配置中的 type 一致
    display_name = "Jellyfin"

    def scan(self, *, server_name: str, service_info, options: ProviderScanOptions) -> MediaLibrarySnapshot:
        # 1. 从 service_info 读取 host / apikey
        # 2. 拉取全量 Movie / Series / Season 与多用户观影记录（任一核心请求失败抛出 ProviderScanError）
        # 3. 交给 build_library_snapshot(...) 返回标准化 MediaLibrarySnapshot
        ...
```

2. 在 `plugins.v3/smartdiscover/providers/__init__.py` 中注册：

```python
from .jellyfin import JellyfinProvider

register_provider("jellyfin")(JellyfinProvider)
```

3. 插件配置页的「读取哪台媒体服务器」下拉框会自动识别新适配的服务器类型，无需改动核心淘片、去重或订阅代码。
