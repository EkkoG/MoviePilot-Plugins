# 智能淘片（SmartDiscover）

MoviePilot v3 插件。面向不登录 MoviePilot、平时只在媒体播放器看片或在豆瓣点「想看」的家庭影音库，自动发现库外高分好片并加入订阅。

## 核心能力

- **直接复用 MoviePilot 主程序能力**：自动读取主程序已配置的媒体服务器、AI 大模型（`LLMHelper`）、TMDB / 豆瓣链、订阅规则与通知渠道，插件内无需重复填写任何密钥。
- **双源近因兴趣画像**：融合媒体库多用户已看/收藏/弃剧记录与 MoviePilot 中真人用户的「豆瓣想看」订阅记录（自动排除榜单机器人账号），并对近期看过或刚点想看的片子做近因加权与人数对数饱和，避免老热门片长期垄断种子位。
- **八路发现维度**：
  1. **追更已看剧集下一季**：核验本地最高已入库季号，下一季开播后自动补齐。
  2. **补全已看电影系列作品**：对真正看过的电影检查所属 TMDB 系列，优先补齐后续续作。
  3. **院线热映补全前作**：扫描豆瓣正在热映的院线新片，若所属系列在库里连高分前作都没有，提前淘回来预热。
  4. **常看影人代表作补完**：零额外开销从种子片详情提取常看导演与主演，自动补全高频主演的库外高分代表作，并把常看导演喂给 AI 深挖。
  5. **猜你喜欢电影**：以多人看过、收藏或豆瓣想看的电影为种子，拉取高分关联电影并按多人重合度排序。
  6. **已完结单季短剧**：只挑选 `Ended`、单季、集数不超过上限（默认 16 集）的短剧，避免入坑长篇连载。
  7. **豆瓣口碑榜 & TMDB 热门**：补充豆瓣热门、Top250、华语/全球口碑剧集榜，兼顾中文与海外口味。
  8. **AI 全流程深度淘片（开启 AI 时生效）**：
     - **阶段一（口味画像与负反馈归纳）**：结合真实播放记录（自动区分手动标记已看）、收藏、豆瓣想看、弃剧与管理员删订负反馈，提炼 3~4 个细分口味圈层、避雷特征与常看导演缺口（按指纹缓存 24 小时）。
     - **阶段二（两轮避撞库跨圈层深挖）**：优先瞄准近期被冷落的口味圈层提名 16 部库外佳作，经 TMDB 实名核验与全库去重后若存活不足 4 部，自动把撞库/未达标清单反馈给 AI 发起第二轮冷门补挖。
     - **阶段三（65 部宽漏斗语义排雷与跨天轮换终选）**：将 8 路召回按频道保底汇总至最多 65 部宽漏斗交给 AI 排雷（过滤总集篇、缺前作续集、踩雷风格），并结合近 14 天已淘片单做跨圈层轮换终选与推荐语撰写。
- **周末/季节节奏、冷门遗珠与强多样性**：周四至周六提前偏重 3~10 集已完结短剧以便周末开刷，工作日更偏重单部电影；对「高分但评价人数在 150~2500 之间」的小众遗珠给予加分；候选池单种子最多占 2 席、最终输出严格限制同一种子只出 1 部并避免连续撞题材，杜绝单一爆款刷屏。
- **全量去重与失败即止（Fail-Closed）**：同时比对媒体库全量库存、MoviePilot 当前订阅、订阅历史、下载历史、插件台账与长期忽略名单；任意库存或查重分页失败立即中止，绝不盲目下单。
- **防僵尸订阅、做种数门槛与负反馈**：支持配置最低做种数门槛（默认 5，0 为不限），订阅前强制核查站点最高做种数并自动跳过低做种或死种顺位补齐；超过设定天数（默认 7 天）仍无下载进展的淘片订阅自动撤订并忽略；被管理员手动删除的淘片订阅自动记入长期忽略名单，不再反复重订。
- **入库自动打标联动推荐**：监听 MoviePilot `TransferComplete` 整理入库事件（加 15 分钟轻量补偿轮询），淘片入库后自动在 Emby 打上携带具体推荐依据的推广标签（格式 `智能淘片：<依据>`，14 天后自动摘除）。配合 `Emby.DailyPicks`（`v6.0.3+`），自动淘回来的新片会豁免 0~7 天新片避让，并将具体依据直接传给每日精选与 AI 导语，形成「淘片 -> 下载 -> 入库 -> 推荐曝光」闭环。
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
