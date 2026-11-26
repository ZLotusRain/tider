# Changelog

All notable changes to Tider are documented in this file.

版本维护周期使用 `Maintenance:` 标注；每个版本的维护期从该版本发布开始，到下一个版本发布为止。


## [3.4.2] - 2026-09-06

Maintenance: 2026/09/06 - now

### Changed

- 完善 PyPI 打包配置，限定 Tider 包范围，包含运行时模板与 emoji 数据，并排除源码包中的 tests、docs 等无关内容。
- 更新 README，补充安装、可选依赖、单文件爬虫示例、项目模板和开发入口。
- 将 README 转为 Markdown，规范 GPL-3.0-or-later 授权声明，补充独立商业授权联系渠道及已识别第三方代码、数据的许可文本。
- 对照上游源码核实第三方来源，将必要版权与许可统一收录至 LICENSE，补齐 HTTPX 声明，并将商业授权说明并入 README。
- Scheduler 待调度请求达到并发数两倍时暂停读取 start_requests，待队列回落后继续，避免同域并发受限时入口持续积压。
- ItemProcessor 新增 `ITEM_PROCESSOR_MAX_WAIT`，从批次首条数据开始计算等待期限，并按约 2ms 时间片处理积压。Engine 背压同时考虑待完成的 item。
- 新增同步 `item_batch_failed` 信号，交由接收方负责失败批次的持久化恢复。
- 重构请求、代理租约、prepared attempt、连接池和 HTTP/2 资源生命周期，明确 stream 响应的消费所有权和幂等清理路径。
- 改进 AMQP/Redis 恢复、ack、重连和调度边界处理。
- `ImpersonateDownloader` 新增 `IMPERSONATE_STREAM_QUEUE_MAXSIZE`，默认每个响应缓冲 16 个 chunk；并统一 gevent 与线程执行 Curl 的适配路径。

### Fixed

- 修复启动参数选定的 broker transport 未传至连接层的问题；连接直接使用 Crawler 运行值，并同步 settings，避免 schema 配置覆盖实际选择。
- 修复 `tider --version` 固定输出开发提示的问题，改为输出当前安装版本。
- 修复嵌套 Promise 的输入生成器尚未耗尽时提前收敛、确认消息并丢失剩余任务的问题。
- 修复 ItemProcessor 将处理中的 `IndexError` 误判为空队列、异常导致消费退出、执行期间误判空闲及关闭时丢弃尾批的问题，并释放空闲消费者对已完成 item 的局部引用。
- 修复停机后返回的响应及重调度请求在未过载或立即下载模式下仍进入已停止 Parser/Scheduler 的问题，复用既有关闭出口释放资源。
- 修复 stream transport、代理 manager 状态、scheduler 空槽和响应消费后的 `_content`/异常链引用滞留。
- 修复 downloader、middleware replacement、redirect、retry 和 shutdown 路径中的 request/response 资源释放问题。
- 修复 middleware replacement 和 Promise 代理异常路径中的临时租约释放，避免失效代理阻塞后续替换请求。


### Compatibility

- 最低 Python 版本提高至 3.11，安装元数据、运行时检查和打包验证环境同步更新。
- 入口背压直接使用 `len(scheduler)`；自定义 Scheduler 须实现 `__len__`。该阈值只限制入口读取，不是整个采集链路的硬内存上限。
- 自定义 `ITEM_PROCESSOR` 须实现 `needs_backout()`，供 Engine 判断 item 处理积压。


## [3.4.1] - 2026-06-19

Maintenance: 2026/06/19 - now

### Changed

- `ImpersonateDownloader` 改为直接使用 `curl_cffi` Curl 句柄，并在 greenlet 场景下通过线程池执行，以降低阻塞和资源残留风险。

### Fixed

- 修复 crawler、parser、pidbox 和 `tider multi` 在关闭、重启和退出码处理中的若干竞态与卡住问题。
- 修复 AMQP/Redis ack、restore、reconnect 和 idle 处理在异常场景下可能导致的恢复失败或连接阻塞。
- 修复 `BrowserDownloader` 透传 `Host` 请求头和响应 cookies 丢失的问题。
- 修复 `Request.replace()` 在显式覆盖代理参数时仍继承原代理的问题。


## [3.4.0] - 2026-06-07

Maintenance: 2026/06/07 - 2026/06/19

### Added

- 新增 `OTLPHandler`，支持通过 OTLP/gRPC 上报日志，并允许在日志初始化时配置 `otlp_config`。
- 新增 SOCKS 代理支持，并在连接池中支持带过期时间的连接管理。
- `Explorer` 新增基于域名的并发限制，支持通过 `CONCURRENT_REQUESTS_PER_DOMAIN` 控制单域名并发。
- `Request` 新增 `blank()` 和 `about_blank()` 便捷构造方法，用于无网络请求的解析链路调度。
- 支持 `about:blank` 和 `data:` URL 的请求准备与响应构造。

### Changed

- `Pidbox` 控制消费者改为独立后台线程运行，降低线程池/协程池场景下远程控制被业务请求阻塞的概率。
- `tider multi` 的节点启动、停止和重启流程进一步收敛，避免 pid 扫描时误重启多节点。
- `Parser` 根据 callback/errback 函数签名筛选 `cb_kwargs`，提升回调兼容性。
- `Response.redirect_target` 按 RFC 规则改进重定向地址处理，增强对相对地址、fragment 和异常 Location 的兼容。
- `BrowserDownloader`、`HTTPDownloader`、`ImpersonateDownloader` 的请求处理和资源清理逻辑进一步稳固。
- `AliOSSFilesStore` 支持 STS 凭证，提升临时身份认证场景下的可用性。
- `MANIFEST.in` 与 `pyproject.toml` 开始承担发布元数据，源码包不再依赖已跟踪的 `setup.py`。

### Fixed

- 修复线程并发池 `apply_target` 中 callback kwargs 传递不完整的问题。
- 修复控制连接缺失时 pidbox 初始化/重连异常导致的启动失败。
- 修复 `tider multi restart` 在 pid 扫描期间可能重复处理多节点的问题。
- 修复 MongoDB `replace` 写入失败时错误列表和失败记录过大的问题。
- 修复使用 blank request 时错误状态码处理、立即下载和过载控制的若干边界问题。
- 修复日志文件路径为空字符串时仍尝试创建目录的问题。
- 修复 `Pidfile` 目录创建时机，避免不必要的目录副作用。

### Compatibility

- 默认 `CONCURRENCY` 从 `1` 调整为 `16`。如果现有任务依赖低并发启动，请在项目配置中显式设置 `CONCURRENCY = 1` 或使用更合适的并发值。
- 新增 `pyproject.toml` 后，推荐通过 PEP 517/518 构建和安装；`setup.py` 暂不作为发布入口添加。


## [3.3.0] - 2026-03-05

Maintenance: 2026/03/05 - 2026/06/07

### Added

- `BrowserDownloader` 新增 `browser_executable_path` 参数，并增强 Playwright 的截图、快照、页面复用、快速页面操作和异步处理能力。
- 新增 `DocumentExtractor`，支持 Excel、Word、PDF 等文档解析流程，并补充缺失依赖提示。
- `Explorer` 引入 `MiddlewareManager`，支持请求/响应中间件处理和中间件输出校验。
- 后端存储增加更完整的生命周期能力：记录 `spider` 状态、`project`、`spider_id`、快照、错误和失败信息。
- `Request.to_dict()` 新增请求体 base64 编码能力，并优化 `_prepared`、meta、错误/失败快照的序列化和合并逻辑。
- `inspect`、`control` 命令新增 `--pattern` 和 `--matcher`，用于更灵活地筛选节点名称。
- `crawl`/爬虫初始化流程新增 `--spider-config`，并支持 `single_instance` 模式。
- 新增 AI agents 初始模块和 prompts 模块，为后续智能化能力预留入口。
- 新增中间件模板和示例，项目模板补齐 middlewares 目录。

### Changed

- 后端相关术语从 crawler 逐步统一到 spider，并改进 Redis/MongoDB 后端连接处理和 spider meta 管理。
- `Tider` 新增 `Connection`/`MockConnection` 相关处理，减少 `drain_events` 在控制连接缺失或 C 层等待时卡住的概率。
- 重构导入工具到 `tider.utils.imports`，统一 `symbol_by_name`、`try_import`、`walk_modules` 等导入相关逻辑。
- `ProbeSpider`、`LinkExtractor`、`ArticleExtractor`、文件链接识别和标签处理逻辑进一步统一，支持更多文件标签和网络后缀。
- `PlaywrightDownloader` 增强浏览器自动化隐藏能力，并移除已废弃的 `DrissionPageDownloader` 引用。
- 重定向过程中不再无意义地提前解码响应内容，提升与 urllib3 行为的一致性。
- `ExcelPipeline`、`TitleRow` 与 Item 结构的适配更稳固。
- 许可证年份更新到 2026。

### Fixed

- 修复 `display:none` 检测、hook 生效、文件类型判断、异步内容中 POST 请求缺失等问题。
- 修复 HTTP 状态码大于等于 600 时错误处理不准确的问题。
- 修复 AMQP/控制连接在部分场景下可能卡住的问题。
- 修复根据 schema 生成节点时未正确过滤匹配爬虫的问题。
- 修复多层 promise 中 root/child 链接不正确的问题。
- 修复浏览器自动化检测特征、线程清理、缺失标题和值匹配等边界问题。

### Compatibility

- 已移除 `DrissionPageDownloader`；需要浏览器模拟时请迁移到 Playwright 相关下载器。
- 后端字段、状态和命名更偏向 spider 语义，依赖旧 crawler 命名的外部代码需要检查兼容性。


## [3.2.2] - 2025-12-17

Maintenance: 2025/12/17 - 2026/03/05

### Added

- `ArticleExtractor` 增强正文评分、标题提取、作者/标题 pattern 和父节点评分限制。
- 新增 `InvalidSelectedProxy`，并通过 `EXPLORER_RETRY_UNTIL_VALID_PROXY` 支持选中无效代理时继续重试直到获取可用代理。
- 支持解析 `-b`，并新增更多 request kwargs 和 requests-style API。
- 新增 raw file input、`ExcelPipeline`、start queue 及相关配置。
- `SCHEDULER_DOWNSTREAM_QUEUE_MAXSIZE` 默认值调整为 `-1`，避免下游队列默认上限过低。
- Kafka 场景下支持必要时 rebalance，并增强 Redis `ResponseError` 处理。
- 新增 631 Internal Server Error 的重试 schema。

### Changed

- 改进 `LinkExtractor` 的链接密度计算、tag name 格式化和对象比较逻辑。
- 优化 gevent 兼容性，调整 sleep schema 以避免部分 monkey patch 场景卡住。
- 更新网络兼容层，修复旧 Python 版本 HTTP tunneling 和高压缩响应处理的边界问题。
- `Promise`、调度器、parser 和平台工具做了多处小型稳固性调整。

### Fixed

- 修复 link density、错误文件类型、session cookies 丢失等问题。
- 修复 Redis 恢复消息时的 `ResponseError` 处理问题。
- 修复成功 restore 前提前删除 tag 的问题。
- 修复 gevent patch 后 queue 判空不准确导致的 start queue 问题。
- 修复相同 pid 时误 kill 的行为。

### Compatibility

- 最低 Python 版本要求在该周期内上调；建议使用 Python 3.9+，后续版本推荐迁移到 Python 3.10+。


## [3.2.1] - 2025-09-09

Maintenance: 2025/09/09 - 2025/12/17

### Added

- `Request` 的 meta 中不再支持通过 `new_proxy` 获取独占代理，代理生命周期改由 `Session` 和代理池统一管理。
- 新增 `InvalidProxy`、`ExclusiveProxy` 等代理异常类型；独占代理冲突不消耗重试次数，并能区分不同代理异常场景。
- `Response` 新增 `from_origin_resp`，用于从不同 downloader 的原始响应构造统一的 Tider `Response`；`Response.read()` 新增 `ignore_errors` 参数。
- `BrowserDownloader` 支持静态资源缓存、渲染状态校验、keep-alive page 和浏览器下载流程优化。
- `stats` 新增异常请求和解析失败记录。
- 新增 `ArticleExtractor`、`TableExtractor`，并将 `FileExtractor` 能力逐步合并到 `LinkExtractor`。
- 新增 `GraphSpider`、`ProbeSpider`、`ExtractSpider` 等面向图式流程、探测和抽取的内置 spider。
- 新增 `RedisBackend`、`MongoBackend` 和 backend 基类，支持任务状态、快照和数据持久化相关能力。
- 新增分布式锁、`WatchDogLock`、序列化工具、异步生成器工具、URL/文本处理工具和 JMESPath 支持。
- `WeChatGRobotAlarm` 支持文件上传。
- 新增 `startproject` 命令和项目模板，便于初始化项目结构。
- 新增 control/gPidbox、mailbox 相关配置和 inspect 超时调整。

### Changed

- 代理选择、连接复用、代理失效和代理解绑逻辑统一收敛到 `Session`/代理池。
- `ArticleExtractor` 标题、发布时间、候选节点和正文提取策略持续优化。
- `LinkExtractor` 增强文件链接、source、title、默认忽略段落和去重策略处理。
- `Crawler`/`Explorer`/`Control` 相关并发限制和远程控制逻辑继续增强。
- 文件读取、CSV/XLSX 样式修复、编码推断和内容清洗逻辑进一步完善。
- 文档和 README 更新，新增 release notes 文档。

### Fixed

- 修复 CSV reader、XLSX 样式、响应编码和缺失 query 等问题。
- 修复 HTTP/2 请求中代理请求头类型不正确的问题。
- 修复 `Response` 文件类型解析时 `application/octet-stream` 被 mimetypes 误判的问题。
- 修复 `stop_on_found`、meta refresh、selector patch、upload chunk 和 Kafka 消息覆盖等边界问题。
- 修复遍历 spider class、模块 walk、已存在模块清理等加载相关问题。


## [3.2.0] - 2024-12-12

Maintenance: 2024/12/12 - 2025/09/09

### Added

- 新增`InvalidRequest`异常用于记录`Request`初始化时发生的异常

- 新增`MailSender`及`StatsMailer`用于在爬虫结束后发送状态信息至指定邮箱
- 新增`ExplorerAwarePriorityQueue`，将优先调度限制并发数最小且存在剩余并发额度的请求
- 当`SPIDER_LOADER_WARN_ONLY `设置为True时，同时忽略`SyntaxError`
- 调整默认加载`Spider`的方式，以配置中的`schema`为单位分开存储各`schema`下的`Spider`，不再直接将`schema`和爬虫名拼接
- `Crawler.autodiscover_spiders`将根据是否提供`schema`参数返回爬虫列表或字典
- 新增`Crawler.group`用于将爬虫任务分组，同组的任务为同一种任务
- `Crawler.get_hostname()`同时判断远程和本地是否存在重复任务
- `Crawler.get_hostname()`中使用print输出信息，防止日志模块未配置
- 在`Crawler`关闭时同时释放`pidlock`
- `Engine`中调度请求时，使用`time.sleep`替换`Crawler.maybe_sleep`防止多线程执行过程中线程无法切换
- `Engine`中调度请求时，设置单次调度的最大数量，防止因并发限制等导致长时间调度同一批请求

- `Engine`中调度请求时，新增`polling`状态用于标识正在将请求从调度队列中取出

- 当使用`Cold Shutdown`时同时清除调度队列中的请求
- `Broker`中新增`poller`用于定期调度请求
- 将`AmqpBroker`的默认`prefetch_count`提高到并发量的10倍
- `AmqpBroker`在`socket.timeout`时清除`qos`中的`dirty`对象(已确认消费或已丢弃的消息)
- 将并发池的部分属性修改为实例属性
- `Promise`中新增`NodeState`用于控制节点状态
- `Promise`中的根节点支持调度非`Request`对象
- `Promise`中的`add_child`支持添加非`Request`对象
- `Promise`中新增`spider`参数用于未来和`crawler`直接交互，定量调度
- `Spider`中新增`default_ua`参数用于直接获取全局配置的默认User-Agent
- `Spider`不再支持`process`方法
- `Explorer`中新增对域名或API的并发限制，当前进行的请求中被限制的相关请求达到并发上线后，新的同类型请求将被重新丢进调度队列

- `Explorer`模块新增`clear_idle_conns()`方法用于在请求不饱和的情况下清理不活跃的连接
- `Explorer`模块的`_transport`方法新增参数`transferring`用于记录正在进行的请求，防止请求记录不及时导致程序提前终止
- `Explorer`中使用异步唤醒`worker`时，捕获`queue.Full`异常，防止并发池无法再创建新的`worker`
- `Explorer`中新增`try_explore`用于直接发起请求
- `Session`模块获取响应后如果请求方式为`HEAD`，无论是否使用stream模式，都会读取内容
- 新增`PlaywrightDownloader`和`DrissionPageDownloader`用于模拟浏览器请求
- `Response`中新增`on_consumed`用于在`content`被消费时触发回调，在框架中用于限制`stream`模式下的连接数
- `Response`中新增`check_length`用于检查响应体是否已全部读取
- `Response`若未被消费或失败则直接关闭`urlllib3.HTTPResponse`
- `Response`中将`image/webp`对应到`png`文件类型
- 读取`Response`的内容时支持忽略读取异常
- 从`dummy`创建`Response`时，内容消耗标志位置为True
- 在关闭`Response`时，使用`release_conn`替换`drain_conn`
- 在关闭`Response`时，同时清理从`lxml.etree.from_string()`创建的`selector`的根节点
- 在解析完成后清理`callback`和`errback`
- 在关闭`Explorer`或`Parser`时，捕获关闭时产生的不可控的异常
- `Proxy`不再支持`add_errback`方法，只接受在初始化时指定`on_discard`回调
- 从`ProxyPool`中获取`Proxy`时同时清理无效的`Proxy`
- 从`RecentlyUsedContainer`中获取对象时清理过期对象
- 从连接池获取连接时判断连接是否已过期
- 定期清理过期的`connection`时，不再将其从连接池移除并往连接池放None占位
- `OssStore`中使用`Explorer`替换原本的`requests`逻辑，确保每次操作都完全消耗了响应
- 新增`StoreError`用于处理和文件持久化相关的异常
- `tider crawl`新增`--remove-file-after-consumed`用于指示是否在文件读取完后删除文件
- `tider crawl`新增`--mail-to`用于在程序结束后发送状态邮件
- `tider bench`支持自定义请求链接、代理及解析逻辑
- `tider multi`功能重构，根据`schema`及相关命令行生成对应的爬虫启动节点，在必要时生成临时`Crawler`获取完整的节点名称用于管理进程
- 新增`PidDirectory`用于管理同组进程，在组内无进程时移除相应目录
- `tider multi`新增使用帮助说明
- 新增`tider multi kill/show/stop/stopwait/expand/restart/get/names`
- 当命令行启动失败时，如果提供了日志文件，则错误会记录到日志文件中，如果日志文件中使用了`%n`，那错误日志仍只会记录到组日志中

- `Item`中设置默认值时使用`deepcopy`防止值被异常修改

- `utils.log`中新增`iter_open_logger_fds`
- `utils.network`中新增`cookies_from_str`
- 新增内存占用曲线绘制工具

### Fixed

- 移除`RecentlyUsedContainer.clean_up()`中的锁防止程序在部分情况下卡死
- 在请求重试时只更新`explorer_after`参数而不更新`delay`防止对后续请求产生影响
- 连接不活跃时不再立即清洗连接中的缓存防止连接中无法正确判断连接是否需要保持
- 直接遍历连接池的队列检查连接是否过期而不是挨个取出检查
- 清理过期连接时将过期判断逻辑和移除过期连接并放入None占位逻辑分步处理
- 修复了`Spider.update_settings`没有被正确调用的问题
- 使用命令行方式启动时，在启动`Crawler`之前将部分命令行参数更新到配置中
- 在`Crawler`关闭时直接设置`_spider_closed`事件
- 缩短`Crawler`启动时的`hostname`重复性检测时间，防止使用`multi start`启动多进程时出现重复节点
- `Response.iter_content`中不再捕获`BaseException`防止出现`Exception ignored`
- fix `ResourceWarning` on CONNECT with Python < 3.11.4
- 修复了`AmqpBroker`中使用`redis`时，直接使用`client`时仍启动`multi`的问题
- 提取`tider multi`中的`-s`参数防止未发现指定爬虫导致操作全部爬虫
- 使用`tider multi restart`启动多个进程时，判断各个爬虫启动节点的name是否一致，不再处理name重复的节点，防止进程重启后进程组下一直存在进程文件导致进程终止判断处卡死
- 使用`tider multi`时，不再自动创建爬虫组目录，只有在创建`Pidfile`时才会自动创建不存在的目录
- 在使用`os.fork()`创建子进程后记录子进程pid并根据是否允许重复任务来尝试移除对应的`pidfile`

### Internal

- 升级部分依赖的最低要求版本防止内存泄漏
  - `lxml`: 4.9.3 -> 5.3.0
  - `openpyxl`: 3.1.0 -> 3.1.5 
- 其他依赖最低版本升级
  - `curl_cffi`:  0.6.3b1-> 0.7.3

## [3.1.0]

Maintenance: 2024/07/10 - 2024/08/10

### Added

- 使用后台启动时规范化爬虫任务的唯一标识符(`hostname`)
- 统一参数名，修改日志模块的`nodename`参数为`hostname`
- `crawl`命令新增`data-source`参数用于从本地或网络文件中获取消息来构建起始请求
- 新增`FilesBroker`用于从本地或网络文件中获取消息生成起始请求
- `ImpersonateDownloader`新增Python版本检测用于提供不同的请求参数
- `Request`初始化时优先移除`url`中的空格符
- 使用`ping`替换`sames`来判断是否有重复的任务正在执行
- 设置默认的代理过期时间为60s
- 只有在请求连接池满的时候才设置连接池为不活跃状态
- 更新了`stats`的获取方法，将`svr`设置为`cached_property`
- 在使用`alioss`管理文件时在每次操作后及时关闭响应连接
- 使用`iter_content`读取`response`时若发生异常则将`response`标记为`failed`
- `Request`新增默认忽略412状态码
- 使用`iter_generator`时，确保在任何情况下都正常关闭了迭代器
- `iter_generator`支持自定义`sleep`方法
- 新增`RSA`加密工具
- 新增`saferepr`、`noop`工具函数
- `host_format`中新增`%i`和`%I`的格式化
- `platforms`模块中新增`signal_name`方法用于将信号数字转换为名称
- 当关闭`response`时，如果发现请求失败则关闭连接
- 在调度请求过程中判断系统是否终止，防止终止后还有请求调度
- 在使用`Cold Shutdown`时强制清理`explorer`及`parser`队列中的数据
- 在`engine`及`explorer`中捕获`BaseException`防止系统错误丢失
- `parser`未处于running状态下不再处理爬虫输出
- `parser`中在处理解析响应过程中判断系统是否终止
- 移除了主循环中的`gc.collect()`提升性能
- 在需要时关闭`start_requests`迭代器
- 设置`delay`的`Request`对象的meta属性中新增`explore_after`参数用于判断何时处理
- `explorer`中对设置`delay`的请求进行判断，将不满足条件的请求丢回队列末尾

### Fixed

- 不再使用`response.url`作为`filetype`的辅助判断防止出现文件类型异常
- 修复了`Session`中加载下载器异常后日志中参数对应错误的问题
- 使用`copy_with`产生新请求时先将headers中的cookie移出防止cookie覆盖失败
- 修复了`response.retry()`时`meta`无法更新的问题
- `HTTPDownloader`中修减多余的引导路径分隔符(trim excess leading path separators)
- 避免在所有情况下都重新导致`SSL`证书来提高并发性能
- 修复了`response.clean_text()`中移除非空div标签的问题
- 修复了代理在有效性检测时因过期时间被其他线程设置为了None导致类型异常的问题
- 在`nodesplit`中使用`rsplit `防止爬虫名中含有分隔符
- 修复了在`AmqpBroker`恢复未确认数据时因pipe执行顺序导致的`redis.WatchError`的问题
- 修复了使用`Ctrl+C`不能正常关闭任务的问题
- 修复了因`DummyBroker`调度完会设置`spider_closed`导致在`on_message_consuemd`中其余请求不被调度的问题

### Deprecated

- Tider has officially dropped support for Python lower than 3.7

## [3.0.1] - 2024-05-28

Maintenance: 2024/05/21 - 2024/07/10

### Added

- `response.clean_text()`方法中移除更多无效的HTML标签

- `response.filetype`使用`response.url`作为辅助判断
- `AmqpBroker`的`redis`队列支持处理非`json`格式的数据

### Fixed

- 移除了请求头中值为`None`的头

- 修复了在判断`response.filetype`时因通过`mimetypes`将`application/ms-download`绑定到PDF类型导致在使用oss上传PDF文件时默认将请求头`Content-type`设置为`application/ms-download`的问题

## [3.0.0] - 2024-05-20

Maintenance: 2023/09/04 - 2024/05/28

#### Structures

- `tider.core` ->` tider.crawler`

- `tider.dupfilters` ->` tider.dupefilters`(keep the same as `scrapy`)

### Added

- 重新设计`Tider`模块用于管理`Crawler`，重新设计`Crawler`模块用于启动爬虫任务
- 移除了文件存储管理模块，新增`Extensions`模块用于管理其他工具
- 重新构造爬虫任务的节点名称，区分不同类型的爬虫
- 新增`Logging`模块管理配置日志
- 命令行方式支持输出带颜色的日志
- 新增`signals`模块用于收发及处理各种信号(from celery)
- 默认使用动态分配并发资源的方式进行请求和解析
- 拆分`Explorer`模块的各项功能，新增`Session`模块用于管理实际的请求模块
- 新增`HTTPDownloader`，默认使用该模块进行实际的请求行为，支持HTTP/2，新增`DEFAULT_BLOCKSIZE`参数
- 新增`WgetDownloader`用于使用`wget`命令进行请求
- 新增`ImpersonateDownloader`用于使用模拟指纹请求
- 现在用户可以新增自定义请求模块处理特殊的请求
- 重构`Proxy`，以便支持在`HTTPDownloader`中同步代理失效信息
- 现在将会在没有请求使用且代理失效时丢弃代理
- `Parser`模块支持同时处理多个`Item`
- 新增`BrokersManager`用于统一管理`Broker`，从队列中构造起始请求，并协助调度请求
- 新增`AmqpBroker`用于从amqp队列中获取消息(详见`kombu`支持的队列)，并支持连接失败重试、redis集群及消息确认机制([celery#8672](https://github.com/celery/celery/issues/8672))
- 新增`DummyBroker`用于直接从`spider.start_requests`中调度请求
- `Scheduler`中默认使用由下游队列组成的优先级队列来调度请求
- 新增`SCHEDULER_BODY_PRIORITY_ADJUST`，用于在调度请求时自动提高body较大的请求的优先级
- 新增`state`模块用于控制运行状态
- 使用`response.follow`在请求链中保持cookies
- 使用`request.session_cookies`保存请求流程中产生的cookies
- 重构`SpiderLoader`，只从`SPIDER_MODULES`和`SPIDER_SCHEMAS`配置中探测爬虫
- `PromiseNode`中新增`source`属性用于存储根节点初始化时携带的请求并在适当时调度

### Fixed

- 在主循环中加入等待机制，修复了因协程无法切换导致的程序卡住的问题
- 在创建并发池时，不再统一使用`crawler.app.Pool`，而是分开创建，防止类属性错乱
- 根据并发调整并发池大小防止在使用`threads`并发池提交任务时卡住
- 修复了使用线程作为并发池时，在程序结束时`_work_queue`因队列大小不够导致无限等待的问题
- 修复了在`response.check_error`时因丢弃了`error`导致的资源泄漏问题
- 修复了因在配置日志之前有其他模块直接使用了logging输出日志导致配置日志时检测到logging已被配置过的问题
- 在使用1.26.15以上版本`urllib3`时，在使用`gevent`并发池时，修改`urllib3`的连接池，防止程序卡死 ([urllib3#3289](https://github.com/urllib3/urllib3/issues/3289))
- 在`Promise`初始化时优先初始化`values`属性，防止在添加子节点时`values`缺失
- promise嵌套问题修复
  - 子promise的节点及时用父promise的values更新自己的values
  - 有parent的promise在进行resolve时新产生的请求应链接到parent上
- 在`PromiseNode`的`source`调度完成后立即调度新产生的子节点

## [2.0.0] - 2022-11-02

Maintenance: 2022/05/16 - 2023/09/04

### Added

- 不再使用`Crawler`和`CrawlerProcess`，而是使用`Tider`直接管理爬虫
- 新增Remote Control/Inspect功能
- 新增`sse`命令用于查看运行时的`settings`、`stats`、`engine`
- 新增运行期间的队列负载检测避免队列中存在大量未处理的请求或响应
- 使用`signal.signal(signal.SIGALRM, _)`方法处理请求模块长时间未响应的问题
- 在`Spider`中使用代理的`Tider`对象
- 新增`Session`模块负责底层请求实现
- 支持HTTP/2
- 借助`curl_cffi`实现对模拟指纹请求的支持
- 通过`response.retry`重试时默认重置代理
- 新增代理池管理及代理对象管理
- 新增`ASYNC_PARSE`配置项用于控制`Parser`模块是否和`Explorer`模块异步执行
- 新增报警模块，支持配置自动报警
- 新增文件存储管理模块用于持久化保存文件
- 支持处理从`start_requests`中产生的`Item`
- 使用`click`构建新的命令行启动方式，并支持通过参数配置实现后台启动

### Fixed

- 在使用`response.iter_content`时使用列表暂存并拼接`chunk`而不是直接将每次迭代产生的`chunk`合并，以避免无法切换协程
- 使用wget请求时如果未从`Request`对象的参数中获取到`timeout`，则设置默认的超时时间，防止长时间等待
- 修复了使用命令行启动时因初始化参数对应错误导致的启动失败的问题
- 修复了`Control`模块中因连接未复用导致的控制失败的问题
- 如果`Item`的字段信息来自`__slots__`，则使字段的默认值为None
- 修复了子`promise`添加到父`promise`后因未使用`request.copy`导致`cb_kwargs`丢失的问题
- 修复了`promise`初始化时在判断`reqs`参数是否有效时提前消耗了`generator`的问题
- 修复了使用`consul`时未关闭`session`导致的`ResourceWarning`

## [1.0.0] - 2022-05-16

Maintenance: 2021/12/30 - 2022/11/02

## Draft - 2021-12-30

Maintenance: 2021/12/28 - 2022/05/16

## RainDrop(history name) - 2020-06-12
