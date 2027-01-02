# OKX 策略工作台

当前版本：`v0.7.203`

一个面向 OKX 的桌面量化交易工作台，围绕策略运行、交易辅助、回测研究和分析导出构建，适合做策略验证、实盘辅助和研究沉淀。

## 协作快捷口令

为减少重复沟通，当前仓库约定一个固定口令：

- 当你说 `123` 时，表示：先升级版本号，然后更新 `README.md`，再打包、提交并推送
- 默认理解为：按这个顺序完成当前这轮变更的收尾工作
- 如果某次你只想执行其中一部分，需要单独明确说明

当前这台机器默认作为主工作机使用：

- 后续主要在这台机器上改代码、打包和推送
- 日常流程只走 `main`，不再新建分支
- 当前 `.venv` 已切换为本机 Python 环境，后续优先直接使用它
- 旧的 `.venv_old/` 只是本地备份，不参与仓库和打包

这条约定从现在开始生效，后续我会按这个口令执行。

## 项目概览

行情故障中转服务部署与客户端配置请见 [行情中转部署说明](docs/market_relay.md)。

当前仓库主要包含以下能力：

- 多策略会话运行与恢复接管
- 持仓、历史成交、历史仓位查看
- Smart Order、条件单、网格类交易辅助
- 现货套利：机会扫描、套利开仓/平仓、持仓配对平仓、套利图表
- 期权仓位保护、期权策略计算、展期建议
- Deribit 波动率查看与监控
- 回测、参数矩阵对比、结果持久化
- BTC 研究工作台与报告导出

## K线形态识别规则与校正历程（持续维护）

本节记录形态识别的业务定义、规则变更原因和当前实现口径。后续调整形态算法、复盘结果或图表标记时，应先对照本节，并把新的用户确认结论及对应实现状态补记在这里。截图用于定位样例；最终规则应以确认收盘的 OHLC 数据、算法说明和可复现测试为准。

### 目标与基本原则

- 形态要有肉眼可见的突出特征，信号应从普通行情中“跳出来”；振幅显著性用于帮助排序和筛选，而不能替代形态本身的结构定义。
- 先判断形态结构是否成立，再评分。分数表达形态显著程度和上下文，不代表胜率、收益保证，也不能单独证明某笔交易值得下单。
- 形态只使用已收盘 K 线确认。未收盘的当前 K 线不能提前成为已确认信号。
- 区分“回测交易”和“潜在机会”：前者按回测入场、止损、目标及后续行情得出结果；后者说明形态出现但交易计划条件未全部满足或该机会尚未走完。图表和表格应明确标识记录类型及多空方向，避免和实盘成交标记混淆。
- 复盘信号时间是形态确认时间。若按形态交易，入场时间和入场价取确认后下一根 K 线的开盘时间、开盘价；不得用确认形态的那根 K 线收盘价回填入场。
- 形态符合但预期盈亏比达不到计划最低要求时，仍保留为潜在机会，并说明“盈亏比不足，不符合入场设置”；不得把它记成已入场回测交易。

### 当前形态定义

**底分型（3 根）**：第一根为阴线。以第一根阴线实体为基准，第二根或第三根的收盘价至少回升到该实体的 60% 回撤位置，形态才确认。只用影线触及该位置不算确认。顶分型反向处理：第一根为阳线，后两根中至少一根收盘回落到第一根阳线实体的 60% 位置。若第二根已经满足双线反转的确认条件，则优先记为双线反转，不应再把同一组行情重复标成第三根才确认的分型。

**双线反转（2 根）**：第一根为原趋势方向 K 线，第二根收盘至少反向回撤第一根实体的 60%；做多对应首根阴线后收盘回升，做空对应首根阳线后收盘回落。研究回放按两根收盘结构确认。图表形态扫描还存在额外的局部极值、整理区假突破收回或均线结构条件；目前图表扫描和通用研究回放的结构过滤口径并未完全统一，属于已知的一致性待办，不能把某一端的额外条件描述成所有入口都已共用。

**长上影 / 长下影**：已有单根形态规则要求目标影线至少为实体的 2 倍、至少占整根振幅的 55%，且长于另一侧影线。识别时同时确认 K 线已收盘。振幅排名只影响评分，不再作为是否识别的硬门槛。影线形态的比例阈值仍可通过样例校正，但修改时需要同步检查图表、研究回放和区域计划入口。

其他形态（如大阳线、大阴线、孕线、假突破）应沿用各自已有结构定义。不能仅为了抬高分数而放宽结构条件；每种形态的新规则都应写明使用几根 K 线、方向、确认时点、收盘/影线条件及边界样例。

### 本地K线图转折位置过滤（试用版）

本地K线图显示层对反转形态增加前置行情条件，不改变通用研究回放、区域交易或实盘入口：顶分型、双线向下反转和长上影线要求形态组合前有一段上涨；底分型、双线向上反转和长下影线要求形态组合前有一段下跌。孕线沿用其结构定义，但图表只在前置行情符合方向、且收盘靠近近期区间边缘时显示。大阳线和大阴线沿用原规则。

试用阈值为形态开始前最多 12 根已收盘K线（至少 8 根），前置收盘位移至少达到此前最多 20 根K线平均真实波幅的 1.5 倍，并要求末收盘处于这段区间对应方向的外侧 35%。样本不足或无法确认前置动作时，图表暂不标注该反转形态。此阈值是图表可读性过滤，不代表形态胜率或自动交易门槛；应使用横盘正反例和较小级别转折继续校准。

### 形态质量评分

当前评分把原先的“振幅前 4 硬过滤”改成形态通过结构检查后再加显著性分，避免把结构成立但不够突出的机会直接删掉：

| 评分部分 | 分值 | 当前口径 |
| --- | ---: | --- |
| 形态结构 | 60 | 形态的方向、根数及确认条件成立；结构失败则不生成该形态信号 |
| 振幅显著性 | 0–25 | 形态组合中最显著的一根，与形态开始前最近 10 根已确认 K 线比较：排名 1–4 加 25 分，5–7 加 15 分，8–10 加 7 分，低于第 10 名加 0 分 |
| 区域上下文 | 0–15 | 区域计划确认有效触线时可加 15 分；不带所选区域上下文的普通图表信号不应虚构这部分分数 |

排名使用形态开始前的 10 根已确认 K 线作为参照；相同振幅按保守口径处理，参照 K 线振幅等于候选振幅时也计在候选之前。历史长度不足或排名数据不可用时，仍显示结构有效的信号，振幅部分记 0，并注明排名不可用。当前展示分档为 80 分及以上“重点”、65–79“普通”、低于 65“弱”；分档仅用于人工阅读和排序，当前没有把评分设为自动实盘下单门槛。

### 规则演进与修正原因

1. **从“振幅前 4 才识别”开始**：早期想法是 1、2、3 根组合里至少有一根在前 10 根 K 线振幅中排第 4 或更靠前，以保证信号一眼可见。后来发现硬门槛会让结构合理的形态和潜在机会消失，因此保留“前 10 根比较”的显著性思想，但改为评分，不再用排名直接否决结构信号。
2. **修正分型定义**：旧的“小实体中间 K 线”限制与用户要识别的反转不符，移除这一中心小实体要求。改为第一根方向明确、后续收盘相对首根实体达到 60% 回撤确认；顶、底分型对称定义。
3. **区分双线反转与三线分型**：两根 K 线已经完成 60% 收盘回撤时，优先标记双线反转；第二根未完成、第三根才完成时，才按三根分型确认，避免重复或错误分类。
4. **修复确认与入场时序**：曾出现把形态信号时间、入场时间混为一谈并用信号 K 线价格入场的回测问题。现在要求形态在确认 K 线收盘后成立，交易从下一根 K 线开盘模拟。回测核对必须特别检查这两个时间和价格字段。
5. **把低盈亏比形态保留为机会**：结构信号可以成立，但到区域入场价后，止损距离、目标空间或最低 R 要求可能不合格。此时显示“潜在机会”和明确原因，不计入已执行的回测交易。
6. **分离结果展示**：复盘结果应可一次扫描多空并列出回测交易和持仓期间发现的潜在机会；关闭窗口后重新打开应复用已保存结果。方向筛选和记录类型筛选同步控制表格与图上标记；颜色、形状或文字需让多头/空头、回测/潜在机会可区分。
7. **用失败样例持续校正**：长下影误识别、看起来像顶分型/双线反转却未出现机会、分型入场价错误等问题，说明不能仅凭截图结论。每次修正规则时要记录样例 K 线时间、OHLC、前 10 根振幅排名、确认 K 线、理论下一根开盘入场、区域触线、止损、目标空间和评分，确保以后能复跑并解释“为何识别/未识别”。

### 后续校正和验收约定

- 新增或变更形态前，先把用户观察转成可计算条件，并明确它是结构条件、评分因素还是交易计划条件，三者不可混写。
- 为每次修正规则保存至少一个正例和一个反例；覆盖多空对称、第二根确认与第三根确认、影线触及但收盘未确认、前 10 根数据不足、振幅排名边界及最低盈亏比不足。
- 对同一根形态确认 K 线，核对图表标记、研究回放、区域计划、潜在机会列表是否给出一致的结构名称和确认时间。若不同入口确实有不同上下文过滤，应在界面和记录中说明差异并单独维护测试。
- 测试结果报告应区分“结构识别正确”“机会分类正确”“回测入场/出场正确”和“图上显示正确”。仅有单元测试通过不能证明历史样例或真实执行正确。
- 本节描述的是当前代码与已确认规则；尚未接入的入口、一致性待办和未实现的过滤，必须明确标注为待办，不得仅因写入 README 就视为已完成。

## 近期更新

`v0.7.198`：XZZB 下单成功后保存 OKX 返回的交易所订单号并优先用它确认成交。旧待确认记录按客户端订单号查不到时，补查当前委托和历史委托；仍无匹配则保留待确认意图、要求人工核查，不会重复下单，也不再每秒重复刷同一错误。已通过 XZZB 执行测试，未在真实账户或服务器验证。

`v0.7.196`：修正 SAR 最佳参数导入预览、运行日志和邮件中的过滤条件说明。SAR E 显示 EMA50 均线过滤；SAR F 显示实际高周期 SAR 映射（15m→1H、1H→4H、4H→1D）。启动请求日志不再覆盖线程已写入的状态，初始化完成后显示“等待信号”等实际状态。本次不改变交易信号和下单规则。

`v0.7.194`：BNB XZZB 不再自动接管历史持仓记录。交易所仍有当前 BNB 仓位时，策略停止并提示人工核查，不下单、不修改仓位；确认空仓时按既有规则归档旧记录。XZZB 参数摘要显示实际已收盘确认周期，避免把通用“日线过滤关闭”误读成 XZZB 同色过滤关闭。导入的小雨XZZB参数包中，1H 与 4H profile 均明确使用已收盘 1D 确认；未显式指定时仍按代码默认周期处理。通过本地模拟与相关测试，未在真实账户或服务器上验证。

`v0.7.193`：XZZB 会话名称按实际确认周期显示（日线过滤/周线过滤）。确认交易所净持仓为空、无普通挂单且本策略止损已终结后，才归档没有对应仓位的旧本地记录，并跳过启动时的第一条信号；止损或挂单状态不确定时继续拦截并给出具体原因。已通过隔离执行回归；未在真实账户下验证成交。

`v0.7.191`：修复 SAR 与 XZZB 同合约运行时的策略仓位归属。两个策略按各自实际成交及剩余数量开平仓，止损数量也按策略份额设置；同合约委托变更串行处理。净持仓合计数量不足策略记录时会暂停并要求核对，避免超量平仓。已通过 SAR/XZZB 执行回归测试；未在真实账户下验证成交。

本地委托操作：K线账户面板和持仓页当前委托均提供“修改止盈止损”，使用共用弹窗和执行器；持仓页新增自动追单、停止追单及秒数设置，复用K线页追单服务与原计划上下文。弹窗的“设置保本”是用户主动操作，仅支持真实持仓对应的 USDT 线性永续 OCO/条件市价止损：按账户 Taker 费率估算双向费用，多头向上取整、空头向下取整；提交前重新检查持仓、原保护及同类型触发价，不能放宽已有保护。仅修改止损，回读确认后才报告成功，结果未明的请求禁止重复提交。此功能不含滑点和资金费，不是新增自动触发监控入口；未接入历史触发或重启后自动执行。其他合约或限价止损明确拒绝保本，普通手工止盈止损修改仍可使用。

`v0.7.203` 这一轮版本内容比较集中，重点新增和调整如下：

- 订单编号前缀统一整理：
  - 策略、套利、智能下单、风控保护和会话相关下单都开始统一走程序前缀
  - 便于后续在成交记录、日志和界面里稳定识别订单归属
  - 新增并补齐了相关单元测试

- 止损执行归因链路补齐：
  - 新增 `stop_execution.py`，统一评估计划风险、实际亏损、止损滑点和超额幅度
  - 止损触发后的通知、对账记录和会话详情现在都会带上归因等级和关键数值
  - 新增单元测试，覆盖真实止损案例和动态止损偏移场景

- 期权策略界面的紧凑数字显示统一收窄：
  - `_format_compact_number` 现在最多保留 4 位小数，再去掉末尾多余的 0 和小数点
  - 小数展示更短，适合期权报价、行权价和细粒度数值的界面阅读
  - 对应新增了单元测试，覆盖 4 位小数以内的常见格式

- API 环境与策略环境的一致性防呆补齐：
  - 启动确认弹窗现在会同时显示 `API环境`、`策略环境` 和 `环境状态`
  - 当 API 配置保存的是 `demo/live`，但策略准备在另一套环境下单时，会明确显示 `不一致（将阻止启动）`
  - 从策略模板、组合包、会话记录回填到启动区时，会优先跟随目标 API 配置的环境，不再盲目沿用导出时的旧环境字段
  - 非 `signal_only` 的真实下单会话在启动前会做环境校验，避免把模拟盘 Key 带去实盘，或把实盘 Key 带去模拟盘
  - 如果 OKX 返回 `50101` 或 `APIKey does not match current environment`，错误提示现在会直接引导检查 API 配置保存的是 `demo` 还是 `live`
- 动态限价单的 OKX 止损托管补了一层失败兜底：
  - 当 `动态止盈 / 初始不挂止盈` 场景下，OKX 因附带止损参数拒绝主挂单时
  - 现在会自动改为“先挂裸限价单，成交后再补独立止损算法单”
  - 可以减少因为 `51051` 一类止损价格校验问题，导致整笔动态限价单直接错过的情况
  - 成交后补挂的独立止损单也会继续接入原有的动态止损上移监控
- 策略模板/快照的动态保护规则序列化补齐：
  - `dynamic_protection_rules` 现在会按标准 payload 写入配置快照
  - 导出模板、保存快照、后续导入回填时，更不容易丢失规则化动态保护细节
- 策略对账后的半自动任务结算修正：
  - 对账完成后会显式走主应用的半自动任务结算实现
  - 这样可以更稳定地把关联任务推进到 `completed_closed`
- 新增 `EMA55 斜率做空` 策略：
  - 规则：`EMA55` 单根斜率比例小于等于阈值时开空，斜率重新转正时平仓
  - 支持 launcher / backtest 双端参数
  - 斜率阈值可调，默认值为 `-0.0005`
- 动态保护口径开始从 `2R 保本` 统一升级为 `nR 保本`：
  - 支持按策略配置单独指定 `首档触发R`
  - 当 `首档触发R = 2` 时，仍保留“先抬到保本位”的特例
  - 启动确认、参数摘要、回测说明、导出报告文案已统一改成 `nR 保本`
- `EMA55 斜率做空` 的动态保护与离场参数继续补齐并正式贯通：
  - 启动区、会话恢复、回测区、导出报告现在共用同一套配置
  - 新增 `首档触发R`，不再只固定按 `2R` 起跳
  - `nR 保本` 会根据 `首档触发R` 判断是否先移到保本位
  - 现在可以显式开启/关闭 `斜率转正平仓`
  - 上述参数都会进入启动确认、参数摘要、回测说明和导出报告
- `EMA55 斜率做空` 的回测与研究能力补齐：
  - 支持固定风险金、固定数量、风险百分比三类仓位口径
  - 支持 `nR 保本`、手续费偏移、时间保本、动态止盈
  - 输出了独立 HTML 研究报告与多组研究脚本
- `EMA55 斜率做空` 的通用版本默认值更新：
  - 固定使用 `EMA55`
  - 默认启用 `斜率转正平仓`
  - 默认 `首档触发R = 5`
- `BTC EMA55 斜率做空` 的研究口径同步调整：
  - 默认改为 `ATR14 + 2ATR 止损`
  - 默认 `5R` 触发 `nR 保本`
  - 描述文案从“2R 保本”切到“可选 nR 保本”
- 多币种默认模板更新了一轮：
  - 做多默认模板改成 `BTC / ETH / SOL / DOGE`
  - 原 `BNB` 做多模板移出
  - 多空模板都开始记录各币种独立的 `首档触发R`
- 持仓大窗刷新体验优化：
  - 打开和刷新时优先更新持仓主视图与当前页签，不再一次性同步所有历史页
  - 下方各标签页改为切换到该页时再刷新
  - 持仓主数据和盈亏折算/合约信息/盘口价格改成分阶段补全，减少主界面阻塞感
- 持仓大窗与手动平仓体验继续提速：
  - 复用持仓大窗时，会先显示主视图，再延后刷新当前活动页签，减少首屏等待
  - “平仓选中”改成后台异步提交，避免主线程被下单与回查阻塞
  - 平仓提交后只做轻量跟进刷新：市价单优先补刷持仓，买一/卖一平仓优先补刷委托，再延后刷新持仓
  - 平仓前会优先复用本地合约缓存，减少重复 `get_instrument` 带来的额外等待
- 运行中策略的“停止”流程改成快停 + 后台审计：
  - 点击“停止选中策略”后，会先立即把会话切到 `已停止`，不再长时间挂在 `停止中`
  - 后台仍会继续检查该策略相关委托、保护单和仓位，并在完成后补日志与风险提醒
  - 停止清理现在只按当前策略对应的 `instType` 拉取委托/历史，不再全市场类型一起扫描
  - 算法单扫描改成按需启用：只有依赖交易所托管止损的策略，才会额外检查保护算法单
  - “清空已停止”会等待后台审计结束后才允许移除，避免会话过早消失但残留风险尚未提示
- “停止中”界面的体感延迟又做了一轮深挖修正：
  - 根因不是单纯 OKX 接口慢，而是主界面的状态刷新循环会在后台审计期间反复把会话刷回 `停止中`
  - 现在只要策略线程已经停下，界面会持续显示 `已停止`，后台审计继续跑，但不再把用户感知重新拖回“还没停完”
  - 这样保留了残留委托/持仓检查的安全性，也避免把“后台审计中”误显示成“前台还在停止中”
- “停止结果”弹窗这轮也做了前后解耦：
  - 根因不是弹窗控件本身慢，而是弹窗之前同步触发了持仓/委托重刷新
  - 现在会先弹出“停止结果 / 停止提醒”，再异步补刷当前账户的持仓和委托视图
  - 这样不影响后台审计与安全检查，只是把提示反馈从重刷新链路里先释放出来
- BTC 分析邮件这轮补了一个“邮件任务管理器”：
  - 可以直接查看 `QQOKX BTC Analysis Email 0000/0400/0800/1200/1600/2000` 六个计划任务的状态、下次运行时间、最近结果和电池/补跑设置
  - 可以查看 Windows 任务计划历史事件，快速判断是任务未触发、脚本失败，还是邮件只是进入了 `archive_only / release_pending_and_send`
  - 可以查看 `email_archives` 里的邮件归档记录，并直接打开 HTML、JSON 和关联分析报告
  - 支持手动运行选中的邮件任务，方便排查“定时没发 / 结果不对 / 归档和投递不一致”
- 现货套利这轮开始拆出“极速版”入口：
  - `main.py --app arbitrage-fast` 现在可以直接启动独立的现货套利极速版进程
  - 主工作台工具菜单也新增了“打开现货套利极速版”，不再只能在原工作台里共用同一个主进程窗口
  - 极速版当前聚焦“交割移仓”场景，默认弱化全市场自动扫描，把界面和刷新资源更集中给当前套利腿与目标合约盘口
  - `ArbitrageWindow(fast_mode=True)` 已切到更轻的界面布局和交互路径，方向上更接近临战交易终端，而不是泛扫描工具页
- 交割移仓这轮又往前走了一步，新增 `roll_terminal_qt/` 原型：
  - 这是独立于 Tk 工作台之外的一套 Qt 专业移仓终端，目标是进一步摆脱 Tk 版在盘口刷新、线程阻塞、切换合约时的卡顿感
  - 当前已拆出 `market/account/order/execution/instrument/opportunity` 多个 service 线程，UI 只负责展示与下发参数，不再自己背太多后台逻辑
  - 终端会自动读取现有 API profile，支持带切换密码的 profile 解锁后再启动私有持仓/订单线程
  - 已接入手动移仓参数、执行方式、自动移仓阈值与执行状态表，方向上更像“专业移仓终端”而不是工作台里的附属页
- Qt 专业套利终端这轮继续补齐“套利开仓”联调口径：
  - 开仓数量现在支持三种输入单位：`按币数`、`按金额(U)`、`按合约张数`
  - 右侧已接入常驻“开仓预估”，会联动显示参考现货价、预估现货买入量、预估合约卖出张数、名义金额和拆单结果
  - 对 `BTC-USD` 这类币本位交割合约，张数和现货币数的换算改成按当前价格折算，不再把 `1 张` 误当成固定 `ctVal` 个币
  - 拆单说明也跟着升级：当输入单位不是“张”时，界面会明确提示“先按当前价格换算成合约张数，再按张数拆单”
- 动态做多这轮补了“趋势线斜率过滤开关”：
  - 回测区现在把“是否启用趋势线斜率过滤”拆成独立开关，不再只能靠阈值字段隐式表达
  - 四个做多默认模板已经按币种分化：`BTC / SOL` 当前默认关闭，`ETH / DOGE` 当前默认开启
  - 最佳参数组合包说明页也新增了“斜率过滤开 / 关结论”对比区，直接展示四个币的收益 / 回撤差异和当前默认结论
- 信号复盘实验室这轮升级了趋势层展示：
  - 图表主趋势线从 `EMA21 / EMA55` 切到 `EMA50 / EMA60 / EMA70`
  - 顶部新增趋势状态色带，用来区分 `多头 / 空头 / 无序`
  - 整体更偏“趋势结构复盘”而不是只盯一快一慢两根均线
- 套利执行这轮补了几层下单稳健性兜底：
  - 现货腿如果 `post_only` 不被 OKX 接受，现在会自动降级成普通 `limit` 再提交，避免现货挂单腿直接卡死
  - 衍生品挂单如果命中 OKX 限价带错误，会自动按交易所返回的买卖价格边界重试
  - 下单前也会先检查最大可开张数，超过当前可开容量时直接拦截，并明确提示“最多还能开多少张 / 本次请求多少张”
- Qt 专业套利终端这轮补了“衍生品持仓对应现货”展示：
  - 持仓表新增“对应现货”列
  - 选中某条交割/永续持仓时，右侧摘要会直接显示对应现货可用余额和总余额
  - 这样做移仓或专业平仓时，不用再自己去脑补这条腿后面大概还剩多少现货
- Qt 端这轮开始从“单一终端”往“多模块主壳”升级：
  - 新增 `roll_terminal_qt/launcher.py`，现在已经有一个 Qt 主壳页来统一管理多个独立模块入口
  - 当前主壳保留 `专业套利终端` 与 `无限下单`；`划线交易台` 不再作为独立入口，`自动通道` 后续并入 K 线功能
  - 各模块会共享同一套数据根目录、配置目录、状态目录和日志目录，但界面与运行逻辑继续各自独立
  - API profile 解锁逻辑也抽成了共享 helper，后续这些 Qt 模块切换 profile 时会更统一
- Qt 主壳这轮继续往“交易 + 分析工作台”扩：
  - `module_overview` 已经把 `K线分析` 纳入模块清单，不再只是一个零散实验窗口
  - `roll_terminal_qt/kline_analysis_window.py` 现在走本地优先工作区：按 `symbol + period` 保存画线、告警开关和事件日志
  - `roll_terminal_qt/kline_alerts.py` 已经落地 `EMA15/SMA50`、水平线/趋势线、自动箱体突破三类本地告警逻辑，并做同 K 线去重
  - `okx_quant/persistence.py` 新增 `kline_analysis_workspace.json`，说明这块已经开始形成独立状态文件，而不是临时内存态
- Qt 本地交易终端现已采用单窗口实时架构：
  - 主窗口默认打开 K线，并在全局顶栏提供“K线 / 持仓 / 专业套利 / 交易工具 / 期权工具”；账户持仓和专业套利按需创建，返回后保留页面现场
  - 新启动默认优先使用 `moni` API 配置；没有 `moni` 时才回退到已选或首个可用配置
  - API、模拟/实盘环境、行情/私有连接状态和本地任务摘要统一提升到全局顶栏；页面内不再重复显示 API 下拉框
  - 顶部 API 只决定当前查看账户和新操作账户；已运行 RR、线条条件和自动套利继续绑定启动时的 API，不会因查看其他账户而改发订单
  - K线图默认显示，EMA15/SMA50 默认开启，1H/4H/1D 形态默认关闭；嵌入页使用紧凑的“形态：关/开”菜单
  - 自动通道已收进 K线左侧分析模块：自动箱体、历史箱体、通道显示与箱体突破告警彼此独立，默认关闭；通道识别复用原研究模块，参数按 API / 标的 / 周期保存
  - K线页仍可隐藏图表，RR 与本地条件任务不会因切页或隐藏图表而停止
  - `orders`、`positions`、`account` 使用私有 WS，条件/OCO 类算法单使用业务 WS `orders-algo`；REST 仅用于启动快照、断线恢复、60 秒安全校验与历史查询
  - 当前合约 K线在首次历史加载后订阅业务 WS；开 K 替换、新 K 追加都走增量图表更新，不重新拉取整段历史
  - Qt 主进程不再创建隐藏 Tk 根窗口或运行 Tk 事件泵；遗留 Tk 期权工具会独立启动，并继续使用同一数据目录
- Qt 账户持仓首页这轮也补实了一批操作闭环：
  - 当前委托不再只看 WS，`roll_terminal_qt/order_service.py` 会把 `WS 当前委托` 和 `REST pending/algo` 一起合并显示
  - `roll_terminal_qt/account_positions_home.py` 新增了“撤单选中”真实执行链路，能按普通委托 / 算法委托分别撤单
  - 如果遇到环境不匹配，还会在 `demo/live` 之间做一次自动重试，减少“明明有单但当前环境不对”的误判
  - API profile 切换也改成延后分发 + 密码弹窗校验，避免切换时把界面线程和后台线程直接撞在一起
- 下单安全这轮新增了绝对风控线：
  - `okx_quant/okx_client.py` 下单前加入名义规模拦截：BTC 方向默认上限 1 BTC，非 BTC 方向默认上限 5000 美元等值
  - 当合约参数不完整无法精确估算风险时，改为请求现货/指数最新价格作为兜底，不确定时直接阻断下单，避免超量挂单直达交易所
- 期权保护链路这轮补了“启动风控”和“成交收敛”：
  - `okx_quant/ui_shell.py` 启动前会检查保护触发价与当前触发价关系，避免提交后立即触发
  - `okx_quant/position_protection.py` 记录平仓成交时增加成交单去重与累计逻辑，避免重复补单导致的超额报错
  - 成交等待改为更稳态：从 partial fill 继续走到终态，再对未成交通知补充成交量信息（包括超时/取消时可能产生的已成交）
- 回测区新增“纯本地回测”链路：
  - 新增 `纯本地回测（不补拉）` 开关，只使用本地缓存，不再临时联网补拉 K 线
  - 新增本地数据状态提示，会显示当前标的/周期的本地缓存根数和覆盖时间范围
  - 支持先单独同步 `1H / 4H` 等选定周期，不必每次全量同步所有周期
  - 新增“同步价格精度/下单规则”，离线回测前可先缓存合约元数据
- 动态保护参数继续拆细为四段：
  - `保本触发R`
  - `移动止盈触发R`
  - `首档锁盈R`
  - `移动步长R`
  - 上述参数已贯通到启动区、会话编辑、回测区、实盘引擎、回测报告和导出说明
- 动态保护规则继续升级为“规则列表”：
  - `StrategyConfig` 新增 `dynamic_protection_rules`
  - 现在不只支持一套固定四段参数，还支持按 `trigger_r + action + lock_r + trail_mode` 配多条规则
  - 规则支持 `break_even` / `lock_profit` 两类动作
  - 规则支持 `step` 递进，可配置“每隔几 R 再加几 R”
  - 旧的四段参数仍然保留，并会自动转换成兼容规则
- 动态委托做多补了一条新的趋势离场规则：
  - 新增 `trend_ema_close_exit_after_trigger_r_enabled` 和 `trend_ema_close_exit_after_trigger_r`
  - 做多仓位在至少达到指定 `nR` 后，如果后续收盘价跌回趋势 `EMA` 下方，可按收盘价直接离场
  - 这条规则已贯通到回测结果、参数摘要、回测说明与导出文案
- 动态止盈逻辑更细：
  - 非 BTC 专用斜率做空策略现在支持“先保本，再进入移动止盈”
  - `首档锁盈R = 0` 时，按“移动止盈触发R - 移动步长R”自动推导
  - `移动步长R` 不再固定为 `1R`，可按策略独立设置
- 分币种默认模板这一轮继续重定稿：
  - 动态委托做多默认模板改成更明确的 `BTC / ETH / SOL / DOGE` 四币独立参数集
  - BTC 做多默认每趋势开仓次数从 `3` 回调到 `1`，并补了第 `11R` 锁 `10R` 的尾段规则
  - ETH / SOL / DOGE 做多的 `ATR`、挂单参考线、`保本触发R`、`max_entries_per_trend` 和规则列表都已按各自最终模板拆开
  - ETH / SOL / DOGE 斜率做空默认线型也分别固化为 `MA61`、`MA20`、`MA21`，不再统一沿用旧版 `EMA55`
- `BTC EMA55 斜率做空` 入场条件更严格：
  - 连续负斜率开空前，窗口前一根斜率不能已经处于负值延续
  - 更偏向只在新的转弱段开始时开空，减少连续阴跌中的重复追空
- 回测数据读取补了一层“确认K线不够就继续补拉”的兜底：
  - 无论联网回测还是纯本地回测，都会尽量补足目标根数
  - 避免末尾未确认 K 线被过滤后直接少样本
- 回测快照与编号口径重新整理：
  - 当前界面更明确区分 `运行编号` 和 `归档编号`
  - 比较区、详情区、图表区和已保存快照区都改成统一编号展示
  - `Rxxx` 更偏当前会话，`Sxxx` 更偏归档快照，减少“同一结果两个编号”的歧义
- 回测 K 线图主窗继续改版：
  - 图表大窗标题与说明文案改为更明确的“回测K线图”
  - 热力图 / 矩阵图的视口和滚动区域同步更稳定
  - 动态保护参数、快照编号、图表标题之间的联动说明更完整
- 回测审计导出改成流式写出：
  - `capital audit` 与 `operation audit` 不再先整表堆内存
  - 导出时按行迭代写 CSV，适合更大的回测结果
- BTC 动态委托做多默认模板回调：
  - BTC 做多默认组合从更激进口径回调为 `EMA21 / EMA55 / 入场 EMA55 / 2R`
  - 每波最多开仓次数提高到 `3`
- 回测前置校验更完整：
  - 纯本地模式下会检查主回测 K 线、多周期过滤 K 线、日线过滤 K 线、高周期方向过滤 K 线是否缺失或有缺口
  - 本地缓存不足时直接提示首段缺口或覆盖范围，不再静默回退联网
- 本地 K 线缓存补了一层“历史未确认自动转确认”：
  - 读取缓存前会把已经完整走完周期、但仍标记为 `confirmed=0` 的旧 K 线自动转正
  - 纯本地回测不再因为早期同步留下的“过期未确认 K 线”而误判样本不足
- 合约元数据缓存正式落地：
  - 新增 `instrument_metadata_cache.json`
  - `get_instrument` / `get_instruments` 支持优先读取本地缓存
  - 网络拉取成功后会自动回写缓存，网络失败时可回退读本地缓存
- 持仓展示在缺少合约规格时补了兜底显示：
  - 对 `OPTION / SWAP / FUTURES`，若拿不到合约规格，先按“张”显示原始合约数量，避免数量口径直接失真
- 持仓估值与规格兜底继续增强：
  - 对常见 `OPTION / SWAP / FUTURES` 增加了合约面值 fallback
  - 期权优先尝试 `uly` / `instFamily` 两套查询口径
  - ticker 缺 bid/ask 时，会再补查一次 order book 顶档价格
- 策略接入结构做了 B 方案重构：
  - 新增 `strategy_ui_schema.py`，集中声明策略 UI 默认值、显示隐藏、强制只读/强制行为
  - 新增 `strategy_runtime_registry.py`，集中声明策略 family、运行入口、方向偏好、参考线标题等
  - launcher / backtest / engine / router 开始共用 schema / registry，不再靠大量 `if strategy_id == ...`
- 修复了新策略接入引发的启动崩溃问题，并补充了启动烟测、策略切换回归和运行路由测试
- 回测说明、参数矩阵、标题文案、方向偏好等逻辑开始按 runtime family 统一分流，减少主程序与具体策略的强耦合
- 启动区与回测区补充了轻量风险金参考提示：
  - 现在不再主打“最小下单门槛动态估算”，而是直接显示基于历史回测整理的 `回测参考`
  - 当前先覆盖 `EMA55 斜率做空` 与 `EMA 动态委托做多`
  - 文案口径统一为 `建议 XXU，最佳 YYU`；其中 `建议` 偏实用，`最佳` 偏更稳覆盖
- 新增一批 BTC 研究脚本与报告产物：
  - `S089` 日线 EMA 对比
  - `S096/S097` 距离确认、最小距离窗口、远距入场提前保护、亏损形态、保护后再入场
  - 对应结果已在 `reports/` 下沉淀为 `latest` 报告与时间戳产物
- 新增最佳参数组合与策略实验脚本：
  - 最佳参数组合包改成 `4 多 + 4 空`
  - 新增 `best_long_trigger_r_experiment`，对比多头策略不同 `首档触发R`
  - 新增 `best_short_line_experiment`，对比空头策略不同均线口径
  - 新增 `best_parameter_bundle_overall`，汇总整组组合包的总体表现
  - 新增 `S140-S160` 策略分析报告脚本
- 新增一批 BTC 多头复盘脚本：
  - `btc_long_5_software_results_analysis`
  - `btc_long_three_config_full_compare`
  - `r001_r003_local_full_compare`
- 新增 `btc_dynamic_long_ma50_vs_ema55_matrix`：
  - 用来对比 BTC 动态委托做多里 `MA50` vs `EMA55` 作为趋势/入场参考线的矩阵结果
- 最佳参数组合包说明文档扩写：
  - 新增策略设计思路
  - 新增动态保护 R 口径说明
  - 新增完整参数 JSON 展示
  - 新增文档末尾更新日志
- 最佳参数组合包说明继续升级：
  - 新增字段级说明
  - 新增动态保护规则口径解释
  - 组合包文档更适合作为长期参数手册回看
- 最佳参数组合包导入体验补了一步“逐条风险金可调”：
  - 导入策略组合弹窗现在会为每条策略显示单独的 `Risk`
  - 默认带出组合包里原始 `risk_amount`
  - 导入前可以按策略分别改风险金，不需要整包统一一个数
  - 自动启动和“只回填首条到启动区”两条导入路径都会优先使用这次输入的风险金
  - 如果某条策略手动填了风险金，会覆盖原固定数量映射，回到风险金模式
- 最佳参数组合包这轮还补了“分层实盘试跑风险金”口径：
  - 组合包内部继续保留统一 `100U` 回测统计口径
  - 但导入实盘试跑时，已经内置 `BTC 20/10`、`ETH 12/8`、`SOL 4/6`、`DOGE 4/6` 的多空分层风险金映射
  - 文档说明里也同步加入了“初期为什么不要所有币一把梭同额度”的解释
- `SOL / DOGE` 动态委托做多模板又做了一轮小定稿：
  - `SOL` 做多从旧的 `7R 锁 1R` 收回到 `5R 锁 1R`
  - `DOGE` 做多主候选从先前误推的 `S652` 更正回 `S653`
  - `DOGE` 做多默认 `保本触发R` 也回到 `2R`
- 多币种市场早报邮件开始带“观点 + 最近复盘”：
  - 邮件正文和 HTML 现在除了强弱排序，还会给出每个币的明确观点
  - 还会附上最近多封邮件的本地回放命中率、最高/最低命中币种、以及“若只做一笔”的提示
  - 早报图表对 `1H / 4H / 1D` 会优先复用本地 K 线缓存，只对 `1W` 直接拉取
- 新增一条“邮件观点有效性验证”链路：
  - 新增 `okx_quant/analysis_email_validation.py`
  - 支持把历史多币种早报邮件按 `4 / 12 / 24 / 72h` 窗口做回放验证
  - 会落地 `JSON / CSV / Markdown` 三种验证结果，方便回看“哪些邮件观点真的有效”
- 五币日线过滤操作包继续做成“配置即文档”：
  - `build_five_coin_daily_filter_operation_pack.py` 现在会根据真实 `StrategyConfig` 自动生成小时摘要、日线摘要和动态保护说明
  - 操作手册和 metadata 不再依赖手写静态文案，降低 bundle 参数变了但手册忘同步的风险
- 实盘轮询链路补了三项轻量扩容优化：
  - 默认轮询间隔从 `3s` 调整为 `10s`
  - 新增 `market_data_hub`，同进程内相同 `instId + bar` 的 K 线共享读取
  - 触发价优先走 `公共 WS ticker`，订单状态优先走 `私有 WS orders`，失败时自动回退 `REST`

主应用代码位于 [okx_quant](/D:/qqokx/okx_quant)，研究与统计相关代码位于 [research](/D:/qqokx/research)、[stats](/D:/qqokx/stats)、[export](/D:/qqokx/export)。

## 目录结构

```text
qqokx/
├─ main.py                  # 桌面应用入口
├─ okx_quant/               # 主应用、交易引擎、回测、UI
├─ research/                # 研究流水线与分析素材
├─ stats/                   # 统计与指标计算
├─ export/                  # 报告与 CSV/HTML 导出
├─ scripts/                 # 打包、诊断、研究与批量执行脚本
├─ tests/                   # 自动化测试
└─ dist/                    # 打包输出
```

## 环境要求

- Python `3.11+`
- `numpy`、`pandas`
- Windows 桌面环境优先

依赖以 [pyproject.toml](/D:/qqokx/pyproject.toml) 为准，推荐使用虚拟环境安装：

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -e .
```

如果希望按 `requirements.txt` 安装，也可以执行：

```powershell
pip install -r requirements.txt
```

## 启动方式

默认启动：

```powershell
python main.py
```

指定共享数据目录启动：

```powershell
python main.py --data-dir D:\qqokx_data
```

也可以通过环境变量指定数据目录：

```powershell
$env:QQOKX_DATA_DIR = "D:\qqokx_data"
python main.py
```

应用入口位于 [main.py](/D:/qqokx/main.py)，数据目录逻辑位于 [okx_quant/app_paths.py](/D:/qqokx/okx_quant/app_paths.py)。

## 网络代理设置

Qt 终端在「API 与通知设置」的「网络代理」区域配置；原工作台可从「设置 → 网络代理设置」打开。

- **不代理**：交易接口与行情直接连接，忽略系统代理。
- **跟随系统代理**（默认）：沿用 Windows 或环境变量代理，并保留系统代理绕过规则。
- **自定义 HTTP 代理地址**：例如 `http://127.0.0.1:10808`，也支持 `http://用户名:密码@主机:端口`；HTTPS 与 WebSocket 使用 HTTP CONNECT，忽略系统代理绕过规则。自定义代理失败时不会自动切换为直连。

代理设置适用于 OKX REST、公共/私有/算法单/K线 WebSocket，以及 Deribit REST；SMTP 邮件保持独立连接。所有 API 配置共用同一数据目录的 `config/network_proxy.json`，代理地址使用现有 Windows DPAPI 机制保存。

保存后重启所有 QQOKX 窗口生效，保存本身不会切断运行中的连接或重发交易请求。自定义代理需要项目依赖的 `websockets >= 15`；请使用项目启动脚本或 `.venv`。此设置连接已有代理服务，不会在香港服务器安装代理。

## 实盘运行建议

当前策略引擎仍然是“多会话 + 定时轮询”的架构，但已经补上了共享行情与 WS 优先的轻量优化，适合中低频实盘。

- 默认轮询：新建策略和保护任务默认 `poll_seconds=10`
- K 线读取：相同 `instId + bar` 在同一进程内共享
- 触发价读取：优先 `公共 WS ticker`，失败时回退 `REST`
- 订单状态：优先 `私有 WS orders`，失败时回退 `REST`
- 持仓 / 账户概览：优先 `私有 WS positions/account`，失败时回退 `REST`

对 `2核 2G` 服务器的建议边界：

- `2 套 API + 1H + 20` 个左右 session：可作为推荐起步规模
- `5 套 API + 5 币种 + 1H + 多空`：可以尝试，但建议先灰度放量
- 再叠加一整套独立 `4H` session：不建议直接在 `2核 2G` 上长期运行

如果是 `1H` 主策略带 `4H` 过滤，而不是再额外开一套完整 `4H` 会话，资源压力会更小一些。

## 数据目录

运行期数据默认放在代码目录同级的 `qqokx_data/` 中，便于代码升级时保留配置与历史状态。

典型结构如下：

- `config/`：API 凭证、用户设置、通知配置
- `cache/`：K 线缓存、Deribit 波动率缓存
- `state/`：策略状态、回测历史、Smart Order 任务、可恢复会话注册表
- `logs/`：运行日志与策略日志
- `reports/`：研究导出、分析报告、实盘导出

兼容迁移规则：

- 首次启动会尝试迁移旧版 `.okx_quant_*` 文件以及原有 `logs/`、`reports/`
- 升级时建议只替换代码目录，保留原 `qqokx_data/`

升级恢复说明：

- 程序关闭或升级重启后，空闲中的策略会话会优先按可恢复注册表自动拉起
- `等待信号` / `signal_only` 这类未持仓的监听任务，重启后会继续恢复监听
- 已有持仓或未完成挂单的会话，仅在当前模式支持安全接管时才自动恢复
- 不满足安全接管条件的会话不会强行恢复持仓监控，避免升级后误接管

## API 与通知配置

应用支持保存多套 API 凭证 profile，并在界面里按 profile 切换使用。

邮件通知仍然使用一套全局 SMTP / 收件人配置，但现在可以额外给每个 API profile 单独指定“发件邮箱”覆盖：

- 全局 `发件邮箱` 继续作为默认值
- `当前 API 专属发件邮箱` 只对当前选中的 API profile 生效
- 留空时自动回退到全局 `发件邮箱`
- 重命名或删除 API profile 时，对应的专属发件邮箱映射也会同步调整

相关配置会保存在 `qqokx_data/config/` 下的用户设置中，便于升级后继续沿用。

## 核心模块

### 策略与交易

- [okx_quant/engine.py](/D:/qqokx/okx_quant/engine.py)：策略执行与交易主引擎
- [okx_quant/engine_strategy_router.py](/D:/qqokx/okx_quant/engine_strategy_router.py)：实盘策略运行路由，按 runtime registry 选择 signal/local/exchange 入口
- [okx_quant/ui_strategy_sessions.py](/D:/qqokx/okx_quant/ui_strategy_sessions.py)：策略会话管理界面
- [okx_quant/ui_positions.py](/D:/qqokx/okx_quant/ui_positions.py)：账户持仓、历史成交、历史仓位与持仓 WS 缓存状态展示
- [okx_quant/smart_order.py](/D:/qqokx/okx_quant/smart_order.py)：Smart Order 任务执行
- [okx_quant/trader_desk.py](/D:/qqokx/okx_quant/trader_desk.py)：交易台能力
- [okx_quant/strategy_ui_schema.py](/D:/qqokx/okx_quant/strategy_ui_schema.py)：策略 UI schema，负责默认值、控件显示隐藏、强制行为
- [okx_quant/strategy_runtime_registry.py](/D:/qqokx/okx_quant/strategy_runtime_registry.py)：策略 runtime registry，负责 family、执行入口、方向偏好、标题 helper
- [okx_quant/strategies/ema55_slope_short.py](/D:/qqokx/okx_quant/strategies/ema55_slope_short.py)：EMA55 斜率做空信号逻辑
- [okx_quant/arbitrage_ui.py](/D:/qqokx/okx_quant/arbitrage_ui.py)：现货套利窗口，包含机会扫描、套利开仓/平仓、交割合约移仓、持仓配对平仓、K 线图表与 API 切换
- [okx_quant/arbitrage/arbitrage_manager.py](/D:/qqokx/okx_quant/arbitrage/arbitrage_manager.py)：套利扫描、开平仓、自动监控总入口
- [okx_quant/arbitrage/arbitrage_executor.py](/D:/qqokx/okx_quant/arbitrage/arbitrage_executor.py)：套利开仓/平仓执行、部分平仓与成交回报校验
- [okx_quant/arbitrage/arbitrage_scanner.py](/D:/qqokx/okx_quant/arbitrage/arbitrage_scanner.py)：现货 vs 永续 / 交割扫描、年化比较与类型标签生成
- [okx_quant/okx_private_ws.py](/D:/qqokx/okx_quant/okx_private_ws.py)：OKX 私有 WebSocket 缓存层，当前用于订单、持仓、账户状态加速
- [okx_quant/okx_public_ws.py](/D:/qqokx/okx_quant/okx_public_ws.py)：OKX 公共 WebSocket 行情缓存层，当前用于本地现货套利窗口双盘口实时刷新

### 回测与研究

- [okx_quant/backtest.py](/D:/qqokx/okx_quant/backtest.py)：回测核心逻辑，当前已统一支持 `nR 保本`、纯本地回测、四段动态保护，以及可配置的 `dynamic_protection_rules`
- [okx_quant/backtest_ui.py](/D:/qqokx/okx_quant/backtest_ui.py)：回测界面，当前已支持动态保护规则编辑、运行编号/归档编号区分、以及新的回测 K 线图交互
- [okx_quant/backtest_audit.py](/D:/qqokx/okx_quant/backtest_audit.py)：回测审计导出，当前已改成流式 CSV 写出
- [okx_quant/candle_store.py](/D:/qqokx/okx_quant/candle_store.py)：本地 K 线存储，当前已支持查询缓存根数与时间覆盖范围，以及过期未确认 K 线自动转确认
- [okx_quant/strategy_symbol_defaults.py](/D:/qqokx/okx_quant/strategy_symbol_defaults.py)：分币种策略默认模板，当前已固化 `v0.6.95` 的多头/空头独立参数
- [okx_quant/multi_coin_market_digest.py](/D:/qqokx/okx_quant/multi_coin_market_digest.py)：多币种市场早报，当前已支持“明确观点 + 最近复盘命中率”邮件内容
- [okx_quant/analysis_email_validation.py](/D:/qqokx/okx_quant/analysis_email_validation.py)：多币种早报邮件的历史观点回放验证与汇总导出
- [reports/ema55_slope_short_research_report.html](/D:/qqokx/reports/ema55_slope_short_research_report.html)：EMA55 斜率做空研究报告（HTML）
- [scripts/run_ema55_slope_short_research_report.py](/D:/qqokx/scripts/run_ema55_slope_short_research_report.py)：EMA55 斜率做空研究复跑脚本
- [okx_quant/btc_market_analyzer.py](/D:/qqokx/okx_quant/btc_market_analyzer.py)：BTC 市场研究分析
- [okx_quant/btc_research_workbench_ui.py](/D:/qqokx/okx_quant/btc_research_workbench_ui.py)：BTC 研究工作台

### 波动率与期权

- [okx_quant/deribit_volatility_monitor.py](/D:/qqokx/okx_quant/deribit_volatility_monitor.py)：波动率监控
- [okx_quant/option_strategy.py](/D:/qqokx/okx_quant/option_strategy.py)：期权策略计算
- [okx_quant/option_roll.py](/D:/qqokx/okx_quant/option_roll.py)：期权展期建议
- [okx_quant/position_protection.py](/D:/qqokx/okx_quant/position_protection.py)：期权保护

## 常用脚本

[scripts](/D:/qqokx/scripts) 目录下保留了常用工具：

- `scripts/release_one_click.ps1`：一键发版
- `scripts/release_one_click.bat`：Windows 命令行发版入口
- `scripts/build_server_package.py`：打包
- `scripts/run_moni_arbitrage_smoke.py`：`moni/demo` 账户现货套利冒烟测试脚本
- `scripts/run_btc_market_analysis.py`：BTC 研究分析入口
- `scripts/generate_comprehensive_backtest_report.py`：综合回测报告生成
- `scripts/check_local_candle_gaps.py`：本地 K 线缺口检查
- `scripts/fill_local_candle_gaps.py`：本地 K 线缺口补齐
- `scripts/run_ema55_slope_short_research_report.py`：EMA55 斜率做空研究报告复跑
- `scripts/run_btc_s089_daily_ema_compare_report.py`：BTC `S089` 日线 EMA 对比报告
- `scripts/research_btc_s096_s097_distance_confirmation_compare.py`：`S096/S097` 距离确认对比研究
- `scripts/research_btc_s096_s097_min_distance_window_report.py`：`S096/S097` 最小距离窗口研究
- `scripts/research_btc_s097_far_entry_early_protection_report.py`：`S097` 远距入场提前保护研究
- `scripts/research_btc_s097_loss_archetype_report.py`：`S097` 亏损形态归因研究
- `scripts/research_btc_s097_protective_reentry_report.py`：`S097` 保护后再入场研究
- `scripts/build_best_parameter_bundle.py`：生成最佳参数组合包与对应 HTML 说明
- `scripts/run_best_long_trigger_r_experiment.py`：最佳多头组合的 `首档触发R` 对比实验
- `scripts/run_best_short_line_experiment.py`：最佳空头组合的均线类型 / 周期对比实验
- `scripts/run_best_parameter_bundle_overall_report.py`：最佳参数组合包整体表现汇总
- `scripts/generate_s140_s160_strategy_analysis.py`：`S140-S160` 策略分析报告
- `scripts/generate_btc_long_5_software_analysis.py`：BTC 多头最近 5 组软件回测结果分析
- `scripts/run_btc_long_three_config_full_compare.py`：BTC 多头 3 套配置全量对比
- `scripts/run_r001_r003_local_full_compare_report.py`：`R001-R003` 本地全量重跑对比报告
- `scripts/run_btc_dynamic_long_ma50_vs_ema55_matrix.py`：BTC 动态委托做多 `MA50 vs EMA55` 参数矩阵对比
- `scripts/run_eth_dynamic_long_template_refine_ema55.py`：ETH 动态委托做多模板打磨
- `scripts/run_eth_sol_doge_dynamic_long_template_refine.py`：ETH / SOL / DOGE 动态委托做多模板联合打磨
- `scripts/run_sol_slope_short_refine.py`：SOL 斜率做空模板打磨
- `scripts/run_doge_slope_short_refine.py`：DOGE 斜率做空模板打磨
- `scripts/run_multi_coin_email_validation.py`：多币种市场早报邮件历史观点验证
- `scripts/generate_doge_dynamic_long_s652_s655_review.py`：DOGE 动态做多 `S652-S655` 复核
- `scripts/run_sol_dynamic_long_lock5_validation.py`：SOL 动态做多 `5R 锁 1R` 验证
- `scripts/run_sol_dynamic_long_s656_followup.py`：SOL 动态做多 `S656` 跟进实验

## 现货套利快速上手

适合第一次使用现货套利窗口时快速走通主流程：

1. 启动主程序后，打开“现货套利”窗口，并先在顶部切换好 `API profile` 与 `实盘 / 模拟盘`。
2. 在“机会扫描”页勾选 `永续` 或 `交割`，按需要选择 `币种`、排序列，然后点击“立即扫描”查看机会列表。
3. 在“套利开仓”页填写：
   - `币种`：例如 `BTC`
   - `衍生品`：例如 `BTC-USD-260925` 或 `BTC-USDT-SWAP`
   - `投入数量`：支持按 `币数 / USDT / 合约张数`
   - `触发方式`：默认 `绝对价差触发`
   - `开仓绝对价差 >`：价差扩大到阈值以上时开仓
   - `平仓绝对价差 <`：价差收敛到阈值以下时平仓
4. 先点“刷新预览”确认现货腿、合约腿和名义价值，再根据需要选择：
   - “立即开仓”：手动执行一次
   - “启动自动开仓”：按设定价差持续监控并触发
   - `分批次数 / 每批张数`：开仓会先换算总合约张数，再按这里拆批执行
   - `双腿执行`：支持 `双腿吃单`、`现货挂单/合约吃单`、`合约挂单/现货吃单`
   - `挂单等待 / 追单次数`：只在挂单腿 + 吃单腿模式下生效
5. 开仓后可在“套利平仓”页基于套利账本做平仓；如果仓位不是本工具开的，去“持仓配对平仓”页，直接从当前账户持仓里选择 `现货腿 + 交割/永续腿` 配对平仓。
   - `套利平仓` 现在也支持 `分批次数 / 每批张数`，会按你这次要平的总张数拆批执行
6. “持仓配对平仓”支持手动平仓，也支持设置 `绝对价差 < 阈值` 自动平仓；还可以配置 `分批次数 / 每批张数 / 执行方式 / 挂单等待 / 追单次数`。
7. “交割移仓”页可以基于已有交割合约套利持仓，把旧交割合约回补掉，再开出更远的交割合约；现货腿不动，支持 `分批次数 / 每批张数 / 双腿吃单 / 一腿挂单一腿吃单`。
8. “套利开仓 / 套利平仓 / 持仓配对平仓 / 交割移仓”都带双盘口，优先走 `公共 WS` 实时刷新，拿不到时会自动回退 `REST`。
9. `自动开仓 / 自动平仓 / 自动配对平仓` 的价差判断现在也会优先使用 `公共 WS` 缓存行情，再回退到 `REST`。
10. 如果想观察两条腿走势，可在“套利图表”页加载 `现货 K 线`、`衍生品 K 线` 和 `绝对价差 K 线`。

更详细的字段说明和演示请直接打开 [reports/arbitrage_user_guide.html](/D:/qqokx/reports/arbitrage_user_guide.html)。

## 测试

运行全部测试：

```powershell
python -m pytest
```

常见模块测试示例：

```powershell
python -m pytest tests/test_strategy_engine.py
python -m pytest tests/test_smart_order.py
python -m pytest tests/test_trader_desk.py
python -m pytest tests/test_backtest.py
```

如果这次改动涉及：

- 现货套利
- OKX 私有 WebSocket
- 持仓 / 会话状态展示

建议额外执行：

```powershell
python -m unittest tests.test_okx_client_orders tests.test_engine_retry_policy tests.test_market_data_hub tests.test_arbitrage tests.test_position_protection -v
python -m py_compile D:\qqokx\okx_quant\arbitrage_ui.py D:\qqokx\okx_quant\okx_client.py D:\qqokx\okx_quant\engine_retry_policy.py D:\qqokx\okx_quant\market_data_hub.py D:\qqokx\okx_quant\ui_positions.py D:\qqokx\okx_quant\ui_strategy_sessions.py
```

测试文件位于 [tests](/D:/qqokx/tests)。

## 环境变量

仓库提供了示例文件 [.env.example](/D:/qqokx/.env.example) 用于对齐配置项。当前程序不会自动加载项目根目录 `.env`，请使用系统环境变量或在启动终端中显式设置。

弱网或 VPN 环境下，可通过以下变量调整 OKX 读请求重试：

| 变量 | 默认示例值 | 说明 |
| --- | --- | --- |
| `QQOKX_READ_RETRY_ATTEMPTS` | `16` | 最大重试次数 |
| `QQOKX_READ_RETRY_BASE_DELAY_SECONDS` | `1.5` | 初始退避秒数 |
| `QQOKX_READ_RETRY_MAX_DELAY_SECONDS` | `24` | 最大退避秒数 |
| `QQOKX_PRIVATE_WS_ENABLED` | `1` | 是否启用 OKX 私有 WebSocket 加速订单/持仓/账户状态；设为 `0` 时完全回退 REST |
| `QQOKX_PUBLIC_WS_ENABLED` | `1` | 是否启用 OKX 公共 WebSocket 加速本地套利窗口盘口；设为 `0` 时回退 REST 轮询 |

当前推荐架构是：

- `1H` 级主策略、K 线驱动、普通扫描：继续使用 `REST`
- `订单状态 / 成交回报 / 持仓变化`：优先使用 `私有 WS`
- `触发价 / 公共 ticker / 本地现货套利窗口盘口`：优先使用 `公共 WS`，失败时自动回退 `REST`
- `同一币种同一周期 K 线`：优先使用进程内共享 `market_data_hub`，底层仍按需回退 `REST`

这样可以尽量减少服务器端复杂度，同时把最有价值的“交易后状态”先提速。

PowerShell 示例：

```powershell
$env:QQOKX_READ_RETRY_ATTEMPTS = "16"
$env:QQOKX_READ_RETRY_BASE_DELAY_SECONDS = "1.5"
$env:QQOKX_READ_RETRY_MAX_DELAY_SECONDS = "24"
python main.py
```

## 发版

常用方式：

```powershell
scripts\release_one_click.bat -DryRun
scripts\release_one_click.bat
```

常见参数：

- `-DryRun`：只预演
- `-Bump patch`：补丁版本
- `-Bump minor`：新增明显功能
- `-Bump major`：大版本切换
- `-SkipBuild`：跳过打包
- `-SkipPush`：只提交不推送

详细说明见 [发版协作约定.md](/D:/qqokx/发版协作约定.md) 和 [发版待打包清单.md](/D:/qqokx/发版待打包清单.md)。

## 相关文档

需要查看更细的业务说明、研究记录或协作文档时，可以从以下文件继续进入：

- [reports/arbitrage_user_guide.html](/D:/qqokx/reports/arbitrage_user_guide.html)
  ：现货套利使用说明，包含各填写框解释与开仓/平仓/持仓配对平仓演示
- [reports/arbitrage_moni_test_report.html](/D:/qqokx/reports/arbitrage_moni_test_report.html)
  ：`moni/demo` 账户真实测试报告，记录机会扫描、套利开仓、套利平仓与持仓配对平仓验证结果
- [reports/server_upgrade_checklist.html](/D:/qqokx/reports/server_upgrade_checklist.html)
  ：服务器升级操作清单，适合按实盘环境灰度启用私有 WS 加速
- [软件开发指南.md](/D:/qqokx/软件开发指南.md)
  ：开发维护说明，已补充策略 schema / runtime registry、EMA55 斜率做空、回测与 UI 接入约定
- [版本开发日志_v0.6.88.md](/D:/qqokx/版本开发日志_v0.6.88.md)
  ：本轮版本开发日志，归档 EMA55 策略、研究报告、B 方案结构重构与验证结果
- [reports/strategy_ui_schema_b_impl.md](/D:/qqokx/reports/strategy_ui_schema_b_impl.md)
  ：B 方案实施说明，记录 schema / registry 这一轮已经解掉的耦合和剩余尾项
- [reports/strategy_isolation_plan.md](/D:/qqokx/reports/strategy_isolation_plan.md)
  ：“新策略与主程序解耦”设计方案与推进顺序
- [线程工作流模板.md](/D:/qqokx/线程工作流模板.md)
- [docs/archive/自动通道系统_v1_产品需求与技术路线.md](/D:/qqokx/docs/archive/自动通道系统_v1_产品需求与技术路线.md)
- [docs/archive/BTC研究工作台开发记录.md](/D:/qqokx/docs/archive/BTC研究工作台开发记录.md)
- [docs/archive/交易员晨会解读.md](/D:/qqokx/docs/archive/交易员晨会解读.md)
