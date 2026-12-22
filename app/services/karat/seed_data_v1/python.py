"""Python exercises for data quality, reconciliation and temporal pipelines."""

from .common import discussion, python_part, question_set

SURVEY = question_set(
    "survey",
    "junior",
    "Customer Feedback and Net Promoter Scores",
    "客户问卷清洗与净推荐值",
    "Validate raw survey responses, form rating bands and compare channels with enough responses.",
    "校验原始问卷，按评分分组，计算达到样本量门槛的渠道净推荐值。",
    [
        discussion(
            "Survey selection bias",
            "问卷选择偏差",
            "Only users who finish a purchase see the survey. Can its score represent all visitors? How would you improve coverage?",
            "只有完成购买的用户能看到问卷。评分能代表所有访客吗？如何提高覆盖面？",
            [
                "Buyers differ from users who abandon the flow.",
                "Sample across visitor segments and record invitations.",
                "Compare response rates by segment.",
            ],
            "How would you avoid repeatedly surveying frequent buyers?",
        ),
        discussion(
            "Missing ratings versus zero",
            "缺失值和零分",
            "An import fills missing ratings with zero. Why might a score fall even if customer sentiment is stable?",
            "导入程序把缺失评分填成零。为什么用户感受没变化，指标却可能降低？",
            [
                "Zero is an actual negative response.",
                "Exclude missing scores from the metric and track their rate separately.",
                "Compare raw and imported score distributions.",
            ],
            "How would you repair the historic series?",
        ),
        discussion(
            "Small channel samples",
            "小样本渠道比较",
            "A new channel has three perfect reviews while an established one averages nine across 5,000 reviews. How would you present them?",
            "新渠道只有三条满分评价，成熟渠道有五千条评价且平均九分。你会如何展示？",
            [
                "Show counts and uncertainty alongside the point estimate.",
                "Use an agreed minimum sample rule.",
                "Compare equivalent time windows.",
            ],
            "How would you explain a channel below the reporting threshold?",
        ),
    ],
    [
        python_part(
            title="Normalize survey rows",
            zh="规范问卷记录",
            prompt="Each row is `[channel, score]`. The channel is a string or None. Strip surrounding whitespace and lowercase it. Drop blank or absent channels. Keep only integer scores from 0 through 10, excluding booleans, floats and numeric strings. Return new `[channel, score]` pairs in original order. Preserve duplicates.",
            prompt_zh="每行是 `[channel, score]`。渠道是字符串或 None。去掉渠道两端空白并转小写，丢弃缺失或清洗后为空的渠道。只接受 0 至 10 的整数评分，不接受布尔值、浮点数或数字字符串。按原顺序返回新的 `[channel, score]` 列表，保留重复行。",
            term=(
                "Normalization",
                "Represent equivalent labels consistently.",
                "规范化",
                "统一语义相同的标签写法。",
            ),
            reference="""
                def clean_ratings(rows: list[list]) -> list[list]:
                    out = []
                    for channel, score in rows:
                        label = (channel or "").strip().lower()
                        if label and type(score) is int and 0 <= score <= 10:
                            out.append([label, score])
                    return out
            """,
            defects=[
                (
                    "type(score) is int",
                    "isinstance(score, int)",
                    "Python booleans are not valid survey ratings.",
                ),
                ("0 <= score", "0 < score", "A zero is a valid response."),
            ],
            hints=[
                ("Normalize labels first.", "先规范渠道名。"),
                ("Check the type before the range.", "先检查类型，再判断取值范围。"),
                ("Use an exact integer type check to exclude bool.", "用精确的整数类型判断排除布尔值。"),
            ],
            tests=[
                (
                    "boundaries",
                    [[[" Web ", 0], ["WEB", 10], ["app", True], ["  ", 8]]],
                    [["web", 0], ["web", 10]],
                ),
                ("skip_invalid", [[[None, 7], ["SMS", "9"], ["SMS", 8.0], ["app", 3]]], [["app", 3]]),
                (
                    "repeat_and_range",
                    [[["A", -1], ["B", 11], [" C ", 5], ["C", 5], ["x", False]]],
                    [["c", 5], ["c", 5]],
                ),
                ("empty", [[]], []),
            ],
            complexity=("O(N)", "O(N)"),
        ),
        python_part(
            title="Count rating bands",
            zh="统计评分区间",
            prompt="Input rows are already clean `[channel, score]` pairs with integer scores 0–10. For each channel return `[detractors, passives, promoters]` counts in a dictionary. The bands are 0–6, 7–8 and 9–10 respectively. A missing band has count zero. Count repeated ratings separately.",
            prompt_zh="输入是清洗后的 `[channel, score]`，评分为 0 至 10 的整数。按渠道返回字典，值为 `[贬损者人数, 中立者人数, 推荐者人数]`，对应 0 至 6 分、7 至 8 分、9 至 10 分。没有人落入的区间记零，重复评分分别计数。",
            term=("Band", "A non-overlapping group of scores.", "分段", "彼此互斥的评分区间。"),
            reference="""
                def rating_bands(rows: list[list]) -> dict[str, list[int]]:
                    counts = {}
                    for channel, score in rows:
                        bands = counts.setdefault(channel, [0, 0, 0])
                        index = 0 if score <= 6 else 1 if score <= 8 else 2
                        bands[index] += 1
                    return counts
            """,
            defects=[
                ("score <= 6", "score < 6", "Six still belongs to the detractor band."),
                ("score <= 8", "score < 8", "Eight still belongs to the passive band."),
            ],
            hints=[
                ("Use one counter per band.", "每段用一个计数器。"),
                ("Each channel needs independent counters.", "各渠道计数器相互独立。"),
                ("Classify with two inclusive upper bounds.", "按两个含等号的上界依次判断。"),
            ],
            tests=[
                ("cut_points", [[["a", 6], ["a", 7], ["a", 8], ["a", 9]]], {"a": [1, 2, 1]}),
                ("two_channels", [[["x", 10], ["y", 0], ["x", 10]]], {"x": [0, 0, 2], "y": [1, 0, 0]}),
                ("all_corners", [[["c", 0], ["b", 8], ["b", 6], ["c", 9]]], {"c": [1, 0, 1], "b": [1, 1, 0]}),
                ("empty", [[]], {}),
            ],
            complexity=("O(N)", "O(C)"),
        ),
        python_part(
            title="Rank eligible channels",
            zh="按净推荐值排列达标渠道",
            prompt="Given `{channel: [detractors, passives, promoters]}` with nonnegative counts and a positive integer `minimum`, include channels with at least that many responses. Compute NPS as `100 * (promoters - detractors) / total`, including passives in total. Return `[channel, nps]` pairs rounded with Python `round(value, 1)`. Order by rounded score descending, then channel ascending.",
            prompt_zh="已知 `{渠道: [贬损者数, 中立者数, 推荐者数]}`，人数非负，`minimum` 是正整数。保留总人数至少为该门槛的渠道。净推荐值为 `100 * (推荐者数 - 贬损者数) / 总人数`，总人数包括中立者。用 Python `round(value, 1)` 保留一位小数，返回 `[渠道, 净推荐值]` 列表。按舍入后的分数降序、渠道名升序排列。",
            term=(
                "NPS",
                "Promoter share minus detractor share in percentage points.",
                "净推荐值",
                "推荐者占比减贬损者占比，以百分点表示。",
            ),
            reference="""
                def rank_channels(counts: dict, minimum: int) -> list[list]:
                    result = []
                    for channel, (bad, neutral, good) in counts.items():
                        total = bad + neutral + good
                        if total >= minimum:
                            result.append([channel, round(100 * (good - bad) / total, 1)])
                    return sorted(result, key=lambda row: (-row[1], row[0]))
            """,
            defects=[
                ("total >= minimum", "total > minimum", "Equality meets the reporting threshold."),
                ("(-row[1], row[0])", "(-row[1],)", "Channel name breaks score ties, not insertion order."),
            ],
            hints=[
                ("Sum all three bands.", "三类人数都要累加。"),
                ("Filter before dividing.", "先筛选再做除法。"),
                ("Use a two-field sort key after rounding.", "先舍入，再用两个字段排序。"),
            ],
            tests=[
                (
                    "inclusive",
                    [{"web": [1, 1, 1], "sms": [0, 1, 2], "app": [0, 0, 1]}, 3],
                    [["sms", 66.7], ["web", 0]],
                ),
                (
                    "tied",
                    [{"z": [0, 4, 0], "a": [1, 2, 1], "n": [3, 1, 0]}, 2],
                    [["a", 0], ["z", 0], ["n", -75]],
                ),
                ("zero", [{"x": [0, 0, 0]}, 1], []),
                ("all_negative", [{"b": [4, 2, 1], "a": [2, 1, 0]}, 3], [["b", -42.9], ["a", -66.7]]),
            ],
            complexity=("O(C log C)", "O(C)"),
        ),
    ],
)


BILLING = question_set(
    "remittance",
    "junior",
    "Invoice Settlement and Payment Reconciliation",
    "发票结算与回款对账",
    "Aggregate signed cash movements, reconcile two extracts and prioritize collections.",
    "汇总带符号的收退款流水，核对发票与回款明细，按逾期风险排列催收任务。",
    [
        discussion(
            "Reconciling two exports",
            "核对两份导出文件",
            "The bank export and the invoice system agree on total cash but disagree on paid invoice count. What do you check?",
            "银行流水和开票系统的回款总额一致，但已付发票数量不同。你检查哪些内容？",
            [
                "Align cutoffs, settlement states and currency.",
                "Group installments to invoice grain.",
                "Find unmatched keys on both sides.",
            ],
            "How could offsetting errors hide in the grand total?",
        ),
        discussion(
            "Leading zeros in identifiers",
            "编号的前导零",
            "A spreadsheet drops the zeros from invoice 0012 and merges it with 12. How do you prevent and detect this?",
            "表格把发票 0012 的前导零删掉，与 12 合并了。怎样预防和发现？",
            [
                "Treat identifiers as text at import and export.",
                "Compare distinct counts and validate format before joining.",
                "Recover originals from the source, not guessed padding.",
            ],
            "What if different issuers reuse invoice numbers?",
        ),
        discussion(
            "Refund posting dates",
            "退款入账日期",
            "A refund arrives after the monthly books close. How would you distinguish net cash this month from original invoice profitability?",
            "退款在月结后才发生。怎样区分当月净现金流和原发票的最终收益？",
            [
                "Group cash by posting date.",
                "Link the refund back to the original invoice for lifetime economics.",
                "Preserve a traceable adjustment record.",
            ],
            "Which number should reconcile to this month's bank statement?",
        ),
    ],
    [
        python_part(
            title="Net cash per invoice",
            zh="计算发票净回款",
            prompt="Each payment row is `[invoice, kind, cents]` with a string ID and positive integer amount. Add `pay`, subtract `refund` and ignore `pending`. Rows are distinct transactions. Return a dictionary of net cents for every invoice with a posted transaction, including zero or negative totals. Keep invoice IDs as text.",
            prompt_zh="流水格式为 `[invoice, kind, cents]`，编号为字符串，金额为正整数，单位为分。`pay` 加款，`refund` 扣款，`pending` 忽略。各行代表独立交易。对至少有一笔已入账交易的发票，返回以原字符串编号为键、净回款金额为值的字典，保留零值和负值。",
            term=(
                "Posted",
                "A payment or refund recorded in the ledger.",
                "已入账",
                "已计入账本的付款或退款。",
            ),
            reference="""
                def net_cash(rows: list[list]) -> dict[str, int]:
                    net = {}
                    for invoice, kind, cents in rows:
                        if kind == "pending":
                            continue
                        delta = cents if kind == "pay" else -cents
                        net[invoice] = net.get(invoice, 0) + delta
                    return net
            """,
            defects=[("else -cents", "else cents", "A refund reduces cash rather than increasing it.")],
            hints=[
                ("Skip pending rows before creating a key.", "先跳过待处理流水，再创建键。"),
                ("Assign a sign to each amount.", "根据类型确定正负号。"),
                ("Accumulate against a default of zero.", "从零开始按发票累加。"),
            ],
            tests=[
                ("split", [[["01", "pay", 90], ["01", "refund", 20], ["1", "pay", 30]]], {"01": 70, "1": 30}),
                ("pending", [[["A", "pending", 10], ["B", "refund", 5]]], {"B": -5}),
                ("zero_net", [[["a", "pay", 4], ["a", "pay", 4], ["a", "refund", 8]]], {"a": 0}),
                ("empty", [[]], {}),
            ],
            complexity=("O(N)", "O(I)"),
        ),
        python_part(
            title="Find unmatched balances",
            zh="找出对账差异",
            prompt="Two dictionaries map string invoice IDs to integer cents. `billed` contains positive invoice amounts, `received` contains signed net cash. Treat missing amounts as zero. Return `[id, difference]` rows where `difference = received - billed` is nonzero, including payments with no invoice. Order by ID as text.",
            prompt_zh="两个字典的键是字符串发票编号，值为整数分。`billed` 是应收正金额，`received` 是可正可负的实收净额。缺失金额按 0 处理。返回差额不为零的 `[编号, 差额]` 列表，差额为实收减应收。包括查不到发票的回款，按编号的字符串顺序升序排列。",
            term=(
                "Orphan payment",
                "Cash recorded without a matching invoice.",
                "无归属回款",
                "没有对应发票的回款记录。",
            ),
            reference="""
                def reconcile(billed: dict, received: dict) -> list[list]:
                    out = []
                    for key in sorted(billed.keys() | received.keys()):
                        diff = received.get(key, 0) - billed.get(key, 0)
                        if diff != 0:
                            out.append([key, diff])
                    return out
            """,
            defects=[
                (
                    "billed.keys() | received.keys()",
                    "billed.keys() & received.keys()",
                    "Check the union of keys so one-sided records survive.",
                )
            ],
            hints=[
                ("Consider both unmatched directions.", "两边都可能有未匹配项。"),
                ("Form a union of IDs.", "取编号并集。"),
                ("Subtract with zero defaults before filtering.", "缺失补零，先相减再筛选。"),
            ],
            tests=[
                ("both_sides", [{"A": 50, "C": 90}, {"B": 10, "C": 90}], [["A", -50], ["B", 10]]),
                ("partial", [{"9": 10, "10": 20}, {"9": 9, "10": 30}], [["10", 10], ["9", -1]]),
                ("negative_cash", [{"w": 50}, {"w": -5, "x": 0}], [["w", -55]]),
                ("no_entries", [{}, {}], []),
            ],
            complexity=("O(I log I)", "O(I)"),
        ),
        python_part(
            title="Collections queue",
            zh="生成催收队列",
            prompt="Each invoice is `[id, due_day, billed_cents]` with a unique text ID. `cash` maps IDs to signed net cents, default zero. Return only invoices strictly overdue on integer day `today` with a positive unpaid balance. Output `[id, days_late, unpaid_cents]`, oldest first, then larger balance first, then ID ascending. Ignore unknown cash keys.",
            prompt_zh="发票为 `[编号, 到期日, 应收分]`，编号是唯一字符串。`cash` 为按编号汇总的实收净额，可负，缺失视为零。只返回在整数日 `today` 已严格逾期且欠款为正的发票。输出 `[编号, 逾期天数, 欠款分]`，按逾期天数降序、欠款降序、编号升序排列。忽略无法匹配发票的回款。",
            term=(
                "Aging",
                "How long a balance has been past due.",
                "逾期账龄",
                "从到期日至观察日经过的逾期天数。",
            ),
            reference="""
                def collections_queue(invoices: list[list], cash: dict, today: int) -> list[list]:
                    queue = []
                    for key, due, amount in invoices:
                        unpaid = amount - cash.get(key, 0)
                        if due < today and unpaid > 0:
                            queue.append([key, today - due, unpaid])
                    return sorted(queue, key=lambda r: (-r[1], -r[2], r[0]))
            """,
            defects=[
                ("due < today", "due <= today", "An invoice due today is not overdue."),
                ("-r[1], -r[2]", "-r[2], -r[1]", "Age has higher priority than amount."),
            ],
            hints=[
                ("Drive the scan from invoices.", "从发票表出发。"),
                ("Separate balance and date checks.", "将余额和日期分别判断。"),
                ("Negate the two descending sort fields.", "把两个降序字段取负作为排序键。"),
            ],
            tests=[
                (
                    "age_first",
                    [[["a", 5, 50], ["b", 6, 80], ["c", 10, 99]], {"a": 30}, 10],
                    [["a", 5, 20], ["b", 4, 80]],
                ),
                (
                    "ties",
                    [[["z", 1, 10], ["a", 1, 10], ["c", 1, 15]], {}, 2],
                    [["c", 1, 15], ["a", 1, 10], ["z", 1, 10]],
                ),
                ("overpaid", [[["a", 1, 4], ["b", 0, 3], ["c", 4, 5]], {"a": 6, "b": 3, "d": 10}, 3], []),
                ("refund", [[["a", 0, 7]], {"a": -3}, 1], [["a", 1, 10]]),
            ],
            complexity=("O(I log I)", "O(I)"),
        ),
    ],
)


SENSORS = question_set(
    "cold-chain",
    "mid",
    "Cold Chain Sensor Windows and Outages",
    "冷链温度窗口与采集断档",
    "Aggregate readings into time windows, compress gaps and isolate sustained temperature breaches.",
    "将温度读数按时间分桶，压缩缺测区间，识别持续超温事件。",
    [
        discussion(
            "Sample versus time averages",
            "采样均值与时间加权均值",
            "Sensors send an extra reading whenever the temperature rises. Why could the daily average be biased? How would you estimate time above a limit?",
            "温度一升高，传感器就额外上报一次。日均温为什么可能有偏差？如何估计超温时长？",
            [
                "Frequent readings overweight rising periods.",
                "Weight values by time to the next sample under a stated interpolation rule.",
                "Cap long gaps and report unknown time.",
            ],
            "When would linear interpolation be inappropriate?",
        ),
        discussion(
            "Silent sensors",
            "沉默设备的监控",
            "The daily report shows zero alarms but a warehouse lost connectivity overnight. What monitoring would catch this?",
            "日报显示零告警，但一座仓库整夜断网。怎样让监控发现这种情况？",
            [
                "Compare active sensors with the expected inventory.",
                "Track last-seen times and expected sampling cadence.",
                "Distinguish missing observations from compliant temperatures.",
            ],
            "How would you handle devices under scheduled maintenance?",
        ),
        discussion(
            "Telemetry replay",
            "遥测数据补传",
            "A vehicle uploads four hours of buffered readings when it reaches a depot. How do you keep live alerts and historical compliance consistent?",
            "车辆回库后集中上传四小时的缓存读数，如何兼顾实时告警与历史合规统计？",
            [
                "Store event time separately from ingest time.",
                "Replay only affected windows using stable reading IDs.",
                "Route retrospective breaches separately from live pages.",
            ],
            "Which historical windows may depend on the newly arrived readings?",
        ),
    ],
    [
        python_part(
            title="Windowed sensor means",
            zh="分桶计算传感器均温",
            prompt="Unordered readings are `[sensor, minute, temperature]` with string IDs, nonnegative integer minutes and integer temperatures. For positive integer `width`, buckets start at multiples of width and exclude the right endpoint. Average all readings, including repeats, in each nonempty sensor bucket. Return `[sensor, start, mean]` sorted by sensor then start. Use Python `round(mean, 2)`.",
            prompt_zh="无序读数为 `[设备, 分钟, 温度]`，设备为字符串，分钟为非负整数，温度为整数。正整数 `width` 指定桶宽，桶从其整数倍开始，左闭右开。按设备和桶计算所有读数的均值，重复读数也计入。只返回非空桶 `[设备, 起始分钟, 均温]`，按设备、起始分钟升序。使用 Python `round(mean, 2)`。",
            term=(
                "Tumbling windows",
                "Adjacent fixed-width time buckets.",
                "滚动窗口",
                "固定宽度且互不重叠的时间区间。",
            ),
            reference="""
                def bucket_means(readings: list[list], width: int) -> list[list]:
                    buckets = {}
                    for sensor, minute, temp in readings:
                        start = minute // width * width
                        stats = buckets.setdefault((sensor, start), [0, 0])
                        stats[0] += temp
                        stats[1] += 1
                    return [[s, t, round(total / count, 2)]
                            for (s, t), (total, count) in sorted(buckets.items())]
            """,
            defects=[
                (
                    "minute // width",
                    "(minute + 1) // width",
                    "The minute immediately before a boundary stays in the prior bucket.",
                )
            ],
            hints=[
                ("Find the left edge using floor division.", "用整除得到左端点。"),
                ("Use a compound key.", "设备与时间组成联合键。"),
                ("Keep a sum and count before rounding.", "先保留总和和计数，最后舍入。"),
            ],
            tests=[
                (
                    "boundary",
                    [[["B", 5, 1], ["A", 5, 10], ["A", 4, 2], ["A", 0, 0]], 5],
                    [["A", 0, 1], ["A", 5, 10], ["B", 5, 1]],
                ),
                ("negative", [[["x", 1, -3], ["x", 1, -3], ["x", 2, 1]], 4], [["x", 0, -1.67]]),
                ("single_minute", [[["s", 20, 0], ["s", 2, -1]], 1], [["s", 2, -1], ["s", 20, 0]]),
                ("empty", [[], 3], []),
            ],
            complexity=("O(N + B log B)", "O(B)"),
        ),
        python_part(
            title="Compress missing coverage",
            zh="合并缺测区间",
            prompt="For a single sensor, integer minutes should cover `[start, end)`, with start < end. Observed minutes can repeat, arrive out of order or fall outside the range. Return all maximal missing spans as `[lo, hi]` with exclusive upper bounds, earliest first. The range can span a billion minutes. Do not enumerate every minute.",
            prompt_zh="某设备在整数分钟区间 `[start, end)` 内应每分钟上报一次，start 小于 end。观测分钟可能重复、乱序或越界。返回所有最大连续缺测区间 `[lo, hi]`，右端不包含，按起点升序。时间跨度可达十亿分钟，不要逐分钟枚举。",
            term=(
                "Gap",
                "A continuous interval without observations.",
                "缺口",
                "没有观测记录的连续时间区间。",
            ),
            reference="""
                def missing_spans(minutes: list[int], start: int, end: int) -> list[list[int]]:
                    cursor = start
                    gaps = []
                    for t in sorted(set(minutes)):
                        if not start <= t < end:
                            continue
                        if cursor < t:
                            gaps.append([cursor, t])
                        cursor = t + 1
                    if cursor < end:
                        gaps.append([cursor, end])
                    return gaps
            """,
            defects=[
                (
                    "cursor = t + 1",
                    "cursor = t",
                    "The observed minute is covered, so the next gap can start only after it.",
                )
            ],
            hints=[
                ("Sort distinct observations.", "先将观测去重排序。"),
                ("Track the first unchecked minute.", "记录尚未检查的最早一分钟。"),
                ("After scanning, check the tail up to end.", "扫描结束后检查末尾缺口。"),
            ],
            tests=[
                ("duplicates", [[8, 4, 4, 5, 12, 0], 2, 10], [[2, 4], [6, 8], [9, 10]]),
                ("complete", [[3, 2, 1], 1, 4], []),
                ("no_readings", [[], 7, 10], [[7, 10]]),
                ("sparse", [[1, 9999999, -1, 10000000], 0, 10000000], [[0, 1], [2, 9999999]]),
            ],
            complexity=("O(N log N)", "O(N)"),
        ),
        python_part(
            title="Sustained temperature excursions",
            zh="定位持续超温事件",
            prompt="Rows `[sensor, minute, temp]` are unordered with unique sensor-minute keys and integer values after the string ID. A breach is a maximal run of consecutive minutes strictly above `limit` for one sensor. A gap breaks the run. Keep runs of length at least `minimum` (positive). Output `[sensor, start, end_exclusive, peak]` sorted by sensor then start.",
            prompt_zh="无序记录为 `[设备, 分钟, 温度]`，设备是字符串，其余为整数，同设备同分钟仅一条。按设备寻找温度严格大于 `limit` 的最大连续分钟区间，缺测也会中断。只保留长度至少为正整数 `minimum` 的区间。输出 `[设备, 开始分钟, 结束分钟的下一分钟, 峰值]`，按设备、开始分钟升序。",
            term=(
                "Excursion",
                "Time spent beyond a safety threshold.",
                "超温事件",
                "持续超过安全温度阈值的时段。",
            ),
            reference="""
                def excursions(rows: list[list], limit: int, minimum: int) -> list[list]:
                    runs = []
                    for sensor, t, temp in sorted(rows):
                        if temp <= limit:
                            continue
                        if runs and runs[-1][0] == sensor and runs[-1][2] == t:
                            runs[-1][2] = t + 1
                            runs[-1][3] = max(runs[-1][3], temp)
                        else:
                            runs.append([sensor, t, t + 1, temp])
                    return [r for r in runs if r[2] - r[1] >= minimum]
            """,
            defects=[
                ("temp <= limit", "temp < limit", "Equality breaks a strictly above-limit run."),
                (
                    "runs[-1][0] == sensor and ",
                    "",
                    "Do not merge adjacent timestamps from different sensors.",
                ),
            ],
            hints=[
                ("Sort by sensor and minute.", "按设备和分钟排序。"),
                (
                    "Compare each qualifying minute to the previous exclusive end.",
                    "将符合条件的分钟与上次区间的右端点比较。",
                ),
                ("Update the peak before filtering by duration.", "更新峰值，最终按长度过滤。"),
            ],
            tests=[
                (
                    "threshold",
                    [[["a", 4, 10], ["a", 2, 9], ["a", 1, 7], ["a", 3, 5]], 5, 2],
                    [["a", 1, 3, 9]],
                ),
                ("separate_sensors", [[["a", 0, 9], ["b", 1, 8]], 7, 1], [["a", 0, 1, 9], ["b", 1, 2, 8]]),
                ("gap", [[["z", 1, 6], ["z", 3, 9], ["z", 4, 7], ["z", 5, 8]], 5, 2], [["z", 3, 6, 9]]),
                ("cold", [[["s", 1, -3]], -3, 1], []),
            ],
            complexity=("O(N log N)", "O(N)"),
        ),
    ],
)


CHANGELOG = question_set(
    "catalog-changes",
    "mid",
    "Catalog Change Capture and Incremental Loads",
    "商品变更捕获与增量入仓",
    "Resolve out-of-order updates, preserve delete markers and publish a minimal change feed.",
    "处理乱序更新与删除标记，维护增量快照，并产出最小变更清单。",
    [
        discussion(
            "Change stream ordering",
            "变更流的顺序",
            "Events from two partitions can arrive out of order. Which ordering guarantees do you need for a product snapshot?",
            "两个分区的事件可能乱序到达。为保证商品快照正确，你需要哪些顺序保证？",
            [
                "Require a comparable source version per key.",
                "Define a tie policy and a duplicate event identity.",
                "Avoid relying on worker clocks.",
            ],
            "What changes if updates contain only modified fields?",
        ),
        discussion(
            "Delete marker retention",
            "删除标记保留期",
            "After compacting old deletes a replica brings discontinued products back. What went wrong and when can deletes be discarded?",
            "清除旧的删除标记后，副本里又出现了下架商品。原因是什么？什么时候可以安全清除标记？",
            [
                "A missing key loses its high-water version.",
                "Retain tombstones until downstream consumers and replay windows are safe.",
                "Rebootstrap replicas older than the retention horizon.",
            ],
            "How would you verify that a snapshot includes every deletion?",
        ),
        discussion(
            "Atomic checkpoints",
            "增量批次的原子提交",
            "A worker crashes after writing a batch but before saving the offset. How do you recover without duplicating effects?",
            "任务写完一批数据、还没保存消费位点就崩溃。怎样恢复并避免重复生效？",
            [
                "Checkpoint after a durable commit.",
                "Use version-guarded upserts or an idempotent batch identifier.",
                "Publish snapshot and offset atomically when possible.",
            ],
            "How do you test a failure between each pair of steps?",
        ),
    ],
    [
        python_part(
            title="Latest operation per key",
            zh="每个键的最新操作",
            prompt="Each change is `[key, version, op]` with a string key, nonnegative integer version and `put` or `delete` operation. Input is in arrival order. Keep the largest version per key. On an equal version the last arrival wins. Return the chosen rows sorted by key, including deletes.",
            prompt_zh="每条变更为 `[键, 版本号, 操作]`，键为字符串，版本是非负整数，操作是 `put` 或 `delete`。按到达顺序输入。每个键保留版本号最大的记录，同版本取最后到达的一条。保留删除记录，按键升序返回选中的原始行。",
            term=(
                "Version",
                "A source sequence number scoped to one key.",
                "版本号",
                "由源系统为每个键分配的顺序号。",
            ),
            reference="""
                def latest_ops(changes: list[list]) -> list[list]:
                    latest = {}
                    for key, version, op in changes:
                        if key not in latest or version >= latest[key][1]:
                            latest[key] = [key, version, op]
                    return [latest[key] for key in sorted(latest)]
            """,
            defects=[
                (
                    "version >= latest",
                    "version > latest",
                    "An equal version must replace the earlier arrival.",
                )
            ],
            hints=[
                ("Compare versions per key.", "每个键单独比较版本。"),
                ("Arrival order breaks ties.", "同版本按到达顺序决定。"),
                ("Sort only the surviving keys.", "最后只对保留的键排序。"),
            ],
            tests=[
                (
                    "equal_version",
                    [[["b", 4, "put"], ["a", 1, "delete"], ["b", 4, "delete"]]],
                    [["a", 1, "delete"], ["b", 4, "delete"]],
                ),
                ("stale", [[["x", 5, "delete"], ["x", 2, "put"]]], [["x", 5, "delete"]]),
                (
                    "version_zero",
                    [[["z", 0, "delete"], ["z", 0, "put"], ["k", 0, "put"]]],
                    [["k", 0, "put"], ["z", 0, "put"]],
                ),
                ("empty", [[]], []),
            ],
            complexity=("O(N + K log K)", "O(K)"),
        ),
        python_part(
            title="Merge versioned prices",
            zh="按版本合并价格快照",
            prompt="`state` maps each string SKU to `[version, price]`. Each change is `[sku, version, price]`. Versions are nonnegative integers. A price is nonnegative cents or None for a delete. Start with a copy of state. Apply changes in arrival order only if the key is new or the version strictly increases. Keep delete markers even for unknown SKUs. Return the complete new state.",
            prompt_zh="`state` 将字符串商品编号映射到 `[版本, 价格]`。变更行为 `[商品编号, 版本, 价格]`。版本是非负整数。价格是非负整数分，None 表示删除。复制原状态，按到达顺序处理，仅接受新键或严格更新的版本。即使没有旧记录也要保存删除标记。返回完整的新状态。",
            term=(
                "Tombstone",
                "A versioned deletion retained in state.",
                "删除标记",
                "记录某个键已删除及删除时版本的状态。",
            ),
            reference="""
                def merge_prices(state: dict, changes: list[list]) -> dict:
                    result = state.copy()
                    for key, version, price in changes:
                        if key not in result or version > result[key][0]:
                            result[key] = [version, price]
                    return result
            """,
            defects=[
                ("version > result", "version >= result", "A committed version is immutable on replay."),
                (
                    "[version, price]",
                    "[version, price or None]",
                    "Zero cents is a valid price, distinct from a deletion.",
                ),
            ],
            hints=[
                ("Maintain a per-key version even after deletion.", "每个键删除后也要保留版本。"),
                ("Use the updated state for every comparison.", "每次都与更新后的状态比较。"),
                ("Replace complete pairs without mutating the input.", "整体替换版本价格对，避免修改输入。"),
            ],
            tests=[
                (
                    "zero_price",
                    [{"a": [2, 10]}, [["a", 3, 0], ["b", 1, None]]],
                    {"a": [3, 0], "b": [1, None]},
                ),
                ("equal_and_old", [{"a": [3, None]}, [["a", 2, 9], ["a", 3, 4]]], {"a": [3, None]}),
                ("reappear", [{}, [["x", 0, None], ["x", 2, 8], ["x", 1, None]]], {"x": [2, 8]}),
                ("unchanged", [{"a": [2, 5]}, []], {"a": [2, 5]}),
            ],
            complexity=("O(N + K)", "O(K)"),
        ),
        python_part(
            title="Publish the net change feed",
            zh="发布净变更清单",
            prompt="`before` and `after` are full snapshots mapping SKU strings to `[version, price]`. A missing key or None price means absent. Zero is a real price. Compare visible prices, ignoring versions. Return `[sku, action, new_price]` in SKU order for insertions (`insert`), price changes (`update`) and removals (`delete` with None). Do not emit unchanged or doubly absent keys.",
            prompt_zh="`before` 和 `after` 是两份完整快照，字符串商品编号映射到 `[版本, 价格]`。键不存在或价格为 None 均表示商品不存在，零为有效价格。忽略版本，仅比较可见价格。按商品编号升序返回 `[商品编号, 操作, 新价格]`。新增用 `insert`，改价用 `update`，删除用 `delete` 且新价格为 None。两侧均不存在或价格没变时不输出。",
            term=(
                "Net change",
                "The visible difference between two snapshots.",
                "净变更",
                "前后快照在业务字段上的最终差异。",
            ),
            reference="""
                def price_diff(before: dict, after: dict) -> list[list]:
                    changes = []
                    for sku in sorted(before.keys() | after.keys()):
                        old = before.get(sku, [0, None])[1]
                        new = after.get(sku, [0, None])[1]
                        if old == new:
                            continue
                        action = "insert" if old is None else "delete" if new is None else "update"
                        changes.append([sku, action, new])
                    return changes
            """,
            defects=[
                ("old is None", "not old", "A zero-priced product already exists."),
                ("new is None", "not new", "A change to zero is not a deletion."),
            ],
            hints=[
                ("Inspect the union of keys.", "遍历两侧键的并集。"),
                ("Map missing keys to a None price.", "把缺失键视作价格为 None。"),
                ("Skip equal prices before classifying the change.", "先跳过相同价格，再判断操作类型。"),
            ],
            tests=[
                (
                    "free_item",
                    [{"x": [1, 0], "y": [1, 9]}, {"x": [2, 3], "y": [2, 0]}],
                    [["x", "update", 3], ["y", "update", 0]],
                ),
                (
                    "tombstones",
                    [{"b": [1, 2], "c": [2, None]}, {"a": [3, 1], "b": [2, None], "c": [3, None]}],
                    [["a", "insert", 1], ["b", "delete", None]],
                ),
                ("version_only", [{"k": [1, 9]}, {"k": [2, 9]}], []),
                (
                    "resurrect",
                    [{"a": [1, None], "b": [2, 0]}, {"a": [2, 0]}],
                    [["a", "insert", 0], ["b", "delete", None]],
                ),
            ],
            complexity=("O(K log K)", "O(K)"),
        ),
    ],
)


HISTORY = question_set(
    "plan-history",
    "senior",
    "Historical Plan Attribution and Targeted Backfills",
    "套餐历史归因与精确回补",
    "Construct effective-dated history, join events to past plans and isolate the ranges affected by corrections.",
    "构造生效时间维表，按事件发生时的套餐归因，定位历史修正需要回补的区间。",
    [
        discussion(
            "Point-in-time correctness",
            "历史时点的一致性",
            "A churn model appears unusually accurate after a warehouse rebuild. How could joining historical usage to today's plan leak future information?",
            "数仓重建后，流失模型的准确率异常提高。历史用量关联当前套餐会怎样造成未来信息泄漏？",
            [
                "Later downgrades or cancellations encode the outcome.",
                "Use features effective and available at the prediction cutoff.",
                "Test that future edits cannot change frozen training rows.",
            ],
            "Which timestamp determines whether a correction was available to the model?",
        ),
        discussion(
            "Two clocks for audit",
            "审计中的双时间维度",
            "A customer backdates an upgrade after an invoice is issued. How would you answer both what the original bill showed and what the corrected bill should show?",
            "账单开出后，客户追溯调整套餐生效日。怎样同时还原原始账单和更正后的应付金额？",
            [
                "Model business validity and system-recorded time separately.",
                "Retain historical versions instead of destructive overwrites.",
                "Store billing run cutoffs and source version provenance.",
            ],
            "How would you query the state known at the previous month's close?",
        ),
        discussion(
            "Bounded historical repair",
            "限定历史回补范围",
            "A single plan correction triggers a full rebuild of a multi-year fact table. How would you reduce its cost and verify the result?",
            "改一条套餐记录就要重刷多年事实表。你会怎样缩小重算范围并确认结果？",
            [
                "Compute changed key and effective intervals between versions.",
                "Track downstream lineage and dependent windows.",
                "Replace affected partitions atomically and reconcile counts and totals.",
            ],
            "How would a trailing 30-day metric expand the repair range?",
        ),
    ],
    [
        python_part(
            title="Canonical plan intervals",
            zh="构造标准套餐区间",
            prompt="For one account, each change is `[day, plan]`, an integer day and a nonempty string, in ingestion order. On duplicate days keep the last arrival. A plan starts on its day and lasts until the next different plan. Return maximal `[start, end_exclusive, plan]` intervals in chronological order. Use None for the final end. No rows means no history.",
            prompt_zh="单账户变更按到达顺序给出，每行为 `[整数日, 非空套餐名]`。同一天保留最后到达的记录。套餐从当天起生效，直至下次不同套餐生效。按时间顺序返回最大连续区间 `[起始日, 不含的结束日, 套餐名]`，最后一段的结束日用 None。没有记录则返回空列表。",
            term=(
                "Effective date",
                "The first business day on which a version applies.",
                "生效日",
                "某版本开始适用的第一个业务日期。",
            ),
            reference="""
                def plan_intervals(changes: list[list]) -> list[list]:
                    versions = dict(changes)
                    spans = []
                    for day, plan in sorted(versions.items()):
                        if spans and spans[-1][2] == plan:
                            continue
                        if spans:
                            spans[-1][1] = day
                        spans.append([day, None, plan])
                    return spans
            """,
            defects=[
                (
                    "dict(changes)",
                    "dict(reversed(changes))",
                    "The last ingested value wins a same-day correction.",
                ),
                (
                    "spans[-1][1] = day",
                    "spans[-1][1] = day - 1",
                    "The next change itself is the exclusive end.",
                ),
            ],
            hints=[
                ("Resolve corrections before sorting.", "先处理更正，再排序。"),
                ("Skip events that repeat the current plan.", "跳过当前套餐的重复事件。"),
                ("Close a span only at a real transition.", "只在实际套餐发生变化时结束区间。"),
            ],
            tests=[
                (
                    "correction",
                    [[[5, "pro"], [1, "free"], [3, "free"], [5, "team"]]],
                    [[1, 5, "free"], [5, None, "team"]],
                ),
                ("identical", [[[1, "a"], [2, "a"]]], [[1, None, "a"]]),
                ("returns", [[[4, "a"], [-2, "a"], [0, "b"]]], [[-2, 0, "a"], [0, 4, "b"], [4, None, "a"]]),
                ("empty", [[]], []),
            ],
            complexity=("O(N log N)", "O(N)"),
        ),
        python_part(
            title="Point-in-time usage join",
            zh="按用量发生日关联套餐",
            prompt="Unordered history rows `[account, day, plan]` have unique account-day keys. Each string plan applies from that integer day until replaced. For each `[event_id, account, day]` return `[event_id, plan]` in input event order. Use None before the account's first change or for an unknown account. Avoid scanning all history per event.",
            prompt_zh="无序历史行 `[账户, 日期, 套餐]` 的账户日期组合唯一。套餐为字符串，自整数生效日开始持续至下一次变更。对每行 `[事件编号, 账户, 日期]` 返回 `[事件编号, 套餐]`，保持事件输入顺序。早于首次变更或未知账户返回 None。避免逐个事件扫描全部历史。",
            term=(
                "As-of join",
                "A lookup of the most recent record at or before an event.",
                "时点关联",
                "查找不晚于事件时刻的最近一条记录。",
            ),
            reference="""
                from bisect import bisect_right

                def attribute_usage(history: list[list], events: list[list]) -> list[list]:
                    index = {}
                    for account, day, plan in sorted(history):
                        days, plans = index.setdefault(account, ([], []))
                        days.append(day)
                        plans.append(plan)
                    result = []
                    for event_id, account, day in events:
                        days, plans = index.get(account, ([], []))
                        i = bisect_right(days, day) - 1
                        result.append([event_id, plans[i] if i >= 0 else None])
                    return result
            """,
            defects=[
                (
                    "import bisect_right",
                    "import bisect_left",
                    "Use the upper insertion point for an inclusive effective date.",
                ),
                (
                    "bisect_right(days, day)",
                    "bisect_left(days, day)",
                    "A same-day change applies to that day's event.",
                ),
            ],
            hints=[
                ("Partition history by account.", "按账户拆分历史。"),
                ("Store change days in sorted order.", "保存有序生效日数组。"),
                (
                    "The position before bisect_right is the effective version if it exists.",
                    "bisect_right 返回位置的前一项就是候选版本，注意检查下界。",
                ),
            ],
            tests=[
                (
                    "exact_day",
                    [[["a", 9, "plus"], ["a", 3, "basic"]], [["e2", "a", 9], ["e1", "a", 8]]],
                    [["e2", "plus"], ["e1", "basic"]],
                ),
                (
                    "unknown",
                    [[["x", 5, "trial"]], [["u", "x", 4], ["v", "z", 5]]],
                    [["u", None], ["v", None]],
                ),
                (
                    "two_accounts",
                    [[["a", 1, "x"], ["b", 1, "y"]], [[3, "b", 3], [1, "a", 1], [2, "b", 1]]],
                    [[3, "y"], [1, "x"], [2, "y"]],
                ),
                ("no_history", [[], [[1, "a", 4]]], [[1, None]]),
            ],
            complexity=("O((H + E) log(H + 1))", "O(H + E)"),
        ),
        python_part(
            title="Minimal repair ranges",
            zh="确定最小回补区间",
            prompt="For one account, `old` and `new` are two complete histories of unordered `[day, plan]` changes. Days are unique within each history. A string plan applies from its day until replaced. Before the first event the plan is None. Within `[start, end)`, return maximal half-open `[lo, hi]` ranges where plans differ, sorted by start. Merge adjacent differences even if the pair of plans changes. Include changes before start when determining initial state. Do not iterate over individual days.",
            prompt_zh="同一账户修正前后的完整历史分别是 `old` 和 `new`，每份包含无序的 `[日期, 套餐]`，同份内日期唯一。字符串套餐从当天生效，直至被替换。首次变更前视为 None。找出 `[start, end)` 内两份历史套餐不同的所有最大左闭右开区间 `[lo, hi]`，按起点升序。即使两侧套餐组合改变，相邻差异也要合并。起点前的变更决定初始状态。不要逐日扫描。",
            term=(
                "Backfill",
                "Recomputing historical outputs from corrected source data.",
                "回补",
                "用更正后的源数据重新计算历史结果。",
            ),
            reference="""
                def repair_ranges(old: list[list], new: list[list], start: int, end: int) -> list[list]:
                    left, right = dict(old), dict(new)
                    points = sorted(left.keys() | right.keys() | {start, end})
                    a = b = None
                    result = []
                    for lo, hi in zip(points, points[1:]):
                        a = left.get(lo, a)
                        b = right.get(lo, b)
                        if lo < start or lo >= end or a == b:
                            continue
                        if result and result[-1][1] == lo:
                            result[-1][1] = hi
                        else:
                            result.append([lo, hi])
                    return result
            """,
            defects=[
                (
                    "a = left.get(lo, a)",
                    "if lo < start:\n            continue\n        a = left.get(lo, a)",
                    "Events before the requested interval still set the opening plans.",
                )
            ],
            hints=[
                ("Differences can change only at a boundary.", "差异只可能在变更边界处改变。"),
                (
                    "Sweep the union of both histories and both cutoffs.",
                    "合并两份历史的生效日与两个观察边界，再按序扫描。",
                ),
                (
                    "Carry both states forward and extend a touching mismatch.",
                    "延续两侧状态，若差异区间首尾相接则合并。",
                ),
            ],
            tests=[
                ("carry_in", [[[0, "a"], [7, "c"]], [[1, "b"], [4, "d"], [7, "c"]], 2, 9], [[2, 7]]),
                ("two_gaps", [[[0, "a"]], [[2, "a"], [4, "b"], [5, "a"]], 0, 6], [[0, 2], [4, 5]]),
                ("sparse", [[], [[1000000000, "y"], [-1, "x"]], 1, 1000000000], [[1, 1000000000]]),
                ("no_change", [[[7, "y"], [1, "x"]], [[1, "x"], [2, "x"]], 1, 7], []),
            ],
            complexity=("O(N log N)", "O(N)"),
        ),
    ],
)

PYTHON_SETS = [SURVEY, BILLING, SENSORS, CHANGELOG, HISTORY]
