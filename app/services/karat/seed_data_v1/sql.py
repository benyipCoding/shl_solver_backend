"""SQLite analytics exercises. Expected rows are independent of the submitted SQL."""

from .common import discussion, question_set, sql_part

CAFE_SCHEMA = """
CREATE TABLE menu(sku TEXT PRIMARY KEY, category TEXT, cents INTEGER);
CREATE TABLE lines(ticket INTEGER, sku TEXT, qty INTEGER, status TEXT);
"""
CAFE_CASES = [
    (
        "split_ticket",
        """
        INSERT INTO menu VALUES ('A','drink',300),('B','food',200),('C','drink',150),('D','gift',99);
        INSERT INTO lines VALUES (1,'A',2,'paid'),(1,'B',1,'paid'),(1,'A',1,'paid'),
          (2,'C',2,'paid'),(2,'B',1,'void'),(3,'C',1,'paid'),(3,'A',1,'paid');
    """,
    ),
    (
        "cancelled_only",
        """
        INSERT INTO menu VALUES ('X','snack',90);
        INSERT INTO lines VALUES (7,'X',4,'void');
    """,
    ),
    (
        "same_category_and_free_item",
        """
        INSERT INTO menu VALUES ('a','tea',250),('b','tea',125),('c','cake',0);
        INSERT INTO lines VALUES (9,'a',1,'paid'),(9,'b',2,'paid'),(4,'c',1,'paid'),
          (4,'b',1,'paid'),(6,'c',3,'paid'),(6,'b',1,'paid');
    """,
    ),
    ("empty_till", "INSERT INTO menu VALUES ('a','coffee',100),('b','bakery',200);"),
]

CAFE = question_set(
    "cafe-baskets",
    "junior",
    "Café Receipts and Basket Mix",
    "咖啡店小票与跨品类消费分析",
    "Audit paid line items, count distinct receipts and find baskets spanning multiple categories.",
    "从收银明细核对实收金额，统计不重复小票，找出跨品类购买。",
    [
        discussion(
            "Receipt grain",
            "小票与明细的粒度",
            "The register shows 90 receipts but a file has 240 rows. How would you decide whether rows were duplicated?",
            "收银机显示 90 张小票，导出文件有 240 行。你如何判断有没有重复数据？",
            [
                "Confirm one row represents an item line, not a receipt.",
                "Compare distinct receipt keys per store and day.",
                "Check stable line IDs before removing duplicates.",
            ],
            "What if receipt numbers restart each morning?",
        ),
        discussion(
            "Money representation",
            "金额的存储与核对",
            "A café ledger differs from a dashboard by a few cents. How would you trace the discrepancy?",
            "咖啡店账本和看板差了几分钱，你会从哪里查起？",
            [
                "Use integer minor units or fixed decimals.",
                "Reconcile line versus invoice rounding and taxes.",
                "Trace sample receipts back to the register.",
            ],
            "At what stage should a receipt-level discount be rounded?",
        ),
        discussion(
            "Catalog history",
            "商品分类的历史口径",
            "A drink moves into a new category. Why might last month's report change after a refresh?",
            "一款饮品调整了品类，为什么刷新后上个月的报表也变了？",
            [
                "Joining to today's catalog reclassifies old sales.",
                "Preserve category at sale or join an effective-dated dimension.",
            ],
            "When would a restated historical report be useful?",
        ),
    ],
    [
        sql_part(
            CAFE_SCHEMA,
            CAFE_CASES,
            preview="lines",
            title="Sales per item",
            zh="按商品汇总实收",
            prompt="A ticket can contain repeated rows for one SKU. Each row is a separate line with positive quantity and a valid menu item. Only `paid` lines count. Return `(sku, units, revenue_cents)` for items with at least one paid line. Multiply unit price by quantity. Sort by revenue descending, then SKU ascending.",
            prompt_zh="同一张小票可以多次出现同一商品，每行均为独立明细，数量为正，商品一定存在。只统计 `paid` 行。返回至少售出一次的商品及其 `(sku, units, revenue_cents)`，实收金额按单价乘数量累加，单位为分。按实收降序、商品编号升序排列。",
            term=("SKU", "A unique sellable item.", "SKU", "可单独销售的商品编号。"),
            reference="""
                SELECT l.sku, SUM(l.qty) AS units, SUM(l.qty * m.cents) AS revenue_cents
                FROM lines l JOIN menu m ON m.sku = l.sku
                WHERE l.status = 'paid'
                GROUP BY l.sku ORDER BY revenue_cents DESC, l.sku;
            """,
            defects=[
                ("SUM(l.qty)", "COUNT(*)", "Units are quantities, not line counts."),
                (
                    "SUM(l.qty * m.cents)",
                    "SUM(m.cents)",
                    "A multi-unit line contributes more than one unit price.",
                ),
            ],
            hints=[
                ("Identify the item key.", "确定商品关联键。"),
                ("Filter before grouping.", "分组前先过滤明细。"),
                ("Sum the product on each row.", "在每行先乘单价再汇总。"),
            ],
            expected=[
                [["A", 4, 1200], ["C", 3, 450], ["B", 1, 200]],
                [],
                [["b", 4, 500], ["a", 1, 250], ["c", 4, 0]],
                [],
            ],
            complexity=("O(N log N)", "O(N)"),
        ),
        sql_part(
            CAFE_SCHEMA,
            CAFE_CASES,
            preview="menu",
            title="Category reach",
            zh="品类覆盖小票数",
            prompt="For every distinct category in the menu, count unique tickets containing at least one `paid` line in that category. The same ticket may count in several categories. Include categories with no qualifying lines, using zero. Return `(category, tickets)` in ascending category order.",
            prompt_zh="按菜单中的品类，统计至少有一行该品类 `paid` 商品的小票数。每张小票在同一品类只算一次，但可计入多个品类。没有有效小票的品类也要返回，数量为 0。输出 `(category, tickets)`，按品类升序排列。",
            term=(
                "Reach",
                "Number of distinct tickets containing a category.",
                "覆盖数",
                "购买过该品类的不重复小票数。",
            ),
            reference="""
                SELECT m.category, COUNT(DISTINCT l.ticket) AS tickets
                FROM menu m LEFT JOIN lines l ON m.sku = l.sku AND l.status = 'paid'
                GROUP BY m.category ORDER BY m.category;
            """,
            defects=[
                ("LEFT JOIN", "INNER JOIN", "Keep categories with no paid matches."),
                ("DISTINCT l.ticket", "l.ticket", "Deduplicate receipts within each category."),
            ],
            hints=[
                ("Start with the full category population.", "从完整菜单出发。"),
                ("Keep unmatched menu rows.", "保留没有匹配明细的菜单行。"),
                ("Count distinct non-null ticket IDs.", "按品类去重统计非空小票编号。"),
            ],
            expected=[
                [["drink", 3], ["food", 1], ["gift", 0]],
                [["snack", 0]],
                [["cake", 2], ["tea", 3]],
                [["bakery", 0], ["coffee", 0]],
            ],
            complexity=("O(N log N)", "O(N)"),
        ),
        sql_part(
            CAFE_SCHEMA,
            CAFE_CASES,
            preview="lines",
            title="Cross-category baskets",
            zh="跨品类小票",
            prompt="The café is testing bundles. Return one row `(ticket, categories, total_cents)` for each receipt with paid items in at least two distinct categories. Sum every paid line, including repeated SKUs. A free item still represents its category. Sort by total descending, then ticket ascending.",
            prompt_zh="门店想了解组合销售。对买了至少两个不同品类的小票，各返回一行 `(ticket, categories, total_cents)`。品类数和总金额只看 `paid` 行。同款多行都要计价，免费商品也计入品类数。按总金额降序、小票号升序排列。",
            term=("Basket", "All paid items on one ticket.", "购物篮", "同一张小票上的全部有效商品。"),
            reference="""
                SELECT l.ticket, COUNT(DISTINCT m.category) AS categories, SUM(l.qty * m.cents) AS total_cents
                FROM lines l JOIN menu m ON m.sku = l.sku
                WHERE l.status = 'paid'
                GROUP BY l.ticket HAVING COUNT(DISTINCT m.category) >= 2
                ORDER BY total_cents DESC, l.ticket;
            """,
            defects=[
                (
                    "HAVING COUNT(DISTINCT m.category)",
                    "HAVING COUNT(DISTINCT m.sku)",
                    "Two items in one category are not a cross-category purchase.",
                )
            ],
            hints=[
                ("Work at ticket grain.", "每张小票一组。"),
                ("Count different categories, even for zero prices.", "按品类去重，保留零价格行。"),
                ("Apply the threshold with HAVING.", "用 HAVING 过滤聚合后的结果。"),
            ],
            expected=[[[1, 2, 1100]], [], [[4, 2, 125], [6, 2, 125]], []],
            complexity=("O(N log N)", "O(N)"),
        ),
    ],
)


DELIVERY_SCHEMA = """
CREATE TABLE hubs(hub TEXT PRIMARY KEY);
CREATE TABLE parcels(id INTEGER PRIMARY KEY, hub TEXT, due INTEGER, delivered INTEGER, cancelled INTEGER);
"""
DELIVERY_CASES = [
    (
        "open_and_late",
        """
        INSERT INTO hubs VALUES ('A'),('B'),('C');
        INSERT INTO parcels VALUES (1,'A',70,70,0),(2,'A',80,90,0),(3,'A',90,NULL,0),
          (4,'B',95,101,0),(5,'B',100,NULL,0),(6,'B',20,NULL,1),(7,'A',120,99,0);
    """,
    ),
    (
        "deadline",
        """
        INSERT INTO hubs VALUES ('X');
        INSERT INTO parcels VALUES (8,'X',100,100,0),(9,'X',99,100,0),(10,'X',101,NULL,0);
    """,
    ),
    (
        "all_on_time",
        """
        INSERT INTO hubs VALUES ('N'),('S');
        INSERT INTO parcels VALUES (5,'N',44,1,0),(4,'N',30,55,1),(3,'S',80,70,0);
    """,
    ),
    (
        "ties_and_future",
        """
        INSERT INTO hubs VALUES ('A'),('Z');
        INSERT INTO parcels VALUES (4,'Z',60,120,0),(3,'Z',10,50,0),(1,'A',60,NULL,0),(2,'Z',40,90,1);
    """,
    ),
]
CLOCK = "Times are integer minutes. At minute 100, a NULL delivery or a time after 100 means still open. Exclude cancelled parcels (`cancelled=1`). "
CLOCK_ZH = "时间均为整数分钟。以第 100 分钟为观察时点，送达时间为 NULL 或大于 100 都视作尚未送达。排除 `cancelled=1` 的包裹。"

DELIVERY = question_set(
    "delivery-sla",
    "junior",
    "Parcel Delivery and SLA Reporting",
    "配送时效与站点履约报表",
    "Reconstruct open deliveries at a cutoff and compare hub performance without future information.",
    "按历史时点还原配送状态，计算站点准时率与最严重的延误。",
    [
        discussion(
            "Unknown delivery times",
            "缺失的送达时间",
            "A new carrier leaves a third of delivery timestamps blank. How do you check what NULL means before publishing a delay rate?",
            "新承运商有三分之一的送达时间为空。发布延误率之前，怎样判断空值代表什么？",
            [
                "Check status semantics against scan logs.",
                "Segment unknown, in-transit and failed imports.",
                "Publish missingness with the rate.",
            ],
            "What check would you automate for future files?",
        ),
        discussion(
            "Weighted SLA rates",
            "站点准时率的加权",
            "One hub delivered 9 of 10 parcels on time, another 50 of 100. What is the network rate and why?",
            "两个站点分别有 9/10 和 50/100 的包裹准时送达。全网准时率是多少，为什么？",
            [
                "Pool like-for-like numerators and denominators to obtain 59/110.",
                "An unweighted mean gives a small hub equal influence.",
            ],
            "Which question does the unweighted mean answer?",
        ),
        discussion(
            "Time zone boundaries",
            "时区与业务日期",
            "A parcel leaves Seattle and arrives in Tokyo. Which fields would you keep for reliable duration and daily reports?",
            "包裹从西雅图发往东京。为了准确计算运输时长和当地日报，你会保留哪些时间字段？",
            [
                "Calculate elapsed time between UTC instants.",
                "Keep the original zone and specify the hub used for business dates.",
            ],
            "How would you test a daylight saving transition?",
        ),
    ],
    [
        sql_part(
            DELIVERY_SCHEMA,
            DELIVERY_CASES,
            preview="parcels",
            title="Open and overdue",
            zh="未送达的逾期包裹",
            prompt=CLOCK
            + "List still-open parcels strictly past their due time. Return `(id, minutes_late)` sorted by minutes late descending, then id ascending.",
            prompt_zh=CLOCK_ZH
            + "列出仍未送达且已严格超过承诺时刻的包裹，输出 `(id, minutes_late)`，按逾期分钟数降序、编号升序排列。",
            term=(
                "Cutoff",
                "The instant at which the report is evaluated.",
                "观察时点",
                "计算报表时假定的当前时刻。",
            ),
            reference="""
                SELECT id, 100 - due AS minutes_late FROM parcels
                WHERE cancelled = 0 AND due < 100 AND (delivered IS NULL OR delivered > 100)
                ORDER BY minutes_late DESC, id;
            """,
            defects=[
                ("due < 100", "due <= 100", "A deadline equal to the cutoff is not overdue."),
                (" OR delivered > 100", "", "Future completions must still appear open."),
            ],
            hints=[
                ("Separate due from delivered.", "区分承诺和实际送达时刻。"),
                ("Consider deliveries after the cutoff.", "考虑观察时点之后的送达记录。"),
                ("Group the two open conditions in parentheses.", "用括号合并未送达的两种情况。"),
            ],
            expected=[[[3, 10], [4, 5]], [], [], [[1, 40], [4, 40]]],
            complexity=("O(N log N)", "O(N)"),
        ),
        sql_part(
            DELIVERY_SCHEMA,
            DELIVERY_CASES,
            preview="parcels",
            title="On-time percentage by hub",
            zh="按站点计算准时率",
            prompt=CLOCK
            + "Among parcels delivered by minute 100 inclusive, a delivery on or before its deadline is on time. For every hub return `(hub, delivered_count, on_time_pct)` sorted by hub. Use a percentage from 0 to 100 rounded to two decimals. Use NULL when the denominator is zero.",
            prompt_zh=CLOCK_ZH
            + "只在不晚于第 100 分钟已送达的包裹中计算准时率，恰好在承诺时刻送达也算准时。每个站点输出 `(hub, delivered_count, on_time_pct)`，按站点升序排列。百分数取 0 到 100，四舍五入两位小数，无有效分母时返回 NULL。",
            term=(
                "Denominator",
                "The population eligible for a rate.",
                "分母",
                "计算比例时符合统计条件的总体。",
            ),
            reference="""
                SELECT h.hub, COUNT(p.id) AS delivered_count,
                       ROUND(100.0 * SUM(CASE WHEN p.delivered <= p.due THEN 1 ELSE 0 END)
                             / NULLIF(COUNT(p.id), 0), 2) AS on_time_pct
                FROM hubs h LEFT JOIN parcels p
                  ON h.hub = p.hub AND p.cancelled = 0 AND p.delivered <= 100
                GROUP BY h.hub ORDER BY h.hub;
            """,
            defects=[
                ("p.delivered <= p.due", "p.delivered < p.due", "Meeting the exact deadline is a success."),
                ("LEFT JOIN", "JOIN", "Hubs without completed parcels must remain visible."),
            ],
            hints=[
                ("Which parcels belong in the denominator?", "先确定分母包含哪些包裹。"),
                ("Anchor the join on hubs.", "从站点表出发进行关联。"),
                ("Use a decimal numerator and guard division by zero.", "分子用小数，处理分母为零的情况。"),
            ],
            expected=[
                [["A", 3, 66.67], ["B", 0, None], ["C", 0, None]],
                [["X", 2, 50]],
                [["N", 1, 100], ["S", 1, 100]],
                [["A", 0, None], ["Z", 1, 0]],
            ],
            complexity=("O(N log N)", "O(N)"),
        ),
        sql_part(
            DELIVERY_SCHEMA,
            DELIVERY_CASES,
            preview="parcels",
            title="Worst breaches per hub",
            zh="各站点最长延误记录",
            prompt=CLOCK
            + "For closed parcels measure delay at delivery. For open parcels measure it at the cutoff. For each hub with a positive delay, list all parcels tied for the largest delay. Return `(hub, id, delay)` ordered by hub then id, both ascending.",
            prompt_zh=CLOCK_ZH
            + "已送达的包裹用实际送达时间计算延误，未送达的用观察时点计算。对存在正延误的站点，列出延误分钟数最大的所有并列包裹。返回 `(hub, id, delay)`，按站点、编号依次升序排列。",
            term=("Tie", "Multiple records sharing the same maximum.", "并列", "多条记录同时达到最大值。"),
            reference="""
                WITH delays AS (
                    SELECT hub, id, CASE WHEN delivered <= 100 THEN delivered ELSE 100 END - due AS delay
                    FROM parcels WHERE cancelled = 0
                )
                SELECT hub, id, delay FROM delays d WHERE delay > 0
                  AND delay = (SELECT MAX(delay) FROM delays WHERE hub = d.hub)
                ORDER BY hub, id;
            """,
            defects=[
                (
                    "CASE WHEN delivered <= 100 THEN delivered ELSE 100 END",
                    "COALESCE(delivered, 100)",
                    "Cap future delivery times at the cutoff.",
                ),
                ("delay > 0", "delay >= 0", "Do not report a hub without a positive breach."),
            ],
            hints=[
                ("Calculate one effective end per parcel.", "每件包裹先确定有效结束时刻。"),
                ("Find the maximum separately per hub.", "按站点分别找最大值。"),
                ("Match the maximum back to all positive delays.", "将最大延误与所有正延误明细匹配。"),
            ],
            expected=[
                [["A", 2, 10], ["A", 3, 10], ["B", 4, 5]],
                [["X", 9, 1]],
                [],
                [["A", 1, 40], ["Z", 3, 40], ["Z", 4, 40]],
            ],
            complexity=("O(N²)", "O(N)"),
        ),
    ],
)


EXPERIMENT_SCHEMA = """
CREATE TABLE exposures(seq INTEGER PRIMARY KEY, uid TEXT, arm TEXT, day INTEGER);
CREATE TABLE buys(uid TEXT, day INTEGER);
"""
EXPERIMENT_CASES = [
    (
        "crossover",
        """
        INSERT INTO exposures VALUES (1,'u','B',5),(2,'u','A',1),(3,'v','B',1),(4,'v','A',1),
          (5,'w','A',3),(6,'w','A',5),(7,'x','B',4),(8,'y','A',2);
        INSERT INTO buys VALUES ('u',0),('u',2),('u',4),('v',8),('w',9),('x',4),('other',8);
    """,
    ),
    (
        "late_switch",
        """
        INSERT INTO exposures VALUES (3,'p','B',1),(1,'p','A',9),(2,'q','B',2);
        INSERT INTO buys VALUES ('p',1),('p',1),('q',1);
    """,
    ),
    ("no_orders", "INSERT INTO exposures VALUES (2,'b','B',0),(1,'a','A',0),(3,'b','A',6);"),
    (
        "boundary",
        """
        INSERT INTO exposures VALUES (2,'u','A',7),(3,'u','B',14),(5,'z','B',0),(6,'z','A',0);
        INSERT INTO buys VALUES ('u',13),('z',0),('z',1);
    """,
    ),
]
ASSIGN = """
WITH ranked AS (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY uid ORDER BY day, seq) AS rn
    FROM exposures
), assigned AS (
    SELECT uid, arm, day FROM ranked WHERE rn = 1
)
"""
COHORT = "Days are integers. A user's first exposure by `(day, seq)` ascending fixes their arm and start day, even when they see another arm. "
COHORT_ZH = (
    "日期以整数表示。按 `(day, seq)` 升序取每位用户的首次曝光，确定其分组和起始日。后续曝光不改变归属。"
)

EXPERIMENT = question_set(
    "experiment",
    "mid",
    "Experiment Exposure and Conversion Bias",
    "实验曝光归因与转化偏差",
    "Resolve duplicate exposures, measure seven-day conversion and audit crossovers.",
    "处理重复曝光，计算七日转化率，评估跨组曝光对样本的影响。",
    [
        discussion(
            "Assignment versus exposure",
            "分流与实际曝光",
            "A test makes a page slower. Counting only users who saw the loaded page suggests a lift. Is the lift credible?",
            "实验版本使页面变慢，只统计成功加载页面的用户却发现转化率提升。这个提升可信吗？",
            [
                "Loading is affected by treatment and selects survivors.",
                "Use all assigned users for an intent-to-treat estimate.",
                "Compare load failures by arm.",
            ],
            "Which event would you log before rendering begins?",
        ),
        discussion(
            "Mature conversion cohorts",
            "转化窗口是否完整",
            "A seven-day conversion chart drops sharply for the newest six cohorts. What would you show tomorrow morning?",
            "七日转化率曲线中，最近六个批次突然下降。明早你会怎样展示这张图？",
            [
                "Newest cohorts are right-censored.",
                "Compare equal exposure ages or show only mature cohorts.",
                "Add an event freshness cutoff.",
            ],
            "What changes if purchases arrive two days late?",
        ),
        discussion(
            "Randomization units",
            "随机分流单位",
            "A household shares a subscription but each device is randomized independently. How could you redesign the test?",
            "一个家庭共享订阅，但每台设备独立分组。你会如何重做这个实验？",
            [
                "Shared outcomes cause interference across devices.",
                "Assign at household level and keep assignment stable.",
                "Estimate uncertainty at the randomization unit.",
            ],
            "What is the effect on effective sample size?",
        ),
    ],
    [
        sql_part(
            EXPERIMENT_SCHEMA,
            EXPERIMENT_CASES,
            preview="exposures",
            title="Reconstruct assignment",
            zh="还原首次分流",
            prompt=COHORT
            + "Return `(uid, arm, start_day)` once per exposed user in ascending uid order. Sequence numbers need not follow calendar order.",
            prompt_zh=COHORT_ZH
            + "每位曝光用户输出一行 `(uid, arm, start_day)`，按 uid 升序。序号与实际日期顺序可能不同。",
            term=(
                "Assignment",
                "The arm used to analyze a participant.",
                "分流归属",
                "用于统计该用户结果的实验组别。",
            ),
            reference=ASSIGN + "SELECT uid, arm, day AS start_day FROM assigned ORDER BY uid;",
            defects=[
                (
                    "ORDER BY day, seq",
                    "ORDER BY seq",
                    "An earlier calendar day takes priority over ingestion sequence.",
                )
            ],
            hints=[
                ("Compare event day with arrival order.", "区分事件日期与写入顺序。"),
                ("Rank records within a user.", "在用户内给记录排序。"),
                ("Keep row number one using both keys.", "按两个键排序并保留第一行。"),
            ],
            expected=[
                [["u", "A", 1], ["v", "B", 1], ["w", "A", 3], ["x", "B", 4], ["y", "A", 2]],
                [["p", "B", 1], ["q", "B", 2]],
                [["a", "A", 0], ["b", "B", 0]],
                [["u", "A", 7], ["z", "B", 0]],
            ],
            complexity=("O(N log N)", "O(N)"),
        ),
        sql_part(
            EXPERIMENT_SCHEMA,
            EXPERIMENT_CASES,
            preview="buys",
            title="Seven-day conversion",
            zh="七日用户转化率",
            prompt=COHORT
            + "The observation period is complete. A user converts with any purchase from the start day through day +6 inclusive. For every assigned arm return `(arm, users, converters, pct)`. Count each user only once, keep nonbuyers, round the 0–100 percentage to two decimals and order by arm.",
            prompt_zh=COHORT_ZH
            + "观察期完整。从起始日到起始日加 6 天（含两端）内购买过即算转化。每个有分流用户的组输出 `(arm, users, converters, pct)`。每人仅计一次，未购买者保留在分母里。百分数按 0 到 100 计算并四舍五入两位，按组名升序。",
            term=(
                "Conversion",
                "One or more eligible purchases by a user.",
                "转化",
                "用户在规定窗口内至少购买一次。",
            ),
            reference=ASSIGN
            + """, flags AS (
    SELECT a.*, EXISTS (
        SELECT 1 FROM buys b WHERE b.uid = a.uid AND b.day >= a.day AND b.day < a.day + 7
    ) AS converted FROM assigned a
)
SELECT arm, COUNT(*) AS users, SUM(converted) AS converters, ROUND(100.0 * AVG(converted), 2) AS pct
FROM flags GROUP BY arm ORDER BY arm;""",
            defects=[
                ("b.day < a.day + 7", "b.day <= a.day + 7", "The eighth calendar day is outside the window.")
            ],
            hints=[
                ("Anchor on assigned users.", "以分流后的用户表为基础。"),
                ("Choose a half-open time interval.", "用左闭右开区间表示日期。"),
                ("Aggregate a per-user EXISTS flag.", "为每个用户计算 EXISTS 标记再聚合。"),
            ],
            expected=[
                [["A", 3, 2, 66.67], ["B", 2, 1, 50]],
                [["B", 2, 1, 50]],
                [["A", 1, 0, 0], ["B", 1, 0, 0]],
                [["A", 1, 1, 100], ["B", 1, 1, 100]],
            ],
            complexity=("O(N log N + N × B)", "O(N)"),
        ),
        sql_part(
            EXPERIMENT_SCHEMA,
            EXPERIMENT_CASES,
            preview="exposures",
            title="Clean conversion before crossover",
            zh="跨组曝光前的有效转化",
            prompt=COHORT
            + "For sensitivity analysis find the first buy on days 0–6 relative to assignment and strictly before any exposure to another arm. If the switch and purchase share a day, exclude that purchase. A later switch does not erase an earlier conversion. Return only converters as `(uid, original_arm, days_to_buy)` ordered by uid.",
            prompt_zh=COHORT_ZH
            + "做敏感性分析。找出分流后第 0 至 6 天内且严格早于首次异组曝光的第一笔购买。同一天既跨组又购买，该笔不计。购买后才跨组不影响此前的转化。只返回有效转化者 `(uid, original_arm, days_to_buy)`，按 uid 升序。",
            term=(
                "Crossover",
                "A participant sees a different arm.",
                "跨组曝光",
                "同一用户看到了其他实验组。",
            ),
            reference=ASSIGN
            + """, switches AS (
    SELECT a.uid, MIN(e.day) AS switch_day FROM assigned a JOIN exposures e
      ON a.uid = e.uid AND e.arm <> a.arm GROUP BY a.uid
)
SELECT a.uid, a.arm AS original_arm, MIN(b.day) - a.day AS days_to_buy
FROM assigned a JOIN buys b ON a.uid = b.uid LEFT JOIN switches s ON s.uid = a.uid
WHERE b.day >= a.day AND b.day < a.day + 7
  AND (s.switch_day IS NULL OR b.day < s.switch_day)
GROUP BY a.uid, a.arm, a.day ORDER BY a.uid;""",
            defects=[
                (
                    "e.arm <> a.arm",
                    "e.day > a.day",
                    "A repeat exposure within the same arm is not a switch. A same-day cross-arm exposure is a switch.",
                )
            ],
            hints=[
                ("Find the first different arm per user.", "按用户找首次出现不同组别的日期。"),
                ("Apply both time constraints before choosing a buy.", "选最早购买前同时应用两个时间限制。"),
                ("Preserve users with no switch via LEFT JOIN.", "用左关联保留从未跨组的用户。"),
            ],
            expected=[[["u", "A", 1], ["w", "A", 6], ["x", "B", 0]], [["p", "B", 0]], [], [["u", "A", 6]]],
            complexity=("O(N log N + N × B)", "O(N)"),
        ),
    ],
)


STOCK_SCHEMA = "CREATE TABLE moves(sku TEXT, day INTEGER, delta INTEGER);"
STOCK_CASES = [
    (
        "multiple_scans",
        """
        INSERT INTO moves VALUES ('A',3,4),('A',1,-4),('A',1,2),('A',2,1),('A',4,-3),
          ('B',1,2),('B',2,-1),('B',3,-2),('B',5,0);
    """,
    ),
    ("zero_is_not_negative", "INSERT INTO moves VALUES ('X',4,-2),('X',4,2),('X',6,1);"),
    (
        "recovery_and_relapse",
        """
        INSERT INTO moves VALUES ('S',0,-1),('S',1,1),('S',2,-2),('S',3,0),('S',4,2),
          ('S',6,-1),('S',7,-1),('Y',5,-1),('Y',6,-1);
    """,
    ),
    ("no_scans", ""),
]
BALANCES = """
WITH daily AS (
    SELECT sku, day, SUM(delta) AS change FROM moves GROUP BY sku, day
), balances AS (
    SELECT sku, day, SUM(change) OVER (PARTITION BY sku ORDER BY day) AS balance FROM daily
)
"""
STOCK_EN = "Each SKU starts at zero. Positive deltas add units and negative deltas remove them. Scans are unordered. All rows count, including identical scans. Only days with scans are reported. "
STOCK_ZH = "各商品初始库存为零。正数表示入库，负数表示出库。扫描记录无序，即使内容相同也要逐行计入。只报告有扫描记录的日期。"

STOCK = question_set(
    "stock-ledger",
    "mid",
    "Warehouse Stock Ledger and Shortage Streaks",
    "仓库流水、日结库存与连续缺货",
    "Build daily balances from warehouse scans and detect sustained inventory deficits.",
    "按天汇总仓库出入库流水，还原日结库存并定位连续负库存区间。",
    [
        discussion(
            "Stock snapshots versus movements",
            "库存快照与流水",
            "An analyst sums seven daily stock snapshots to report weekly stock. What does that number measure and how would you replace it?",
            "分析师把七天的库存快照相加得到本周库存。这一数字表示什么，你会怎么改？",
            [
                "Stock is semi-additive over time.",
                "Use the last valid snapshot for ending stock.",
                "Use a time-weighted average for typical inventory.",
            ],
            "How would you handle a missing Sunday snapshot?",
        ),
        discussion(
            "Backdated corrections",
            "回溯修正库存",
            "A Tuesday shipment was recorded on Friday. Which warehouse partitions and summaries need rebuilding?",
            "周二发的货在周五才入账，需要重建哪些分区和汇总表？",
            [
                "Separate business date from arrival date.",
                "Recompute affected SKUs from the last trusted checkpoint.",
                "Check balances until the next authoritative snapshot.",
            ],
            "How do you ensure the replay does not add the shipment twice?",
        ),
        discussion(
            "Hot keys in aggregation",
            "聚合时的热点键",
            "One promotional SKU accounts for 60% of warehouse scans. A distributed daily aggregation stalls on one worker. How would you verify and fix it?",
            "促销款占仓库扫描量的 60%，分布式日汇总卡在一个节点上。怎样验证和处理？",
            [
                "Inspect per-task input and shuffle sizes.",
                "Pre-aggregate locally or split the hot key.",
                "Combine partial sums at the original grain before cumulative windows.",
            ],
            "Why is splitting a running total more difficult than splitting a sum?",
        ),
    ],
    [
        sql_part(
            STOCK_SCHEMA,
            STOCK_CASES,
            preview="moves",
            title="Daily movement",
            zh="每日库存变动",
            prompt=STOCK_EN
            + "Return `(sku, day, net_units, scans)` per item and day. Keep days with zero net movement. Sort by SKU then day ascending.",
            prompt_zh=STOCK_ZH
            + "按商品、日期返回 `(sku, day, net_units, scans)`，即净变动量与扫描行数。净变动为零的日期也要保留。按商品、日期依次升序。",
            term=("Net movement", "Signed sum of stock changes.", "净变动", "带符号的出入库数量之和。"),
            reference="""
                SELECT sku, day, SUM(delta) AS net_units, COUNT(*) AS scans
                FROM moves GROUP BY sku, day ORDER BY sku, day;
            """,
            defects=[
                ("ORDER BY", "HAVING SUM(delta) <> 0 ORDER BY", "A net-zero day can still contain scans.")
            ],
            hints=[
                ("Use the signed delta.", "保留变动量的正负号。"),
                ("Group on both keys.", "按两个键分组。"),
                ("Count every row, including zero deltas.", "统计所有行，包括零变动行。"),
            ],
            expected=[
                [
                    ["A", 1, -2, 2],
                    ["A", 2, 1, 1],
                    ["A", 3, 4, 1],
                    ["A", 4, -3, 1],
                    ["B", 1, 2, 1],
                    ["B", 2, -1, 1],
                    ["B", 3, -2, 1],
                    ["B", 5, 0, 1],
                ],
                [["X", 4, 0, 2], ["X", 6, 1, 1]],
                [
                    ["S", 0, -1, 1],
                    ["S", 1, 1, 1],
                    ["S", 2, -2, 1],
                    ["S", 3, 0, 1],
                    ["S", 4, 2, 1],
                    ["S", 6, -1, 1],
                    ["S", 7, -1, 1],
                    ["Y", 5, -1, 1],
                    ["Y", 6, -1, 1],
                ],
                [],
            ],
            complexity=("O(N log N)", "O(N)"),
        ),
        sql_part(
            STOCK_SCHEMA,
            STOCK_CASES,
            preview="moves",
            title="First negative close",
            zh="首次负库存日",
            prompt=STOCK_EN
            + "A daily close includes all movements up to and including that day. For each SKU that ever closes below zero, return its first negative close as `(sku, day, balance)`. Ignore temporary intraday dips. Sort by SKU.",
            prompt_zh=STOCK_ZH
            + "日结库存包含截至当日的全部流水。对曾经日结库存为负的商品，输出第一次出现负库存的 `(sku, day, balance)`。忽略日内短暂的负值，按商品升序。",
            term=(
                "Closing balance",
                "Inventory after all movements for a day.",
                "日结库存",
                "当天全部流水记账后的库存。",
            ),
            reference=BALANCES
            + """, negative AS (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY sku ORDER BY day) AS rn
    FROM balances WHERE balance < 0
)
SELECT sku, day, balance FROM negative WHERE rn = 1 ORDER BY sku;""",
            defects=[("balance < 0", "balance <= 0", "Zero inventory is not a negative close.")],
            hints=[
                ("Collapse each day first.", "先合并同一天的记录。"),
                ("Accumulate by SKU in day order.", "在商品内按日期累计。"),
                ("Rank only negative closes.", "只对负库存日编号。"),
            ],
            expected=[[["A", 1, -2], ["B", 3, -1]], [], [["S", 0, -1], ["Y", 5, -1]], []],
            complexity=("O(N log N)", "O(N)"),
        ),
        sql_part(
            STOCK_SCHEMA,
            STOCK_CASES,
            preview="moves",
            title="Longest recorded shortage",
            zh="最长连续负库存区间",
            prompt=STOCK_EN
            + "Compute cumulative end-of-day balances. A shortage run consists of consecutive integer days with negative closes. A missing day breaks a run but does not reset the balance. For each affected SKU return `(sku, first_day, last_day, days)` for its longest run. Break ties by earliest start. Order by SKU.",
            prompt_zh=STOCK_ZH
            + "按天累计得到日结库存。连续自然日的日结库存均为负才构成连续区间。缺少记录的日期会中断区间，但不会重置库存。每个出现过负库存的商品返回最长区间 `(sku, first_day, last_day, days)`，长度相同取开始最早的。按商品升序。",
            term=(
                "Run",
                "A maximal sequence of consecutive qualifying days.",
                "连续区间",
                "由连续且满足条件的自然日组成的最大区间。",
            ),
            reference=BALANCES
            + """, tagged AS (
    SELECT sku, day, day - ROW_NUMBER() OVER (PARTITION BY sku ORDER BY day) AS grp
    FROM balances WHERE balance < 0
), runs AS (
    SELECT sku, MIN(day) AS first_day, MAX(day) AS last_day, COUNT(*) AS days
    FROM tagged GROUP BY sku, grp
), ranked AS (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY sku ORDER BY days DESC, first_day ASC) AS rn FROM runs
)
SELECT sku, first_day, last_day, days FROM ranked WHERE rn = 1 ORDER BY sku;""",
            defects=[("first_day ASC", "first_day DESC", "Prefer the earliest start for equal-length runs.")],
            hints=[
                ("Calculate balances before filtering.", "先计算库存再筛选。"),
                ("A gap changes day minus row number.", "日期减行号的差在缺口处变化。"),
                (
                    "Aggregate each island and rank by length then start.",
                    "按连续区间聚合，再按长度和起点排序。",
                ),
            ],
            expected=[[["A", 1, 2, 2], ["B", 3, 3, 1]], [], [["S", 2, 3, 2], ["Y", 5, 6, 2]], []],
            complexity=("O(N log N)", "O(N)"),
        ),
    ],
)


ACCESS_SCHEMA = (
    "CREATE TABLE grants(id INTEGER PRIMARY KEY, account TEXT, start_day INTEGER, end_day INTEGER);"
)
ACCESS_CASES = [
    (
        "nested_and_touching",
        """
        INSERT INTO grants VALUES (1,'a',0,8),(2,'a',2,3),(3,'a',6,10),(4,'a',10,12),
          (5,'b',3,6),(6,'b',8,NULL),(7,'c',6,8),(8,'z',14,18);
    """,
    ),
    (
        "clip_and_gap",
        """
        INSERT INTO grants VALUES (1,'x',-2,2),(2,'x',4,6),(3,'y',2,4),
          (4,'z',-4,0),(5,'x',4,6),(6,'k',9,9);
    """,
    ),
    (
        "unbounded_and_duplicate",
        """
        INSERT INTO grants VALUES (1,'k',-2,NULL),(2,'k',0,14),(3,'w',1,4),
          (4,'m',2,3),(5,'w',3,7),(6,'m',6,7);
    """,
    ),
    ("outside_only", "INSERT INTO grants VALUES (1,'p',14,NULL),(2,'q',5,2),(3,'r',-9,-2);"),
]
CLIPPED = """
WITH bounds AS (
    SELECT id, account, MAX(start_day, 0) AS lo, MIN(COALESCE(end_day, 14), 14) AS hi
    FROM grants
), valid AS (
    SELECT * FROM bounds WHERE lo < hi
)
"""
MERGED = (
    CLIPPED
    + """, previous AS (
    SELECT *, MAX(hi) OVER (
        PARTITION BY account ORDER BY lo, hi, id
        ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
    ) AS prior_end FROM valid
), tagged AS (
    SELECT *, SUM(CASE WHEN prior_end IS NULL OR lo > prior_end THEN 1 ELSE 0 END)
        OVER (PARTITION BY account ORDER BY lo, hi, id) AS grp FROM previous
), spans AS (
    SELECT account, MIN(lo) AS start_day, MAX(hi) AS end_day
    FROM tagged GROUP BY account, grp
)
"""
)
WINDOW = "Each grant covers integer days in `[start_day, end_day)`. NULL end means ongoing. Clip to `[0, 14)` and discard empty or reversed intervals. "
WINDOW_ZH = "每条授权覆盖整数日区间 `[start_day, end_day)`，结束日为空表示持续有效。先截取与 `[0, 14)` 的交集，丢弃空区间和反向区间。"

ACCESS = question_set(
    "entitlements",
    "senior",
    "Subscription Coverage and Peak Entitlements",
    "订阅授权区间与并发账户峰值",
    "Clip access periods, merge overlapping grants per account and measure simultaneous coverage.",
    "按观察窗口裁剪授权记录，合并同账户重叠区间，计算同时有效的账户数峰值。",
    [
        discussion(
            "Subscription interval contracts",
            "订阅区间的数据约定",
            "Finance and product disagree about active subscriptions on renewal day. How would you agree on a contract for timestamps and corrections?",
            "财务和产品对续费当天的有效订阅数有分歧。如何统一时间戳和更正记录的口径？",
            [
                "Define inclusive start, exclusive end, timezone and business day.",
                "Document cancellation and grace periods.",
                "Version metric definitions and backfill consistently.",
            ],
            "How would you separate what was true from what was known at billing time?",
        ),
        discussion(
            "Interval joins at scale",
            "大规模区间关联",
            "Expanding ten years of entitlements to account-days exceeds memory. How would you calculate a daily active count with less intermediate data?",
            "十年的授权记录展开到账户日粒度后内存不足。如何减少中间数据并计算每日有效账户数？",
            [
                "Merge intervals within each account.",
                "Sum signed boundary changes before a cumulative scan.",
                "Carry opening counts across date partitions.",
            ],
            "How do late cancellations change the recomputation range?",
        ),
        discussion(
            "Verifying a metric migration",
            "验证指标迁移",
            "A new entitlement pipeline matches yesterday's total but disagrees for individual accounts. What would block its release?",
            "新授权管道与旧版昨天的总数一致，但部分账户结果不同。哪些差异会阻止上线？",
            [
                "Compare account-level symmetric differences and segment by cause.",
                "Check explicit invariants and boundary fixtures.",
                "Shadow run and retain a rollback path.",
            ],
            "How do you handle a documented bug in the legacy pipeline?",
        ),
    ],
    [
        sql_part(
            ACCESS_SCHEMA,
            ACCESS_CASES,
            preview="grants",
            title="Billable grant days",
            zh="单条授权的有效天数",
            prompt=WINDOW
            + "Audit individual records before deduplication. Return `(id, account, covered_days)` per surviving grant, ordered by id. Overlaps between different rows count separately here.",
            prompt_zh=WINDOW_ZH
            + "在去重前审计原始授权。对每条保留的记录返回 `(id, account, covered_days)`，按 id 升序。不同记录间重叠的部分在本题中分别计数。",
            term=(
                "Half-open interval",
                "The right endpoint is excluded.",
                "左闭右开区间",
                "包含起点，不包含终点。",
            ),
            reference=CLIPPED + "SELECT id, account, hi - lo AS covered_days FROM valid ORDER BY id;",
            defects=[
                ("lo < hi", "lo <= hi", "Drop zero-duration intersections."),
                ("MAX(start_day, 0)", "start_day", "Exclude coverage before day zero."),
            ],
            hints=[
                ("Replace an ongoing end with the horizon.", "将持续有效的结束日设为窗口上界。"),
                ("Clip both endpoints.", "裁剪两端。"),
                ("Only positive differences survive.", "只保留差值为正的记录。"),
            ],
            expected=[
                [[1, "a", 8], [2, "a", 1], [3, "a", 4], [4, "a", 2], [5, "b", 3], [6, "b", 6], [7, "c", 2]],
                [[1, "x", 2], [2, "x", 2], [3, "y", 2], [5, "x", 2]],
                [[1, "k", 14], [2, "k", 14], [3, "w", 3], [4, "m", 1], [5, "w", 4], [6, "m", 1]],
                [],
            ],
            complexity=("O(N log N)", "O(N)"),
        ),
        sql_part(
            ACCESS_SCHEMA,
            ACCESS_CASES,
            preview="grants",
            title="Merge continuous coverage",
            zh="合并连续授权",
            prompt=WINDOW
            + "For each account merge overlapping or touching grants into maximal continuous periods. Inputs can be nested or duplicated. Return `(account, start_day, end_day)` using exclusive ends, sorted by account then start day. Do not expand intervals into individual days.",
            prompt_zh=WINDOW_ZH
            + "对每个账户，将重叠或首尾相接的授权合并成最长连续区间。记录可能嵌套或重复。输出 `(account, start_day, end_day)`，结束日仍不包含，按账户、开始日依次升序。不要展开为逐日明细。",
            term=(
                "Frontier",
                "The furthest end reached by earlier intervals.",
                "覆盖边界",
                "此前所有区间能覆盖到的最远终点。",
            ),
            reference=MERGED + "SELECT account, start_day, end_day FROM spans ORDER BY account, start_day;",
            defects=[("lo > prior_end", "lo >= prior_end", "Touching intervals form one continuous period.")],
            hints=[
                ("Sort starts within each account.", "每个账户按起点排序。"),
                ("A nested row can end before its parent.", "内层记录可能比外层更早结束。"),
                (
                    "Compare each start with the maximum of all preceding ends, then sum break flags.",
                    "将起点与此前最大终点比较，再累计断点标记。",
                ),
            ],
            expected=[
                [["a", 0, 12], ["b", 3, 6], ["b", 8, 14], ["c", 6, 8]],
                [["x", 0, 2], ["x", 4, 6], ["y", 2, 4]],
                [["k", 0, 14], ["m", 2, 3], ["m", 6, 7], ["w", 1, 7]],
                [],
            ],
            complexity=("O(N log N)", "O(N)"),
        ),
        sql_part(
            ACCESS_SCHEMA,
            ACCESS_CASES,
            preview="grants",
            title="First day of peak usage",
            zh="首次达到并发峰值的日期",
            prompt=WINDOW
            + "Return a single row `(day, active_accounts)` for the earliest day with the largest positive number of distinct covered accounts. Return no rows if there is no coverage. An account with multiple grants still counts once. Use interval boundaries without generating an account-day table.",
            prompt_zh=WINDOW_ZH
            + "返回有效账户数达到正峰值的最早一天，输出单行 `(day, active_accounts)`。完全没有有效授权则不返回任何行。一个账户有多条授权也只算一次。请使用区间边界计算，不要生成账户日明细表。",
            term=(
                "Sweep line",
                "Track changes in coverage at sorted boundaries.",
                "扫描线",
                "在排序后的边界上累计覆盖人数变化。",
            ),
            reference=MERGED
            + """, events AS (
    SELECT start_day AS day, 1 AS delta FROM spans UNION ALL
    SELECT end_day, -1 FROM spans
), counts AS (
    SELECT day, SUM(SUM(delta)) OVER (ORDER BY day) AS active_accounts
    FROM events GROUP BY day
)
SELECT day, active_accounts FROM counts WHERE active_accounts > 0
ORDER BY active_accounts DESC, day ASC LIMIT 1;""",
            defects=[
                (
                    "day ASC LIMIT",
                    "day DESC LIMIT",
                    "Return the earliest peak even when adjacent changes have zero net effect.",
                )
            ],
            hints=[
                ("Resolve overlaps within each account first.", "先消除单账户内部重叠。"),
                ("Combine arrivals and departures at the same boundary.", "合并同一时点的生效与失效事件。"),
                (
                    "Rank the running total by count descending then day ascending.",
                    "累计后按账户数降序、日期升序取首行。",
                ),
            ],
            expected=[[[3, 2]], [[0, 1]], [[2, 3]], []],
            complexity=("O(N log N)", "O(N)"),
        ),
    ],
)

SQL_SETS = [CAFE, DELIVERY, EXPERIMENT, STOCK, ACCESS]
