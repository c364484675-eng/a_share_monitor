from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any


WEEKDAY_LABELS = {
    0: "周一",
    1: "周二",
    2: "周三",
    3: "周四",
    4: "周五",
    5: "周六",
    6: "周日",
}


def _weekday_label(value: int) -> str:
    return WEEKDAY_LABELS.get(value, "未知")


def build_weekly_rhythm(
    *,
    now: datetime,
    market: dict[str, Any],
    intraday_boards: list[dict[str, Any]],
) -> dict[str, Any]:
    weekday = now.weekday()
    market_change = float(market.get("index_pct_change") or 0.0)
    advancing_ratio = float(market.get("advancing_ratio") or 0.0)
    strong_count = sum(1 for board in intraday_boards if board.get("intraday", {}).get("stage") == "强势确认")
    potential_count = sum(1 for board in intraday_boards if board.get("intraday", {}).get("stage") == "潜在启动")
    conflict_count = sum(1 for board in intraday_boards if board.get("intraday", {}).get("stage") == "冲高分歧")

    market_mode = "均衡"
    total_position = "40%-55%"
    new_position = "10%-20%"
    single_stock_limit = "8%-12%"
    rhythm_note = "主线确认度一般，先做精选试错。"

    if market_change >= 0.8 and advancing_ratio >= 0.58 and strong_count >= 2:
        market_mode = "进攻"
        total_position = "60%-75%"
        new_position = "20%-30%"
        single_stock_limit = "12%-18%"
        rhythm_note = "指数和主线共振，可以围绕强势板块做进攻。"
    elif market_change < 0 or conflict_count >= max(2, strong_count + 1):
        market_mode = "防守"
        total_position = "20%-35%"
        new_position = "0%-10%"
        single_stock_limit = "5%-8%"
        rhythm_note = "分歧和回撤压力偏大，以防守和去弱留强为主。"
    elif potential_count >= 2:
        market_mode = "均衡偏进攻"
        total_position = "45%-60%"
        new_position = "15%-25%"
        single_stock_limit = "8%-12%"
        rhythm_note = "潜在启动板块较多，适合低位试错，不适合无差别追高。"

    today_title, today_action = _today_card_by_weekday(weekday, market_mode)
    tomorrow_title, tomorrow_action = _tomorrow_card_by_weekday(weekday, market_mode)

    return {
        "week_label": f"{now.month}.{now.day}-{(now + timedelta(days=4)).month}.{(now + timedelta(days=4)).day}",
        "today_label": f"{_weekday_label(weekday)} 节奏提示",
        "market_mode": market_mode,
        "rhythm_note": rhythm_note,
        "position_plan": {
            "total_position": total_position,
            "new_position": new_position,
            "single_stock_limit": single_stock_limit,
        },
        "cards": [
            {
                "phase": "今日",
                "accent": "red",
                "title": today_title,
                "action": today_action,
            },
            {
                "phase": "明日",
                "accent": "pink",
                "title": tomorrow_title,
                "action": tomorrow_action,
            },
            {
                "phase": "节前",
                "accent": "amber",
                "title": "通用节前剧本",
                "action": "节前默认降低总仓，减少高波动题材暴露，优先兑现大涨票，保留低位核心方向。",
            },
            {
                "phase": "节后",
                "accent": "green",
                "title": "通用节后剧本",
                "action": "节后先观察主线是否回流，再决定加仓，优先看政策催化和节前最强方向能否延续。",
            },
        ],
    }


def _today_card_by_weekday(weekday: int, market_mode: str) -> tuple[str, str]:
    if weekday == 0:
        return "试仓观察窗口", "周一先看主线是否清晰，适合轻仓试错，不适合满仓冲动开打。"
    if weekday in {1, 2}:
        if market_mode == "进攻":
            return "主线强化窗口", "可围绕最强主线做低吸和回流跟踪，但不追最后一笔加速。"
        return "主线筛选窗口", "优先筛出真正持续流入的主线，弱跟风及时剔除。"
    if weekday == 3:
        return "去弱留强窗口", "周四更看兑现和切换，强者留、弱者减，减少临近周末的冲动交易。"
    if weekday == 4:
        return "防守收缩窗口", "周五默认更重风控，缩减低胜率试错，只保留最强核心仓位。"
    return "非交易日剧本", "非交易日更适合做复盘、整理板块逻辑和次周计划。"


def _tomorrow_card_by_weekday(weekday: int, market_mode: str) -> tuple[str, str]:
    next_day = (weekday + 1) % 7
    if next_day in {1, 2} and market_mode == "进攻":
        return "确认后加仓", "如果主线明天继续扩散，可把仓位向最强方向集中，但单票仓位不要失控。"
    if next_day == 3:
        return "分歧验证日", "明天重点观察分歧后的回流强度，不能回流的方向先降频。"
    if next_day == 4:
        return "周五防守日", "明天若无新增催化，优先减弱留强，降低周末不确定性。"
    if next_day == 0:
        return "下周准备日", "若临近周末，提前准备下周主线名单，减少无计划持仓。"
    return "次日延续观察", "明天先验证今天的强势板块能否延续，再决定是否加码。"


def build_battle_zones(boards: list[dict[str, Any]]) -> list[dict[str, Any]]:
    core = []
    attack = []
    observe = []
    reduce = []

    for board in boards:
        intraday = board.get("intraday", {})
        score = float(board.get("score", {}).get("total_score") or 0.0)
        stage = intraday.get("stage", "")
        metrics = board.get("metrics", {})
        board_change = float(metrics.get("board_change_pct") or 0.0)
        limit_up = int(metrics.get("limit_up_count") or 0)
        high_fade = float(metrics.get("intraday_high_fade_ratio") or 0.0)
        # “前期涨幅很大/位置偏高”提示：板块当日涨幅很大、或涨幅偏大且涨停密集，
        # 或冲高回落明显 -> 说明已经拉升较多，追高风险大。(板块层无多日K线，用当日过热信号近似)
        overheated = (
            board_change >= 5.0
            or (board_change >= 3.5 and limit_up >= 3)
            or (board_change >= 4.0 and high_fade >= 0.15)
        )
        item = {
            "name": board.get("name", ""),
            "stage": stage or "仅观察",
            "score": round(score, 1),
            "summary": intraday.get("reason") or board.get("score", {}).get("summary", ""),
            "board_change_pct": round(board_change, 2),
            "limit_up_count": limit_up,
            "overheated": overheated,
        }
        if stage == "强势确认" and score >= 75:
            core.append(item)
        elif stage in {"强势确认", "潜在启动"} and score >= 60:
            attack.append(item)
        elif stage == "冲高分歧" or score < 40:
            reduce.append(item)
        else:
            observe.append(item)

    return [
        {"zone": "核心加仓区", "accent": "green", "boards": core[:4], "tip": "只保留最强主线，适合核心仓位。"},
        {"zone": "进攻试错区", "accent": "red", "boards": attack[:4], "tip": "适合低位试错和分歧回流跟踪。"},
        {"zone": "观察潜伏区", "accent": "blue", "boards": observe[:4], "tip": "先观察是否形成扩散，不急着重仓。"},
        {"zone": "减频回避区", "accent": "amber", "boards": reduce[:4], "tip": "冲高分歧或强度不足，优先降频。"},
    ]


def _stock_strength(item: dict[str, Any]) -> float:
    """个股强度评分(0-100)：涨幅 + 多板块叠加加分 - 追高扣分。"""
    pct = float(item.get("pct_change") or 0.0)
    board_count = int(item.get("board_count") or 0)
    score = 0.0
    score += _clamp_local(max(pct, 0.0) / 10.0 * 52.0, 0.0, 52.0)  # 涨幅最高 52
    score += min(board_count, 3) * 12.0                            # 叠加最高 36
    if item.get("caution"):
        score -= 12.0
    if item.get("active") is False:
        score -= 6.0  # 已留存但本批未再活跃，强度略降
    return round(max(0.0, min(100.0, score)), 1)


def _clamp_local(value: float, low: float, high: float) -> float:
    return max(low, min(high, value))


def build_stock_battle_zones(
    open_pool: list[dict[str, Any]],
    reduce_pool: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """个股作战分区：把今日开仓池(+减仓池)的个股按强度/位置分到四个区。

    每只票带所属板块标签(boards)和强度分(strength)。下游按区固定展示 6 条、超过可滑动。
    """
    core: list[dict[str, Any]] = []
    attack: list[dict[str, Any]] = []
    observe: list[dict[str, Any]] = []
    avoid: list[dict[str, Any]] = []

    def _norm(item: dict[str, Any]) -> dict[str, Any]:
        boards = item.get("boards") or ([item["board_name"]] if item.get("board_name") else [])
        return {
            "name": item.get("name", ""),
            "symbol": item.get("symbol", ""),
            "pct_change": round(float(item.get("pct_change") or 0.0), 2),
            "boards": boards,
            "board_count": int(item.get("board_count") or len(boards) or 0),
            "caution": bool(item.get("caution")),
            "hint": item.get("hint", ""),
            "strength": _stock_strength(item),
        }

    for item in open_pool:
        z = _norm(item)
        if z["caution"]:
            avoid.append(z)                                   # 追高谨慎 -> 减频回避
        elif z["board_count"] >= 2 or z["strength"] >= 70:
            core.append(z)                                    # 多主线共振/高强度 -> 核心
        elif item.get("active") is False:
            observe.append(z)                                 # 已留存、本批未活跃 -> 观察潜伏
        else:
            attack.append(z)                                  # 其余活跃候选 -> 进攻试错

    for item in reduce_pool:
        avoid.append(_norm(item))

    def _ranked(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
        seen: set[str] = set()
        out: list[dict[str, Any]] = []
        for it in sorted(items, key=lambda x: x["strength"], reverse=True):
            key = it.get("symbol") or it.get("name")
            if key in seen:
                continue
            seen.add(key)
            out.append(it)
        return out

    return [
        {"zone": "核心加仓区", "accent": "green", "stocks": _ranked(core), "tip": "多主线共振、强度高，适合核心仓位优先关注。"},
        {"zone": "进攻试错区", "accent": "red", "stocks": _ranked(attack), "tip": "活跃候选，适合轻仓低吸试错。"},
        {"zone": "观察潜伏区", "accent": "blue", "stocks": _ranked(observe), "tip": "曾入池、当前未再活跃，先观察是否回流。"},
        {"zone": "减频回避区", "accent": "amber", "stocks": _ranked(avoid), "tip": "追高谨慎或冲高分歧，优先降频回避。"},
    ]


def build_trade_pools(boards: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    open_pool: list[dict[str, Any]] = []
    reduce_pool: list[dict[str, Any]] = []

    for board in boards:
        intraday = board.get("intraday", {})
        stage = intraday.get("stage", "")
        # 取较多候选(含追加在领涨梯队之后的“低位补涨”票)，最终再按“可买优先”
        # 排序并全局截断，避免补涨候选被 [:3] 截掉。
        for stock in intraday.get("preferred_stocks", [])[:10]:
            # 涨停/接近涨停或涨幅过大 -> 追高需谨慎，但保留在开仓池并标注 caution，
            # 而不是直接剔除(否则强势板块只有领涨股可见时，开仓池会被清空)。
            caution = bool(stock.get("avoid_chasing")) or bool(stock.get("is_limit_up"))
            item = {
                "name": stock.get("name", ""),
                "symbol": stock.get("symbol", ""),
                "pct_change": round(float(stock.get("pct_change") or 0.0), 2),
                "board_name": board.get("name", ""),
                "hint": stock.get("intraday_hint") or stock.get("reason", ""),
                "caution": caution,
            }
            if stage in {"强势确认", "潜在启动"}:
                open_pool.append(item)
            if stage == "冲高分歧":
                reduce_pool.append(item)

    def _aggregate(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
        # 按个股聚合：同一只票出现在多个板块/概念时合并，记下全部板块，
        # 叠加数(board_count)越多说明多主线共振，是更强的候选信号。
        merged: dict[str, dict[str, Any]] = {}
        for item in items:
            symbol = item.get("symbol", "")
            if not symbol:
                continue
            board_name = item.get("board_name", "")
            current = merged.get(symbol)
            if current is None:
                boards_list = [board_name] if board_name else []
                merged[symbol] = {
                    **item,
                    "boards": boards_list,
                    "board_count": len(boards_list),
                    # 取涨幅更低的一条作为代表(更偏“可买/补涨”视角)，叠加再单独加分。
                }
                continue
            if board_name and board_name not in current["boards"]:
                current["boards"].append(board_name)
                current["board_count"] = len(current["boards"])
            # 多板块时主板块名展示成叠加标签，保留较低涨幅与较温和(非追高)的代表口径。
            if not item.get("caution") and current.get("caution"):
                current["caution"] = False
                current["pct_change"] = item["pct_change"]
                current["hint"] = item.get("hint") or current.get("hint", "")
        return list(merged.values())

    # 排序：可买(非追高)优先 -> 多板块叠加优先 -> 涨幅从高到低
    open_sorted = sorted(
        _aggregate(open_pool),
        key=lambda item: (item.get("caution", False), -item.get("board_count", 0), -item["pct_change"]),
    )
    reduce_sorted = sorted(
        _aggregate(reduce_pool),
        key=lambda item: (-item.get("board_count", 0), -item["pct_change"]),
    )

    return {
        "open_pool": open_sorted[:12],
        "reduce_pool": reduce_sorted[:8],
    }
