from __future__ import annotations

from dataclasses import dataclass

from .models import PolicyAnalysisResult, PolicyOpportunityBoard, PolicyOpportunityStock


@dataclass(frozen=True, slots=True)
class ThemeRule:
    board_name: str
    theme: str
    keywords: tuple[str, ...]
    thesis: str
    catalyst: str
    stocks: tuple[tuple[str, str, str], ...]
    base_confidence: float = 58.0


class PolicySignalAnalyzer:
    """Analyze policy/news text and infer potential beneficiary boards and stocks."""

    POSITIVE_KEYWORDS = (
        "支持",
        "推进",
        "加快",
        "鼓励",
        "试点",
        "规划",
        "方案",
        "意见",
        "会议",
        "专项",
        "补贴",
        "财政",
        "发改委",
        "工信部",
        "国常会",
        "产业化",
    )
    NEGATIVE_KEYWORDS = (
        "限制",
        "整治",
        "处罚",
        "压降",
        "收紧",
        "降价",
        "集采",
        "问责",
        "暂停",
        "去化",
    )
    HIGH_RISK_KEYWORDS = ("限制", "处罚", "收紧", "问责", "暂停")

    THEME_RULES = (
        ThemeRule(
            board_name="半导体",
            theme="国产替代",
            keywords=("半导体", "芯片", "集成电路", "国产替代", "光刻", "EDA", "先进制程", "算力芯片"),
            thesis="政策若继续偏向科技自主可控，半导体设备、材料和算力芯片容易先受益。",
            catalyst="自主可控和产业链补短板通常会先传导到设备、材料和高端芯片环节。",
            stocks=(
                ("北方华创", "002371", "设备平台型龙头，政策催化时弹性和辨识度较高"),
                ("中微公司", "688012", "刻蚀设备核心标的，受益于资本开支和国产替代"),
                ("寒武纪", "688256", "AI 算力芯片辨识度高，容易承接科技政策预期"),
            ),
            base_confidence=64.0,
        ),
        ThemeRule(
            board_name="机器人",
            theme="智能制造",
            keywords=("机器人", "人形机器人", "具身智能", "自动化", "工业机器人", "智能制造"),
            thesis="制造升级或智能化政策发酵时，机器人和自动化链条容易形成主题扩散。",
            catalyst="政策更容易先提升市场对人形机器人、伺服、控制器和本体环节的预期。",
            stocks=(
                ("埃斯顿", "002747", "工业机器人本体龙头，具备主题扩散时的高辨识度"),
                ("拓斯达", "300607", "自动化装备弹性较好，适合政策主题催化"),
                ("巨轮智能", "002031", "题材属性强，情绪升温阶段更容易被资金关注"),
            ),
            base_confidence=60.0,
        ),
        ThemeRule(
            board_name="算力",
            theme="AI 基建",
            keywords=("算力", "人工智能", "AI", "大模型", "智算中心", "数据中心", "服务器", "GPU"),
            thesis="若政策强调数字经济和 AI 基建，算力、服务器和光模块更容易获得资金关注。",
            catalyst="政策预期会先映射到算力建设、服务器采购和高景气通信环节。",
            stocks=(
                ("浪潮信息", "000977", "服务器核心标的，适合承接算力建设预期"),
                ("中际旭创", "300308", "高景气光模块龙头，算力投资加强时容易受益"),
                ("寒武纪", "688256", "算力芯片方向弹性较大，适合主题行情"),
            ),
            base_confidence=62.0,
        ),
        ThemeRule(
            board_name="低空经济",
            theme="新质生产力",
            keywords=("低空经济", "无人机", "eVTOL", "低空空域", "通航", "飞行汽车"),
            thesis="低空经济类政策容易催化整机、运营、发动机及配套链条的情绪提升。",
            catalyst="空域开放和试点推进会先强化市场对整机和运营平台的预期。",
            stocks=(
                ("万丰奥威", "002085", "低空整机与轻量化方向辨识度高"),
                ("中信海直", "000099", "运营平台属性明显，适合政策试点催化"),
                ("宗申动力", "001696", "发动机链条弹性较强，主题活跃时受关注"),
            ),
            base_confidence=61.0,
        ),
        ThemeRule(
            board_name="电网设备",
            theme="能源安全",
            keywords=("电网", "特高压", "智能电网", "变压器", "新型电力系统", "配网", "电力设备"),
            thesis="电网投资类政策往往更偏中线，容易催化电网设备和二次设备方向。",
            catalyst="稳增长和能源安全主题下，特高压和智能电网通常有较强确定性。",
            stocks=(
                ("国电南瑞", "600406", "电网自动化龙头，确定性较高"),
                ("许继电气", "000400", "二次设备核心标的，受益于电网投资升级"),
                ("平高电气", "600312", "高压开关设备龙头，适合特高压主线催化"),
            ),
            base_confidence=59.0,
        ),
        ThemeRule(
            board_name="商业航天",
            theme="军工科技",
            keywords=("商业航天", "卫星互联网", "军工", "国防", "卫星", "航空发动机", "航天"),
            thesis="若政策偏向国防科技或卫星互联网，军工科技链条可能获得阶段性关注。",
            catalyst="航天发射、卫星组网和军工订单预期通常会先映射到核心平台公司。",
            stocks=(
                ("中国卫星", "600118", "卫星平台龙头，卫星互联网政策时更受关注"),
                ("航发动力", "600893", "航空发动机核心标的，军工主线确定性高"),
                ("中航沈飞", "600760", "整机平台属性强，适合军工主线升温"),
            ),
            base_confidence=58.0,
        ),
        ThemeRule(
            board_name="创新药",
            theme="生物医药",
            keywords=("创新药", "生物医药", "医疗器械", "审评审批", "医保支持", "创新医疗"),
            thesis="医药支持性政策更容易先修复创新药和高端器械方向的风险偏好。",
            catalyst="审评提速、医保支持和产业扶持会先改善市场对创新药主线的预期。",
            stocks=(
                ("恒瑞医药", "600276", "创新药平台型龙头，政策改善时承接力较强"),
                ("百济神州", "688235", "创新药高弹性代表，适合风险偏好回升阶段"),
                ("联影医疗", "688271", "高端医疗器械核心标的，受益于国产替代"),
            ),
            base_confidence=56.0,
        ),
        ThemeRule(
            board_name="数据要素",
            theme="数字中国",
            keywords=("数据要素", "数据资产", "数字中国", "信创", "政务云", "网络安全", "数字经济"),
            thesis="数字中国和数据要素政策更容易催化信创、数据资产和安全方向。",
            catalyst="政策若偏向数据流通和政企数字化，平台软件和安全标的更易先启动。",
            stocks=(
                ("深信服", "300454", "网络安全核心标的，适合政策驱动型行情"),
                ("中国软件", "600536", "信创平台龙头，容易承接政企数字化预期"),
                ("太极股份", "002368", "政务信息化属性明显，适合数据要素主题"),
            ),
            base_confidence=57.0,
        ),
    )

    def analyze(self, text: str) -> PolicyAnalysisResult:
        cleaned = str(text or "").strip()
        if not cleaned:
            return PolicyAnalysisResult(
                input_text="",
                sentiment_label="待输入",
                risk_label="待评估",
                summary="请先粘贴政策、新闻或舆情摘要，再进行分析。",
                opportunities=[],
            )

        positive_hits = self._collect_hits(cleaned, self.POSITIVE_KEYWORDS)
        negative_hits = self._collect_hits(cleaned, self.NEGATIVE_KEYWORDS)
        high_risk_hits = self._collect_hits(cleaned, self.HIGH_RISK_KEYWORDS)

        opportunities: list[PolicyOpportunityBoard] = []
        for rule in self.THEME_RULES:
            matches = self._collect_hits(cleaned, rule.keywords)
            if not matches:
                continue
            confidence = rule.base_confidence + len(matches) * 6 + len(positive_hits) * 1.5 - len(negative_hits) * 2.5
            confidence = max(35.0, min(92.0, round(confidence, 1)))
            selected_stocks = [
                PolicyOpportunityStock(name=name, symbol=symbol, reason=reason)
                for name, symbol, reason in rule.stocks[:3]
            ]
            opportunities.append(
                PolicyOpportunityBoard(
                    board_name=rule.board_name,
                    theme=rule.theme,
                    confidence=confidence,
                    catalyst=rule.catalyst,
                    thesis=rule.thesis,
                    keywords=matches[:5],
                    stocks=selected_stocks,
                )
            )

        opportunities.sort(key=lambda item: item.confidence, reverse=True)
        sentiment_label = self._sentiment_label(len(positive_hits), len(negative_hits))
        risk_label = self._risk_label(len(high_risk_hits), len(negative_hits))
        summary = self._build_summary(opportunities, sentiment_label, risk_label)

        return PolicyAnalysisResult(
            input_text=cleaned,
            sentiment_label=sentiment_label,
            risk_label=risk_label,
            summary=summary,
            opportunities=opportunities[:5],
        )

    def _collect_hits(self, text: str, keywords: tuple[str, ...]) -> list[str]:
        hits = [keyword for keyword in keywords if keyword and keyword.lower() in text.lower()]
        return list(dict.fromkeys(hits))

    def _sentiment_label(self, positive_count: int, negative_count: int) -> str:
        if positive_count >= negative_count + 2:
            return "偏利多"
        if negative_count >= positive_count + 2:
            return "偏谨慎"
        return "中性观察"

    def _risk_label(self, high_risk_count: int, negative_count: int) -> str:
        if high_risk_count >= 2 or negative_count >= 4:
            return "风险较高"
        if negative_count >= 2:
            return "风险可控"
        return "风险较低"

    def _build_summary(
        self,
        opportunities: list[PolicyOpportunityBoard],
        sentiment_label: str,
        risk_label: str,
    ) -> str:
        if not opportunities:
            return "当前文本里没有识别出足够清晰的政策受益主线，建议补充更完整的政策或新闻摘要。"
        top_names = "、".join(item.board_name for item in opportunities[:3])
        return f"本次政策舆情解读偏向{sentiment_label}，整体{risk_label}。当前更值得优先跟踪的方向是：{top_names}。"
