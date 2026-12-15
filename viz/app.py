import sys
from pathlib import Path

import altair as alt
import duckdb
import pandas as pd
import streamlit as st

ROOT = Path(__file__).resolve().parent.parent
DB = ROOT / "data" / "airport.duckdb"
sys.path.insert(0, str(ROOT / "pipeline"))
import queries as Q  

DIRECTION = {"출발": "departure", "도착": "arrival"}
MIN_FLIGHTS = 30   
TOP_N = 10         

st.set_page_config(page_title="인천공항 지연 × 기상", layout="wide")

# 색: 범주 1번(파랑)·2번(주황). 밝은/어두운 화면 모두에서 색각 이상 구분·대비 검사를 통과한 값
DARK = st.context.theme.type == "dark"
SERIES = ["#338ced", "#e76624"] if DARK else ["#257de0", "#f47230"]
INK = "#efefef" if DARK else "#191919"         # 값 라벨
INK_SUB = "#9c9c9c" if DARK else "#666666"     # 기준선, 연결선
SURFACE = "#171614" if DARK else "#ffffff"     # 점 둘레 띠(화면 배경색)
ROUND_TOP = {"cornerRadiusTopLeft": 4, "cornerRadiusTopRight": 4}
Y_AXIS_W = 60      # 날짜별 두 차트의 y축 폭을 같게 해서 날짜 위치를 맞춘다
PAIR_ROW, PAIR_PAD = 64, 120   # 점 쌍 차트: 한 줄 높이, 범례·축 여백


def load(direction):
    """queries.py의 SQL 6개를 실행해 표로 돌려준다. DB는 읽기 전용으로 열고 바로 닫는다."""
    with duckdb.connect(str(DB), read_only=True) as con:
        return {
            "summary": con.execute(Q.SUMMARY).df(),
            "hourly": con.execute(Q.HOURLY, [direction]).df(),
            "prop": con.execute(Q.PROP).df(),
            "weather": con.execute(Q.WEATHER, [direction]).df(),
            "daily": con.execute(Q.DAILY, [direction]).df(),
            "top": con.execute(Q.TOP_AIR, [direction, TOP_N]).df(),
        }


def strip_no(s):
    """'1) 60분 미만', '2)6~11시' 같은 정렬용 번호를 떼어 화면용 이름으로 만든다."""
    return s.str.replace(r"^\d\)\s*", "", regex=True)


def i_ga(word):
    """한글 받침에 맞춰 주격 조사(이/가)를 붙인다."""
    last = word[-1]
    has_final = "가" <= last <= "힣" and (ord(last) - 0xAC00) % 28 != 0
    return word + ("이" if has_final else "가")


def pct_axis(xmax):
    """0부터 xmax까지 비율 축: 눈금은 10% 또는 20% 간격."""
    step = 0.2 if xmax > 0.6 else 0.1
    ticks = [round(i * step, 2) for i in range(int(xmax / step) + 1)]
    return alt.Scale(domain=[0, xmax], nice=False), alt.Axis(format=".0%", values=ticks)


def table(df, cols):
    """표 보기용: 고른 컬럼만 한글 이름으로, 비율은 %로 바꾼다."""
    out = pd.DataFrame()
    for src, name in cols.items():
        if src not in df.columns:      # 예: 중앙값을 계산하지 않은 경우
            continue
        v = df[src]
        if src in ("delay_rate", "rain_share"):
            v = (v * 100).round(1)
        elif src in ("avg_delay", "median_delay", "max_delay"):
            v = v.round(1)
        out[name] = v
    return out


DELAY_COLS = {"flights": "편수", "delay_rate": "지연률(%)", "avg_delay": "평균 지연(분)",
              "median_delay": "지연 중앙값(분)", "max_delay": "최대 지연(분)"}
TIP_RATE = alt.Tooltip("delay_rate:Q", title="지연률", format=".1%")
TIP_N = alt.Tooltip("flights:Q", title="편수", format=",")
TIP_AVG = alt.Tooltip("avg_delay:Q", title="평균 지연(분)", format=".1f")
TIP_MED = alt.Tooltip("median_delay:Q", title="지연 중앙값(분)", format=".0f")


def delay_tips(df, first):
    """툴팁 목록: 앞부분(first) + 지연 지표. 중앙값은 데이터에 있을 때만 넣는다."""
    return first + [TIP_RATE, TIP_N, TIP_AVG] + ([TIP_MED] if "median_delay" in df.columns else [])


def dot_pair(df, cat, cat_order, cat_title, grp, grp_order, x_title, extra_tips):
    """한 줄에 두 그룹의 지연률을 점 두 개로 놓고 선으로 잇는다. 선의 길이가 두 그룹의 차이다."""
    df = df.copy()
    lo = df.groupby(cat)["delay_rate"].transform("min")
    df["side"] = (df["delay_rate"] > lo).map({True: "hi", False: "lo"})
    span = df.groupby(cat, as_index=False)["delay_rate"].agg(lo="min", hi="max")
    xscale, xaxis = pct_axis(min(1.12, df["delay_rate"].max() * 1.2 + 0.03))
    y = alt.Y(f"{cat}:N", sort=cat_order, title=cat_title, axis=alt.Axis(labelLimit=200))
    x = alt.X("delay_rate:Q", title=x_title, scale=xscale, axis=xaxis)
    tips = delay_tips(df, extra_tips)
    hover = alt.selection_point(on="pointerover", clear="pointerout", fields=[cat, grp], empty=False)
    link = alt.Chart(span).mark_rule(strokeWidth=2, color=INK_SUB, opacity=0.6).encode(
        y=y, x=alt.X("lo:Q", scale=xscale), x2="hi:Q")
    dots = alt.Chart(df).mark_point(filled=True, opacity=1, stroke=SURFACE, strokeWidth=2).encode(
        y=y, x=x,
        color=alt.Color(f"{grp}:N", title=None, scale=alt.Scale(domain=grp_order, range=SERIES),
                        legend=alt.Legend(orient="top")),
        size=alt.condition(hover, alt.value(260), alt.value(150)))
    hit = alt.Chart(df).mark_point(filled=True, opacity=0, size=900).encode(
        y=y, x=x, tooltip=tips).add_params(hover)
    lab_lo = alt.Chart(df).transform_filter(alt.datum.side == "lo").mark_text(
        align="right", dx=-12, color=INK).encode(y=y, x=x, text=alt.Text("delay_rate:Q", format=".0%"))
    lab_hi = alt.Chart(df).transform_filter(alt.datum.side == "hi").mark_text(
        align="left", dx=12, color=INK).encode(y=y, x=x, text=alt.Text("delay_rate:Q", format=".0%"))
    return alt.layer(link, dots, hit, lab_lo, lab_hi)

st.title("인천공항 운항 지연 × 기상")
period_box = st.empty()
pick = st.columns([1, 3])[0].radio("방향", list(DIRECTION), horizontal=True)
direction = DIRECTION[pick]

if not DB.exists():
    st.error(f"DB 파일이 없어요: {DB}\n\n프로젝트 폴더에서 `python pipeline/db.py`를 먼저 실행하세요.")
    st.stop()
try:
    data = load(direction)
except duckdb.IOException as e:
    st.error("DB 파일을 다른 프로그램이 쓰고 있어요. `pipeline/db.py`가 끝난 뒤 새로고침하세요.")
    st.caption(str(e))
    st.stop()
except duckdb.CatalogException as e:
    st.error("필요한 표가 DB에 없어요. `pipeline/db.py`를 끝까지 실행했는지 확인하세요.")
    st.caption(str(e))
    st.stop()

daily = data["daily"].sort_values("flight_date")
start, end = pd.to_datetime(daily["flight_date"]).min(), pd.to_datetime(daily["flight_date"]).max()
period_box.caption(f"기간 {start:%Y-%m-%d} ~ {end:%Y-%m-%d} · 운항 완료편 기준 · 지연 = 예정보다 15분 이상 늦음 · "
                   "데이터: 인천국제공항공사 운항 현황, 기상청 ASOS 시간자료(112 인천)")


h_ok = data["hourly"][data["hourly"]["flights"] >= MIN_FLIGHTS]
peak = h_ok.loc[h_ok["delay_rate"].idxmax()]
prop = data["prop"].pivot(index="turn_bin", columns="pre_delayed", values="delay_rate").sort_index()
turn_names = dict(zip(prop.index, strip_no(pd.Series(prop.index)).tolist()))
mid_bin, long_bin = prop.index[1], prop.index[-1]
wpiv = data["weather"].pivot(index="hour_band", columns="rain_p", values="delay_rate").sort_index()
wn = data["weather"].pivot(index="hour_band", columns="rain_p", values="flights").sort_index()
wpiv = wpiv[(wn[False] >= MIN_FLIGHTS) & (wn[True] >= MIN_FLIGHTS)]
wgap = wpiv[True] - wpiv[False]
top_band = wgap.idxmax()

st.subheader(f"{pick} 전체 현황")
row = data["summary"].set_index("direction").loc[direction]
overall = row["delay_rate"]
k1, k2, k3, k4 = st.columns(4)
k1.metric(f"{pick} 완료편", f"{int(row['flights']):,}편")
k2.metric("지연률", f"{overall:.1%}")
k3.metric("평균 지연", f"{row['avg_delay']:.1f}분")
if "median_delay" in row.index:
    med = row["median_delay"]
    k4.metric("지연 중앙값", f"{abs(med):.0f}분 일찍" if med < 0 else f"{med:.0f}분",
              help="절반의 편이 이보다 덜 늦어요. 평균은 몇 시간씩 늦은 소수 편에 끌려가서 중앙값도 함께 봐요.")
else:
    k4.metric("최대 지연", f"{row['max_delay']:.0f}분",
              help="평균은 이렇게 크게 늦은 소수 편에 끌려 올라갈 수 있어요.")

st.subheader("핵심 결과")
st.caption("질문마다 대표 숫자 하나와 비교 대상을 보여 줘요. 함께 나타나는 관계이고, 원인을 증명하지는 않아요. "
           "자세한 차트는 아래 탭에 있어요.")
c1, c2, c3 = st.columns(3)
with c1.container(border=True):
    st.markdown(f"**몇 시에 예정된 {pick}편이 가장 많이 늦나**")
    st.metric(f"{int(peak['sched_hour'])}시 예정 {pick}편 지연률", f"{peak['delay_rate']:.1%}",
              delta=f"{(peak['delay_rate'] - overall) * 100:+.1f}%p (전체 {overall:.1%} 대비)", delta_color="inverse")
    st.caption(f"편수 {MIN_FLIGHTS}편 이상인 시각 중 가장 높아요. → '시간대별 지연' 탭")
with c2.container(border=True):
    st.markdown("**앞 편이 늦으면 다음 출발도 늦나** (출발편)")
    st.metric(f"지상시간 {turn_names[mid_bin]} · 직전 도착 지연", f"{prop.loc[mid_bin, True]:.1%}",
              delta=f"{(prop.loc[mid_bin, True] - prop.loc[mid_bin, False]) * 100:+.1f}%p (직전 도착 정시 {prop.loc[mid_bin, False]:.1%} 대비)",
              delta_color="inverse")
    st.caption(f"지상시간이 {turn_names[long_bin]}이면 차이가 "
               f"{(prop.loc[long_bin, True] - prop.loc[long_bin, False]) * 100:.1f}%p로 줄어요. "
               "여유 시간이 앞 편 지연을 흡수해요. → '지연 전파' 탭")
with c3.container(border=True):
    st.markdown(f"**비 오는 시간대에 {pick}편이 더 늦나**")
    st.metric(f"{strip_no(pd.Series([top_band]))[0]} · 비 오는 시간", f"{wpiv.loc[top_band, True]:.1%}",
              delta=f"{wgap[top_band] * 100:+.1f}%p (비 없음 {wpiv.loc[top_band, False]:.1%} 대비)", delta_color="inverse")
    st.caption(f"같은 시간대끼리 비교하면 {len(wgap)}개 시간대 중 {int((wgap > 0).sum())}곳에서 비 올 때 더 높았어요. "
               "관측 기간이 짧아 비 온 날이 많지 않아요. → '강수와 지연' 탭")

st.subheader("자세히 보기")
tab1, tab2, tab3, tab4, tab5 = st.tabs(["시간대별 지연", "지연 전파", "강수와 지연", "날짜별 추이", "항공사 순위"])

with tab1:
    st.subheader(f"몇 시에 예정된 {pick}편이 많이 늦을까")
    st.markdown(f"**결과:** 편수가 충분한 시각 중 **{int(peak['sched_hour'])}시**가 {peak['delay_rate']:.1%}로 가장 높아요 "
                f"({pick} 전체 {overall:.1%}).")
    h = data["hourly"].copy()
    enough, few = f"{MIN_FLIGHTS}편 이상", f"{MIN_FLIGHTS}편 미만 (해석 주의)"
    h["sample"] = (h["flights"] >= MIN_FLIGHTS).map({True: enough, False: few})
    hover1 = alt.selection_point(on="pointerover", clear="pointerout", fields=["sched_hour"], empty=False)
    bars1 = (alt.Chart(h).mark_bar(size=18, color=SERIES[0], **ROUND_TOP)
             .encode(x=alt.X("sched_hour:O", title="예정 시각(시)", scale=alt.Scale(domain=list(range(24))),
                             axis=alt.Axis(labelAngle=0)),
                     y=alt.Y("delay_rate:Q", title="지연률", axis=alt.Axis(format=".0%")),
                     opacity=alt.condition(hover1, alt.value(0.75),
                                           alt.Opacity("sample:O", title=None, sort=[enough, few],
                                                       scale=alt.Scale(domain=[enough, few], range=[1, 0.35]),
                                                       legend=alt.Legend(orient="top"))),
                     tooltip=delay_tips(h, [alt.Tooltip("sched_hour:O", title="예정 시각(시)")]))
             .add_params(hover1))
    ref = pd.DataFrame({"rate": [overall], "label": [f"전체 {overall:.1%}"]})
    rule1 = alt.Chart(ref).mark_rule(strokeDash=[6, 4], strokeWidth=1.5, color=INK_SUB).encode(
        y="rate:Q", tooltip=[alt.Tooltip("label:N", title="기준선")])
    rule1_label = alt.Chart(ref).mark_text(align="right", baseline="bottom", dy=-4, color=INK_SUB).encode(
        x=alt.value("width"), y="rate:Q", text="label:N")
    st.altair_chart(alt.layer(bars1, rule1, rule1_label), width="stretch", height=400)
    st.caption(f"막대 = 그 시각에 예정된 {pick}편 중 15분 이상 늦은 비율. 점선 = {pick} 전체 지연률. "
               f"흐린 막대는 편수가 {MIN_FLIGHTS}편보다 적어 몇 편 차이로 크게 흔들리는 시간대예요. "
               "막대가 없는 시각은 편이 없거나 지연이 0건이에요(표로 보기에서 확인).")
    with st.expander("표로 보기"):
        st.dataframe(table(h, {"sched_hour": "예정 시각(시)", **DELAY_COLS}), hide_index=True, width="stretch")

with tab2:
    st.subheader("앞 편(직전 도착)이 늦으면 다음 출발도 늦을까")
    st.markdown("**결과:** " + " · ".join(
        f"{turn_names[b]}: {prop.loc[b, False]:.0%} → **{prop.loc[b, True]:.0%}**" for b in prop.index)
        + "  (직전 도착 정시 → 지연)")
    p = data["prop"].copy()
    p["turn"] = strip_no(p["turn_bin"])
    p["pre"] = p["pre_delayed"].map({False: "직전 도착 정시", True: "직전 도착 지연(15분 이상)"})
    turn_order = list(dict.fromkeys(p.sort_values("turn_bin")["turn"]))
    chart2 = dot_pair(p, "turn", turn_order, "계획 지상시간", "pre",
                      ["직전 도착 정시", "직전 도착 지연(15분 이상)"], "출발 지연률",
                      [alt.Tooltip("turn:N", title="지상시간"), alt.Tooltip("pre:N", title="직전 도착")])
    st.altair_chart(chart2, width="stretch", height=PAIR_ROW * len(turn_order) + PAIR_PAD)
    st.caption("같은 기체(등록번호)가 도착했다가 다시 출발하는 짝만 봐요. 그래서 방향 선택과 상관없이 출발편 기준이에요. "
               "계획 지상시간 = 직전 도착 예정 시각부터 출발 예정 시각까지. 선이 길수록 앞 편 지연이 다음 출발로 더 많이 "
               "이어진다는 뜻이에요. 함께 나타나는 관계이고, 원인을 증명하지는 않아요.")
    with st.expander("표로 보기"):
        st.dataframe(table(p, {"turn": "계획 지상시간", "pre": "직전 도착", **DELAY_COLS}),
                     hide_index=True, width="stretch")

with tab3:
    st.subheader(f"비 오는 시간대에 예정된 {pick}편은 더 늦을까")
    st.markdown(f"**결과:** 두 그룹 모두 {MIN_FLIGHTS}편 이상인 {len(wgap)}개 시간대 중 **{int((wgap > 0).sum())}곳**에서 "
                f"비 올 때 지연률이 더 높았어요. 차이가 가장 큰 시간대는 {strip_no(pd.Series([top_band]))[0]}"
                f"({wgap[top_band] * 100:+.1f}%p)예요.")
    w = data["weather"].copy()
    w["band"] = strip_no(w["hour_band"])
    w["rain"] = w["rain_p"].map({False: "비 없음", True: "비 (강수 또는 강수 결측)"})
    band_order = list(dict.fromkeys(w.sort_values("hour_band")["band"]))
    chart3 = dot_pair(w, "band", band_order, "예정 시간대", "rain", ["비 없음", "비 (강수 또는 강수 결측)"],
                      "지연률", [alt.Tooltip("band:N", title="시간대"), alt.Tooltip("rain:N", title="강수")])
    st.altair_chart(chart3, width="stretch", height=PAIR_ROW * len(band_order) + PAIR_PAD)
    st.caption("같은 시간대끼리 비교해서, 시간대에 따른 차이가 섞이지 않게 했어요. "
               "'비'에는 강수 관측값이 있는 시간과, 겨울철 3시간 간격 관측 때문에 강수량이 비어 있는 시간이 함께 들어 있어요. "
               "관측 기간이 2주라 비 온 날이 며칠뿐이에요.")
    with st.expander("표로 보기"):
        st.dataframe(table(w, {"band": "예정 시간대", "rain": "강수", **DELAY_COLS}),
                     hide_index=True, width="stretch")

with tab4:
    st.subheader(f"날짜별 {pick} 지연률과 비 오는 시간대 비율")
    worst = daily.loc[daily["delay_rate"].idxmax()]
    st.markdown(f"**결과:** 지연률이 가장 높은 날은 **{pd.to_datetime(worst['flight_date']):%m/%d}**"
                f"({worst['delay_rate']:.1%})이고, 그날 비 오는 시간대에 예정된 편 비율은 {worst['rain_share']:.0%}예요.")
    st.caption("두 값은 단위가 달라 축 하나에 겹치지 않고 위아래 두 차트로 나눴어요. 날짜 위치는 같아요.")
    d = daily.copy()
    d["day"] = pd.to_datetime(d["flight_date"]).dt.strftime("%m/%d")
    day_order = list(d["day"])
    x_day = alt.X("day:O", sort=day_order, title=None, scale=alt.Scale(type="point", padding=0.5),
                  axis=alt.Axis(labelAngle=0))
    tips4 = [alt.Tooltip("flight_date:T", title="날짜", format="%Y-%m-%d"), TIP_RATE,
             alt.Tooltip("rain_share:Q", title="비 오는 시간대 편 비율", format=".0%"), TIP_N]
    nearest = alt.selection_point(nearest=True, on="pointerover", clear="pointerout", fields=["day"], empty=False)
    y_rate = alt.Y("delay_rate:Q", title="지연률", scale=alt.Scale(zero=True),
                   axis=alt.Axis(format=".0%", minExtent=Y_AXIS_W, maxExtent=Y_AXIS_W))
    line = alt.Chart(d).mark_line(strokeWidth=2, color=SERIES[0], strokeCap="round", strokeJoin="round").encode(
        x=x_day, y=y_rate)
    dots4 = alt.Chart(d).mark_point(filled=True, opacity=1, size=70, color=SERIES[0], stroke=SURFACE,
                                    strokeWidth=2).encode(x=x_day, y=y_rate)
    cross = (alt.Chart(d).mark_rule(color=INK_SUB, strokeWidth=1)
             .encode(x=x_day, opacity=alt.condition(nearest, alt.value(0.6), alt.value(0)), tooltip=tips4)
             .add_params(nearest))
    st.altair_chart(alt.layer(line, dots4, cross).properties(title="지연률"), width="stretch", height=300)
    rain = (alt.Chart(d).mark_bar(size=18, color=SERIES[1], **ROUND_TOP)
            .encode(x=x_day,
                    y=alt.Y("rain_share:Q", title="편 비율", scale=alt.Scale(domain=[0, 1]),
                            axis=alt.Axis(format=".0%", values=[0, 0.5, 1], minExtent=Y_AXIS_W, maxExtent=Y_AXIS_W)),
                    tooltip=tips4)
            .properties(title="비 오는 시간대에 예정된 편 비율"))
    st.altair_chart(rain, width="stretch", height=200)
    st.caption("비 오는 시간대 비율은 강수량 결측 시간을 '비'로 본 추정이라, 하루 종일 결측이면 100%로 나와요.")
    with st.expander("표로 보기"):
        st.dataframe(table(d, {"flight_date": "날짜", "flights": "편수", "delay_rate": "지연률(%)",
                               "rain_share": "비 오는 시간대 편 비율(%)"}), hide_index=True, width="stretch")

with tab5:
    st.subheader(f"{pick} 지연률이 높은 항공사 (상위 {TOP_N}곳)")
    first = data["top"].sort_values("rk").iloc[0]
    st.markdown(f"**결과:** 운항 30편 이상 항공사 중 **{i_ga(first['airline'])}** {first['delay_rate']:.1%}로 가장 높아요 "
                f"({int(first['flights'])}편, 전체 {overall:.1%}).")
    t = data["top"].copy()
    t["label"] = t["airline"] + " (" + t["flights"].map("{:,}".format) + "편)"
    label_order = list(t.sort_values(["rk", "airline"])["label"])
    xscale5, xaxis5 = pct_axis(min(1.12, max(t["delay_rate"].max(), overall) * 1.15 + 0.02))
    hover5 = alt.selection_point(on="pointerover", clear="pointerout", fields=["label"], empty=False)
    y5 = alt.Y("label:N", sort=label_order, title=None, axis=alt.Axis(labelLimit=260))
    x5 = alt.X("delay_rate:Q", title="지연률", scale=xscale5, axis=xaxis5)
    bars5 = (alt.Chart(t).mark_bar(size=18, color=SERIES[0], cornerRadiusTopRight=4, cornerRadiusBottomRight=4)
             .encode(y=y5, x=x5, opacity=alt.condition(hover5, alt.value(0.75), alt.value(1)),
                     tooltip=[alt.Tooltip("rk:Q", title="순위"), alt.Tooltip("airline:N", title="항공사"), TIP_RATE, TIP_N])
             .add_params(hover5))
    tips5 = alt.Chart(t).mark_text(align="left", dx=4, color=INK).encode(
        y=y5, x=x5, text=alt.Text("delay_rate:Q", format=".1%"))
    ref5 = pd.DataFrame({"rate": [overall], "label": [f"전체 {overall:.1%}"]})
    rule5 = alt.Chart(ref5).mark_rule(strokeDash=[6, 4], strokeWidth=1.5, color=INK_SUB).encode(
        x=alt.X("rate:Q", scale=xscale5), tooltip=[alt.Tooltip("label:N", title="기준선")])
    rule5_label = alt.Chart(ref5).mark_text(align="left", baseline="bottom", dx=4, dy=-2, color=INK_SUB).encode(
        x=alt.X("rate:Q", scale=xscale5), y=alt.value(0), text="label:N")
    st.altair_chart(alt.layer(bars5, tips5, rule5, rule5_label), width="stretch", height=36 * len(t) + 90)
    st.caption("운항 30편 이상인 항공사만 순위에 넣었어요. 편수가 30~50편인 항공사는 몇 편 차이로 순위가 바뀔 수 있어요. "
               "점선 = 전체 지연률.")
    with st.expander("표로 보기"):
        st.dataframe(table(t, {"rk": "순위", "airline": "항공사", "flights": "편수", "delay_rate": "지연률(%)"}),
                     hide_index=True, width="stretch")
