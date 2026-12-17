"""Локальная аналитика ПАС."""
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from dashboards import data

st.set_page_config(page_title="ПАС · Наличные", layout="wide")
st.markdown("""<style>
.stApp{background:#f4f7fb;color:#142d4b}
[data-testid="stSidebar"]{background:#e8eff7}
[data-testid="stMetric"]{background:white;border:1px solid #dfe8f1;border-radius:12px;
padding:14px 18px;border-top:3px solid #13847e}
[data-testid="stMetricValue"]{font-size:1.55rem;color:#153a61}
.block-container{padding-top:3.8rem;max-width:1450px}
h1,h2,h3{color:#14365d;letter-spacing:-.02em}
</style>""", unsafe_allow_html=True)
pages = ["Обзор", "Банковские данные", "Внешние факторы", "Прогнозирование",
         "Оценка моделей", "Качество данных", "Мониторинг"]
st.sidebar.header("ПАС  /  Наличные")
st.sidebar.caption("ПРОГНОЗ И АНАЛИТИКА")
page = st.sidebar.radio("Раздел", pages, label_visibility="collapsed")
st.sidebar.divider()
st.sidebar.caption("PostgreSQL  ·  Только чтение")
read = st.cache_data(ttl=90, max_entries=64, show_spinner=False)(data.query)
if st.sidebar.button("Обновить данные"):
    read.clear()


def cards(*items):
    for col, (name, value) in zip(st.columns(len(items)), items):
        col.metric(name, f"{value:,}".replace(",", " ") if isinstance(value, int) else str(value))


def chart(series, title, unit="Единицы target"):
    fig = go.Figure()
    for (name, x, y), color in zip(series, ["#183e6b", "#07968a", "#d2793b"]):
        fig.add_scatter(x=x, y=y, name=name, connectgaps=False, line_color=color,
                        mode="lines+markers" if len(x) <= 60 else "lines")
    fig.update_layout(title=title, template="plotly_white", height=340, hovermode="x unified",
                      margin=dict(l=20, r=20, t=55, b=35), yaxis_title=unit,
                      legend=dict(orientation="h",y=-.2))
    if len(series[0][1]) and hasattr(series[0][1].iloc[0] if hasattr(series[0][1],"iloc") else series[0][1][0], "year"):
        fig.update_xaxes(tickformat="%d.%m.%y", hoverformat="%d.%m.%Y")
    st.plotly_chart(fig, width="stretch")


def table(frame):
    st.dataframe(frame, hide_index=True, width="stretch")


def device(items):
    return st.selectbox("Банкомат", list(map(int,items)), format_func=lambda i:f"Банкомат {i}")


def overview():
    s = read("""SELECT count(distinct atm_id) devices,count(*) facts,min(value_day) lo,max(value_day) hi,
        (SELECT 14*count(*) FROM core.forecast_periods WHERE purpose='blind') blind
        FROM core.fact_withdrawals""").iloc[0]
    st.caption(f"Банковская история  ·  {s.lo} — {s.hi}   /   Горизонт 14 дней")
    cards(("Банкоматы",int(s.devices)),("Факты",int(s.facts)),("Слепые позиции",int(s.blind)))
    result = read("""SELECT model_name,version FROM mart.mart_forecasting
                    WHERE purpose='blind' ORDER BY finished_at DESC LIMIT 1""")
    if result.empty:
        st.info("Опубликованных слепых прогнозов пока нет")
    else:
        latest = result.iloc[0]
        st.subheader(f"Последняя модель · {latest.model_name}")
        scores = read(data.SCORES, period=None)
        for row in scores[scores.model_name == latest.model_name].itertuples():
            cards(("WAPE проверки", f"{row.wape:.2f} %"),("MAE",round(row.mae)),("RMSE",round(row.rmse)))
        st.caption("Точность по известным фактам временной проверки. Слепой горизонт не оценивался.")
    st.subheader("Состояние источников")
    table(read("""SELECT source_code AS "Источник",count(*) AS "Попытки",
        count(*) filter(where status='success') AS "Загружено",
        count(*) filter(where status='skipped') AS "Повторы",
        count(*) filter(where status='failed') AS "Ошибки",
        count(*) filter(where status='running') AS "В работе" FROM metadata.load_log GROUP BY 1"""))


def bank():
    num = device(range(1,1+int(read("SELECT count(*) n FROM core.dim_atm").n[0])))
    h = read(data.HISTORY,n=num)
    if h.empty:
        return st.info("Нет истории")
    dates = st.date_input("Период", (h.day.min(),h.day.max()), key=f"dates{num}")
    if len(dates)!=2:
        return
    h = h[h.day.between(*dates)]
    if not h.amount.count():
        return st.info("В периоде нет наблюдений")
    cards(("Факты",int(h.amount.count())), ("Пропуски",int(h.is_gap.sum())),
          ("Среднее",round(h.amount.mean())), ("Медиана",round(h.amount.median())))
    chart([("Снятие",h.day,h.amount)],"Снятие наличных · разрывы обозначают пропуски")
    week = h.groupby(pd.to_datetime(h.day).dt.day_of_week).amount.mean().reindex(range(7))
    chart([("Среднее","Пн Вт Ср Чт Пт Сб Вс".split(),week)],"Недельная сезонность")


def external():
    st.info("Для курсов известна дата действия. Историческое время объявления особых дней и курсов не подтверждено.")
    fx = read("""SELECT DISTINCT ON(currency_code,effective_day) currency_code,effective_day,
        rate_value/nominal AS rate FROM core.fx_rates ORDER BY 1,2,load_id DESC""")
    yr = st.selectbox("Год", sorted(pd.to_datetime(fx.effective_day).dt.year.unique().tolist()))
    fx = fx[pd.to_datetime(fx.effective_day).dt.year==yr]
    chart([(k,g.effective_day,g.rate) for k,g in fx.groupby("currency_code")],
          "Курсы Банка России","Рублей за единицу")
    st.subheader("Производственный календарь")
    st.caption("Показаны последние опубликованные версии. Выходные включены в holidays.")
    table(read("""SELECT DISTINCT ON(calendar_day) calendar_day AS "Дата",in_holidays AS "Праздник или выходной",
        in_preholidays AS "Предпраздничный",in_nowork AS "Особый нерабочий",load_id AS "Загрузка"
        FROM core.calendar_flags WHERE extract(year FROM calendar_day)=:year ORDER BY 1,load_id DESC""",year=yr))


def forecast():
    kind = st.radio("Назначение",["Слепой прогноз","Валидация"],horizontal=True)
    blind = kind.startswith("Слеп")
    options = read(data.PERIODS, purpose="blind" if blind else "validation")
    if options.empty:
        return st.info("Нет публикаций")
    a,b,c = st.columns(3)
    with a:
        num = device(options.num.unique())
    options = options[options.num==num]
    start = b.selectbox("Начало периода",options.start_day.unique())
    options = options[options.start_day==start]
    name = c.selectbox("Модель",options.model_name.unique())
    run = int(options.loc[options.model_name==name,"run_id"].iloc[0])
    f = read(data.STEPS,run=run)
    h = read(data.HISTORY,n=num)
    h = h[h.day<start].tail(42)
    cards(("Сумма за 14 дней",round(f.prediction.sum())),("Среднее за день",round(f.prediction.mean())),
          ("Номер выпуска",run))
    lines = [("История",h.day,h.amount),("Прогноз",f.day,f.prediction)]
    if not blind:
        lines.append(("Факт",f.day,f.actual))
    chart(lines,"История и прогноз на 14 дней")
    out = f.rename(columns={"day":"Дата","prediction":"Прогноз","actual":"Факт"})
    if blind:
        st.caption("Факты слепого периода неизвестны")
        out = out.drop(columns="Факт")
    st.download_button("Скачать CSV",data.export(out),"forecast.csv","text/csv")
    table(out)


def evaluation():
    periods = read("SELECT DISTINCT start_day FROM core.forecast_periods WHERE purpose='validation' ORDER BY 1")
    period = st.selectbox("Начало проверки",["Все периоды",*periods.start_day])
    scores = read(data.SCORES,period=None if isinstance(period,str) else period)
    if scores.empty:
        return st.info("Оценки отсутствуют")
    st.caption("Выбор по двум сентябрьским срезам. Факторы Calendar и FX исследуются ретроспективно.")
    selected = read("SELECT model_name FROM core.model_versions WHERE parameters->>'winner'='true' ORDER BY model_id DESC LIMIT 1")
    if not selected.empty:
        st.success("Итоговая модель · "+selected.model_name.iloc[0])
    if "XGBoost" in set(scores.model_name):
        scores["Δ WAPE, п. п."] = scores.wape-scores.loc[scores.model_name=="XGBoost","wape"].iloc[0]
    table(scores.rename(columns={"model_name":"Модель","observations":"Факты","wape":"WAPE, %",
                                 "mae":"MAE","rmse":"RMSE"}).round(3))
    model = st.selectbox("Модель сравнения",scores.model_name, index=list(scores.model_name).index("XGBoost")
                         if "XGBoost" in set(scores.model_name) else 0)
    df = read("""SELECT horizon_day,avg(target) actual,avg(yhat) pred FROM mart.mart_forecasting
        WHERE is_latest AND purpose='validation' AND model_name=:name AND target IS NOT NULL
        AND (CAST(:p AS date) IS NULL OR start_day=CAST(:p AS date)) GROUP BY 1 ORDER BY 1""",
        name=model,p=None if isinstance(period,str) else period)
    chart([("Факт",df.horizon_day,df.actual),("Прогноз",df.horizon_day,df.pred)],
          "Средние по шагам горизонта на совпавших фактах")


def quality():
    ops = read(data.OPERATIONS)
    n = int(ops.checks_total.sum())
    cards(("Актуальные проверки",n),("Предупреждения",int(ops.checks_warned.sum())),
          ("Нарушения",int(ops.checks_failed.sum())))
    st.subheader("Последний полный контроль")
    st.caption("Допуск требует также проверки отпечатков перед публикацией. Пропуски и короткая история "
               "влияют на резервный прогноз. Для внешних данных ограничена доказуемость времени публикации.")
    table(ops.loc[ops.checks_total>0,["object_key","checks_total","checks_warned","quality_pair_status"]]
          .rename(columns=dict(object_key="Объект",checks_total="Всего",checks_warned="Предупреждения",
                               quality_pair_status="Результат")))
    st.subheader("История запусков")
    st.caption("gaps — разрывы истории · short_window — недостаточно истории · availability — неизвестна дата публикации")
    table(read("""SELECT left(details->>'quality_run_id',8) AS "Контроль", count(*) AS "Правила",
        count(*) filter(where status='warn') AS "Предупреждения",
        string_agg(rule_code,', ') filter(where status<>'pass') AS "Сработавшие правила"
        FROM metadata.data_quality_log GROUP BY details->>'quality_run_id' ORDER BY max(check_id) DESC"""))


@st.fragment(run_every=60)
def monitor():
    ops = read(data.OPERATIONS)
    cards(("Попытки",len(ops)),("В работе",int(ops.status.eq("running").sum())),
          ("Ошибки",int(ops.status.eq("failed").sum())))
    st.subheader("История загрузок")
    table(ops.iloc[:,:8].rename(columns=dict(load_id="№",object_key="Объект",status="Статус",
          started_at="Начало",seconds="Секунды",rows_written="Строки",schema_version="Схема",fingerprint="SHA-256")))
    st.subheader("Выпуски прогнозов")
    page_no = st.number_input("Страница истории по 100 выпусков", min_value=1, step=1)
    table(read("""SELECT r.run_id AS "№",model_name AS "Модель",purpose AS "Тип",r.status AS "Статус",
        cutoff_at AS "Срез",finished_at AS "Завершение" FROM core.forecast_runs r
        JOIN core.model_versions USING(model_id) JOIN core.forecast_periods USING(period_id)
        ORDER BY run_id DESC LIMIT 100 OFFSET :off""",off=(page_no-1)*100))
    rid = st.number_input("Проследить выпуск по номеру",min_value=1,step=1)
    table(read("""SELECT upstream AS "Вход",downstream AS "Выход",transformation AS "Операция",
        load_id AS "Загрузка" FROM metadata.data_lineage WHERE run_id=:r""",r=rid))


st.title("Спрос на наличные в банкоматах" if page==pages[0] else page)
try:
    [overview,bank,external,forecast,evaluation,quality,monitor][pages.index(page)]()
    st.caption("ПАС  ·  "+page+"  /  Данные PostgreSQL")
except (IndexError, StopIteration):
    st.info("Нет данных для выбранного раздела")
except Exception as error:
    st.error(f"Не удалось получить данные ({type(error).__name__}). Проверьте подключение и публикации.")
