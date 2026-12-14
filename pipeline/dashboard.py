"""Tableau de bord Streamlit : l'historique lu dans PostgreSQL, les valeurs du moment lues dans Redis."""
from datetime import datetime, time, timedelta, timezone

import pandas as pd
import psycopg
import redis
import streamlit as st

from pipeline import db
from pipeline.redis_store import RedisStore
from pipeline.stations import STATIONS, STATIONS_BY_ID

VARIABLES = {
    "temperature_c": "Température (°C)",
    "humidity_pct": "Humidité relative (%)",
    "precipitation_mm": "Précipitations (mm)",
    "wind_speed_kmh": "Vent à 10 m (km/h)",
}
BUCKETS = {"hour": "Heure", "day": "Jour"}

st.set_page_config(page_title="Pipeline météo", layout="wide")


@st.cache_resource
def get_store() -> RedisStore:
    return RedisStore()


def query(function, *args):
    with db.connect() as conn:
        return function(conn, *args)


@st.cache_data(ttl=30)
def load_history(station_ids: tuple[str, ...], column: str, start: datetime, end: datetime, bucket: str) -> pd.DataFrame:
    rows = query(db.history, list(station_ids), column, start, end, bucket)
    frame = pd.DataFrame(rows, columns=["horodatage", "station", "valeur"])
    if frame.empty:
        return frame
    frame["station"] = frame["station"].map(lambda station_id: STATIONS_BY_ID[station_id].name)
    return frame.pivot(index="horodatage", columns="station", values="valeur")


def history_view() -> None:
    st.subheader("Historique (PostgreSQL)")
    first, last = query(db.time_bounds)
    if first is None:
        st.info("Aucune mesure en base : le chargement par lots n'a pas encore tourné.")
        return
    first_day, last_day = first.date(), last.date()

    left, middle, right = st.columns([2, 2, 1])
    station_ids = left.multiselect("Stations", options=[s.station_id for s in STATIONS],
                                   default=[s.station_id for s in STATIONS],
                                   format_func=lambda station_id: STATIONS_BY_ID[station_id].name)
    column = middle.selectbox("Mesure", options=list(VARIABLES), format_func=VARIABLES.get)
    bucket = right.radio("Pas", options=list(BUCKETS), format_func=BUCKETS.get, horizontal=True)
    period = st.date_input("Période (UTC)", value=(max(first_day, last_day - timedelta(days=30)), last_day),
                           min_value=first_day, max_value=last_day)
    if not station_ids or len(period) != 2:
        st.warning("Choisissez au moins une station et une période complète.")
        return

    start = datetime.combine(period[0], time.min, tzinfo=timezone.utc)
    end = datetime.combine(period[1] + timedelta(days=1), time.min, tzinfo=timezone.utc)
    frame = load_history(tuple(station_ids), column, start, end, bucket)
    if frame.empty:
        st.info("Aucune donnée sur cette période.")
    else:
        st.line_chart(frame, y_label=VARIABLES[column])

    volumes, rejects = st.columns(2)
    volumes.caption("Mesures en base, par origine")
    volumes.dataframe(pd.DataFrame(query(db.source_summary), columns=["origine", "mesures", "première", "dernière"]),
                      hide_index=True)
    rejects.caption("Rejets du chargement par lots")
    rejects.dataframe(pd.DataFrame(query(db.reject_summary), columns=["raison", "nombre"]), hide_index=True)


def _value(latest: dict[str, str], field: str, unit: str) -> str:
    value = latest.get(field)
    return f"{value} {unit}" if value else "n/d"


@st.fragment(run_every="5s")
def live_view() -> None:
    st.subheader("Valeurs du moment (Redis)")
    store = get_store()
    try:
        latest_by_station = {s.station_id: store.latest(s.station_id) for s in STATIONS}
        ranking, counts = store.ranking(), store.stream_counts()
        rejected, last_event = store.rejects(), store.last_event()
    except redis.RedisError as exc:
        st.error(f"Redis indisponible : {exc}")
        return

    for column, station in zip(st.columns(len(STATIONS)), STATIONS):
        latest = latest_by_station[station.station_id]
        column.metric(station.name, _value(latest, "temperature_c", "°C"))
        if latest:
            column.caption(f"{latest['measured_at']}  \n"
                           f"humidité {_value(latest, 'humidity_pct', '%')}  \n"
                           f"vent {_value(latest, 'wind_speed_kmh', 'km/h')}  \n"
                           f"pluie {_value(latest, 'precipitation_mm', 'mm')}")

    total, rejects, last = st.columns(3)
    total.metric("Mesures insérées par le flux", sum(counts.values()))
    rejects.metric("Messages rejetés", rejected)
    last.metric("Dernier message traité (UTC)", last_event[11:19] if last_event else "aucun",
                help=last_event)

    ranking_column, counts_column = st.columns(2)
    ranking_column.caption("Classement des stations par température")
    ranking_column.dataframe(
        pd.DataFrame([(rank, STATIONS_BY_ID[station_id].name, score)
                      for rank, (station_id, score) in enumerate(ranking, start=1)],
                     columns=["rang", "station", "°C"]),
        hide_index=True,
    )
    counts_column.caption("Mesures insérées par le flux, par station")
    counts_column.dataframe(
        pd.DataFrame([(s.name, counts.get(s.station_id, 0)) for s in STATIONS],
                     columns=["station", "mesures"]),
        hide_index=True,
    )


st.title("Pipeline météo : lots, flux et restitution")
history_tab, live_tab = st.tabs(["Historique", "Temps réel"])
with history_tab:
    try:
        history_view()
    except psycopg.OperationalError as exc:
        st.error(f"PostgreSQL indisponible : {exc}")
with live_tab:
    live_view()
