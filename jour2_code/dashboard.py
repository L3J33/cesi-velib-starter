import pandas as pd
import pymongo
import streamlit as st
import numpy as np
import requests


@st.cache_data(ttl=3600, show_spinner=False)
def geocode_address(address: str):
    """Convertit une adresse en (lat, lon) via la Base Adresse Nationale (BAN)."""
    query = address.strip()
    if not query:
        return None

    try:
        resp = requests.get(
            "https://api-adresse.data.gouv.fr/search/",
            params={"q": query, "limit": 1},
            timeout=5,
        )
        resp.raise_for_status()
        features = resp.json().get("features", [])
        if not features:
            return None

        coords = features[0]["geometry"]["coordinates"]  # [lon, lat]
        label = features[0]["properties"].get("label", query)
        return float(coords[1]), float(coords[0]), label
    except Exception:
        return None


def haversine_meters(lat1: float, lon1: float, lat2_series: pd.Series, lon2_series: pd.Series) -> pd.Series:
    """Calcule la distance en mètres entre un point et une série de coordonnées."""
    r_earth = 6_371_000.0
    lat1_r, lon1_r = np.radians(lat1), np.radians(lon1)
    lat2_r = np.radians(lat2_series.to_numpy(dtype=float))
    lon2_r = np.radians(lon2_series.to_numpy(dtype=float))

    dlat = lat2_r - lat1_r
    dlon = lon2_r - lon1_r
    a = np.sin(dlat / 2) ** 2 + np.cos(lat1_r) * np.cos(lat2_r) * np.sin(dlon / 2) ** 2
    return pd.Series(np.round(2 * r_earth * np.arcsin(np.sqrt(a))), index=lat2_series.index).astype(int)

st.set_page_config(page_title="Dashboard Vélib", layout="wide")
st.title("🚲 Suivi temps réel des stations Vélib'")

MONGO_URI = "mongodb://localhost:27018/"
client = pymongo.MongoClient(MONGO_URI)
db = client["velib"]
collection = db["stations"]

# Récupération des derniers relevés
docs = list(collection.find({}, {"_id": 0}).sort("status_ingested_at", -1).limit(5000))

if not docs:
    st.warning("Aucun document trouvé dans velib.stations pour le moment.")
    st.stop()

raw_df = pd.DataFrame(docs)
raw_df["status_ingested_at"] = pd.to_datetime(raw_df["status_ingested_at"])

# 1. Garder uniquement le dernier état connu par station
latest_df = (
    raw_df.sort_values("status_ingested_at", ascending=False)
    .drop_duplicates(subset=["station_id"])
    .copy()
)

st.subheader("📍 Recommandation par adresse (vélo disponible)")
address_query = st.text_input(
    "Entrez une adresse (ex. : 10 Rue de Rivoli, Paris)",
    placeholder="Ex. : République, Paris ou 15 Boulevard Voltaire",
)

if address_query.strip():
    geo = geocode_address(address_query)
    if geo is None:
        st.warning("Adresse introuvable ou service de géocodage momentanément indisponible.")
    else:
        addr_lat, addr_lon, resolved_label = geo
        st.caption(f"Adresse détectée : **{resolved_label}** ({addr_lat:.5f}, {addr_lon:.5f})")

        if {"lat", "lon"}.issubset(latest_df.columns):
            candidates = latest_df.dropna(subset=["lat", "lon"]).copy()
            candidates["bikes_available"] = pd.to_numeric(candidates["bikes_available"], errors="coerce").fillna(0)
            candidates = candidates[candidates["bikes_available"] > 0]

            if candidates.empty:
                st.info("Aucune station avec vélo disponible n'a été trouvée.")
            else:
                candidates["distance_m"] = haversine_meters(
                    addr_lat, addr_lon, candidates["lat"], candidates["lon"]
                )
                top_recs = candidates.sort_values("distance_m", ascending=True).head(3)
                best = top_recs.iloc[0]

                st.success(
                    f"**Station recommandée :** {best['name']} — "
                    f"**{int(best['bikes_available'])}** vélo(s) dispo à **{best['distance_m']} m**"
                )
                st.dataframe(
                    top_recs[["name", "distance_m", "bikes_available", "docks_available"]],
                    use_container_width=True,
                    hide_index=True,
                )
        else:
            st.info("Les colonnes 'lat' et 'lon' ne sont pas encore disponibles dans les données.")

# Nettoyage des noms manquants éventuels
latest_df["name"] = latest_df["name"].fillna("Station #" + latest_df["station_id"].astype(str))
capacity_clean = latest_df["capacity"].replace(0, float("nan")).astype(float)
latest_df["taux_remplissage_%"] = (
    (latest_df["bikes_available"].astype(float) / capacity_clean) * 100
).round(1)

# 2. Indicateurs clés (KPI)
col1, col2, col3, col4 = st.columns(4)
col1.metric("Stations actives", len(latest_df))
col2.metric("Vélos disponibles", int(latest_df["bikes_available"].sum()))
col3.metric("Bornettes libres", int(latest_df["docks_available"].sum()))
col4.metric("Dernière mise à jour", latest_df["status_ingested_at"].max().strftime("%H:%M:%S"))

st.divider()

# 3. Filtres dans la barre latérale
st.sidebar.header("Filtres")
search = st.sidebar.text_input("Rechercher une station (nom)")
only_available = st.sidebar.checkbox("Uniquement avec vélos disponibles", value=False)
top_n = st.sidebar.slider("Nombre de stations dans le graphique", 5, 50, 15)

filtered_df = latest_df.copy()
if search:
    filtered_df = filtered_df[filtered_df["name"].str.contains(search, case=False, na=False)]
if only_available:
    filtered_df = filtered_df[filtered_df["bikes_available"] > 0]

# 4. Carte des stations filtrées (après création de filtered_df)
st.subheader("Carte des stations filtrées (code couleur par taux de remplissage)")
if {"lat", "lon"}.issubset(filtered_df.columns):
    map_df = filtered_df.dropna(subset=["lat", "lon"]).copy()
    if not map_df.empty:
        map_df["lat"] = map_df["lat"].astype(float)
        map_df["lon"] = map_df["lon"].astype(float)

        taux = map_df.get("taux_remplissage_%")
        if taux is None:
            cap = map_df["capacity"].replace(0, float("nan")).astype(float)
            taux = (map_df["bikes_available"].astype(float) / cap) * 100

        def color_from_fill(val):
            if pd.isna(val):
                return "#808080"  # Gris : capacité inconnue / nulle
            if val < 20:
                return "#E74C3C"  # Rouge : faible (< 20%)
            if val <= 60:
                return "#F39C12"  # Orange : moyen (20% - 60%)
            return "#2ECC71"      # Vert : bien rempli (> 60%)

        map_df["color"] = taux.apply(color_from_fill)
        map_df["size"] = 35

        # Si une recommandation par adresse est active, on met en avant la station choisie
        if "best" in locals() and best is not None:
            same_station = map_df["name"] == best["name"]
            map_df.loc[same_station, "color"] = "#00B4D8"  # Bleu : station recommandée
            map_df.loc[same_station, "size"] = 95

            # S'assurer que la station recommandée est visible même si un filtre l'a masquée
            if not same_station.any() and pd.notna(best.get("lat")) and pd.notna(best.get("lon")):
                rec_row = pd.DataFrame([{
                    "name": best["name"],
                    "lat": float(best["lat"]),
                    "lon": float(best["lon"]),
                    "color": "#00B4D8",
                    "size": 95,
                }])
                map_df = pd.concat([map_df, rec_row], ignore_index=True)

            # Optionnel : ajouter le point de l'adresse saisie (en violet/blanc cassé)
            if "addr_lat" in locals() and "addr_lon" in locals():
                addr_row = pd.DataFrame([{
                    "name": "Votre adresse",
                    "lat": float(addr_lat),
                    "lon": float(addr_lon),
                    "color": "#FFFFFF",
                    "size": 70,
                }])
                map_df = pd.concat([map_df, addr_row], ignore_index=True)

        st.caption(
            "🔵 Station recommandée  |  ⚪ Adresse saisie  |  "
            "🔴 < 20 %  |  🟠 20 % à 60 %  |  🟢 > 60 %  |  ⚫ Indisponible"
        )
        st.map(map_df, latitude="lat", longitude="lon", color="color", size="size")
    else:
        st.info("Aucune coordonnée lat/lon disponible pour les stations filtrées.")
else:
    st.info("Colonnes 'lat' et 'lon' absentes des documents MongoDB pour le moment.")

# 4. Graphique par nom de station (Top N)
st.subheader(f"Top {top_n} stations par vélos disponibles")
chart_df = (
    filtered_df.sort_values("bikes_available", ascending=False)
    .head(top_n)
    .set_index("name")[["bikes_available", "docks_available"]]
)
st.bar_chart(chart_df)

# 5. Évolution temporelle d'une station précise
st.subheader("Historique d'une station")
station_list = sorted(latest_df["name"].unique())
selected_station = st.selectbox("Choisir une station", station_list)

hist_df = (
    raw_df[raw_df["name"] == selected_station]
    .sort_values("status_ingested_at")
    .set_index("status_ingested_at")[["bikes_available", "docks_available"]]
)
st.line_chart(hist_df)

# 6. Tableau propre trié
st.subheader("État détaillé des stations")
display_cols = [
    "name",
    "bikes_available",
    "docks_available",
    "capacity",
    "taux_remplissage_%",
    "is_renting",
    "is_returning",
    "status_ingested_at",
]
st.dataframe(
    filtered_df[display_cols].sort_values("bikes_available", ascending=False),
    use_container_width=True,
    hide_index=True,
)

if st.button("Actualiser les données"):
    st.rerun()